"""A worker stops in the middle of a mailbox backup, as during every install. Another worker finishes the run.

Seen in the rollout rehearsal 2026-12-24 (F7): the first turn carried the last backup's mail over and moved the folder
cursors, then it was stopped. The second turn read on from the moved cursors, saw no deletions, copied the last backup
again and brought the deleted messages back, in that restore point and in every later one. A mailbox in parts had its
status written before that copy: stopped in between, or too slow for the closing step's 60 seconds, the run read
COMPLETED without the mail that had not changed.

Real worker, real provider runner, real settlement and PostgreSQL. Only Microsoft and the attachment downloads are
simulated. The mailbox keeps a clock, so every saved cursor can be held against what the restore point contains."""
import asyncio
from collections import Counter
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import select, text

from shared import backup_settlement, copy_workflow, mail_overlay, mail_raw, models, provider_work
from shared.copy_runtime import CopyWorkRunner
from shared.graph_batch import BatchResponse
from shared.graph_client import GraphClient
from shared.provider_runtime import ProviderWorkRunner
from shared.storage.router import router
from cancel_fakes import job_service, ops  # noqa: F401  (fixtures)
import test_chat_catalogue_postgres as catalogue
import test_user_content_backup_one_failure_postgres as content
from test_backup_settlement_limits_postgres import minute_sweep

pytestmark = pytest.mark.integration
store = catalogue.store
worker_module = content.worker_module
ROOT = "root"


class Mailbox(GraphClient):
    """One mailbox with a clock. A message whose id starts with ``a`` has an attachment."""

    def __init__(self):
        super().__init__(client_id="app", client_secret="s", tenant_id="t")
        self.names, self.live, self.history, self.clock = {}, {}, {}, 0
        self.served, self.requests, self.answers = {}, [], {}
        self.trash = {}                             # Recoverable Items: id -> what was deleted
        self.files, self.short, self.broken = {}, set(), {}     # attachments that differ; wrong lists; errors

    def leased_clients(self, user_id):
        return [self]

    def folder(self, fid, name, parent=ROOT):
        self.names[fid] = (name, parent)

    def put(self, fid, *mids, unread=True):
        """New messages, or a new version of messages that are there."""
        for mid in mids:
            self.clock += 1
            self.live[mid] = SimpleNamespace(fid=fid, version=self.clock, unread=unread)
            self.history.setdefault(mid, []).append((self.clock, self.live[mid]))

    def delete(self, *mids):
        for mid in mids:
            self.clock += 1
            del self.live[mid]
            self.history[mid].append((self.clock, None))
            self.trash[f"r-{mid}"] = SimpleNamespace(fid="trash", version=self.clock, unread=False)

    async def get_mail_folder_tree(self, user_id, well_known_root=None, **kw):
        if well_known_root == "recoverableitemsroot":
            return {"trash": "/Deletions"}
        return await super().get_mail_folder_tree(user_id, well_known_root=well_known_root, **kw)

    async def list_messages_in_folder(self, user_id, fid, select=None):
        self.requests.append((fid, "all"))
        return [{**self._message(mid, m), "changeKey": str(m.version)} for mid, m in self.trash.items()]

    def at(self, mid, clock):
        """The message as it was at ``clock``: None = not there."""
        return next((m for t, m in reversed(self.history[mid]) if t <= clock), None)

    def path(self, fid):
        name, parent = self.names[fid]
        return ("" if parent == ROOT else self.path(parent)) + "/" + name

    def _message(self, mid, m):
        files = self.files.get(mid, [f"{mid}-file"] if mid.startswith("a") else [])
        return {"id": mid, "subject": f"{mid} v{m.version}", "parentFolderId": m.fid, "@odata.etag": f'W/"{m.version}"',
                "receivedDateTime": "2026-09-01T00:00:00Z", "hasAttachments": bool(files), "attachments": [{"id": f} for f in files],
                "isRead": not m.unread, "body": {"content": "x", "contentType": "text"}}

    # --- attachments, for the real reader (vault.real_attachments) ---
    def _list(self, mid):
        if error := self.broken.get("mailbox") or self.broken.get("list"):
            raise error
        if mid not in self.live:
            raise refused(404)
        return [] if mid in self.short else [
            {"id": a["id"], "@odata.type": "#microsoft.graph.fileAttachment", "name": a["id"], "size": 3, "contentType": "text/plain"}
            for a in self._message(mid, self.live[mid])["attachments"]]

    async def get_message_attachment_content(self, user_id, mid, aid):
        if error := self.broken.get("mailbox") or self.broken.get("content"):
            raise error
        if not any(a["id"] == aid for a in self._list(mid)):
            raise refused(404)
        return b"abc"

    async def batch(self, requests, **kw):
        out = {}
        for r in requests:
            mid = r.url.split("/messages/")[1].split("/")[0].split("?")[0]
            try:
                if "/attachments?" in r.url:
                    out[r.id] = BatchResponse(r.id, 200, {}, {"value": self._list(mid)})
            except httpx.HTTPStatusError as exc:
                out[r.id] = BatchResponse(r.id, exc.response.status_code, {}, {})
        return out

    async def _iter_pages(self, url, params=None, **kw):
        if url.endswith("/mailFolders/delta"):
            self.requests.append("folders")
            mine = lambda f: [m for m in self.live.values() if m.fid == f]
            yield {"value": [{"id": f, "displayName": n, "parentFolderId": p, "isHidden": False,
                              "totalItemCount": len(mine(f)), "unreadItemCount": sum(m.unread for m in mine(f))}
                             for f, (n, p) in self.names.items()], "@odata.deltaLink": "https://graph.invalid/folders"}
            return
        fid = url.split("/mailFolders/")[1].split("/")[0]
        since = self.served[url.split("cursor=")[1]] if "cursor=" in url else None
        self.requests.append((fid, since))
        if self.answers.get(fid):
            raise self.answers[fid].pop(0)
        now = {mid: m for mid, m in self.live.items() if m.fid == fid}
        token = f"{fid}-{sum(t.startswith(fid + '-') for t in self.served)}"
        self.served[token] = self.clock
        changed = [mid for mid, m in now.items() if since is None or m.version > since]
        gone = [] if since is None else [mid for mid in self.history if (was := self.at(mid, since)) and was.fid == fid and mid not in now]
        values = [self._message(mid, now[mid]) for mid in changed] + [{"id": mid, "@removed": {"reason": "deleted"}} for mid in gone]
        yield {"value": values, "@odata.deltaLink": f"{self.GRAPH_URL}/users/u/mailFolders/{fid}/messages/delta?cursor={token}"}

    async def _get(self, url, params=None, **kw):
        if "/beta/" in url:
            return {"value": []}
        mid, _, part = url.rsplit("/messages/", 1)[1].partition("/")
        if part == "attachments":
            return {"value": self._list(mid)}
        if "mailbox" in self.broken:
            raise self.broken["mailbox"]
        mails = {**self.trash, **self.live}
        if mid not in mails:
            raise refused(404)
        return {**self._message(mid, mails[mid]), "changeKey": str(mails[mid].version)}


CARRY_CLAIMED_EARLIER = text("""UPDATE snapshots SET extra_data = jsonb_set(extra_data::jsonb, '{mail_union_carry_claimed_at}',
    to_jsonb(to_char((extra_data->>'mail_union_carry_claimed_at')::timestamp - make_interval(secs => :s), 'YYYY-MM-DD HH24:MI:SS')))::json
    WHERE extra_data->>'mail_union_carry_claimed_at' IS NOT NULL""")


def refused(status, code=None):
    """Only this code says that the message is gone; a mailbox that is away for a while answers 404 as well."""
    request = httpx.Request("GET", "https://graph.invalid")
    return httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(
        status, json={"error": {"code": code or ("ErrorItemNotFound" if status == 404 else "x"), "message": "no"}}, request=request))


class Vault:
    """Runs backups of the mailbox, each turn in a new worker, and reads the result."""

    def __init__(self, store, mod, worker, graph, monkeypatch, messages):
        self.store, self.mod, self.worker, self.graph, self.mp, self.messages = store, mod, worker, graph, monkeypatch, messages
        self.turn, self.runner, self.shared = None, None, False
        self.stops, self.turns, self.meanwhile, self.later = 0, 0, (), 40       # seconds until the next worker

    # --- a worker that stops -------------------------------------------------------------------------------------
    def stop_at(self, name, when="before", nth=1, times=1, change=None, lost=False, only=None):
        """Stop the worker before / after the ``nth`` call of this step. ``lost``: the process is gone, nothing of its
        own clean-up runs. ``change``: what happens in the mailbox until the next worker takes over. In the closing step
        with a time limit (``limit``) the worker is not stopped: the step hangs until the limit cuts it off."""
        target = self.worker if hasattr(self.worker, name) else self.mod
        real, calls = getattr(target, name), []

        async def step(*args, **kwargs):
            if self.limited and not provider_work._SETTLING.get() and not copy_workflow._PARENT_SETTLEMENT.get():
                return await real(*args, **kwargs)
            calls.append(1)
            if len(calls) < nth or self.stops >= times or self.runner._closing or (only and not only(kwargs)):
                return await real(*args, **kwargs)
            self.stops += 1
            self.runner._closing = not self.limited
            if when == "after":
                await real(*args, **kwargs)
            if change and self.stops == 1:
                change(self.graph)
            self.lost = lost
            if not self.limited:
                self.turn.cancel()
            await asyncio.sleep(60)
        self.mp.setattr(target, name, step)
        self.stops, self.noted = 0, real

    def real_attachments(self):
        """The worker's own readers instead of the simple ones."""
        del self.worker._usermail_backup_attachments, self.worker._backup_message_attachments

    def just_before(self, name, change):
        """``change`` happens in the mailbox right before this step."""
        target = self.worker if hasattr(self.worker, name) else self.mod
        real, done = getattr(target, name), []

        async def step(*args, **kwargs):
            if not done:
                done.append(change(self.graph))
            return await real(*args, **kwargs)
        self.mp.setattr(target, name, step)

    limited = False

    def limit(self):
        """The closing step gets two seconds instead of 60. The last part leaves the closing to it."""
        self.limited, self.later, cut = True, 90, backup_settlement.run_callback
        self.mp.setattr(backup_settlement, "run_callback", lambda callback, work, seconds, renew=None: cut(
            callback, work, 2 if self.limited else seconds, renew))
        close = self.worker._finalize_partitioned_snapshot

        async def by_the_closing_step_only(*args, **kwargs):
            if self.limited and not provider_work._SETTLING.get() and not copy_workflow._PARENT_SETTLEMENT.get():
                return None
            return await close(*args, **kwargs)
        self.mp.setattr(self.worker, "_finalize_partitioned_snapshot", by_the_closing_step_only)

    def no_more_stops(self):
        self.limited, self.stops = False, 99

    async def _time_passes(self):
        """The next worker comes after the leases of the last one ran out."""
        async with self.store.factory.begin() as db:
            for table in ("provider_work", "snapshots", "snapshot_partitions", "jobs"):
                await db.execute(text(f"UPDATE {table} SET lease_expires_at = now() - interval '1 second' WHERE lease_expires_at IS NOT NULL"))
            await db.execute(text("UPDATE provider_work SET next_eligible_at = now() - interval '1 second'"))
            if self.stops:
                for statement in self.meanwhile:
                    await db.execute(text(statement))
                self.meanwhile = ()
            await db.execute(CARRY_CLAIMED_EARLIER, {"s": self.later})

    async def _one(self, call):
        self.lost = False
        kept = provider_work.suspend_current_work, provider_work.release_parent_settlement

        async def suspend(*args, **kwargs):
            if self.lost:
                raise provider_work.ProviderWorkConflict("the process is gone")
            return await kept[0](*args, **kwargs)

        async def release(*args, **kwargs):
            return False if self.lost else await kept[1](*args, **kwargs)
        provider_work.suspend_current_work, provider_work.release_parent_settlement = suspend, release
        self.turn = asyncio.create_task(call())
        try:
            return await self.turn
        except asyncio.CancelledError:
            return "stopped"
        except Exception:       # the run's status tells; a worker logs it and goes on
            return "failed"
        finally:
            provider_work.suspend_current_work, provider_work.release_parent_settlement = kept

    async def run(self, **message):
        """One backup, until nobody has anything left to do for it."""
        return await self.go_on(await self.start(**message))

    async def start(self, **message):
        await copy_workflow.initialize_copy_guards(self.store.factory)      # as a worker does when it starts
        job_id = uuid4()
        async with self.store.factory.begin() as db:
            db.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=self.store.tenant,
                              resource_id=self.store.resource, status=models.JobStatus.RUNNING))
        await self.worker.process_backup_message({"jobId": str(job_id), "tenantId": str(self.store.tenant),
                                                  "resourceId": str(self.store.resource), "type": "INCREMENTAL", **message})
        return job_id

    async def go_on(self, job_id, until_stopped=False):
        self.turns = 0
        while await self._open(job_id) and not (until_stopped and self.stops):
            self.turns += 1
            assert self.turns < (25 if self.limited else 60), "the run never ends"
            await self._time_passes()
            self.runner = ProviderWorkRunner(self.store.factory, self.worker.resume_provider_work, self.worker._settle_provider_parent)
            await self._one(self.runner.run_once)
            if not self.runner._closing:
                await self._one(self._settle)
            if not self.runner._closing and copy_workflow._PROTOCOL_MODE.get():
                await CopyWorkRunner(self.store.factory, self.worker.resume_copy_workflow).run_once()
            while self.messages:
                await self.worker.process_backup_message(self.messages.pop(0))
        return await self.point(job_id)

    async def _open(self, job_id):
        async with self.store.factory() as db:
            if (await db.get(models.Job, job_id)).status == models.JobStatus.CANCELLED:
                return False
            return await db.scalar(text("SELECT " + " OR ".join(
                f"EXISTS (SELECT 1 FROM {table} WHERE job_id = :j AND (state IN ('WAITING', 'DRAINING', 'RESUMING') "
                "OR parent_settle_pending))" for table in ("provider_work", "copy_workflows"))), {"j": job_id})

    async def _settle(self):
        try:
            return await self.runner.settle_once()
        except TimeoutError:
            return "timed out"

    # --- what the customer has afterwards ------------------------------------------------------------------------
    async def point(self, job_id):
        async with self.store.factory() as db:
            snap = (await db.scalars(select(models.Snapshot).filter_by(job_id=job_id))).one()
            job = await db.get(models.Job, job_id)
            rows = (await db.execute(text(
                "SELECT item_type, external_id, folder_path, metadata->'raw'->>'subject' AS subject, "
                "metadata->>'attachments_skipped' AS note, COALESCE(metadata->>'source_mailbox', 'primary') AS source FROM snapshot_items_effective(:s) "
                "WHERE NOT is_deleted"), {"s": snap.reuse_of_snapshot_id or snap.id})).all()
            cursors = {f: self.graph.served[t.split("cursor=")[1]] for f, t in (await db.execute(
                select(models.MailFolderDelta.folder_id, models.MailFolderDelta.delta_token))).all()}
        twice = [k for k, n in Counter((r.item_type, r.external_id) for r in rows).items() if n > 1]
        assert not twice, f"stored twice: {twice}"
        notes = {r.external_id: r.note for r in rows if r.note}
        trash = {r.external_id for r in rows if r.source == "recoverable" and r.item_type == "EMAIL"}
        rows = [r for r in rows if r.source == "primary" and r.external_id.split("::")[0] not in trash]
        return SimpleNamespace(
            job_id=job_id, trash=trash, notes=notes, id=snap.id, status=snap.status.value, job=job.status.value, extra=snap.extra_data or {}, items=snap.item_count,
            mails={r.external_id: int(r.subject.rsplit(" v", 1)[1]) for r in rows if r.item_type == "EMAIL"},
            folders={r.external_id: r.folder_path for r in rows if r.item_type == "EMAIL"},
            attachments={r.external_id.split("::")[0] for r in rows if r.item_type == "EMAIL_ATTACHMENT"}, cursors=cursors)

    def check_cursors(self, point):
        """No cursor is past a change this restore point does not contain."""
        g = self.graph
        for fid, clock in point.cursors.items():
            for mid in g.history:
                then = g.at(mid, clock)
                if then and then.fid == fid:
                    now = g.at(mid, g.clock)
                    if now and now.fid == fid:
                        assert point.mails.get(mid, 0) >= then.version, f"{fid}: the cursor is past {mid} v{then.version}, stored: {point.mails.get(mid)}"
                elif mid in point.mails and point.folders[mid] == g.path(fid) and any(t <= clock for t, _ in g.history[mid]):
                    raise AssertionError(f"{fid}: the cursor is past the deletion of {mid}, which is still shown")

    def check_equal(self, point):
        """The restore point is the mailbox."""
        live = {mid: m.version for mid, m in self.graph.live.items()}
        assert {"deleted but shown": sorted(set(point.mails) - set(live)), "missing": sorted(set(live) - set(point.mails)),
                "old version": sorted(m for m in live if point.mails.get(m, live[m]) != live[m]),
                "attachment missing": sorted(m for m in live if m.startswith("a") and m not in point.attachments)} == {
            "deleted but shown": [], "missing": [], "old version": [], "attachment missing": []}


def open_vault(store, mod, monkeypatch, graph):
    @asynccontextmanager
    async def slot(key, **kwargs):
        async with store.factory() as session:
            yield session
    monkeypatch.setenv("PROVIDER_WORK_ENABLED", "true")     # the defaults outside the tests
    monkeypatch.setenv("COPY_WORK_ENABLED", "true")
    monkeypatch.setenv("MAIL_ATTACHMENT_CROSS_MAILBOX_REUSE", "false")
    monkeypatch.setattr(copy_workflow, "_COPY_GUARDS_ACTIVE", False)
    monkeypatch.setattr(provider_work, "_GUARDS", False)
    monkeypatch.setattr(copy_workflow, "async_session_factory", store.factory)
    monkeypatch.setattr(mod, "async_session_factory", store.factory)
    monkeypatch.setattr("shared.database.async_session_factory", store.factory)
    monkeypatch.setattr(mod, "carry_forward_slot_session", slot)
    monkeypatch.setattr(mod, "_mail_persist_db_sem", None, raising=False)
    monkeypatch.setattr(router, "_active_backend_id", str(store.backend))
    monkeypatch.setattr(mod, "upload_blob_with_retry", AsyncMock(return_value={"success": True}))
    monkeypatch.setattr(mod, "azure_storage_manager", SimpleNamespace(
        get_shard_for_resource=lambda *a: None, get_container_name=lambda *a: "email",
        build_blob_path=lambda *parts, **kw: "/".join(map(str, parts))))
    worker = mod.BackupWorker.__new__(mod.BackupWorker)
    worker.worker_id = "interrupted-mail"
    worker._heartbeat = SimpleNamespace(worker_uuid=uuid4())
    worker.get_graph_client = AsyncMock(return_value=graph)
    worker.get_sla_policy = AsyncMock(return_value=None)
    worker.audit_logger = SimpleNamespace(log=AsyncMock())
    worker._tenant_backup_semaphores, worker._tenant_sem_lock = {}, asyncio.Lock()
    worker._store_attachment_links = AsyncMock()

    async def files(snapshot, wanted):
        await mod._save_mail_attachment_items([models.SnapshotItem(id=uuid4(), snapshot_id=snapshot.id, tenant_id=store.tenant,
            backend_id=store.backend, external_id=f"{m['id']}::file", parent_external_id=m["id"], item_type="EMAIL_ATTACHMENT",
            name="file", content_size=3, blob_path="file", extra_data={"parent_item_id": m["id"], "resolved": True}) for m in wanted])

    async def of_a_user(graph_client, resource, snapshot, tenant, user_id, wanted, **kwargs):
        await files(snapshot, wanted)
        return [], 0

    async def of_a_shared_mailbox(graph_client, resource, snapshot, tenant, container, shard, wanted, **kwargs):
        await files(snapshot, wanted)
        return len(wanted), 0
    worker._usermail_backup_attachments, worker._backup_message_attachments = of_a_user, of_a_shared_mailbox
    messages = []

    async def publish(queue, message, **kwargs):
        if queue == "backup.mail_partition":
            messages.append(message)
    monkeypatch.setattr(mod.message_bus, "publish", publish)
    return Vault(store, mod, worker, graph, monkeypatch, messages)


def a_mailbox():
    graph = Mailbox()
    graph.folder("inbox", "Inbox")
    graph.folder("sub", "Projects", "inbox")
    graph.folder("quiet", "Quiet")
    graph.put("inbox", *[f"i{n}" for n in range(40)], "a0", unread=False)
    graph.put("sub", *[f"p{n}" for n in range(20)], unread=False)
    graph.put("quiet", *[f"q{n}" for n in range(20)], unread=False)
    return graph


@pytest_asyncio.fixture
async def vault(store, worker_module, monkeypatch):
    async with store.factory.begin() as db:
        await db.execute(text("ALTER TABLE snapshot_items ALTER COLUMN backend_id DROP NOT NULL"))
        await db.execute(text("UPDATE resources SET type = 'USER_MAIL', status = 'ACTIVE', display_name = 'Synthetic mail', "
                              "metadata = '{\"user_id\": \"u\"}'"))
    return open_vault(store, worker_module, monkeypatch, a_mailbox())


def a_day_of_mail(g):
    """Between two backups: new mail (one with an attachment), deletions, an edited draft and a move."""
    g.put("inbox", "i-new", "a-new")
    g.put("sub", "p-new")
    g.put("inbox", "i5")
    g.delete("i1", "i2", "p1")
    g.delete("i7")              # moved: a new id in the other folder, as Microsoft does it
    g.put("sub", "i7-moved")


def while_nobody_works(g):
    """Between the stopped worker and the next one."""
    g.delete("i3", "p3")
    g.put("inbox", "i-late", "i-later", "i5")
    g.put("quiet", "q-late")
    g.delete("q1")
    if "i-new" in g.live:       # came after the last backup, gone again: Microsoft need not name it
        g.delete("i-new")


CHANGE = {"nothing_changes_meanwhile": None, "mailbox_changes_meanwhile": while_nobody_works}


async def the_next_backups_are_right(vault, monkeypatch, interrupted, start, before):
    """What must hold for the interrupted restore point and for the two backups after it."""
    if interrupted.status in ("COMPLETED", "PARTIAL"):
        vault.check_cursors(interrupted)
        shown = set(interrupted.mails)
        ghosts = {m for m in shown if m not in start and vault.graph.at(m, before) is None and m not in vault.graph.live}
        assert not ghosts, f"deleted before the run, shown in it: {sorted(ghosts)}"
        still = {m for m in start if m in vault.graph.live}
        assert still <= shown, f"missing in the interrupted run: {sorted(still - shown)}"
    nxt = await vault.run()
    assert (nxt.status, nxt.job) == ("COMPLETED", "COMPLETED")
    vault.check_cursors(nxt)
    assert set(nxt.mails) == set(vault.graph.live), (
        f"next backup: deleted but shown {sorted(set(nxt.mails) - set(vault.graph.live))}, missing {sorted(set(vault.graph.live) - set(nxt.mails))}")
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")       # an edit changes no folder count: the daily rescan finds it
    vault.check_equal(await vault.run())


ONE_TURN = {
    "while the folders are read": ("_bulk_upsert_snapshot_items", "after"),
    "before the carry": ("_usermail_recoverable_tier", "before"),
    "after the carry": ("_carry_forward_prior_mail_snapshot_items", "after"),
    "before the cursors move": ("_persist_mail_delta_state", "before"),
    "after the cursors moved": ("_persist_mail_delta_state", "after"),
    "before the attachments": ("_usermail_backup_attachments", "before"),
    "after the attachments": ("_usermail_backup_attachments", "after"),
    "before the status is written": ("_settle_inline_snapshot_finalize", "before"),
    "after the status is written": ("update_resource_backup_info", "before"),
    "at the very end": ("_store_attachment_links", "before"),
}


@pytest.mark.parametrize("change", CHANGE)
@pytest.mark.parametrize("step", ONE_TURN)
async def test_a_mailbox_stopped_at_any_step_is_finished_without_a_wrong_message(vault, monkeypatch, step, change):
    vault.check_equal(await vault.run())
    a_day_of_mail(vault.graph)
    start, before = set(vault.graph.live), vault.graph.clock
    vault.stop_at(*ONE_TURN[step], change=CHANGE[change])

    interrupted = await vault.run()

    assert vault.stops == 1, "the worker was never stopped"
    assert (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


IN_PARTS = {
    "after the parts are handed out": ("_fanout_mail_partitions", "after"),
    "while a part reads its folders": ("_bulk_upsert_snapshot_items", "after"),
    "before a part notes its deletions": ("_record_shard_carry_inputs", "before"),
    "after a part noted its deletions": ("_record_shard_carry_inputs", "after"),
    "before a part moves its cursors": ("_persist_mail_delta_state", "before"),
    "after a part moved its cursors": ("_persist_mail_delta_state", "after"),
    "before a part's attachments": ("_usermail_backup_attachments", "before"),
    "after a part's attachments": ("_usermail_backup_attachments", "after"),
    "before a part is marked done": ("_settle_partition_outcome", "before"),
    "after a part is marked done": ("_settle_partition_outcome", "after"),
    "before the closing step": ("_settle_provider_parent", "before"),
    "before the carry is claimed": ("_carry_forward_partitioned_user_mail", "before"),
    "before the copy": ("_carry_forward_prior_mail_snapshot_items", "before"),
    "after the copy": ("_carry_forward_prior_mail_snapshot_items", "after"),
    "after the carry is closed": ("_rewind_if_superseded_by_newer_prior", "before"),
    "after the carry": ("_carry_forward_partitioned_user_mail", "after"),
    "before the totals are written": ("_compute_snapshot_delta_from_prior", "before"),
    "after the totals are written": ("update_resource_backup_info", "before"),
    "before the job is closed": ("update_job_status", "before"),
}


@pytest.mark.parametrize("change", CHANGE)
@pytest.mark.parametrize("step", IN_PARTS)
async def test_a_mailbox_in_parts_stopped_at_any_step_is_finished_without_a_wrong_message(vault, monkeypatch, step, change):
    vault.check_equal(await vault.run())
    a_day_of_mail(vault.graph)
    start, before = set(vault.graph.live), vault.graph.clock
    monkeypatch.setattr(vault.mod.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    vault.stop_at(*IN_PARTS[step], change=CHANGE[change])

    interrupted = await vault.run()

    assert vault.stops == 1, "the worker was never stopped"
    assert (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


SHARED = {
    "while the folders are read": ("_bulk_upsert_snapshot_items", "after"),
    "after the attachments": ("_backup_message_attachments", "after"),
    "before the carry": ("_carry_forward_prior_mail_snapshot_items", "before"),
    "after the carry": ("_carry_forward_prior_mail_snapshot_items", "after"),
    "before the cursors move": ("_persist_mail_delta_state", "before"),
    "after the cursors moved": ("_persist_mail_delta_state", "after"),
    "before the status is written": ("complete_snapshot", "before"),
    "after the status is written": ("complete_snapshot", "after"),
}


@pytest.mark.parametrize("change", CHANGE)
@pytest.mark.parametrize("step", SHARED)
async def test_a_shared_mailbox_stopped_at_any_step_is_finished_without_a_wrong_message(vault, monkeypatch, step, change):
    await shared_mailbox(vault)
    vault.check_equal(await vault.run())
    a_day_of_mail(vault.graph)
    start, before = set(vault.graph.live), vault.graph.clock
    vault.stop_at(*SHARED[step], change=CHANGE[change])

    interrupted = await vault.run()

    assert vault.stops == 1, "the worker was never stopped"
    assert (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


@pytest.mark.parametrize("change", CHANGE)
@pytest.mark.parametrize("step", ["after the carry", "before the status is written"])
@pytest.mark.parametrize("carry", ["copied in full", "pointer to an unchanged backup"])
async def test_the_other_two_ways_to_carry_mail_over(vault, monkeypatch, carry, step, change):
    """A mailbox that changed too much is copied in full; one that did not change points at the last backup."""
    vault.check_equal(await vault.run())
    if carry == "copied in full":
        monkeypatch.setenv("MAIL_OVERLAY_ENABLED", "false")
        a_day_of_mail(vault.graph)
        steps = ONE_TURN
    else:
        monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
        steps = {**ONE_TURN, "after the carry": ("_persist_mail_delta_state", "before")}
    start, before = set(vault.graph.live), vault.graph.clock
    vault.stop_at(*steps[step], change=CHANGE[change])

    interrupted = await vault.run()

    assert vault.stops == 1 and (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


@pytest.mark.parametrize("parts", [False, True], ids=["one turn", "in parts"])
async def test_a_worker_that_is_gone_without_a_word(vault, monkeypatch, parts):
    """Killed, not stopped: its lease runs out and nothing was handed back. Three times in one run."""
    vault.check_equal(await vault.run())
    a_day_of_mail(vault.graph)
    start, before = set(vault.graph.live), vault.graph.clock
    if parts:
        monkeypatch.setattr(vault.mod.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    vault.stop_at("_usermail_backup_attachments", "before", times=3, change=while_nobody_works, lost=True)

    interrupted = await vault.run()

    assert vault.stops == 3 and (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


async def shared_mailbox(vault):
    async with vault.store.factory.begin() as db:
        await db.execute(text("UPDATE resources SET type = 'SHARED_MAILBOX', external_id = 'u'"))


KINDS = ["one turn", "in parts", "shared mailbox"]


async def up_to_the_second_backup(vault, monkeypatch, kind, first=False):
    """The run to come is the mailbox's second one, or its first one."""
    if kind == "shared mailbox":
        await shared_mailbox(vault)
    if not first:
        vault.check_equal(await vault.run())
        a_day_of_mail(vault.graph)
    if kind == "in parts":
        monkeypatch.setattr(vault.mod.settings, "MAIL_PARTITION_MIN_ITEMS", 1)


def the_code_fails(vault):
    name = "_backup_message_attachments" if vault.shared else "_usermail_backup_attachments"
    real = getattr(vault.worker, name)
    setattr(vault.worker, name, AsyncMock(side_effect=RuntimeError("a defect")))
    return lambda: setattr(vault.worker, name, real)


def the_store_is_full(vault):
    vault.mod.upload_blob_with_retry.return_value = {"success": False, "error": "no space"}
    return lambda: setattr(vault.mod.upload_blob_with_retry, "return_value", {"success": True})


AT_THE_ATTACHMENTS = {
    "the list is refused": lambda v: (v.graph.broken.update(list=refused(500)), v.graph.broken.clear)[1],
    "a file is refused": lambda v: (v.graph.broken.update(content=refused(500)), v.graph.broken.clear)[1],
    "the store is full": the_store_is_full,
    "the code fails": the_code_fails,
}


@pytest.mark.parametrize("first", [True, False], ids=["first backup", "later backup"])
@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("failure", AT_THE_ATTACHMENTS)
async def test_what_a_run_listed_before_its_attachments_failed_is_in_the_next_one(vault, monkeypatch, failure, kind, first):
    """Upgrade rehearsal 2026-12-24: a first backup failed at one attachment. The retry was COMPLETED with 266 of 9,048
    mails, and so was every run after it: the cursors had moved before the attachments were read."""
    vault.real_attachments()
    vault.shared = kind == "shared mailbox"
    await up_to_the_second_backup(vault, monkeypatch, kind, first)
    repaired = AT_THE_ATTACHMENTS[failure](vault)

    broken = await vault.run()

    assert broken.status in ("FAILED", "PARTIAL"), broken.status
    if broken.status == "PARTIAL":
        vault.check_cursors(broken)
    repaired()
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    nxt = await vault.run()
    vault.check_cursors(nxt)
    vault.check_equal(nxt)
    assert nxt.status == "COMPLETED"
    vault.check_equal(await vault.run())


@pytest.mark.parametrize("kind", KINDS)
async def test_no_cursor_moves_before_the_attachments_are_stored(vault, monkeypatch, kind):
    await up_to_the_second_backup(vault, monkeypatch, kind, first=True)
    vault.check_equal(await vault.run())
    async with vault.store.factory() as db:
        before = dict((await db.execute(text("SELECT folder_id, delta_token FROM mail_folder_delta"))).all())
    a_day_of_mail(vault.graph)
    vault.stop_at("_backup_message_attachments" if kind == "shared mailbox" else "_usermail_backup_attachments")

    await vault.go_on(await vault.start(), until_stopped=True)

    assert vault.stops == 1
    async with vault.store.factory() as db:
        assert before and before == dict((await db.execute(text("SELECT folder_id, delta_token FROM mail_folder_delta"))).all())


@pytest.mark.parametrize("kind", ["one turn", "shared mailbox"])
async def test_a_run_nobody_could_finish_after_its_cursors_moved(vault, monkeypatch, kind):
    """The worker is gone between the cursors and the status, and the run is given up: the next one reads anew."""
    await up_to_the_second_backup(vault, monkeypatch, kind)
    vault.stop_at("complete_snapshot" if kind == "shared mailbox" else "_settle_inline_snapshot_finalize", "before", lost=True)
    job = await vault.start()
    await vault.go_on(job, until_stopped=True)
    async with vault.store.factory.begin() as db:
        for statement in ("UPDATE provider_work SET state = 'FAILED', parent_settle_pending = false, completed_at = now() WHERE state = 'RESUMING'",
                          "UPDATE snapshots SET status = 'FAILED', completed_at = now(), lease_owner_id = NULL WHERE status = 'IN_PROGRESS'",
                          "UPDATE jobs SET status = 'FAILED' WHERE status = 'RUNNING'"):
            await db.execute(text(statement))
    lost = await vault.point(job)

    assert lost.status == "FAILED" and lost.cursors["inbox"] > 82
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    vault.check_equal(await vault.run())


@pytest.mark.parametrize("kind", KINDS)
async def test_a_run_cancelled_after_its_cursors_moved(vault, ops, monkeypatch, kind):
    """Its worker is gone between the cursors and the status, then somebody presses Cancel: the row is removed, and with it
    the only sign that those cursors are ahead."""
    await up_to_the_second_backup(vault, monkeypatch, kind)
    vault.stop_at({"in parts": "_carry_forward_partitioned_user_mail", "shared mailbox": "complete_snapshot"}.get(kind, "_settle_inline_snapshot_finalize"),
                  "before", lost=True)
    job = await vault.start()
    await vault.go_on(job, until_stopped=True)
    lost = await vault.point(job)
    assert vault.stops == 1 and lost.cursors["inbox"] > 82

    await ops.cancel(job)
    await ops.sweep()

    assert await ops.row(models.Snapshot, lost.id) is None
    vault.no_more_stops()
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    nxt = await vault.run()
    vault.check_equal(nxt)
    assert nxt.status == "COMPLETED"


async def test_a_failed_run_that_could_not_give_its_cursors_back(vault, ops, monkeypatch):
    """The database refuses the status and the giving back. The row stays, also after the clean-up of cancelled runs, and
    the next run sees to it."""
    await up_to_the_second_backup(vault, monkeypatch, "one turn")
    w, broke = vault.worker, AsyncMock(side_effect=RuntimeError("the connection broke"))
    with monkeypatch.context() as here:
        here.setattr(w, "_settle_inline_snapshot_finalize", broke)
        here.setattr(w, "_rewind_partitioned_mail_state", AsyncMock(return_value=False))
        here.setattr(w, "_append_resource_pending_evictions", AsyncMock())
        failed = await vault.run()
    assert failed.status == "FAILED" and failed.cursors["inbox"] > 82

    await ops.sweep()

    assert (await ops.row(models.Snapshot, failed.id)).status == models.SnapshotStatus.FAILED
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    nxt = await vault.run()
    vault.check_equal(nxt)
    assert nxt.status == "COMPLETED"


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("gone", ["the message", "its attachment", "the message, while the file is read"])
async def test_mail_deleted_while_it_is_backed_up(vault, monkeypatch, gone, kind):
    """The user deletes a message, or takes the attachment out of it, after its folder was read. That is no failure: the
    restore point has the message as it was listed, with a note, and the next one what became of it."""
    vault.real_attachments()
    await up_to_the_second_backup(vault, monkeypatch, kind)
    listed = "_backup_message_attachments" if kind == "shared mailbox" else "_usermail_backup_attachments"

    def change(g):
        if gone == "the message":
            g.delete("a-new")
        elif gone == "its attachment":
            g.files["a-new"] = []
            g.put("inbox", "a-new")
        else:
            real = g.get_message_attachment_content

            async def deleted_first(user_id, mid, aid):
                if mid == "a-new" and mid in g.live:
                    g.delete("a-new")
                return await real(user_id, mid, aid)
            g.get_message_attachment_content = deleted_first
    vault.just_before(listed, change)

    point = await vault.run()

    assert (point.status, point.job) == ("COMPLETED", "COMPLETED")
    assert "a-new" in point.mails and "a-new" not in point.attachments
    assert list(point.notes) == ["a-new"]
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    nxt = await vault.run()
    vault.check_cursors(nxt)
    assert set(nxt.mails) == set(vault.graph.live) and nxt.status == "COMPLETED"


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("failure", ["list", "content"])
async def test_a_message_with_a_gap_that_is_gone_is_no_error(vault, monkeypatch, failure, kind):
    """The last backup could not read its attachment. Before the next one the user deletes or moves the message: there is
    nothing to note at a message that this restore point does not have."""
    vault.real_attachments()
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    await up_to_the_second_backup(vault, monkeypatch, kind)
    vault.graph.put("inbox", "a-deleted", "a-moved", "i-deleted")
    vault.graph.broken[failure] = refused(500)
    for _ in range(2):          # the first one may fail, the second names what it cannot read
        gap = await vault.run()
    assert gap.status == "PARTIAL"
    vault.graph.broken.clear()
    vault.graph.delete("a-deleted", "a-moved", "i-deleted")
    vault.graph.put("sub", "a-moved-new-id", "a-fresh")

    point = await vault.run()

    vault.check_equal(point)
    assert (point.status, point.job) == ("COMPLETED", "COMPLETED")


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("failure", ["list", "content"])
async def test_new_mail_of_a_backup_with_a_gap_is_deleted_before_the_next(vault, monkeypatch, failure, kind):
    """Microsoft does not name the deletion of a mail that the cursor never gave (asked 2026-12-25). A restore point that
    has mail its cursors do not know shows it for ever, once it is deleted."""
    vault.real_attachments()
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    monkeypatch.setenv("MAIL_ATTACHMENT_HEAL_MAX", "1")
    await up_to_the_second_backup(vault, monkeypatch, kind)
    for broken in (1, 5):       # so few that the run names them; more than one run catches up on
        vault.graph.put("inbox", *[f"a-gap-{broken}-{n}" for n in range(broken)], f"i-soon-gone-{broken}")
        vault.graph.broken[failure] = refused(500)
        await vault.run()
        vault.graph.broken.clear()
        vault.graph.delete(f"i-soon-gone-{broken}")
        for _ in range(6):
            nxt = await vault.run()
        assert nxt.status == "COMPLETED"
        vault.check_equal(nxt)


@pytest.mark.parametrize("cancelled", [False, True])
async def test_a_cancel_during_the_closing_step_stops_the_cursors_of_a_failed_part(vault, monkeypatch, cancelled):
    """The cancel has given the cursors back. The closing step must not move them again."""
    vault.real_attachments()
    monkeypatch.setenv("MAIL_ATTACHMENT_HEAL_MAX", "1")
    await up_to_the_second_backup(vault, monkeypatch, "in parts")
    vault.graph.put("inbox", *[f"a-gap-{n}" for n in range(5)])
    vault.graph.broken["list"] = refused(500)
    move, cursors = vault.worker._move_cursors_of_failed_parts, []

    async def inbox():
        async with vault.store.factory() as db:
            return await db.scalar(text("SELECT delta_token FROM mail_folder_delta WHERE folder_id = 'inbox'"))

    async def cancelled_first(snapshot_id, *args):
        async with vault.store.factory.begin() as db:
            if cancelled:
                await db.execute(text("UPDATE jobs SET status = 'CANCELLED' WHERE id = (SELECT job_id FROM snapshots WHERE id = :s)"), {"s": snapshot_id})
            await db.execute(text("DELETE FROM mail_folder_delta"))
        await move(snapshot_id, *args)
        cursors.append(await inbox())
    vault.worker._move_cursors_of_failed_parts = cancelled_first

    await vault.run()

    assert len(cursors) == 1 and (cursors[0] is None) is cancelled


@pytest.mark.parametrize("kind", KINDS)
async def test_no_backup_is_completed_while_attachments_are_still_caught_up(vault, monkeypatch, kind):
    """An outage left more gaps than one backup closes. Until the last one is closed, each backup says so."""
    vault.real_attachments()
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    monkeypatch.setenv("MAIL_ATTACHMENT_HEAL_MAX", "3")
    await up_to_the_second_backup(vault, monkeypatch, kind)
    vault.graph.put("inbox", *[f"a-gap-{n}" for n in range(8)])
    vault.graph.broken["content"] = refused(500)
    await vault.run()
    vault.graph.broken.clear()
    said = []
    while "COMPLETED" not in said:
        point = await vault.run()
        said.append(point.status)
        missing = {m for m in vault.graph.live if m.startswith("a")} - point.attachments
        assert (point.status, point.job) == ("PARTIAL", "PARTIAL") or not missing, f"{point.status} with {len(missing)} missing"
        assert len(said) < 7


@pytest.mark.parametrize("kind", KINDS)
async def test_a_mailbox_that_is_away_has_not_deleted_its_mail(vault, monkeypatch, kind):
    """While it is moved, or without a licence for a day, Microsoft answers 404 for all of it. That is not "deleted"."""
    vault.real_attachments()
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    await up_to_the_second_backup(vault, monkeypatch, kind)
    vault.graph.broken["mailbox"] = refused(404, "MailboxNotEnabledForRESTAPI")

    away = await vault.run()

    assert away.status in ("FAILED", "PARTIAL") and "message_deleted" not in away.notes.values()
    vault.graph.broken.clear()
    nxt = await vault.run()
    vault.check_equal(nxt)
    assert nxt.status == "COMPLETED"


@pytest.mark.parametrize("kind", KINDS)
async def test_a_file_that_is_missing_while_its_message_is_there(vault, monkeypatch, kind):
    """One file answers "not found". Whether the message was deleted, only the message can tell."""
    vault.real_attachments()
    await up_to_the_second_backup(vault, monkeypatch, kind)
    vault.graph.broken["content"] = refused(404)

    point = await vault.run()

    assert point.status in ("FAILED", "PARTIAL") and "message_deleted" not in point.notes.values()


async def test_the_reason_gives_the_number_and_the_limit(vault, monkeypatch):
    """More messages than one run catches up on."""
    vault.real_attachments()
    monkeypatch.setenv("MAIL_ATTACHMENT_HEAL_MAX", "4")
    await up_to_the_second_backup(vault, monkeypatch, "in parts", first=True)
    vault.graph.put("inbox", *[f"a{n}" for n in range(1, 12)])
    vault.graph.broken["list"] = refused(500)

    point = await vault.run()

    assert "attachments of 12 messages not read so far, and one run catches up on 4" in point.extra["degraded_reason"]


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("deleted_in", ["f1", "f2"])
async def test_two_folders_with_one_path(vault, monkeypatch, kind, deleted_in):
    """A folder may be called "Client/2026", beside a folder "2026" in "Client". What a later turn did not find in the
    one must not be removed from the other."""
    g = vault.graph
    g.folder("f1", "Client/2026", "inbox")
    g.folder("mid", "Client", "inbox")
    g.folder("f2", "2026", "mid")
    g.put("f1", "s1", "s2", "s3", unread=False)
    g.put("f2", "t1", "t2", "t3", unread=False)
    await up_to_the_second_backup(vault, monkeypatch, kind)
    g.put("f1", "s-new")
    g.put("f2", "t-new")
    g.delete("s1" if deleted_in == "f1" else "t1")
    vault.stop_at(*{"in parts": IN_PARTS, "shared mailbox": SHARED, "one turn": ONE_TURN}[kind][
        "before a part notes its deletions" if kind == "in parts" else "before the carry"])

    point = await vault.run()

    assert vault.stops == 1 and point.status == "COMPLETED"
    vault.check_equal(point)


@pytest.mark.parametrize("kind", ["one turn", "shared mailbox"])
async def test_a_worker_that_was_away_deletes_nothing_of_its_successor(vault, monkeypatch, kind):
    """It read a folder and stood still. Its successor stored a message that came since. Then it goes on to clean up."""
    from shared import mail_turn_resume
    await up_to_the_second_backup(vault, monkeypatch, kind)
    vault.stop_at("_carry_forward_prior_mail_snapshot_items")
    real, kept = mail_turn_resume.drop_mail_rows_not_listed, []
    ITS_ROWS = "FROM snapshot_items WHERE snapshot_id = :s AND external_id = 'i-of-the-successor'"

    async def later(session, snapshot_id, folder_id, folder_path, listed):
        if folder_id != "inbox" or kept:
            return await real(session, snapshot_id, folder_id, folder_path, listed)
        async with vault.store.factory.begin() as db:
            await db.execute(text("UPDATE provider_work SET generation = generation + 1 WHERE state = 'RESUMING'"))
            row = await db.scalar(select(models.SnapshotItem).where(
                models.SnapshotItem.snapshot_id == snapshot_id, models.SnapshotItem.external_id == "i-new"))
            columns = {c.key: getattr(row, c.key) for c in models.SnapshotItem.__mapper__.column_attrs}
            db.add(models.SnapshotItem(**{**columns, "id": uuid4(), "external_id": "i-of-the-successor"}))
        with pytest.raises(provider_work.ProviderWorkConflict):
            await real(session, snapshot_id, folder_id, folder_path, listed)
        await session.rollback()
        async with vault.store.factory.begin() as db:
            kept.append(await db.scalar(text("SELECT count(*) " + ITS_ROWS), {"s": snapshot_id}))
            await db.execute(text("DELETE " + ITS_ROWS), {"s": snapshot_id})
        raise provider_work.ProviderWorkConflict("taken over")
    monkeypatch.setattr(mail_turn_resume, "drop_mail_rows_not_listed", later)

    point = await vault.run()

    assert kept == [1] and vault.stops == 1
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    vault.check_cursors(point)
    vault.check_equal(await vault.run())


@pytest.mark.parametrize("kind", ["one turn", "in parts"])
@pytest.mark.parametrize("nth", [1, 3])
async def test_an_edit_between_two_turns_in_a_folder_read_by_date(vault, monkeypatch, kind, nth):
    """A big folder is read in slices of dates. The second turn reads the slices again: its version is the newer one."""
    g, settings = vault.graph, vault.mod.settings
    monkeypatch.setattr(settings, "MAIL_INTRA_FOLDER_MIN_BYTES", 1)
    monkeypatch.setattr(settings, "MAIL_INTRA_FOLDER_TARGET_BYTES", 1000)
    get, pages = g._get, g._iter_pages

    async def sizes(url, params=None, **kw):
        if "/beta/" in url:
            return {"value": [{"id": f, "sizeInBytes": 4000} for f, (_, parent) in g.names.items() if parent == ROOT]}
        return await get(url, params, **kw)

    async def slices(url, params=None, **kw):
        if url.endswith("/messages"):
            fid = url.split("/mailFolders/")[1].split("/")[0]
            g.requests.append((fid, "slice"))
            yield {"value": [g._message(mid, m) for mid, m in g.live.items() if m.fid == fid]}
            return
        async for page in pages(url, params, **kw):
            yield page
    monkeypatch.setattr(g, "_get", sizes)
    monkeypatch.setattr(g, "_iter_pages", slices)
    await up_to_the_second_backup(vault, monkeypatch, kind, first=True)
    vault.stop_at("_bulk_upsert_snapshot_items", "after", nth=nth,
                  change=lambda g: [g.put(g.live[mid].fid, mid) for mid in ("i3", "i4", "q3", "q4")])

    point = await vault.run()

    assert vault.stops == 1 and "slice" in {r[1] for r in g.requests if r != "folders"}
    vault.check_cursors(point)
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    vault.check_equal(await vault.run())


@pytest.mark.parametrize("kind", KINDS)
async def test_a_folder_that_is_read_on_in_the_middle_keeps_its_first_pages(vault, monkeypatch, kind):
    """The first turn stored a page and stopped, the second one goes on with the next page. That it was not given the
    messages of the first page does not say that they are gone."""
    g, rest = vault.graph, []
    await up_to_the_second_backup(vault, monkeypatch, kind, first=True)
    all_at_once = g._iter_pages

    async def two_pages(url, params=None, **kw):
        if url.endswith("page=2"):
            yield rest[0]
        elif "/mailFolders/inbox/" not in url or rest:
            async for page in all_at_once(url, params, **kw):
                yield page
        else:
            async for page in all_at_once(url, params, **kw):
                rest.append({**page, "value": page["value"][9:]})
                yield {"value": page["value"][:9], "@odata.nextLink": f"{g.GRAPH_URL}/users/u/mailFolders/inbox/messages/delta?page=2"}
                vault.stops, vault.runner._closing = 1, True
                vault.turn.cancel()
                await asyncio.sleep(60)
    monkeypatch.setattr(g, "_iter_pages", two_pages)

    point = await vault.run()

    assert rest and [r for r in g.requests if r[0] == "inbox"] == [("inbox", None)], "read from its start again"
    vault.check_equal(point)
    assert point.status == "COMPLETED"


LOST_MAIL = """
    INSERT INTO mail_folder_delta (resource_id, folder_id, delta_token, updated_at)
    SELECT s.resource_id, f.key, f.value->>'token', s.completed_at FROM snapshots s, LATERAL (
        SELECT * FROM jsonb_each(COALESCE(s.extra_data::jsonb->'mail_drained_folders', '{}'))
        UNION ALL SELECT * FROM jsonb_each(COALESCE(s.extra_data::jsonb->'mail_drained_with_deletions', '{}'))) f
    WHERE s.status = 'FAILED'
    ON CONFLICT (resource_id, folder_id) DO UPDATE SET delta_token = EXCLUDED.delta_token, updated_at = EXCLUDED.updated_at"""


@pytest.mark.parametrize("runs_since", [0, 1, 2])
@pytest.mark.parametrize("first", [True, False], ids=["first backup", "later backup"])
async def test_a_mailbox_that_lost_mail_to_an_older_build_is_listed_once_more(vault, monkeypatch, first, runs_since):
    """That build moved the cursors of a run that then failed. If it is the last run, this build's first one reads those
    folders from the start. If COMPLETED runs without that mail came after it, the nightly re-baseline takes the mailbox
    first (a few mailboxes a night), marked as a full inventory or not, and one full listing closes the gap. So does a full
    backup that somebody starts (``runs_since`` 1)."""
    await up_to_the_second_backup(vault, monkeypatch, "one turn", first)
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    repaired = the_code_fails(vault)
    assert (await vault.run()).status == "FAILED"
    repaired()
    async with vault.store.factory.begin() as db:
        await db.execute(text(LOST_MAIL))
    assert await tonight(vault) == []       # nothing after it yet: the next run sees to it
    full = {}
    with monkeypatch.context() as older_build:
        older_build.setattr(vault.worker, "_give_back_cursors_of_failed_runs", AsyncMock())
        for n in range(runs_since):         # every folder gets mail, so every cursor is saved again
            for fid in ("inbox", "sub", "quiet"):
                vault.graph.put(fid, f"{fid}-since-{n}")
            gap = await vault.run()
            assert gap.status == "COMPLETED" and set(vault.graph.live) - set(gap.mails)
            await a_day_goes_by(vault)

    if runs_since:
        vault.graph.put("inbox", "i-one-more")
        assert set(vault.graph.live) - set((await vault.run()).mails), "a cycle must not list everybody again"
        await a_day_goes_by(vault)
        if runs_since == 2:
            assert await tonight(vault) == [vault.store.resource]
        full = {"forceFullBackup": True}    # as the scheduler sends it

    vault.check_equal(await vault.run(**full))

    await a_day_goes_by(vault)
    if runs_since != 1:     # retention may remove the full listing before the failed run
        async with vault.store.factory.begin() as db:
            await db.execute(text("UPDATE snapshots SET extra_data = (extra_data::jsonb - 'mail_bootstrap_origin')::json"))
    assert await tonight(vault) == []
    vault.graph.requests.clear()
    vault.check_equal(await vault.run())
    assert not [r for r in vault.graph.requests if r[1] is None], "listed from the start again"


async def tonight(vault):
    """The mailboxes that the nightly re-baseline takes because mail is missing, on a resource with a policy."""
    from shared.mail_rebaseline import queue_rebaseline
    async with vault.store.factory.begin() as db:
        policy = await db.scalar(select(models.SlaPolicy.id))
        if policy is None:
            policy = uuid4()
            db.add(models.SlaPolicy(id=policy, tenant_id=vault.store.tenant, name="gold", enabled=True))
            await db.flush()
            await db.execute(text("UPDATE tenants SET status = 'ACTIVE'"))
            await db.execute(text("UPDATE resources SET sla_policy_id = :p"), {"p": policy})
        return await queue_rebaseline(db, limit=20, max_attempts=0)     # no try left for the other reason


async def a_day_goes_by(vault, hours=8):
    p = {"h": hours}
    async with vault.store.factory.begin() as db:
        await db.execute(text("UPDATE snapshots SET created_at = created_at - make_interval(hours => :h), completed_at = completed_at - make_interval(hours => :h)"), p)
        await db.execute(text("UPDATE mail_folder_delta SET updated_at = updated_at - make_interval(hours => :h)"), p)
        await db.execute(CARRY_CLAIMED_EARLIER, {"s": hours * 3600})


@pytest.mark.parametrize("healed_by", ["the next backup", "the night", "a full backup by hand"])
async def test_a_mailbox_in_parts_an_older_build_closed_without_its_unchanged_mail(vault, monkeypatch, healed_by):
    """COMPLETED, cut off before the copy, its cursors moved. No later backup copies from it, so what it had read is
    missing in them. A backup more than five hours later reads those folders from the start. If none came within a week,
    the nightly re-baseline takes the mailbox, once."""
    await up_to_the_second_backup(vault, monkeypatch, "in parts")
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    damaged = await vault.run()
    async with vault.store.factory.begin() as db:
        for statement in ("DELETE FROM snapshot_overlay_removals WHERE snapshot_id = :s", """
                DELETE FROM snapshot_items i USING snapshots t WHERE i.snapshot_id = :s AND t.id = :s AND EXISTS (SELECT 1 FROM snapshot_items b
                    WHERE b.snapshot_id <> :s AND b.external_id = i.external_id AND b.metadata::text = i.metadata::text)""", """
                UPDATE snapshots SET overlay_base_id = NULL, inventory_stamp = NULL, extra_data = (extra_data::jsonb - 'mail_carried'
                    || '{"mail_carry_forward_pending": true}')::json WHERE id = :s"""):
            await db.execute(text(statement), {"s": damaged.id})
    assert {"i-new", "a-new"} <= set((await vault.point(damaged.job_id)).mails) < set(vault.graph.live)
    vault.graph.put("inbox", "i-soon")
    if healed_by == "the next backup":
        await a_day_goes_by(vault)
    else:
        assert set(vault.graph.live) - set((await vault.run()).mails) >= {"i-new", "a-new"}, "soon after: taken for one still at work"
        assert await tonight(vault) == [], "a run in the next hours heals it"
        await a_day_goes_by(vault, 24 * 8)
        if healed_by == "the night":
            assert await tonight(vault) == [vault.store.resource]

    vault.check_equal(await vault.run(**({} if healed_by == "the next backup" else {"forceFullBackup": True})))

    for night in range(3):      # not again, also when retention has removed the full listing
        await a_day_goes_by(vault, 24 * 8)
        assert await tonight(vault) == [], f"night {night}"
        vault.check_equal(await vault.run())
        if night == 1 and healed_by == "the night":
            async with vault.store.factory.begin() as db:
                await db.execute(text("UPDATE snapshots SET extra_data = (extra_data::jsonb - 'mail_bootstrap_origin')::json"))


@pytest.mark.parametrize("kind", ["one turn", "shared mailbox"])
async def test_a_failed_run_of_this_build_costs_no_new_listing(vault, monkeypatch, kind):
    """Its cursors did not move: the next run asks from where the last good one ended."""
    vault.shared = kind == "shared mailbox"
    await up_to_the_second_backup(vault, monkeypatch, kind)
    repaired = the_code_fails(vault)
    assert (await vault.run()).status in ("FAILED", "PARTIAL")
    repaired()
    vault.graph.requests.clear()
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")

    vault.check_equal(await vault.run())

    assert not [r for r in vault.graph.requests if r[1] is None]
    assert await tonight(vault) == []


@pytest.mark.parametrize("kind", ["one turn", "in parts"])
@pytest.mark.parametrize("error", ["a wrong list", "an error of our own"])
async def test_a_message_that_cannot_be_read_fails_the_mailbox_once_and_is_named_after_that(vault, monkeypatch, kind, error):
    """Microsoft leaves out an attachment that the message still has, or our code fails at it. That is an error. If it
    stays so, the mailbox gets its restore points all the same: PARTIAL, naming it, until it can be read."""
    vault.real_attachments()
    await up_to_the_second_backup(vault, monkeypatch, kind)
    if error == "a wrong list":
        vault.graph.short.add("a-new")
        why = "mail attachment list omitted a known attachment"
    else:
        good, why = mail_raw.matches_expanded_attachments, "ZeroDivisionError"
        monkeypatch.setattr(mail_raw, "matches_expanded_attachments",
                            lambda message, listed: 1 / 0 if message["id"] == "a-new" else good(message, listed))

    wrong = await vault.run()

    assert wrong.status == ("FAILED" if kind == "one turn" else "PARTIAL")
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    for _ in range(3):
        still = await vault.run()
        vault.check_cursors(still)
        assert still.status == "PARTIAL" and set(still.mails) == set(vault.graph.live)
        assert f"attachments of 1 message(s) not read: {why}" in still.extra["degraded_reason"]
    vault.graph.short.clear()
    if error != "a wrong list":
        monkeypatch.setattr(mail_raw, "matches_expanded_attachments", good)
    right = await vault.run()
    vault.check_equal(right)
    assert right.status == "COMPLETED"


async def test_attachments_that_cannot_be_read_at_all_stay_an_error(vault, monkeypatch):
    """Not a message or two but more than one run catches up on: every run fails, and no cursor moves."""
    vault.real_attachments()
    first = await vault.run()
    vault.graph.put("inbox", *[f"a{n}" for n in range(1, 6)])
    monkeypatch.setenv("MAIL_ATTACHMENT_HEAL_MAX", "4")
    vault.graph.broken["list"] = refused(500)
    for _ in range(3):
        failed = await vault.run()
        assert failed.status == "FAILED" and failed.cursors == first.cursors
    vault.graph.broken.clear()
    vault.check_equal(await vault.run())


@pytest.mark.parametrize("how", ["cancelled", "the database refuses the status"])
async def test_a_run_lost_while_it_is_closed_gives_the_cursors_back(vault, how):
    """The cursors moved a moment before. No restore point holds the mail, so the next run reads the folders anew."""
    await vault.run()
    a_day_of_mail(vault.graph)
    real = vault.worker._settle_inline_snapshot_finalize

    async def lost(session, snap, resource):
        if how != "cancelled":
            raise RuntimeError("the connection broke")
        async with vault.store.factory.begin() as db:
            await db.execute(text("UPDATE jobs SET status = 'CANCELLED' WHERE id = :j"), {"j": snap.job_id})
        return await real(session, snap, resource)
    vault.worker._settle_inline_snapshot_finalize = lost
    failed = await vault.run()
    vault.worker._settle_inline_snapshot_finalize = real

    assert failed.status == "FAILED" and not {"inbox", "sub"} & set(failed.cursors)
    nxt = await vault.run()
    vault.check_cursors(nxt)
    assert (nxt.status, set(nxt.mails)) == ("COMPLETED", set(vault.graph.live))


@pytest.mark.parametrize("kind", ["one turn", "in parts", "shared mailbox"])
@pytest.mark.parametrize("carried", [True, False], ids=["the rest is carried", "nothing is carried yet"])
async def test_a_folder_that_could_not_be_read(vault, monkeypatch, kind, carried):
    """The first worker could not read a folder. Stopped after it carried the rest over: the restore point says PARTIAL
    and names the folder, whatever the second worker finds, and the folder's cursor stays. Stopped before that: the
    second worker reads the folder again, and nothing is missing."""
    if kind == "shared mailbox":
        await shared_mailbox(vault)
    first = await vault.run()
    a_day_of_mail(vault.graph)
    start, before = set(vault.graph.live), vault.graph.clock
    vault.graph.answers["sub"] = [refused(500)] * 9
    if kind == "in parts":
        monkeypatch.setattr(vault.mod.settings, "MAIL_PARTITION_MIN_ITEMS", 1)

    def it_can_be_read_again(g):
        g.answers.clear()
        while_nobody_works(g)
    vault.stop_at("_record_shard_carry_inputs" if kind == "in parts" else "_carry_forward_prior_mail_snapshot_items",
                  "after" if carried else "before", times=1 if carried else 9, change=it_can_be_read_again)
    if kind == "in parts" and carried:      # the part that has the folder
        real = vault.worker._record_shard_carry_inputs

        async def its_part(partition, **inputs):
            return await (real if inputs["lost_folders"] else noted)(partition, **inputs)
        noted = vault.noted
        vault.worker._record_shard_carry_inputs = its_part

    interrupted = await vault.run()

    assert vault.stops >= 1
    if carried:
        assert (interrupted.status, interrupted.job) == ("PARTIAL", "PARTIAL")
        assert "/Inbox/Projects" in interrupted.extra["degraded_reason"]
        assert interrupted.cursors["sub"] == first.cursors["sub"]
        vault.check_cursors(interrupted)
        monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
        vault.check_equal(await vault.run())
    else:
        assert (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
        await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


FIRST_BACKUP = [(parts, step) for parts, steps in {
    False: ["while the folders are read", "before the carry", "after the cursors moved", "before the attachments",
            "after the attachments", "before the status is written"],
    True: ["while a part reads its folders", "after a part noted its deletions", "after a part moved its cursors",
           "after a part's attachments", "before the carry is claimed", "after the carry"]}.items() for step in steps]


@pytest.mark.parametrize("parts,step", FIRST_BACKUP, ids=[f"{'parts' if p else 'one turn'}: {s}" for p, s in FIRST_BACKUP])
async def test_the_first_backup_of_a_mailbox(vault, monkeypatch, parts, step):
    if parts:
        monkeypatch.setattr(vault.mod.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    vault.graph.put("inbox", "i-new", "a-new")
    vault.stop_at(*(IN_PARTS if parts else ONE_TURN)[step], change=while_nobody_works)

    interrupted = await vault.run()

    assert vault.stops == 1 and (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    start = {m for m in vault.graph.live if vault.graph.history[m][0][0] <= 83}
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, 83)


@pytest.mark.parametrize("change", CHANGE)
@pytest.mark.parametrize("parts,step", [
    (False, "while the folders are read"), (False, "after the carry"), (False, "before the status is written"),
    (True, "after a part noted its deletions"), (True, "after a part's attachments")])
async def test_with_recoverable_items(vault, monkeypatch, parts, step, change):
    """What was deleted is backed up too, beside the mailbox, and a worker that takes over leaves it alone."""
    vault.worker.get_sla_policy = AsyncMock(return_value=models.SlaPolicy(id=uuid4(), backup_exchange_recoverable=True))
    vault.graph.delete("i30")
    assert (await vault.run()).trash == {"r-i30"}
    a_day_of_mail(vault.graph)
    start, before, trash = set(vault.graph.live), vault.graph.clock, set(vault.graph.trash)
    if parts:
        monkeypatch.setattr(vault.mod.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    vault.stop_at(*(IN_PARTS if parts else ONE_TURN)[step], change=CHANGE[change])

    interrupted = await vault.run()

    assert vault.stops == 1 and (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    assert trash <= interrupted.trash <= set(vault.graph.trash)
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


async def test_a_pointer_gets_no_recoverable_items_from_a_later_turn(vault, monkeypatch):
    """Nothing changed and Recoverable Items were empty: the run points at the last backup and owns nothing. A message
    deleted while no worker was there comes with the next backup."""
    vault.worker.get_sla_policy = AsyncMock(return_value=models.SlaPolicy(id=uuid4(), backup_exchange_recoverable=True))
    await vault.run()
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    vault.stop_at("_persist_mail_delta_state", "before", change=lambda g: g.delete("i30"))

    pointer = await vault.run()

    async with vault.store.factory() as db:
        assert (await db.get(models.Snapshot, pointer.id)).reuse_of_snapshot_id
        assert not await db.scalar(text("SELECT count(*) FROM snapshot_items WHERE snapshot_id = :s"), {"s": pointer.id})
    assert "i30" in pointer.mails and pointer.status == "COMPLETED"
    nxt = await vault.run()
    vault.check_equal(nxt)
    assert nxt.trash == {"r-i30"}


# What a worker of the build before this one leaves when it is stopped: every folder it read has its cursor moved, the
# deletions it saw are nowhere unless the carry was done or the part noted them, and neither is the fact that it was done.
OLDER_BUILD = ["""
    INSERT INTO mail_folder_delta (resource_id, folder_id, delta_token, updated_at)
    SELECT s.resource_id, f.key, f.value->>'token', now() FROM snapshots s, LATERAL (
        SELECT * FROM jsonb_each(COALESCE(s.extra_data::jsonb->'mail_drained_folders', '{}'))
        UNION ALL SELECT * FROM jsonb_each(COALESCE(s.extra_data::jsonb->'mail_drained_with_deletions', '{}'))) f
    WHERE s.status = 'IN_PROGRESS'
    ON CONFLICT (resource_id, folder_id) DO UPDATE SET delta_token = EXCLUDED.delta_token, updated_at = now()""",
    """UPDATE snapshots SET extra_data = (extra_data::jsonb - 'mail_drained_with_deletions' - 'mail_carried')::json
    WHERE status = 'IN_PROGRESS'"""]


@pytest.mark.parametrize("shape", ["one turn", "copied in full", "a part's deletions are lost", "a part's deletions are noted"])
async def test_a_run_the_older_build_began(vault, monkeypatch, shape):
    vault.check_equal(await vault.run())
    a_day_of_mail(vault.graph)
    start, before = set(vault.graph.live), vault.graph.clock
    if shape == "copied in full":
        monkeypatch.setenv("MAIL_OVERLAY_ENABLED", "false")
    if shape.startswith("a part"):
        monkeypatch.setattr(vault.mod.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    vault.stop_at(*{"a part's deletions are lost": IN_PARTS["before a part notes its deletions"],
                    "a part's deletions are noted": IN_PARTS["before a part's attachments"]}.get(
        shape, ONE_TURN["before the attachments"]), change=while_nobody_works)
    vault.meanwhile = OLDER_BUILD

    interrupted = await vault.run()

    assert vault.stops == 1 and not vault.meanwhile and (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


@pytest.mark.parametrize("shape", ["one turn", "copied in full", "copied in full by the older build", "in parts"])
async def test_the_turn_that_finishes_a_run_reads_nothing_again(vault, monkeypatch, shape):
    vault.check_equal(await vault.run())
    a_day_of_mail(vault.graph)
    if shape == "in parts":
        monkeypatch.setattr(vault.mod.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    if shape.startswith("copied"):
        monkeypatch.setenv("MAIL_OVERLAY_ENABLED", "false")
    if shape == "copied in full":       # of a backup without the stamp: only the mark of the copy itself tells
        async with vault.store.factory.begin() as db:
            await db.execute(text("UPDATE snapshots SET inventory_stamp = NULL"))
    vault.graph.requests.clear()
    vault.stop_at("_usermail_backup_attachments", change=while_nobody_works)
    job = await vault.start()
    await vault.go_on(job, until_stopped=True)
    read = {r[0] for r in vault.graph.requests if r != "folders"}
    vault.graph.requests.clear()
    if shape.endswith("older build"):
        vault.meanwhile = OLDER_BUILD

    done = await vault.go_on(job)

    assert vault.stops == 1 and done.status == "COMPLETED" and read
    assert not read & {r[0] for r in vault.graph.requests if r != "folders"}
    vault.check_cursors(done)


CLOSING = {step: IN_PARTS[step] for step in ("before the carry is claimed", "before the copy", "after the copy",
                                             "after the carry is closed", "after the carry", "before the totals are written")}
NOT_CARRIED = ("before the carry is claimed", "before the copy")


async def in_parts(vault, monkeypatch, copy_work=False):
    """Up to the second backup of a mailbox, to be read in parts, its closing step limited to two seconds."""
    if copy_work:
        async with vault.store.factory.begin() as db:
            db.add(models.CopyWorkControl(id="global", enabled=True))
    vault.check_equal(await vault.run())
    a_day_of_mail(vault.graph)
    monkeypatch.setattr(vault.mod.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    vault.limit()
    return set(vault.graph.live), vault.graph.clock


async def status(vault, point):
    async with vault.store.factory() as db:
        snap = await db.get(models.Snapshot, point.id)
        return snap.status.value, (await db.get(models.Job, snap.job_id)).status.value


@pytest.mark.parametrize("copy_work", [False, True], ids=["as installed", "copy work switched on"])
@pytest.mark.parametrize("step", CLOSING)
async def test_a_closing_step_that_is_cut_off_every_time(vault, monkeypatch, step, copy_work):
    """COMPLETED only with the unchanged mail in it, and never FAILED when it is. FAILED gives the cursors back.
    With copy work the cursors wait on the snapshot, so until they have moved the run is FAILED as well."""
    start, before = await in_parts(vault, monkeypatch, copy_work)
    vault.stop_at(*CLOSING[step], times=99, change=while_nobody_works)

    interrupted = await vault.run()

    vault.no_more_stops()
    failed = step in NOT_CARRIED or copy_work and step == "after the carry"
    assert interrupted.status == ("FAILED" if failed else "COMPLETED")
    await minute_sweep(vault.store)
    assert await status(vault, interrupted) == (("FAILED", "FAILED") if failed else ("COMPLETED", "COMPLETED"))
    if not failed and step != "before the totals are written":
        assert interrupted.items == len(interrupted.mails)
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


async def stored(vault, point):
    """(is an overlay, its own rows, base rows it hides)"""
    async with vault.store.factory() as db:
        return tuple((await db.execute(text(
            "SELECT overlay_base_id IS NOT NULL, (SELECT count(*) FROM snapshot_items i WHERE i.snapshot_id = s.id), "
            "(SELECT count(*) FROM snapshot_overlay_removals r WHERE r.snapshot_id = s.id) FROM snapshots s WHERE id = :s"), {"s": point.id})).one())


async def test_a_mailbox_in_parts_is_closed_with_what_changed(vault, monkeypatch):
    """Its unchanged mail was copied in full in every run: 60 seconds were gone before the first try was cut off."""
    await in_parts(vault, monkeypatch)
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    monkeypatch.setenv("MAIL_OVERLAY_MAX_RATIO", "1")       # a few mails are a quarter of this mailbox
    for n in range(4):
        vault.graph.put("inbox", f"i-run-{n}", f"a-run-{n}")
        vault.graph.delete(f"q{n + 5}")
        point = await vault.run()
        vault.check_equal(point)
        assert (point.status, point.items) == ("COMPLETED", len(point.mails))
        overlay, own, _ = await stored(vault, point)
        assert overlay and own < 25


@pytest.mark.parametrize("cut_off", ["never", "once", "every time"])
async def test_a_full_copy_that_is_due_is_made_piece_by_piece(vault, monkeypatch, cut_off):
    """Every piece is kept, and the backup is right without it too: cut off every time, it is due again in the next run."""
    start, before = await in_parts(vault, monkeypatch)
    monkeypatch.setenv("MAIL_OVERLAY_MAX_AGE_DAYS", "0")
    monkeypatch.setitem(mail_overlay._pieces.__kwdefaults__, "size", 7)
    compact, cuts = mail_overlay.compact_mail_overlay, []

    async def cut(*args):
        async def second_piece():
            pieces.append(1)
            if len(pieces) == 2 and len(cuts) < {"never": 0, "once": 1, "every time": 99}[cut_off]:
                cuts.append(1)
                await asyncio.sleep(60)
        pieces = []
        with monkeypatch.context() as here:
            here.setattr(mail_overlay, "progressed", second_piece)
            return await compact(*args)
    monkeypatch.setattr(mail_overlay, "compact_mail_overlay", cut)

    point = await vault.run()

    assert (point.status, point.job, point.items) == ("COMPLETED", "COMPLETED", len(point.mails))
    overlay, own, hidden = await stored(vault, point)
    if cut_off == "every time":
        assert overlay and len(cuts) >= 5
        monkeypatch.setattr(mail_overlay, "compact_mail_overlay", compact)
    else:
        assert (overlay, hidden, len(cuts)) == (False, 0, {"never": 0, "once": 1}[cut_off]) and own > 81
    await the_next_backups_are_right(vault, monkeypatch, point, start, before)
    assert await stored(vault, await vault.run())       # and the one after them


async def test_a_long_closing_step_is_left_to_the_worker_that_is_at_it(vault, monkeypatch):
    """A mailbox has one receipt per part. The others used to try beside it, and gave the mailbox up after five tries."""
    await in_parts(vault, monkeypatch)
    monkeypatch.setattr(backup_settlement, "RENEW_SECONDS", 0)
    carry, entered, goes_on = vault.mod._carry_forward_prior_mail_snapshot_items, [], asyncio.Event()

    async def long(**kwargs):
        entered.append(1)
        while not goes_on.is_set():
            await asyncio.sleep(0.05)
            await backup_settlement.progressed()
        return await carry(**kwargs)
    monkeypatch.setattr(vault.mod, "_carry_forward_prior_mail_snapshot_items", long)
    other = ProviderWorkRunner(vault.store.factory, vault.worker.resume_provider_work, vault.worker._settle_provider_parent)
    permits = other.budget.control._value
    run = asyncio.create_task(vault.run())
    while not entered:
        await asyncio.sleep(0.05)
    started = asyncio.get_running_loop().time()
    await asyncio.sleep(0.2)
    assert vault.runner.budget.control._value == permits, "the renewals of all turns wait for these few permits"
    tried = 0
    while tried < 8 or asyncio.get_running_loop().time() - started < 3:       # longer than the step's limit of two seconds
        async with vault.store.factory.begin() as db:
            await db.execute(text("UPDATE provider_work SET next_eligible_at = now() - interval '1 second' WHERE lease_expires_at IS NULL"))
        tried += await other.settle_once()
        await asyncio.sleep(0.05)
    async with vault.store.factory() as db:
        assert (await db.scalars(select(models.Snapshot.status).order_by(models.Snapshot.created_at.desc()).limit(1))).one().value == "IN_PROGRESS"
    goes_on.set()

    point = await run

    assert entered == [1] and (point.status, point.job) == ("COMPLETED", "COMPLETED")
    vault.check_equal(point)


@pytest.mark.parametrize("where", ["_carry_forward_prior_mail_snapshot_items", "build_mail_overlay"])
async def test_an_error_of_the_cut_off_itself_is_not_a_failed_copy(vault, monkeypatch, where):
    """The database driver answers a cut-off with "connection is closed"."""
    start, before = await in_parts(vault, monkeypatch)
    module = vault.mod if hasattr(vault.mod, where) else mail_overlay
    carry, tried = getattr(module, where), []

    async def closed(*args, **kwargs):
        tried.append(1)
        if len(tried) == 1:
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                raise RuntimeError("connection is closed")
        return await carry(*args, **kwargs)
    monkeypatch.setattr(module, where, closed)

    point = await vault.run()

    assert len(tried) == 2 and (point.status, point.job) == ("COMPLETED", "COMPLETED")
    await the_next_backups_are_right(vault, monkeypatch, point, start, before)


async def test_a_first_backup_in_parts_has_nothing_to_carry(vault, monkeypatch):
    monkeypatch.setattr(vault.mod.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    vault.limit()
    vault.stop_at(*CLOSING["before the carry is claimed"], times=99)

    interrupted = await vault.run()

    assert vault.stops > 1 and (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    vault.check_equal(interrupted)
    vault.no_more_stops()
    a_day_of_mail(vault.graph)
    vault.check_equal(await vault.run())


async def test_a_part_that_lost_a_folder_stays_partial_when_the_closing_step_is_cut_off(vault, monkeypatch):
    await in_parts(vault, monkeypatch)
    vault.graph.answers["sub"] = [refused(500)] * 9
    vault.stop_at(*CLOSING["after the carry"], times=99)

    interrupted = await vault.run()

    assert (interrupted.status, interrupted.job) == ("PARTIAL", "PARTIAL")
    vault.no_more_stops()
    vault.graph.answers.clear()
    vault.check_cursors(interrupted)
    monkeypatch.setenv("USER_MAIL_FULL_RESCAN_DAYS", "0")
    vault.check_equal(await vault.run())


async def test_a_carry_that_fails_is_told_apart_from_one_that_was_cut_off(vault, monkeypatch):
    """The copy raised: PARTIAL at once, as before, and its cursors are given back."""
    await in_parts(vault, monkeypatch)
    with monkeypatch.context() as broken:
        broken.setattr(vault.mod, "_carry_forward_prior_mail_snapshot_items", AsyncMock(side_effect=RuntimeError("no space")))
        interrupted = await vault.run()

    assert (interrupted.status, interrupted.job) == ("PARTIAL", "PARTIAL") and not {"inbox", "sub"} & set(interrupted.cursors)
    vault.check_equal(await vault.run())


async def test_a_carry_that_failed_is_never_completed_for_a_moment(vault, monkeypatch):
    """The step that writes the reason is cut off each time: the status alone says it already."""
    await in_parts(vault, monkeypatch)
    vault.stop_at(*CLOSING["before the totals are written"], times=99)
    monkeypatch.setattr(vault.mod, "_carry_forward_prior_mail_snapshot_items", AsyncMock(side_effect=RuntimeError("no space")))

    assert (await vault.run()).status == "PARTIAL"


async def test_a_worker_taken_for_dead_does_not_copy_beside_its_successor(vault, monkeypatch):
    """It was only slow, and its copy ends after the run was closed by another: nothing of it stays."""
    await in_parts(vault, monkeypatch)
    carry, asked = vault.mod._carry_forward_prior_mail_snapshot_items, []

    async def slow_at_first(**kwargs):
        asked.append(kwargs)
        if len(asked) == 1:
            await asyncio.sleep(60)
        return await carry(**kwargs)
    monkeypatch.setattr(vault.mod, "_carry_forward_prior_mail_snapshot_items", slow_at_first)
    closed = await vault.run()
    vault.check_equal(closed)

    assert len(asked) == 2 and await carry(**asked[0]) == 0

    after = await vault.point(await job_of(vault, closed))
    vault.check_equal(after)
    async with vault.store.factory() as db:
        assert await db.scalar(text("SELECT count(*) FROM snapshot_items WHERE snapshot_id = :s"), {"s": closed.id}) < 20


async def job_of(vault, point):
    async with vault.store.factory() as db:
        return (await db.get(models.Snapshot, point.id)).job_id


STATUS_FIRST = "UPDATE snapshots SET status = 'COMPLETED', completed_at = now() WHERE status = 'IN_PROGRESS'"


@pytest.mark.parametrize("step", ["before the carry is claimed", "before the copy", "after the copy"])
async def test_the_older_build_wrote_the_status_first(vault, monkeypatch, step):
    """Its worker was stopped in the carry of a mailbox in parts, as by the install: this build does the carry."""
    vault.check_equal(await vault.run())
    a_day_of_mail(vault.graph)
    start, before = set(vault.graph.live), vault.graph.clock
    monkeypatch.setattr(vault.mod.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    vault.stop_at(*IN_PARTS[step], change=while_nobody_works)
    vault.meanwhile = [STATUS_FIRST, OLDER_BUILD[1].replace("status = 'IN_PROGRESS'", "status = 'COMPLETED'")]

    interrupted = await vault.run()

    assert vault.stops == 1 and (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    assert interrupted.items == len(interrupted.mails)
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


async def test_the_older_build_wrote_the_status_first_and_the_carry_never_fits(vault, monkeypatch):
    start, before = await in_parts(vault, monkeypatch)
    vault.stop_at(*CLOSING["before the copy"], times=99, change=while_nobody_works)
    vault.meanwhile = [STATUS_FIRST]

    interrupted = await vault.run()

    vault.no_more_stops()
    assert await status(vault, interrupted) == ("FAILED", "FAILED")
    await minute_sweep(vault.store)
    assert await status(vault, interrupted) == ("FAILED", "FAILED")
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


async def test_the_older_build_wrote_the_status_first_and_the_carry_is_still_held(vault, monkeypatch):
    """Whoever holds the carry may be alive for 60 seconds. Until then no part's receipt closes the run over it."""
    start, before = await in_parts(vault, monkeypatch)
    vault.later = 15
    vault.stop_at(*CLOSING["before the copy"], change=while_nobody_works)
    vault.meanwhile = [STATUS_FIRST]
    monkeypatch.setattr(provider_work, "settlement_claim", lambda: None)     # it did not note who holds it
    copy, copied_at = vault.mod._carry_forward_prior_mail_snapshot_items, []

    async def noted(**kwargs):
        copied_at.append(vault.turns * vault.later + asyncio.get_running_loop().time())
        return await copy(**kwargs)
    monkeypatch.setattr(vault.mod, "_carry_forward_prior_mail_snapshot_items", noted)

    interrupted = await vault.run()

    assert vault.stops == 1 and (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    assert copied_at[1] - copied_at[0] >= 58, "taken over before the 60 seconds were gone"
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


async def test_a_run_the_older_build_gave_up_after_its_carry(vault, monkeypatch):
    """Everything was in it, but it was marked as failed and no later run copies from it: its cursors go back."""
    start, before = await in_parts(vault, monkeypatch)
    interrupted = await vault.run()
    async with vault.store.factory.begin() as db:
        await db.execute(text("UPDATE snapshots SET extra_data = (extra_data::jsonb || '{\"copy_required_failed\": true}')::json, "
                              "completed_at = completed_at - interval '3 minutes' WHERE id = :s"), {"s": interrupted.id})
    vault.graph.put("inbox", "i-late")
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)


async def test_without_the_carry_nothing_waits_for_it(vault, monkeypatch):
    """MAIL_CARRY_FORWARD_ENABLED=false: every run holds its own changes only. Closed as ever."""
    monkeypatch.setenv("MAIL_CARRY_FORWARD_ENABLED", "false")
    await in_parts(vault, monkeypatch)
    vault.stop_at(*CLOSING["before the totals are written"], times=99)

    interrupted = await vault.run()

    assert vault.stops > 1 and (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")


async def test_with_copy_work_switched_on(vault, monkeypatch):
    """The cursors wait on the snapshot there and move just before the status is written."""
    async with vault.store.factory.begin() as db:
        db.add(models.CopyWorkControl(id="global", enabled=True))
    vault.check_equal(await vault.run())
    a_day_of_mail(vault.graph)
    start, before = set(vault.graph.live), vault.graph.clock
    vault.stop_at("_settle_inline_snapshot_finalize", "before", change=while_nobody_works)

    interrupted = await vault.run()

    assert vault.stops == 1 and (interrupted.status, interrupted.job) == ("COMPLETED", "COMPLETED")
    await the_next_backups_are_right(vault, monkeypatch, interrupted, start, before)
