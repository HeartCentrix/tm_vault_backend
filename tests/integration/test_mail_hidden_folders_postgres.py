"""Hidden mail folders are backed up like visible ones (dev tenant 2026-12-22: mailbox C 620 mails and mailbox E
1,606 mails in the hidden folder TM6-Hidden, 0 stored, both snapshots COMPLETED).

Real worker, real folder-tree reader and real PostgreSQL. The provider answers as measured: /mailFolders/delta
leaves hidden folders out unless includeHiddenFolders=true is asked for."""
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

from shared import copy_workflow, models
from shared.batch_rollup import SNAPSHOT_ISSUE_SQL, snapshot_issue_details
from shared.database import SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION
from shared.graph_client import GraphClient
from shared.storage.router import router
import test_chat_catalogue_postgres as catalogue
import test_user_content_backup_one_failure_postgres as content

pytestmark = pytest.mark.integration
store = catalogue.store
worker_module = content.worker_module
ROOT = "root"


class Mailbox(GraphClient):
    """One mailbox. ``folders``: id -> [name, parent, hidden, {message id: subject}]; a change to a folder's
    messages shows in its saved cursor's next answer. ``reads``: per folder 'full' (no cursor) or 'delta'.
    ``answers``: folder -> the errors its next message reads get, each (HTTP status, code); the last one stays."""

    def __init__(self):
        super().__init__(client_id="app", client_secret="s", tenant_id="t")
        self.folders, self.served, self.reads, self.answers = {}, {}, [], {}

    def leased_clients(self, user_id):
        return [self]

    def put(self, fid, name, parent=ROOT, hidden=False, mails=()):
        self.folders[fid] = [name, parent, hidden, {m: f"mail {m}" for m in mails}]

    def _message(self, fid, mid, select=None):
        m = {"id": mid, "subject": self.folders[fid][3][mid], "parentFolderId": fid, "changeKey": "1", "isRead": True,
             "flag": {"flagStatus": "notFlagged"}, "categories": [], "importance": "normal", "isDraft": False,
             "receivedDateTime": "2026-09-01T00:00:00Z", "hasAttachments": False, "attachments": [],
             "body": {"content": "x", "contentType": "text"}}
        return {k: v for k, v in m.items() if not select or k in ("id", "attachments") or k in select.split(",")}

    async def _iter_pages(self, url, params=None, **kw):
        params = params or {}
        if url.endswith("/mailFolders/delta"):
            def shown(fid):   # nothing below a folder that is not listed
                _, parent, hidden, _ = self.folders[fid]
                return (not hidden or params.get("includeHiddenFolders") == "true") and (parent == ROOT or shown(parent))
            yield {"value": [{"id": f, "displayName": n, "parentFolderId": p, "isHidden": h, "totalItemCount": len(m),
                              "unreadItemCount": 0} for f, (n, p, h, m) in self.folders.items() if shown(f)],
                   "@odata.deltaLink": "https://graph.invalid/folders"}
            return
        fid = url.split("/mailFolders/")[1].split("/")[0]
        now = dict(self.folders[fid][3])
        saved = "cursor=" in url
        self.reads.append((fid, "delta" if saved else "full"))
        answers = self.answers.get(fid)
        answer = answers and (answers.pop(0) if len(answers) > 1 else answers[0])
        if answer:
            request = httpx.Request("GET", url)
            raise httpx.HTTPStatusError(str(answer[0]), request=request, response=httpx.Response(
                answer[0], json={"error": {"code": answer[1], "message": "no"}}, request=request))
        before, select = self.served[url.split("cursor=")[1]] if saved else ({}, params.get("$select"))
        token = f"{fid}-{len(self.served)}"
        self.served[token] = now, select   # a cursor keeps the fields it was made with
        yield {"value": [self._message(fid, m, select) for m in now if m not in before]
               + [{"id": m, "@removed": {"reason": "deleted"}} for m in before if m not in now],
               "@odata.deltaLink": f"{self.GRAPH_URL}/users/u/mailFolders/{fid}/messages/delta?cursor={token}"}

    async def _get(self, url, params=None, **kw):
        if "/beta/" in url:
            return {"value": []}
        mid = url.rsplit("/messages/", 1)[1]
        return next(self._message(f, mid) for f, folder in self.folders.items() if mid in folder[3])


@pytest_asyncio.fixture
async def mailbox(store, worker_module, monkeypatch):
    mod = worker_module
    async with store.factory.begin() as db:
        await db.execute(text(SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION))
        await db.execute(text("ALTER TABLE snapshot_items ALTER COLUMN backend_id DROP NOT NULL"))
        await db.execute(text("UPDATE resources SET type = 'USER_MAIL', display_name = 'Synthetic mail', "
                              "metadata = '{\"user_id\": \"u\"}'"))

    @asynccontextmanager
    async def slot(key, **kwargs):
        async with store.factory() as session:
            yield session
    monkeypatch.setattr(mod, "carry_forward_slot_session", slot)
    monkeypatch.setattr(mod, "_mail_persist_db_sem", None, raising=False)
    monkeypatch.setattr(mod, "async_session_factory", store.factory)
    monkeypatch.setattr(copy_workflow, "async_session_factory", store.factory)
    monkeypatch.setattr(router, "_active_backend_id", str(store.backend))
    monkeypatch.setattr(mod, "upload_blob_with_retry", AsyncMock(return_value={"success": True}))
    monkeypatch.setattr(mod, "azure_storage_manager", SimpleNamespace(
        get_shard_for_resource=lambda *a: None, get_container_name=lambda *a: "email",
        build_blob_path=lambda *parts: "/".join(map(str, parts))))
    graph = Mailbox()
    graph.put("inbox", "Inbox", mails=["i1", "i2", "i3"])
    graph.put("sub", "Projects", "inbox", mails=["p1", "p2"])
    worker = mod.BackupWorker.__new__(mod.BackupWorker)
    worker.worker_id = "hidden-folders"
    worker.get_graph_client = AsyncMock(return_value=graph)
    worker.get_sla_policy = AsyncMock(return_value=None)
    worker.audit_logger = SimpleNamespace(log=AsyncMock())
    worker._heartbeat = SimpleNamespace(worker_uuid=uuid4())
    worker._tenant_backup_semaphores, worker._tenant_sem_lock = {}, asyncio.Lock()
    shards = []

    async def publish(queue, message, **kwargs):
        if queue == "backup.mail_partition":
            shards.append(message)
    monkeypatch.setattr(mod.message_bus, "publish", publish)

    async def run(older_handler=False):
        """One backup run -> status, stored mails per folder path, folders read this run, API details."""
        scope = await store.new_scope()
        async with store.factory.begin() as db:
            snap = await db.get(models.Snapshot, scope.snapshot_id)
            job_id = snap.job_id
            await db.delete(snap)
        graph.reads.clear()
        if older_handler:   # shared mailboxes when the per-resource fan-out is switched off
            async with store.factory() as db:
                resource = await db.get(models.Resource, scope.resource_id)
                tenant = await db.get(models.Tenant, resource.tenant_id)
            worker._owned_elsewhere = AsyncMock(return_value=True)   # its calendar is backed up by the account
            await worker._backup_mailboxes_parallel([resource], graph, tenant, {"jobId": str(job_id)}, job_id)
        else:
            await worker._process_single_backup(job_id, {"jobId": str(job_id)}, str(scope.resource_id))
        while shards:
            await worker._process_mail_partition_message(shards.pop(0))
        async with store.factory() as db:
            snap = (await db.scalars(select(models.Snapshot).filter_by(job_id=job_id))).one()
            rows = (await db.execute(text("SELECT folder_path, external_id FROM snapshot_items_effective(:s) "
                                          "WHERE item_type = 'EMAIL' AND NOT is_deleted"), {"s": snap.reuse_of_snapshot_id or snap.id})).all()
            tokens = dict((await db.execute(select(models.MailFolderDelta.folder_id, models.MailFolderDelta.delta_token))).all())
            issue = (await db.execute(text(f"SELECT {SNAPSHOT_ISSUE_SQL} FROM snapshots ps WHERE ps.id = :s"), {"s": snap.id})).scalar()
        return SimpleNamespace(status=snap.status.value, stored=dict(Counter(p for p, _ in rows)), ids=sorted(i for _, i in rows),
                               reads=dict(graph.reads), tokens=tokens, details=snapshot_issue_details(issue, None), extra=snap.extra_data)
    return graph, run


HIDDEN = {"/TM6-Hidden": 4, "/TM6-Hidden/Deep": 1}
VISIBLE = {"/Inbox": 3, "/Inbox/Projects": 2}


def add_hidden(graph):
    graph.put("hid", "TM6-Hidden", hidden=True, mails=["h1", "h2", "h3", "h4"])
    graph.put("deep", "Deep", "hid", mails=["d1"])   # a visible folder inside a hidden one


async def test_a_fresh_install_stores_every_hidden_folder(mailbox):
    graph, run = mailbox
    add_hidden(graph)
    first = await run()
    assert first.status == "COMPLETED"
    assert first.stored == {**VISIBLE, **HIDDEN}   # stored = Microsoft's count, folder by folder
    assert set(first.tokens) == {"inbox", "sub", "hid", "deep"}
    assert "mailSourceExclusions" not in first.details


@pytest.mark.parametrize("partitioned", [False, True])
async def test_the_first_incremental_after_the_upgrade_reads_only_the_hidden_folders(mailbox, worker_module, monkeypatch, partitioned):
    """The state the old build left: visible folders stored, their cursors saved, nothing about hidden ones."""
    graph, run = mailbox
    old = await run()
    assert old.stored == VISIBLE and set(old.tokens) == {"inbox", "sub"}
    add_hidden(graph)
    graph.folders["inbox"][3]["i4"] = "new mail"
    if partitioned:
        monkeypatch.setattr(worker_module.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    upgraded = await run()
    assert upgraded.status == "COMPLETED"
    assert upgraded.stored == {"/Inbox": 4, "/Inbox/Projects": 2, **HIDDEN}
    assert {f: how for f, how in upgraded.reads.items() if how == "full"} == {"hid": "full", "deep": "full"}
    assert upgraded.reads["inbox"] == "delta"
    # From then on a hidden folder is incremental too: its cursor, its changes, its deletions.
    graph.folders["hid"][3]["h5"] = "late"
    del graph.folders["hid"][3]["h1"]
    graph.folders["hid"][3]["h6"] = "later"
    nxt = await run()
    assert nxt.status == "COMPLETED" and "full" not in nxt.reads.values() and nxt.reads["hid"] == "delta"
    assert nxt.stored == {"/Inbox": 4, "/Inbox/Projects": 2, "/TM6-Hidden": 5, "/TM6-Hidden/Deep": 1}
    assert "h1" not in nxt.ids and {"h5", "h6"} <= set(nxt.ids)


@pytest.mark.parametrize("what", ["delete", "move"])
async def test_a_hidden_folder_deleted_or_moved_behaves_like_a_visible_one(mailbox, what):
    graph, run = mailbox
    graph.put("hid", "Side", hidden=True, mails=["h1", "h2"])
    graph.put("vis", "Side2", mails=["v1", "v2"])
    first = await run()
    assert first.stored == {**VISIBLE, "/Side": 2, "/Side2": 2}
    for fid in ("hid", "vis"):
        if what == "delete":
            del graph.folders[fid]
        else:
            graph.folders[fid][1] = "inbox"
            graph.folders[fid][3][fid + "-new"] = "after the move"
    after = await run()
    assert after.status == "COMPLETED"
    assert "full" not in after.reads.values()
    assert after.stored.get("/Side") == after.stored.get("/Side2")
    assert after.stored.get("/Inbox/Side") == after.stored.get("/Inbox/Side2")
    assert ("/Inbox/Side" in after.stored) == (what == "move")


async def test_teams_compliance_copies_stay_out_and_are_named_in_the_snapshot_details(mailbox):
    graph, run = mailbox
    graph.put("ch", "Conversation History")
    graph.put("tc", "Team Chat", "ch", hidden=True, mails=["t1", "t2", "t3"])
    for _ in range(2):   # the second run changes nothing: named again, not only on the run that read the mailbox
        done = await run()
        assert done.status == "COMPLETED" and done.stored == VISIBLE
        assert done.details["mailSourceExclusions"] == [{
            "kind": "teams_compliance_copies", "side": "none", "reason": "Teams' own copies of chat messages; chats are backed up as chats",
            "folders": 1, "httpStatus": None, "code": None, "missing": 3, "paths": ["/Conversation History/Team Chat"]}]


async def test_a_shared_mailbox_upgraded_from_the_old_build_gains_its_hidden_folders(mailbox, store):
    """Shared, room and unlicensed mailboxes have their own handler (backup_mailbox) on the same folder tree."""
    graph, run = mailbox
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE resources SET type = 'SHARED_MAILBOX'"))
    old = await run()
    assert old.status == "COMPLETED" and old.stored == VISIBLE and set(old.tokens) == {"inbox", "sub"}
    add_hidden(graph)
    graph.put("ch", "Conversation History")
    graph.put("tc", "Team Chat", "ch", hidden=True, mails=["t1", "t2", "t3"])
    upgraded = await run()
    assert upgraded.status == "COMPLETED" and upgraded.stored == {**VISIBLE, **HIDDEN}
    assert {f for f, how in upgraded.reads.items() if how == "full"} == {"hid", "deep", "ch"}
    assert upgraded.details["mailSourceExclusions"][0]["paths"] == ["/Conversation History/Team Chat"]


REFUSED = (403, "ErrorAccessDenied")


async def _upgraded_with(mailbox, store, kind="USER_MAIL"):
    """The old build's state, then hidden folders appear: one Microsoft lists, plus Teams' copies."""
    graph, run = mailbox
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE resources SET type = CAST(:k AS resourcetype)"), {"k": kind})
    assert (await run()).stored == VISIBLE
    add_hidden(graph)
    graph.put("ch", "Conversation History")
    graph.put("tc", "Team Chat", "ch", hidden=True, mails=["t1", "t2", "t3"])
    return graph, run


@pytest.mark.parametrize("kind", ["USER_MAIL", "split", "SHARED_MAILBOX"])
async def test_a_hidden_folder_microsoft_refuses_is_named_and_the_run_stays_completed(
        mailbox, store, worker_module, monkeypatch, capsys, kind):
    """The customer's mail is COMPLETED today: a folder never backed up before must not turn it PARTIAL for ever."""
    graph, run = await _upgraded_with(mailbox, store, "USER_MAIL" if kind == "split" else kind)
    if kind == "split":
        monkeypatch.setattr(worker_module.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    graph.answers["hid"] = [REFUSED]
    capsys.readouterr()
    for _ in range(2):   # asked again every run
        done = await run()
        assert done.status == "COMPLETED" and "hid" in done.reads and "hid" not in done.tokens
        assert done.stored == {**VISIBLE, "/TM6-Hidden/Deep": 1}
        rows = {row["kind"]: row for row in done.details["mailSourceExclusions"]}
        assert rows["teams_compliance_copies"]["missing"] == 3
        assert rows["hidden_folder_refused_403"] == {
            "kind": "hidden_folder_refused_403", "side": "microsoft", "reason": "Microsoft refuses to read this hidden folder; asked again next run",
            "folders": 1, "httpStatus": 403, "code": "ErrorAccessDenied", "missing": 4, "paths": ["/TM6-Hidden"]}
        # Counted when the run settled, on each of the three ways a mailbox settles, as the drilldown counts it.
        assert done.extra["exclusions"] == {"microsoft|folder|hidden_folder_refused_403": 1, "none|folder|teams_compliance_copies": 1}
        assert done.details["exclusionSides"] == {"microsoft": 1, "none": 1}
        (line,) = [l for l in capsys.readouterr().out.splitlines() if "backup_exclusions" in l]
        assert "status=COMPLETED side=microsoft reason=hidden_folder_refused_403 count=1" in line
    del graph.answers["hid"]
    healed = await run()
    assert healed.status == "COMPLETED" and healed.stored == {**VISIBLE, **HIDDEN}
    assert [row["kind"] for row in healed.details["mailSourceExclusions"]] == ["teams_compliance_copies"]


async def test_a_refused_hidden_folder_keeps_the_mails_stored_before(mailbox, store):
    graph, run = await _upgraded_with(mailbox, store)
    assert (await run()).stored == {**VISIBLE, **HIDDEN}
    graph.folders["hid"][3]["h5"] = "late"
    graph.answers["hid"] = [REFUSED]
    refused = await run()
    assert refused.status == "COMPLETED" and refused.stored == {**VISIBLE, **HIDDEN}
    del graph.answers["hid"]
    healed = await run()
    assert healed.reads["hid"] == "delta" and healed.stored == {**VISIBLE, **HIDDEN, "/TM6-Hidden": 5}


@pytest.mark.parametrize("kind", ["USER_MAIL", "SHARED_MAILBOX"])
@pytest.mark.parametrize("answers", [
    [(500, "ErrorInternalServerError")], [(429, "TooManyRequests")], [(401, "InvalidAuthenticationToken")],
    [REFUSED, None],                          # refused once, readable when asked again
    [REFUSED, (404, "ErrorItemNotFound")],    # two different answers
], ids=["server-error", "throttle", "expired-sign-in", "once", "two-answers"])
async def test_an_answer_that_is_not_a_steady_refusal_stays_a_gap(mailbox, store, kind, answers):
    graph, run = await _upgraded_with(mailbox, store, kind)
    graph.answers["hid"] = list(answers)
    failed = await run()
    assert failed.status == "PARTIAL"
    assert [row["kind"] for row in failed.details["mailSourceExclusions"]] == ["teams_compliance_copies"]


async def test_a_dead_cursor_of_a_readable_hidden_folder_is_not_a_refusal(mailbox, store):
    graph, run = await _upgraded_with(mailbox, store)
    await run()
    graph.folders["hid"][3]["h5"] = "late"
    graph.folders["inbox"][3]["i4"] = "new mail"
    graph.answers["hid"] = [(400, "ErrorInvalidIdMalformed"), None]
    failed = await run()
    assert failed.status == "PARTIAL"
    assert [row["kind"] for row in failed.details["mailSourceExclusions"]] == ["teams_compliance_copies"]


@pytest.mark.parametrize("kind", ["USER_MAIL", "SHARED_MAILBOX"])
async def test_a_refused_visible_folder_stays_a_gap(mailbox, store, kind):
    graph, run = await _upgraded_with(mailbox, store, kind)
    graph.folders["sub"][3]["p3"] = "new"
    graph.answers["sub"] = [REFUSED]
    failed = await run()
    assert failed.status == "PARTIAL"
    assert [row["kind"] for row in failed.details["mailSourceExclusions"]] == ["teams_compliance_copies"]


async def test_the_older_shared_mailbox_handler_names_it_too(mailbox, store):
    """There a quiet run whose only failed folder is the refused one was FAILED ("0 items persisted")."""
    graph, run = await _upgraded_with(mailbox, store, "SHARED_MAILBOX")
    await run()
    graph.answers["hid"] = [REFUSED]
    done = await run(older_handler=True)
    assert done.status == "COMPLETED"
    assert "hidden_folder_refused_403" in {row["kind"] for row in done.details["mailSourceExclusions"]}


@pytest.mark.parametrize("kind", ["USER_MAIL", "split", "SHARED_MAILBOX"])
async def test_the_reason_names_the_largest_folder_the_run_lost(mailbox, store, worker_module, monkeypatch, kind):
    """Live 2026-12-22: a split mailbox lost /Sent Items (19k mails) and two small folders; the reason named the two
    small ones, whose shard wrote last."""
    graph, run = mailbox
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE resources SET type = CAST(:k AS resourcetype)"), {"k": "USER_MAIL" if kind == "split" else kind})
    graph.put("sent", "Sent Items", mails=[f"s{i}" for i in range(40)])
    for fid in "abcd":
        graph.put(fid, f"A small one {fid}", mails=[fid + "1"])
    if kind == "split":
        monkeypatch.setattr(worker_module.settings, "MAIL_PARTITION_MIN_ITEMS", 1)
    graph.answers = {fid: [(500, "ErrorInternalServerError")] for fid in ("sent", "a", "b", "c", "d")}
    failed = await run()
    assert failed.status == "PARTIAL"
    reason = failed.extra["failure_reason"]
    assert reason.index("/Sent Items (holds 40 items)") < reason.index("/A small one a") and "+2 more" in reason, reason
    (row,) = failed.details["mailFolderGaps"]
    assert (row["count"], row["paths"][0], row["side"]) == (5, "/Sent Items", "backup")
    assert failed.extra["exclusions"] == {"backup|folder|mail_folder_not_read": 5}
    graph.answers.clear()
    healed = await run()
    assert healed.status == "COMPLETED" and healed.stored["/Sent Items"] == 40
    assert "mailFolderGaps" not in healed.details and "exclusions" not in healed.extra
