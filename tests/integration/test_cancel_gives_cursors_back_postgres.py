"""What a cancelled run had read is read again by the next backup.

Cancel deletes what a running backup stored. Mail folders, site libraries, Teams channels and group posts move their
cursors while the run goes on, so the next backup asked only for newer changes: COMPLETED, and the deleted run's changes
in no backup, ever. The real worker, the real cancel and the real clean-up; only Microsoft and the storage are simulated."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import importlib.util
from itertools import count
import sys
import tempfile
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import select, text

from cancel_fakes import ROOT, job_service, ops  # noqa: F401  (fixtures)
import test_archive_item_error_postgres as archive_items
from test_archive_item_error_postgres import backup  # noqa: F401  (fixture)
from test_chat_catalogue_entry_postgres import source_adapter  # noqa: F401  (fixture)
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_copy_worker_handoff_postgres import bw  # noqa: F401  (fixture)
from test_split_onedrive_interrupted_after_hand_out_postgres import run  # noqa: F401  (fixture)
from shared import copy_workflow, models
from shared.copy_runtime import CopyWorkRunner
from shared.database import SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION
from shared.models import JobStatus, ResourceType, SnapshotStatus

pytestmark = pytest.mark.integration
LINK = "https://graph.invalid/delta?token="
STAMP = "%Y-%m-%dT%H:%M:%SZ"


class Microsoft:
    """One mail folder / library / channel / drive ... with a change log, read from a cursor like Graph's delta."""
    GRAPH_URL = "https://graph.invalid"

    def __init__(self):
        self.log, self.reading, self.times = [], None, {"old": "2026-01-01T00:00:00Z"}

    def put(self, *keys):
        self.log += keys

    async def _since(self, token):
        if self.reading:
            hook, self.reading = self.reading, None
            await hook()
        return list(dict.fromkeys(self.log[int(token or 0):]))

    async def _page(self, url, shape):
        items = await self._since(url.split("token=")[1] if "token=" in url else 0)
        return {"value": [shape(key) for key in items], "@odata.deltaLink": f"{LINK}{len(self.log)}"}

    # -- mail, calendar
    async def get_mail_folder_tree(self, user, well_known_root=None, with_stats=False):
        entry = {"path": "/Inbox", "totalItemCount": len(set(self.log)), "unreadItemCount": 0, "sizeInBytes": 0}
        return {"inbox": entry if with_stats else "/Inbox"}

    async def _iter_pages(self, url, params=None, headers=None):
        if "calendarView" in url or "/events" in url:
            page = await self._page(url, lambda k: {"id": k, "subject": k, "type": "singleInstance", "changeKey": k,
                                                    "attachments": [], "hasAttachments": False})
            yield page if "calendarView" in url else {"value": page["value"]}
        elif self.kind == ResourceType.USER_CALENDAR:
            yield await self._page(url, lambda k: {"id": k, "subject": k, "type": "singleInstance", "changeKey": k})
        else:
            yield await self._page(url, lambda k: {"id": k, "subject": k, "parentFolderId": "inbox", "hasAttachments": False,
                                                   "attachments": [], "changeKey": k})

    # -- contacts, drive
    async def _get(self, url, params=None):
        if url.endswith("/calendars"):
            return {"value": [{"id": "cal", "name": "Calendar", "isDefaultCalendar": True}]}
        if url.endswith("/contactFolders") or url.endswith("/childFolders") or "/mailFolders/" in url:
            return {"value": []}
        if self.kind == ResourceType.USER_CONTACTS:
            return await self._page(url, lambda k: {"id": k, "displayName": k})
        return await self._page(url, self._file)

    def _file(self, key):
        return {"id": key, "name": key, "size": 3, "eTag": f"{key},1", "cTag": f"{key},1", "file": {},
                "parentReference": {"driveId": "drive", "path": "/drives/drive/root:"}}

    async def get_download_urls_batch(self, drive, ids, **_):
        return {key: (f"https://download.invalid/{key}", 3, "", self._file(key)) for key in ids}

    async def get_download_url(self, drive, key, include_source_metadata=False):
        return (f"https://download.invalid/{key}", 3, "", self._file(key))[:4 if include_source_metadata else 3]

    # -- site
    async def get_sharepoint_subsites(self, site):
        return {"value": []}

    async def list_sharepoint_site_drives(self, site):
        return [{"id": "drive", "name": "Documents", "webUrl": "https://fixture.example/sites/a/Documents"}]

    async def iter_sharepoint_site_all_drive_items(self, site, tokens, holder, *, allowed_drive_ids):
        for key in await self._since((tokens.get("drive") or "").removeprefix(LINK)):
            yield {**self._file(key), "_drive_id": "drive", "_drive_name": "Documents"}
        holder["drive"] = {"deltaLink": f"{LINK}{len(self.log)}"}

    async def get_sharepoint_site_lists(self, site, *, strict_rest):
        return {"_site_web_url": "https://fixture.example/sites/a", "value": []}

    async def list_file_permissions(self, drive, key):
        return []

    # -- Teams channel: Microsoft filters by time, so a message's time decides
    async def list_channel_messages(self, team, channel):
        return {"value": [{"id": key} for key in await self._since(0)]}

    async def get_channel_messages(self, team, channel, delta_token=None, modified_since=None):
        return {"value": [{"id": key} for key in await self._since(0) if self.times[key] > modified_since]}

    # -- group posts
    async def get_group_threads(self, group):
        return {"value": [{"id": key, "topic": key, "lastDeliveredDateTime": f"2026-12-01T00:00:{n:02}Z"}
                          for n, key in enumerate(await self._since(0))]}

    async def batch(self, requests):
        return {r.id: SimpleNamespace(status=200, body={"value": [] if "/channels/" in r.url else [
            {"id": f"post-{r.id}", "body": {"content": "x"}, "attachments": []}]}) for r in requests}

    async def get_group_thread_posts(self, group, thread):
        return {"value": [{"id": f"post-{thread}", "body": {"content": "x"}, "attachments": []}]}


SITE, CHANNEL, GROUP, MAIL, SHARED = (ResourceType.SHAREPOINT_SITE, ResourceType.TEAMS_CHANNEL, ResourceType.M365_GROUP,
                                      ResourceType.USER_MAIL, ResourceType.SHARED_MAILBOX)
KINDS = [SITE, CHANNEL, GROUP, MAIL, SHARED, ResourceType.USER_ONEDRIVE, ResourceType.USER_CONTACTS, ResourceType.USER_CALENDAR]


@pytest.fixture
async def world(ops, bw, monkeypatch, request):
    store, microsoft, paths = ops.store, Microsoft(), count()
    kind, copies = getattr(request, "param", SITE), True
    if isinstance(kind, tuple):
        kind, copies = kind
    microsoft.kind = kind
    async with store.engine.begin() as conn:
        await conn.execute(text(SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION))
        await conn.execute(text("ALTER TABLE snapshot_items ALTER COLUMN backend_id DROP NOT NULL"))
    monkeypatch.setenv("COPY_WORK_ENABLED", str(copies))
    monkeypatch.setattr(copy_workflow, "_COPY_GUARDS_ACTIVE", False)
    monkeypatch.setattr(copy_workflow, "async_session_factory", store.factory)
    monkeypatch.setattr(bw, "async_session_factory", store.factory)

    async def upload(*args, **kwargs):
        return {"success": True, "content_sha256": "digest"}

    async def missing(container, path):
        return None

    async def download(*, file_name, **_):
        with tempfile.NamedTemporaryFile(delete=False) as f:
            f.write(b"abc")
        return f.name, hashlib.sha256(b"abc").hexdigest()

    for name in ("upload_blob_with_retry", "upload_blob_with_retry_from_file"):
        monkeypatch.setattr(bw, name, upload)
    monkeypatch.setattr(bw, "azure_storage_manager", SimpleNamespace(
        get_shard_for_resource=lambda *a: SimpleNamespace(get_blob_properties=missing, backend_id=store.backend, name="test"),
        get_shard_for_item=lambda *a: None, get_container_name=lambda *a: "files",
        build_blob_path=lambda *a, **k: f"blob-{next(paths)}"))
    monkeypatch.setattr("shared.storage.router.router.active_backend_id", lambda: store.backend)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id, worker._heartbeat = "cancel-test", SimpleNamespace(worker_uuid=uuid4())
    worker.audit_logger = SimpleNamespace(log=AsyncMock())
    worker.backup_semaphore, worker._onedrive_backup_semaphore = asyncio.Semaphore(4), asyncio.Semaphore(4)
    worker._tenant_backup_semaphores, worker._tenant_sem_lock = {}, asyncio.Lock()
    worker.get_sla_policy, worker.get_graph_client = AsyncMock(return_value=None), AsyncMock(return_value=microsoft)
    worker.flush_version_rows, worker._check_snapshot_anomaly = AsyncMock(return_value=0), AsyncMock()
    worker._owned_elsewhere = AsyncMock(return_value=False)
    worker._stream_graph_to_backend, worker._download_to_temp_resumable = upload, download
    worker._should_partition_sharepoint = worker._should_partition_onedrive = lambda *a: False

    async def channels(graph, resource, snapshot, tenant, message):
        items, size, _ = await bw.drain_team_channels(worker.worker_id, resource, tenant, snapshot, graph, "team",
                                                      [{"id": "channel", "displayName": "General"}])
        return {"item_count": items, "bytes_added": size}

    async def posts(graph, resource, snapshot, tenant, message):
        items, size = await worker.backup_group_mailbox_content(resource, tenant, snapshot, graph)
        return {"item_count": items, "bytes_added": size}
    worker.backup_teams_single, worker.backup_entra_single = channels, posts
    rid = await ops.resource(kind, user_id="user", drive_id="drive")
    async with store.factory.begin() as db:
        db.add(models.CopyWorkControl(id="global", enabled=True, micro_capacity=1, giant_capacity=1, total_capacity=2,
                                      tenant_capacity=2))
    copier = CopyWorkRunner(store.factory, worker.resume_copy_workflow)

    async def start():
        return await ops.job(rid)

    async def run(jid):
        """One backup, as the queue delivers it. Its snapshot, or None when the clean-up has deleted it."""
        try:
            await worker._process_single_backup(jid, {"jobId": str(jid), "resourceId": str(rid), "type": "INCREMENTAL"}, str(rid))
        except Exception as exc:  # the queue's part: log, and give up a cancelled job's message
            print("run ended with", type(exc).__name__, exc)
        while copies and await copier.run_once():
            pass
        async with store.factory() as db:
            return await db.scalar(select(models.Snapshot).where(models.Snapshot.job_id == jid))

    async def shown():
        """What the restore points hold together."""
        async with store.factory() as db:
            keys = await db.scalars(text("""SELECT i.external_id FROM snapshots s, snapshot_items_effective(s.id) i
                WHERE s.resource_id = :r AND s.status IN ('COMPLETED', 'PARTIAL') AND s.extra_data->>'cancelled_at' IS NULL"""),
                {"r": rid})
            return set(keys)

    def before_it_is_finished(action):
        """Do ``action`` once, when a run has read and stored everything and is about to be settled."""
        todo = [action]
        for name in ("_settle_inline_snapshot_finalize", "complete_snapshot"):
            async def step(*args, real=getattr(worker, name), **kwargs):
                if todo:
                    await todo.pop()()
                return await real(*args, **kwargs)
            setattr(worker, name, step)

    async def cursors():
        """Where the next backup of this resource starts to read."""
        async with store.factory() as db:
            marks = (await db.get(models.Resource, rid)).extra_data
            libraries = await db.execute(select(models.SharePointDriveDelta.drive_id, models.SharePointDriveDelta.delta_token))
            copies = (marks.get("drive_delta_tokens_by_site") or {}).values()      # read for a library without a row
            return ({k: v for k, v in marks.items() if v and k != "drive_delta_tokens_by_site"},
                    {**{drive: token for site in copies for drive, token in site.items()}, **dict(libraries.all())})

    async def an_hour_passes():
        async with store.factory.begin() as db:
            for table, columns in {"snapshots": ("started_at", "created_at", "completed_at"), "resources": ("last_backup_at",),
                                   "mail_folder_delta": ("updated_at",), "mail_folder_fingerprint": ("baseline_at",),
                                   "sharepoint_drive_delta": ("updated_at",)}.items():
                await db.execute(text(f"UPDATE {table} SET " + ", ".join(f"{c} = {c} - INTERVAL '1 hour'" for c in columns)))
            resource = await db.get(models.Resource, rid)
            marks = resource.extra_data.get("channel_modified_since")
            if marks:
                resource.extra_data = {**resource.extra_data, "channel_modified_since": {
                    k: f"{datetime.fromisoformat(v) - timedelta(hours=1):{STAMP}}" for k, v in marks.items()}}

    return SimpleNamespace(ops=ops, bw=bw, worker=worker, microsoft=microsoft, kind=kind, rid=rid, start=start, run=run,
                           shown=shown, before_it_is_finished=before_it_is_finished, an_hour_passes=an_hour_passes,
                           cursors=cursors)


async def changes_after_a_backup(world):
    """A finished backup an hour ago, and since then something new. Returns the finished one."""
    world.microsoft.put("old")
    first = await world.run(await world.start())
    assert first.status == SnapshotStatus.COMPLETED and "old" in await world.shown()
    await world.an_hour_passes()
    world.microsoft.times["new"] = f"{datetime.now(timezone.utc) - timedelta(minutes=30):{STAMP}}"
    world.microsoft.put("new")
    return first


@pytest.mark.parametrize("cleaned", [True, False], ids=["cleaned up first", "at once"])
@pytest.mark.parametrize("moment", ["reading", "read"])
@pytest.mark.parametrize("world", [*KINDS, (MAIL, False), (SHARED, False)], indirect=True,
                         ids=lambda kind: f"{kind[0].value} without copy work" if isinstance(kind, tuple) else kind.value)
async def test_the_next_backup_reads_what_a_cancelled_run_had_read(world, moment, cleaned):
    """Cancelled while Microsoft lists the changes, or with everything read and stored, just before the run is finished."""
    await changes_after_a_backup(world)
    before, jid = await world.cursors(), await world.start()

    async def cancel():
        await world.ops.cancel(jid)
    if moment == "reading":
        world.microsoft.reading = cancel
    else:
        world.before_it_is_finished(cancel)
    await world.run(jid)
    assert (await world.ops.row(models.Job, jid)).status == JobStatus.CANCELLED
    if moment == "reading" and world.kind in (SITE, CHANNEL, GROUP):
        assert await world.cursors() == before      # nothing was moved yet: the next backup reads only what is new
    if cleaned:
        await world.ops.sweep()
        assert "new" not in await world.shown()
    after = await world.run(await world.start())
    await world.ops.sweep()
    assert after.status == SnapshotStatus.COMPLETED
    assert {"old", "new"} <= await world.shown()


# ── Parts: one worker's part of a run is finished and has moved its cursor, another's is not ──
async def part(world, sid, index, status, **payload):
    async with world.ops.store.factory.begin() as db:
        snap = await db.get(models.Snapshot, sid)
        snap.extra_data = {**(snap.extra_data or {}), "partitioned": True}
        db.add(models.SnapshotPartition(snapshot_id=sid, job_id=snap.job_id, tenant_id=world.ops.store.tenant, resource_id=world.rid,
                                        partition_index=index, status=status, partition_type=payload.pop("kind"), payload=payload))


async def test_only_the_cursors_the_cancelled_run_moved_are_forgotten(world):
    """A site read in parts: one library is done, the others were not reached."""
    worker, store = world.worker, world.ops.store
    await worker._upsert_sharepoint_drive_delta(world.rid, "done", "kept")
    await worker._upsert_sharepoint_drive_delta(world.rid, "waiting", "kept")
    await world.an_hour_passes()
    jid = await world.start()
    sid = await world.ops.snapshot(jid, world.rid, SnapshotStatus.IN_PROGRESS, "new", ago=timedelta(minutes=20))
    await part(world, sid, 0, "COMPLETED", kind="SHAREPOINT_DRIVES")
    await part(world, sid, 1, "FAILED", kind="SHAREPOINT_DRIVES")
    await worker._upsert_sharepoint_drive_delta(world.rid, "done", "moved")
    async with store.factory.begin() as db:
        resource = await db.get(models.Resource, world.rid)
        resource.extra_data = {**resource.extra_data, "drive_delta_tokens_by_site": {"site": {"done": "moved", "waiting": "kept"}}}
    await world.ops.cancel(jid)
    assert await world.cursors() == ({"user_id": "user", "drive_id": "drive"}, {"waiting": "kept"})
    await worker._upsert_sharepoint_drive_delta(world.rid, "waiting", "the next backup's")
    await world.ops.sweep()             # must not take back what the next backup moved meanwhile
    assert (await world.cursors())[1] == {"waiting": "the next backup's"}


@pytest.mark.parametrize("world", [MAIL], indirect=True)
async def test_only_the_mail_folders_the_cancelled_run_read_are_read_in_full(world):
    worker = world.worker
    async def move(folder, token):
        await worker._persist_mail_delta_state(world.rid, new_tokens={folder: token}, ok_token_keys={folder},
                                               drained_fids={folder}, fingerprints_now={folder: "1|0|0"})
    await move("done", "kept")
    await move("waiting", "kept")
    await world.an_hour_passes()
    jid = await world.start()
    sid = await world.ops.snapshot(jid, world.rid, SnapshotStatus.IN_PROGRESS, "new", ago=timedelta(minutes=20), kind="EMAIL")
    await part(world, sid, 0, "COMPLETED", kind="MAIL_FOLDERS", folder_ids=["done"])
    await part(world, sid, 1, "FAILED", kind="MAIL_FOLDERS", folder_ids=["waiting"])
    await move("done", "moved")
    await world.ops.cancel(jid)
    resource = await world.ops.row(models.Resource, world.rid)
    tokens = {**resource.extra_data.get("mail_delta_tokens_by_folder", {}), **await worker._load_mail_folder_deltas(world.rid)}
    assert tokens == {"waiting": "kept"}
    assert set(await worker._load_mail_folder_fingerprints(world.rid)) == {"waiting"}
    assert "mail_folder_fingerprints" not in resource.extra_data


@pytest.mark.parametrize("world", [MAIL], indirect=True)
async def test_a_worker_that_has_not_noticed_the_cancel_moves_no_mail_cursor(world):
    """The handler looks for a cancel once before its last write; a cancel can come right after that look."""
    worker = world.worker

    async def move(token, fingerprint):
        await worker._persist_mail_delta_state(world.rid, new_tokens={"inbox": token}, ok_token_keys={"inbox"},
                                               drained_fids={"inbox"}, fingerprints_now={"inbox": fingerprint})
    await move("kept", "1|0|0")
    await world.an_hour_passes()
    jid = await world.start()
    sid = await world.ops.snapshot(jid, world.rid, SnapshotStatus.IN_PROGRESS, "new", ago=timedelta(minutes=20), kind="EMAIL")
    fingerprints = await worker._load_mail_folder_fingerprints(world.rid)
    await world.ops.cancel(jid)
    with sys.modules[type(worker).__module__]._cursor_run(sid):
        await move("moved", "2|0|0")
    assert await worker._load_mail_folder_deltas(world.rid) == {"inbox": "kept"}
    assert await worker._load_mail_folder_fingerprints(world.rid) == fingerprints
    assert "moved" not in str((await world.ops.row(models.Resource, world.rid)).extra_data)


@pytest.mark.parametrize("world", [MAIL], indirect=True)
async def test_throwing_a_bad_mail_cursor_away_does_not_bring_the_cancelled_runs_back(world, monkeypatch):
    """That write puts back the whole of resources.metadata as it was read; the cancel had taken cursors out meanwhile."""
    worker, module = world.worker, sys.modules[type(world.worker).__module__]
    monkeypatch.setattr(world.ops.js, "CANCEL_LOCK_WAIT_S", 1)
    jid, cancels = await world.start(), []
    sid = await world.ops.snapshot(jid, world.rid, SnapshotStatus.IN_PROGRESS, "new", ago=timedelta(minutes=1), kind="EMAIL")

    async def write(tokens, **more):
        with module._cursor_run(sid):
            await worker._persist_mail_delta_state(world.rid, new_tokens=tokens, ok_token_keys=set(tokens), drained_fids=set(tokens),
                                                   fingerprints_now=dict.fromkeys(tokens, "1|0|0"), **more)
    await write({"a": "moved", "b": "moved"})

    class Session:
        """The cancel comes when the write has read the resource and has not written it yet."""
        def __init__(self):
            self.session = world.ops.store.factory()

        async def __aenter__(self):
            session = await self.session.__aenter__()
            get = session.get

            async def read(model, *args, **kwargs):
                row = await get(model, *args, **kwargs)
                if model is models.Resource and not cancels:
                    cancels.append(asyncio.create_task(world.ops.cancel(jid)))
                    await asyncio.sleep(0.5)
                return row
            session.get = read
            return session

        async def __aexit__(self, *args):
            return await self.session.__aexit__(*args)
    monkeypatch.setattr(module, "async_session_factory", Session)
    await write({}, evicted_token_keys={"a"})
    await cancels[0]
    assert (await world.ops.row(models.Job, jid)).status == JobStatus.CANCELLED
    assert "moved" not in str((await world.ops.row(models.Resource, world.rid)).extra_data)
    assert await worker._load_mail_folder_deltas(world.rid) == {}


@pytest.mark.parametrize("stored", [True, False])
@pytest.mark.parametrize("key, kind, item", [
    ("delta_token", ResourceType.TEAMS_CHAT_EXPORT, "TEAMS_CHAT_MESSAGE"), ("chat_delta_tokens", ResourceType.TEAMS_CHAT, "TEAMS_CHAT_MESSAGE"),
    ("calendar_delta_token", ResourceType.ENTRA_USER, "USER_CALENDAR"), ("mail_delta_token", ResourceType.MAILBOX, "EMAIL"),
    ("calendar_subcalendar_fetched_at", ResourceType.USER_CALENDAR, "CALENDAR_EVENT"),
    ("group_mailbox_watermark", GROUP, "GROUP_MAILBOX_POST"), ("group_mailbox_attachments_from", GROUP, "GROUP_MAILBOX_ATTACHMENT")])
async def test_a_cursor_without_a_date_is_forgotten_when_the_run_stored_something(ops, key, kind, item, stored):
    rid = await ops.resource(kind, **{key: "somewhere", "other": 1})
    jid = await ops.job(rid)
    await ops.snapshot(jid, rid, SnapshotStatus.IN_PROGRESS, *(["a"] if stored else []), kind=item)
    await ops.cancel(jid)
    assert (await ops.row(models.Resource, rid)).extra_data == ({"other": 1} if stored else {key: "somewhere", "other": 1})


async def test_a_cursor_that_is_being_written_when_the_cancel_comes_is_forgotten_too(world, monkeypatch):
    """The cancel waits for that write. After it, the run may not write another."""
    from shared.cursor_rewind import may_move_cursor
    monkeypatch.setattr(world.ops.js, "CANCEL_LOCK_WAIT_S", 10)
    jid = await world.start()
    sid = await world.ops.snapshot(jid, world.rid, SnapshotStatus.IN_PROGRESS, "new")
    async with world.ops.store.factory.begin() as write:
        assert await may_move_cursor(write, sid)
        write.add(models.SharePointDriveDelta(resource_id=world.rid, drive_id="drive", delta_token="moved"))
        await write.flush()
        cancel = asyncio.create_task(world.ops.cancel(jid))
        await asyncio.sleep(0.5)
        assert not cancel.done()
    await cancel
    assert (await world.cursors())[1] == {}
    async with world.ops.store.factory() as late:
        assert not await may_move_cursor(late, sid)


@pytest.mark.parametrize("why", ["the run carries the cancel's mark", "the run began after the cancel"])
async def test_each_sign_of_a_cancel_alone_stops_a_cursor(world, why):
    """A COMPLETED run with the mark comes from an older build; a worker can also create its run in a job cancelled a moment ago."""
    from shared.cursor_rewind import may_move_cursor
    marked = why.startswith("the run carries")
    rid, jid = world.rid, await world.start()
    ordinary = await world.ops.snapshot(jid, rid, SnapshotStatus.COMPLETED if marked else SnapshotStatus.IN_PROGRESS, "new")
    async with world.ops.store.factory() as db:
        assert await may_move_cursor(db, ordinary)
    if marked:
        async with world.ops.store.factory.begin() as db:
            (await db.get(models.Snapshot, ordinary)).extra_data = {"cancelled_at": "2026-12-24T10:00:00+00:00"}
    else:
        async with world.ops.store.factory.begin() as db:
            (await db.get(models.Job, jid)).status = JobStatus.CANCELLED
    with sys.modules[type(world.worker).__module__]._cursor_run(ordinary):
        await world.worker._upsert_sharepoint_drive_delta(rid, "drive", "moved")
    assert (await world.cursors())[1] == {}


async def test_a_cursor_stamped_a_little_before_the_run_began_is_forgotten_too(world):
    """The clocks of worker and database differ. Five minutes are allowed for that, not more: the rest is read as before."""
    jid = await world.start()
    sid = await world.ops.snapshot(jid, world.rid, SnapshotStatus.IN_PROGRESS, "new", ago=timedelta(minutes=30))
    began = (await world.ops.row(models.Snapshot, sid)).started_at
    for drive, minutes in (("clock", 3), ("earlier", 10)):
        await world.worker._upsert_sharepoint_drive_delta(world.rid, drive, "token")
        async with world.ops.store.factory.begin() as db:
            await db.execute(text("UPDATE sharepoint_drive_delta SET updated_at = :at WHERE drive_id = :d"),
                             {"at": began - timedelta(minutes=minutes), "d": drive})
    await world.ops.cancel(jid)
    assert (await world.cursors())[1] == {"earlier": "token"}


async def test_an_orphan_of_a_failed_job_gives_its_cursors_back_too(world):
    """Not cancelled by anybody: the clean-up deletes a running backup nobody owns when its job has failed."""
    jid = await world.start()
    sid = await world.ops.snapshot(jid, world.rid, SnapshotStatus.IN_PROGRESS, "new")
    await world.worker._upsert_sharepoint_drive_delta(world.rid, "drive", "moved")
    async with world.ops.store.factory.begin() as db:
        (await db.get(models.Job, jid)).status = JobStatus.FAILED
    await world.ops.sweep()
    assert await world.ops.row(models.Snapshot, sid) is None and (await world.cursors())[1] == {}


async def test_a_message_of_a_cancelled_job_gives_the_cursors_back_too(world):
    """The worker that is handed a cancelled job deletes what it finds still running, and nothing else."""
    from shared.backup_cleanup import cleanup_cancelled_snapshots
    ops, jid = world.ops, await world.start()
    other = await ops.resource(world.kind)
    kept = await ops.snapshot(jid, other, SnapshotStatus.COMPLETED, "a")
    sid = await ops.snapshot(jid, world.rid, SnapshotStatus.IN_PROGRESS, "new")
    for rid in (world.rid, other):
        await world.worker._upsert_sharepoint_drive_delta(rid, f"drive-{rid}", "moved")
    async with ops.store.factory.begin() as db:
        (await db.get(models.Job, jid)).status = JobStatus.CANCELLED

    class Storage:
        async def delete_blob(self, container, path):
            ops.deleted.append(path)
    await cleanup_cancelled_snapshots(job_id=jid, session_factory=ops.store.factory, shard=Storage(),
                                      container_resolver=lambda item: "files")
    assert (await world.cursors())[1] == {f"drive-{other}": "moved"}
    assert ops.deleted == [f"{sid}/new"] and await ops.rows(kept) == {"a"}


@pytest.mark.parametrize("key", ["mail_delta_tokens_by_folder", "mail_folder_fingerprints", "drive_delta_tokens_by_site"])
async def test_the_resources_own_copy_of_a_cursor_goes_even_without_a_row_in_the_table(ops, key):
    """It is read for a folder without a row, and a folder's first cursor is written there first."""
    rid = await ops.resource(MAIL, **{key: {"inbox": "moved"}, "other": 1})
    jid = await ops.job(rid)
    await ops.snapshot(jid, rid, SnapshotStatus.IN_PROGRESS, "new", kind="EMAIL")
    await ops.cancel(jid)
    assert (await ops.row(models.Resource, rid)).extra_data == {"other": 1}


@pytest.mark.parametrize("since", [None, {"read": "2099-01-01T00:00:00Z", "waiting": "2020-01-01T00:00:00Z"}])
async def test_only_the_channels_the_cancelled_run_read_are_read_in_full(ops, since):
    """``None``: an empty mark must not stop the cancel."""
    rid = await ops.resource(CHANNEL, channel_modified_since=since, channel_delta_tokens=None)
    jid = await ops.job(rid)
    await ops.snapshot(jid, rid, SnapshotStatus.IN_PROGRESS)
    await ops.cancel(jid)
    assert (await ops.row(models.Job, jid)).status == JobStatus.CANCELLED
    marks = (await ops.row(models.Resource, rid)).extra_data
    assert marks["channel_modified_since"] == (since and {"waiting": "2020-01-01T00:00:00Z"})


@pytest.mark.parametrize("bad, path", [("a\x00b", "C:\\u0000"), ("a\ud83db", "C:")], ids=["a zero byte", "half a surrogate pair"])
async def test_a_character_the_database_cannot_read_does_not_stop_the_cancel(ops, bad, path):
    """resources.metadata is json: it stores such a character, but jsonb, which the cancel needs, refuses it."""
    rid = await ops.resource(MAIL, note=bad, face="\U0001f600", path=path, mail_delta_tokens_by_folder={"inbox": "moved"})
    jid = await ops.job(rid)
    await ops.snapshot(jid, rid, SnapshotStatus.IN_PROGRESS, "a", kind="EMAIL")
    await ops.cancel(jid)
    assert (await ops.row(models.Job, jid)).status == JobStatus.CANCELLED
    assert (await ops.row(models.Resource, rid)).extra_data == {"note": "ab", "face": "\U0001f600", "path": path}


@pytest.mark.parametrize("gone", [False, True], ids=["tried again next time", "given up"])
@pytest.mark.parametrize("world", [CHANNEL], indirect=True, ids=["TEAMS_CHANNEL"])
async def test_replies_waiting_from_an_earlier_run_are_not_lost_with_a_cancelled_full_run(world, monkeypatch, gone):
    """A full run that cannot read one thread keeps the channel's mark but already drops the threads it could read from the
    list of threads to try again. Cancelled, it had been the only one to hold those."""
    ops, microsoft, module = world.ops, world.microsoft, sys.modules[type(world.worker).__module__]
    async with ops.store.factory.begin() as db:
        resource = await db.get(models.Resource, world.rid)
        resource.extra_data = {**resource.extra_data, "channel_modified_since": {"channel": "2026-12-20T00:00:00Z", "quiet": "2026-12-20T00:00:00Z"},
                               "channel_history_listed": {"channel": True}, "channel_reply_retry": {"channel": {"waiting": 0, **({"unreadable": module._CHANNEL_REPLY_RETRY_RUNS - 1} if gone else {})}}}
    microsoft.times.update(waiting="2026-12-01T00:00:00Z", unreadable="2026-12-01T00:00:00Z")
    microsoft.put("waiting", "unreadable")

    async def replies(graph, team, channel, roots, errors):
        errors.update({root["id"]: (gone, "404" if gone else "503") for root in roots if root["id"] == "unreadable"})
        return {root["id"]: [{"id": f"reply-{root['id']}"}] for root in roots if root["id"] != "unreadable"}
    monkeypatch.setattr(module, "fetch_channel_replies", replies)
    jid = await world.start()
    sid = await ops.snapshot(jid, world.rid, SnapshotStatus.IN_PROGRESS, ago=timedelta(seconds=5))
    async with ops.store.factory() as db:
        tenant = await db.get(models.Tenant, ops.store.tenant)
    await module.drain_team_channels("w", await ops.row(models.Resource, world.rid), tenant, await ops.row(models.Snapshot, sid),
                                     microsoft, "team", [{"id": "channel", "displayName": "General"}], force_full=True)
    assert "reply-waiting" in await ops.rows(sid)
    marks = (await ops.row(models.Resource, world.rid)).extra_data
    assert ("channel" in marks["channel_reply_retry"], "channel" in marks.get("channel_reply_inaccessible", {})) == (not gone, gone)
    await ops.cancel(jid)
    marks = (await ops.row(models.Resource, world.rid)).extra_data
    assert marks["channel_modified_since"] == {"quiet": "2026-12-20T00:00:00Z"}     # "channel" is read in full again


async def test_deleting_an_expired_backup_leaves_the_cursors_alone(world):
    """The same clean-up finishes what retention has marked: a finished backup whose time is up."""
    sid = await world.ops.snapshot(await world.start(), world.rid, SnapshotStatus.PENDING_DELETION, "old")
    await world.worker._upsert_sharepoint_drive_delta(world.rid, "drive", "moved")
    await world.ops.sweep()
    assert await world.ops.row(models.Snapshot, sid) is None and (await world.cursors())[1] == {"drive": "moved"}


# ── The last part and the cancel at the same time ──
def after_the_status_is_written(worker, action):
    """``action`` between the two transactions that finish a run in parts: its status is committed, its totals are not."""
    carry = worker._carry_forward_partitioned_user_mail

    async def first(snapshot_id):
        async with sys.modules[type(worker).__module__].async_session_factory() as db:
            if (await db.get(models.Snapshot, snapshot_id)).status == SnapshotStatus.IN_PROGRESS:
                return await carry(snapshot_id)     # a mailbox is carried before its status is written
        worker._carry_forward_partitioned_user_mail = carry
        await action()
        return await carry(snapshot_id)
    worker._carry_forward_partitioned_user_mail = first


@pytest.mark.parametrize("world", [(MAIL, False)], indirect=True)
async def test_a_mailbox_in_parts_that_was_finished_when_the_cancel_came_is_a_whole_backup(world):
    """It still gets the mail that did not change, which the cancel used to skip."""
    worker, ops = world.worker, world.ops
    await ops.snapshot(await ops.job(world.rid, status=JobStatus.COMPLETED), world.rid, SnapshotStatus.COMPLETED, "old",
                       ago=timedelta(hours=9), kind="EMAIL")
    jid = await world.start()
    sid = await ops.snapshot(jid, world.rid, SnapshotStatus.IN_PROGRESS, "new", kind="EMAIL")
    await part(world, sid, 0, "COMPLETED", kind="MAIL_FOLDERS", folder_ids=["inbox"], carry_forward={
        "resumed_any": True, "excluded_paths": [], "drained_keys": ["inbox"], "tombstoned_ids": [], "all_folders_fallback": False})
    await worker._persist_mail_delta_state(world.rid, new_tokens={"inbox": "moved"}, ok_token_keys={"inbox"}, drained_fids=set(),
                                           fingerprints_now={})

    async def cancel():
        await ops.cancel(jid)
    after_the_status_is_written(worker, cancel)
    await worker._finalize_partitioned_snapshot(sid)
    await ops.sweep()
    snap = await ops.row(models.Snapshot, sid)
    assert snap is not None and snap.status == SnapshotStatus.COMPLETED and snap.item_count == 2
    assert not {"finalize_cancelled", "mail_carry_forward_failed"} & {k for k, v in snap.extra_data.items() if v}
    async with ops.store.factory() as db:
        held = set(await db.scalars(text("SELECT external_id FROM snapshot_items_effective(:s)"), {"s": sid}))
    assert held == {"old", "new"} and await worker._load_mail_folder_deltas(world.rid) == {"inbox": "moved"}
    resource = await ops.row(models.Resource, world.rid)
    assert (resource.last_backup_status, resource.last_backup_job_id) == ("COMPLETED", jid)


@pytest.mark.parametrize("moment", ["when the last part is read", "when all parts are finished"])
async def test_a_split_drive_moves_its_cursor_only_with_a_kept_backup(run, ops, monkeypatch, moment):
    """The parts of a cancelled drive went on to the end, and the last one moved the cursor of the deleted run."""
    async def cancelled(job_id):
        return (await ops.row(models.Job, job_id)).status == JobStatus.CANCELLED
    monkeypatch.setattr(sys.modules[type(run.worker).__module__], "_is_job_cancelled", cancelled)
    await run.turn()
    jid = (await ops.row(models.Snapshot, run.points[0])).job_id
    *parts, last = await run.parts()
    await run.read(*parts)
    kept = moment == "when all parts are finished"
    if kept:
        after_the_status_is_written(run.worker, lambda: ops.cancel(jid))
    else:
        finalize = run.worker._finalize_partitioned_snapshot

        async def cancel_then_finalize(*args, **kwargs):
            run.worker._finalize_partitioned_snapshot = finalize
            await ops.cancel(jid)
            return await finalize(*args, **kwargs)
        run.worker._finalize_partitioned_snapshot = cancel_then_finalize
    await run.read(last)
    assert (await ops.row(models.Job, jid)).status == JobStatus.CANCELLED
    assert (await run.result())[0] == ("COMPLETED" if kept else "FAILED")
    await ops.sweep()
    assert (await ops.row(models.Snapshot, run.points[0]) is not None) == kept
    await run.next_run()
    assert await run.result() == ("COMPLETED", len(run.drive.log))
    assert await run.shown() == {key: item["eTag"] for key, item in run.drive.live.items()}


# ── A run stays cancelled: nobody makes a backup of it afterwards ──
async def heartbeats(ops):
    async with ops.store.engine.begin() as db:
        await db.execute(text("CREATE TABLE IF NOT EXISTS worker_heartbeats (worker_id UUID PRIMARY KEY, replica_id TEXT, "
                              "service_name TEXT, last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), started_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"))


@pytest.mark.parametrize("late", ["the worker's result", "the reconciler"])
@pytest.mark.parametrize("world", [GROUP], indirect=True, ids=["M365_GROUP"])
async def test_a_cancelled_run_never_becomes_a_backup_again(world, late):
    """It did: COMPLETED until its rows were deleted. A next backup in that time took its files for stored (seen here with
    a group post's attachment) and stayed without them for good; and it was listed as a restore point."""
    from shared import reconciler
    ops, worker, attachment = world.ops, world.worker, {
        "@odata.type": "#microsoft.graph.fileAttachment", "id": "att", "name": "a.txt", "size": 3, "contentType": "text/plain"}

    async def batch(requests):
        return {r.id: SimpleNamespace(status=200, body={"value": [] if "/channels/" in r.url else [
            {"id": f"post-{r.id}", "body": {"content": "x"}, "attachments": [attachment]}]}) for r in requests}

    async def listed(group, thread, post, content=True, links=False):
        return [{**attachment, "contentBytes": "YWJj"}]
    world.microsoft.batch, world.microsoft.list_group_post_attachments = batch, listed
    await changes_after_a_backup(world)
    jid = await world.start()
    if late == "the reconciler":
        async def cancel():         # every part of the run is done, the run itself is not
            async with ops.store.factory() as db:
                sid = await db.scalar(select(models.Snapshot.id).where(models.Snapshot.job_id == jid))
            await part(world, sid, 0, "COMPLETED", kind="SHAREPOINT_DRIVES")
            await ops.cancel(jid)
        world.before_it_is_finished(cancel)
        await world.run(jid)
        await heartbeats(ops)
        async with ops.store.factory() as db:
            await reconciler.sweep_orphans(db)
    else:
        write = worker._write_snapshot_terminal

        async def cancel_then_write(*args, **kwargs):       # after the worker's last look for a cancel
            worker._write_snapshot_terminal = write
            await ops.cancel(jid)
            return await write(*args, **kwargs)
        worker._write_snapshot_terminal = cancel_then_write
        await world.run(jid)
    async with ops.store.factory() as db:
        assert await db.scalar(select(models.Snapshot.status).where(models.Snapshot.job_id == jid)) == SnapshotStatus.FAILED
    await world.run(await world.start())
    await ops.sweep()
    await world.run(await world.start())
    assert {"post-new", "post-new::att"} <= await world.shown()


@pytest.mark.parametrize("world", [(ResourceType.ONEDRIVE, False)], indirect=True, ids=["ONEDRIVE"])
async def test_the_older_file_path_does_not_take_the_cancels_mark_away(world):
    """BACKUP_FANOUT_ENABLED=false: it wrote its whole copy of the run back, IN_PROGRESS and without the mark."""
    ops, worker, jid = world.ops, world.worker, await world.start()

    async def listed(drive, token):
        await ops.cancel(jid)
        return {"value": []}
    world.microsoft.get_drive_items_delta = listed
    async with ops.store.factory() as db:
        tenant = await db.get(models.Tenant, ops.store.tenant)
    await worker._backup_files_parallel([await ops.row(models.Resource, world.rid)], world.microsoft, tenant,
                                        {"jobId": str(jid), "resourceId": str(world.rid)}, jid)
    async with ops.store.factory() as db:
        run = await db.scalar(select(models.Snapshot).where(models.Snapshot.job_id == jid))
    assert run.status == SnapshotStatus.FAILED and run.extra_data["cancelled_at"]
    assert run.delta_tokens_json["files_total"] == 0


async def test_a_cancelled_run_an_older_build_had_made_a_backup_is_nobodys_last_backup(world):
    """During an upgrade such a row can still be there: COMPLETED, cancelled, and about to be deleted."""
    from shared.group_post_attachments import PostAttachments
    ops, worker, store = world.ops, world.worker, world.ops.store
    jid, cancelled = await world.start(), {"cancelled_at": "2026-12-24T10:00:00+00:00"}
    kept = await ops.snapshot(jid, world.rid, SnapshotStatus.COMPLETED, ago=timedelta(hours=3))
    gone = await ops.snapshot(jid, world.rid, SnapshotStatus.COMPLETED, extra=cancelled, ago=timedelta(hours=1))
    now = await ops.row(models.Snapshot, await ops.snapshot(await world.start(), world.rid, SnapshotStatus.IN_PROGRESS, ago=timedelta()))
    async with store.factory.begin() as db:
        for sid, who in ((kept, "kept"), (gone, "gone")):
            for kind, parent, meta in (
                    ("SHAREPOINT_LIST", None, {"site_id": "site", "rest_complete": "true"}),
                    ("SHAREPOINT_LIST_ITEM", None, {"source": "sp_rest", "site_id": "site", "row_version": "1"}),
                    ("USER_CONTACT", None, {}), ("GROUP_MAILBOX_POST", None, {}), ("GROUP_MAILBOX_ATTACHMENT", f"{who}-post", {})):
                db.add(models.SnapshotItem(snapshot_id=sid, tenant_id=store.tenant, backend_id=store.backend, item_type=kind,
                                           external_id=f"{who}-post::att" if parent else f"{who}-{'post' if 'POST' in kind else kind}",
                                           name=who, parent_external_id=parent, extra_data=meta))
    prior, lists = await worker._previous_sp_lists(now, "site")
    assert (prior, set(lists)) == (kept, {"kept-SHAREPOINT_LIST"})
    assert set(await worker._previous_sp_rest_rows(now, "site")) == {"kept-SHAREPOINT_LIST_ITEM"}
    module = sys.modules[type(worker).__module__]
    assert [row[2] for row in await module._unseen_contact_tombstones(now, set())] == ["kept-USER_CONTACT"]
    assert (await worker._get_power_bi_previous_state(world.rid, exclude_snapshot_id=now.id))["latest_snapshot_id"] in (kept, str(kept))
    posts = PostAttachments(store.factory, None, "group", world.rid, {"snapshot_id": now.id}, store=None, persist=None, small_max=0)
    assert await posts.stored_posts(["kept-post", "gone-post"]) == {"kept-post"}
    listed = [{"id": "att"}]
    assert await posts.missing([("t", "kept-post", "/", listed), ("t", "gone-post", "/", listed)]) == [("t", "gone-post", "/", listed)]


# ── Archive and chats have no cursor of their own to move: they compare with the last backup ──
async def test_an_archive_item_only_a_cancelled_run_stored_is_exported_again(ops, backup, monkeypatch):
    store = ops.store

    async def turn(items):
        monkeypatch.setattr(archive_items, "TOTAL", items)
        await backup.begin()
        return await backup.turn(lambda item, nth: None)

    await turn(2)
    await backup.finish()
    await turn(3)
    cancelled = backup.scope[1]
    await ops.cancel(cancelled.job_id)
    await ops.sweep()
    assert await ops.row(models.Snapshot, cancelled.id) is None
    result = await turn(3)
    assert (result["item_count"], result["files_failed"], result["new_item_count"]) == (3, 0, 1)


@pytest.mark.parametrize("cleaned", [True, False], ids=["cleaned up first", "at once"])
async def test_a_chat_message_only_a_cancelled_run_captured_is_in_the_next_backup(ops, source_adapter, cleaned):
    store, source, news = ops.store, source_adapter.source, []

    async def feed(link, *, since=None):
        """Microsoft's list of changed chats, from a position in ``news`` or from a time."""
        start = int(link) if link else next((n for n, (at, _) in enumerate(news) if at >= since), len(news))
        return {chat for _, chat in news[start:]}, str(len(news))

    async def latest(chat):
        return max((at for at, c in news if c == chat), default=datetime(2020, 1, 1, tzinfo=timezone.utc))
    source.message_delta, source.latest_message_change = feed, latest

    async def capture(finish):
        scope = await store.new_scope()
        assert (await source_adapter.run(scope))["outcome"] == "complete"
        if finish:
            async with store.factory.begin() as db:
                snap = await db.get(models.Snapshot, scope.snapshot_id)
                snap.status, snap.completed_at = SnapshotStatus.COMPLETED, datetime.utcnow()
                (await db.get(models.Job, snap.job_id)).status = JobStatus.COMPLETED
        return scope.snapshot_id

    async def messages(sid):
        async with store.factory() as db:
            return set(await db.scalars(text("""SELECT v.graph_id FROM snapshot_items_effective(:s) i
                JOIN chat_item_versions v ON v.id = i.chat_version_id"""), {"s": sid}))

    async with store.engine.begin() as conn:
        await conn.execute(text(SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION))
    first = await capture(finish=True)
    source.messages["chat-alpha"] += [{"id": "message-new", "body": {"content": "new"}, "attachments": []}]
    news.append((datetime.now(timezone.utc), "chat-alpha"))
    cancelled = await capture(finish=False)
    assert await messages(cancelled) == {"message-alpha", "message-new"}
    await ops.cancel((await ops.row(models.Snapshot, cancelled)).job_id)
    if cleaned:
        await ops.sweep()
    after = await capture(finish=True)
    await ops.sweep()
    assert await ops.row(models.Snapshot, cancelled) is None
    assert await messages(first) == {"message-alpha"} and await messages(after) == {"message-alpha", "message-new"}


async def test_the_older_chat_writers_cursors_go_with_the_run(ops):
    """They belong to the chat and move with every read. The next run reads past them while the failed run is there."""
    rid = await ops.resource(ResourceType.USER_CHATS)
    jid = await ops.job(rid)
    sid = await ops.snapshot(jid, rid, SnapshotStatus.IN_PROGRESS)
    async with ops.store.factory.begin() as db:
        for chat in ("read", "untouched"):
            db.add(models.ChatThread(tenant_id=ops.store.tenant, chat_id=chat, drain_cursor="2026-12-24T10:00:00Z",
                                     last_drained_at=datetime.now(timezone.utc)))
        db.add(models.SnapshotItem(snapshot_id=sid, tenant_id=ops.store.tenant, backend_id=ops.store.backend, name="m",
                                   external_id="m", item_type="TEAMS_CHAT_MESSAGE", parent_external_id="read"))
    await ops.cancel(jid)
    await ops.sweep()
    async with ops.store.factory() as db:
        threads = (await db.execute(select(models.ChatThread.chat_id, models.ChatThread.drain_cursor,
                                           models.ChatThread.last_drained_at.is_(None)))).all()
    assert await ops.row(models.Snapshot, sid) is None
    assert sorted(map(tuple, threads)) == [("read", None, True), ("untouched", "2026-12-24T10:00:00Z", False)]


# ── Azure databases export the rows changed since resources.last_backup_at ──
async def azure_worker(ops, monkeypatch, backup):
    """The Azure worker; ``backup`` stands in for the PostgreSQL export."""
    handlers = {"vm_handler": "VmBackupHandler", "sql_handler": "SqlBackupHandler", "sql_restore_handler": "SqlRestoreHandler",
                "vm_restore_handler": "VmRestoreHandler", "postgres_handler": "PostgresBackupHandler",
                "postgres_restore_handler": "PostgresRestoreHandler"}
    for name in ["", *handlers]:            # they need Azure's own packages, which the tests do not install
        module = ModuleType(f"handlers.{name}".rstrip("."))
        if name:
            setattr(module, handlers[name], object)
        else:
            module.__path__ = [str(ROOT / "workers/azure-workload-worker/handlers")]     # the rest is real
        monkeypatch.setitem(sys.modules, module.__name__, module)
    spec = importlib.util.spec_from_file_location("azure_worker_cancel", ROOT / "workers/azure-workload-worker/main.py")
    azure = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(azure)
    monkeypatch.setattr(azure, "async_session_factory", ops.store.factory)
    async with ops.store.engine.begin() as db:      # as in an upgraded database: this worker names no storage backend
        await db.execute(text("ALTER TABLE snapshots ALTER COLUMN backend_id DROP NOT NULL"))
    worker = azure.AzureWorkloadWorker.__new__(azure.AzureWorkloadWorker)
    worker.worker_id, worker.pg_handler = "test", SimpleNamespace(backup=backup)
    return worker


@pytest.mark.parametrize("counting", [0.5, 2.5], ids=lambda s: f"the cancel holds the job for {s} s")
async def test_an_azure_export_that_ends_while_its_job_is_cancelled_does_not_block_the_cancel(ops, monkeypatch, counting):
    """Both write the job and the snapshot. In different order that is a deadlock: the cancel answered 500, or the export's
    outcome was written over it."""
    rid = await ops.resource(ResourceType.AZURE_POSTGRESQL)
    jid, tasks, holds = await ops.job(rid, status=JobStatus.QUEUED), [], asyncio.Event()
    count_items = ops.js.cancel_copy_work

    async def slowly(*args, **kwargs):      # the first thing the cancel does once it has the job
        holds.set()
        await asyncio.sleep(counting)
        return await count_items(*args, **kwargs)
    monkeypatch.setattr(ops.js, "cancel_copy_work", slowly)

    async def backup(resource, tenant, snapshot, message):
        resource.extra_data = {**(resource.extra_data or {}), "last_full_backup_at": "now"}     # as both database handlers do
        snapshot.extra_data = {"server_name": "s"}
        tasks.append(asyncio.create_task(ops.cancel(jid)))
        await holds.wait()
        return {"success": True, "tables_exported": 1, "total_size_bytes": 1}
    await (await azure_worker(ops, monkeypatch, backup)).process_backup_message({"jobId": str(jid), "resourceId": str(rid)})
    assert await tasks[0] is None
    assert (await ops.row(models.Job, jid)).status == JobStatus.CANCELLED
    async with ops.store.factory() as db:
        assert await db.scalar(select(models.Snapshot.status).where(models.Snapshot.job_id == jid)) == SnapshotStatus.FAILED
    assert (await ops.row(models.Resource, rid)).last_backup_at is None


async def test_a_cancelled_azure_database_export_does_not_move_its_starting_point(ops, monkeypatch):
    rid = await ops.resource(ResourceType.AZURE_POSTGRESQL)

    async def export(cancel):
        jid = await ops.job(rid, status=JobStatus.QUEUED)

        async def backup(resource, tenant, snapshot, message):
            if cancel:
                await ops.cancel(jid)
            return {"success": True, "tables_exported": 1, "total_size_bytes": 1}
        await (await azure_worker(ops, monkeypatch, backup)).process_backup_message({"jobId": str(jid), "resourceId": str(rid)})
        await ops.sweep()
        async with ops.store.factory() as db:
            kept = await db.scalar(select(models.Snapshot.status).where(models.Snapshot.job_id == jid))
        resource = await ops.row(models.Resource, rid)
        return (await ops.row(models.Job, jid)).status, kept, resource.last_backup_status, resource.last_backup_at

    assert await export(cancel=True) == (JobStatus.CANCELLED, None, "CANCELLED", None)
    assert (await export(cancel=False))[:3] == (JobStatus.COMPLETED, SnapshotStatus.COMPLETED, "COMPLETED")
