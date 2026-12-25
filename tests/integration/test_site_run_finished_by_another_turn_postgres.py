"""A site whose run was interrupted and is finished by another worker turn: files changed in between.

Rollout rehearsal 2026-12-24: the first turn had stored 3,750 of 4,175 files, the second listed the site
again. Its row for a file already there was dropped (on conflict do nothing) and the library's cursor moved:
80 files kept their old version and 7 deleted ones stayed, COMPLETED, in every later backup too."""
from __future__ import annotations

import asyncio
import hashlib
import tempfile
from datetime import datetime, timedelta, timezone
from itertools import count
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from asyncpg.exceptions import ConnectionDoesNotExistError
from sqlalchemy import event, func, select

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from shared import models, provider_work

pytestmark = pytest.mark.integration
DRIVE = "drive-1"


class Site:
    """Microsoft's side of one library: a change log, read from a cursor like Graph's delta."""

    def __init__(self):
        self.log, self.live, self.versions = [], {}, count(1)
        self.pages, self.downloads = [], {}

    def put(self, key, body, name=None):
        self.live[key] = {
            "id": key, "name": name or f"{key}.bin", "size": len(body), "eTag": f'"{{GUID-{key}}},{next(self.versions)}"',
            "lastModifiedDateTime": "2026-12-24T03:00:00Z", "file": {}, "body": body,
            "parentReference": {"driveId": DRIVE, "path": f"/drives/{DRIVE}/root:"}}
        self.log.append((key, dict(self.live[key])))

    def delete(self, key):
        self.live.pop(key)
        self.log.append((key, {"id": key, "deleted": {"state": "deleted"}, "parentReference": {"driveId": DRIVE}}))

    async def get_sharepoint_subsites(self, site):
        return {"value": []}

    async def list_sharepoint_site_drives(self, site):
        return [{"id": DRIVE, "name": "Documents", "webUrl": "https://fixture.example/sites/a/Documents"}]

    async def iter_sharepoint_site_all_drive_items(self, site, tokens, holder, *, allowed_drive_ids):
        cursor = tokens.get(DRIVE)
        latest = {key: item for key, item in self.log[int(cursor or 0):]}
        for item in latest.values():
            if cursor or "deleted" not in item:
                yield {**item, "_drive_id": DRIVE, "_drive_name": "Documents"}
        for page in self.pages:             # what a page fetched later in the same listing says
            for item in await page():
                yield {**item, "_drive_id": DRIVE, "_drive_name": "Documents"}
        holder[DRIVE] = {"deltaLink": str(len(self.log))}

    async def get_sharepoint_site_lists(self, site, *, strict_rest):
        return {"_site_web_url": "https://fixture.example/sites/a", "value": []}

    async def get_download_url(self, drive, key):
        if key in self.downloads:
            await self.downloads[key]()
        body = self.live[key]["body"]
        return f"https://download.invalid/{body}", len(body), ""

    async def list_file_permissions(self, drive, key):
        return []


@pytest.fixture
async def run(store, bw, monkeypatch):
    blobs, paths, site = {}, count(), Site()
    scope = await store.new_scope()

    async def head(container, path):
        return {"size": len(blobs[path])} if path in blobs else None

    async def upload(container_name, blob_path, content=None, shard=None, file_path=None, **_):
        if file_path:
            with open(file_path, "rb") as f:
                content = f.read()
        blobs[blob_path] = content
        return {"success": True}

    async def download(*, download_url, file_name, **_):
        body = download_url.rsplit("/", 1)[1].encode()
        with tempfile.NamedTemporaryFile(delete=False) as f:
            f.write(body)
        return f.name, hashlib.sha256(body).hexdigest()

    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    monkeypatch.setattr(bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(bw, "upload_blob_with_retry_from_file", upload)
    monkeypatch.setattr(bw, "azure_storage_manager", SimpleNamespace(
        get_shard_for_resource=lambda *a: SimpleNamespace(get_blob_properties=head),
        get_container_name=lambda *a: "files", build_blob_path=lambda *a: f"blob-{next(paths)}"))
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id, worker.backup_semaphore = "site-turn-test", asyncio.Semaphore(8)
    worker.get_sla_policy = AsyncMock(return_value=None)
    worker._should_partition_sharepoint = lambda drives: False
    worker._download_to_temp_resumable = download
    async with store.factory.begin() as db:
        resource = await db.get(models.Resource, store.resource)
        resource.type, resource.extra_data = models.ResourceType.SHAREPOINT_SITE, {}
        await provider_work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0,
                                        continuation={"kind": "single"})

    async def claim():
        """The next turn's ownership; the last turn's lease has run out."""
        async with store.factory.begin() as db:
            for row in await db.scalars(select(models.ProviderWork)):
                row.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        async with store.factory.begin() as db:
            return await provider_work.claim_due_work(db, owner_id=uuid4())

    part = uuid4()

    async def claim_part():
        """The next turn of the site's second part."""
        async with store.factory.begin() as db:
            snapshot = await db.get(models.Snapshot, scope.snapshot_id)
            if await db.get(models.SnapshotPartition, part) is None:
                db.add(models.SnapshotPartition(id=part, snapshot_id=snapshot.id, job_id=snapshot.job_id, tenant_id=store.tenant,
                    resource_id=store.resource, partition_index=1, partition_type="SHAREPOINT_DRIVES", status="QUEUED",
                    payload={"drive_ids": [DRIVE]}))
                await db.flush()
                await provider_work.ensure_work(db, snapshot_id=snapshot.id, snapshot_token=snapshot.lease_token, job_token=0,
                                                partition_id=part, partition_token=0, continuation={"kind": "part"})
        while True:
            async with store.factory.begin() as db:
                owner = await provider_work.claim_due_work(db, owner_id=uuid4())
            if owner and owner.partition_id == part:
                return owner

    async def turn(owner=None, *, stop_at=None, message=None):
        """One worker turn over the site. ``stop_at``: the worker is stopped once it stored that many files."""
        owner = owner or await claim()
        async with store.factory() as db:
            args = [await db.get(model, key) for model, key in (
                (models.Resource, store.resource), (models.Snapshot, scope.snapshot_id), (models.Tenant, store.tenant))]
        if stop_at:
            site.pages = [asyncio.Event().wait]
        with provider_work.work_scope(owner):
            task = asyncio.create_task(worker._backup_sharepoint_site(site, *args, message or {}))
        if stop_at:
            async with asyncio.timeout(20):
                while await stored(func.count(models.SnapshotItem.id)) < stop_at:
                    await asyncio.sleep(0.02)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            site.pages = []
            return None
        return await task

    async def stored(column):
        async with store.factory() as db:
            return await db.scalar(select(column).where(models.SnapshotItem.snapshot_id == scope.snapshot_id))

    async def files():
        """{file: its stored bytes, None when recorded as deleted} of this restore point."""
        async with store.factory() as db:
            rows = (await db.scalars(select(models.SnapshotItem).where(
                models.SnapshotItem.snapshot_id == scope.snapshot_id, models.SnapshotItem.item_type == "FILE"))).all()
        return {r.external_id: None if r.is_deleted else blobs[r.blob_path].decode() for r in rows}

    async def cursor(value=None):
        async with store.factory.begin() as db:
            if value is not None:
                db.add(models.SharePointDriveDelta(resource_id=store.resource, drive_id=DRIVE, delta_token=value))
                return
            return await db.scalar(select(models.SharePointDriveDelta.delta_token).where(models.SharePointDriveDelta.drive_id == DRIVE))

    async def seed(snapshot_id, key, drive=DRIVE):
        """A file row another worker stored."""
        blobs[f"seed-{key}"] = f"{key}-v1".encode()
        async with store.factory.begin() as db:
            db.add(models.SnapshotItem(snapshot_id=snapshot_id, tenant_id=store.tenant, backend_id=store.backend,
                external_id=key, item_type="FILE", name=key, folder_path="/", content_size=1, blob_path=f"seed-{key}",
                extra_data={"structured": {"drive_id": drive}}))

    async def earlier_backup(*keys):
        point = await store.new_scope()
        async with store.factory.begin() as db:
            snapshot = await db.get(models.Snapshot, point.snapshot_id)
            snapshot.status, snapshot.created_at = models.SnapshotStatus.COMPLETED, datetime.utcnow() - timedelta(days=1)
        for key in keys:
            await seed(point.snapshot_id, key)

    return SimpleNamespace(site=site, turn=turn, claim=claim, claim_part=claim_part, files=files, cursor=cursor, stored=stored, worker=worker,
                           scope=scope, seed=seed, earlier_backup=earlier_backup, engine=store.engine.sync_engine)


@pytest.mark.parametrize("incremental", [False, True], ids=["first_backup", "from_a_cursor"])
async def test_a_second_turn_stores_what_changed_since_the_first(run, incremental):
    if incremental:
        await run.cursor("0")
    for key in ("same", "edited", "deleted"):
        run.site.put(key, f"{key}-v1")
    await run.turn(stop_at=3)
    assert await run.files() == {"same": "same-v1", "edited": "edited-v1", "deleted": "deleted-v1"}
    assert await run.cursor() == ("0" if incremental else None)

    run.site.put("edited", "edited-v2")
    run.site.delete("deleted")
    result = await run.turn()

    assert result["files_failed"] == 0 and await run.cursor() == str(len(run.site.log))
    assert await run.files() == {"same": "same-v1", "edited": "edited-v2", "deleted": None}


async def test_a_file_restored_between_the_turns_is_stored(run):
    await run.cursor("0")
    run.site.put("back", "back-v1")
    run.site.delete("back")
    await run.turn(stop_at=1)
    assert await run.files() == {"back": None}

    run.site.put("back", "back-v2")
    await run.turn()

    assert await run.files() == {"back": "back-v2"}


async def test_a_late_write_of_the_first_turn_replaces_nothing(run, store):
    """The first turn lost its lease while it downloaded; the second has finished the listing."""
    await run.cursor("0")
    run.site.put("edited", "edited-v1")
    run.site.put("deleted", "deleted-v1")
    old, started, go = await run.claim(), asyncio.Event(), asyncio.Event()
    slow = {key: dict(run.site.live[key]) for key in ("edited", "deleted")}

    async def hold():
        started.set()
        await go.wait()

    run.site.downloads = {key: hold for key in slow}
    first = asyncio.create_task(run.turn(old))
    await asyncio.wait_for(started.wait(), 20)
    run.site.downloads = {}
    run.site.put("edited", "edited-v2")
    run.site.delete("deleted")
    await run.turn()
    current = dict(run.site.live)
    run.site.live = slow                    # the bytes the first turn had been reading
    go.set()
    await asyncio.gather(first, return_exceptions=True)
    run.site.live = current

    assert await run.files() == {"edited": "edited-v2", "deleted": None}
    async with store.factory() as db:       # its refused writes are not failed files of the backup
        snapshot = await db.get(models.Snapshot, run.scope.snapshot_id)
        assert "files_failed" not in (snapshot.delta_tokens_json or {})


@pytest.mark.parametrize("expires", ["at once", "on the second page"])
async def test_an_expired_cursor_lists_the_library_in_full_and_what_is_gone_is_recorded(run, expires):
    """Microsoft forgets a cursor after a while (410): the library is listed from the start, without deletions."""
    from shared.graph_client import GraphClient
    await run.earlier_backup("kept", "gone")
    await run.cursor("https://graph.invalid/delta?token=old")
    run.site.put("kept", "kept-v2")
    graph = GraphClient.__new__(GraphClient)

    async def answer(url, params=None):
        if url.endswith("token=old") and expires != "at once":
            return {"value": [dict(run.site.live["kept"])], "@odata.nextLink": "https://graph.invalid/delta?token=old&page=2"}
        if "token=old" in url:
            raise RuntimeError(f"Client error '410 Gone' for url '{url}'")
        return {"value": [dict(item) for item in run.site.live.values()], "@odata.deltaLink": "https://graph.invalid/delta?token=new"}
    graph._get, graph.list_sharepoint_site_drives = answer, run.site.list_sharepoint_site_drives
    run.site.iter_sharepoint_site_all_drive_items = graph.iter_sharepoint_site_all_drive_items
    result = await run.turn()
    assert result["files_failed"] == 0 and (await run.cursor()).endswith("token=new")
    assert await run.files() == {"kept": "kept-v2", "gone": None}


async def test_the_last_word_of_one_listing_wins(run):
    """Graph may list a file twice; its last occurrence counts, whichever is stored first."""
    await run.cursor("0")
    run.site.put("deleted", "deleted-v1")
    body = dict(run.site.live["deleted"])
    run.site.put("back", "back-v1")
    run.site.delete("back")

    async def deletion_is_stored():         # the first occurrence is still downloading
        while await run.stored(func.count(models.SnapshotItem.id)) < 2:
            await asyncio.sleep(0.02)

    async def later_page():
        while not await run.stored(func.count(models.SnapshotItem.id)):
            await asyncio.sleep(0.02)       # "back" is stored as deleted
        run.site.put("back", "back-v2")
        run.site.delete("deleted")
        run.site.live["deleted"] = body     # what the download had begun to read
        return [item for _, item in run.site.log[-2:]]

    run.site.downloads, run.site.pages = {"deleted": deletion_is_stored}, [later_page]
    result = await run.turn()

    assert result["files_failed"] == 0
    assert await run.files() == {"deleted": None, "back": "back-v2"}


async def test_a_deletion_written_late_does_not_hide_the_file_listed_after_it(run):
    await run.cursor("0")
    run.site.put("back", "back-v1")
    run.site.delete("back")
    record = run.worker._insert_snapshot_item_rows

    async def late(rows, *rest):            # the database is slow: the restored file is stored first
        while not await run.stored(func.count(models.SnapshotItem.id)):
            await asyncio.sleep(0.02)
        await record(rows, *rest)

    async def later_page():
        await asyncio.sleep(0.3)            # the deletion is on its way
        run.site.put("back", "back-v2")
        return [run.site.log[-1][1]]

    run.worker._insert_snapshot_item_rows, run.site.pages = late, [later_page]
    await run.turn()

    assert await run.files() == {"back": "back-v2"}


async def test_an_older_occurrence_that_finishes_last_does_not_replace_the_newer(run):
    await run.cursor("0")
    run.site.put("edited", "edited-v1")
    calls = count()

    async def first_is_slow():
        if next(calls) == 0:
            while not await run.stored(func.count(models.SnapshotItem.id)):
                await asyncio.sleep(0.02)

    async def later_page():
        await asyncio.sleep(0.3)
        run.site.put("edited", "edited-v2")
        return [run.site.log[-1][1]]

    run.site.downloads, run.site.pages = {"edited": first_is_slow}, [later_page]
    await run.turn()

    assert await run.stored(models.SnapshotItem.extra_data["structured"]["source_etag"].as_string()) == '"{GUID-edited},2"'


# --- a full listing reports no deletions: what it no longer returns is looked up ---

OWN_ROWS = "SELECT external_id, name, folder_path, metadata->'structured'->>'drive_id'"


@pytest.fixture
def broken_read(run):
    """The read of this run's own rows loses its connection the first ``times`` times."""
    seen = []

    def start(times, read=OWN_ROWS):
        def lose(conn, cursor, statement, *_):
            if read in statement:
                seen.append(1)
                if len(seen) <= times:
                    raise ConnectionDoesNotExistError("connection was closed in the middle of operation")
        event.listen(run.engine, "before_cursor_execute", lose)
        return seen
    return start


async def test_an_uninterrupted_run_does_not_depend_on_the_read_of_its_own_rows(run, broken_read):
    """Review 2026-12-24: that read failed once and every deletion of the listing was lost, COMPLETED, cursor moved."""
    await run.earlier_backup("kept", "gone-1", "gone-2")
    run.site.put("kept", "kept-v1")
    reads = broken_read(99)

    result = await run.turn()

    assert await run.files() == {"kept": "kept-v1", "gone-1": None, "gone-2": None}
    assert result["files_failed"] == 0 and await run.cursor() and not reads


async def test_deletions_that_could_not_be_looked_up_keep_the_cursor(run, broken_read):
    await run.earlier_backup("gone")
    run.site.put("kept", "kept-v1")
    run.site.put("deleted", "deleted-v1")
    await run.turn(stop_at=2)
    run.site.delete("deleted")
    broken_read(99)

    result = await run.turn()

    assert result["files_failed"] == 1 and await run.cursor() is None
    assert (await run.files())["gone"] is None      # what needs no such read is recorded all the same


async def test_a_lost_connection_during_that_read_is_tried_again(run, broken_read):
    run.site.put("kept", "kept-v1")
    run.site.put("deleted", "deleted-v1")
    await run.turn(stop_at=2)
    run.site.delete("deleted")
    reads = broken_read(1)

    result = await run.turn()

    assert await run.files() == {"kept": "kept-v1", "deleted": None}
    assert result["files_failed"] == 0 and len(reads) == 2


async def test_one_part_of_a_site_leaves_the_files_of_other_libraries_alone(run):
    """Every part lists only its own libraries in full; its siblings store theirs in the same restore point."""
    run.site.put("mine", "mine-v1")
    await run.seed(run.scope.snapshot_id, "sibling", drive="drive-2")
    await run.seed(run.scope.snapshot_id, "mine-gone")

    await run.turn(message={"partitionFilter": {"driveIds": [DRIVE], "ownsSiteInventory": True}})

    assert await run.files() == {"mine": "mine-v1", "sibling": "sibling-v1", "mine-gone": None}


async def test_the_first_turn_of_a_part_reads_none_of_its_siblings_files(run, broken_read):
    """They are no earlier turn's: an uninterrupted part must not depend on that read, nor pay for it."""
    run.site.put("mine", "mine-v1")
    await run.seed(run.scope.snapshot_id, "sibling", drive="drive-2")
    reads, owner = broken_read(99), await run.claim_part()

    message = {"partitionFilter": {"driveIds": [DRIVE], "ownsSiteInventory": False}}
    result = await run.turn(owner, message=message)

    assert result["files_failed"] == 0 and not reads
    assert await run.files() == {"mine": "mine-v1", "sibling": "sibling-v1"}


async def test_the_second_turn_of_a_part_checks_the_files_of_its_first(run, store):
    """Only a part's first claim may skip that check: its own first turn was cut off here. Review 2026-12-24."""
    run.site.put("mine", "mine-v1")
    run.site.put("deleted", "deleted-v1")
    await run.seed(run.scope.snapshot_id, "sibling", drive="drive-2")
    message = {"partitionFilter": {"driveIds": [DRIVE], "ownsSiteInventory": False}}
    first = await run.claim_part()
    await run.turn(first, stop_at=3, message=message)
    run.site.delete("deleted")
    async with store.factory.begin() as db:
        (await db.get(models.ProviderWork, first.work_id)).lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)

    second = await run.claim_part()
    result = await run.turn(second, message=message)

    assert (first.parent_token, second.parent_token, result["files_failed"]) == (1, 2, 0)
    assert await run.files() == {"mine": "mine-v1", "deleted": None, "sibling": "sibling-v1"}


async def test_not_knowing_whether_an_earlier_turn_stored_files_counts_as_yes(run, broken_read):
    """Review 2026-12-24: no test noticed when it counted as no; the deleted file would stay, COMPLETED."""
    run.site.put("kept", "kept-v1")
    run.site.put("deleted", "deleted-v1")
    await run.turn(stop_at=2)
    run.site.delete("deleted")
    asked = broken_read(1, "SELECT snapshot_items.id \nFROM snapshot_items \nWHERE snapshot_items.snapshot_id = ")

    result = await run.turn()

    assert asked and result["files_failed"] == 0
    assert await run.files() == {"kept": "kept-v1", "deleted": None}


async def test_a_file_listed_twice_unchanged_keeps_its_first_row(run):
    run.site.put("same", "same-v1")

    async def again():
        while not await run.stored(func.count(models.SnapshotItem.id)):
            await asyncio.sleep(0.02)
        return [run.site.log[0][1]]

    run.site.pages = [again]
    result = await run.turn()

    assert result["files_failed"] == 0
    assert await run.stored(models.SnapshotItem.blob_path) == "blob-0"


@pytest.mark.parametrize("new,stored,newer", [
    (('"{G},10"', "03:00"), ('"{G},9"', "03:00"), True), (('"{G},9"', "04:00"), ('"{G},10"', "03:00"), False),
    (('"{G},9"', "04:00"), ('"{G},9"', "03:00"), False),
    (("opaque-a", "04:00"), ("opaque-b", "03:00"), True), (("opaque-a", "03:00"), ("opaque-b", "04:00"), False)])
def test_the_change_count_in_the_etag_orders_versions_then_the_modified_time(bw, new, stored, newer):
    listing = lambda version: {"source_etag": version[0], "source_modified": version[1]}
    assert bw._newer_file_listing(listing(new), listing(stored)) is newer
