"""A big OneDrive is split: one turn lists it and hands out parts, other workers read the files. The turn is cut off after
that and runs again. It listed the drive a second time: a file new in that listing belonged to no part and never got its
bytes, yet the run ended COMPLETED and its cursor moved past the file. Review 2026-12-24, N1.

Real hand-out, real parts, real settlement; only Microsoft and the storage are simulated."""
import asyncio
from itertools import count
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select, text

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_onedrive_resume_postgres import setup_worker
from shared import models, provider_work

pytestmark = pytest.mark.integration
LINK = "https://graph.invalid/delta?token="


class Drive:
    """Microsoft's side: a change log read from a cursor, like Graph's delta."""
    GRAPH_URL = "https://graph.invalid"

    def __init__(self):
        self.log, self.live, self.versions = [], {}, count(1)
        self.listings, self.while_listing = 0, None

    def put(self, *keys, size=1024):
        for key in keys:
            v = next(self.versions)
            self.live[key] = {"id": key, "name": key, "size": size, "eTag": f"{key},{v}", "cTag": f"{key},{v}", "file": {},
                              "parentReference": {"driveId": "drive-A", "path": "/drives/drive-A/root:"}}
            self.log.append(self.live[key])

    def delete(self, key):
        self.live.pop(key, None)
        self.log.append({"id": key, "deleted": {"state": "deleted"}, "parentReference": {"driveId": "drive-A"}})

    async def _get(self, url, params=None):
        self.listings += 1
        if self.while_listing:
            hook, self.while_listing = self.while_listing, None
            await hook()
        start = int(url.split("token=")[1]) if "token=" in url else 0
        return {"value": list({i["id"]: i for i in self.log[start:]}.values()), "@odata.deltaLink": f"{LINK}{len(self.log)}"}

    def _source(self, key):
        return f"https://download.invalid/{self.live[key]['eTag']}", self.live[key]["size"], "", self.live[key]

    async def get_download_urls_batch(self, drive_id, ids, **_):
        return {key: self._source(key) for key in ids if key in self.live}

    async def get_download_url(self, drive_id, key, include_source_metadata=False):
        if key not in self.live:
            request = httpx.Request("GET", "https://graph.invalid")
            raise httpx.HTTPStatusError("404", request=request, response=httpx.Response(404, request=request))
        return self._source(key)[:4 if include_source_metadata else 3]


@pytest.fixture
async def run(store, bw, monkeypatch):
    env = await setup_worker(store, bw, monkeypatch, [])
    drive, worker, blobs, points = Drive(), env.worker, {}, [env.scope.snapshot_id]
    drive.put("same", "edited", "deleted", "other")
    drive.delete("restored")

    async def stream(**kw):
        blobs[kw["blob_path"]] = kw["download_url"].rsplit("/", 1)[1]
        return {"success": True, "content_sha256": "digest"}
    published = []

    async def publish(queue, message, **_):
        published.append(message["partitionId"])
    worker._stream_graph_to_backend = stream
    worker.get_sla_policy = AsyncMock(return_value=None)
    worker.backup_semaphore, worker._onedrive_backup_semaphore = asyncio.Semaphore(4), asyncio.Semaphore(2)
    worker._tenant_backup_semaphores, worker._tenant_sem_lock = {}, asyncio.Lock()
    worker._heartbeat, worker.audit_logger = SimpleNamespace(worker_uuid=uuid4()), SimpleNamespace(log=AsyncMock())
    worker.get_graph_client = AsyncMock(return_value=drive)
    worker.flush_version_rows = AsyncMock(return_value=0)
    worker._seal_copy_handoff = AsyncMock(return_value=None)
    for name in ("update_resource_backup_info", "_stamp_resource_from_snapshot_row", "_check_snapshot_anomaly",
                 "_emit_partition_audit"):
        setattr(worker, name, AsyncMock())
    worker._should_partition_onedrive = lambda items: True
    monkeypatch.setattr(bw.settings, "ONEDRIVE_PARTITION_ENABLED", True)
    monkeypatch.setattr(bw.message_bus, "publish", publish)
    monkeypatch.setattr(bw, "_raise_if_job_cancelled", AsyncMock())
    monkeypatch.setattr(bw, "_is_job_cancelled", AsyncMock(return_value=False))
    async with store.factory.begin() as db:
        (await db.get(models.Resource, store.resource)).extra_data = {
            "user_id": "principal-alpha", "drive_id": "drive-A", "onedrive_delta_link": f"{LINK}0"}

    async def rows():
        async with store.factory() as db:
            return [await db.get(model, key) for model, key in (
                (models.Resource, store.resource), (models.Snapshot, points[-1]), (models.Tenant, store.tenant))]

    async def turn():
        """The turn that lists the drive and hands out its parts."""
        resource, snapshot, tenant = await rows()
        worker.create_snapshot = AsyncMock(return_value=snapshot)
        await worker._backup_user_content_parallel([resource], drive, tenant, {"jobId": str(snapshot.job_id)}, snapshot.job_id)

    async def parts():
        async with store.factory() as db:
            return [str(p) for p in await db.scalars(select(models.SnapshotPartition.id).where(
                models.SnapshotPartition.snapshot_id == points[-1]).order_by(models.SnapshotPartition.partition_index))]

    async def read(*part_ids):
        for part in part_ids:
            bw._PARTITION_LEASE_CTX.set(None)
            await worker._process_onedrive_partition_message({"partitionId": part})
        bw._PARTITION_LEASE_CTX.set(None)

    async def next_run():
        """The next scheduled backup, small enough for one turn."""
        points.append((await store.new_scope()).snapshot_id)
        async with store.factory.begin() as db:
            (await db.get(models.Snapshot, points[-1])).extra_data = {}
        worker._should_partition_onedrive = lambda items: False
        await turn()

    async def result():
        """(status, cursor) of the current run."""
        resource, snapshot, _ = await rows()
        return snapshot.status.value, int(resource.extra_data["onedrive_delta_link"].split("token=")[1])

    async def shown():
        """{file: its stored version} over all restore points, the newest entry of a file counts."""
        newest = {}
        async with store.factory() as db:
            for point in points:
                for r in await db.scalars(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == point)):
                    newest[r.external_id] = None if r.is_deleted else (blobs.get(r.blob_path) or "no bytes")
        return {key: version for key, version in newest.items() if version}

    return SimpleNamespace(drive=drive, worker=worker, turn=turn, parts=parts, read=read, next_run=next_run, result=result,
                           shown=shown, rows=rows, published=published, points=points)


CHANGES = {
    "only_a_new_file": lambda d: d.put("NEW"),
    "new_and_deleted": lambda d: (d.put("NEW"), d.delete("deleted")),
    "restored": lambda d: d.put("restored"),
    "edited": lambda d: d.put("same", "edited", "deleted", "other"),
    "nothing": lambda d: None,
}


@pytest.mark.parametrize("change", CHANGES)
@pytest.mark.parametrize("when", ["before_the_parts_start", "after_the_first_part", "after_the_last_part"])
async def test_no_file_is_lost_when_the_turn_that_split_the_drive_runs_again(run, when, change):
    await run.turn()
    parts = await run.parts()
    done = {"before_the_parts_start": 0, "after_the_first_part": 1, "after_the_last_part": len(parts)}[when]
    assert len(parts) >= 2 and sorted(run.published) == sorted(parts)
    if done == len(parts):      # their last one leaves the settlement to the turn that is still open
        settle, run.worker._finalize_partitioned_snapshot = run.worker._finalize_partitioned_snapshot, AsyncMock(return_value=None)
        await run.read(*parts)
        run.worker._finalize_partitioned_snapshot = settle
    else:
        await run.read(*parts[:done])
    CHANGES[change](run.drive)
    run.published.clear()

    await run.turn()
    waiting = list(run.published)
    await run.read(*parts[done:])
    await run.worker._finalize_partitioned_snapshot(run.points[0])

    status, cursor = await run.result()
    named = {i["id"]: i for i in run.drive.log[:cursor]}
    stored = await run.shown()
    assert {k for k, i in named.items() if "deleted" not in i} <= {k for k, v in stored.items() if v != "no bytes"}, \
        f"{status}, and the cursor moved past a file without bytes: {stored}"
    # A file deleted before its part read it: as in a run that was not cut off, the next run records the deletion.
    assert (status, cursor) == (("PARTIAL", 0) if stored["deleted"] == "no bytes" else ("COMPLETED", 5))
    assert run.drive.listings == 1 and sorted(waiting) == sorted(parts[done:])
    assert await run.parts() == parts

    await run.next_run()
    assert (await run.result())[0] == "COMPLETED"
    assert await run.shown() == {key: i["eTag"] for key, i in run.drive.live.items()}


async def test_parts_handed_out_while_another_turn_lists_leave_the_run_partial(run):
    """Two turns of one run at a time, e.g. a worker of an older build that does not know it lost the run. The files of
    the later listing may belong to no part: the cursor stays."""
    async def the_other_turn():
        await run.turn()
        run.drive.put("NEW")
    run.drive.while_listing = the_other_turn

    await run.turn()
    await run.read(*await run.parts())

    assert await run.result() == ("PARTIAL", 0)
    await run.next_run()
    assert (await run.result())[0] == "COMPLETED"
    assert await run.shown() == {key: i["eTag"] for key, i in run.drive.live.items()}


async def test_a_turn_that_lost_the_run_hands_out_nothing(run, store, bw):
    snapshot_id = run.points[0]
    async with store.factory.begin() as db:
        await provider_work.ensure_work(db, snapshot_id=snapshot_id, snapshot_token=0, job_token=0, continuation={"kind": "single"})
    async with store.factory.begin() as db:
        lost = await provider_work.claim_due_work(db, owner_id=uuid4())
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE provider_work SET lease_expires_at = now() - interval '1 second'"))
    async with store.factory.begin() as db:
        assert (await provider_work.claim_due_work(db, owner_id=uuid4())).parent_token > lost.parent_token
    resource, snapshot, tenant = await run.rows()

    with provider_work.work_scope(lost), pytest.raises(bw.ChatCatalogueWorkLeaseMoved):
        await run.worker._fanout_onedrive_partitions(snapshot=snapshot, resource=resource, tenant=tenant, drive_id="drive-A",
                                                     file_items=list(run.drive.live.values()), job_id=snapshot.job_id)

    assert not await run.parts() and not run.published


@pytest.mark.parametrize("bytes_state,expected", [("missing", ("PARTIAL", 0)), ("stored", ("COMPLETED", 5)),
                                                  ("file_is_empty", ("COMPLETED", 5))])
async def test_a_file_the_second_listing_does_not_name_is_not_forgotten(run, store, bytes_state, expected):
    """Cut off before any part or download: the drive is listed again. A file only the first listing named has a row and
    no bytes; whether it was deleted or another run moved the cursor is not known here."""
    run.worker._should_partition_onedrive = lambda items: False
    async with store.factory.begin() as db:
        db.add(models.SnapshotItem(snapshot_id=run.points[0], tenant_id=store.tenant, backend_id=store.backend,
            external_id="unnamed", item_type="ONEDRIVE_FILE", name="unnamed", content_size=1024,
            blob_path="stored" if bytes_state == "stored" else None,
            extra_data={"raw": {"id": "unnamed", "size": 0 if bytes_state == "file_is_empty" else 1024}}))

    await run.turn()

    assert await run.result() == expected
