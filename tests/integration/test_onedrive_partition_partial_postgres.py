"""A shard that loses only some files is a partial shard, not a failed one.

Azure 32-user rehearsal (build c6d7c6e): User 00004's 5000-file drive ran as 2 shards; each
shard hit 3 download_version_changed files, so both shards FAILED with files_uploaded=0 and the
parent settled FAILED ("2 of 2 shard(s) failed outright") with ~4994 files durably stored and no
restore point. The single-shard drive already settled PARTIAL for this; sharded drives did not.
"""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import select, text

from test_chat_catalogue_postgres import store  # noqa: F401
from test_copy_worker_handoff_postgres import bw  # noqa: F401
from test_onedrive_resume_postgres import setup_worker, file_item, LENGTH_CHANGED
from shared import models
from shared.onedrive_rescue_settle import settle_rescued_onedrive_snapshot

pytestmark = pytest.mark.integration
PENDING = "https://graph/delta?token=new"


async def sharded_drive(store, bw, monkeypatch, shards):
    items = [item for shard in shards for item in shard]
    env = await setup_worker(store, bw, monkeypatch, items)
    monkeypatch.setenv("ONEDRIVE_RETRY_QUEUE_ENABLED", "true")
    monkeypatch.setattr(bw, "_is_job_cancelled", AsyncMock(return_value=False))
    pids = []
    async with store.factory.begin() as session:
        # shared/database.py DDL in production; the enqueue upserts on it.
        await session.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS od_retry_key "
                                   "ON onedrive_file_retries (snapshot_id, file_external_id)"))
        snapshot = await session.get(models.Snapshot, env.scope.snapshot_id)
        snapshot.extra_data = {"partitioned": True}
        resource = await session.get(models.Resource, store.resource)
        resource.extra_data = {"drive_id": "drive-A", "onedrive_delta_link": "https://graph/delta?token=old",
                               "onedrive_delta_link_pending": PENDING,
                               "onedrive_delta_link_pending_snapshot": str(snapshot.id)}
        for index, shard in enumerate(shards):
            pid = uuid4()
            pids.append(pid)
            session.add(models.SnapshotPartition(id=pid, snapshot_id=snapshot.id, job_id=snapshot.job_id,
                resource_id=store.resource, tenant_id=store.tenant, drive_id="drive-A",
                file_ids=[item["id"] for item in shard], partition_index=index, partition_type="ONEDRIVE_FILES",
                total_files=len(shard), total_bytes_est=1024 * len(shard), status="QUEUED"))

    async def stream(**kwargs):
        return LENGTH_CHANGED if "bad" in kwargs["download_url"] else {"success": True, "content_sha256": "d"}

    async def get_download_url(drive_id, file_id, *, include_source_metadata=False):
        return f"https://download.invalid/{file_id}?fresh", 1024, "", file_item(file_id)

    w = env.worker
    w._stream_graph_to_backend = stream
    env.graph.get_download_url = get_download_url
    w._heartbeat = SimpleNamespace(worker_uuid=uuid4())
    w._tenant_backup_semaphores, w._tenant_sem_lock = {}, asyncio.Lock()
    w._onedrive_backup_semaphore = asyncio.Semaphore(2)
    w.flush_version_rows = AsyncMock(return_value=0)
    w._stamp_resource_from_snapshot_row = AsyncMock()
    w._check_snapshot_anomaly = AsyncMock()
    w.audit_logger = SimpleNamespace(log=AsyncMock())
    w._emit_partition_audit = AsyncMock()
    w.get_graph_client = AsyncMock(return_value=env.graph)
    w.get_sla_policy = AsyncMock(return_value=None)
    w.update_resource_backup_info = AsyncMock()
    for pid in pids:
        try:
            await w._process_onedrive_partition_message({"partitionId": str(pid)})
        except bw.EnumerationFailed:
            pass  # a really-failed shard still raises so its delivery is settled
    async with store.factory() as session:
        snapshot = await session.get(models.Snapshot, env.scope.snapshot_id)
        resource = await session.get(models.Resource, store.resource)
        parts = list(await session.scalars(select(models.SnapshotPartition).where(
            models.SnapshotPartition.snapshot_id == snapshot.id).order_by(models.SnapshotPartition.partition_index)))
        retries = list(await session.scalars(select(models.OneDriveFileRetry).where(
            models.OneDriveFileRetry.snapshot_id == snapshot.id)))
    return snapshot, resource, parts, retries


async def test_every_shard_losing_one_file_settles_partial_with_counts(store, bw, monkeypatch):
    shards = [[file_item("good-1"), file_item("bad-1")], [file_item("good-2"), file_item("bad-2")]]
    snapshot, resource, parts, retries = await sharded_drive(store, bw, monkeypatch, shards)

    assert snapshot.status == models.SnapshotStatus.PARTIAL
    assert [(p.status, p.files_uploaded, p.failure_state["files_failed"]) for p in parts] == [
        ("COMPLETED", 1, 1), ("COMPLETED", 1, 1)]
    assert "2 file(s) failed to back up across 2 of 2 shard(s)" in snapshot.extra_data["degraded_reason"]
    assert resource.extra_data["onedrive_delta_link_pending"] == PENDING  # cursor not promoted
    assert resource.extra_data["onedrive_delta_link"] == "https://graph/delta?token=old"
    assert sorted(r.file_external_id for r in retries) == ["bad-1", "bad-2"]

    # The retry queue rescues both files → the same snapshot becomes a complete restore point.
    async with store.factory.begin() as session:
        for r in retries:
            item = await session.scalar(select(models.SnapshotItem).where(
                models.SnapshotItem.snapshot_id == snapshot.id, models.SnapshotItem.external_id == r.file_external_id))
            item.blob_path = "rescued/" + r.file_external_id
            row = await session.get(models.OneDriveFileRetry, r.id)
            row.status, row.rescued_snapshot_item_id = "RESCUED", item.id
    async with store.factory.begin() as session:
        assert await settle_rescued_onedrive_snapshot(session, snapshot.id)
    async with store.factory() as session:
        settled = await session.get(models.Snapshot, snapshot.id)
        resource = await session.get(models.Resource, store.resource)
        lossy = await session.scalar(select(models.SnapshotPartition.id).where(
            models.SnapshotPartition.snapshot_id == snapshot.id,
            models.SnapshotPartition.failure_state["files_failed"].isnot(None)))
    assert settled.status == models.SnapshotStatus.COMPLETED
    assert resource.extra_data["onedrive_delta_link"] == PENDING
    assert lossy is None  # the reconciler re-derives from shards; nothing may flip it back


async def test_shard_whose_every_file_failed_stays_failed(store, bw, monkeypatch):
    shards = [[file_item("good-1"), file_item("bad-1")], [file_item("bad-2"), file_item("bad-3")]]
    snapshot, resource, parts, _ = await sharded_drive(store, bw, monkeypatch, shards)

    assert [p.status for p in parts] == ["COMPLETED", "FAILED"]
    assert snapshot.status == models.SnapshotStatus.PARTIAL
    assert resource.extra_data["onedrive_delta_link_pending"] == PENDING


async def test_drive_where_no_shard_captured_anything_fails(store, bw, monkeypatch):
    shards = [[file_item("bad-1")], [file_item("bad-2")]]
    snapshot, _, parts, _ = await sharded_drive(store, bw, monkeypatch, shards)

    assert [p.status for p in parts] == ["FAILED", "FAILED"]
    assert snapshot.status == models.SnapshotStatus.FAILED
