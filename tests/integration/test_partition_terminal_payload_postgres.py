"""A finished shard drops the id lists only its own drain reads (TM scale E7); mail keeps its payload,
which the union carry, the rewind and the carry-prior check read after the shard ends."""
from uuid import uuid4

import pytest
from sqlalchemy import text

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from shared import models

pytestmark = pytest.mark.integration


async def test_terminal_shard_drops_id_lists_but_mail_keeps_its_payload(store, bw, monkeypatch):
    scope = await store.new_scope()
    ids = [f"id-{n}" for n in range(1_000)]
    mail_payload = {"folder_ids": ["inbox"], "resource_type": "USER_MAIL",
                    "carry_forward": {"resumed_any": True, "tombstoned_ids": ["gone"]}}
    rows = {
        "ONEDRIVE_FILES": dict(file_ids=ids, payload={"onedrive_capture_progress": {"version": 1, "files": 1, "bytes": 2}}),
        "CHATS": dict(payload={"chat_ids": ids}),
        "MAIL_FOLDERS": dict(payload=mail_payload),
    }
    pids = {}
    async with store.factory.begin() as session:
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        for index, (ptype, columns) in enumerate(rows.items()):
            pids[ptype] = uuid4()
            session.add(models.SnapshotPartition(id=pids[ptype], snapshot_id=snapshot.id, job_id=snapshot.job_id,
                resource_id=store.resource, tenant_id=store.tenant, partition_type=ptype, partition_index=index,
                status="IN_PROGRESS", lease_token=1, **columns))
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "terminal-payload"
    for pid in pids.values():
        bw._bind_partition_lease(pid, {"snapshot_id": scope.snapshot_id, "lease_token": 1})
        assert await worker._mark_partition_terminal(pid, status="COMPLETED")
    async with store.factory() as session:
        got = {ptype: (await session.execute(text(
            "SELECT status, file_ids, payload FROM snapshot_partitions WHERE id = :p"), {"p": pid})).one()
            for ptype, pid in pids.items()}
    assert {row.status for row in got.values()} == {"COMPLETED"}
    assert got["ONEDRIVE_FILES"].file_ids is None
    assert got["ONEDRIVE_FILES"].payload == rows["ONEDRIVE_FILES"]["payload"]
    assert got["CHATS"].payload == {}
    assert got["MAIL_FOLDERS"].payload == mail_payload
