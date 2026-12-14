"""Exercise the batch completion gate beyond the driver's parameter limit.

This is a control-plane test. It builds one batch with a profile and six
child workloads per user. No Microsoft or storage traffic is generated.
"""
from datetime import datetime, timedelta
from time import monotonic
from uuid import uuid4

import pytest
from sqlalchemy import insert, select, text

import test_chat_catalogue_postgres as catalogue
from shared import models
from shared.batch_rollup import sweep_batch

store = catalogue.store
pytestmark = pytest.mark.integration


@pytest.mark.timeout(240)
async def test_one_missing_child_among_42000_resources_cannot_hide_behind_a_duplicate(store, monkeypatch):
    monkeypatch.setenv("PROVIDER_WORK_ENABLED", "true")
    monkeypatch.setenv("COPY_WORK_ENABLED", "true")
    users = [uuid4() for _ in range(6000)]
    kinds = ("USER_MAIL", "USER_ARCHIVE", "USER_CALENDAR", "USER_CONTACTS", "USER_ONEDRIVE", "USER_CHATS")
    children = [(uuid4(), user, kind) for user in users for kind in kinds]
    members = users + [child for child, _, _ in children]
    batch_id, job_id = uuid4(), uuid4()
    created = datetime.utcnow() - timedelta(days=2)

    async def write_chunks(db, model, rows):
        # Keep the fixture independent of the query under test. Even an old
        # driver can send a few hundred rows in one call.
        while chunk := [row for _, row in zip(range(500), rows)]:
            await db.execute(insert(model.__table__), chunk)

    def resource(rid, parent, kind):
        return dict(id=rid, tenant_id=store.tenant, type=kind, external_id=str(rid),
                    display_name=kind, status="ACTIVE", parent_resource_id=parent)

    async with store.factory.begin() as db:
        await write_chunks(db, models.Resource, (resource(uid, None, "ENTRA_USER") for uid in users))
        await write_chunks(db, models.Resource, (resource(*member) for member in children))
        db.add(models.BackupBatch(id=batch_id, tenant_id=store.tenant, scope_user_ids=users,
                                  source="manual_bulk", status="IN_PROGRESS", created_at=created))
        db.add(models.Job(id=job_id, tenant_id=store.tenant, type=models.JobType.BACKUP,
                          status=models.JobStatus.COMPLETED, batch_resource_ids=members,
                          spec={"batch_id": str(batch_id)}, created_at=created))
        await db.flush()
        # The raw total is correct. The last member has no snapshot at all.
        await write_chunks(db, models.Snapshot, (
            dict(id=uuid4(), resource_id=rid, job_id=job_id, backend_id=store.backend,
                 status=models.SnapshotStatus.COMPLETED, created_at=datetime.utcnow())
            for rid in members[:-1] + [members[0]]
        ))
        await db.execute(text("ANALYZE resources"))
        await db.execute(text("ANALYZE snapshots"))

    async with store.factory() as db:
        started = monotonic()
        result = await sweep_batch(db, batch_id, 24)
        print(f"Batch check over {len(members)} members took {monotonic() - started:.3f}s")
        assert result == "PARTIAL"
        assert await sweep_batch(db, batch_id, 24) is None
    async with store.factory() as db:
        batch = await db.get(models.BackupBatch, batch_id)
        assert batch.completed_at and batch.status == "PARTIAL"
        assert await db.scalar(select(models.Snapshot.id).where(
            models.Snapshot.job_id == job_id, models.Snapshot.resource_id == members[-1]
        )) is None
