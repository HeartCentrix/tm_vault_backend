"""Sub-audit: while the broker is down, _job_retry_tick committed an AUTO_RETRY job per
candidate, failed its publish and left it FAILED/publish_failed — a fresh junk failed backup
per resource every pass. A never-published retry is removed and the pass stops."""
import importlib.util
import sys
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import func, select, update

from shared import models
from test_chat_catalogue_postgres import store  # noqa: F401

pytestmark = pytest.mark.integration
_spec = importlib.util.spec_from_file_location(
    "backup_scheduler_main_retry_broker", Path(__file__).resolve().parents[2] / "services/backup-scheduler/main.py")
sched = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = sched
_spec.loader.exec_module(sched)


async def test_broker_down_leaves_no_junk_retry_jobs(store, monkeypatch):  # noqa: F811
    failed_at = datetime.utcnow() - timedelta(minutes=10)
    first = await store.new_scope()
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, first.snapshot_id)
        resource = await db.get(models.Resource, snap.resource_id)
        other = models.Resource(id=uuid4(), tenant_id=resource.tenant_id, type=resource.type,
                                external_id="principal-beta", display_name="beta")
        db.add(other)
        await db.flush()
        job = models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=resource.tenant_id,
                         resource_id=other.id, status=models.JobStatus.FAILED)
        db.add(job)
        await db.flush()
        db.add(models.Snapshot(id=uuid4(), resource_id=other.id, job_id=job.id, backend_id=snap.backend_id,
                               status=models.SnapshotStatus.FAILED, completed_at=failed_at))
        snap.status, snap.completed_at = models.SnapshotStatus.FAILED, failed_at
        await db.execute(update(models.Job).values(status=models.JobStatus.FAILED))
        await db.execute(update(models.Resource).values(status=models.ResourceStatus.ACTIVE))

    async def app_settings(db):
        return {"job_retry_max": 3, "job_retry_delay_minutes": 1}
    publishes = []

    async def down(*args, **kwargs):
        publishes.append(args)
        raise ConnectionError("broker down")
    monkeypatch.setattr(sched, "async_session_factory", store.factory)
    monkeypatch.setattr("shared.app_settings.get_app_settings", app_settings)
    monkeypatch.setattr(sched.message_bus, "publish", down)

    assert await sched._job_retry_tick() == 0
    assert len(publishes) == 1
    async with store.factory() as db:
        assert await db.scalar(select(func.count()).select_from(models.Job).where(
            models.Job.spec["triggered_by"].as_string() == "AUTO_RETRY")) == 0


async def test_exhausted_chains_do_not_starve_a_retryable_failure(store, monkeypatch):  # noqa: F811
    """60 failures with spent budgets filled LIMIT 50 every pass and were skipped in Python,
    so a retryable failure past them was never retried. The budget is now in the SQL."""
    from unittest.mock import AsyncMock
    from uuid import UUID
    scope = await store.new_scope()
    base = datetime.utcnow() - timedelta(minutes=30)
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, scope.snapshot_id)
        await db.execute(update(models.Job).values(status=models.JobStatus.FAILED))
        rids = [uuid4() for _ in range(60)] + [UUID("ffffffff-ffff-4fff-bfff-ffffffffffff")]
        for i, rid in enumerate(rids):
            db.add(models.Resource(id=rid, tenant_id=scope.tenant_id, type=models.ResourceType.USER_CHATS,
                                   external_id=f"p-{i}", display_name=f"r{i}", status=models.ResourceStatus.ACTIVE))
            await db.flush()
            job = models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=scope.tenant_id,
                             resource_id=rid, status=models.JobStatus.FAILED)
            db.add(job)
            await db.flush()
            sid = uuid4()
            db.add(models.Snapshot(id=sid, resource_id=rid, job_id=job.id, backend_id=snap.backend_id,
                                   status=models.SnapshotStatus.FAILED, completed_at=base + timedelta(seconds=i)))
            if i < 60:  # budget spent: one AUTO_RETRY already ran on this chain
                db.add(models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=scope.tenant_id,
                                  resource_id=rid, status=models.JobStatus.FAILED, created_at=base - timedelta(hours=1),
                                  spec={"triggered_by": "AUTO_RETRY", "retry_root": str(sid)}))
        await db.delete(snap)

    async def app_settings(db):
        return {"job_retry_max": 1, "job_retry_delay_minutes": 1}
    monkeypatch.setattr(sched, "async_session_factory", store.factory)
    monkeypatch.setattr("shared.app_settings.get_app_settings", app_settings)
    monkeypatch.setattr(sched.message_bus, "publish", AsyncMock())
    monkeypatch.setattr(sched, "emit_backup_triggered", AsyncMock())

    assert await sched._job_retry_tick() == 1
    async with store.factory() as db:
        retried = (await db.execute(select(models.Job.resource_id).where(
            models.Job.status == models.JobStatus.QUEUED))).scalars().all()
    assert retried == [rids[-1]]
