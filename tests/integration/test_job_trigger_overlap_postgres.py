"""A manual trigger must not duplicate a backup already queued/running for the
same resource under ANOTHER batch (live 29a427b: the scheduler queued a
USER_CHATS batch, a manual trigger <1 s later only checked jobs of its own
batch, the scheduled job had no snapshot yet, so both captured the same chats
in parallel for 2h15m). Two concurrent triggers must also yield one job."""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys
from uuid import uuid4

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

import pytest
import pytest_asyncio
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from shared.database import Base
import shared.models as models

pytestmark = pytest.mark.integration

_SVC = pathlib.Path(__file__).resolve().parents[2] / "services" / "job-service"
if str(_SVC) not in sys.path:
    sys.path.insert(0, str(_SVC))
_spec = importlib.util.spec_from_file_location("js_main_overlap_under_test", _SVC / "main.py")
js = importlib.util.module_from_spec(_spec)
sys.modules["js_main_overlap_under_test"] = js
_spec.loader.exec_module(js)


def _load_scheduler():
    os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")
    spec = importlib.util.spec_from_file_location(
        "backup_scheduler_main_overlap", _SVC.parent / "backup-scheduler" / "main.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _slow(db):
    real = db.commit

    async def commit():
        await asyncio.sleep(0.6)
        await real()
    db.commit = commit


@pytest_asyncio.fixture
async def env(monkeypatch):
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires explicitly configured disposable PostgreSQL")
    schema = "job_overlap_test_" + uuid4().hex
    engine = create_async_engine(url, connect_args={
        "server_settings": {"search_path": schema}, "statement_cache_size": 0})
    async with engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    tenant, resource, policy = uuid4(), uuid4(), uuid4()
    async with factory.begin() as s:
        org = models.Organization(name="Synthetic", slug=uuid4().hex)
        s.add(org)
        await s.flush()
        s.add(models.Tenant(id=tenant, org_id=org.id, display_name="Synthetic"))
        await s.flush()
        s.add(models.SlaPolicy(id=policy, tenant_id=tenant, name="Gold"))
        await s.flush()
        s.add(models.Resource(id=resource, tenant_id=tenant, type=models.ResourceType.USER_CHATS,
                              external_id="u1", display_name="chats", sla_policy_id=policy,
                              status=models.ResourceStatus.ACTIVE))

    async def _noop(*a, **k):
        return None
    monkeypatch.setattr(js, "emit_backup_triggered", _noop)
    monkeypatch.setattr(js.settings, "RABBITMQ_ENABLED", False, raising=False)

    async def trigger(session=None):
        async with factory() as db:
            if session is not None:
                session(db)
            res = await db.get(models.Resource, resource)
            return await js._create_batch_backup_jobs(
                {str(resource): res}, db, trigger_label="MANUAL_BATCH",
                batch_id=str(uuid4()), tier2=True)

    async def job_count():
        async with factory() as s:
            return await s.scalar(select(func.count()).select_from(models.Job))

    sched = _load_scheduler()
    monkeypatch.setattr(sched, "async_session_factory", factory)
    monkeypatch.setattr(sched.message_bus, "publish", _noop, raising=False)
    for name in ("publish_cycle_audit_event", "emit_backup_triggered",
                 "publish_sla_skip_audit_events", "publish_license_skip_audit_events"):
        monkeypatch.setattr(sched, name, _noop, raising=False)
    monkeypatch.setenv("BACKUP_OVERLAP_GUARD", "on")

    async def schedule(slow=False):
        if slow:   # scheduler sits between its in-flight check and its commit
            def slow_factory():
                db = factory()
                _slow(db)
                return db
            monkeypatch.setattr(sched, "async_session_factory", slow_factory)
        try:
            await sched.dispatch_policy_backups(str(policy))
        finally:
            monkeypatch.setattr(sched, "async_session_factory", factory)

    yield factory, tenant, resource, trigger, job_count, schedule
    async with engine.begin() as conn:
        await conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
    await engine.dispose()


async def test_manual_trigger_skips_resource_queued_by_scheduled_batch(env):
    factory, tenant, resource, trigger, job_count, schedule = env
    async with factory.begin() as s:   # scheduled batch: QUEUED, no snapshot yet
        s.add(models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=tenant,
                         batch_resource_ids=[resource], status=models.JobStatus.QUEUED,
                         spec={"triggered_by": "SCHEDULED", "batch_id": str(uuid4())}))
    out = await trigger()
    assert out[0].get("deduped") is True, out
    assert await job_count() == 1


async def test_concurrent_manual_triggers_create_one_job(env):
    factory, tenant, resource, trigger, job_count, schedule = env

    first = asyncio.create_task(trigger(_slow))
    await asyncio.sleep(0.2)
    second = await trigger()
    await first
    assert await job_count() == 1
    assert second[0].get("deduped") is True, second


async def test_manual_trigger_during_scheduler_dispatch_creates_one_job(env):
    factory, tenant, resource, trigger, job_count, schedule = env
    sched_task = asyncio.create_task(schedule(slow=True))
    await asyncio.sleep(0.2)
    manual = await trigger()
    await sched_task
    assert await job_count() == 1
    assert manual[0].get("deduped") is True, manual


async def test_scheduler_dispatch_during_manual_trigger_creates_one_job(env):
    factory, tenant, resource, trigger, job_count, schedule = env
    manual = asyncio.create_task(trigger(_slow))
    await asyncio.sleep(0.2)
    await schedule()
    await manual
    assert await job_count() == 1


async def test_tenant_wide_trigger_of_more_resources_than_the_bind_limit(env):
    """A service-wide "Backup now" passes every eligible resource. The in-flight check binds them."""
    factory, tenant, resource, trigger, job_count, schedule = env
    n = 32_800
    async with factory.begin() as s:
        policy = await s.scalar(select(models.Resource.sla_policy_id).where(models.Resource.id == resource))
        await s.execute(models.Resource.__table__.insert(), [dict(
            id=uuid4(), tenant_id=tenant, type=models.ResourceType.USER_CHATS, external_id=f"u-{i}",
            display_name="chats", sla_policy_id=policy, status=models.ResourceStatus.ACTIVE) for i in range(n)])
        everything = list((await s.scalars(select(models.Resource))).all())
        s.add(models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=tenant,   # all already queued
                         batch_resource_ids=[r.id for r in everything], status=models.JobStatus.QUEUED,
                         spec={"triggered_by": "SCHEDULED", "batch_id": str(uuid4())}))
    async with factory() as db:
        out = await js._create_batch_backup_jobs({str(r.id): r for r in everything}, db,
                                                 trigger_label="MANUAL_BATCH", batch_id=str(uuid4()), tier2=True)
    assert out[0].get("deduped") is True, out
    assert await job_count() == 1


async def test_manual_trigger_is_not_blocked_by_a_job_wedged_past_the_horizon(env):
    """A job stuck RUNNING 25 h must not dedup "Backup now" of its resource forever (same
    24 h floor the scheduler's overlap horizon uses)."""
    from datetime import datetime, timedelta
    factory, tenant, resource, trigger, job_count, schedule = env
    async with factory.begin() as s:
        s.add(models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=tenant, resource_id=resource,
                         status=models.JobStatus.RUNNING, created_at=datetime.utcnow() - timedelta(hours=25),
                         spec={"triggered_by": "MANUAL"}))
    out = await trigger()
    assert not out[0].get("deduped"), out
    assert await job_count() == 2
