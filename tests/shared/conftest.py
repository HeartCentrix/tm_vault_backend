"""Real-schema Postgres for the reconciler sweep tests.

The sweep SQL grows columns over time; hand-written stand-in tables silently fell
behind it. This builds the tables from the ORM models in a throwaway schema instead.
"""
import os
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio


@pytest_asyncio.fixture
async def reconciler_pg():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL") or os.environ.get("RECONCILER_TEST_PG_URL")
    if not url:
        pytest.skip("requires explicitly configured disposable PostgreSQL")
    os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
    from shared.database import Base
    import shared.models as models

    schema = "reconciler_test_" + uuid4().hex
    engine = create_async_engine(url, connect_args={
        "server_settings": {"search_path": schema}, "statement_cache_size": 0})
    async with engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        await conn.run_sync(Base.metadata.create_all)
        # Not ORM models: created by init_db's raw DDL (shared/database.py).
        await conn.execute(text(
            "CREATE TABLE worker_heartbeats (worker_id UUID PRIMARY KEY, replica_id TEXT NOT NULL, "
            "service_name TEXT NOT NULL, pid INTEGER, queues TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[], "
            "last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), "
            "version TEXT)"))
        await conn.execute(text(
            "CREATE TABLE work_dead_letter (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), "
            "work_kind TEXT NOT NULL, work_id UUID NOT NULL, reason TEXT NOT NULL, last_payload JSON, "
            "created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"))
    factory = async_sessionmaker(engine, expire_on_commit=False)
    tenant, resource, backend = uuid4(), uuid4(), uuid4()
    async with factory.begin() as session:
        org = models.Organization(name="Synthetic", slug=uuid4().hex)
        session.add(org)
        await session.flush()
        session.add(models.Tenant(id=tenant, org_id=org.id, display_name="Synthetic"))
        session.add(models.StorageBackend(id=backend, kind="azure", name=uuid4().hex,
                    endpoint="https://storage.invalid", config={}, secret_ref="synthetic-reference"))
        await session.flush()
        session.add(models.Resource(id=resource, tenant_id=tenant, type=models.ResourceType.USER_CHATS,
                    external_id="principal-alpha", display_name="Synthetic chats"))

    async def snapshot(session, **columns):
        """A RUNNING job and an IN_PROGRESS snapshot started 6 h ago; returns (job_id, snapshot_id)."""
        job_id, snapshot_id = uuid4(), uuid4()
        session.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=tenant,
                               resource_id=resource, status=models.JobStatus.RUNNING))
        await session.flush()
        session.add(models.Snapshot(id=snapshot_id, resource_id=resource, job_id=job_id, backend_id=backend,
                                    **columns))
        await session.flush()
        await session.execute(text("UPDATE snapshots SET started_at = NOW() - INTERVAL '6 hours' WHERE id = :s"),
                              {"s": snapshot_id})
        return job_id, snapshot_id

    yield SimpleNamespace(factory=factory, tenant_id=tenant, resource_id=resource, backend_id=backend,
                          snapshot=snapshot)
    async with engine.begin() as conn:
        await conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
    await engine.dispose()
