"""TM finding B: GET /resources/with-backups returned HTTP 500 for a tenant with more than
32,767 non-archived resources: the stats query bound one parameter per resource and asyncpg
refuses more than 32,767 (TM saw 34,576 and 36,755)."""
import importlib.util
import os
import pathlib
import sys
from uuid import uuid4

import pytest
from sqlalchemy import insert, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_ROOT))
from shared import models  # noqa: E402
from shared.models import Base  # noqa: E402

pytestmark = pytest.mark.integration
_spec = importlib.util.spec_from_file_location("ss_main_tm_scale", _ROOT / "services" / "snapshot-service" / "main.py")
_ss = importlib.util.module_from_spec(_spec)
sys.modules["ss_main_tm_scale"] = _ss
_spec.loader.exec_module(_ss)


async def test_tenant_with_40000_resources_lists_its_backed_up_resources():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires explicitly configured disposable PostgreSQL")
    schema = "with_backups_" + uuid4().hex
    engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema}, "statement_cache_size": 0})
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
            await conn.run_sync(Base.metadata.create_all)
        factory = async_sessionmaker(engine, expire_on_commit=False)
        tenant, backend = uuid4(), uuid4()
        async with factory.begin() as db:
            org = models.Organization(name="Synthetic", slug=uuid4().hex)
            db.add(org)
            await db.flush()
            db.add(models.Tenant(id=tenant, org_id=org.id, display_name="Synthetic"))
            db.add(models.StorageBackend(id=backend, kind="azure", name=uuid4().hex,
                   endpoint="https://storage.invalid", config={}, secret_ref="synthetic"))
        ids = [uuid4() for _ in range(40_000)]
        async with factory.begin() as db:
            for start in range(0, len(ids), 5_000):
                await db.execute(insert(models.Resource), [
                    {"id": rid, "tenant_id": tenant, "type": models.ResourceType.MAILBOX,
                     "external_id": str(rid), "display_name": f"r{n:05d}"}
                    for n, rid in enumerate(ids[start:start + 5_000], start)])
            job = uuid4()
            db.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=tenant, resource_id=ids[0],
                              status=models.JobStatus.COMPLETED))
            await db.flush()
            db.add(models.Snapshot(id=uuid4(), resource_id=ids[0], job_id=job, backend_id=backend,
                                   status=models.SnapshotStatus.COMPLETED, item_count=7))
        async with factory() as db:
            result = await _ss.list_resources_with_backups(tenantId=str(tenant), page=1, size=50, db=db)
        assert [item["id"] for item in result["items"]] == [str(ids[0])]
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()
