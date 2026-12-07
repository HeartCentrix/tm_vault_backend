"""Recovery's single-item /content reads object storage on S3/SeaweedFS-only deployments too.

Rehearsal VM (TM's shape: ACTIVE_STORAGE_BACKEND=seaweedfs, no Azure account): opening an Online
Archive item answered 200 {"source":"none","content":{}} because get_item_content only read a blob
when ``azure_storage_manager.shards`` (Azure shards) was non-empty. The storage router serves
SeaweedFS/Wasabi through get_shard_for_resource; Azure shards are never set there."""
from __future__ import annotations

from datetime import datetime
import importlib.util
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

from shared.database import Base
import shared.models as models

pytestmark = pytest.mark.integration
ROOT = Path(__file__).parents[2]
PDF = b"%PDF-1.7 archived invoice"
MAPI = b"\x00\x01opaque-mapi-stream"


class Store:
    def __init__(self):
        self.blobs = {}

    async def download_blob(self, container, path):
        return self.blobs.get((container, path))


def _load(name, relative):
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, ROOT / relative)
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


@pytest_asyncio.fixture
async def archive(monkeypatch):
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires explicitly configured disposable PostgreSQL")
    schema = "archive_content_s3_test_" + uuid4().hex
    engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema}, "statement_cache_size": 0})
    async with engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    tenant, resource, prior, sid, job, backend = uuid4(), uuid4(), uuid4(), uuid4(), uuid4(), uuid4()
    from shared.azure_storage import azure_storage_manager
    container = azure_storage_manager.get_container_name(str(tenant), "archive")
    store = Store()
    rows = {}
    async with factory.begin() as session:
        org = models.Organization(name="Synthetic", slug=uuid4().hex)
        session.add(org)
        await session.flush()
        session.add(models.Tenant(id=tenant, org_id=org.id, display_name="Synthetic"))
        session.add(models.StorageBackend(id=backend, kind="seaweedfs", name=uuid4().hex,
                    endpoint="https://storage.invalid", config={}, secret_ref="synthetic-reference"))
        await session.flush()
        session.add(models.Resource(id=resource, tenant_id=tenant, type=models.ResourceType.USER_ARCHIVE,
                                    external_id="archive-alpha", display_name="Online Archive"))
        await session.flush()
        session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=tenant, resource_id=resource,
                               status=models.JobStatus.COMPLETED))
        await session.flush()
        at = datetime(2026, 12, 5, 10)
        session.add(models.Snapshot(id=sid, resource_id=resource, job_id=job, status=models.SnapshotStatus.COMPLETED,
                                    backend_id=backend, started_at=at, created_at=at, item_count=2, bytes_total=1, new_item_count=2,
                                    bytes_added=1, extra_data={}))
        await session.flush()
        # The item's bytes sit under a PRIOR snapshot's key (an unchanged item carried forward).
        for external_id, item_type, data, extra in (
                ("AAMk-1", "ARCHIVE_ITEM", MAPI, {"kind": "Email", "mapi_type": "IPM.Note"}),
                ("AAMk-1::att", "ARCHIVE_ATTACHMENT", PDF, {"parent_item_id": "AAMk-1",
                                                            "content_type": "application/pdf"}),
                # Preview/export enrichment writes the Graph message JSON onto the row.
                ("AAMk-2", "ARCHIVE_ITEM", MAPI, {"kind": "Email", "enrich_status": "enriched",
                                                  "raw": {"subject": "Enriched"}})):
            path = f"{tenant}/{resource}/{prior}/{external_id}"
            store.blobs[(container, path)] = data
            row = models.SnapshotItem(id=uuid4(), snapshot_id=sid, tenant_id=tenant, item_type=item_type,
                                      external_id=external_id, name="invoice.pdf", folder_path="Inbox",
                                      blob_path=path, backend_id=backend, content_size=len(data),
                                      extra_data=extra)
            session.add(row)
            rows[external_id] = row.id
    api = _load("archive_content_s3_snapshot_api", "services/snapshot-service/main.py")
    # S3/SeaweedFS-only: no Azure shards; the router hands out the store.
    monkeypatch.setattr(api, "azure_storage_manager", SimpleNamespace(
        shards=[], get_shard_for_resource=lambda *a: store, get_shard_for_item=lambda item: store,
        get_container_name=azure_storage_manager.get_container_name))
    yield SimpleNamespace(api=api, factory=factory, sid=sid, rows=rows)
    await engine.dispose()


async def test_archive_attachment_content_streams_from_the_router_store_without_azure_shards(archive):
    async with archive.factory() as db:
        response = await archive.api.get_item_content(str(archive.sid), str(archive.rows["AAMk-1::att"]),
                                                      download=True, db=db)
    assert getattr(response, "body", None) == PDF


async def test_archive_item_content_returns_its_stored_bytes_without_azure_shards(archive):
    async with archive.factory() as db:
        response = await archive.api.get_item_content(str(archive.sid), str(archive.rows["AAMk-1"]),
                                                      download=False, db=db)
    assert getattr(response, "body", None) == MAPI


async def test_enriched_archive_item_download_returns_its_stored_bytes_not_the_preview_json(archive):
    """Real tenant: after an EML export enriched archive rows, download=true served the 3-4 KB preview
    JSON instead of the captured item (content_size / content_checksum no longer matched the bytes)."""
    async with archive.factory() as db:
        response = await archive.api.get_item_content(str(archive.sid), str(archive.rows["AAMk-2"]),
                                                      download=True, db=db)
    assert getattr(response, "body", None) == MAPI


async def test_enriched_archive_item_preview_still_answers_from_the_row_json(archive):
    async with archive.factory() as db:
        response = await archive.api.get_item_content(str(archive.sid), str(archive.rows["AAMk-2"]),
                                                      download=False, db=db)
    assert response == {"source": "metadata", "content": {"subject": "Enriched"}}
