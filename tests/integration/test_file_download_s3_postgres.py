"""Recovery's single-file download returns the file's bytes on S3/SeaweedFS-only deployments (TM).

Live check on 29a427b: the OneDrive grid's download link (/items/{id}/content?download=1) saved the
row's Graph metadata JSON instead of the file. get_item_content read the blob only when Azure shards
existed or the row held no raw; every OneDrive/SharePoint file row holds its driveItem metadata as raw,
so without Azure shards the request fell through to the metadata answer."""
from __future__ import annotations

from datetime import datetime
import hashlib
import importlib.util
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
import pytest_asyncio
from starlette.middleware.exceptions import ExceptionMiddleware
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

from shared.database import Base
import shared.models as models

pytestmark = pytest.mark.integration
ROOT = Path(__file__).parents[2]
DOCX = b"PK\x03\x04 synthetic quarterly report"
DRIVE_ITEM = {"id": "01ABC", "name": "Report.docx", "size": len(DOCX), "file": {"mimeType": "application/msword"}}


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
async def drive(monkeypatch):
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires explicitly configured disposable PostgreSQL")
    schema = "file_download_s3_test_" + uuid4().hex
    engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema}, "statement_cache_size": 0})
    async with engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    tenant, resource, backend = uuid4(), uuid4(), uuid4()
    from shared.azure_storage import azure_storage_manager
    store = Store()
    async with factory.begin() as session:
        org = models.Organization(name="Synthetic", slug=uuid4().hex)
        session.add(org)
        await session.flush()
        session.add(models.Tenant(id=tenant, org_id=org.id, display_name="Synthetic"))
        session.add(models.StorageBackend(id=backend, kind="seaweedfs", name=uuid4().hex,
                    endpoint="https://storage.invalid", config={}, secret_ref="synthetic-reference"))
        await session.flush()
        session.add(models.Resource(id=resource, tenant_id=tenant, type=models.ResourceType.USER_ONEDRIVE,
                                    external_id="drive-alpha", display_name="OneDrive"))
        await session.flush()

    async def snapshot(day):
        sid, job = uuid4(), uuid4()
        async with factory.begin() as session:
            session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=tenant, resource_id=resource,
                                   status=models.JobStatus.COMPLETED))
            await session.flush()
            at = datetime(2026, 12, day, 10)
            session.add(models.Snapshot(id=sid, resource_id=resource, job_id=job, status=models.SnapshotStatus.COMPLETED,
                                        backend_id=backend, started_at=at, completed_at=at, created_at=at, item_count=1,
                                        bytes_total=1, new_item_count=1, bytes_added=1, extra_data={}))
        return sid

    async def item(sid, external_id, item_type, data, extra, workload="files"):
        path = f"{tenant}/{resource}/{sid}/{external_id}"
        store.blobs[(azure_storage_manager.get_container_name(str(tenant), workload), path)] = data
        row = models.SnapshotItem(id=uuid4(), snapshot_id=sid, tenant_id=tenant, item_type=item_type,
                                  external_id=external_id, name="Report.docx", folder_path="Documents",
                                  blob_path=path, backend_id=backend, content_size=len(data or b""), extra_data=extra)
        async with factory.begin() as session:
            session.add(row)
        return row.id

    api = _load("file_download_s3_snapshot_api", "services/snapshot-service/main.py")
    monkeypatch.setattr(api, "azure_storage_manager", SimpleNamespace(
        shards=[], get_shard_for_resource=lambda *a: store, get_shard_for_item=lambda item: store,
        get_container_name=azure_storage_manager.get_container_name))
    audits = []

    async def post(client, url, **kwargs):
        audits.append(kwargs["json"])
        return httpx.Response(200)

    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    yield SimpleNamespace(api=api, factory=factory, snapshot=snapshot, item=item, store=store,
                          backend=backend, tenant=tenant, resource=resource, audits=audits)
    await engine.dispose()


def _assert_file(response):
    assert getattr(response, "body", None) == DOCX, response
    assert response.headers["content-length"] == str(len(DOCX))
    assert response.media_type == "application/octet-stream"
    assert 'filename="Report.docx"' in response.headers["content-disposition"]


@pytest.mark.parametrize("item_type", ["FILE", "ONEDRIVE_FILE", "SHAREPOINT_FILE", "FILE_VERSION"])
async def test_file_row_holding_its_metadata_downloads_the_blob_without_azure_shards(drive, item_type):
    sid = await drive.snapshot(5)
    row = await drive.item(sid, "01ABC", item_type, DOCX, {"raw": DRIVE_ITEM})
    async with drive.factory() as db:
        _assert_file(await drive.api.get_item_content(str(sid), str(row), download=True, db=db))


@pytest.mark.parametrize("resource_type", ["SHAREPOINT_SITE", "M365_GROUP"])   # a site's own backup, a group's team site
async def test_file_of_a_sharepoint_list_downloads_from_its_own_container(drive, resource_type):
    """Site pages, themes, web parts: the backup writes them to "sharepoint", not among the files of the libraries."""
    sid = await drive.snapshot(5)
    async with drive.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, sid)
        (await db.get(models.Resource, snapshot.resource_id)).type = models.ResourceType(resource_type)
    row = await drive.item(sid, "list-1:7", "SHAREPOINT_FILE", DOCX, {"file": {"Name": "Report.docx"}}, "sharepoint")
    async with drive.factory() as db:
        _assert_file(await drive.api.get_item_content(str(sid), str(row), download=True, db=db))


@pytest.mark.parametrize("resource_type", ["M365_GROUP", "TEAMS_CHANNEL"])
async def test_library_file_of_a_groups_site_downloads(drive, resource_type):
    """A group's or a team's backup holds the files of its site too, in the container of all library files."""
    sid = await drive.snapshot(5)
    async with drive.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, sid)
        (await db.get(models.Resource, snapshot.resource_id)).type = models.ResourceType(resource_type)
    row = await drive.item(sid, "01ABC", "FILE", DOCX, {"raw": DRIVE_ITEM})
    async with drive.factory() as db:
        _assert_file(await drive.api.get_item_content(str(sid), str(row), download=True, db=db))


async def test_unchanged_file_downloads_its_blob_at_a_later_incremental_point(drive):
    full = await drive.snapshot(5)
    row = await drive.item(full, "01ABC", "FILE", DOCX, {"raw": DRIVE_ITEM})
    incremental = await drive.snapshot(6)
    await drive.item(incremental, "01XYZ", "FILE", b"other", {"raw": {"id": "01XYZ"}})
    async with drive.factory() as db:
        _assert_file(await drive.api.get_item_content(str(incremental), str(row), download=True, db=db))


async def test_contact_row_still_answers_its_json_without_azure_shards(drive):
    """Mail/event/contact rows ARE their JSON: the row answers, not a Tier-1 blob copy."""
    sid = await drive.snapshot(5)
    row = await drive.item(sid, "contact-1", "USER_CONTACT", b'{"from": "blob"}', {"raw": {"displayName": "Ann"}})
    async with drive.factory() as db:
        assert await drive.api.get_item_content(str(sid), str(row), download=False, db=db) == {
            "source": "metadata", "content": {"displayName": "Ann"}}


@pytest.mark.parametrize("item_type,extra", [("FILE", {"raw": DRIVE_ITEM}), ("SHAREPOINT_FILE", {"file": {"Name": "Report.docx"}})])
async def test_file_whose_blob_is_missing_is_an_error_never_the_metadata_json(drive, item_type, extra):
    from fastapi import HTTPException
    sid = await drive.snapshot(5)
    row = await drive.item(sid, "01ABC", item_type, None, extra)
    async with drive.factory() as db:
        with pytest.raises(HTTPException) as exc:
            await drive.api.get_item_content(str(sid), str(row), download=True, db=db)
    assert exc.value.status_code == 502


async def fetch(drive, sid, row_id, user=None):
    # Exercise FastAPI's actual route, query parsing and response serialization
    # in isolation from authentication and external service startup.
    async def session():
        async with drive.factory() as db:
            yield db

    app = drive.api.app
    app.dependency_overrides[drive.api.get_db] = session
    app.dependency_overrides[drive.api.verified_user] = lambda: user or {"id": str(uuid4())}
    try:
        routes = ExceptionMiddleware(app.router, handlers=app.exception_handlers)
        transport = httpx.ASGITransport(app=routes)
        async with httpx.AsyncClient(transport=transport, base_url="http://local") as client:
            return await client.get(f"/api/v1/resources/snapshots/{sid}/items/{row_id}/content?download=1")
    finally:
        app.dependency_overrides.pop(drive.api.get_db)
        app.dependency_overrides.pop(drive.api.verified_user)


@pytest.mark.parametrize("retained", [False, True])
async def test_download_uses_recorded_backend_and_original_resource(drive, retained, monkeypatch):
    from shared.azure_storage import azure_storage_manager
    from shared.storage.router import router

    sid = await drive.snapshot(5)
    origin = uuid4() if retained else drive.resource
    extra = {"source_resource_id": str(origin)} if retained else {}
    row = await drive.item(sid, "doc", "FILE", DOCX, extra)
    seen = []

    def recorded(backend):
        def shard_for(tenant, resource):
            seen.append((backend, tenant, resource))
            return SimpleNamespace(download=drive.store.download_blob)
        return SimpleNamespace(shard_for=shard_for)

    monkeypatch.setattr(router, "get_store_by_id", recorded)
    drive.api.azure_storage_manager.get_shard_for_item = azure_storage_manager.get_shard_for_item
    drive.api.azure_storage_manager.get_shard_for_resource = lambda *a: Store()
    response = await fetch(drive, sid, row)
    assert seen == [(str(drive.backend), str(drive.tenant), str(origin))]
    assert response.status_code == 200 and response.content == DOCX
    started, audit = drive.audits
    assert started["action"] == "FILE_DOWNLOAD_STARTED" and started["outcome"] == "IN_PROGRESS"
    assert audit["action"] == "FILE_DOWNLOADED" and audit["outcome"] == "SUCCESS"
    assert audit["tenant_id"] == str(drive.tenant) and audit["details"]["byteSize"] == len(DOCX)


@pytest.mark.parametrize("issue", ["no_path", "missing", "short", "checksum", "inline"])
async def test_no_metadata_or_success_audit_when_file_unavailable_or_corrupt(drive, issue):
    sid = await drive.snapshot(5)
    row = await drive.item(sid, "doc", "SHAREPOINT_FILE", None if issue == "missing" else DOCX, {})
    async with drive.factory.begin() as db:
        item = await db.get(models.SnapshotItem, row)
        if issue == "no_path":
            item.blob_path = None
            item.extra_data = {"raw": DRIVE_ITEM}
        elif issue == "short":
            item.content_size += 1
        elif issue == "checksum":
            item.content_hash = hashlib.sha256(b"x" * len(DOCX)).hexdigest()
        elif issue == "inline":
            item.blob_path = None
            item.content_size = 0
            item.extra_data = {"inline_b64": "!!!"}
    response = await fetch(drive, sid, row)
    assert response.status_code == 502
    assert "content-disposition" not in response.headers
    assert not any(a["outcome"] == "SUCCESS" for a in drive.audits)


@pytest.mark.parametrize("content", [b"", b'{"plain":"file"}'])
async def test_original_json_and_empty_files_with_unicode_names(drive, content):
    sid = await drive.snapshot(5)
    row = await drive.item(sid, "doc", "FILE_VERSION", content, {"raw": DRIVE_ITEM})
    async with drive.factory.begin() as db:
        item = await db.get(models.SnapshotItem, row)
        item.name = "Résumé #1%.json"
        item.content_checksum = hashlib.sha256(content).hexdigest()
    response = await fetch(drive, sid, row)
    assert response.status_code == 200 and response.content == content
    assert response.headers["content-length"] == str(len(content))
    assert "filename*=UTF-8''R%C3%A9sum%C3%A9%20%231%25.json" in response.headers["content-disposition"]
    assert response.headers["x-content-type-options"] == "nosniff"


async def test_filename_is_one_component_and_one_header_line(drive):
    sid = await drive.snapshot(5)
    row = await drive.item(sid, "doc", "ONEDRIVE_FILE", DOCX, {})
    async with drive.factory.begin() as db:
        item = await db.get(models.SnapshotItem, row)
        item.name = "old/name\\file\r\n.docx"
    response = await fetch(drive, sid, row)
    assert response.status_code == 200 and response.content == DOCX
    assert 'filename="old_name_file_.docx"' in response.headers["content-disposition"]
    assert "filename*=UTF-8''old_name_file_.docx" in response.headers["content-disposition"]
