"""Regression: the export ZIP download must stream, never buffer.

Bug (found 2026-08-04 review): the ZIP branch of download_export_zip did
``content = await shard.download_blob(...)`` and returned
``StreamingResponse(iter([content]))`` — the whole artifact materialized
as one bytes object. Export routing explicitly supports whale exports
(>HEAVY_EXPORT_THRESHOLD_BYTES, 20 GB), so a multi-GB ZIP download blew
past the pod memory limit and OOM-killed job-service, dropping every
concurrent request; retries reproduced the kill loop.

Contract pinned here:
  - The handler never calls shard.download_blob for the ZIP branch — it
    probes with head_blob and serves via download_blob_stream.
  - The streamed body is byte-identical to the blob, chunk boundaries
    preserved end-to-end.
  - Content-Length comes from the blob properties.
  - A blob missing from every candidate container is still a 404.
"""
from __future__ import annotations

import importlib.util
import os
import pathlib
import sys
import uuid
from datetime import datetime, timedelta, timezone

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")
# Point the fire-and-forget audit emit at a dead local port so tests
# don't wait on DNS for the compose hostname.
os.environ.setdefault("AUDIT_SERVICE_URL", "http://127.0.0.1:1")

import pytest
from fastapi.testclient import TestClient

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

_SVC_DIR = _REPO_ROOT / "services" / "job-service"
if str(_SVC_DIR) not in sys.path:
    sys.path.insert(0, str(_SVC_DIR))

_spec = importlib.util.spec_from_file_location(
    "js_main_stream_under_test", _SVC_DIR / "main.py"
)
_js = importlib.util.module_from_spec(_spec)  # type: ignore[arg-type]
sys.modules["js_main_stream_under_test"] = _js
assert _spec and _spec.loader
_spec.loader.exec_module(_js)  # type: ignore[union-attr]

from shared import azure_storage  # noqa: E402
from shared.database import get_db  # noqa: E402
from shared.models import Job, JobStatus, JobType  # noqa: E402
from shared.security import get_current_user_from_token  # noqa: E402

TENANT = uuid.uuid4()
CHUNKS = [b"PK\x03\x04 chunk-one ", b"chunk-two ", b"chunk-three"]
BLOB_PATH = "exports/j1/export_1.zip"


class _FakeShard:
    """Streams CHUNKS for BLOB_PATH in the 'exports' container. Explodes
    if anything tries the old buffering call."""

    def __init__(self, present=True):
        self.present = present
        self.stream_calls = []

    async def download_blob(self, container, blob_path):
        raise AssertionError(
            "download_blob buffers the whole ZIP in memory — the download "
            "endpoint must use head_blob + download_blob_stream"
        )

    async def head_blob(self, container, blob_path):
        if self.present and container == "exports" and blob_path == BLOB_PATH:
            return {"name": blob_path, "size": sum(len(c) for c in CHUNKS)}
        return None

    async def download_blob_stream(self, container, blob_path, chunk_size=4 * 1024 * 1024):
        self.stream_calls.append((container, blob_path))
        if self.present and container == "exports" and blob_path == BLOB_PATH:
            for c in CHUNKS:
                yield c


class _FakeSession:
    def __init__(self, job):
        self.job = job

    async def get(self, entity, ident):
        return self.job if ident == self.job.id else None


def _export_job():
    return Job(
        id=uuid.uuid4(),
        tenant_id=TENANT,
        resource_id=None,
        type=JobType.EXPORT,
        status=JobStatus.COMPLETED,
        completed_at=datetime.now(timezone.utc).replace(tzinfo=None),
        spec={"restore_type": "EXPORT_ZIP", "snapshot_ids": [], "item_ids": []},
        result={"blob_path": BLOB_PATH, "container": "exports"},
    )


@pytest.fixture()
def client(monkeypatch):
    job = _export_job()
    sess = _FakeSession(job)
    shard = _FakeShard()

    async def _allow(db, user, jb):
        return None

    monkeypatch.setattr(_js, "ensure_job_access", _allow)
    monkeypatch.setattr(
        azure_storage.azure_storage_manager, "get_default_shard", lambda: shard
    )
    _js.app.dependency_overrides[get_db] = lambda: sess
    _js.app.dependency_overrides[get_current_user_from_token] = lambda: {
        "id": str(uuid.uuid4()),
        "email": "caller@taylormorrison.com",
        "roles": ["RESTORE_OPERATOR"],
        "tenant_ids": [str(TENANT)],
    }
    yield TestClient(_js.app), job, shard
    _js.app.dependency_overrides.clear()


@pytest.mark.parametrize("prefix", ["jobs/export", "exports"])
def test_zip_download_streams_without_buffering(client, prefix):
    tc, job, shard = client
    r = tc.get(f"/api/v1/{prefix}/{job.id}/download")
    assert r.status_code == 200
    assert r.content == b"".join(CHUNKS)
    assert r.headers["content-length"] == str(sum(len(c) for c in CHUNKS))
    assert "attachment" in r.headers["content-disposition"]
    assert shard.stream_calls == [("exports", BLOB_PATH)]


def test_missing_blob_is_still_404(client, monkeypatch):
    tc, job, shard = client
    shard.present = False
    r = tc.get(f"/api/v1/jobs/export/{job.id}/download")
    assert r.status_code == 404


def test_catalogue_export_download_uses_recorded_backend_and_plaintext_length(client, monkeypatch):
    from shared.storage.router import router
    from shared.storage.base import BlobProps
    from datetime import datetime, timezone
    from types import SimpleNamespace

    tc, job, active_shard = client
    backend = str(uuid.uuid4())
    job.result.update(chat_catalogue_format=1, backend_id=backend,
        size_bytes=sum(map(len, CHUNKS)), encryption_key_id="captured-key")
    calls = []

    async def properties(container, path):
        calls.append(("head", container, path))
        return BlobProps(size=sum(map(len, CHUNKS)) + 128,
            content_type="application/zip", last_modified=datetime.now(timezone.utc),
            metadata={}, copy_status=None, copy_progress=None, retention_until=None, legal_hold=False)

    async def stream(container, path, **kwargs):
        calls.append(("stream", container, path))
        for chunk in CHUNKS:
            yield chunk

    store = SimpleNamespace(kind="seaweedfs", get_properties=properties, download_stream=stream)
    monkeypatch.setattr(router, "get_store_by_id", lambda value: store if value == backend else None)
    response = tc.get(f"/api/v1/jobs/export/{job.id}/download")
    assert response.status_code == 200
    assert response.content == b"".join(CHUNKS)
    assert response.headers["content-length"] == str(sum(map(len, CHUNKS)))
    assert calls == [("head", "exports", BLOB_PATH), ("stream", "exports", BLOB_PATH)]
    assert active_shard.stream_calls == []


def test_catalogue_export_missing_descriptor_does_not_fall_back_to_active_backend(client):
    tc, job, shard = client
    job.result.update(chat_catalogue_format=1, size_bytes=12)
    response = tc.get(f"/api/v1/jobs/export/{job.id}/download")
    assert response.status_code == 500
    assert shard.stream_calls == []


@pytest.fixture
def events(monkeypatch):
    from shared import audit
    recorded = []

    async def capture(**fields):
        recorded.append(fields)

    monkeypatch.setattr(audit, "emit_audit_event", capture)
    return recorded


def test_probe_does_not_download_or_audit_success(client, events):
    tc, job, shard = client
    url = f"/api/v1/jobs/export/{job.id}/download"
    response = tc.get(url + "?probe=true")
    assert response.status_code == 200 and response.content == b""
    assert "attachment" in response.headers["content-disposition"]
    assert events == []
    assert tc.get(url).content == b"".join(CHUNKS)
    assert [e["action"] for e in events] == ["EXPORT_DOWNLOAD_STARTED", "EXPORT_DOWNLOADED"]
    assert events[-1]["details"]["byteSize"] == sum(map(len, CHUNKS))


@pytest.mark.parametrize("raw", [True, False])
@pytest.mark.parametrize("failure,status", [("missing", 404), ("offline", 503)])
def test_unreadable_object_fails_before_headers(client, events, monkeypatch, raw, failure, status):
    tc, job, shard = client
    if raw:
        job.result.update(output_mode="raw_single", source_container="exports",
                          source_blob_path=BLOB_PATH, size_bytes=50)

    async def read(*args):
        if failure == "offline":
            raise OSError("private storage details")
        yield b""

    monkeypatch.setattr(shard, "download_blob_stream", read)
    response = tc.get(f"/api/v1/jobs/export/{job.id}/download")
    assert response.status_code == status
    assert "private storage" not in response.text
    assert [e["action"] for e in events] == ["EXPORT_DOWNLOAD_STARTED", "EXPORT_DOWNLOAD_FAILED"]
    assert events[-1]["outcome"] == "FAILURE"


@pytest.mark.parametrize("mode", ["short", "extra", "error"])
@pytest.mark.asyncio
async def test_broken_stream_never_audits_success(client, events, monkeypatch, mode):
    _, job, shard = client

    async def read(*args):
        yield CHUNKS[0]
        if mode == "extra":
            yield b"x" * 100
        if mode == "error":
            raise OSError("private storage details")

    monkeypatch.setattr(shard, "download_blob_stream", read)
    response = await _js.download_export_zip(str(job.id), _FakeSession(job), {"id": "actor"})
    assert [e["outcome"] for e in events] == ["IN_PROGRESS"]
    messages = []

    async def send(message):
        messages.append(message)

    with pytest.raises(OSError):
        await response.stream_response(send)
    assert [e["action"] for e in events] == ["EXPORT_DOWNLOAD_STARTED", "EXPORT_DOWNLOAD_FAILED"]
    assert events[-1]["details"]["bytesSent"] == len(CHUNKS[0])
    assert all(m.get("more_body", True) for m in messages)


def test_empty_raw_file_requires_existing_object(client, events, monkeypatch):
    tc, job, shard = client
    job.result.update(output_mode="raw_single", source_container="exports",
                      source_blob_path=BLOB_PATH, size_bytes=0)
    monkeypatch.setattr(sys.modules[__name__], "CHUNKS", [])
    url = f"/api/v1/jobs/export/{job.id}/download"
    response = tc.get(url)
    assert response.status_code == 200 and response.content == b""
    shard.present = False
    assert tc.get(url).status_code == 404
    assert [e["action"] for e in events] == ["EXPORT_DOWNLOAD_STARTED", "EXPORT_DOWNLOADED", "EXPORT_DOWNLOAD_STARTED", "EXPORT_DOWNLOAD_FAILED"]


@pytest.mark.asyncio
async def test_send_disconnect_closes_source_and_records_cancel(client, events, monkeypatch):
    _, job, shard = client
    closed = []

    async def read(*args):
        try:
            for chunk in CHUNKS:
                yield chunk
        finally:
            closed.append(True)

    async def send(message):
        if message.get("body") == CHUNKS[1]:
            raise BrokenPipeError()

    monkeypatch.setattr(shard, "download_blob_stream", read)
    response = await _js.download_export_zip(str(job.id), _FakeSession(job), {"id": "actor"})
    with pytest.raises(BrokenPipeError):
        await response.stream_response(send)
    assert closed == [True]
    assert [e["outcome"] for e in events] == ["IN_PROGRESS", "CANCELLED"]
    assert events[-1]["details"]["bytesSent"] == len(CHUNKS[0])


def test_no_file_excludes_worker_diagnostics_from_response_and_audit(client, events):
    tc, job, _ = client
    job.result = {"skipped_groups": [{"error": "private worker details"}]}
    response = tc.get(f"/api/v1/jobs/export/{job.id}/download")
    assert response.status_code == 422
    assert "private worker details" not in response.text + str(events)
    assert [e["outcome"] for e in events] == ["IN_PROGRESS", "FAILURE"]


def test_routed_storage_outage_is_retryable_not_missing(client, events, monkeypatch):
    from shared.storage.azure_blob import AzureBlobStore
    from types import SimpleNamespace

    tc, job, _ = client

    async def outage(*args):
        raise OSError("private storage error")

    async def legacy(*args):
        return None

    store = AzureBlobStore.__new__(AzureBlobStore)
    store._default = SimpleNamespace(head_blob=outage, get_blob_properties=legacy)
    facade = azure_storage._StoreFacade(store)
    monkeypatch.setattr(azure_storage.azure_storage_manager, "get_default_shard", lambda: facade)
    response = tc.get(f"/api/v1/jobs/export/{job.id}/download?probe=true")
    assert response.status_code == 503
    assert "private storage error" not in response.text
    assert [e["outcome"] for e in events] == ["FAILURE"]


@pytest.fixture
def one_day_limit(monkeypatch):
    from shared.config import settings
    monkeypatch.setattr(settings, "EXPORT_DOWNLOAD_EXPIRY_HOURS", 24)


def test_a_download_never_expires_unless_a_limit_is_set(client, monkeypatch):
    from shared.config import Settings, settings
    from shared.export_jobs import export_availability
    monkeypatch.delenv("EXPORT_DOWNLOAD_EXPIRY_HOURS", raising=False)
    assert Settings().EXPORT_DOWNLOAD_EXPIRY_HOURS == settings.EXPORT_DOWNLOAD_EXPIRY_HOURS == 0
    monkeypatch.setenv("EXPORT_DOWNLOAD_EXPIRY_HOURS", "72")
    assert Settings().EXPORT_DOWNLOAD_EXPIRY_HOURS == 72
    tc, job, _ = client
    job.completed_at = job.updated_at = job.created_at = datetime(2020, 1, 1)
    for spec in ({}, {"kind": "chat_export_thread"}):
        job.spec = spec
        assert export_availability(job) == {}
    job.spec = {}
    assert tc.get(f"/api/v1/jobs/export/{job.id}/download").status_code == 200
    job.completed_at = job.updated_at = job.created_at = None   # nothing to measure, and nothing to measure it by
    assert export_availability(job) == {}


@pytest.mark.parametrize("raw", [False, True])
@pytest.mark.parametrize("probe", [False, True])
def test_expired_download_denied_before_storage(client, events, monkeypatch, one_day_limit, raw, probe):
    tc, job, _ = client
    job.completed_at -= timedelta(days=1)
    job.updated_at = datetime.now(timezone.utc)
    if raw:
        job.type = JobType.RESTORE
        job.status = JobStatus.PARTIAL
        job.result.update(output_mode="raw_single", source_container="source", source_blob_path="original")
    monkeypatch.setattr(azure_storage.azure_storage_manager, "get_default_shard",
                        lambda: pytest.fail("expired export touched storage"))
    response = tc.get(f"/api/v1/jobs/export/{job.id}/download", params={"probe": probe})
    assert response.status_code == 410
    assert response.headers["cache-control"] == "private, no-store"
    assert events[-1]["details"]["reason"] == "EXPORT_EXPIRED"
    assert events[-1]["outcome"] == "FAILURE"
    assert _js._job_status_body(job)["exportExpired"] is True
    assert _js._build_job_response(job, None).exportExpired is True
    assert job.status in (JobStatus.PARTIAL, JobStatus.COMPLETED)


def test_expiry_boundary_and_legacy_timestamps(one_day_limit):
    from shared.export_jobs import export_availability
    job = _export_job()
    end = datetime(2026, 1, 2, tzinfo=timezone.utc)
    job.completed_at = end.replace(tzinfo=None) - timedelta(days=1)
    assert export_availability(job, now=end - timedelta(microseconds=1))["exportExpired"] is False
    assert export_availability(job, now=end) == {
        "exportExpired": True, "exportExpiresAt": "2026-01-02T00:00:00+00:00"}
    job.completed_at = None
    job.created_at = end - timedelta(days=2)
    job.updated_at = end - timedelta(hours=3)
    assert export_availability(job, now=end)["exportExpired"] is False
    job.updated_at = None
    assert export_availability(job, now=end)["exportExpired"] is True
    job.created_at = None
    assert export_availability(job, now=end)["exportExpired"] is True
    job.status = JobStatus.RUNNING
    assert export_availability(job, now=end) == {}
    job.status = JobStatus.COMPLETED
    job.type = JobType.RESTORE
    job.spec = {"restoreType": "EXPORT_PST"}
    assert export_availability(job, now=end)["exportExpired"] is True
    job.type = JobType.BACKUP
    assert export_availability(job, now=end) == {}


def test_chat_status_offers_the_file_of_a_partial_export():
    from chat_export import _job_snapshot, KIND
    job = _export_job()
    job.spec, job.status = {"kind": KIND}, JobStatus.PARTIAL
    job.result["signed_url"] = "private-link"
    assert _job_snapshot(job)["download"]["url"] == "private-link"


def test_chat_status_hides_expired_link(monkeypatch, one_day_limit):
    from chat_export import _job_snapshot, KIND
    from shared.config import settings
    job = _export_job()
    job.spec = {"kind": KIND}
    job.result["signed_url"] = "private-link"
    job.completed_at -= timedelta(hours=3)
    assert _job_snapshot(job)["download"]["url"] == "private-link"
    monkeypatch.setattr(settings, "chat_export_blob_ttl_hours", 2)
    data = _job_snapshot(job)
    assert "download" not in data and data["exportExpired"]
    assert data["status"] == "COMPLETED" and "summary" in data
