"""Drive content from a synthetic HTTP source through the real stream and receipt writer."""
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import select

from shared import models
from shared.azure_storage import _StoreFacade
from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_onedrive_download_version_postgres import install_metadata
from test_onedrive_resume_postgres import file_item, setup_worker

pytestmark = pytest.mark.integration


class Objects:
    """Independent sink. Retain the bytes, not just the caller's declared size."""

    def __init__(self, backend_id):
        self.backend_id = backend_id
        self.data = {}

    async def download(self, container, path):
        return self.data.get((container, path))

    async def download_stream(self, container, path, *, chunk_size):
        data = self.data[container, path]
        for start in range(0, len(data), chunk_size):
            yield data[start:start + chunk_size]

    async def upload_stream(self, container, path, chunks, size, **kwargs):
        data = b"".join([block async for block in chunks])
        self.data[container, path] = data
        return SimpleNamespace(url="memory://" + path, path=path, size=len(data),
                               content_md5=sha256(data).hexdigest())


async def capture(store, bw, monkeypatch, source, *, responses=None):
    items = {key: file_item(key, size=len(body), name=key + ".bin")
             for key, body in source.items()}
    env = await setup_worker(store, bw, monkeypatch, list(items.values()))
    install_metadata(env, items)
    async def single(drive, key, **kwargs):
        return (await env.graph.get_download_urls_batch(drive, [key], **kwargs))[key]

    env.graph.get_download_url = single
    del env.worker._stream_graph_to_backend  # use the class implementation
    objects = Objects(store.backend)
    shard = _StoreFacade(objects)
    monkeypatch.setattr(bw.azure_storage_manager, "get_shard_for_resource", lambda *args: shard)

    def download(request):
        assert request.url.host == "download.invalid"
        key = request.url.path.lstrip("/")
        return httpx.Response(200, content=(responses if responses is not None else source)[key])

    client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: client(transport=httpx.MockTransport(download), **kw))
    if responses is None:
        counts = await env.run()
    else:
        with pytest.raises(bw.OneDriveFilesPartlyFailed) as partial:
            await env.run()
        assert partial.value.failed == 1
        counts = partial.value.uploaded, partial.value.bytes_uploaded
    async with store.factory() as db:
        rows = (await db.scalars(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == env.scope.snapshot_id))).all()
    return counts, {row.external_id: row for row in rows}, objects


async def test_backup_matches_source_by_identity_even_for_same_size_files(store, bw, monkeypatch):
    binary = bytes(range(256)) * 1024
    source = {"first": binary, "second": binary[::-1], "tiny": b"\x00\xff"}
    counts, rows, objects = await capture(store, bw, monkeypatch, source)
    assert counts == (len(source), sum(map(len, source.values())))
    assert rows.keys() == source.keys()
    assert len(objects.data) == len(rows)
    for key, original in source.items():
        row = rows[key]
        assert objects.data["files", row.blob_path] == original
        assert row.content_size == len(original)
        assert row.content_hash == row.content_checksum == sha256(original).hexdigest()
        assert row.extra_data["raw"]["id"] == key


async def test_truncated_source_cannot_publish_a_receipt(store, bw, monkeypatch):
    source = {"ok": b"complete", "bad": b"truncated"}
    counts, rows, objects = await capture(store, bw, monkeypatch, source,
                                          responses={**source, "bad": b"trunc"})
    assert counts == (1, len(source["ok"]))
    assert not rows["bad"].blob_path
    assert not rows["bad"].content_checksum
    assert list(objects.data.values()) == [source["ok"]]


class Destination:
    def __init__(self):
        self.uploads = []

    async def upload_small_file_to_drive(self, *, body, **kwargs):
        self.uploads.append(("simple", kwargs, body))
        return {"name": kwargs["drive_path"].split("/")[-1]}

    async def upload_large_file_stream_to_drive(self, *, byte_iter, total_size, chunk_size, **kwargs):
        parts = [part async for part in byte_iter]
        assert len(parts) > 1 and max(map(len, parts)) <= chunk_size
        assert sum(map(len, parts)) == total_size
        self.uploads.append(("stream", kwargs, b"".join(parts)))
        return {"name": kwargs["drive_path"].split("/")[-1]}


@pytest.mark.parametrize("stream", [False, True])
async def test_restore_from_committed_backup_recreates_original_bytes(store, bw, monkeypatch, stream):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "workers/restore-worker"))
    import onedrive_restore as restore

    original = bytes(range(256)) * 65 + b"last-part"
    _, rows, objects = await capture(store, bw, monkeypatch, {"doc": original})
    row = rows["doc"]
    # A later backup uses a different backend. Even a same-path object on
    # the current shard must not replace the older recovery point's bytes.
    from shared import database
    from shared.storage.router import router
    monkeypatch.setattr(database, "async_session_factory", store.factory)
    current = Objects("new-backend")
    current.data["files", row.blob_path] = original[::-1]
    monkeypatch.setattr(restore.azure_storage_manager, "get_shard_for_resource",
                        lambda *args: _StoreFacade(current))

    def historical_shard(tenant_id, resource_id):
        assert (tenant_id, resource_id) == (str(store.tenant), str(store.resource))
        return objects

    backend = SimpleNamespace(shard_for=historical_shard)
    monkeypatch.setattr(router, "_backends", {str(store.backend): backend})
    monkeypatch.setattr(restore.azure_storage_manager, "get_container_name", lambda *args: "files")
    monkeypatch.setattr(restore.settings, "ONEDRIVE_RESTORE_STREAMING_THRESHOLD_BYTES",
                        1 if stream else len(original) + 1, raising=False)
    monkeypatch.setattr(restore.settings, "ONEDRIVE_RESTORE_CHUNK_BYTES", 4096)
    destination = Destination()
    engine = restore.OneDriveRestoreEngine(destination, SimpleNamespace(id=store.resource),
        "target-user", str(store.tenant), restore.Mode.SEPARATE_FOLDER, separate_folder_root="Recovered")
    result = await engine.upload_one(row)
    assert result.outcome == "created" and result.size_bytes == len(original)
    assert destination.uploads == [("stream" if stream else "simple", {
        "drive_id": "target-user", "drive_path": "Recovered/doc.bin", "conflict_behavior": "rename",
        **({"file_system_info": {}} if stream else {}),   # this file was captured without dates
    }, original)]


async def test_absent_historical_backend_never_falls_back_to_active(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "workers/restore-worker"))
    import onedrive_restore as restore
    from shared.storage.router import router

    active = Objects("active")
    active.data["files", "same-path"] = b"new"
    monkeypatch.setattr(router, "_backends", {})
    monkeypatch.setattr(restore.azure_storage_manager, "get_shard_for_resource",
                        lambda *args: _StoreFacade(active))
    monkeypatch.setattr(restore.azure_storage_manager, "get_container_name", lambda *args: "files")
    destination = Destination()
    engine = restore.OneDriveRestoreEngine(destination, SimpleNamespace(id="drive"),
        "target-user", "tenant", restore.Mode.OVERWRITE)
    item = SimpleNamespace(id="row", name="doc.bin", external_id="doc", content_size=3,
        tenant_id="tenant", resource_id="drive", blob_path="same-path", backend_id="offline")
    result = await engine.upload_one(item)
    assert result.outcome == "skipped"
    assert not destination.uploads

    # Legacy rows have no recorded backend. Continue to support resource routing.
    item.backend_id = None
    assert (await engine.upload_one(item)).outcome == "overwritten"
    assert destination.uploads[0][-1] == b"new"


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("damage", ["modified", "short", "extra", "late_error"])
async def test_restore_never_commits_corrupt_drive_content(monkeypatch, stream, damage):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "workers/restore-worker"))
    import onedrive_restore as restore

    original = b"abcdefgh"
    captured = {"modified": b"abcdEfgh", "short": original[:-1],
                "extra": original + b"x", "late_error": original}[damage]
    sent = bytearray()

    class Graph:
        async def upload_small_file_to_drive(self, body, **kwargs):
            sent.extend(body)
            return {"id": "unexpected", "name": "test.bin"}

        async def upload_large_file_stream_to_drive(self, byte_iter, **kwargs):
            async for block in byte_iter:
                sent.extend(block)
            return {"id": "unexpected", "name": "test.bin"}

    class Shard:
        async def download_blob(self, *args):
            if damage == "late_error":
                raise IOError("read failed")
            return captured

        async def download_blob_stream(self, *args, **kwargs):
            for offset in range(0, len(captured), 4):
                yield captured[offset:offset + 4]
            if damage == "late_error":
                raise IOError("read failed after final chunk")

    monkeypatch.setattr(restore.azure_storage_manager, "get_shard_for_resource", lambda *args: Shard())
    monkeypatch.setattr(restore.azure_storage_manager, "get_container_name", lambda *args: "files")
    monkeypatch.setattr(restore.settings, "ONEDRIVE_RESTORE_STREAMING_THRESHOLD_BYTES",
                        1 if stream else 32, raising=False)
    row = SimpleNamespace(id="row", external_id="f", content_size=len(original), name="test.bin",
                          blob_path="blob", content_checksum=sha256(original).hexdigest())
    engine = restore.OneDriveRestoreEngine(Graph(), SimpleNamespace(id="drive"), "target", "t", restore.Mode.OVERWRITE)
    result = await engine.upload_one(row)
    assert result.outcome in {"failed", "skipped"}
    # The final byte can commit the upload session even before the iterator ends.
    assert len(sent) < len(original)
    if not stream:
        assert not sent
