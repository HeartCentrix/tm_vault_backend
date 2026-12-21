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
    # Restore from a new facade, without access to the initial Graph response.
    monkeypatch.setattr(restore.azure_storage_manager, "get_shard_for_resource",
                        lambda *args: _StoreFacade(objects))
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
        "drive_id": "target-user", "drive_path": "Recovered/doc.bin", "conflict_behavior": "rename"
    }, original)]
