"""Drive content from a synthetic HTTP source through the real stream and receipt writer."""
from hashlib import sha256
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
