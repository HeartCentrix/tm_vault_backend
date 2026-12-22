"""Persist and replay two pages sharing one resource, without live Microsoft requests."""
from email import policy
from email.parser import BytesParser
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select

from test_chat_catalogue_postgres import store
from test_chat_catalogue_reads import load
from test_copy_worker_handoff_postgres import bw
from shared import models

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("damage,counted", [(None, False), ("upload", False), ("upload", True), ("read", False)])
async def test_page_resources_round_trip_per_page(store, bw, monkeypatch, damage, counted):
    monkeypatch.setattr(bw, "REPORT_NEW_GAPS", counted)
    scope = await store.new_scope()
    objects = {}
    source = "https://graph.microsoft.com/v1.0/users/u/onenote/resources/file/$value"
    data = b"captured file"
    html = (f'<html><object data=\'{source}\' data-attachment="saved.pdf" type="application/pdf"></object>'
            f'<img src="https://example.invalid/external.png"/></html>').encode()
    graph = SimpleNamespace(
        get_onenote_notebooks=AsyncMock(return_value={"value": [{"id": "n", "displayName": "Book"}]}),
        get_onenote_sections=AsyncMock(return_value={"value": [{"id": "s", "displayName": "Section"}]}),
        get_onenote_pages=AsyncMock(return_value={"value": [{"id": "p1"}, {"id": "p2"}]}),
        get_onenote_page_content=AsyncMock(return_value=html),
        get_onenote_resource=AsyncMock(return_value=data))

    async def upload(container, path, body, shard):
        if damage == "upload" and body == data:
            return {"success": False}
        objects[path] = body
        return {"success": True}

    async def download(container, path):
        return objects[path]

    backend = SimpleNamespace(download_blob=download)
    manager = SimpleNamespace(get_shard_for_resource=lambda *args: backend,
        build_blob_path=lambda *args: args[-1], get_container_name=lambda *args: "onenote",
        get_shard_for_item=lambda item: backend)
    monkeypatch.setattr(bw, "azure_storage_manager", manager)
    monkeypatch.setattr(bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    async with store.factory() as session:
        snap = await session.get(models.Snapshot, scope.snapshot_id)
        await bw.BackupWorker._backup_onenote(SimpleNamespace(worker_id="test"), graph,
            SimpleNamespace(id=store.resource, display_name="Book"), snap, SimpleNamespace(id=store.tenant), "u")
        rows = list((await session.scalars(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == scope.snapshot_id))).all())
        assert [call.args for call in graph.get_onenote_resource.await_args_list] == [(source,), (source,)]
        if damage == "upload":   # decision D3: not counted, as on master; or counted, as on dev-ak
            assert (snap.delta_tokens_json or {}).get("files_failed", 0) == (2 if counted else 0)
            return

    children = [r for r in rows if r.item_type == "ONENOTE_RESOURCE"]
    assert len({r.blob_path for r in children}) == 2
    assert {r.extra_data["pageId"] for r in children} == {"p1", "p2"}
    assert all(r.backend_id == store.backend and r.content_checksum == sha256(data).hexdigest() for r in children)
    if damage == "read":
        objects[children[0].blob_path] = data[::-1]
    monkeypatch.syspath_prepend(str(Path(__file__).parents[2] / "workers/restore-worker"))
    rw = load("restore_onenote_round_trip", "workers/restore-worker/main.py")
    monkeypatch.setattr(rw, "azure_storage_manager", manager)
    monkeypatch.setattr(rw, "with_item_resource", AsyncMock(side_effect=lambda row: row))
    target = SimpleNamespace(GRAPH_URL="https://graph.invalid", _post=AsyncMock(return_value={"id": "new"}))
    worker = rw.RestoreWorker.__new__(rw.RestoreWorker)
    worker.get_graph_client = AsyncMock(return_value=target)
    result = await worker._restore_onenote_items(None, SimpleNamespace(external_id="u"), rows, None)
    assert result["failed_count"] == int(damage == "read")
    pages = [c for c in target._post.await_args_list if c.args[0].endswith("/pages")]
    assert len(pages) == (1 if damage else 2)
    for call in pages:
        header = ("Content-Type: " + call.kwargs["headers"]["Content-Type"] + "\r\n\r\n").encode()
        parts = list(BytesParser(policy=policy.default).parsebytes(header + call.args[1]).iter_parts())
        assert len(parts) == 2 and parts[1].get_payload(decode=True) == data
        assert b'data="name:resource0"' in parts[0].get_payload(decode=True)
