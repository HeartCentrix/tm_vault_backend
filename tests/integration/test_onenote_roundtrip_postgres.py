"""Capture OneNote pages, their files and what could not be read, without live Microsoft requests."""
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import select

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_files_left_out_are_named_postgres import backends
from shared import models

pytestmark = pytest.mark.integration


def _answer(status):
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/users/u/onenote")
    return httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(status, request=request))


@pytest.mark.parametrize("damage", [None, "upload"])
async def test_every_page_keeps_its_own_files(store, bw, monkeypatch, backends, damage):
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

    backend = SimpleNamespace()
    manager = SimpleNamespace(get_shard_for_resource=lambda *args: backend,
        build_blob_path=lambda *args: args[-1], get_container_name=lambda *args: "onenote")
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
        gaps = (snap.extra_data or {}).get("capture_gaps")
        if damage == "upload":   # ours: named, and counted, so the next run is owed
            assert snap.delta_tokens_json["files_failed"] == 2
            assert gaps == {"part_unfinished": {"count": 2, "names": ["Picture or file of page p1", "Picture or file of page p2"]}}
            return
        assert gaps is None and not (snap.delta_tokens_json or {}).get("files_failed")

    children = [r for r in rows if r.item_type == "ONENOTE_RESOURCE"]
    assert len({r.blob_path for r in children}) == 2
    assert {r.extra_data["pageId"] for r in children} == {"p1", "p2"}
    assert all(r.backend_id == store.backend and r.content_checksum == sha256(data).hexdigest() for r in children)


@pytest.mark.parametrize("status,owed", [(403, 0), (404, 0), (400, 0), (503, 4), (None, 4)])
async def test_a_part_that_cannot_be_read_is_named_and_only_owed_when_it_was_not_refused(store, bw, monkeypatch, status, owed):
    """Sections of one notebook, pages of one section, one page's text and one picture. Microsoft's refusal: the run stays
    COMPLETED and says so. A server error or a lost connection: counted, the run is PARTIAL and repeated."""
    scope = await store.new_scope()
    failure = _answer(status) if status else httpx.ReadTimeout("slow")

    async def sections(user, notebook):
        if notebook == "shut":
            raise failure
        return {"value": [{"id": "s1", "displayName": "Open"}, {"id": "s2", "displayName": "Closed"}]}

    async def pages(user, section):
        if section == "s2":
            raise failure
        return {"value": [{"id": "p1", "title": "Plans"}, {"id": "p2", "title": "Notes"}]}

    async def content(user, page):
        if page == "p2":
            raise failure
        return b'<html><img src="https://graph.microsoft.com/v1.0/users/u/onenote/resources/pic/$value"/></html>'

    graph = SimpleNamespace(
        get_onenote_notebooks=AsyncMock(return_value={"value": [{"id": "n", "displayName": "Book"}, {"id": "shut", "displayName": "Shut"}]}),
        get_onenote_sections=sections, get_onenote_pages=pages, get_onenote_page_content=content,
        get_onenote_resource=AsyncMock(side_effect=failure))
    monkeypatch.setattr(bw, "azure_storage_manager", SimpleNamespace(get_shard_for_resource=lambda *args: None,
        build_blob_path=lambda *args: args[-1], get_container_name=lambda *args: "onenote"))
    monkeypatch.setattr(bw, "upload_blob_with_retry", AsyncMock(return_value={"success": True}))
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    async with store.factory() as session:
        snap = await session.get(models.Snapshot, scope.snapshot_id)
        await bw.BackupWorker._backup_onenote(SimpleNamespace(worker_id="test"), graph,
            SimpleNamespace(id=store.resource, display_name="Book"), snap, SimpleNamespace(id=store.tenant), "u")
        (row,) = snap.extra_data["capture_gaps"].values()
        assert row["count"] == 4 and sorted(row["names"]) == [
            "Page Notes", "Pages of section Closed", "Picture or file of page Plans", "Sections of notebook Shut"]
        counted = (snap.delta_tokens_json or {}).get("files_failed", 0)
        assert counted == (2 if status == 400 else owed)   # 400 proves no cause: what was counted before stays counted
