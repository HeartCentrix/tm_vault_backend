"""Stored metadata must survive reads, including literal backslashes and NUL escapes."""
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select, text

from shared.json_projection import ITEM_METADATA_SQL, readable_json
from shared.models import SnapshotItem
from test_chat_catalogue_postgres import store  # noqa: F401
from tests.integration.test_mail_overlay_postgres import _load

pytestmark = pytest.mark.integration


async def test_query_projections_preserve_literal_backslashes_and_source(store):
    scope = await store.new_scope()
    sid = scope.snapshot_id
    values = ["a\0b", r"\u0000", "\\\0", r"\\u0000", "a\0\0b", "normal"]
    async with store.factory.begin() as db:
        for n, value in enumerate(values):
            db.add(SnapshotItem(snapshot_id=sid, tenant_id=store.tenant, backend_id=store.backend, external_id=str(n),
                                item_type="FILE", name=str(n), extra_data={"key": value, "other": "\0"}))
    async with store.factory() as db:
        expected = [value.replace("\0", "\ufffd") for value in values]
        query = select(readable_json(SnapshotItem.extra_data)["key"].as_string()).order_by(SnapshotItem.name)
        assert (await db.scalars(query)).all() == expected
        assert (await db.scalars(text(
            f"SELECT {ITEM_METADATA_SQL}->>'key' FROM snapshot_items si ORDER BY name"
        ))).all() == expected
        source = (await db.scalars(select(SnapshotItem.extra_data).order_by(SnapshotItem.name))).all()
        assert source == [{"key": v, "other": "\0"} for v in values]


async def test_recent_files_and_archive_filters_read_rows_with_nul(store, monkeypatch):
    api = _load("json_projection_api", "services/snapshot-service/main.py")
    monkeypatch.setattr(api, "_count_session_factory", store.factory)
    sid = (await store.new_scope()).snapshot_id
    monkeypatch.setattr(api, "_resolve_sibling_snapshot_ids", AsyncMock(return_value=[sid]))
    stamp = "2026-02-02T00:00:00Z"
    async with store.factory.begin() as db:
        db.add(SnapshotItem(snapshot_id=sid, tenant_id=store.tenant, backend_id=store.backend, external_id="one",
                            item_type="FILE", name="one", extra_data={
                                "other": "\0", "mapi_type": "IPM.Note",
                                "raw": {"receivedDateTime": stamp, "createdDateTime": stamp}}))
    async with store.factory() as db:
        result = await api.list_snapshot_onedrive(str(sid), page=1, size=20, folder=None, search=None,
            sort="created_desc", createdSince="2026-01-01T00:00:00Z", modifiedSince=None, db=db)
        assert result["totalElements"] == 1
        assert len(result["content"]) == 1
        assert await db.scalar(text(
            f"SELECT {api._ARCHIVE_SORT_SQL} FROM snapshot_items si WHERE {api._ARCHIVE_CATEGORY_SQL['mail']}"
        )) == stamp
