"""A read Microsoft throttled is read again by the next backup, never skipped for good."""
from __future__ import annotations

import pytest
from sqlalchemy import text

from tests.integration.test_mail_overlay_postgres import _worker_module, db  # noqa: F401  (fixture)
import shared.models as models

pytestmark = pytest.mark.integration


async def test_a_file_whose_version_history_was_throttled_is_captured_again_in_full(db, monkeypatch):
    """Its prior row says versions_incomplete: the eTag shortcut (clone the prior's version rows) and the
    skip-set would keep the versions that run missed missing for good."""
    worker = _worker_module()
    monkeypatch.setattr(worker, "async_session_factory", db.factory)
    rid = await db.resource(models.ResourceType.ONEDRIVE)
    prior, _ = await db.snapshot(rid, models.SnapshotStatus.PARTIAL)
    target, _ = await db.snapshot(rid)
    await db.item(prior, "f", "FILE", metadata={"structured": {"source_etag": "E1"}, "versions_incomplete": True})
    await db.item(prior, "f::v::1", "FILE_VERSION", parent="f", metadata={"version_id": "1"})
    await db.item(prior, "g", "FILE", metadata={"structured": {"source_etag": "E2"}})
    await db.item(prior, "g::v::1", "FILE_VERSION", parent="g", metadata={"version_id": "1"})
    _, etags, captured = await worker._fetch_prior_file_etag_map(
        resource_id=str(rid), current_snapshot_id=str(target), file_ids=["f", "g"], prior_snap_id=str(prior))
    assert etags == {"g": "E2"} and captured == {"g": {"1"}}


async def test_marking_a_files_versions_incomplete(db, monkeypatch):
    worker = _worker_module()
    monkeypatch.setattr(worker, "async_session_factory", db.factory)
    rid = await db.resource(models.ResourceType.ONEDRIVE)
    sid, _ = await db.snapshot(rid)
    await db.item(sid, "f", "FILE", metadata={"structured": {"source_etag": "E1"}})
    await worker._mark_file_versions_incomplete(sid, "f")
    async with db.factory() as session:
        meta = await session.scalar(text("SELECT metadata FROM snapshot_items WHERE external_id = 'f'"))
    assert meta == {"structured": {"source_etag": "E1"}, "versions_incomplete": True}
