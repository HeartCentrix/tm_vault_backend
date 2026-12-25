"""What a run writes straight to its snapshot row, at the end of the run.

The run holds the snapshot as it was at the start. ``complete_snapshot`` takes the status from that copy, and its last write
keeps only some keys of the row. The note of refused group posts is one of them now. A reason on the row alone is a tracked
gap: a shared or room mailbox whose earlier attachments are still being fetched stays COMPLETED.
"""
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import text

from shared import models
from shared.database import SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION
from test_chat_catalogue_postgres import store  # noqa: F401 (fixture)
from test_copy_worker_handoff_postgres import bw  # noqa: F401 (fixture)

pytestmark = pytest.mark.integration
NOTE = {"group_post_attachments": {"stored": 0, "refused": ["plan.docx (HTTP 403)"], "left": 3}}


@pytest.fixture
async def run(store, bw, monkeypatch):  # noqa: F811
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "test"
    worker.flush_version_rows, worker._check_snapshot_anomaly = AsyncMock(return_value=0), AsyncMock()
    scope = await store.new_scope()
    async with store.factory.begin() as s:
        (await s.get(models.Snapshot, scope.snapshot_id)).extra_data = {}
    async with store.factory() as s:
        held = await s.get(models.Snapshot, scope.snapshot_id)

    async def end():
        async with store.factory() as s:
            await worker.complete_snapshot(s, held, {"item_count": 1, "bytes_added": 7})
        async with store.factory() as s:
            return await s.get(models.Snapshot, scope.snapshot_id)
    return SimpleNamespace(worker=worker, id=scope.snapshot_id, held=held, end=end)


async def test_the_group_post_note_is_kept_and_does_not_make_the_run_partial(run):
    assert await run.worker._patch_snapshot_extra_data(run.id, NOTE)
    row = await run.end()
    kept = {k: v for k, v in row.extra_data.items() if k != "exclusions"}   # the settle adds its own counts
    assert row.status == models.SnapshotStatus.COMPLETED and kept == NOTE


async def test_a_shared_mailbox_still_fetching_earlier_attachments_is_partial(run, store, bw, monkeypatch):  # noqa: F811
    """The real shared-mailbox backup finds more missed attachments than one run fetches: attachments are still
    missing at its end, so it is not Completed (it was up to a64217d6)."""
    monkeypatch.setenv("MAIL_ATTACHMENT_HEAL_MAX", "1")

    async def stored(*a, **k):
        return {"success": True}
    monkeypatch.setattr(bw, "upload_blob_with_retry", stored)
    monkeypatch.setattr(bw.azure_storage_manager, "get_shard_for_resource", lambda *a: SimpleNamespace(backend_id=store.backend))
    before = await store.new_scope()
    async with store.factory.begin() as s:
        await s.execute(text(SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION))
        await s.execute(text("ALTER TABLE snapshot_items ALTER COLUMN backend_id DROP NOT NULL"))   # a trigger fills it
        (await s.get(models.Resource, store.resource)).type = models.ResourceType.SHARED_MAILBOX
        now, old = await s.get(models.Snapshot, run.id), await s.get(models.Snapshot, before.snapshot_id)
        old.status, old.extra_data, old.created_at = models.SnapshotStatus.PARTIAL, {}, now.created_at - timedelta(hours=8)
        old.started_at = old.created_at
        for key in ("m1", "m2"):   # declared attachments, none stored
            s.add(models.SnapshotItem(snapshot_id=old.id, tenant_id=store.tenant, backend_id=store.backend, external_id=key,
                item_type="EMAIL", name=key, folder_path="Inbox", content_size=1, extra_data={"source_mailbox": "primary", "raw": {
                    "id": key, "parentFolderId": "F1", "hasAttachments": True}}))

    class Graph:
        GRAPH_URL = "https://graph.microsoft.com/v1.0"

        async def get_mail_folder_tree(self, user):
            return {"F1": "Inbox"}

        async def _iter_pages(self, url, params=None, headers=None):
            yield {"value": [], "@odata.deltaLink": "https://graph.microsoft.com/v1.0/delta?t=1"}

        async def list_message_attachments(self, user, message):
            return [{"id": "a", "@odata.type": "#microsoft.graph.fileAttachment", "name": "f", "size": 3, "contentBytes": "YWJj"}]
    run.worker.get_sla_policy = AsyncMock(return_value=None)
    async with store.factory() as s:
        resource, tenant = await s.get(models.Resource, store.resource), await s.get(models.Tenant, store.tenant)
    await run.worker._backup_mailbox_delta(Graph(), resource, run.held, tenant, {})
    row = await run.end()
    assert row.extra_data["degraded_reason"] == "attachments of 1+ earlier messages still being recaptured"
    assert row.status == models.SnapshotStatus.PARTIAL
