"""The per-user chat export shard skipped every message whose upload had not ended when its page was written, saved the
cursor past them and said COMPLETED: they were in no backup, and no later run listed them again."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select, text

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from shared import models
from shared.storage_bootstrap import _NOTIFY_TRIGGER_STATEMENTS

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("lost", [None, "m2"])
async def test_every_exported_message_is_stored_or_read_again(store, bw, monkeypatch, lost):
    async with store.factory.begin() as s:
        for ddl in _NOTIFY_TRIGGER_STATEMENTS:
            if "default_snapshot_backend_id" in ddl or "_default_backend ON" in ddl:
                await s.execute(text(ddl))
        s.add(models.SystemConfig(id=1, active_backend_id=store.backend))

    async def upload(container, path, body, shard):
        await asyncio.sleep(0.02)   # slower than writing the page
        return {"success": not lost or lost.encode() not in body}

    async def pages(user, delta_token=None):
        yield {"value": [{"id": f"m{i}", "chatId": "c", "body": {"content": f"hello m{i}"}} for i in (1, 2, 3)], "@odata.deltaLink": "next"}

    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    monkeypatch.setattr(bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(bw.azure_storage_manager, "get_shard_for_resource", lambda *a: None)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id, worker.update_resource_backup_info = "test", AsyncMock()
    scope = await store.new_scope()
    async with store.factory.begin() as s:
        (await s.get(models.Resource, store.resource)).extra_data = {}
        (await s.get(models.Snapshot, scope.snapshot_id)).extra_data = {}
    async with store.factory() as s:
        resource, snapshot, tenant = [await s.get(m, i) for m, i in (
            (models.Resource, store.resource), (models.Snapshot, scope.snapshot_id), (models.Tenant, store.tenant))]
    result = await worker.backup_teams_chat_export(
        SimpleNamespace(iter_all_chat_messages_for_user_delta=pages), resource, snapshot, tenant, {})
    async with store.factory() as s:
        stored = set(await s.scalars(select(models.SnapshotItem.external_id).where(models.SnapshotItem.snapshot_id == scope.snapshot_id)))
        cursor = (await s.get(models.Resource, store.resource)).extra_data.get("delta_token")
        extra = (await s.get(models.Snapshot, scope.snapshot_id)).extra_data
    assert stored == {"m1", "m2", "m3"} - {lost} and result["item_count"] == len(stored)
    if lost:
        assert cursor is None and "Message of chat c" in extra["degraded_reason"]
    else:
        assert cursor == "next" and "capture_gaps" not in extra
