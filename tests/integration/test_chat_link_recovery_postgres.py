"""Upgrade from a missed reference without a data migration."""
import hashlib
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select

from shared import models
from test_provider_durable_progress_postgres import bw, store  # noqa: F401

pytestmark = pytest.mark.integration


async def test_worker_retries_historical_miss_and_retains_positive_cache(store, bw, monkeypatch):
    url = "https://graph.microsoft.com/v1.0/drives/d/items/i/content"
    key = hashlib.sha256(url.encode()).hexdigest()
    async with store.factory.begin() as db:
        db.add(models.ChatUrlCache(tenant_id=store.tenant, url_sha256=key, unreachable=True))
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    monkeypatch.setattr(bw, "azure_storage_manager", SimpleNamespace(
        get_shard_for_resource=lambda *_: None, get_container_name=lambda *_: "test"))
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "test"
    item = {"id": "i", "parentReference": {"driveId": "d"}, "@microsoft.graph.downloadUrl": "test"}
    graph = SimpleNamespace(resolve_shares_batch=AsyncMock(side_effect=[{url: None}, {url: item}]),
                            download_drive_item_bytes=AsyncMock(return_value=b"pdf"))
    messages = [{"id": "m", "chatId": "c", "attachments": [
        {"id": "a", "contentType": "reference", "contentUrl": url}]}]

    async def capture():
        scope = await store.new_scope()
        items, size = await worker._userchats_backup_attachments(
            graph, SimpleNamespace(id=store.resource), SimpleNamespace(id=scope.snapshot_id),
            SimpleNamespace(id=store.tenant), messages)
        return items[0], size

    missed, size = await capture()
    assert not missed.extra_data["resolved"] and size == 0
    graph.resolve_shares_batch.assert_awaited_once_with([url])
    recovered, size = await capture()
    assert recovered.extra_data["resolved"] and size == 3
    assert recovered.content_hash == hashlib.sha256(b"pdf").hexdigest()
    async with store.factory() as db:
        row = (await db.scalars(select(models.ChatUrlCache))).one()
        assert not row.unreachable and row.content_hash == recovered.content_hash
    reused, size = await capture()
    assert size == 0 and reused.content_hash == recovered.content_hash
    assert graph.resolve_shares_batch.await_count == 2
    graph.download_drive_item_bytes.assert_awaited_once()
