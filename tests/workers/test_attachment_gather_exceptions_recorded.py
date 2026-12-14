"""Exercise the actual Teams attachment fan-out with a failed child and a healthy sibling."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
import uuid

import pytest

from tests.workers.test_legacy_chat_upload_loss import bw  # noqa: F401


@pytest.mark.parametrize("failure", ["attachment", "message", "cancel", "stamp"])
async def test_gather_does_not_hide_missing_content(bw, monkeypatch, failure):
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "fixture"
    worker._stamp_snapshot_degraded = AsyncMock(return_value=failure != "stamp")
    monkeypatch.setattr(bw, "azure_storage_manager", SimpleNamespace(
        get_shard_for_resource=lambda *a: None, get_container_name=lambda *a: "c"))

    class BadAttachment(dict):
        def get(self, name, default=None):
            if name == "id":
                if failure == "cancel":
                    raise asyncio.CancelledError()
                raise RuntimeError("unreadable attachment")
            return super().get(name, default)

    class BadMessage(dict):
        def get(self, name, default=None):
            if name == "id":
                raise RuntimeError("bad message")
            return super().get(name, default)

    rows = [{"id": "good", "chatId": "c1", "attachments": [{"id": "1", "contentType": "messageReference"}]}]
    rows.append(BadMessage(attachments=[]) if failure == "message"
                else {"id": "bad", "chatId": "c1", "attachments": [BadAttachment()]})
    snap = SimpleNamespace(id=uuid.uuid4())
    result = worker._userchats_backup_attachments(
        object(), SimpleNamespace(id=uuid.uuid4()), snap, SimpleNamespace(id=uuid.uuid4()), rows)
    if failure == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await result
        worker._stamp_snapshot_degraded.assert_not_awaited()
    elif failure == "stamp":
        with pytest.raises(RuntimeError, match="record"):
            await result
    else:
        items, _ = await result
        assert len(items) == 1 and items[0].extra_data["parent_item_id"] == "good"
        worker._stamp_snapshot_degraded.assert_awaited_once()
        assert worker._stamp_snapshot_degraded.await_args.args[0] == snap.id
