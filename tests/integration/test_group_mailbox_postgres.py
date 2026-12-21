"""Synthetic Microsoft 365 group posts through capture, database, export and restore."""
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select

from shared import models
from shared.azure_storage import azure_storage_manager
from test_chat_catalogue_postgres import store
from test_chat_catalogue_reads import load
from test_copy_worker_handoff_postgres import bw

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("damage", [None, "thread", "post", "missing", "denied", "full"])
async def test_group_capture_and_recovery(store, bw, monkeypatch, damage):
    scope = await store.new_scope()
    objects = {}
    stamp = "2026-01-01T00:00:00Z"
    thread = {"id": "tid", "lastDeliveredDateTime": stamp, "topic": "Group subject", "preview": "short"}
    link = "https://graph.microsoft.com/v1.0/groups/g/threads/tid/posts?$skiptoken=2"
    post = {"id": "first", "body": {"content": "hello"}}
    second = {"id": "second", "body": {"contentType": "text", "content": "a < b"},
              "from": {"emailAddress": {"name": "Some <User>"}}}
    response = SimpleNamespace(status=403 if damage == "denied" else 200,
                               body={"value": [post], "@odata.nextLink": link})
    graph = SimpleNamespace(
        get_group_threads=AsyncMock(return_value={"value": [thread]}),
        batch=AsyncMock(return_value={} if damage == "missing" else {"tid": response}),
        _get=AsyncMock(return_value={"value": [second]}),
        create_group_thread=AsyncMock(return_value={"id": "created"}))

    async def upload(container, path, body, shard):
        if (damage == "thread" and "group_thread_" in path) or (damage == "post" and "second" in path):
            return {"success": False}
        objects[container, path] = body
        return {"success": True}

    monkeypatch.setattr(azure_storage_manager, "get_shard_for_resource", lambda *args: None)
    monkeypatch.setattr(bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    group = SimpleNamespace(id=store.resource, external_id="g", display_name="Group", type="M365_GROUP",
                            extra_data={"group_mailbox_watermark": stamp} if damage == "full" else {})
    async with store.factory() as session:
        snap = await session.get(models.Snapshot, scope.snapshot_id)
        if damage == "full":
            snap.type = models.SnapshotType.FULL
        count, size = await bw.BackupWorker.backup_group_mailbox_content(
            SimpleNamespace(worker_id="test"), group, SimpleNamespace(id=store.tenant), snap, graph)
        rows = list(await session.scalars(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == scope.snapshot_id)))
        resource = await session.get(models.Resource, store.resource)
        assert count == len(rows) == len(objects)
        assert size == sum(map(len, objects.values()))
        assert all(row.backend_id == store.backend for row in rows)
        if damage in ("thread", "post", "missing", "denied"):
            assert snap.delta_tokens_json["files_failed"] == 1
            assert "group_mailbox_watermark" not in resource.extra_data
            return
        if not damage:
            assert resource.extra_data["group_mailbox_watermark"] == stamp
        graph._get.assert_awaited_once_with(link)
        assert count == 3

    monkeypatch.syspath_prepend(str(Path(__file__).parents[2] / "workers/restore-worker"))
    files = load("group_file_export", "workers/restore-worker/file_export.py")
    task = files.FileFolderExportTask(folder_name="Group", items=rows, shard=None,
        source_container="files", dest_container="exports", missing_policy="skip",
        max_file_bytes=100000, path_max_len=255, sanitize_chars="", manifest=None)
    result = await task.run()
    assert {(container, path) for _, container, path in result.produced_members} == set(objects)
    rw = load("restore_group_posts", "workers/restore-worker/main.py")
    worker = rw.RestoreWorker.__new__(rw.RestoreWorker)
    items = {r.external_id: r for r in rows}
    with pytest.raises(ValueError, match="individual"):
        await worker._restore_group_thread_to_conversation(graph, group, items["tid"])
    await worker._restore_group_thread_to_conversation(graph, group, items["second"])
    graph.create_group_thread.assert_awaited_once()
    gid, topic, payload = graph.create_group_thread.await_args.args
    assert (gid, topic) == ("g", "Group subject")
    assert "a &lt; b" in payload["body"]["content"]
    assert "Some &lt;User&gt;" in payload["body"]["content"]
