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


async def store_extra(store, snapshot_id):
    async with store.factory() as session:
        return dict((await session.get(models.Snapshot, snapshot_id)).extra_data or {})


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
        get_group_thread_posts=AsyncMock(return_value={"value": [post, second]}),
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
        snap.extra_data = {}   # the store's are chat snapshots
        await session.commit()
        worker = bw.BackupWorker.__new__(bw.BackupWorker)
        worker.worker_id = "test"
        count, size = await worker.backup_group_mailbox_content(group, SimpleNamespace(id=store.tenant), snap, graph)
        rows = list(await session.scalars(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == scope.snapshot_id)))
        resource = await session.get(models.Resource, store.resource)
        assert count == len(rows) == len(objects)
        assert size == sum(map(len, objects.values()))
        assert all(row.backend_id == store.backend for row in rows)
        # Group mail follows master (conflict sheet, block 1): PARTIAL and read again when it may answer next time;
        # named, and the run complete, when Microsoft refuses for good; a full run reads on from the watermark.
        stored = await store_extra(store, scope.snapshot_id)
        reason = stored.get(bw.SNAPSHOT_DEGRADED_REASON_KEY)
        if damage in ("thread", "post", "missing"):
            assert "1 thread(s) not read whole" in reason
            assert "group_mailbox_watermark" not in (resource.extra_data or {})
            return
        assert reason is None
        if damage == "denied":
            assert stored["group_post_attachments"]["refused"] == ["thread 'Group subject' (HTTP 403)"]
            assert resource.extra_data["group_mailbox_watermark"] == stamp
            return
        if damage == "full":
            # The thread is not newer than the watermark, but no run has its posts: they are caught up.
            assert {r.external_id for r in rows} == {"first", "second"}
            return
        assert resource.extra_data["group_mailbox_watermark"] == stamp
        graph.get_group_thread_posts.assert_awaited_once_with("g", "tid")
        assert count == 3

    monkeypatch.syspath_prepend(str(Path(__file__).parents[2] / "workers/restore-worker"))
    files = load("group_file_export", "workers/restore-worker/file_export.py")
    read = []

    async def stored(container, path, chunk_size):
        read.append((container, path))
        yield objects[container, path]
    task = files.FileFolderExportTask(folder_name="Group", items=rows, shard=SimpleNamespace(download_blob_stream=stored),
        source_container="files", dest_container="exports", missing_policy="skip",
        max_file_bytes=100000, path_max_len=255, sanitize_chars="", manifest=None)
    result = await task.run()
    delivered = []
    for _, member in result.produced_members:
        delivered.append(b"".join([chunk async for chunk in member()]))
    assert set(read) == set(objects) and sorted(delivered) == sorted(objects.values()) and not result.failed_items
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
