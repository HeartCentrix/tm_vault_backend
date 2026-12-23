"""Folder downloads must expand the live tree at the chosen recovery point."""
import hashlib
import io
from types import SimpleNamespace
import zipfile

import pytest
from sqlalchemy import text

from shared import models
from tests.integration.test_mail_overlay_postgres import db, _load  # noqa: F401

pytestmark = pytest.mark.integration


class Store:
    kind = "seaweedfs"

    def __init__(self):
        self.data = bytearray()

    async def download_blob_stream(self, container, path, chunk_size):
        yield path.encode()

    async def upload_blob_stream(self, container, path, byte_stream, total_size, **kwargs):
        async for block in byte_stream:
            self.data.extend(block)
        return {"success": True}


async def archive(rows, sid, left_out=0):
    from file_export import FileExportOrchestrator
    store = Store()
    # The destination is on a different backend. Reading through it would
    # return different content for exactly the same object path.
    source = Store()

    async def wrong_backend(*args, **kwargs):
        yield b"wrong"

    store.download_blob_stream = wrong_backend
    manager = SimpleNamespace(get_default_shard=lambda: store, get_shard_by_index=lambda i: store,
                              get_shard_for_item=lambda item: source if item.resource_id else None)
    result = await FileExportOrchestrator(
        job_id="folder", snapshot_ids=[str(sid)], items=rows, shard_manager=manager,
        source_container="files", dest_container="exports", parallelism=2, block_size=65536,
        fetch_batch_size=1, export_format="ZIP", missing_policy="fail", max_file_bytes=65536,
        path_max_len=260, sanitize_chars=":", preserve_tree=True,
        checkpoint={"completed_folders": ["HR_20%/2025"]},
    ).run()
    assert result["output_mode"] == "zip" and result["failed_count"] == left_out
    with zipfile.ZipFile(io.BytesIO(store.data)) as z:
        paths = [path for path in z.namelist() if path != "_MANIFEST.json"]
        assert len(paths) == len(set(paths)) == len(rows) - left_out
        assert [i["error"] for i in result["manifest"]["items"] if i["status"] == "failed"] == ["stored size/fingerprint mismatch"] * left_out
        return {path: z.read(path) for path in paths}


@pytest.mark.parametrize("kind,stamped", [("ONEDRIVE_FILE", False), ("FILE", False),
                                           ("SHAREPOINT_FILE", False), ("EMAIL", False), ("EMAIL", True)])
async def test_expand_latest_before_matching_folder_and_exclusions(db, kind, stamped, monkeypatch):
    import shared.database
    monkeypatch.setattr(shared.database, "async_session_factory", db.factory)
    mod = _load("folder_download_worker", "workers/restore-worker/main.py")
    worker = mod.RestoreWorker.__new__(mod.RestoreWorker)
    worker.worker_id = "test"
    resource = await db.resource(models.ResourceType.USER_MAIL if kind == "EMAIL"
                                 else models.ResourceType.SHAREPOINT_SITE if kind == "SHAREPOINT_FILE"
                                 else models.ResourceType.USER_ONEDRIVE)
    old, _ = await db.snapshot(resource, models.SnapshotStatus.COMPLETED, inventory_stamp=1 if stamped else None)
    folder = "/HR_20%"
    for name in ("moved", "deleted", "keep", "exclude", "edit"):
        await db.item(old, name, kind, folder=folder, blob="old-" + name)
    await db.item(old, "nested", kind, folder=folder + "/2025", blob="nested")
    await db.item(old, "other", kind, folder="/Elsewhere", blob="other")
    await db.item(old, "wildcard", kind, folder="/HRX20250/2025", blob="wildcard")
    new, _ = await db.snapshot(resource, models.SnapshotStatus.COMPLETED)
    await db.item(new, "moved", kind, folder="/Elsewhere", blob="new-moved")
    await db.item(new, "edit", kind, folder=folder, blob="new-edit")
    await db.item(new, "deleted", kind, folder=None)
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshot_items SET is_deleted=true WHERE snapshot_id=:s "
                                   "AND external_id='deleted'"), {"s": new})
        await session.execute(text("UPDATE snapshot_items SET content_size=length(blob_path) "
                                   "WHERE blob_path IS NOT NULL"))
        ids = dict((await session.execute(text(
            "SELECT external_id, id::text FROM snapshot_items WHERE snapshot_id=:s"), {"s": old})).all())
    expected = {"edit", "keep", "nested", "other"}
    selection = dict(snapshot_ids=[str(new)], item_ids=[ids["other"]],
                     folder_paths=[folder + "/", folder + "/2025"], excluded_item_ids=[ids["exclude"]])
    async with db.factory() as session:
        rows = await worker.fetch_snapshot_items(session, **selection)
        count = await worker.count_snapshot_items(session, **selection)
    streamed = [r async for batch in worker.stream_snapshot_items_by_group(db.factory, batch_size=1, **selection)
                for r in batch]
    assert sorted(r.external_id for r in rows) == sorted(expected)
    assert sorted(r.external_id for r in streamed) == sorted(expected)
    assert count == len(expected)
    if kind != "EMAIL":
        assert await archive(rows, new) == {
            "HR_20%/edit": b"new-edit", "HR_20%/keep": b"old-keep",
            "HR_20%/2025/nested": b"nested", "Elsewhere/other": b"other",
        }
    async with db.factory() as session:
        original = await worker.fetch_snapshot_items(session, [str(old)], [], folder_paths=[folder])
        assert {r.external_id for r in original} == {"moved", "deleted", "edit", "keep", "exclude", "nested"}
        assert not await worker.fetch_snapshot_items(session, [str(new)], [], folder_paths=["   "])
        single = await worker.fetch_snapshot_items(session, [str(new)], [], folder_paths=[folder + "/2025"])
    if kind != "EMAIL":
        assert await archive(single, new) == {"HR_20%/2025/nested": b"nested"}
        single[0].content_checksum = hashlib.sha256(b"broken").hexdigest()
        assert await archive(single, new, left_out=1) == {}   # not what was stored: named, never delivered
        single[0].blob_path = None
        single[0].extra_data = {"raw": {"name": "metadata"}}
        with pytest.raises(RuntimeError, match="not_yet_backed_up"):
            await archive(single, new)
