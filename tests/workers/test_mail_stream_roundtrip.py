"""Synthetic Graph rows through the restore worker and independent MIME readers."""
import asyncio
import io
import json
import mailbox
import pathlib
import sys
import zipfile
from email import policy
from email.parser import BytesParser
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "workers/restore-worker"))
from mail_export import MailExportOrchestrator


class Store:
    kind = "multipart"

    def __init__(self):
        self.reads = 0
        self.started_at = None
        self.data = bytearray()

    async def download_blob_stream(self, container, path):
        self.reads += 1
        if container == "primary":
            if path == "partial":
                yield b"discard me"
                raise OSError("interrupted")
            return
        if path != "missing":
            yield b"data-" + path.encode()

    async def upload_blob_stream(self, container, path, stream, *args, **kwargs):
        async for part in stream:
            if self.started_at is None:
                self.started_at = self.reads
            self.data.extend(part)
        return {"success": True}


def row(i, attachment=None):
    return SimpleNamespace(
        name="Mail", folder_path="Inbox", external_id=f"id-{i}", blob_path=None,
        attachment_blob_paths=[attachment] if attachment else [],
        extra_data={"raw": {
            "subject": f"Zürich {i}", "internetMessageId": f"<{i}@example.org>",
            "from": {"emailAddress": {"address": "sender@example.org"}},
            "sentDateTime": "2024-03-04T10:30:00+05:30",
            "body": {"contentType": "text", "content": "From one\n>From two\nmessage " + str(i)},
        }},
    )


def export(store, items, fmt, split=100000, checkpoint=None):
    orch = MailExportOrchestrator(
        job_id="job", snapshot_ids=["test"], items=items, shard=store,
        source_container=["primary", "fallback"], dest_container="dst",
        parallelism=2, split_bytes=split, block_size=256, fetch_batch_size=2,
        queue_maxsize=2, format=fmt, include_attachments=True,
        checkpoint=checkpoint,
    )
    result = asyncio.run(orch.run())
    archive = zipfile.ZipFile(io.BytesIO(store.data))
    manifest = json.loads(archive.read("_MANIFEST.json"))
    assert manifest == result["manifest"]
    return result, {name: archive.read(name) for name in archive.namelist() if name != "_MANIFEST.json"}


def test_mail_whose_attachments_the_backup_never_had_completes_and_is_counted():
    store, gap = Store(), row(1)
    gap.extra_data["attachments_skipped"] = "mime_refused_403"
    never_read = SimpleNamespace(item_type="EMAIL_ATTACHMENT", name="photo.jpg", blob_path=None, extra_data={"attachment_kind": "fileattachment"})
    unread = row(2)
    unread._email_attachment_items = [never_read]
    result, files = export(store, [row(0), gap, unread], "EML")
    assert (result["status"], result["exported_count"], result["failed_count"], len(files)) == ("COMPLETED", 3, 0, 3)
    assert result["messages_with_skipped_attachments"] == 2
    assert [i.get("note") for i in result["manifest"]["items"]] == [None, "attachments_skipped_at_backup", "attachments_skipped_at_backup"]


def parse(files, fmt, tmp_path):
    if fmt == "EML":
        return [BytesParser(policy=policy.default).parsebytes(data) for data in files.values()]
    messages = []
    for i, data in enumerate(files.values()):
        path = tmp_path / f"{i}.mbox"
        path.write_bytes(data)
        box = mailbox.mbox(path, create=False)
        try:
            messages.extend(BytesParser(policy=policy.default).parsebytes(box.get_bytes(key)) for key in box.keys())
        finally:
            box.close()
    return messages


def test_mbox_exact_rollovers_have_no_empty_or_duplicate_parts(tmp_path):
    result, files = export(Store(), [row(i) for i in range(3)], "MBOX", split=1)
    assert list(files) == ["Inbox.mbox", "Inbox.02.mbox", "Inbox.03.mbox"]
    for data in files.values():
        assert data.startswith(b"From sender@example.org Mon Mar 04 05:00:00 2024\n")
        assert b"\n>From one\r\n>>From two" in data
    assert [m["Subject"] for m in parse(files, "MBOX", tmp_path)] == [f"Zürich {i}" for i in range(3)]
    assert result["exported_count"] == 3


@pytest.mark.parametrize("fmt", ["EML", "MBOX"])
def test_attachment_fallback_streams_before_last_batch_and_replays_stale_checkpoint(fmt, tmp_path):
    store = Store()
    rows = [row(i, f"file{i}") for i in range(12)]
    result, files = export(store, rows, fmt, checkpoint={"completed_folders": ["Inbox"], "produced_blobs": {}})
    assert result["exported_count"] == 12 and result["failed_count"] == 0
    assert 0 < store.started_at < store.reads
    messages = parse(files, fmt, tmp_path)
    assert [m["Message-ID"] for m in messages] == [f"<{i}@example.org>" for i in range(12)]
    for i, message in enumerate(messages):
        attachment, = message.iter_attachments()
        assert attachment.get_payload(decode=True) == f"data-file{i}".encode()


@pytest.mark.parametrize("fmt", ["EML", "MBOX"])
def test_missing_and_interrupted_attachments_do_not_publish_damaged_messages(fmt, tmp_path):
    result, files = export(Store(), [row(1, "missing"), row(2, "partial"), row(3)], fmt)
    assert result["status"] == "COMPLETED_WITH_ERRORS"
    assert (result["exported_count"], result["failed_count"]) == (1, 2)
    assert [m["Subject"] for m in parse(files, fmt, tmp_path)] == ["Zürich 3"]
    assert [r["status"] for r in result["manifest"]["items"]] == ["failed", "failed", "success"]


def test_no_blank_mbox_when_every_message_failed():
    result, files = export(Store(), [row(1, "missing")], "MBOX")
    assert result["failed_count"] == 1
    assert files == {}


@pytest.mark.parametrize("fmt", ["EML", "MBOX"])
def test_rich_attachment_receipt_and_legacy_path_deduplication(fmt, monkeypatch, tmp_path):
    import hashlib
    from shared.azure_storage import azure_storage_manager
    from shared import azure_storage

    async def identity(item):
        return item

    store = Store()
    monkeypatch.setattr(azure_storage, "with_item_resource", identity)
    monkeypatch.setattr(azure_storage_manager, "get_shard_for_item", lambda att: store)
    items = []
    for i, content in enumerate([b"data-a", b"damage"]):
        item = row(i, "a")
        item._email_attachment_items = [SimpleNamespace(
            name="a.pdf", blob_path="a", content_size=len(content),
            content_checksum=hashlib.sha256(content).hexdigest(),
            extra_data={"attachment_kind": "fileAttachment", "content_type": "application/pdf"},
        )]
        items.append(item)
    result, files = export(store, items, fmt)
    assert result["exported_count"] == result["failed_count"] == 1
    good, = parse(files, fmt, tmp_path)
    assert good["Message-ID"] == "<0@example.org>"
    attachment, = good.iter_attachments()
    assert attachment.get_filename() == "a.pdf"
    assert attachment.get_payload(decode=True) == b"data-a"


def test_unresolved_file_keeps_body_and_reports_gap(tmp_path):
    item = row(0)
    item._email_attachment_items = [SimpleNamespace(name="missing", extra_data={}, blob_path=None)]
    result, files = export(Store(), [item], "EML")
    # the backup never had its bytes: said, and no failure of the export
    assert result["exported_count"] == result["messages_with_skipped_attachments"] == 1 and result["failed_count"] == 0
    assert result["manifest"]["items"][0]["note"] == "attachments_skipped_at_backup"
    message, = parse(files, "EML", tmp_path)
    assert "message 0" in message.get_content()


@pytest.mark.parametrize("fmt", ["EML", "MBOX"])
def test_large_attachment_batches_release_spools_and_bound_memory(fmt, monkeypatch):
    import tempfile
    import tracemalloc

    created = []
    original = tempfile.SpooledTemporaryFile

    def track(**kwargs):
        spool = original(**kwargs)
        created.append(spool)
        return spool

    monkeypatch.setattr(tempfile, "SpooledTemporaryFile", track)

    class CountingStore:
        kind = "multipart"
        total = 0

        async def download_blob_stream(self, container, key):
            for _ in range(32):
                yield bytes(64 * 1024)

        async def upload_blob_stream(self, container, key, stream, *args, **kwargs):
            async for chunk in stream:
                self.total += len(chunk)
            return {"success": True}

    store = CountingStore()
    orch = MailExportOrchestrator(
        job_id="synthetic", snapshot_ids=[], items=[row(i, "att") for i in range(8)],
        shard=store, source_container="source", dest_container="dst",
        parallelism=2, split_bytes=100 * 1024**2, block_size=64 * 1024,
        fetch_batch_size=2, queue_maxsize=2, format=fmt, include_attachments=True,
    )
    tracemalloc.start()
    try:
        result = asyncio.run(orch.run())
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert result["exported_count"] == 8 and result["failed_count"] == 0
    assert store.total > 20 * 1024**2
    print(f"{fmt} archive size {store.total}, peak traced bytes {peak}")
    assert peak < 8 * 1024**2
    assert created and all(spool.closed for spool in created)
