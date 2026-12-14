"""Archive fileAttachment bytes live in backup-archive-<tenant>
(shared/archive_enrichment.py). EML/MBOX export searched only the email/mailbox
containers (restore-worker main.py v2 path) so every archive item with a file
attachment failed with AttachmentUnavailable. The shared attachment lookup in
mail_fetch must add the archive container for ARCHIVE_* rows, whatever the
caller passed as source_container."""
from __future__ import annotations

import email
import email.policy
import hashlib
import pathlib
import sys
import types

import pytest

_ROOT = pathlib.Path(__file__).resolve().parents[2]
_WORKER = _ROOT / "workers" / "restore-worker"
for _p in (str(_ROOT), str(_WORKER)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import mail_fetch  # noqa: E402

TENANT = "t1"
PDF = b"%PDF-1.4 archive attachment bytes"


class _Shard:
    kind = "azure_blob"
    blobs = {("backup-archive-t1", "t1/r/s/att_abc"): PDF}

    async def download_blob(self, container, path):
        return self.blobs.get((container, path))


class _Att:
    item_type = "ARCHIVE_ATTACHMENT"
    tenant_id = TENANT
    name = "doc.pdf"
    blob_path = "t1/r/s/att_abc"
    extra_data = {"attachment_kind": "#microsoft.graph.fileAttachment",
                  "content_type": "application/pdf"}


class _Item:
    item_type = "ARCHIVE_ITEM"
    tenant_id = TENANT
    external_id = "ARC-1"
    name = "archived"
    folder_path = "/Archive"
    blob_path = None
    attachment_blob_paths = []
    _mailbox_fallback_container = "backup-mailbox-t1"

    def __init__(self):
        self._email_attachment_items = [_Att()]


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    async def _fetch(item, shard, container):
        return {"subject": "ARCHIVED", "from": {"emailAddress": {"address": "a@x.com"}},
                "body": {"contentType": "text", "content": "body"}}
    monkeypatch.setattr(mail_fetch, "fetch_message", _fetch, raising=False)
    fake_az = types.ModuleType("shared.azure_storage")
    fake_az.azure_storage_manager = types.SimpleNamespace(
        get_shard_for_item=lambda att: _Shard(),
        get_container_name=lambda t, w: f"backup-{w}-{t}",
    )
    async def _as_is(item):   # shard routing's resource lookup: the fake shard ignores it
        return item
    fake_az.with_item_resource = _as_is
    monkeypatch.setitem(sys.modules, "shared.azure_storage", fake_az)


def _task(fmt):
    from mail_export import FolderExportTask
    return FolderExportTask(
        folder_name="Archive", items=[_Item()], shard=_Shard(),
        source_container="backup-email-t1",   # what main.py's EML/MBOX path passes
        dest_container="dst", dest_blob_prefix="job/Archive", split_bytes=10 ** 9,
        block_size=1024, fetch_batch_size=4, queue_maxsize=4, format=fmt,
        include_attachments=True, manifest=None,
    )


@pytest.mark.parametrize("fmt", ["EML", "MBOX"])
async def test_archive_file_attachment_bytes_in_export(fmt):
    item = _Item()
    _msg, eml = await _task(fmt)._build_eml_for_item(item)
    parts = [p for p in email.message_from_bytes(eml, policy=email.policy.default).walk()
             if not p.is_multipart() and p.get_content_disposition() == "attachment"]
    assert [p.get_filename() for p in parts] == ["doc.pdf"]
    assert hashlib.sha256(parts[0].get_payload(decode=True)).hexdigest() == hashlib.sha256(PDF).hexdigest()
