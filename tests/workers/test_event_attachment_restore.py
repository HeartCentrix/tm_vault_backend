"""Read the event payload from the original storage backend and container."""
from __future__ import annotations

import asyncio
import importlib.util
import os
import uuid
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from shared import restore_passes

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

TENANT = "abcd1234-0000-0000-0000-000000000000"


def _c(workload):
    return f"backup-{workload}-{TENANT.replace('-', '')[:8]}"


@pytest.mark.parametrize("item_type,workload", [
    ("EVENT_ATTACHMENT", "mailbox"),   # USER_CALENDAR (_backup_user_content_parallel)
    ("EVENT_ATTACHMENT", "entra"),     # ENTRA_USER calendar (_backup_entra_resource)
    ("FILE_VERSION", "files"),
])
def test_event_restore_reads_attachment_bytes_from_the_container_backup_wrote(item_type, workload, monkeypatch):
    """Event restore read every attachment from "files"; the bytes were never there, so the
    restored event silently came back without its attachments."""
    main = _worker_module()

    class _Blobs:
        async def download_blob(self, container, path):
            return b"bytes" if (container, path) == (_c(workload), "p/att") else None

    monkeypatch.setattr(main.azure_storage_manager, "get_shard_for_item", lambda item: _Blobs())
    item = SimpleNamespace(item_type=item_type, blob_path="p/att", tenant_id=TENANT, resource_id="r")
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "t"
    assert asyncio.run(worker._download_blob_content(item)) == b"bytes"


_DIR = Path(__file__).parents[2] / "workers" / "restore-worker"
sys.path.insert(0, str(_DIR))


def _worker_module():
    name = "restore_worker_event_att"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, _DIR / "main.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


def _att(name, blob=True, kind="#microsoft.graph.fileAttachment"):
    return SimpleNamespace(id=uuid.uuid4(), external_id=f"ev1::{name}", name=name, item_type="EVENT_ATTACHMENT",
                           blob_path=f"b/{name}" if blob else None,
                           extra_data={"attachment_kind": kind, "content_type": "text/plain"})


def test_every_attachment_that_did_not_reach_the_event_is_a_named_failed_item():
    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    rid, sid, tid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    resource = SimpleNamespace(id=rid, tenant_id=tid, type=SimpleNamespace(value="MAILBOX"),
                               external_id="user-1", extra_data={})
    event = SimpleNamespace(id=uuid.uuid4(), snapshot_id=sid, item_type="CALENDAR_EVENT", external_id="ev1",
                            name="E", folder_path=None, extra_data={"raw": {"id": "ev1", "subject": "E"}})
    atts = [_att("ok.txt"), _att("empty.txt"), _att("unreadable.bin"), _att("refused.bin"),
            _att("boom.bin"), _att("mail.eml", blob=False, kind="#microsoft.graph.itemAttachment")]
    blobs = {"b/ok.txt": b"hi", "b/empty.txt": b"", "b/refused.bin": b"x", "b/boom.bin": b"y"}
    rows = {sid: SimpleNamespace(resource_id=rid), rid: resource, tid: SimpleNamespace(id=tid)}

    class Session:
        async def get(self, model, key):
            return rows.get(key)

        async def execute(self, stmt):
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: atts))

    async def download(item):
        return blobs.get(item.blob_path)
    worker._download_blob_content = download
    attached = []

    async def attach(user_id, event_id, name, content_bytes, **kw):
        if name == "boom.bin":
            raise RuntimeError("413 too large")
        if name == "refused.bin":
            return None   # graph_client maps 403/404 to None
        attached.append((name, content_bytes))
        return {"id": "a"}

    async def create(user, payload, **kw):
        return {"id": "new-ev"}
    graph = SimpleNamespace(GRAPH_URL="https://graph.microsoft.com/v1.0", create_calendar_event=create,
                            attach_file_to_event=attach)

    async def gc(tenant):
        return graph
    worker.get_graph_client = gc
    restore_passes.bind_job("job-1", None)
    try:
        result = asyncio.run(worker.restore_in_place(Session(), [event], {}, {}))
        failed = {f["name"]: f["reason"] for f in restore_passes.failed_items()}
    finally:
        restore_passes.bind_job(None, None)
    assert attached == [("ok.txt", b"hi"), ("empty.txt", b"")]
    assert (result["restored_count"], result["failed_count"]) == (1, 4)
    assert set(failed) == {"unreadable.bin", "refused.bin", "boom.bin", "mail.eml"}
    assert "could not be read" in failed["unreadable.bin"]
    assert "refused" in failed["refused.bin"]
    assert "413" in failed["boom.bin"]
    assert "itemAttachment" in failed["mail.eml"]


def test_a_link_attachment_comes_back_as_a_link_once_or_is_named_with_the_reason():
    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    kind = "#microsoft.graph.referenceAttachment"
    there, new, old, refused = [_att(n, blob=False, kind=kind) for n in ("there.docx", "new.docx", "old.docx", "refused.docx")]
    for row in (there, new, refused):
        row.extra_data.update(source_url=f"https://x/{row.name}", link={"providerType": "oneDriveBusiness"})
    event = SimpleNamespace(id=uuid.uuid4(), snapshot_id=uuid.uuid4(), external_id="ev1", name="E",
                            extra_data={"raw": {"id": "ev1"}})
    posted = []

    class Session:
        async def execute(self, stmt):
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: [there, new, old, refused]))

    class Graph:
        async def list_event_attachments(self, user_id, event_id):
            return [{"id": "x", "@odata.type": kind, "name": "there.docx"}]

        async def post_link_attachment(self, user_id, event_id, name, url, link=None, *, parent="messages"):
            if name == "refused.docx":
                raise RuntimeError("400 not allowed")
            posted.append((user_id, event_id, name, url, link, parent))
    restore_passes.bind_job("job-1", None)
    try:
        failures = asyncio.run(worker._replay_event_attachments(Session(), Graph(), "u", event, "new-ev", check_existing=True))
        failed = {f["name"]: f for f in restore_passes.failed_items()}
    finally:
        restore_passes.bind_job(None, None)
    assert posted == [("u", "new-ev", "new.docx", "https://x/new.docx", {"providerType": "oneDriveBusiness"}, "events")]
    assert failures == 2 and set(failed) == {"old.docx", "refused.docx"}
    assert "no address" in failed["old.docx"]["reason"]
    assert "400" in failed["refused.docx"]["reason"] and failed["refused.docx"]["link"] == "https://x/refused.docx"


def test_an_event_attachment_of_3_mb_or_more_goes_through_an_upload_session():
    """One POST takes an attachment under 3 MB; a larger one needs
    https://learn.microsoft.com/en-us/graph/api/attachment-createuploadsession (events supported,
    application permission Calendars.ReadWrite). It used to fail by name."""
    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    rid, sid, tid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    resource = SimpleNamespace(id=rid, tenant_id=tid, type=SimpleNamespace(value="MAILBOX"),
                               external_id="user-1", extra_data={})
    event = SimpleNamespace(id=uuid.uuid4(), snapshot_id=sid, item_type="CALENDAR_EVENT", external_id="ev1",
                            name="E", folder_path=None, extra_data={"raw": {"id": "ev1", "subject": "E"}})
    big = _att("plan.pdf")
    size = 3 * 1024 * 1024
    rows = {sid: SimpleNamespace(resource_id=rid), rid: resource, tid: SimpleNamespace(id=tid)}

    class Session:
        async def get(self, model, key):
            return rows.get(key)

        async def execute(self, stmt):
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: [big]))

    async def download(item):
        return b"p" * size
    worker._download_blob_content = download
    posted, sessions = [], []

    async def attach(**kw):
        posted.append(kw["name"])
        return {"id": "a"}

    async def upload_large(user_id, item_id, name, size, content_bytes, content_type=None, is_inline=False,
                           parent="messages"):
        sessions.append((user_id, parent, item_id, name, size, len(content_bytes)))

    async def create(user, payload, **kw):
        return {"id": "new-ev"}
    graph = SimpleNamespace(GRAPH_URL="https://graph.microsoft.com/v1.0", create_calendar_event=create,
                            attach_file_to_event=attach, upload_large_attachment=upload_large)

    async def gc(tenant):
        return graph
    worker.get_graph_client = gc
    restore_passes.bind_job("job-1", None)
    try:
        result = asyncio.run(worker.restore_in_place(Session(), [event], {}, {}))
    finally:
        restore_passes.bind_job(None, None)
    assert posted == [] and sessions == [("user-1", "events", "new-ev", "plan.pdf", size, size)]
    assert (result["restored_count"], result["failed_count"]) == (1, 0)


def test_resumed_event_checks_content_and_reports_a_missing_record():
    import base64
    from unittest.mock import AsyncMock, Mock

    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    files = [_att("image-a"), _att("image-b"), _att("image-c")]
    for row in files:
        row.name = "same.png"
        row.extra_data.update(is_inline=True, content_id="part")
    event = SimpleNamespace(id=uuid.uuid4(), snapshot_id=uuid.uuid4(), name="event",
                            extra_data={"raw": {"id": "ev1"}, "event_attachment_ids": [
                                "image-a", "image-b", "image-c", "missing"]})
    result = Mock()
    result.scalars.return_value.all.return_value = files
    session = SimpleNamespace(execute=AsyncMock(return_value=result))
    worker._download_blob_content = AsyncMock(side_effect=[b"right", b"wrong", b"right"])
    present = {"id": "prior", "name": "same.png", "isInline": True, "contentId": "part",
               "@odata.type": "#microsoft.graph.fileAttachment",
               "contentBytes": base64.b64encode(b"right").decode()}
    graph = SimpleNamespace(list_event_attachments=AsyncMock(return_value=[present]),
                            attach_file_to_event=AsyncMock(return_value={"id": "done"}))
    missing = asyncio.run(worker._replay_event_attachments(
        session, graph, "member", event, "restored", check_existing=True))
    assert missing == 1
    calls = graph.attach_file_to_event.await_args_list
    assert [c.kwargs["content_bytes"] for c in calls] == [b"wrong", b"right"]
    assert all(c.kwargs["content_id"] == "part" for c in calls)


def test_corrupted_event_file_is_not_returned(monkeypatch):
    import hashlib
    from unittest.mock import AsyncMock

    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    blob = SimpleNamespace(download_blob=AsyncMock(return_value=b"different"))
    monkeypatch.setattr(main.azure_storage_manager, "get_shard_for_item", lambda item: blob)
    item = _att("calendar.txt")
    item.tenant_id = TENANT
    item.content_checksum = hashlib.sha256(b"original").hexdigest()
    assert asyncio.run(worker._download_blob_content(item)) is None


def test_a_file_version_with_a_hash_in_its_name_is_put_back_under_that_name(monkeypatch):
    """The upload path was built from the raw name: 'a#b.docx' was sent as '/root:/a'."""
    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id, put = "t", []
    version = SimpleNamespace(id=uuid.uuid4(), snapshot_id=uuid.uuid4(), name="a#b.docx", external_id="v",
                              extra_data={"parent_item_id": "f", "version_id": "2.0"})

    class Session:
        async def execute(self, _):
            return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: None))

    class Graph:
        GRAPH_URL = "https://graph.microsoft.com/v1.0"

        async def _put(self, url, **_):
            put.append(url)

    async def content(_):
        return b"x"
    worker._download_blob_content = content
    for kind in ("ONEDRIVE", "SHAREPOINT_SITE"):
        asyncio.run(worker._restore_file_version(Session(), Graph(), SimpleNamespace(type=kind, external_id="r"), version))
    assert put == [f"https://graph.microsoft.com/v1.0/{owner}/r/drive/root:/a%23b_v2.0.docx:/content" for owner in ("users", "sites")]
