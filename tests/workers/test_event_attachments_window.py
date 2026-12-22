"""Calendar event attachments: a room/shared mailbox with thousands of attachment-bearing invites started
one task per event at once and wrote every row in one upsert at the end, so content reads queued behind
every listing and a pause lost the whole step (the shared-inbox mail stall of 2026-12-10, same shape).
Events go through a bounded window and each event's rows land as it finishes."""
import asyncio
import base64
import importlib.util
import os
import pathlib
import sys
from contextlib import asynccontextmanager
from types import SimpleNamespace

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

_PATH = pathlib.Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py"
_spec = importlib.util.spec_from_file_location("event_att_window_worker", _PATH)
_bw = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = _bw
_spec.loader.exec_module(_bw)


def test_event_attachments_are_saved_while_later_events_are_still_being_listed(monkeypatch):
    events = []

    async def upsert(session, rows):
        events.extend(("save", r["extra_data"]["parent_item_id"] if "extra_data" in r else r.get("metadata", {}).get("parent_item_id")) for r in rows)

    @asynccontextmanager
    async def session_factory():
        yield SimpleNamespace()

    async def upload(*a, **k):
        return {"success": True}

    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", upsert)
    monkeypatch.setattr(_bw, "async_session_factory", session_factory)
    monkeypatch.setattr(_bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(_bw.azure_storage_manager, "build_blob_path", lambda *parts: "/".join(map(str, parts)))

    async def list_event_attachments(mailbox, event_id):
        events.append(("list", event_id))
        await asyncio.sleep(0.001)
        return [{"id": "a", "name": "a", "@odata.type": "#microsoft.graph.fileAttachment", "size": 1,
                 "contentBytes": base64.b64encode(b"x").decode()}]

    graph = SimpleNamespace(list_event_attachments=list_event_attachments)
    evs = [{"id": f"e{i:03d}"} for i in range(200)]
    asyncio.run(_bw.BackupWorker._backup_event_attachments(
        SimpleNamespace(worker_id="t"), graph, SimpleNamespace(external_id="mbx", id="r"), SimpleNamespace(id="s"),
        SimpleNamespace(id="t"), "container", None, evs))
    saves = [e for e in events if e[0] == "save"]
    assert len(saves) == 200
    assert events.index(saves[0]) < events.index(("list", "e199")), "nothing saved until every event was listed"


def test_attachment_failures_settle_partial_and_refusals_are_recorded(monkeypatch):
    """F-K4: list, content and upload failures and task exceptions were only printed (COMPLETED)."""
    import httpx

    def http(status):
        req = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
        return httpx.HTTPStatusError(str(status), request=req, response=httpx.Response(status, request=req))

    async def upsert(session, rows):
        pass

    @asynccontextmanager
    async def session_factory():
        yield SimpleNamespace()

    async def upload(container, path, data, *a, **k):
        return {"success": b"bad-upload" not in data}

    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", upsert)
    monkeypatch.setattr(_bw, "async_session_factory", session_factory)
    monkeypatch.setattr(_bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(_bw.azure_storage_manager, "build_blob_path", lambda *parts: "/".join(map(str, parts)))

    def att(i):
        return {"id": f"a{i}", "name": "n", "@odata.type": "#microsoft.graph.fileAttachment", "size": 1}

    lists = {"list503": http(503), "list404": http(404), "content500": [att(1)], "content404": [att(2)],
             "upload": [{**att(3), "size": 10, "contentBytes": base64.b64encode(b"bad-upload").decode()}],
             "ok": [{**att(4), "size": 4, "contentBytes": base64.b64encode(b"fine").decode()}]}

    async def list_event_attachments(mailbox, event_id):
        assert mailbox == "user-1"
        if isinstance(lists[event_id], Exception):
            raise lists[event_id]
        return lists[event_id]

    async def content(mailbox, event_id, att_id):
        raise http(500 if event_id == "content500" else 404)

    stamped = []

    async def stamp(sid, reason):
        stamped.append(reason)

    worker = SimpleNamespace(worker_id="t", _stamp_snapshot_degraded=stamp)
    graph = SimpleNamespace(list_event_attachments=list_event_attachments, get_event_attachment_content=content)
    failed = set()
    count, _bytes = asyncio.run(_bw.BackupWorker._backup_event_attachments(
        worker, graph, SimpleNamespace(external_id="mbx", id="r"), SimpleNamespace(id="s"),
        SimpleNamespace(id="t"), "container", None, [{"id": e} for e in lists],
        user_id="user-1", failed_event_ids=failed))
    assert failed == {"list503", "content500", "upload", "list404", "content404"}
    assert len(stamped) == 1 and "5 calendar event(s)" in stamped[0]
    assert "HTTP 404 x2" in stamped[0]
    assert count == 1


def test_event_attachment_keys_are_bounded_and_nonfile_bytes_are_captured(monkeypatch):
    """Long Exchange ids stay in SQL. SeaweedFS sees a bounded object name."""
    from unittest.mock import AsyncMock
    event = "e" * 154
    captured, payloads = [], {}

    async def save(db, rows):
        captured.extend(rows)

    @asynccontextmanager
    async def session():
        yield object()

    async def upload(container, path, body, *args, **kwargs):
        payloads[path] = body
        return {"success": len(path.rsplit("/", 1)[-1].encode()) <= 255}

    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", save)
    monkeypatch.setattr(_bw, "async_session_factory", session)
    monkeypatch.setattr(_bw, "upload_blob_with_retry", upload)
    data = [
        {"id": "a"*178, "@odata.type":"#microsoft.graph.fileAttachment", "contentBytes":"YWJj", "name":"A"},
        {"id": "b"*178, "@odata.type":"#microsoft.graph.itemAttachment", "name":"mail"},
        {"id": "c"*178, "@odata.type":"#microsoft.graph.referenceAttachment", "name":"R", "size":576},
        {"id": "d"*178, "@odata.type":"#microsoft.graph.fileAttachment", "contentBytes":"", "name":"empty"},
    ]
    graph = SimpleNamespace(list_event_attachments=AsyncMock(return_value=data),
                            get_event_attachment_content=AsyncMock(return_value=b"mime"))
    worker = SimpleNamespace(worker_id="test", _stamp_snapshot_degraded=AsyncMock())
    count, size = asyncio.run(_bw.BackupWorker._backup_event_attachments(
        worker, graph, SimpleNamespace(external_id="u", id="r"), SimpleNamespace(id="s"),
        SimpleNamespace(id="t"), "mailbox", None, [{"id":event}]))
    assert (count, size) == (4, 7)
    assert {row["external_id"] for row in captured} == {event+"::"+a["id"] for a in data}
    link = next(row for row in captured if row["name"] == "R")   # its file belongs to a drive
    assert (link["blob_path"], link["content_checksum"], link["content_size"]) == (None, None, 576)
    assert {row["name"]:payloads[row["blob_path"]] for row in captured if row is not link} == {
        "A": b"abc", "mail.eml": b"mime", "empty": b""}
    worker._stamp_snapshot_degraded.assert_not_called()
    graph.get_event_attachment_content.assert_awaited_once_with("u", event, "b"*178)


def test_failed_event_index_cannot_be_treated_as_no_attachments(monkeypatch):
    from unittest.mock import AsyncMock

    worker = SimpleNamespace(worker_id="test", _stamp_snapshot_degraded=AsyncMock())
    requests = [
        {"id": "lost", "hasAttachments": False, "attachments": [{"id": "file"}]},
        {"id": "short", "attachments@odata.count": 2},
        {"id": "more", "attachments": [], "attachments@odata.nextLink": "next"},
        {"id": "flag", "hasAttachments": True},
        {"id": "empty", "hasAttachments": False},
    ]
    graph = SimpleNamespace(list_event_attachments=AsyncMock(return_value=[]))
    failed = set()
    count, size = asyncio.run(_bw.BackupWorker._backup_event_attachments(
        worker, graph, SimpleNamespace(external_id="u", id="r"), SimpleNamespace(id="s"),
        SimpleNamespace(id="t"), "mailbox", None, requests, failed_event_ids=failed))
    assert (count, size) == (0, 0)
    assert failed == {"lost", "short", "more", "flag"}
    worker._stamp_snapshot_degraded.assert_awaited_once()


def test_event_size_is_not_the_payload_size_and_disagreeing_routes_hold_the_point(monkeypatch):
    from unittest.mock import AsyncMock

    @asynccontextmanager
    async def db():
        yield object()

    data = bytes(range(69))
    listing = [{"@odata.type": "#microsoft.graph.fileAttachment", "size": 346, "id": "png",
                "name": "pixel.png", "contentBytes": base64.b64encode(data).decode(),
                "isInline": True, "contentId": "unlinked"}]

    async def fetch(_, eid, key):
        return data if eid == "verified" else data[::-1]

    graph = SimpleNamespace(list_event_attachments=AsyncMock(return_value=listing), get_event_attachment_content=fetch)
    save, upload = AsyncMock(), AsyncMock(return_value={"success": True})
    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", save)
    monkeypatch.setattr(_bw, "async_session_factory", db)
    monkeypatch.setattr(_bw, "upload_blob_with_retry", upload)
    worker = SimpleNamespace(worker_id="test", _stamp_snapshot_degraded=AsyncMock())
    failed = set()
    events = [{"id": i, "hasAttachments": False, "attachments": [{"id": "png"}]} for i in ("verified", "split")]
    assert asyncio.run(_bw.BackupWorker._backup_event_attachments(
        worker, graph, SimpleNamespace(external_id="u", id="r"), SimpleNamespace(id="s"),
        SimpleNamespace(id="t"), "mailbox", None, events, failed_event_ids=failed)) == (1, 69)
    assert failed == {"split"}
    assert upload.await_count == save.await_count == 1
    [row] = save.await_args.args[1]
    assert row["external_id"] == "verified::png" and row["content_size"] == len(data)
    assert row["extra_data"]["content_id"] == "unlinked" and row["extra_data"]["is_inline"]
