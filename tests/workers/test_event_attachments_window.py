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
