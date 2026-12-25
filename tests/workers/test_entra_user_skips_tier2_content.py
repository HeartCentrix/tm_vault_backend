"""ENTRA_USER re-read every contact and every calendar event (fresh blob each, attachments
re-downloaded) on every run, duplicating the user's Tier-2 USER_CONTACTS / USER_CALENDAR
backups. Recovery's contacts/calendar tabs read the Tier-2 child when it exists, so ENTRA_USER
skips that content when a protected Tier-2 child owns it."""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys
import uuid
from types import SimpleNamespace

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
_spec = importlib.util.spec_from_file_location("bw_entra_tier2", _REPO_ROOT / "workers" / "backup-worker" / "main.py")
_bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_entra_tier2"] = _bw
try:
    _spec.loader.exec_module(_bw)
except Exception as exc:  # pragma: no cover
    pytest.skip(f"backup-worker module failed to import: {exc}", allow_module_level=True)


class _Graph:
    def __init__(self):
        self.calls = []

    async def get_user_profile(self, uid):
        self.calls.append("profile")
        return {"id": uid, "displayName": "U"}

    async def get_user_contacts(self, uid):
        self.calls.append("contacts")
        return {"value": [{"id": "c1"}]}

    async def get_calendar_events_delta(self, uid, token=None):
        self.calls.append("calendar")
        return {"value": [{"id": "e1"}], "@odata.deltaLink": "d"}

    async def list_event_attachments(self, uid, event_id):
        assert (uid, event_id) == ("u1", "e1")
        self.calls.append("attachments")
        return []

    async def get_user_manager(self, uid):
        return None

    async def get_user_direct_reports(self, uid):
        return {"value": []}

    async def get_user_group_memberships(self, uid):
        return {"value": []}


def _run(monkeypatch, owned, upload_ok=lambda path: True, snapshot=None):
    async def owned_elsewhere(tenant, rtype, ext, snapshot, what):
        return rtype in owned and ext == f"u1:{owned[rtype]}"

    async def none(*a, **k):
        return None

    async def upload(container, path, *a, **k):
        return {"success": True} if upload_ok(path) else {"success": False, "error": "storage down"}

    persisted = []

    async def persist(session, items):
        persisted.extend(items)

    class _Sess:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *e):
            return False

        async def get(self, *a):
            return None

        async def scalar(self, *a):
            return True     # the run is not cancelled: it may move its cursor

    monkeypatch.setattr(_bw, "async_session_factory", _Sess)
    monkeypatch.setattr(_bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(_bw, "_persist_entra_snapshot_items", persist)
    monkeypatch.setattr(_bw.azure_storage_manager, "get_shard_for_resource", lambda *a: None)
    monkeypatch.setattr(_bw.azure_storage_manager, "get_container_name", lambda *a: "c")
    monkeypatch.setattr(_bw.azure_storage_manager, "build_blob_path", lambda *a: "/".join(a))
    stamped = {}

    async def stamp(sid, reason):
        stamped[sid] = reason
        return True

    worker = SimpleNamespace(worker_id="t", get_sla_policy=none, _note_gaps=none, _owned_elsewhere=owned_elsewhere,
                             update_resource_backup_info=none, _stamp_snapshot_degraded=stamp)
    worker._backup_event_attachments = _bw.BackupWorker._backup_event_attachments.__get__(worker)
    resource = SimpleNamespace(id=uuid.uuid4(), external_id="u1", display_name="U",
                               type=SimpleNamespace(value="ENTRA_USER"), extra_data={})
    graph = _Graph()
    snapshot = snapshot or SimpleNamespace(id=uuid.uuid4(), backend_id=None)
    asyncio.run(_bw.BackupWorker._backup_entra_resource(
        worker, resource, SimpleNamespace(id=uuid.uuid4()), snapshot,
        graph, uuid.uuid4()))
    return graph.calls, {i.item_type for i in persisted}


def test_protected_tier2_children_own_contacts_and_calendar(monkeypatch):
    calls, types = _run(monkeypatch, {"USER_CONTACTS": "contacts", "USER_CALENDAR": "calendar"})
    assert calls == ["profile"]
    assert types == {"USER_PROFILE"}


def test_without_tier2_owners_entra_user_still_backs_them_up(monkeypatch):
    calls, types = _run(monkeypatch, {})
    assert sorted(calls) == ["attachments", "calendar", "contacts", "profile"]
    assert types == {"USER_PROFILE", "USER_CONTACT", "CALENDAR_EVENT"}


def test_failed_entra_uploads_settle_partial_with_counts(monkeypatch):
    """Azure 32-user rehearsal: storage was down, every upload failed (78k 'Upload FAILED'), and
    all 32 ENTRA_USER snapshots settled COMPLETED. Lost items must degrade the snapshot."""
    snapshot = SimpleNamespace(id=uuid.uuid4(), backend_id=None, extra_data={})
    _run(monkeypatch, {}, upload_ok=lambda path: "USER_PROFILE" in path, snapshot=snapshot)
    assert snapshot.extra_data[_bw.SNAPSHOT_DEGRADED_REASON_KEY].startswith("2 of 3 Entra item(s)")


def test_entra_snapshot_with_every_upload_failed_fails(monkeypatch):
    with pytest.raises(RuntimeError, match="3 of 3 Entra item"):
        _run(monkeypatch, {}, upload_ok=lambda path: False,
             snapshot=SimpleNamespace(id=uuid.uuid4(), backend_id=None, extra_data={}))
