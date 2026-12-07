"""fresh-1 2026-12-06: an Entra user restore failed its USER_PROFILE row ("Unknown item type"); the
profile handler only knew ENTRA_USER_PROFILE, and it PATCHed every field, sending null for the ones
the backup never captured (givenName, jobTitle, ...), which clears them on the live user."""
import asyncio
import importlib.util
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

_DIR = Path(__file__).parents[2] / "workers" / "restore-worker"


def _worker_module():
    name = "restore_worker_entra_profile"
    if name not in sys.modules:
        sys.path.insert(0, str(_DIR))
        spec = importlib.util.spec_from_file_location(name, _DIR / "main.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


def test_user_profile_restore_patches_only_the_captured_fields():
    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    rid, sid, tid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    resource = SimpleNamespace(id=rid, tenant_id=tid, type=SimpleNamespace(value="ENTRA_USER"),
                               external_id="user-1", extra_data={})
    item = SimpleNamespace(id=uuid.uuid4(), snapshot_id=sid, item_type="USER_PROFILE", external_id="user-1",
                           name="User 1", folder_path=None,
                           extra_data={"raw": {"id": "user-1", "displayName": "User One", "mail": "u@x"}})
    rows = {sid: SimpleNamespace(resource_id=rid), rid: resource, tid: SimpleNamespace(id=tid)}

    class Session:
        async def get(self, model, key):
            return rows.get(key)
    patched = []

    class Graph:
        GRAPH_URL = "https://graph.microsoft.com/v1.0"

        async def _patch(self, url, payload):
            patched.append((url, payload))
            return {}

    async def graph_client(tenant):
        return Graph()
    worker.get_graph_client = graph_client
    result = asyncio.run(worker.restore_in_place(Session(), [item], {}, {}))
    assert (result["restored_count"], result["failed_count"]) == (1, 0)
    assert patched == [("https://graph.microsoft.com/v1.0/users/user-1", {"displayName": "User One"})]


def test_selected_activated_directory_role_is_reported_as_download_only(monkeypatch):
    main = _worker_module()
    monkeypatch.setattr(main.settings, "ENTRA_RESTORE_V2_ENABLED", True)
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    rid, sid, tid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    item = SimpleNamespace(id=uuid.uuid4(), snapshot_id=sid, item_type="ENTRA_DIR_ROLE", external_id="active",
                           extra_data={"raw": {"id": "active", "roleTemplateId": "template"}})
    resource = SimpleNamespace(id=rid, tenant_id=tid, type=SimpleNamespace(value="ENTRA_DIRECTORY"),
                               external_id="tenant", extra_data={})
    rows = {sid: SimpleNamespace(resource_id=rid), rid: resource, tid: SimpleNamespace(id=tid)}

    class Session:
        async def get(self, model, key):
            return rows.get(key)

    async def graph_client(tenant):
        return SimpleNamespace()  # No Graph methods. The item must stay out of the mutation plan.

    worker.get_graph_client = graph_client
    result = asyncio.run(worker.restore_in_place(Session(), [item], {}, {"entraSections": ["roles"]}))
    assert (result["restored_count"], result["failed_count"]) == (0, 1)
    assert result["manual_actions"] == ["1 selected Entra item(s) are download-only. Export them as JSON."]
