"""A restore job re-run after a worker restart (RabbitMQ redelivers the unacked message) must not
create again what the first run already created in Microsoft. Real tenant 2026-12-09: 1,050 contacts,
worker restarted at item 213, re-run from item 0 → 1,286 contacts in the folder (236 duplicates).

Contacts and events carry a restore-key extended property (job:item); a resumed run lists the target
and skips keys already there. Mail SEPARATE skips by internetMessageId. A normal run lists nothing."""
import asyncio
import importlib.util
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

_DIR = Path(__file__).parents[2] / "workers" / "restore-worker"
sys.path.insert(0, str(_DIR))
import contact_restore  # noqa: E402
import mail_restore  # noqa: E402
from shared import restore_passes  # noqa: E402
from shared.graph_batch import BatchResponse  # noqa: E402
from shared.graph_client import GraphClient  # noqa: E402

JOB = "job-1"


def _worker_module():
    name = "restore_worker_resume"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, _DIR / "main.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


@pytest.fixture(autouse=True)
def _unbind():
    yield
    restore_passes.bind_job(None, None)


def _marker(payload):
    return {p["id"]: p["value"] for p in payload.get("singleValueExtendedProperties") or []}.get(
        restore_passes.RESTORE_KEY_PROP)


# ── contacts ──

def _contacts(monkeypatch, done_keys):
    posted, listed = [], []

    class Batch:
        def __init__(self, g):
            pass

        async def batch(self, reqs):
            posted.extend(r.body for r in reqs)
            return {r.id: BatchResponse(r.id, 201, {}, {"id": "new"}) for r in reqs}
    monkeypatch.setattr(contact_restore, "BatchClient", Batch)

    class Graph:
        async def list_contact_folders(self, user_id, **k):
            return [{"id": "folder-1", "displayName": "Restored"}]

        async def list_restore_keys(self, path):
            listed.append(path)
            return set(done_keys)
        clean_contact_payload = staticmethod(GraphClient.clean_contact_payload)
    engine = contact_restore.ContactRestoreEngine(
        Graph(), SimpleNamespace(id="r"), mode=contact_restore.MODE_SEPARATE, graph_user_id="u",
        worker_id="t", separate_folder_root="Restored")
    items = [SimpleNamespace(id=str(i), external_id=f"c{i}", name=f"C{i}", folder_path="",
                             extra_data={"raw": {"displayName": f"C{i}"}}) for i in range(5)]
    return asyncio.run(engine.run(items)), posted, listed


def test_resumed_contact_run_posts_only_items_not_yet_in_the_folder(monkeypatch):
    restore_passes.bind_job(JOB, None, resumed=True)
    result, posted, listed = _contacts(monkeypatch, {f"{JOB}:0", f"{JOB}:1", "other-job:2"})
    assert listed == ["/users/u/contactFolders/folder-1/contacts"]
    assert [p["displayName"] for p in posted] == ["C2", "C3", "C4"]
    assert (result["created"], result["failed"]) == (5, 0)
    assert [_marker(p) for p in posted] == [f"{JOB}:2", f"{JOB}:3", f"{JOB}:4"]


def test_normal_contact_run_never_lists_the_folder_but_marks_each_create(monkeypatch):
    restore_passes.bind_job(JOB, None)
    result, posted, listed = _contacts(monkeypatch, {f"{JOB}:0"})
    assert listed == [] and len(posted) == 5 and result["created"] == 5
    assert _marker(posted[0]) == f"{JOB}:0"


# ── calendar ──

def _calendar(done_keys):
    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    rid, sid, tid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    resource = SimpleNamespace(id=rid, tenant_id=tid, type=SimpleNamespace(value="MAILBOX"),
                               external_id="user-1", extra_data={})
    items = [SimpleNamespace(id=uuid.uuid4(), snapshot_id=sid, item_type="CALENDAR_EVENT",
                             external_id=f"e{i}", name=f"E{i}", folder_path=None,
                             extra_data={"raw": {"subject": f"E{i}"}}) for i in range(3)]
    rows = {sid: SimpleNamespace(resource_id=rid), rid: resource, tid: SimpleNamespace(id=tid)}

    class Session:
        async def get(self, model, key):
            return rows.get(key)
    created, listed = [], []

    async def create(user, payload, **kw):
        created.append(payload)
        return {"id": "new"}

    async def list_keys(path):
        listed.append(path)
        return {f"{JOB}:{items[i].id}" for i in done_keys}
    graph = SimpleNamespace(GRAPH_URL="https://graph.microsoft.com/v1.0", create_calendar_event=create,
                            list_restore_keys=list_keys)

    async def gc(tenant):
        return graph
    worker.get_graph_client = gc
    result = asyncio.run(worker.restore_in_place(Session(), items, {}, {}))
    return result, created, listed, items


def test_resumed_calendar_run_creates_only_events_not_yet_in_the_calendar():
    restore_passes.bind_job(JOB, None, resumed=True)
    result, created, listed, items = _calendar([0])
    assert listed == ["/users/user-1/events"]
    assert [p["subject"] for p in created] == ["E1", "E2"]
    assert (result["restored_count"], result["failed_count"]) == (3, 0)
    assert [_marker(p) for p in created] == [f"{JOB}:{items[1].id}", f"{JOB}:{items[2].id}"]


def test_normal_calendar_run_never_lists_the_calendar_but_marks_each_create():
    restore_passes.bind_job(JOB, None)
    result, created, listed, items = _calendar([0])
    assert listed == [] and len(created) == 3 and result["restored_count"] == 3
    assert _marker(created[0]) == f"{JOB}:{items[0].id}"


# ── mail (SEPARATE) ──

def _mail(monkeypatch):
    async def raw(item, reader):
        return {"internetMessageId": f"<{item.external_id}@x>", "subject": item.external_id}
    monkeypatch.setattr(mail_restore, "load_mail_raw", raw)
    monkeypatch.setattr(mail_restore, "email_blob_reader", lambda *a, **k: None)
    created, listed = [], []

    async def create(user, folder, payload):
        created.append(payload["subject"])
        return "new-id"

    async def ok(*a, **k):
        return None

    async def ensure(user, tier, path):
        return "folder-1"

    async def list_imids(user, folder):
        listed.append(folder)
        return {"<m0@x>": "existing-0"}
    graph = SimpleNamespace(json_create_non_draft_message=create, patch_sender_extended_properties=ok,
                            patch_original_timestamps=ok, ensure_mail_folder_path=ensure,
                            list_folder_internet_message_ids=list_imids)
    engine = mail_restore.MailRestoreEngine(graph, SimpleNamespace(external_id="u", tenant_id="t"),
                                            mail_restore.MODE_SEPARATE, separate_folder_root="Restored")
    items = [SimpleNamespace(id=f"i{i}", external_id=f"m{i}", item_type="EMAIL", folder_path="/Inbox",
                             extra_data={}, tenant_id="t") for i in range(2)]
    return asyncio.run(engine.run(items)), created, listed


def test_resumed_separate_mail_run_skips_messages_already_in_the_folder(monkeypatch):
    restore_passes.bind_job(JOB, None, resumed=True)
    summary, created, listed = _mail(monkeypatch)
    assert listed == ["folder-1"] and created == ["m1"]
    assert (summary["created"], summary["failed"]) == (2, 0)


def test_normal_separate_mail_run_never_lists_the_folder(monkeypatch):
    restore_passes.bind_job(JOB, None)
    summary, created, listed = _mail(monkeypatch)
    assert listed == [] and created == ["m0", "m1"]


# ── re-run detection at intake ──

@pytest.mark.parametrize("status,resumed", [("RUNNING", True), ("QUEUED", False)])
def test_a_job_already_running_at_intake_is_a_resumed_run(monkeypatch, status, resumed):
    main = _worker_module()
    job = SimpleNamespace(status=main.JobStatus[status], progress_pct=0)

    class Session:
        async def get(self, model, key):
            return job

        async def commit(self):
            pass

        async def rollback(self):
            pass

    class Factory:
        async def __aenter__(self):
            return Session()

        async def __aexit__(self, *a):
            return False
    monkeypatch.setattr(main, "async_session_factory", Factory)
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id, worker.semaphore = "test", asyncio.Semaphore(1)

    async def noop(*a, **k):
        return None

    async def items(*a, **k):
        return [SimpleNamespace(item_type="USER_CONTACT")]
    seen = []

    async def handler(session, its, message, spec):
        seen.append(restore_passes.job_resumed())
        return {"restored_count": 1, "failed_count": 0}
    worker.update_job_status = worker.log_audit_event = noop
    worker.fetch_snapshot_items, worker.restore_in_place = items, handler
    asyncio.run(worker.process_restore_message({"jobId": str(uuid.uuid4()), "restoreType": "IN_PLACE"}))
    assert seen == [resumed]


def test_list_restore_keys_reads_the_marker_from_every_item():
    graph = GraphClient.__new__(GraphClient)
    calls = []

    async def get(url, params=None):
        calls.append((url, params))
        return {"value": [{"id": "a", "singleValueExtendedProperties": [
                               {"id": restore_passes.RESTORE_KEY_PROP, "value": "j:1"}]},
                          {"id": "b"}]}
    graph._get = get
    assert asyncio.run(graph.list_restore_keys("/users/u/events")) == {"j:1"}
    url, params = calls[0]
    assert url == f"{GraphClient.GRAPH_URL}/users/u/events"
    assert params["$expand"] == (
        f"singleValueExtendedProperties($filter=id eq '{restore_passes.RESTORE_KEY_PROP}')")
    assert params["$select"] == "id"
