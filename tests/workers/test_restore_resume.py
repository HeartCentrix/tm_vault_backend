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

        async def list_restore_key_ids(self, path):
            listed.append(path)
            return {key: f"contact-{key}" for key in done_keys}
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
        return {f"{JOB}:{items[i].id}": f"event-{i}" for i in done_keys}
    graph = SimpleNamespace(GRAPH_URL="https://graph.microsoft.com/v1.0", create_calendar_event=create,
                            list_restore_key_ids=list_keys)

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

def _mail(monkeypatch, new_id="new-id"):
    async def raw(item, reader):
        return {"internetMessageId": f"<{item.external_id}@x>", "subject": item.external_id}
    monkeypatch.setattr(mail_restore, "load_mail_raw", raw)
    monkeypatch.setattr(mail_restore, "email_blob_reader", lambda *a, **k: None)
    created, listed = [], []

    async def create(user, folder, payload):
        created.append(payload["subject"])
        return new_id

    async def ok(*a, **k):
        return None

    async def ensure(user, tier, path):
        return "folder-1"

    async def in_folder(user, folder):
        listed.append(folder)
        yield {"id": "existing-0", "internetMessageId": "<m0@x>", "restoreKey": None}
    graph = SimpleNamespace(json_create_non_draft_message=create, patch_sender_extended_properties=ok,
                            patch_original_timestamps=ok, ensure_mail_folder_path=ensure,
                            iter_restored_messages=in_folder)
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
    job = SimpleNamespace(status=main.JobStatus[status], progress_pct=0, created_at=None)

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


@pytest.mark.parametrize("status", ["COMPLETED", "PARTIAL", "FAILED", "CANCELLED", "CANCELLING"])
def test_a_redelivered_message_for_a_finished_job_is_left_alone(monkeypatch, status):
    """Worker died after saving COMPLETED but before the ack: RabbitMQ redelivers. Re-running it as a
    fresh (non-resumed) job would create every item a second time in the user's mailbox/drive."""
    main = _worker_module()
    job = SimpleNamespace(status=main.JobStatus[status], progress_pct=100, created_at=None)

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
    calls = []

    async def record(*a, **k):
        calls.append(a)

    async def items(*a, **k):
        calls.append("fetch")
        return [SimpleNamespace(item_type="USER_CONTACT")]
    worker.update_job_status = worker.log_audit_event = worker.restore_in_place = record
    worker.fetch_snapshot_items = items
    asyncio.run(worker.process_restore_message({"jobId": str(uuid.uuid4()), "restoreType": "IN_PLACE"}))
    assert calls == [] and job.status == main.JobStatus[status]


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


# ── OneDrive (SEPARATE: conflictBehavior=rename made "name 1.ext" copies on a re-run) ──

def _onedrive(monkeypatch, at_target):
    import onedrive_restore
    uploads, listed = [], []

    class Graph:
        async def list_drive_folder_files(self, drive_id, folder):
            listed.append((drive_id, folder))
            return dict(at_target)

        async def upload_small_file_to_drive(self, drive_id, drive_path, body, conflict_behavior):
            uploads.append(drive_path)
            return {"id": "new", "name": drive_path.rsplit("/", 1)[-1]}
    engine = onedrive_restore.OneDriveRestoreEngine(
        Graph(), SimpleNamespace(id="r"), "drive-1", "t", onedrive_restore.Mode.SEPARATE_FOLDER,
        separate_folder_root="Restored")

    async def blob(item):
        return b"x" * item.content_size
    monkeypatch.setattr(engine, "_read_blob_bytes", blob)
    items = [SimpleNamespace(id=f"i{n}", external_id=f"f{n}", name=f"{n}.txt", folder_path="/drive/root:/Docs",
                             content_size=5, extra_data={"quickxor": "Q"}) for n in "abcd"]
    return asyncio.run(engine.run(items)), uploads, listed


def _at(size, qxh="Q", name="a.txt"):
    return {name.lower(): {"name": name, "size": size, "file": {"hashes": {"quickXorHash": qxh}}}}


def test_resumed_separate_onedrive_run_uploads_only_files_not_yet_at_their_path(monkeypatch):
    restore_passes.bind_job(JOB, None, resumed=True)
    at = {**_at(5, name="A.TXT"), **_at(4, name="b.txt"), **_at(5, qxh="other", name="c.txt")}
    summary, uploads, listed = _onedrive(monkeypatch, at)
    assert uploads == ["Restored/Docs/b.txt", "Restored/Docs/c.txt", "Restored/Docs/d.txt"]  # size / hash differ
    assert listed == [("drive-1", "Restored/Docs")]                       # one listing per folder
    assert (summary["created"], summary["failed"], summary["renamed"]) == (4, 0, 0)


def test_normal_onedrive_run_never_lists_the_target_folder(monkeypatch):
    restore_passes.bind_job(JOB, None)
    summary, uploads, listed = _onedrive(monkeypatch, _at(5))
    assert listed == [] and len(uploads) == 4


class _Drive:
    """A drive that, like OneDrive, keeps the name of an upload session that was never finished: it is not listed, but an
    upload that asks for "rename" gets "name 1.ext" (real tenant, 2026-12-23)."""
    def __init__(self, files=(), unfinished=()):
        self.files, self.unfinished, self.dated, self.asked = dict(files), set(unfinished), {}, []

    async def list_drive_folder_files(self, drive_id, folder, name=None):
        return {path.rsplit("/", 1)[1].lower(): f for path, f in self.files.items()
                if path.rsplit("/", 1)[0] == folder and name in (None, path.rsplit("/", 1)[1])}

    async def _put(self, drive_path, body, conflict_behavior):
        path = drive_path
        if conflict_behavior == "rename" and (path in self.files or path in self.unfinished):
            path = path.replace(".", " 1.")
        self.files[path] = {"id": path, "name": path.rsplit("/", 1)[1], "size": len(body), "file": {},
                            "fileSystemInfo": {"createdDateTime": "2026-12-24T09:00:00Z", "lastModifiedDateTime": "2026-12-24T09:00:00Z"}}
        return self.files[path]

    async def upload_small_file_to_drive(self, drive_id, drive_path, body, conflict_behavior):
        self.asked.append(conflict_behavior)
        return await self._put(drive_path, body, conflict_behavior)

    async def upload_large_file_to_drive(self, drive_id, drive_path, body, total_size, chunk_size, conflict_behavior, file_system_info=None):
        self.asked.append(conflict_behavior)
        file = await self._put(drive_path, body, conflict_behavior)
        file["fileSystemInfo"].update(file_system_info or {})
        return file

    async def patch_drive_item_file_system_info(self, drive_id, drive_item_id, created_iso=None, modified_iso=None):
        self.dated[drive_item_id] = (created_iso, modified_iso)


def _drive_run(monkeypatch, drive, sizes, resumed=True, root="Restored", first=None):
    import onedrive_restore
    restore_passes.bind_job(JOB, None, resumed=resumed)
    engine = onedrive_restore.OneDriveRestoreEngine(
        drive, SimpleNamespace(id="r"), "drive-1", "t", onedrive_restore.Mode.SEPARATE_FOLDER, separate_folder_root=root)

    async def blob(item):
        return b"x" * item.content_size
    monkeypatch.setattr(engine, "_read_blob_bytes", blob)
    sizes = [(n, s) for n, both in sizes.items() for s in (both if isinstance(both, tuple) else (both,))]
    items = [SimpleNamespace(id=f"{name}/{size}", external_id=name, name=name, folder_path="/drive/root:/Docs", content_size=size,
                             extra_data={"raw": {"fileSystemInfo": {"createdDateTime": "2020-01-02T03:04:05Z",
                                                                    "lastModifiedDateTime": "2021-02-03T04:05:06Z"}}})
             for name, size in sizes]

    async def go():
        if first:
            await first(engine)
        return await engine.run(items)
    return asyncio.run(go())


def test_a_big_file_interrupted_in_the_middle_keeps_its_name_after_the_resume(monkeypatch):
    drive = _Drive(unfinished={"Restored/Docs/big.zip"})
    summary = _drive_run(monkeypatch, drive, {"big.zip": 5 * 1024 * 1024})
    assert list(drive.files) == ["Restored/Docs/big.zip"]
    assert (summary["created"], summary["renamed"], summary["failed"]) == (1, 0, 0)


def test_a_resumed_big_file_never_replaces_another_file_at_its_path(monkeypatch):
    drive = _Drive(files={"Restored/Docs/big.zip": {"id": "theirs", "name": "big.zip", "size": 7, "file": {}}})
    summary = _drive_run(monkeypatch, drive, {"big.zip": 5 * 1024 * 1024})
    assert drive.files["Restored/Docs/big.zip"]["id"] == "theirs" and "Restored/Docs/big 1.zip" in drive.files
    assert (summary["renamed"], summary["failed"]) == (1, 0)


BIG = 5 * 1024 * 1024


def test_two_backed_up_files_of_one_path_both_come_back_on_a_resume(monkeypatch):
    """Deleted and made again under its old name: two files of the backup, one path."""
    drive = _Drive()
    summary = _drive_run(monkeypatch, drive, {"big.zip": (BIG, BIG + 1)})
    assert sorted(f["size"] for f in drive.files.values()) == [BIG, BIG + 1]
    assert (summary["created"], summary["renamed"], summary["failed"]) == (1, 1, 0) and sorted(drive.asked) == ["rename", "replace"]


def test_two_files_of_one_path_are_told_apart_before_the_first_is_there(monkeypatch):
    """Both uploads run at the same time: neither finds the other at the path."""
    class Slow(_Drive):
        async def list_drive_folder_files(self, drive_id, folder, name=None):
            await asyncio.sleep(0)
            return {}
    drive = Slow()
    _drive_run(monkeypatch, drive, {"big.zip": (BIG, BIG + 1)})
    assert sorted(drive.asked) == ["rename", "replace"]


def test_a_file_added_after_the_folder_was_listed_is_not_replaced(monkeypatch):
    """The folder is listed once per job; into the original folder a user can save at any time."""
    drive = _Drive()

    async def saved_meanwhile(engine):
        await engine._listed_at("Docs/other.txt")
        drive.files["Docs/big.zip"] = {"id": "theirs", "name": "big.zip", "size": 7, "file": {}}
    _drive_run(monkeypatch, drive, {"big.zip": BIG}, root=None, first=saved_meanwhile)
    assert drive.files["Docs/big.zip"]["id"] == "theirs" and "Docs/big 1.zip" in drive.files


@pytest.mark.parametrize("asked", ["the folder", "the file"])
def test_nothing_is_replaced_when_microsoft_does_not_say_what_is_there(monkeypatch, asked):
    class Silent(_Drive):
        async def list_drive_folder_files(self, drive_id, folder, name=None):
            if (name is None) == (asked == "the folder"):
                raise RuntimeError("503")
            return {}
    drive = Silent()
    summary = _drive_run(monkeypatch, drive, {"big.zip": BIG})
    if asked == "the folder":   # not known what the first run left there: named, not uploaded a second time
        assert drive.asked == [] and (summary["created"], summary["failed"]) == (0, 1)
    else:
        assert drive.asked == ["rename"] and summary["created"] == 1


def test_a_small_file_is_never_sent_with_replace(monkeypatch):
    """It has no session that could hold its name."""
    drive = _Drive()
    _drive_run(monkeypatch, drive, {"a.txt": 3})
    assert drive.asked == ["rename"]


def test_a_throttled_big_file_keeps_its_right_to_its_name(monkeypatch):
    import httpx

    class Busy(_Drive):
        async def _put(self, drive_path, body, conflict_behavior):
            if len(self.asked) == 1:
                req = httpx.Request("PUT", "https://graph.microsoft.com/v1.0/x")
                raise httpx.HTTPStatusError("429", request=req, response=httpx.Response(429, request=req))
            return await super()._put(drive_path, body, conflict_behavior)

    async def sleep(_):
        return None
    monkeypatch.setattr(restore_passes.asyncio, "sleep", sleep)
    drive = Busy()
    _drive_run(monkeypatch, drive, {"big.zip": BIG})
    assert drive.asked == ["replace", "replace"]


def test_a_big_file_brings_its_dates_with_the_upload(monkeypatch):
    """Set afterwards they are a second version of the file (real tenant, 2026-12-24)."""
    drive = _Drive()
    summary = _drive_run(monkeypatch, drive, {"big.zip": BIG, "a.txt": 3}, resumed=False)
    assert drive.files["Restored/Docs/big.zip"]["fileSystemInfo"] == {"createdDateTime": "2020-01-02T03:04:05Z",
                                                                      "lastModifiedDateTime": "2021-02-03T04:05:06Z"}
    assert list(drive.dated) == ["Restored/Docs/a.txt"] and summary["failed"] == 0


def test_a_first_run_still_asks_for_a_free_name(monkeypatch):
    drive = _Drive(files={"Restored/Docs/big.zip": {"id": "theirs", "name": "big.zip", "size": 7, "file": {}}})
    _drive_run(monkeypatch, drive, {"big.zip": 5 * 1024 * 1024}, resumed=False)
    assert drive.files["Restored/Docs/big.zip"]["id"] == "theirs"


def test_a_file_uploaded_just_before_the_kill_gets_its_dates_on_the_resume(monkeypatch):
    """Killed between the upload and its dates: the resumed run took the file as done, with today's date."""
    today = {"createdDateTime": "2026-12-24T09:00:00Z", "lastModifiedDateTime": "2026-12-24T09:00:00Z"}
    right = {"createdDateTime": "2020-01-02T03:04:05Z", "lastModifiedDateTime": "2021-02-03T04:05:06Z"}
    drive = _Drive(files={f"Restored/Docs/{n}": {"id": n, "name": n, "size": 3, "file": {}, "fileSystemInfo": at}
                          for n, at in (("a.txt", today), ("b.txt", right))})
    summary = _drive_run(monkeypatch, drive, {"a.txt": 3, "b.txt": 3})
    assert drive.dated == {"a.txt": ("2020-01-02T03:04:05Z", "2021-02-03T04:05:06Z")} and summary["created"] == 2


@pytest.mark.parametrize("status,definite", [(403, True), (404, True), (410, True), (413, True), (423, True), (451, True),
                                             (400, False), (409, False), (412, False), (429, False), (503, False), (None, False)])
def test_a_file_whose_dates_are_not_set_is_restored_and_named(monkeypatch, status, definite):
    """Microsoft's definite no (a locked file, say) is said in the result and is no failure: it would make every restore of
    that library PARTIAL for ever. Anything that can pass, or be our fault, is one."""
    import httpx

    class Refusing(_Drive):
        async def patch_drive_item_file_system_info(self, **k):
            req = httpx.Request("PATCH", "https://graph.microsoft.com/v1.0/x")
            raise (httpx.HTTPStatusError(str(status), request=req, response=httpx.Response(status, request=req)) if status
                   else httpx.ReadTimeout(""))

    async def sleep(_):
        return None
    monkeypatch.setattr(asyncio, "sleep", sleep)
    drive = Refusing()
    summary = _drive_run(monkeypatch, drive, {"a.txt": 3}, resumed=False)
    assert list(drive.files) == ["Restored/Docs/a.txt"] and (summary["created"], summary["failed"]) == (1, 0 if definite else 1)
    failed, notes = [(f["name"], f["reason"]) for f in restore_passes.failed_items()], restore_passes.item_notes()
    if definite:
        assert failed == [] and len(notes) == 1 and f"a.txt (HTTP {status})" in notes[0] and "Microsoft" in notes[0]
    else:
        assert failed == [("a.txt", f"dates_not_restored: {f'HTTP {status}' if status else 'ReadTimeout'}")] and notes == []


def test_a_note_names_the_first_files_and_counts_the_rest():
    restore_passes.bind_job(JOB, None)
    assert restore_passes.item_notes() == []
    for n in range(7):
        restore_passes.item_noted("file(s) of a kind", f"{n}.txt")
    restore_passes.item_noted("other", "x")
    assert restore_passes.item_notes() == ["7 file(s) of a kind: 0.txt, 1.txt, 2.txt, 3.txt, 4.txt and 2 more.", "1 other: x."]
    restore_passes.bind_job(JOB, None)
    assert restore_passes.item_notes() == []


def test_list_drive_folder_files_maps_file_names_and_reads_a_missing_folder_as_empty():
    graph = GraphClient.__new__(GraphClient)
    calls, asked = [], []

    async def get(url, params=None):
        calls.append(url)
        asked.append(params)
        if "Gone" in url:
            raise RuntimeError("404 itemNotFound")
        return {"value": [{"name": "A b.txt", "size": 3, "file": {}}, {"name": "Sub", "folder": {}}]}
    graph._get = get
    assert asyncio.run(graph.list_drive_folder_files("d", "R/x y")) == {"a b.txt": {"name": "A b.txt", "size": 3, "file": {}}}
    assert asyncio.run(graph.list_drive_folder_files("d", "")) .keys() == {"a b.txt"}
    assert asyncio.run(graph.list_drive_folder_files("d", "Gone")) == {}
    assert asyncio.run(graph.list_drive_folder_files("d", "x", "O'Neil #1.txt")) and asked[-1]["$filter"] == "name eq 'O''Neil #1.txt'"
    assert not any("$filter" in p for p in asked[:-1])
    assert calls[:2] == [f"{GraphClient.GRAPH_URL}/drives/d/root:/R/x%20y:/children",
                         f"{GraphClient.GRAPH_URL}/drives/d/root/children"]


# ── SharePoint list items (POSTed again on a re-run) ──

def _sp_list(since, created):
    from datetime import datetime  # noqa: F401
    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    restore_passes.bind_job(JOB, None, resumed=since)
    base = "https://graph.microsoft.com/v1.0/sites/s1/lists/l1"
    posts, item_lists = [], []

    class Graph:
        GRAPH_URL = "https://graph.microsoft.com/v1.0"

        async def _get(self, url, params=None):
            if url.endswith("/columns"):
                return {"value": [{"name": "Title", "text": {}}, {"name": "Score", "number": {}},
                                  {"name": "Created", "readOnly": True, "dateTime": {}},
                                  {"name": "Attachments", "boolean": {}}, {"name": "ContentType", "text": {}},
                                  {"name": "Link", "hyperlinkOrPicture": {}}, {"name": "Total", "calculated": {}}]}
            assert url == f"{base}/items"
            item_lists.append(params)
            return {"value": created}

        async def _post(self, url, payload, headers=None):
            posts.append(payload["fields"])
            return {"id": "new"}
    rows = [SimpleNamespace(id=uuid.uuid4(), item_type="SHAREPOINT_LIST_ITEM", external_id=f"l1:{n}",
                            extra_data={"list_id": "l1", "site_id": "s1", "columns": {"Title": t, "Score": s}})
            for n, (t, s) in enumerate([("A", "1"), ("A", "1"), ("B", "2")])]
    resource = SimpleNamespace(external_id="s1")
    for r in rows:
        asyncio.run(worker._restore_sharepoint_list_item(Graph(), resource, r))
    return posts, item_lists


def _sp_item(when, title, score):
    return {"id": "x", "createdDateTime": when,
            "fields": {"Title": title, "Score": score, "Created": when, "Modified": when, "AuthorLookupId": "9",
                       "Attachments": False, "ContentType": "Item",      # Graph's, never written by a restore
                       "Total": 3.0, "Link": {"Url": "https://x"}}}       # computed / set by SharePoint REST


def test_resumed_sharepoint_list_run_posts_only_rows_not_created_since_the_job_was_queued():
    from datetime import datetime
    since = datetime(2026, 12, 9, 10, 0, 0)                  # jobs.created_at: naive UTC
    created = [_sp_item("2026-12-09T09:00:00Z", "B", 2.0),     # older than the job: not ours
               _sp_item("2026-12-09T10:00:05Z", "A", 1.0)]     # the first run's: one of the two A rows
    posts, item_lists = _sp_list(since, created)
    assert [p["Title"] for p in posts] == ["A", "B"]
    assert len(item_lists) == 1                                  # one listing per list per job


def test_normal_sharepoint_list_run_never_lists_the_list():
    posts, item_lists = _sp_list(False, [])
    assert [p["Title"] for p in posts] == ["A", "A", "B"] and item_lists == []


# ── deletion tombstones (contacts) ──

def test_contact_deletion_tombstones_are_skipped_not_failed(monkeypatch):
    restore_passes.bind_job(JOB, None)
    posted = []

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
        clean_contact_payload = staticmethod(GraphClient.clean_contact_payload)
    engine = contact_restore.ContactRestoreEngine(
        Graph(), SimpleNamespace(id="r"), mode=contact_restore.MODE_SEPARATE, graph_user_id="u",
        worker_id="t", separate_folder_root="Restored")
    items = [SimpleNamespace(id="1", external_id="c1", name="C1", folder_path="", is_deleted=False,
                             extra_data={"raw": {"displayName": "C1"}}),
             SimpleNamespace(id="2", external_id="c2", name="(deleted)", folder_path="", is_deleted=True,
                             extra_data={"raw": {"id": "c2", "@removed": True}})]
    result = asyncio.run(engine.run(items))
    assert [p["displayName"] for p in posted] == ["C1"]
    assert (result["created"], result["failed"], result["skipped"]) == (1, 0, 1)


# ── failed items named in jobs.result ──

def test_failed_contacts_and_files_are_named_for_the_job_result(monkeypatch):
    restore_passes.bind_job(JOB, None)

    class Batch:
        def __init__(self, g):
            pass

        async def batch(self, reqs):
            return {r.id: BatchResponse(r.id, 400, {}, {"error": {"code": "Bad", "message": "nope"}}) for r in reqs}
    monkeypatch.setattr(contact_restore, "BatchClient", Batch)

    class Graph:
        async def list_contact_folders(self, user_id, **k):
            return [{"id": "folder-1", "displayName": "Restored"}]
        clean_contact_payload = staticmethod(GraphClient.clean_contact_payload)
    engine = contact_restore.ContactRestoreEngine(
        Graph(), SimpleNamespace(id="r"), mode=contact_restore.MODE_SEPARATE, graph_user_id="u",
        worker_id="t", separate_folder_root="Restored")
    asyncio.run(engine.run([SimpleNamespace(id="1", external_id="c1", name="C1", folder_path="",
                                            extra_data={"raw": {"displayName": "C1"}})]))
    failed = restore_passes.failed_items()
    assert [(f["item_id"], f["external_id"], f["name"]) for f in failed] == [("1", "c1", "C1")]
    assert "nope" in failed[0]["reason"]
    for n in range(60):
        restore_passes.item_failed(n, "x", "y", "z")
    assert len(restore_passes.failed_items()) == restore_passes.FAILED_ITEMS_CAP


def test_the_job_result_carries_the_failed_items(monkeypatch):
    main = _worker_module()
    job = SimpleNamespace(status=main.JobStatus["QUEUED"], progress_pct=0, created_at=None)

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
    saved = []

    async def status(session, job_id, st, result=None, **k):
        saved.append(result)

    async def noop(*a, **k):
        return None

    async def items(*a, **k):
        return [SimpleNamespace(item_type="USER_CONTACT")] * 2

    async def handler(session, its, message, spec):
        restore_passes.item_failed("i2", "c2", "C2", "400 Bad")
        return {"restored_count": 1, "failed_count": 1}
    worker.update_job_status, worker.log_audit_event = status, noop
    worker.fetch_snapshot_items, worker.restore_in_place = items, handler
    asyncio.run(worker.process_restore_message({"jobId": str(uuid.uuid4()), "restoreType": "IN_PLACE"}))
    assert saved[-1]["failed_items"] == [{"item_id": "i2", "external_id": "c2", "name": "C2", "reason": "400 Bad"}]


def test_failed_mail_is_named_for_the_job_result(monkeypatch):
    restore_passes.bind_job(JOB, None)
    summary, created, listed = _mail(monkeypatch, new_id=None)
    assert summary["failed"] == 2
    assert [(f["external_id"], f["reason"]) for f in restore_passes.failed_items()] == [
        ("m0", "create_returned_no_id"), ("m1", "create_returned_no_id")]


def test_resumed_list_run_matches_multi_person_rows_and_logs_the_split(capsys):
    """Real tenant 2026-12-09 (job 66053674): a multi-person column is POSTed as <Name>LookupId: [ids]
    but Graph lists it as <Name>: [{LookupId, LookupValue, Email}], so no row matched and every one
    was created again (70 rows for 42)."""
    from datetime import datetime
    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    restore_passes.bind_job(JOB, None, resumed=datetime(2026, 12, 9, 10, 0, 0))
    base = "https://graph.microsoft.com/v1.0/sites/s1/lists/l1"
    posts = []
    made = [{"id": "x", "createdDateTime": "2026-12-09T10:00:05Z",
             "fields": {"Title": "A", "Reviewers": [
                 {"LookupId": 4, "LookupValue": "Lee", "Email": "l@x"},
                 {"LookupId": 3, "LookupValue": "Adele", "Email": "a@x"}]}}]

    class Graph:
        GRAPH_URL = "https://graph.microsoft.com/v1.0"

        async def _get(self, url, params=None):
            if url.endswith("/columns"):
                return {"value": [{"name": "Title", "text": {}},
                                  {"name": "Reviewers", "personOrGroup": {"allowMultipleSelection": True}}]}
            assert url == f"{base}/items"
            return {"value": made}

        async def _post(self, url, payload, headers=None):
            posts.append(payload["fields"])
            return {"id": "new"}
    rows = [SimpleNamespace(id=uuid.uuid4(), item_type="SHAREPOINT_LIST_ITEM", external_id=f"l1:{n}",
                            extra_data={"list_id": "l1", "site_id": "s1", "columns": {"Title": t},
                                        "fields_raw": {"Title": t, "ReviewersId": [3, 4]}})
            for n, t in enumerate(["A", "B"])]
    graph, resource = Graph(), SimpleNamespace(external_id="s1")

    async def go():
        for r in rows:
            await worker._restore_sharepoint_list_item(graph, resource, r)
        worker._log_sp_list_resume()
    asyncio.run(go())
    assert [p["Title"] for p in posts] == ["B"]
    assert "resumed job: 1 list rows already restored, 1 to create" in capsys.readouterr().out


def _sp_due_run(rows_due, made_due):
    """Resumed list restore with a dateTime column Due: rows carry rows_due, the list already holds items
    (created since the job) with made_due as Graph returns them. -> titles POSTed."""
    from datetime import datetime
    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    restore_passes.bind_job(JOB, None, resumed=datetime(2026, 12, 9, 10, 0, 0))
    posts = []
    made = [{"id": f"x{i}", "createdDateTime": "2026-12-09T10:00:05Z", "fields": {"Title": "T", "Due": d}}
            for i, d in enumerate(made_due)]

    class Graph:
        GRAPH_URL = "https://graph.microsoft.com/v1.0"

        async def _get(self, url, params=None):
            if url.endswith("/columns"):
                return {"value": [{"name": "Title", "text": {}}, {"name": "Due", "dateTime": {}}]}
            return {"value": made}

        async def _post(self, url, payload, headers=None):
            posts.append(payload["fields"].get("Due"))
            return {"id": "new"}
    rows = [SimpleNamespace(id=uuid.uuid4(), item_type="SHAREPOINT_LIST_ITEM", external_id=f"l1:{n}",
                            extra_data={"list_id": "l1", "site_id": "s1", "columns": {"Title": "T", "Due": d},
                                        "fields_raw": {"Title": "T", "Due": d}})
            for n, d in enumerate(rows_due)]

    async def go():
        for r in rows:
            await worker._restore_sharepoint_list_item(Graph(), SimpleNamespace(external_id="s1"), r)
    asyncio.run(go())
    return posts


def test_resumed_list_run_matches_a_date_only_value_graph_returns_as_local_midnight():
    """A date-only value ("2026-12-06", older text-only backups) comes back from Graph as the site's local
    midnight in UTC ("2026-12-06T08:00:00Z" for a UTC-8 site): it is the same row, not posted again."""
    assert _sp_due_run(["2026-12-06", "2026-12-07"], ["2026-12-06T08:00:00Z"]) == ["2026-12-07"]


def test_resumed_list_run_never_swaps_rows_that_differ_only_in_time_of_day():
    """Two rows equal except the time of a full dateTime: only the exact one counts as restored, whatever
    the order (a swap would skip the missing row and post the present one twice)."""
    for order in (["2026-12-06T09:00:00Z", "2026-12-06T15:00:00Z"], ["2026-12-06T15:00:00Z", "2026-12-06T09:00:00Z"]):
        assert _sp_due_run(order, ["2026-12-06T15:00:00Z"]) == ["2026-12-06T09:00:00Z"]


def _sp_rest_run(rows_raw, made_fields):
    """Resumed list restore with a hyperlink (Link) and a managed-metadata (Region) column, both set through
    SharePoint REST after the POST: rows carry rows_raw (fields_raw), the list already holds items created
    since the job with made_fields as Graph lists them (live 2026-12-10: Link {Description, Url}, Region
    {Label, TermGuid, WssId}). Every row's Title is T. -> the REST values of each row created again."""
    from datetime import datetime
    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    restore_passes.bind_job(JOB, None, resumed=datetime(2026, 12, 9, 10, 0, 0))
    posts = []
    made = [{"id": f"x{i}", "createdDateTime": "2026-12-09T10:00:05Z", "fields": {"Title": "T", **f}}
            for i, f in enumerate(made_fields)]

    class Graph:
        GRAPH_URL = "https://graph.microsoft.com/v1.0"

        async def _get(self, url, params=None):
            if url.endswith("/columns"):
                return {"value": [{"name": "Title", "text": {}}, {"name": "Link", "hyperlinkOrPicture": {}},
                                  {"name": "Region", "term": {}}]}
            if url.endswith("/sites/s1"):
                return {"webUrl": "https://t.sharepoint.com/sites/s1"}
            return {"value": made}

        async def _post(self, url, payload, headers=None):
            return {"id": "new"}

        async def validate_update_sharepoint_list_item(self, url, list_id, item_id, form_values):
            posts.append(";".join(v["FieldValue"] for v in form_values))
            return []
    rows = [SimpleNamespace(id=uuid.uuid4(), item_type="SHAREPOINT_LIST_ITEM", external_id=f"l1:{n}",
                            extra_data={"list_id": "l1", "site_id": "s1", "columns": {"Title": "T"},
                                        "fields_raw": {"Title": "T", **raw}})
            for n, raw in enumerate(rows_raw)]

    async def go():
        for r in rows:
            await worker._restore_sharepoint_list_item(Graph(), SimpleNamespace(external_id="s1"), r)
    asyncio.run(go())
    return posts


def _link(url, desc):
    return {"Link": {"Description": desc, "Url": url}}


def _region(guid, label="Ops"):
    return {"Region": {"Label": label, "TermGuid": guid, "WssId": 7}}


def test_resumed_list_run_tells_rows_apart_by_their_hyperlink():
    rows = [_link("https://a.example", "A"), _link("https://b.example", "B")]
    for order in (rows, rows[::-1]):
        assert _sp_rest_run(order, [_link("https://b.example", "B")]) == ["https://a.example, A"]


def test_resumed_list_run_matches_a_hyperlink_without_description_as_graph_lists_it():
    """No description: the restore sends the url as one, SharePoint lists it as the description."""
    assert _sp_rest_run([_link("https://x.example/a,b", "")],
                        [_link("https://x.example/a,b", "https://x.example/a,,b")]) == []


def test_resumed_list_run_tells_rows_apart_by_their_managed_metadata_term():
    for order in (["g-1", "G-2"], ["G-2", "g-1"]):
        assert _sp_rest_run([_region(g) for g in order], [_region("g-2", "Dev")]) == ["Ops|g-1;"]


def test_resumed_list_run_matches_multi_term_values_in_any_order():
    raw = {"Region": [{"Label": "Ops", "TermGuid": "g-1"}, {"Label": "Dev", "TermGuid": "g-2"}]}
    made = {"Region": [{"Label": "Dev", "TermGuid": "G-2", "WssId": 2}, {"Label": "Ops", "TermGuid": "g-1", "WssId": 1}]}
    assert _sp_rest_run([raw], [made]) == []


def test_resumed_list_run_counts_an_item_whose_rest_update_did_not_land_as_the_row():
    """Worker died between the POST and the SharePoint REST update (or SharePoint rejected the value): the
    item lacks the link. It is still that row (as before); posting again would duplicate it."""
    assert _sp_rest_run([_link("https://a.example", "A")], [{}]) == []


def test_resumed_list_run_prefers_the_exact_item_over_one_missing_its_link():
    rows = [_link("https://a.example", "A"), _link("https://b.example", "B")]
    made = [{}, _link("https://a.example", "A")]      # B's REST update never landed
    assert _sp_rest_run(rows, made) == []


# ── Planner / To Do (created again on a re-run: new plan / list, every task again) ──

class _TaskGraph:
    """GETs answered from ``reads`` (url suffix -> value list, '?' params ignored); POSTs recorded."""
    GRAPH_URL = "https://graph.microsoft.com/v1.0"

    def __init__(self, reads, fail=None):
        self.reads, self.gets, self.posts, self.patches = reads, [], [], []
        self.fail = fail or {}   # POST path -> response text of a Graph 404

    async def _get(self, url, params=None):
        self.gets.append(url)
        path = url[len(self.GRAPH_URL):]
        return {"@odata.etag": "e", "value": self.reads.get(path, [])}

    async def _post(self, url, payload, headers=None):
        path = url[len(self.GRAPH_URL):]
        self.posts.append((path, payload))
        if path in self.fail:
            import httpx
            req = httpx.Request("POST", url)
            raise httpx.HTTPStatusError("404", request=req, response=httpx.Response(404, text=self.fail[path], request=req))
        return {"id": f"new{len(self.posts)}"}

    async def _patch(self, url, payload, headers=None):
        self.patches.append((url[len(self.GRAPH_URL):], payload, headers))
        return {}


class _TaskReceipts:
    """archive_restore.ImportReceipts in memory: {item_id: (state, target_item_id, created_at)}."""
    def __init__(self, rows=None):
        self.rows, self.log = dict(rows or {}), []

    async def load(self):
        return dict(self.rows)

    async def mark(self, item_id, state, target=None):
        self.log.append((item_id, state, target))
        self.rows[item_id] = (state, target, None)


def _task_run(method, graph, items, since, receipts=None, payloads=None):
    from datetime import datetime  # noqa: F401
    main = _worker_module()
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    restore_passes.bind_job(JOB, None, resumed=since)

    async def client(tenant):
        return graph
    worker.get_graph_client = client
    worker._job_receipts = lambda: receipts if receipts is not None else _TaskReceipts()
    if payloads is not None:   # blob payloads by item external_id
        async def load(item, resource_type):
            return payloads[item.external_id]
        worker._load_snapshot_item_payload = load
    return asyncio.run(getattr(worker, method)(None, SimpleNamespace(external_id="g1"), items, None))


def _row(item_type, ext, **md):
    return SimpleNamespace(id=uuid.uuid4(), item_type=item_type, external_id=ext, name=None, blob_path=None,
                           extra_data=md)


def _planner_items():
    return [_row("PLANNER_PLAN", "p1", raw={"title": "Plan"}),
            _row("PLANNER_TASK", "t1", planId="p1", raw={"title": "a"}),
            _row("PLANNER_TASK", "t2", planId="p1", raw={"title": "a"}),
            _row("PLANNER_TASK", "t3", planId="p1", raw={"title": "b"})]


def test_resumed_planner_run_reuses_the_plan_it_made_and_creates_only_missing_tasks():
    from datetime import datetime
    graph = _TaskGraph({
        "/groups/g1/planner/plans": [{"id": "P-old", "title": "Plan", "createdDateTime": "2026-12-09T09:00:00Z"},
                                     {"id": "P-new", "title": "Plan", "createdDateTime": "2026-12-09T10:00:05Z"}],
        "/planner/plans/P-new/tasks": [{"id": "T1", "title": "a", "createdDateTime": "2026-12-09T10:00:06Z"}]})
    out = _task_run("_restore_planner_items", graph, _planner_items(), datetime(2026, 12, 9, 10, 0, 0))
    assert graph.posts == [("/planner/tasks", {"planId": "P-new", "title": "a"}),
                           ("/planner/tasks", {"planId": "P-new", "title": "b"})]
    assert out["restored_count"] == 4 and out["failed_count"] == 0


def test_normal_planner_run_never_lists_plans_or_tasks():
    graph = _TaskGraph({})
    _task_run("_restore_planner_items", graph, _planner_items(), False)
    assert graph.gets == [] and [p for p, _ in graph.posts] == ["/planner/plans"] + ["/planner/tasks"] * 3


def _todo_items():
    return [_row("TODO_LIST", "l1", raw={"displayName": "Groceries"}),
            _row("TODO_TASK", "t1", listId="l1", raw={"title": "milk"}),
            _row("TODO_TASK", "t2", listId="l1", raw={"title": "eggs"}),
            _row("TODO_TASK_CHECKLIST", "t1:c", listId="l1", taskId="t1",
                 raw={"value": [{"id": "c1", "displayName": "2 litres"}, {"id": "c2", "displayName": "organic"}]})]


def test_resumed_todo_run_reuses_the_list_it_made_and_creates_only_missing_tasks_and_checklist_items():
    """The user still has the original "Groceries" (tasks older than the job): not ours. Ours holds only
    tasks created since the job was queued. A To Do list has no createdDateTime, hence the tasks."""
    from datetime import datetime
    U = "/users/g1/todo/lists"
    graph = _TaskGraph({
        U: [{"id": "L-orig", "displayName": "Groceries", "wellknownListName": "none"},
            {"id": "L-new", "displayName": "Groceries", "wellknownListName": "none"},
            {"id": "L-def", "displayName": "Tasks", "wellknownListName": "defaultList"}],
        f"{U}/L-orig/tasks": [{"id": "O1", "title": "milk", "createdDateTime": "2026-01-01T00:00:00Z"}],
        f"{U}/L-new/tasks": [{"id": "T1", "title": "milk", "createdDateTime": "2026-12-09T10:00:05Z"}],
        f"{U}/L-new/tasks/T1/checklistItems": [{"id": "x", "displayName": "2 litres"}]})
    out = _task_run("_restore_todo_items", graph, _todo_items(), datetime(2026, 12, 9, 10, 0, 0))
    assert graph.posts == [(f"{U}/L-new/tasks", {"title": "eggs"}),
                           (f"{U}/L-new/tasks/T1/checklistItems", {"displayName": "organic"})]
    assert out["failed_count"] == 0


def test_normal_todo_run_never_lists_lists_or_tasks():
    graph = _TaskGraph({})
    _task_run("_restore_todo_items", graph, _todo_items(), False)
    assert graph.gets == [] and len(graph.posts) == 1 + 2 + 2


# ── Planner / To Do restore on the real tenant (2026-12-10): a task POST with the backed-up bucketId
#    answers 404 (that bucket is in the old plan), a details PATCH without If-Match answers 412, and the
#    failures never reached jobs.result.failed_items. ──

def test_planner_restore_recreates_buckets_and_maps_task_bucket_ids():
    items = [_row("PLANNER_PLAN", "p1", raw={"title": "Plan"}),
             _row("PLANNER_BUCKET", "b1", planId="p1", raw={"id": "b1", "name": "Doing", "orderHint": "8585 !"}),
             _row("PLANNER_TASK", "t1", planId="p1", raw={"title": "a", "bucketId": "b1"})]
    graph = _TaskGraph({})
    out = _task_run("_restore_planner_items", graph, items, False)
    assert graph.posts == [("/planner/plans", {"owner": "g1", "title": "Plan"}),
                           ("/planner/buckets", {"name": "Doing", "planId": "new1"}),
                           ("/planner/tasks", {"planId": "new1", "title": "a", "bucketId": "new2"})]
    assert out["restored_count"] == 3 and out["failed_count"] == 0


def test_planner_restore_of_a_snapshot_without_buckets_omits_the_task_bucket_id():
    graph = _TaskGraph({})
    items = [_row("PLANNER_PLAN", "p1", raw={"title": "Plan"}),
             _row("PLANNER_TASK", "t1", planId="p1", raw={"title": "a", "bucketId": "old-bucket"})]
    out = _task_run("_restore_planner_items", graph, items, False)
    assert graph.posts[1] == ("/planner/tasks", {"planId": "new1", "title": "a"})
    assert out["failed_count"] == 0


def test_planner_details_patch_sends_if_match_with_the_details_etag():
    """The backup keeps the details only in the blob (no inline raw); read-only fields are dropped."""
    items = [_row("PLANNER_PLAN", "p1", raw={"title": "Plan"}),
             _row("PLANNER_TASK", "t1", planId="p1", raw={"title": "a"}),
             _row("PLANNER_TASK_DETAILS", "t1:details", taskId="t1", planId="p1")]
    blob = {"id": "t1", "@odata.etag": 'W/"old"', "description": "notes", "previewType": "automatic",
            "checklist": {"c1": {"@odata.type": "#microsoft.graph.plannerChecklistItem", "title": "x",
                                 "isChecked": True, "orderHint": "85 !", "lastModifiedDateTime": "2026-01-01T00:00:00Z",
                                 "lastModifiedBy": {"user": {"id": "u"}}}}}
    graph = _TaskGraph({})
    out = _task_run("_restore_planner_items", graph, items, False, payloads={"t1:details": blob})
    assert graph.patches == [("/planner/tasks/new2/details",
                              {"description": "notes", "previewType": "automatic",
                               "checklist": {"c1": {"@odata.type": "#microsoft.graph.plannerChecklistItem",
                                                    "title": "x", "isChecked": True, "orderHint": " !"}}},
                              {"If-Match": "e"})]
    assert out["restored_count"] == 3 and out["failed_count"] == 0


def test_planner_details_keep_the_order_of_the_checklist_and_links_the_way_microsoft_takes_it():
    """Microsoft refuses the order hints it calculated itself (400, real tenant 2026-12-23: no description, checklist or
    link came back). It takes "<hint before> <hint after>!" (learn.microsoft.com, planner-order-hint-format)."""
    import httpx

    class Planner(_TaskGraph):
        async def _patch(self, url, payload, headers=None):
            hints = [v[f] for part, f in (("checklist", "orderHint"), ("references", "previewPriority"))
                     for v in payload.get(part, {}).values()]
            if any(not h.endswith("!") or set(h) - {" ", "!"} for h in hints):
                req = httpx.Request("PATCH", url)
                raise httpx.HTTPStatusError("400", request=req, response=httpx.Response(
                    400, text="The order hint has an invalid format", request=req))
            return await super()._patch(url, payload, headers)
    items = [_row("PLANNER_PLAN", "p1", raw={"title": "Plan"}), _row("PLANNER_TASK", "t1", planId="p1", raw={"title": "a"}),
             _row("PLANNER_TASK_DETAILS", "t1:details", taskId="t1", planId="p1")]
    blob = {"description": "notes",
            "checklist": {"g3": {"title": "third", "orderHint": "859"}, "g1": {"title": "first", "orderHint": "8585"},
                          "g2": {"title": "second", "orderHint": "8586094707721254251P]"}},
            "references": {"https%3A//b": {"alias": "B", "previewPriority": "9"}, "https%3A//a": {"alias": "A", "previewPriority": "85"}}}
    graph = Planner({})
    out = _task_run("_restore_planner_items", graph, items, False, payloads={"t1:details": blob})
    assert (out["failed_count"], out["manual_actions"]) == (0, [])
    [(_, sent, _)] = graph.patches
    in_order = lambda part, hint, text: [v[text] for v in sorted(reversed(sent[part].values()), key=lambda v: v[hint])]  # noqa: E731
    assert sent["description"] == "notes"
    assert in_order("checklist", "orderHint", "title") == ["first", "second", "third"]
    assert in_order("references", "previewPriority", "alias") == ["A", "B"]


def test_planner_failures_land_in_failed_items_with_the_graph_reason():
    items = [_row("PLANNER_PLAN", "p1", raw={"title": "Plan"}),
             _row("PLANNER_TASK", "t1", planId="p1", raw={"title": "a"})]
    graph = _TaskGraph({}, fail={"/planner/tasks": "Supplied bucket ID is invalid or does not exists."})
    out = _task_run("_restore_planner_items", graph, items, False)
    failed = restore_passes.failed_items()
    assert out["failed_count"] == 1 and len(failed) == 1
    assert failed[0]["external_id"] == "t1" and "Supplied bucket ID is invalid" in failed[0]["reason"]


def test_todo_failures_land_in_failed_items_with_the_graph_reason():
    graph = _TaskGraph({}, fail={"/users/g1/todo/lists": "quota exceeded"})
    out = _task_run("_restore_todo_items", graph, _todo_items()[:3], False)
    failed = restore_passes.failed_items()
    assert out["failed_count"] == 3
    assert [f["external_id"] for f in failed] == ["l1", "t1", "t2"]
    assert "quota exceeded" in failed[0]["reason"] and all(f["reason"] for f in failed)


def test_todo_restore_receipts_the_list_and_tasks_it_creates():
    rec = _TaskReceipts()
    items = _todo_items()
    _task_run("_restore_todo_items", _TaskGraph({}), items, False, receipts=rec)
    assert rec.log == [(str(item.id), "done", f"new{i}") for i, item in enumerate(items[:3], 1)]


def test_resumed_todo_run_reuses_the_receipted_list_even_when_microsoft_renamed_it():
    """The user already had "Groceries", so Microsoft named the first run's list "Groceries (1)"."""
    from datetime import datetime
    U = "/users/g1/todo/lists"
    items = _todo_items()
    rec = _TaskReceipts({str(items[0].id): ("done", "L-ren", None)})
    graph = _TaskGraph({
        U: [{"id": "L-orig", "displayName": "Groceries", "wellknownListName": "none"},
            {"id": "L-ren", "displayName": "Groceries (1)", "wellknownListName": "none"}],
        f"{U}/L-orig/tasks": [{"id": "O1", "title": "milk", "createdDateTime": "2026-01-01T00:00:00Z"}],
        f"{U}/L-ren/tasks": [{"id": "T1", "title": "milk", "createdDateTime": "2026-12-09T10:00:05Z"}],
        f"{U}/L-ren/tasks/T1/checklistItems": [{"id": "x", "displayName": "2 litres"}]})
    out = _task_run("_restore_todo_items", graph, items, datetime(2026, 12, 9, 10, 0, 0), receipts=rec)
    assert graph.posts == [(f"{U}/L-ren/tasks", {"title": "eggs"}),
                           (f"{U}/L-ren/tasks/T1/checklistItems", {"displayName": "organic"})]
    assert out["failed_count"] == 0


def test_resumed_planner_run_reuses_the_receipted_plan():
    from datetime import datetime
    items = _planner_items() + [_row("PLANNER_BUCKET", "b1", planId="p1", raw={"id": "b1", "name": "Doing"}),
                                _row("PLANNER_TASK", "t4", planId="p1", raw={"title": "c", "bucketId": "b1"})]
    rec = _TaskReceipts({str(items[0].id): ("done", "P-mine", None)})
    graph = _TaskGraph({
        "/groups/g1/planner/plans": [{"id": "P-other", "title": "Plan", "createdDateTime": "2026-12-09T10:00:01Z"},
                                     {"id": "P-mine", "title": "Plan", "createdDateTime": "2026-12-09T10:00:05Z"}],
        "/planner/plans/P-mine/buckets": [{"id": "B1", "name": "Doing"}],
        "/planner/plans/P-mine/tasks": [{"id": "T1", "title": "a", "createdDateTime": "2026-12-09T10:00:06Z"}]})
    out = _task_run("_restore_planner_items", graph, items, datetime(2026, 12, 9, 10, 0, 0), receipts=rec)
    assert graph.posts == [("/planner/tasks", {"planId": "P-mine", "title": "a"}),
                           ("/planner/tasks", {"planId": "P-mine", "title": "b"}),
                           ("/planner/tasks", {"planId": "P-mine", "title": "c", "bucketId": "B1"})]
    assert out["failed_count"] == 0


def test_planner_bucket_create_leaves_out_the_backed_up_order_hint():
    """Real tenant (tmv-b, 2026-12-10): Microsoft answers 400 "Specified order hint is in an invalid
    format" to the backed-up orderHint (8584047590674572836P0), so every bucket failed."""
    items = [_row("PLANNER_PLAN", "p1", raw={"title": "Plan"}),
             _row("PLANNER_BUCKET", "b1", planId="p1", raw={"id": "b1", "name": "A", "orderHint": "8584047590674572836P0"})]
    graph = _TaskGraph({})
    _task_run("_restore_planner_items", graph, items, False)
    assert graph.posts[1] == ("/planner/buckets", {"name": "A", "planId": "new1"})


def test_resumed_planner_run_skips_receipted_buckets_and_tasks_the_listing_does_not_show_yet():
    """Real tenant (tmv-b, 2026-12-10): a restart at 102 of 300 tasks re-created 115 of them: the
    plan's task listing lags task creation by minutes, so matching by title missed them. Each
    bucket and task now gets a receipt, and a resumed run trusts receipts over the listing."""
    from datetime import datetime
    items = [_row("PLANNER_PLAN", "p1", raw={"title": "Plan"}),
             _row("PLANNER_BUCKET", "b1", planId="p1", raw={"id": "b1", "name": "Doing"}),
             _row("PLANNER_TASK", "t1", planId="p1", raw={"title": "a", "bucketId": "b1"}),
             _row("PLANNER_TASK", "t2", planId="p1", raw={"title": "a", "bucketId": "b1"})]
    rec = _TaskReceipts({str(items[0].id): ("done", "P-mine", None), str(items[1].id): ("done", "B-mine", None),
                         str(items[2].id): ("done", "T-mine", None)})
    graph = _TaskGraph({"/groups/g1/planner/plans": [{"id": "P-mine", "title": "Plan",
                                                      "createdDateTime": "2026-12-09T10:00:05Z"}],
                        "/planner/plans/P-mine/buckets": [], "/planner/plans/P-mine/tasks": []})
    out = _task_run("_restore_planner_items", graph, items, datetime(2026, 12, 9, 10, 0, 0), receipts=rec)
    assert graph.posts == [("/planner/tasks", {"planId": "P-mine", "title": "a", "bucketId": "B-mine"})]
    assert [e for e in rec.log if e[1] == "done"] == [(str(items[3].id), "done", "new1")]
    assert out["restored_count"] == 4 and out["failed_count"] == 0


class _LaggingGraph(_TaskGraph):
    """The plan's task listing shows a task only from the ``lag``-th listing on (Microsoft lags minutes)."""
    def __init__(self, reads, late, lag):
        super().__init__(reads)
        self.late, self.lag, self.listed = late, lag, 0

    async def _get(self, url, params=None):
        out = await super()._get(url, params)
        if url.endswith("/planner/plans/P-mine/tasks"):
            self.listed += 1
            if self.listed >= self.lag:
                out["value"] = out["value"] + self.late
        return out


def _inflight_run(monkeypatch, lag, wait=5):
    """tmv-a 2026-12-10: the worker was killed between a task POST and its receipt, and the restarted
    worker made "task 083" a 2nd time 5 s later (the listing lagged). The task has a 'pending' receipt."""
    from datetime import datetime
    main = _worker_module()
    monkeypatch.setattr(main, "_PLANNER_INFLIGHT_POLL_S", 0, raising=False)
    monkeypatch.setattr(main, "_PLANNER_INFLIGHT_WAIT_S", wait, raising=False)
    items = [_row("PLANNER_PLAN", "p1", raw={"title": "Plan"}),
             _row("PLANNER_TASK", "t1", planId="p1", raw={"title": "a"}),
             _row("PLANNER_TASK", "t2", planId="p1", raw={"title": "b"})]
    rec = _TaskReceipts({str(items[0].id): ("done", "P-mine", None),
                         str(items[1].id): ("pending", None, datetime(2026, 12, 9, 10, 0, 9))})
    graph = _LaggingGraph({"/groups/g1/planner/plans": [{"id": "P-mine", "title": "Plan",
                                                         "createdDateTime": "2026-12-09T10:00:05Z"}],
                           "/planner/plans/P-mine/tasks": []},
                          late=[{"id": "T-a", "title": "a"}], lag=lag)
    out = _task_run("_restore_planner_items", graph, items, datetime(2026, 12, 9, 10, 0, 0), receipts=rec)
    return graph, rec, items, out


def test_resumed_planner_run_waits_for_the_in_flight_task_instead_of_creating_it_again(monkeypatch):
    graph, rec, items, out = _inflight_run(monkeypatch, lag=3)
    assert graph.posts == [("/planner/tasks", {"planId": "P-mine", "title": "b"})]
    assert rec.rows[str(items[1].id)][:2] == ("done", "T-a")
    assert out["restored_count"] == 3 and out["failed_count"] == 0


def test_resumed_planner_run_creates_the_in_flight_task_when_it_never_reached_microsoft(monkeypatch):
    graph, rec, items, out = _inflight_run(monkeypatch, lag=10 ** 9, wait=0)
    assert [p["title"] for _, p in graph.posts] == ["a", "b"]
    assert out["restored_count"] == 3 and out["failed_count"] == 0


def test_planner_restore_writes_a_pending_receipt_before_each_create():
    items = [_row("PLANNER_PLAN", "p1", raw={"title": "Plan"}),
             _row("PLANNER_BUCKET", "b1", planId="p1", raw={"id": "b1", "name": "Doing"}),
             _row("PLANNER_TASK", "t1", planId="p1", raw={"title": "a", "bucketId": "b1"})]
    rec = _TaskReceipts()
    _task_run("_restore_planner_items", _TaskGraph({}), items, False, receipts=rec)
    assert rec.log == [(str(items[0].id), "pending", None), (str(items[0].id), "done", "new1"),
                       (str(items[1].id), "pending", None), (str(items[1].id), "done", "new2"),
                       (str(items[2].id), "pending", None), (str(items[2].id), "done", "new3")]


def test_in_flight_wait_never_takes_a_task_an_earlier_item_already_matched(monkeypatch):
    """Two backed-up tasks titled "a": the listed one answers for the first; the in-flight second never reached
    Microsoft, so it is created, not mapped onto the first one's task."""
    from datetime import datetime
    main = _worker_module()
    monkeypatch.setattr(main, "_PLANNER_INFLIGHT_POLL_S", 0)
    monkeypatch.setattr(main, "_PLANNER_INFLIGHT_WAIT_S", 0)
    items = [_row("PLANNER_PLAN", "p1", raw={"title": "Plan"}),
             _row("PLANNER_TASK", "t1", planId="p1", raw={"title": "a"}),
             _row("PLANNER_TASK", "t2", planId="p1", raw={"title": "a"})]
    rec = _TaskReceipts({str(items[0].id): ("done", "P-mine", None), str(items[2].id): ("pending", None, None)})
    graph = _TaskGraph({"/groups/g1/planner/plans": [{"id": "P-mine", "title": "Plan",
                                                      "createdDateTime": "2026-12-09T10:00:05Z"}],
                        "/planner/plans/P-mine/tasks": [{"id": "T-x", "title": "a"}]})
    _task_run("_restore_planner_items", graph, items, datetime(2026, 12, 9, 10, 0, 0), receipts=rec)
    assert graph.posts == [("/planner/tasks", {"planId": "P-mine", "title": "a"})]



def test_separate_folder_date_is_the_jobs_so_a_resume_after_midnight_lands_in_the_same_folder():
    """A job queued at 23:59 UTC and resumed after midnight must not start a second dated folder (every item again)."""
    from datetime import datetime
    restore_passes.bind_job(JOB, None, resumed=datetime(2026, 12, 9, 23, 59), created_at=datetime(2026, 12, 9, 23, 59))
    assert restore_passes.restore_day() == "2026-12-09"
    assert _worker_module().RestoreWorker._conflict_path_prefix("SEPARATE_FOLDER") == "Restored by TM/2026-12-09/"


@pytest.mark.parametrize("count", [3, 2051])
async def test_interrupted_drive_pass_stops_and_joins_uploads_before_retry(monkeypatch, count):
    """Cancel with the producer both finished and blocked on a full queue."""
    import onedrive_restore as drive

    monkeypatch.setattr(drive.settings, "ONEDRIVE_RESTORE_CONCURRENCY", 1)
    engine = drive.OneDriveRestoreEngine(None, SimpleNamespace(id="r"), "user", "t", drive.Mode.OVERWRITE)
    started, released, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()
    attempts = []

    async def blocked(item):
        attempts.append(item)
        started.set()
        try:
            await released.wait()
        finally:
            finished.set()

    monkeypatch.setattr(engine, "upload_one", blocked)
    tasks_before = asyncio.all_tasks()
    run = asyncio.create_task(engine.run(list(range(count))))
    await asyncio.wait_for(started.wait(), 2)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run
    assert finished.is_set()
    assert not (asyncio.all_tasks() - tasks_before)
    assert attempts == [0]


@pytest.mark.parametrize("recovers", [False, True])
def test_redelivery_never_renames_a_duplicate_when_target_listing_fails(monkeypatch, recovers):
    import httpx
    import onedrive_restore as drive

    restore_passes.bind_job(JOB, None, resumed=True)
    monkeypatch.setenv("RESTORE_THROTTLE_WAIT_S", "0")
    monkeypatch.setenv("RESTORE_THROTTLE_PASSES", "2")
    calls = []

    class Graph:
        async def list_drive_folder_files(self, drive_id, folder):
            calls.append(folder)
            if not recovers or len(calls) == 1:
                raise httpx.ReadTimeout("temporary listing failure")
            return {**_at(5, name="one.txt"), **_at(5, name="two.txt")}

    engine = drive.OneDriveRestoreEngine(Graph(), SimpleNamespace(id="r"), "drive", "t",
                                         drive.Mode.SEPARATE_FOLDER, separate_folder_root="Restore")
    reads = []

    async def read(item):
        reads.append(item.id)
        return b"12345"

    monkeypatch.setattr(engine, "_read_blob_bytes", read)
    items = [SimpleNamespace(id=name, external_id=name, name=name, folder_path="/Documents",
                             content_size=5, extra_data={"quickxor": "Q"}) for name in ("one.txt", "two.txt")]
    result = asyncio.run(engine.run(items))
    assert not reads
    assert calls == ["Restore/Documents"] * 2
    assert result["failed"] == (0 if recovers else 2)
    assert result["created"] == (2 if recovers else 0)
    if not recovers:
        assert all("verify" in item["reason"] for item in result["items"])


def test_contact_default_folder_uses_job_creation_minute_on_resume():
    from datetime import datetime
    created = datetime.fromisoformat("2026-12-10T05:29:00+05:30")
    for resumed in (False, True):
        restore_passes.bind_job(JOB, None, resumed=resumed, created_at=created)
        engine = contact_restore.ContactRestoreEngine(
            object(), SimpleNamespace(id="r"), mode=contact_restore.MODE_SEPARATE,
            graph_user_id="u", worker_id="t")
        assert engine._separate_root.endswith("/2026-12-09 23:59")


@pytest.mark.parametrize("invalid", [None, {}, {"value": [{"title": "unknown"}]}])
def test_planner_resume_stops_before_creating_when_listing_is_unverified(invalid):
    from datetime import datetime

    class Unknown(_TaskGraph):
        async def _get(self, url, params=None):
            if invalid is None:
                raise RuntimeError("provider unavailable")
            return invalid

    graph = Unknown({})
    with pytest.raises(RuntimeError, match="verify"):
        _task_run("_restore_planner_items", graph, _planner_items(), datetime(2026, 12, 9))
    assert not graph.posts


@pytest.mark.parametrize("bad", ["plans", "buckets", "tasks", "details"])
def test_planner_requires_creation_ids_and_safe_detail_preconditions(bad):
    class Incomplete(_TaskGraph):
        async def _post(self, url, payload, headers=None):
            result = await super()._post(url, payload, headers)
            return {} if url.endswith("/" + bad) else result

        async def _get(self, url, params=None):
            return {} if bad == "details" else await super()._get(url, params)

    graph = Incomplete({})
    items = [_row("PLANNER_PLAN", "p1", raw={"title": "Build"}),
             _row("PLANNER_BUCKET", "b1", planId="p1", raw={"name": "Doing"}),
             _row("PLANNER_TASK", "t1", planId="p1", raw={"title": "Task", "bucketId": "b1"}),
             _row("PLANNER_TASK_DETAILS", "t1:details", taskId="t1", raw={"description": "saved"})]
    out = _task_run("_restore_planner_items", graph, items, False)
    n = ["plans", "buckets", "tasks", "details"].index(bad)
    assert len(graph.posts) == min(n + 1, 3)
    assert not graph.patches
    assert (out["restored_count"], out["failed_count"]) == (n, 4 - n)
    assert len(restore_passes.failed_items()) == 4 - n


@pytest.mark.parametrize("show_task", [False, True])
def test_todo_receipt_beats_duplicate_titles_and_lagging_lists(show_task):
    from datetime import datetime
    base = "/users/g1/todo/lists"
    items = _todo_items()
    items[2].extra_data["raw"]["title"] = "milk"
    rec = _TaskReceipts({str(items[0].id): ("done", "L", None),
                         str(items[1].id): ("done", "original", None)})
    rows = [{"id": "second", "title": "milk"}]
    if show_task:
        rows.append({"id": "original", "title": "changed"})
    graph = _TaskGraph({base: [{"id": "L", "displayName": "renamed"}],
                        f"{base}/L/tasks": rows,
                        f"{base}/L/tasks/original/checklistItems": [{"id": "i", "displayName": "organic"}]})
    out = _task_run("_restore_todo_items", graph, items, datetime(2026, 12, 9), receipts=rec)
    assert graph.posts == [(f"{base}/L/tasks/original/checklistItems", {"displayName": "2 litres"})]
    assert (out["restored_count"], out["failed_count"]) == (5, 0)


@pytest.mark.parametrize("kind", ["TODO_TASK_CHECKLIST", "TODO_TASK_LINKED"])
@pytest.mark.parametrize("damage", ["orphan", "malformed", "short", "no_id"])
def test_todo_incomplete_child_rows_are_named_failures(kind, damage):
    class Graph(_TaskGraph):
        async def _post(self, url, payload, headers=None):
            result = await super()._post(url, payload, headers)
            return {} if damage == "no_id" and url.endswith("/tasks") else result

    graph = Graph({})
    items = _todo_items()[:2]
    child = _row(kind, "t1:child", listId="l1", taskId="missing" if damage == "orphan" else "t1",
                 count=2 if damage == "short" else 1,
                 raw={"value": "bad" if damage == "malformed" else [{"displayName": "entry"}]})
    out = _task_run("_restore_todo_items", graph, [*items, child], False)
    assert len(graph.posts) == 2
    assert out["failed_count"] == (2 if damage == "no_id" else 1)
    assert restore_passes.failed_items()[-1]["external_id"] == child.external_id
