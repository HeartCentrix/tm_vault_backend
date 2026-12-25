"""Every restore path runs a throttled item again in a later pass (shared/restore_passes.py), so a
long Microsoft throttle window ends the job COMPLETED instead of PARTIAL. Only throttle failures
(429 / limiter hold: Microsoft did not perform the write) are re-run, never a 5xx."""
import asyncio
import importlib.util
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

_DIR = Path(__file__).parents[2] / "workers" / "restore-worker"
sys.path.insert(0, str(_DIR))

import archive_restore  # noqa: E402
import contact_restore  # noqa: E402
import entra_restore  # noqa: E402
import mail_restore  # noqa: E402
import onedrive_restore  # noqa: E402
from shared import archive_graph, restore_passes  # noqa: E402
from shared.graph_batch import BatchResponse  # noqa: E402
from shared.provider_admission import ProviderDeferred  # noqa: E402


def _worker_module():
    name = "restore_worker_throttle_passes"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, _DIR / "main.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


def _http(status, retry_after="1"):
    req = httpx.Request("POST", "https://graph.microsoft.com/v1.0/x")
    return httpx.HTTPStatusError(str(status), request=req, response=httpx.Response(
        status, headers={"Retry-After": retry_after}, request=req))


class _Fails:
    """Raise the given errors on the first calls, then succeed with ``result``."""

    def __init__(self, errors, result=None):
        self.errors, self.result, self.calls = list(errors), result, 0

    async def __call__(self, *a, **k):
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return self.result


@pytest.fixture(autouse=True)
def no_waits(monkeypatch):
    waited = []

    async def _sleep(s):
        waited.append(s)
    monkeypatch.setattr(restore_passes.asyncio, "sleep", _sleep)
    monkeypatch.delenv("RESTORE_THROTTLE_PASSES", raising=False)
    return waited


# ── main.py per-item loops (calendar, SharePoint, legacy mail/contacts, Entra profile, ...) ──

def _calendar_setup(main, errors, *, rtype="MAILBOX"):
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id = "test"
    rid, sid, tid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    resource = SimpleNamespace(id=rid, tenant_id=tid, type=SimpleNamespace(value=rtype),
                               external_id="user-1", extra_data={})
    items = [SimpleNamespace(id=uuid.uuid4(), snapshot_id=sid, item_type="CALENDAR_EVENT",
                             external_id=f"e{i}", name=f"E{i}", folder_path=None,
                             extra_data={"raw": {"subject": f"E{i}"}}) for i in range(2)]
    rows = {sid: SimpleNamespace(resource_id=rid), rid: resource, tid: SimpleNamespace(id=tid)}

    class Session:
        async def get(self, model, key):
            return rows.get(key)
        execute = None

    create = _Fails(errors, {"id": "new"})
    graph = SimpleNamespace(GRAPH_URL="https://graph.microsoft.com/v1.0", create_calendar_event=create)

    async def graph_client(tenant):
        return graph
    worker.get_graph_client = graph_client
    return worker, Session(), items, create, resource


def test_in_place_calendar_event_throttled_then_restored_in_pass_two():
    main = _worker_module()
    worker, session, items, create, _ = _calendar_setup(main, [_http(429)])
    result = asyncio.run(worker.restore_in_place(session, items, {}, {}))
    assert (result["restored_count"], result["failed_count"]) == (2, 0)
    assert create.calls == 3   # e0 throttled, e1 ok, e0 again


def test_in_place_server_error_is_not_retried():
    main = _worker_module()
    worker, session, items, create, _ = _calendar_setup(main, [_http(503)])
    result = asyncio.run(worker.restore_in_place(session, items, {}, {}))
    assert (result["restored_count"], result["failed_count"]) == (1, 1)
    assert create.calls == 2   # the 503 may have created e0: never sent again


def test_cross_user_and_cross_resource_retry_throttled_items(monkeypatch):
    main = _worker_module()
    for handler in ("restore_cross_user", "restore_cross_resource"):
        put = _Fails([ProviderDeferred(None, 5)], {})
        rid, tid = uuid.uuid4(), uuid.uuid4()
        target = SimpleNamespace(id=rid, tenant_id=tid, type=SimpleNamespace(value="SHAREPOINT_SITE"),
                                 external_id="site-2", extra_data={})
        worker = main.RestoreWorker.__new__(main.RestoreWorker)
        worker.worker_id = "test"
        restored = []

        async def sp(graph, resource, item, **kw):
            await put()
            restored.append(item.id)
        worker._restore_file_to_sharepoint = sp

        async def no_site(session, item):
            return None
        worker._item_source_site_id = no_site
        worker._is_sharepoint_file = lambda resource, item: True

        class Session:
            async def get(self, model, key):
                return {rid: target, tid: SimpleNamespace(id=tid)}.get(key)

            async def execute(self, stmt):
                return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: target))

        async def graph_client(tenant):
            return SimpleNamespace()
        worker.get_graph_client = graph_client
        items = [SimpleNamespace(id=i, item_type="SHAREPOINT_FILE") for i in range(2)]
        result = asyncio.run(getattr(worker, handler)(
            Session(), items, {}, {"targetUserId": str(rid), "targetResourceId": str(rid)}))
        assert (result["restored_count"], result["failed_count"]) == (2, 0), handler
        assert sorted(restored) == [0, 1] and put.calls == 3, handler


def test_cancelled_job_stops_the_extra_pass():
    main = _worker_module()
    worker, session, items, create, _ = _calendar_setup(main, [_http(429)])

    async def cancelled():
        return True

    async def run():
        restore_passes.bind_job("job-1", cancelled)
        return await worker.restore_in_place(session, items, {}, {})
    result = asyncio.run(run())
    assert (result["restored_count"], result["failed_count"]) == (1, 1)
    assert create.calls == 2


# ── engines ──

def _mail_engine(graph):
    engine = mail_restore.MailRestoreEngine(graph, SimpleNamespace(external_id="u", tenant_id="t"),
                                            mail_restore.MODE_SEPARATE)

    async def folders(plan, buckets=None):
        return {k: "folder-1" for k in plan.messages}

    async def sieve(folder_map):
        return {}
    engine.ensure_folders, engine.build_sieve = folders, sieve
    return engine


def test_mail_engine_retries_a_limiter_held_create(monkeypatch):
    async def raw(item, reader):
        return {"internetMessageId": f"<{item.external_id}@x>", "subject": "s"}
    monkeypatch.setattr(mail_restore, "load_mail_raw", raw)
    monkeypatch.setattr(mail_restore, "email_blob_reader", lambda *a, **k: None)
    create = _Fails([ProviderDeferred(None, 30)], "new-id")

    async def patch(*a, **k):
        return None
    graph = SimpleNamespace(json_create_non_draft_message=create,
                            patch_sender_extended_properties=patch, patch_original_timestamps=patch)
    items = [SimpleNamespace(id=f"i{i}", external_id=f"m{i}", item_type="EMAIL", folder_path="/Inbox",
                             extra_data={}, tenant_id="t") for i in range(2)]
    summary = asyncio.run(_mail_engine(graph).run(items))
    assert (summary["created"], summary["failed"]) == (2, 0), summary["items"]
    assert create.calls == 3 and len(summary["items"]) == 2


def test_contact_engine_retries_a_still_throttled_create_in_pass_two(monkeypatch):
    calls = []

    class Batch:
        def __init__(self, graph):
            pass

        async def batch(self, reqs):
            calls.append([r.body["displayName"] for r in reqs])
            return {r.id: BatchResponse(r.id, 429 if len(calls) <= 2 and r.body["displayName"] == "C1" else 201,
                                        {"Retry-After": "3"}, {}) for r in reqs}

    async def no_wait(_s):
        return None
    monkeypatch.setattr(contact_restore, "BatchClient", Batch)
    monkeypatch.setattr(contact_restore.asyncio, "sleep", no_wait)

    class Graph:
        async def list_contact_folders(self, user_id, **k):
            return []

        async def create_contact_folder(self, user_id, name, **k):
            return {"id": "folder-1"}

        clean_contact_payload = staticmethod(lambda p: p)
    engine = contact_restore.ContactRestoreEngine(
        Graph(), SimpleNamespace(id="r"), mode=contact_restore.MODE_SEPARATE, graph_user_id="u",
        worker_id="test", separate_folder_root="Restored", max_retries=1)
    items = [SimpleNamespace(id=str(i), external_id=f"c{i}", name=f"C{i}", folder_path="Contacts",
                             extra_data={"raw": {"displayName": f"C{i}"}}) for i in range(2)]
    result = asyncio.run(engine.run(items))
    assert (result["created"], result["failed"]) == (2, 0), result
    assert calls == [["C0", "C1"], ["C1"], ["C1"]]


def test_onedrive_engine_retries_a_throttled_upload():
    upload = _Fails([_http(429)], {"id": "d1", "name": "f.txt"})
    graph = SimpleNamespace(upload_small_file_to_drive=upload)
    engine = onedrive_restore.OneDriveRestoreEngine(
        graph, SimpleNamespace(id="r"), "drive-1", "t", onedrive_restore.Mode.SEPARATE_FOLDER)

    async def blob(item):
        return b"x"
    engine._read_blob_bytes = blob
    item = SimpleNamespace(id="i", external_id="f", name="f.txt", content_size=1, folder_path=None,
                           extra_data={})
    summary = asyncio.run(engine.run([item]))
    assert (summary["created"], summary["failed"]) == (1, 0), summary["items"]
    assert upload.calls == 2


def test_entra_engine_retries_a_limiter_held_patch(monkeypatch):
    engine = entra_restore.EntraRestoreEngine(SimpleNamespace(), SimpleNamespace(), sections=None)

    async def sieve(item_type, items):
        return {it.external_id: (True, None) for it in items}
    patch = _Fails([ProviderDeferred(None, 5)])
    engine._sieve_section = sieve
    engine._patch_dispatch = patch
    item = SimpleNamespace(id="i", external_id="u1", item_type="ENTRA_DIR_USER", extra_data={"raw": {}})
    summary = asyncio.run(engine.run([item]))
    assert (summary["updated"], summary["failed"]) == (1, 0), summary["items"]
    assert patch.calls == 2 and len(summary["items"]) == 1


def test_archive_engine_retries_a_throttled_import(monkeypatch):
    async def session(gc, mailbox_id, **kw):
        return ("https://o/import", "2999-01-01T00:00:00Z")
    imp = _Fails([_http(429)], {"itemId": "NEW"})
    monkeypatch.setattr(archive_graph, "create_import_session", session)
    monkeypatch.setattr(archive_graph, "import_item", imp)

    async def dl(it):
        return b"blob"
    items = [SimpleNamespace(external_id=x, parent_external_id="F", extra_data={"mailbox_id": "M"})
             for x in "ab"]
    out = asyncio.run(archive_restore.ArchiveRestoreEngine(object(), download_blob=dl, post_json=None).run(items))
    assert out == {"created": 2, "failed": 0} and imp.calls == 3


def test_job_cancelled_reads_the_job_status(monkeypatch):
    main = _worker_module()
    status = {"value": "RUNNING"}

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def get(self, model, key):
            return SimpleNamespace(status=SimpleNamespace(name=status["value"]))
    monkeypatch.setattr(main, "async_session_factory", Session)
    assert asyncio.run(main._job_cancelled(uuid.uuid4())) is False
    status["value"] = "CANCELLING"
    assert asyncio.run(main._job_cancelled(uuid.uuid4())) is True


# ── no duplicate creates: a 5xx may mean Microsoft DID create the item, so a create is resent
#    only on a throttle (429 / limiter hold); a PATCH (idempotent) may still be resent on 5xx ──

def _mail_items(monkeypatch, n=1):
    async def raw(item, reader):
        return {"internetMessageId": f"<{item.external_id}@x>", "subject": "s"}
    monkeypatch.setattr(mail_restore, "load_mail_raw", raw)
    monkeypatch.setattr(mail_restore, "email_blob_reader", lambda *a, **k: None)
    return [SimpleNamespace(id=f"i{i}", external_id=f"m{i}", item_type="EMAIL", folder_path="/Inbox",
                            extra_data={}, tenant_id="t") for i in range(n)]


def _mail_graph(create, patch=None, attach=None, find=None):
    async def ok(*a, **k):
        return None

    async def none_found(*a, **k):
        return []
    return SimpleNamespace(json_create_non_draft_message=create, patch_sender_extended_properties=patch or ok,
                           patch_original_timestamps=ok, post_small_attachment=attach or ok,
                           find_messages_by_internet_message_id=find or none_found)


@pytest.mark.parametrize("status,sends,created", [(503, 2, 1), (500, 2, 1), (429, 2, 1), (400, 1, 0)])
def test_mail_create_resent_on_429_or_on_5xx_when_not_in_the_folder(monkeypatch, status, sends, created):
    items = _mail_items(monkeypatch)
    create = _Fails([_http(status)], "new-id")
    summary = asyncio.run(_mail_engine(_mail_graph(create)).run(items))
    assert create.calls == sends
    assert (summary["created"], summary["failed"]) == (created, 1 - created), summary["items"]


def test_mail_create_5xx_that_landed_is_not_resent(monkeypatch):
    """Microsoft 503'd the create but made the message: found by internetMessageId (created just now,
    not by this job) → no 2nd copy; sender/timestamps are restored on the found message."""
    from datetime import datetime, timezone
    items = _mail_items(monkeypatch)
    create = _Fails([_http(503)], "new-id")
    patched, asked = [], []

    async def find(user, folder, imid):
        asked.append((folder, imid))
        return [{"id": "landed-id", "createdDateTime": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")},
                {"id": "old-copy", "createdDateTime": "2020-01-01T00:00:00Z"}]

    async def patch(user, mid, **k):
        patched.append(mid)
    summary = asyncio.run(_mail_engine(_mail_graph(create, patch=patch, find=find)).run(items))
    assert create.calls == 1 and asked == [("folder-1", "<m0@x>")]
    assert (summary["created"], summary["failed"]) == (1, 0) and patched == ["landed-id"]


def test_mail_create_5xx_every_time_is_failed_unconfirmed(monkeypatch):
    monkeypatch.setenv("MAIL_CREATE_UNCONFIRMED_RESENDS", "2")
    items = _mail_items(monkeypatch)
    create = _Fails([_http(503)] * 5, "new-id")
    summary = asyncio.run(_mail_engine(_mail_graph(create)).run(items))
    assert create.calls == 3 and (summary["created"], summary["failed"]) == (0, 1)
    assert "create_unconfirmed" in summary["items"][0]["reason"]


def _stored_mail_item():
    import base64
    raw = b'{"@odata.type":"#microsoft.graph.message","subject":"attached"}'
    return SimpleNamespace(name="a", blob_path=None, content_size=len(raw), extra_data={
        "attachment_kind": "#microsoft.graph.itemAttachment",
        "inline_b64": base64.b64encode(raw).decode("ascii"),
    })


def test_mail_attachment_without_content_is_not_posted():
    attach = _Fails([])
    engine = _mail_engine(_mail_graph(None, attach=attach))
    att = _stored_mail_item()
    del att.extra_data["inline_b64"]
    assert asyncio.run(engine._replay_attachments("new-id", [att])) == 1
    assert attach.calls == 0


def test_mail_attachment_5xx_is_not_resent():
    attach = _Fails([_http(503)])
    engine = _mail_engine(_mail_graph(None, attach=attach))
    att = _stored_mail_item()
    assert asyncio.run(engine._replay_attachments("new-id", [att])) == 1
    assert attach.calls == 1


def test_mail_attachment_429_is_resent():
    attach = _Fails([_http(429)])
    engine = _mail_engine(_mail_graph(None, attach=attach))
    att = _stored_mail_item()
    assert asyncio.run(engine._replay_attachments("new-id", [att])) == 0
    assert attach.calls == 2


def test_mail_sender_patch_5xx_is_still_resent(monkeypatch):
    items = _mail_items(monkeypatch)
    patch = _Fails([_http(503)])
    summary = asyncio.run(_mail_engine(_mail_graph(_Fails([], "new-id"), patch=patch)).run(items))
    assert patch.calls == 2 and summary["created"] == 1


def _entra_engine(exists):
    engine = entra_restore.EntraRestoreEngine(SimpleNamespace(), SimpleNamespace(), sections=None)

    async def sieve(item_type, items):
        return {it.external_id: (exists, None) for it in items}
    engine._sieve_section = sieve
    item = SimpleNamespace(id="i", external_id="g1", item_type="ENTRA_DIR_GROUP", extra_data={"raw": {}})
    return engine, item


@pytest.mark.parametrize("status,sends,created", [(503, 1, 0), (429, 2, 1)])
def test_entra_create_is_resent_only_on_429(status, sends, created):
    engine, item = _entra_engine(exists=False)
    create = _Fails([_http(status)], "new-id")
    engine._create_dispatch = create
    summary = asyncio.run(engine.run([item]))
    assert create.calls == sends
    assert (summary["created"], summary["failed"]) == (created, 1 - created), summary["items"]


def test_entra_patch_5xx_is_still_resent():
    engine, item = _entra_engine(exists=True)
    patch = _Fails([_http(503)])
    engine._patch_dispatch = patch
    summary = asyncio.run(engine.run([item]))
    assert patch.calls == 2 and summary["updated"] == 1


def _batch_post(statuses):
    async def post(url, payload):
        return {"responses": [{"id": r["id"], "status": s, "body": {}}
                              for r, s in zip(payload["requests"], statuses)]}
    return post


def test_entra_sieve_treats_an_unanswered_lookup_as_existing():
    # A 5xx / 429 on the existence GET does not prove absence: treating it as absent re-created
    # (duplicated) a live group. Only a 404 means "create".
    from shared import graph_entra
    spec = entra_restore.SECTION_SPECS["ENTRA_DIR_GROUP"]
    graph = SimpleNamespace(_post=_batch_post([200, 404, 503, 429]))
    out = asyncio.run(graph_entra.sieve_existence(graph, spec, ["a", "b", "c", "d"]))
    assert out == {"a": True, "b": False, "c": True, "d": True}


def test_entra_security_sieve_treats_an_unanswered_lookup_as_existing():
    engine = entra_restore.EntraRestoreEngine(SimpleNamespace(_post=_batch_post([503, 404])),
                                              SimpleNamespace(), sections=None)
    items = [SimpleNamespace(external_id=x, extra_data={"_sec_bucket": "Conditional Access"}) for x in "ab"]
    out = asyncio.run(engine._sieve_security_buckets(items))
    assert (out["a"][0], out["b"][0]) == (True, False)


def test_in_place_event_create_carries_a_stable_transaction_id():
    # Graph's event transactionId makes a resent create idempotent: one id per (job, item).
    main = _worker_module()
    worker, session, items, _, _ = _calendar_setup(main, [])
    seen = []

    async def create(user, payload, **kw):
        seen.append(kw.get("transaction_id"))
        return {"id": "new"}
    graph = SimpleNamespace(GRAPH_URL="https://graph.microsoft.com/v1.0", create_calendar_event=create)

    async def gc(tenant):
        return graph
    worker.get_graph_client = gc
    restore_passes.bind_job("job-1", None)
    for _ in range(2):
        asyncio.run(worker.restore_in_place(session, items, {}, {}))
    assert all(seen) and seen[0] != seen[1] and seen[:2] == seen[2:]


# ── Job progress: each engine counts an item once, when it reaches its outcome ──

def _counted(make_coro):
    async def go():
        restore_passes.bind_job("job", None)
        out = await make_coro()
        return out, restore_passes.items_done()
    return asyncio.run(go())


def test_engines_count_each_item_once_for_job_progress(monkeypatch):
    # mail: 2 messages, one limiter-held then created
    async def raw(item, reader):
        return {"internetMessageId": f"<{item.external_id}@x>", "subject": "s"}
    monkeypatch.setattr(mail_restore, "load_mail_raw", raw)
    monkeypatch.setattr(mail_restore, "email_blob_reader", lambda *a, **k: None)

    async def patch(*a, **k):
        return None
    graph = SimpleNamespace(json_create_non_draft_message=_Fails([ProviderDeferred(None, 30)], "new-id"),
                            patch_sender_extended_properties=patch, patch_original_timestamps=patch)
    mails = [SimpleNamespace(id=f"i{i}", external_id=f"m{i}", item_type="EMAIL", folder_path="/Inbox",
                             extra_data={}, tenant_id="t") for i in range(2)]
    assert _counted(lambda: _mail_engine(graph).run(mails))[1] == 2

    # contacts: 3 contacts in one $batch, one 429 then created
    class Batch:
        n = 0

        def __init__(self, graph):
            pass

        async def batch(self, reqs):
            Batch.n += 1
            return {r.id: BatchResponse(r.id, 429 if Batch.n == 1 and r.body["displayName"] == "C1" else 201,
                                        {"Retry-After": "0"}, {}) for r in reqs}

    async def no_wait(_s):
        return None
    monkeypatch.setattr(contact_restore, "BatchClient", Batch)
    monkeypatch.setattr(contact_restore.asyncio, "sleep", no_wait)

    class CGraph:
        async def list_contact_folders(self, user_id, **k):
            return []

        async def create_contact_folder(self, user_id, name, **k):
            return {"id": "folder-1"}

        clean_contact_payload = staticmethod(lambda p: p)
    ct = contact_restore.ContactRestoreEngine(
        CGraph(), SimpleNamespace(id="r"), mode=contact_restore.MODE_SEPARATE, graph_user_id="u",
        worker_id="test", separate_folder_root="Restored", max_retries=1)
    contacts = [SimpleNamespace(id=str(i), external_id=f"c{i}", name=f"C{i}", folder_path="Contacts",
                                extra_data={"raw": {"displayName": f"C{i}"}}) for i in range(3)]
    assert _counted(lambda: ct.run(contacts))[1] == 3

    # OneDrive: 2 files, one 429 then uploaded
    od = onedrive_restore.OneDriveRestoreEngine(
        SimpleNamespace(upload_small_file_to_drive=_Fails([_http(429)], {"id": "d1", "name": "f.txt"})),
        SimpleNamespace(id="r"), "drive-1", "t", onedrive_restore.Mode.SEPARATE_FOLDER)

    async def blob(item):
        return b"x"
    od._read_blob_bytes = blob
    files = [SimpleNamespace(id=f"i{i}", external_id=f"f{i}", name=f"f{i}.txt", content_size=1, folder_path=None,
                             extra_data={}) for i in range(2)]
    assert _counted(lambda: od.run(files))[1] == 2

    # Entra: 1 user, limiter-held PATCH then updated
    en = entra_restore.EntraRestoreEngine(SimpleNamespace(), SimpleNamespace(), sections=None)

    async def sieve(item_type, items):
        return {it.external_id: (True, None) for it in items}
    en._sieve_section, en._patch_dispatch = sieve, _Fails([ProviderDeferred(None, 5)])
    user = SimpleNamespace(id="i", external_id="u1", item_type="ENTRA_DIR_USER", extra_data={"raw": {}})
    assert _counted(lambda: en.run([user]))[1] == 1

    # archive: per-item loop over ThrottlePasses, one 429 then imported
    async def session(gc, mailbox_id, **kw):
        return ("https://o/import", "2999-01-01T00:00:00Z")
    monkeypatch.setattr(archive_graph, "create_import_session", session)
    monkeypatch.setattr(archive_graph, "import_item", _Fails([_http(429)], {"itemId": "NEW"}))

    async def dl(it):
        return b"blob"
    arch = [SimpleNamespace(external_id=x, parent_external_id="F", extra_data={"mailbox_id": "M"}) for x in "ab"]
    assert _counted(lambda: archive_restore.ArchiveRestoreEngine(object(), download_blob=dl, post_json=None).run(arch))[1] == 2


def test_worker_reports_item_progress_while_the_handler_runs():
    """process_restore_message runs report_progress (same job context, so the engines' counts reach it)
    for the whole handler call and stops it after; progress writes go through a forward-only writer."""
    src = (_DIR / "main.py").read_text()
    bind, call = src.index("bind_job(job_id, lambda: _job_cancelled(job_id)"), src.index("result = await handler(")
    block = src[bind:call + 200]
    assert "report_progress(" in block and "len(items_to_restore)" in block
    assert "_job_progress_writer(job_id)" in block and ".cancel()" in src[call:call + 400]
    w = src[src.index("def _job_progress_writer"):][:900]
    assert "progress_pct or 0) < pct" in w and "items_processed" in w


# ── Real tenant 2026-12-09 (2,560-message shared restore under sustained throttling): the target folder
#    lookup got a 429, ensure_mail_folder_path swallowed it as "no folder", and 2,240 messages failed as
#    target_archive_not_provisioned. A throttled folder step must wait and retry like any write. ──

def test_mail_folder_step_waits_out_throttling_and_restores_every_message(monkeypatch, no_waits):
    items = _mail_items(monkeypatch, n=3)
    calls = []

    async def ensure(user, tier, path):
        calls.append(path)
        if len(calls) <= 2:
            raise _http(429, retry_after="7")
        return "folder-1"
    create = _Fails([], "new-id")
    graph = _mail_graph(create)
    graph.ensure_mail_folder_path = ensure
    engine = mail_restore.MailRestoreEngine(graph, SimpleNamespace(external_id="u", tenant_id="t"),
                                            mail_restore.MODE_SEPARATE)
    summary = asyncio.run(engine.run(items))
    assert (summary["created"], summary["failed"]) == (3, 0), summary["items"]
    assert len(calls) == 3 and 7.0 in no_waits          # waited Microsoft's Retry-After, then retried


def test_mail_folder_step_gives_up_with_an_honest_reason(monkeypatch, no_waits):
    monkeypatch.setenv("RESTORE_THROTTLE_PASSES", "2")
    items = _mail_items(monkeypatch, n=2)

    async def ensure(user, tier, path):
        raise _http(429)
    graph = _mail_graph(_Fails([], "new-id"))
    graph.ensure_mail_folder_path = ensure
    engine = mail_restore.MailRestoreEngine(graph, SimpleNamespace(external_id="u", tenant_id="t"),
                                            mail_restore.MODE_SEPARATE)
    summary = asyncio.run(engine.run(items))
    assert (summary["created"], summary["failed"]) == (0, 2)
    assert all(i["reason"].startswith("folder_unavailable") for i in summary["items"]), summary["items"]


def test_ensure_mail_folder_path_raises_a_throttle_instead_of_returning_none():
    """Only a 404 on the tier root means "not provisioned"; a 429 / 5xx must reach the caller."""
    from shared.graph_client import GraphClient
    gc = GraphClient.__new__(GraphClient)
    gc._mail_folder_path_cache = {}

    async def _get(url, *a, **k):
        raise _http(429)
    gc._get = _get
    with pytest.raises(httpx.HTTPStatusError):
        asyncio.run(gc.ensure_mail_folder_path("u", "primary", "/A/B"))

    async def _get404(url, *a, **k):
        raise _http(404)
    gc._get = _get404
    assert asyncio.run(gc.ensure_mail_folder_path("u", "archive", "")) is None


# ── Real tenant 2026-12-10 (job 3cc75783, 2,560-message shared restore under a 90-min throttle): the
#    folder lookup was throttled past retry_throttled's ~30 s and 800 messages failed folder_unavailable
#    at once. A throttled folder lookup parks its messages for a later pass, which looks it up again. ──

def test_mail_folder_throttled_past_the_lookup_budget_defers_its_messages_to_a_later_pass(monkeypatch, no_waits):
    items = _mail_items(monkeypatch, n=3)
    calls = []

    async def ensure(user, tier, path):
        calls.append(path)
        if len(calls) <= 6:   # > RESTORE_THROTTLE_PASSES (5): retry_throttled gives up in pass 1
            raise ProviderDeferred(None, 3, status=429)
        return "folder-1"
    create = _Fails([], "new-id")
    graph = _mail_graph(create)
    graph.ensure_mail_folder_path = ensure
    engine = mail_restore.MailRestoreEngine(graph, SimpleNamespace(external_id="u", tenant_id="t"),
                                            mail_restore.MODE_SEPARATE)
    summary = asyncio.run(engine.run(items))
    assert (summary["created"], summary["failed"]) == (3, 0), summary["items"]
    assert create.calls == 3 and len(calls) == 7     # one create per message, no duplicates


def test_mail_folder_real_error_still_fails_its_messages_once(monkeypatch, no_waits):
    items = _mail_items(monkeypatch, n=2)
    calls = []

    async def ensure(user, tier, path):
        calls.append(path)
        raise _http(404)
    graph = _mail_graph(_Fails([], "new-id"))
    graph.ensure_mail_folder_path = ensure
    engine = mail_restore.MailRestoreEngine(graph, SimpleNamespace(external_id="u", tenant_id="t"),
                                            mail_restore.MODE_SEPARATE)
    summary = asyncio.run(engine.run(items))
    assert (summary["created"], summary["failed"]) == (0, 2)
    assert all(i["reason"].startswith("folder_unavailable") for i in summary["items"]), summary["items"]
    assert len(calls) == 1 and no_waits == []          # not retried, not deferred


def test_group_profile_recovery_preserves_access_and_reports_owner_review():
    from unittest.mock import AsyncMock
    main = _worker_module()
    worker, session, items, _, resource = _calendar_setup(main, [], rtype="M365_GROUP")
    graph = SimpleNamespace(GRAPH_URL="https://graph.invalid", _patch=AsyncMock())
    worker.get_graph_client = AsyncMock(return_value=graph)
    items[0].item_type = "GROUP_PROFILE"
    items[0].extra_data = {"raw": {"displayName": "Recovered", "mailEnabled": True,
                                   "securityEnabled": False, "description": None}}
    items[1].item_type = "GROUP_OWNER"
    result = asyncio.run(worker.restore_in_place(session, items, {}, {}))
    assert (result["restored_count"], result["failed_count"]) == (1, 1)
    assert any("membership" in note for note in result["manual_actions"])
    graph._patch.assert_awaited_once_with(f"{graph.GRAPH_URL}/groups/{resource.external_id}",
                                          {"displayName": "Recovered"})
