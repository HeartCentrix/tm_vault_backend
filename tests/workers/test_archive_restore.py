"""In-place ARCHIVE restore engine (workers/restore-worker/archive_restore.py).

Restores opaque MAPI blobs verbatim into a mailbox via a reused Graph import
session. No network: archive_graph.create_import_session / import_item are
monkeypatched; the blob download + import POST are injected fakes.

workers/restore-worker has a hyphen, so it's put on sys.path and imported
directly (same pattern as test_mail_item_attachment.py)."""
from __future__ import annotations

import pathlib
import sys

import pytest

_ROOT = pathlib.Path(__file__).resolve().parents[2]
_WORKER = _ROOT / "workers" / "restore-worker"
for _p in (str(_ROOT), str(_WORKER)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import archive_restore as ar  # noqa: E402
from shared import archive_graph  # noqa: E402


class _Item:
    def __init__(self, ext_id, folder_id, mailbox_id="MBX", blob=b"OPAQUE"):
        self.external_id = ext_id
        self.parent_external_id = folder_id
        self.extra_data = {"mailbox_id": mailbox_id, "opaque": True}
        self._blob = blob


def _dl(item):
    async def _inner(it):
        return it._blob
    return _inner


# ── pure helpers ─────────────────────────────────────────────────────────

def test_resolve_target_mailbox_id_from_extra_data():
    items = [_Item("a", "f", mailbox_id="MBX:arch@t")]
    assert ar.resolve_target_mailbox_id(items) == "MBX:arch@t"
    # absent -> None
    bad = type("X", (), {"extra_data": {}})()
    assert ar.resolve_target_mailbox_id([bad]) is None


def test_parse_expiry_handles_z_and_bad():
    assert ar._parse_expiry("2026-07-14T19:00:00Z") is not None
    assert ar._parse_expiry(None) is None
    assert ar._parse_expiry("not-a-date") is None


# ── engine ───────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_run_creates_one_session_and_imports_each_blob(monkeypatch):
    sessions = []
    imports = []

    async def _fake_session(gc, mailbox_id, **kw):
        sessions.append(mailbox_id)
        return ("https://outlook.office365.com/import?t=1", "2999-01-01T00:00:00Z")

    async def _fake_import(post_json, url, folder_id, blob, **kw):
        imports.append((url, folder_id, blob, kw.get("mode")))
        return {"itemId": "NEW", "changeKey": "CK"}

    monkeypatch.setattr(archive_graph, "create_import_session", _fake_session)
    monkeypatch.setattr(archive_graph, "import_item", _fake_import)

    items = [_Item("a", "F1"), _Item("b", "F2")]
    eng = ar.ArchiveRestoreEngine(object(), download_blob=_dl(None), post_json=None)
    out = await eng.run(items)

    assert out == {"created": 2, "failed": 0}
    assert sessions == ["MBX"]          # ONE session reused for both items
    assert [i[1] for i in imports] == ["F1", "F2"]   # each into its origin folder
    assert all(i[3] == "create" for i in imports)


@pytest.mark.asyncio
async def test_run_counts_failures_and_keeps_going(monkeypatch):
    async def _fake_session(gc, mailbox_id, **kw):
        return ("https://o/import", "2999-01-01T00:00:00Z")

    async def _fake_import(post_json, url, folder_id, blob, **kw):
        if folder_id == "BOOM":
            raise RuntimeError("import 500")
        return {"itemId": "x"}

    monkeypatch.setattr(archive_graph, "create_import_session", _fake_session)
    monkeypatch.setattr(archive_graph, "import_item", _fake_import)

    items = [
        _Item("ok", "F1"),
        _Item("nofolder", None),      # no folder -> failed, no import attempted
        _Item("boom", "BOOM"),        # import raises -> failed
        _Item("empty", "F2", blob=b""),  # empty blob -> failed
    ]
    eng = ar.ArchiveRestoreEngine(object(), download_blob=_dl(None))
    out = await eng.run(items)
    assert out["created"] == 1 and out["failed"] == 3


@pytest.mark.asyncio
async def test_run_no_mailbox_id_fails_all(monkeypatch):
    called = []
    monkeypatch.setattr(archive_graph, "create_import_session",
                        lambda *a, **k: called.append(1))
    bad = type("X", (), {"extra_data": {}, "parent_external_id": "F"})()
    eng = ar.ArchiveRestoreEngine(object(), download_blob=_dl(None))
    out = await eng.run([bad])
    assert out["created"] == 0 and out["failed"] == 1
    assert not called  # never opened a session with no target mailbox


@pytest.mark.asyncio
async def test_run_refreshes_session_before_expiry(monkeypatch):
    created_sessions = []

    async def _fake_session(gc, mailbox_id, **kw):
        # first session already expired -> forces a refresh before item 1
        exp = "2000-01-01T00:00:00Z" if not created_sessions else "2999-01-01T00:00:00Z"
        created_sessions.append(exp)
        return (f"https://o/import?n={len(created_sessions)}", exp)

    async def _fake_import(post_json, url, folder_id, blob, **kw):
        return {"itemId": "x"}

    monkeypatch.setattr(archive_graph, "create_import_session", _fake_session)
    monkeypatch.setattr(archive_graph, "import_item", _fake_import)

    eng = ar.ArchiveRestoreEngine(object(), download_blob=_dl(None))
    out = await eng.run([_Item("a", "F1")])
    assert out == {"created": 1, "failed": 0}
    assert len(created_sessions) == 2  # initial (expired) + one refresh


@pytest.mark.asyncio
async def test_post_json_no_auth_sends_no_authorization_header():
    import httpx
    seen = {}

    def _handler(request: httpx.Request) -> httpx.Response:
        seen["auth"] = request.headers.get("Authorization")
        seen["body"] = request.read()
        return httpx.Response(200, json={"itemId": "OK"})

    transport = httpx.MockTransport(_handler)
    res = await ar.post_json_no_auth(
        "https://outlook.office365.com/import?t=1", {"FolderId": "F", "Data": "x"},
        _client_transport=transport,
    )
    assert res == {"itemId": "OK"}
    assert seen["auth"] is None  # preauthenticated URL -> no Authorization header
    assert b"FolderId" in seen["body"]


# ── restore to a NAMED folder in the user's PRIMARY (active) mailbox ────────

@pytest.mark.asyncio
async def test_run_target_folder_lands_in_primary_named_folder(monkeypatch):
    """recover-to-a-separate-folder: the archived items go into a NEW folder we
    create in the ACTIVE (primary) mailbox, NOT their origin archive folder.
    (The in-place archive has no folder-create API.)"""
    imports = []
    sessions = []

    async def _fake_session(gc, mailbox_id, **kw):
        sessions.append(mailbox_id)
        return ("https://o/import", "2999-01-01T00:00:00Z")

    async def _fake_import(post_json, url, folder_id, blob, **kw):
        imports.append(folder_id)
        return {"itemId": "x"}

    async def _fake_primary(gc, user_id, **kw):
        return "MBX:primary"

    async def _fake_list(gc, mailbox_id, **kw):
        # I/E listing of the PRIMARY mailbox includes our just-created folder.
        return [{"displayName": "dddd", "id": "IE_DDDD"}]

    monkeypatch.setattr(archive_graph, "create_import_session", _fake_session)
    monkeypatch.setattr(archive_graph, "import_item", _fake_import)
    monkeypatch.setattr(archive_graph, "get_primary_mailbox_id", _fake_primary)
    monkeypatch.setattr(archive_graph, "list_archive_folders", _fake_list)

    class _GC:
        GRAPH_URL = "https://graph.microsoft.com/v1.0"
        async def _post(self, url, body):
            return {"id": "STD_DDDD"}

    items = [_Item("a", "origin1"), _Item("b", "origin2")]
    eng = ar.ArchiveRestoreEngine(_GC(), download_blob=_dl(None))
    out = await eng.run(items, target_folder="dddd", user_id="user-1")

    assert out == {"created": 2, "failed": 0}
    assert sessions == ["MBX:primary"]        # session opened on the PRIMARY mailbox
    assert imports == ["IE_DDDD", "IE_DDDD"]  # both into the named folder, not origin


@pytest.mark.asyncio
async def test_run_target_folder_unavailable_fails_cleanly(monkeypatch):
    async def _fake_primary(gc, user_id, **kw):
        return None  # no primary mailbox -> can't prepare target
    monkeypatch.setattr(archive_graph, "get_primary_mailbox_id", _fake_primary)

    class _GC:
        GRAPH_URL = "https://graph.microsoft.com/v1.0"
        async def _post(self, url, body):
            return {"id": "X"}

    eng = ar.ArchiveRestoreEngine(_GC(), download_blob=_dl(None))
    out = await eng.run([_Item("a", "F1")], target_folder="dddd", user_id="u1")
    assert out["created"] == 0 and out["failed"] == 1


@pytest.mark.asyncio
async def test_post_json_no_auth_waits_out_a_429_and_resends(monkeypatch):
    # Real tenant 2026-12-09: archive export staging got 429 (IncomingBytes) mid-run and
    # failed 905 of 1,355 items; a 429 means the import was not taken, so it is resent.
    import httpx
    import shared.archive_export as ae
    calls, slept = [], []

    async def _sleep(s):
        slept.append(s)
    monkeypatch.setattr(ae.asyncio, "sleep", _sleep)

    def _handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        if len(calls) < 3:
            return httpx.Response(429, headers={"Retry-After": "7"}, json={"error": {"code": "ApplicationThrottled"}})
        return httpx.Response(200, json={"itemId": "OK"})

    res = await ar.post_json_no_auth("https://outlook.office365.com/import?t=1", {"Data": "x"},
                                     _client_transport=httpx.MockTransport(_handler))
    assert res == {"itemId": "OK"}
    assert len(calls) == 3 and slept == [7.0, 7.0]


@pytest.mark.asyncio
async def test_post_json_no_auth_gives_up_after_bounded_429s(monkeypatch):
    import httpx
    import shared.archive_export as ae

    async def _sleep(s):
        pass
    monkeypatch.setattr(ae.asyncio, "sleep", _sleep)
    monkeypatch.setenv("GRAPH_WRITE_429_RETRIES", "2")
    transport = httpx.MockTransport(lambda r: httpx.Response(429, headers={"Retry-After": "1"}))
    with pytest.raises(httpx.HTTPStatusError):
        await ar.post_json_no_auth("https://outlook.office365.com/import?t=1", {"Data": "x"},
                                   _client_transport=transport)


# ── A 5xx / timeout on an import may still have created the item (live 2026-12-09: Microsoft 503'd
#    1 of 1,355 imports; a repeat import of the same blob makes a 2nd copy). After such an error the
#    engine looks for an item created in the folder since just before the send that this job did not
#    make: found → counted created, not resent; none → resent (bounded). ──

import httpx  # noqa: E402
from datetime import datetime, timezone  # noqa: E402


def _http(status):
    req = httpx.Request("POST", "https://o/import")
    return httpx.HTTPStatusError(f"{status}", request=req, response=httpx.Response(status, request=req))


def _fakes(monkeypatch, outcomes, folder_items):
    """outcomes: per import call, an exception to raise, or None = success. A failed import whose
    outcome is the string 'landed' raises a 503 but the item exists in the folder."""
    calls = []

    async def _session(gc, mailbox_id, **kw):
        return ("https://o/import", "2999-01-01T00:00:00Z")

    async def _import(post_json, url, folder_id, blob, **kw):
        n = len(calls)
        calls.append(folder_id)
        out = outcomes[n] if n < len(outcomes) else None
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if out == "landed":
            folder_items.append({"id": f"NEW{n}", "createdDateTime": now})
            raise _http(503)
        if out is not None:
            raise out
        folder_items.append({"id": f"NEW{n}", "createdDateTime": now})
        return {"itemId": f"NEW{n}", "changeKey": "CK"}

    async def _list(gc, mailbox_id, folder_id, **kw):
        return list(folder_items)

    monkeypatch.setattr(archive_graph, "create_import_session", _session)
    monkeypatch.setattr(archive_graph, "import_item", _import)
    monkeypatch.setattr(archive_graph, "list_archive_items", _list)
    monkeypatch.setenv("ARCHIVE_IMPORT_UNCONFIRMED_BACKOFF_S", "0")
    return calls


@pytest.mark.asyncio
async def test_import_503_that_landed_is_counted_created_not_resent(monkeypatch):
    folder = [{"id": "OLD", "createdDateTime": "2020-01-01T00:00:00Z"}]
    calls = _fakes(monkeypatch, [None, "landed", None], folder)
    out = await ar.ArchiveRestoreEngine(object(), download_blob=_dl(None)).run(
        [_Item("a", "F"), _Item("b", "F"), _Item("c", "F")])
    assert out == {"created": 3, "failed": 0}
    assert len(calls) == 3                       # b was not resent
    assert len(folder) == 4                      # OLD + a, b, c: no duplicate


@pytest.mark.asyncio
async def test_import_503_that_did_not_land_is_resent_once(monkeypatch):
    folder = []
    calls = _fakes(monkeypatch, [None, _http(503), None], folder)
    out = await ar.ArchiveRestoreEngine(object(), download_blob=_dl(None)).run(
        [_Item("a", "F"), _Item("b", "F")])
    assert out == {"created": 2, "failed": 0}
    assert len(calls) == 3 and len(folder) == 2  # b resent once, one copy each


@pytest.mark.asyncio
async def test_import_timeout_that_did_not_land_is_resent(monkeypatch):
    folder = []
    calls = _fakes(monkeypatch, [httpx.ReadTimeout("t"), None], folder)
    out = await ar.ArchiveRestoreEngine(object(), download_blob=_dl(None)).run([_Item("a", "F")])
    assert out == {"created": 1, "failed": 0} and len(calls) == 2


@pytest.mark.asyncio
async def test_import_503_every_time_fails_after_bounded_resends(monkeypatch):
    monkeypatch.setenv("ARCHIVE_IMPORT_UNCONFIRMED_RESENDS", "2")
    folder = []
    calls = _fakes(monkeypatch, [_http(503)] * 10, folder)
    out = await ar.ArchiveRestoreEngine(object(), download_blob=_dl(None)).run([_Item("a", "F")])
    assert out == {"created": 0, "failed": 1}
    assert len(calls) == 3                       # first send + 2 resends
    assert folder == []


@pytest.mark.asyncio
async def test_import_400_is_failed_without_a_folder_check(monkeypatch):
    folder = []
    calls = _fakes(monkeypatch, [_http(400)], folder)

    async def _no_list(*a, **k):
        raise AssertionError("a 400 must not trigger the folder check")

    monkeypatch.setattr(archive_graph, "list_archive_items", _no_list)
    out = await ar.ArchiveRestoreEngine(object(), download_blob=_dl(None)).run([_Item("a", "F")])
    assert out == {"created": 0, "failed": 1} and len(calls) == 1


@pytest.mark.asyncio
async def test_failed_archive_items_are_named_for_the_job_result(monkeypatch):
    from shared import restore_passes
    restore_passes.bind_job("job-1", None)

    async def _fake_session(gc, mailbox_id, **kw):
        return ("https://o/import", "2999-01-01T00:00:00Z")

    async def _fake_import(post_json, url, folder_id, blob, **kw):
        if folder_id == "BOOM":
            raise RuntimeError("import 400")
        return {"itemId": "x"}

    monkeypatch.setattr(archive_graph, "create_import_session", _fake_session)
    monkeypatch.setattr(archive_graph, "import_item", _fake_import)

    items = [_Item("ok", "F1"), _Item("nofolder", None), _Item("boom", "BOOM"), _Item("empty", "F2", blob=b"")]
    for n, it in enumerate(items):
        it.id, it.name = f"i{n}", f"Subject {n}"
    out = await ar.ArchiveRestoreEngine(object(), download_blob=_dl(None)).run(items)
    assert out["failed"] == 3
    assert [(f["item_id"], f["external_id"], f["name"]) for f in restore_passes.failed_items()] == [
        ("i1", "nofolder", "Subject 1"), ("i2", "boom", "Subject 2"), ("i3", "empty", "Subject 3")]
    reasons = [f["reason"] for f in restore_passes.failed_items()]
    assert reasons[0] == "no folder" and "import 400" in reasons[1] and reasons[2] == "empty blob"


@pytest.mark.asyncio
async def test_archive_run_with_no_target_mailbox_names_every_item(monkeypatch):
    from shared import restore_passes
    restore_passes.bind_job("job-1", None)
    bad = type("X", (), {"extra_data": {}, "parent_external_id": "F", "id": "i9",
                         "external_id": "e9", "name": "S9"})()
    await ar.ArchiveRestoreEngine(object(), download_blob=_dl(None)).run([bad])
    assert [(f["item_id"], f["reason"]) for f in restore_passes.failed_items()] == [("i9", "no_mailbox_id")]
