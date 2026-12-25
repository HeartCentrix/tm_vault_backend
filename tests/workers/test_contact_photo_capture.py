"""Contact photos: backup captures them (PidLidHasPicture-flagged, changed
contacts only) and stores them as a blob referenced from
extra_data["photo"] = {blob_path, container, sha256, size, contentType}.
"""
from __future__ import annotations

import asyncio
import ast
import hashlib
import importlib.util
import os
import pathlib
import sys
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

_MAIN_PATH = _REPO_ROOT / "workers" / "backup-worker" / "main.py"
_spec = importlib.util.spec_from_file_location("bw_contact_photo", _MAIN_PATH)
_bw = importlib.util.module_from_spec(_spec)  # type: ignore[arg-type]
sys.modules["bw_contact_photo"] = _bw
try:
    _spec.loader.exec_module(_bw)  # type: ignore[union-attr]
except Exception as exc:  # pragma: no cover - import guard
    pytest.skip(f"backup-worker module failed to import: {exc}", allow_module_level=True)

_SRC = _MAIN_PATH.read_text()
HAS_PIC = "Boolean {00062004-0000-0000-C000-000000000046} Id 0x8015"


def _flag(cid, val):
    return {"id": cid, "singleValueExtendedProperties": [{"id": HAS_PIC, "value": val}]}


class _FakeGraph:
    GRAPH_URL = "https://graph.test/v1.0"

    def __init__(self, *, photo_fail=(), list_fail=False):
        self.calls: list = []
        self.photo_calls: list = []
        self.photo_fail = set(photo_fail)
        self.list_fail = list_fail

    async def _get(self, url, params=None):
        self.calls.append((url, dict(params or {})))
        if url.endswith("/contactFolders"):
            return {"value": [{"id": "f1", "displayName": "Vendors"}]}
        if url.endswith("/childFolders"):
            return {"value": []}
        if "/contactFolders/deleteditems/" in url:  # Deleted Items holds no contact here
            return {"value": [], "@odata.deltaLink": url}
        if "/contacts/delta" in url:
            assert "$expand" not in (params or {})
            if "deltatoken=old" in url:  # incremental: only c2 changed, c9 deleted
                if "/contactFolders/" in url:
                    return {"value": [], "@odata.deltaLink": url}
                return {"value": [{"id": "c2", "displayName": "Bea", "parentFolderId": "root"},
                                  {"id": "c9", "@removed": {"reason": "deleted"}}],
                        "@odata.deltaLink": url}
            if "/contactFolders/f1/" in url:
                rows = [{"id": "c4", "displayName": "Dan", "parentFolderId": "f1"}]
            else:
                rows = [{"id": cid, "displayName": n, "parentFolderId": "root"}
                        for cid, n in (("c1", "Ada"), ("c2", "Bea"), ("c3", "Cal"))]
            return {"value": rows, "@odata.deltaLink": url.split("?")[0] + "?$deltatoken=t1"}
        if url.endswith("/users/u1/contacts") or url.endswith("/contactFolders/f1/contacts"):
            if self.list_fail:
                raise RuntimeError("400 Bad Request")
            assert HAS_PIC in params["$expand"] and params["$select"] == "id"
            if url.endswith("/contactFolders/f1/contacts"):
                return {"value": [_flag("c4", "true")]}
            # two pages: c1 flagged on page 1, c2 flagged on page 2, c3 unflagged
            return {"value": [_flag("c1", "true"), _flag("c3", "false"), {"id": "c5"}],
                    "@odata.nextLink": "https://graph.test/v1.0/users/u1/contacts?page=2"}
        if url.endswith("/users/u1/contacts?page=2"):
            assert params is None
            return {"value": [_flag("c2", "True")]}
        raise RuntimeError(f"not in this test: {url}")

    async def get_contact_photo(self, user_id, contact_id):
        self.photo_calls.append(contact_id)
        if contact_id in self.photo_fail:
            raise RuntimeError("404 Not Found")
        return f"JPEG-{contact_id}".encode(), ("image/png" if contact_id == "c4" else None)


class _Store:
    def __init__(self):
        self.saved: dict = {}

    async def __call__(self, sha, data):
        self.saved[sha] = data
        return "backup-mailbox-t1", f"t/r/s/contact_photo_{sha[:40]}"


def _run(g, store, prior=None):
    rows, _d, _e = asyncio.run(_bw._backup_contacts_for_user(
        g, "u1", prior_deltas=prior, photo_store=store))
    return {r[2]: r[3] for r in rows}


def test_full_run_captures_photos_for_flagged_contacts_only():
    g, store = _FakeGraph(), _Store()
    rows = _run(g, store)
    assert sorted(g.photo_calls) == ["c1", "c2", "c4"]
    for cid in ("c1", "c2", "c4"):
        data = f"JPEG-{cid}".encode()
        sha = hashlib.sha256(data).hexdigest()
        assert rows[cid]["photo"] == {
            "blob_path": f"t/r/s/contact_photo_{sha[:40]}",
            "container": "backup-mailbox-t1",
            "sha256": sha,
            "size": len(data),
            "contentType": "image/png" if cid == "c4" else "image/jpeg",
        }
        assert store.saved[sha] == data
    assert "photo" not in rows["c3"]
    assert rows["c1"]["raw"]["displayName"] == "Ada"


def test_incremental_fetches_photos_only_for_changed_contacts():
    g, store = _FakeGraph(), _Store()
    prior = {"__root__": "https://graph.test/v1.0/users/u1/contacts/delta?$deltatoken=old",
             "f1": "https://graph.test/v1.0/users/u1/contactFolders/f1/contacts/delta?$deltatoken=old"}
    rows = _run(g, store, prior)
    assert g.photo_calls == ["c2"]
    assert rows["c2"]["photo"]["sha256"] == hashlib.sha256(b"JPEG-c2").hexdigest()
    assert "photo" not in rows["c9"]
    # f1 had no changed contacts: its HasPicture listing is not walked
    assert not any(u.endswith("/contactFolders/f1/contacts") for u, _ in g.calls)


def test_photo_get_failure_keeps_the_contact_without_photo():
    g, store = _FakeGraph(photo_fail={"c1"}), _Store()
    rows = _run(g, store)
    assert "c1" in rows and "photo" not in rows["c1"]
    assert "photo" in rows["c2"]


def test_listing_failure_keeps_every_contact_without_photo():
    g, store = _FakeGraph(list_fail=True), _Store()
    rows = _run(g, store)
    assert sorted(rows) == ["c1", "c2", "c3", "c4"]
    assert not any("photo" in p for p in rows.values())
    assert g.photo_calls == []


def test_store_failure_keeps_the_contact_without_photo():
    async def broken(sha, data):
        raise RuntimeError("blob down")
    rows = _run(_FakeGraph(), broken)
    assert not any("photo" in p for p in rows.values())


def test_no_changed_contacts_means_no_listing():
    class Quiet(_FakeGraph):
        async def _get(self, url, params=None):
            if "/contacts/delta" in url:
                self.calls.append((url, {}))
                return {"value": [], "@odata.deltaLink": url}
            return await super()._get(url, params)
    g = Quiet()
    _run(g, _Store(), {"__root__": "https://graph.test/v1.0/users/u1/contacts/delta?$deltatoken=old"})
    assert not any(u.endswith("/contacts") for u, _ in g.calls)
    assert g.photo_calls == []


def test_user_contacts_handler_passes_a_photo_store():
    i = _SRC.find('if kind == "USER_CONTACTS":')
    j = _SRC.find('if kind == "USER_CALENDAR":', i)
    assert "photo_store=" in _SRC[i:j]


@pytest.mark.parametrize("full, failure, expected", [
    (True, None, ["c1", "c2", "c4"]),
    (False, None, ["c2"]),
    (True, "photo", ["c2", "c4"]),
    (True, "delta", ["c1", "c2"]),
    (False, "delta", ["c2"]),
    (False, "cycle", ["c2"]),
    (False, "missing_cursor", ["c2"]),
    (False, "expired", ["c2"]),
    (False, "transient", ["c2"]),
])
async def test_contacts_backup_preserves_active_cursors(monkeypatch, full, failure, expected):
    from copy import deepcopy

    # Execute the worker's Contacts branch with synthetic Graph and storage.
    branch = next(node for node in ast.walk(ast.parse(_SRC)) if isinstance(node, ast.If)
                  and ast.unparse(node.test) == "kind == 'USER_CONTACTS'")
    entry = ast.parse("async def capture(self, graph_client, resource, tenant, snapshot, message):\n"
                      "    kind, user_id, ITEM_LIMIT = 'USER_CONTACTS', 'u1', 200\n"
                      "    meta = resource.extra_data\n").body[0]
    entry.body.extend(branch.body)
    scope = vars(_bw).copy()
    exec(compile(ast.fix_missing_locations(ast.Module(body=[entry], type_ignores=[])),
                 "<contacts branch>", "exec"), scope)

    prior = {"__root__": "https://graph.test/v1.0/users/u1/contacts/delta?$deltatoken=old",
             "f1": "https://graph.test/v1.0/users/u1/contactFolders/f1/contacts/delta?$deltatoken=old"}
    resource = SimpleNamespace(id="contact-resource", extra_data={"contacts_deltas": deepcopy(prior)})
    tenant, snapshot = SimpleNamespace(id="tenant"), SimpleNamespace(id="point")
    degraded = []

    class Graph(_FakeGraph):
        async def _get(self, url, params=None):
            if "/contactFolders/f1/contacts/delta" in url:
                from shared.provider_read import ProviderReadError
                if failure == "delta":
                    raise RuntimeError("incomplete enumeration")
                if failure == "cycle":
                    raise ProviderReadError("page_cursor_cycle")
                if failure == "missing_cursor":
                    return {"value": []}
                if failure == "expired":
                    raise _http_error(410)
                if failure == "transient":
                    raise RuntimeError("503 upstream failure, request ID contains 410")
            if "/mailFolders(" in url:
                return {"value": []}
            return await super()._get(url, params)

    graph = Graph(photo_fail={"c1"} if failure == "photo" else ())

    class Session:
        async def get(self, model, rid):
            return resource

        async def commit(self):
            pass

    @asynccontextmanager
    async def session_factory():
        yield Session()

    async def upload(*args, **kwargs):
        return {"success": True}

    monkeypatch.setitem(scope, "async_session_factory", session_factory)
    monkeypatch.setitem(scope, "upload_blob_with_retry", upload)
    tombstoned = []

    async def unseen(snap, seen_ids):   # PG-backed; see test_calendar_contact_tombstones_postgres.py
        tombstoned.append(sorted(seen_ids))
        return [("USER_CONTACT", "gone", "gone", {"raw": {"id": "gone", "@removed": True}}, "Contacts")]
    monkeypatch.setitem(scope, "_unseen_contact_tombstones", unseen)
    monkeypatch.setattr(_bw.azure_storage_manager, "get_shard_for_resource", lambda *_: None)
    async def stamp_degraded(snapshot_id, reason):
        degraded.append(reason)

    worker = SimpleNamespace(worker_id="test", _stamp_snapshot_degraded=stamp_degraded, _note_gaps=AsyncMock())
    rows = await scope["capture"](worker, graph, resource, tenant, snapshot,
                                  {"type": "FULL" if full else "INCREMENTAL"})

    assert sorted(row[2] for row in rows if "photo" in row[3]) == expected
    if failure == "expired":
        prior.pop("f1")
    assert resource.extra_data["contacts_deltas"] == prior
    # Only a complete full walk may read "absent" as "deleted".
    assert ("gone" in {row[2] for row in rows}) == (full and not failure) == bool(tombstoned)
    if failure:
        assert degraded and (failure if full else "delta") in degraded[0]
        assert "contacts_deltas_pending" not in resource.extra_data
    else:
        assert not degraded
        assert resource.extra_data["contacts_deltas_pending_snapshot"] == "point"


def test_graph_client_contact_photo_urls(monkeypatch):
    from shared.graph_client import GraphClient
    g = GraphClient.__new__(GraphClient)
    seen = {}

    async def fake_bytes(url, reason, mailbox=None, with_content_type=False):
        seen["get"] = (url, mailbox, with_content_type)
        return b"x", "image/jpeg"

    async def fake_put(url, content, headers=None):
        seen["put"] = (url, content, headers)
        return {}
    monkeypatch.setattr(g, "_get_bytes_retrying", fake_bytes, raising=False)
    monkeypatch.setattr(g, "_put", fake_put, raising=False)
    assert asyncio.run(g.get_contact_photo("u", "c")) == (b"x", "image/jpeg")
    assert seen["get"] == (f"{GraphClient.GRAPH_URL}/users/u/contacts/c/photo/$value", "u", True)
    asyncio.run(g.put_contact_photo("u", "n", b"img", "image/png"))
    assert seen["put"] == (f"{GraphClient.GRAPH_URL}/users/u/contacts/n/photo/$value",
                           b"img", {"Content-Type": "image/png"})


def _http_error(status):
    import httpx
    req = httpx.Request("GET", "https://graph.test/v1.0/users/u1/contacts/c2/photo/$value")
    return httpx.HTTPStatusError(str(status), request=req, response=httpx.Response(status, request=req))


@pytest.mark.parametrize("exc, reported", [(_http_error(429), True), (_http_error(503), True),
                                            (_http_error(404), False), (RuntimeError("404 Not Found"), False)])
def test_incremental_reports_a_photo_microsoft_throttled(exc, reported):
    """An incremental reads each changed contact once (delta): a throttled photo dropped silently was
    gone for good. Reported, the run settles PARTIAL, its contacts cursor is not promoted and the next
    run reads the contact and its photo again. A photo Microsoft has not got (404) is not a gap."""
    class Throttled(_FakeGraph):
        async def get_contact_photo(self, user_id, contact_id):
            raise exc
    errors = []
    prior = {"__root__": "https://graph.test/v1.0/users/u1/contacts/delta?$deltatoken=old",
             "f1": "https://graph.test/v1.0/users/u1/contactFolders/f1/contacts/delta?$deltatoken=old"}
    rows, _d, _e = asyncio.run(_bw._backup_contacts_for_user(
        Throttled(), "u1", prior_deltas=prior, photo_store=_Store(), enumeration_errors=errors))
    # A throttled photo keeps the contact out of this run: a photo-less row would shadow the
    # older row that holds the photo. A photo Microsoft has not got is written without one.
    assert ("c2" in {r[2] for r in rows}) is not reported
    assert bool(errors) is reported


def test_full_run_keeps_a_contact_whose_photo_was_throttled_out_of_the_snapshot():
    """Real tenant: a full run hit 429 on one photo GET and wrote the contact without it. The full
    run's errors keep the old cursor, so the next incremental never re-read the unchanged contact
    and the photo-less row (newest wins) hid the earlier row that had the photo."""
    class Throttled(_FakeGraph):
        async def get_contact_photo(self, user_id, contact_id):
            if contact_id == "c1":
                raise _http_error(429)
            return await super().get_contact_photo(user_id, contact_id)
    errors = []
    rows, _d, _e = asyncio.run(_bw._backup_contacts_for_user(
        Throttled(), "u1", photo_store=_Store(), enumeration_errors=errors, require_complete=True))
    by_id = {r[2]: r[3] for r in rows}
    assert "c1" not in by_id
    assert "photo" in by_id["c2"] and "photo" in by_id["c4"] and "c3" in by_id
    assert errors


def test_throttled_photo_listing_keeps_that_folders_changed_contacts_out():
    class Throttled(_FakeGraph):
        async def _get(self, url, params=None):
            if url.endswith("/users/u1/contacts"):
                raise _http_error(429)
            return await super()._get(url, params)
    errors = []
    rows, _d, _e = asyncio.run(_bw._backup_contacts_for_user(
        Throttled(), "u1", photo_store=_Store(), enumeration_errors=errors, require_complete=True))
    by_id = {r[2]: r[3] for r in rows}
    assert not {"c1", "c2", "c3"} & set(by_id)
    assert "photo" in by_id["c4"]
    assert errors


def test_incremental_reports_a_throttled_photo_listing():
    class Throttled(_FakeGraph):
        async def _get(self, url, params=None):
            if url.endswith("/users/u1/contacts"):
                raise _http_error(429)
            return await super()._get(url, params)
    errors = []
    prior = {"__root__": "https://graph.test/v1.0/users/u1/contacts/delta?$deltatoken=old"}
    asyncio.run(_bw._backup_contacts_for_user(Throttled(), "u1", prior_deltas=prior, photo_store=_Store(),
                                              enumeration_errors=errors))
    assert errors


def _recoverable(monkeypatch, on):
    import shared.config
    for target in {id(_bw.settings): _bw.settings, id(shared.config.settings): shared.config.settings}.values():
        monkeypatch.setattr(target, "BACKUP_CONTACTS_INCLUDE_RECOVERABLE", on)


def _named(graph, store, **kwargs):
    gaps, errors = _bw.CaptureGaps(), []
    prior = {"__root__": "https://graph.test/v1.0/users/u1/contacts/delta?$deltatoken=old"}
    rows, _d, _e = asyncio.run(_bw._backup_contacts_for_user(
        graph, "u1", prior_deltas=prior, photo_store=store, enumeration_errors=errors, gaps=gaps, **kwargs))
    return {r[2]: r[3] for r in rows}, errors, {k: g["count"] for k, g in gaps.note().get("capture_gaps", {}).items()}, gaps


def test_a_photo_our_storage_did_not_take_is_read_again(monkeypatch):
    """The contact was stored without its photo, the run was COMPLETED and the cursor moved: gone until the next edit."""
    _recoverable(monkeypatch, False)

    async def down(sha, data):
        raise RuntimeError("photo upload failed: storage down")
    errors, prior = [], {"__root__": "https://graph.test/v1.0/users/u1/contacts/delta?$deltatoken=old"}
    rows, _d, _e = asyncio.run(_bw._backup_contacts_for_user(
        _FakeGraph(), "u1", prior_deltas=prior, photo_store=down, enumeration_errors=errors))
    assert errors and "c2" not in {r[2] for r in rows}   # PARTIAL: the cursor holds, the older row keeps its photo


@pytest.mark.parametrize("status", [403, 404])
def test_a_photo_microsoft_refuses_is_named(monkeypatch, status):
    _recoverable(monkeypatch, False)

    class Refused(_FakeGraph):
        async def get_contact_photo(self, user_id, contact_id):
            raise _http_error(status)
    rows, errors, named, gaps = _named(Refused(), _Store())
    assert "c2" in rows and not errors and set(named) == {f"part_not_read_{status}"} and gaps.owed == 0
    assert all(n.startswith("Photo of contact ") for g in gaps.note()["capture_gaps"].values() for n in g["names"])


def test_an_empty_photo_and_a_refused_photo_list_are_named(monkeypatch):
    _recoverable(monkeypatch, False)

    class Empty(_FakeGraph):
        async def get_contact_photo(self, user_id, contact_id):
            return b"", None

    class Refused(_FakeGraph):
        async def _get(self, url, params=None):
            if url.endswith("/users/u1/contacts"):
                raise _http_error(403)
            return await super()._get(url, params)
    rows, errors, named, gaps = _named(Empty(), _Store())
    assert "c2" in rows and not errors and set(named) == {"part_not_read"} and gaps.owed == 0
    rows, errors, _, gaps = _named(Refused(), _Store())
    assert "c2" in rows and not errors and gaps.owed == 0
    assert gaps.note()["capture_gaps"]["part_not_read_403"]["names"] == ["Photos of contacts"]


@pytest.mark.parametrize("status,owed", [(403, 0), (503, 1)])
def test_purged_contacts_that_were_not_read_are_named(monkeypatch, status, owed):
    _recoverable(monkeypatch, True)

    class Refused(_FakeGraph):
        async def _get(self, url, params=None):
            if "recoverableitemsdeletions" in url:
                raise _http_error(status)
            return await super()._get(url, params)
    _, errors, _, gaps = _named(Refused(), _Store())
    assert gaps.note()["capture_gaps"] == {f"part_not_read_{status}": {"count": 1, "names": ["Contacts in Recoverable Items"]}}
    assert gaps.owed == owed and not errors
