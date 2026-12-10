"""A full Contacts walk restarts delta from scratch and reports no deletions, so a complete one tombstones the
contacts earlier restore points show live but the walk did not return (PG test:
tests/integration/test_calendar_contact_tombstones_postgres.py; wiring: test_contact_photo_capture.py). Absent must mean deleted, so the walk has to
cover every contact folder."""
import asyncio
import importlib.util
import os
import pathlib
import sys

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_REPO = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPO))
_MAIN = _REPO / "workers" / "backup-worker" / "main.py"
_spec = importlib.util.spec_from_file_location("bw_contacts_tomb", _MAIN)
_bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_contacts_tomb"] = _bw
_spec.loader.exec_module(_bw)


def test_every_contact_folder_page_is_walked(monkeypatch):
    _no_deleted_walks(monkeypatch)
    G = "https://graph.microsoft.com/v1.0"

    class Graph:
        GRAPH_URL = G

        async def _get(self, url, params=None):
            if url.endswith("/contactFolders"):
                return {"value": [{"id": "f1", "displayName": "One"}], "@odata.nextLink": "folders-2"}
            if url == "folders-2":
                return {"value": [{"id": "f2", "displayName": "Two"}]}
            if url.endswith("/childFolders"):
                return {"value": []}
            fid = url.split("/contactFolders/")[1].split("/")[0] if "/contactFolders/" in url else "root"
            return {"value": [{"id": f"c-{fid}", "parentFolderId": fid}], "@odata.deltaLink": f"dl-{fid}"}

    errors = []
    rows, deltas, _ = asyncio.run(_bw._backup_contacts_for_user(
        Graph(), "u", enumeration_errors=errors, require_complete=True))
    assert sorted(r[2] for r in rows) == ["c-f1", "c-f2", "c-root"]
    assert set(deltas) == {"__root__", "f1", "f2"} and not errors



class _NestedGraph:
    """Adele on the dev tenant: TMV-Vendors holds TMV-Key-Accounts (paged), which holds Deep."""
    GRAPH_URL = "https://graph.microsoft.com/v1.0"

    def __init__(self, fail_child_of=None):
        self.calls = []
        self.fail_child_of = fail_child_of

    async def _get(self, url, params=None):
        self.calls.append(url)
        if url.endswith("/contactFolders"):
            return {"value": [{"id": "v", "displayName": "TMV-Vendors"}]}
        if url.endswith("/childFolders"):
            fid = url.split("/contactFolders/")[1].split("/")[0]
            if fid == self.fail_child_of:
                raise RuntimeError("503 Service Unavailable")
            assert params == {"$top": "100", "$select": "id,displayName"}
            if fid == "v":
                return {"value": [], "@odata.nextLink": "kids-v-2"}
            if fid == "k":
                return {"value": [{"id": "d", "displayName": "Deep"}]}
            return {"value": []}
        if url == "kids-v-2":
            return {"value": [{"id": "k", "displayName": "TMV-Key-Accounts"}]}
        fid = url.split("/contactFolders/")[1].split("/")[0] if "/contactFolders/" in url else "root"
        return {"value": [{"id": f"c-{fid}", "parentFolderId": fid}], "@odata.deltaLink": f"dl-{fid}"}


def _no_deleted_walks(monkeypatch):
    # The helper reads shared.config.settings at call time; another test may have reloaded that module.
    import shared.config
    for target in {id(_bw.settings): _bw.settings, id(shared.config.settings): shared.config.settings}.values():
        monkeypatch.setattr(target, "BACKUP_CONTACTS_INCLUDE_DELETED", False)
        monkeypatch.setattr(target, "BACKUP_CONTACTS_INCLUDE_RECOVERABLE", False)


def test_nested_contact_folders_are_walked_with_full_paths(monkeypatch):
    _no_deleted_walks(monkeypatch)
    g, errors = _NestedGraph(), []
    rows, deltas, _ = asyncio.run(_bw._backup_contacts_for_user(
        g, "u", enumeration_errors=errors, require_complete=True))
    assert {r[2]: r[4] for r in rows} == {
        "c-root": "Contacts", "c-v": "TMV-Vendors",
        "c-k": "TMV-Vendors/TMV-Key-Accounts", "c-d": "TMV-Vendors/TMV-Key-Accounts/Deep"}
    assert set(deltas) == {"__root__", "v", "k", "d"} and not errors
    # Bounded: one childFolders listing (plus its pages) per folder per run.
    assert sorted(u.split("/contactFolders/")[1] for u in g.calls if u.endswith("/childFolders")) == [
        "d/childFolders", "k/childFolders", "v/childFolders"]


def test_failed_child_listing_is_an_enumeration_error(monkeypatch):
    """A failed childFolders listing hides that subtree: the run must not count as a
    complete walk (no unseen-contact tombstones, no clean COMPLETED)."""
    _no_deleted_walks(monkeypatch)
    errors = []
    rows, _d, _ = asyncio.run(_bw._backup_contacts_for_user(
        _NestedGraph(fail_child_of="k"), "u", enumeration_errors=errors))
    assert sorted(r[2] for r in rows) == ["c-k", "c-root", "c-v"]
    assert len(errors) == 1 and "TMV-Vendors/TMV-Key-Accounts" in errors[0]
    assert _bw.contacts_enumeration_degraded_reason(errors)
