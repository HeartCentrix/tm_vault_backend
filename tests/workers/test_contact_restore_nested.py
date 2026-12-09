"""Dev tenant 2026-12-07: Adele's TMV-Vendors/TMV-Key-Accounts contacts. A folder_path with "/" is a
nested contact folder; restore rebuilds it level by level (child under parent via childFolders) and
finds existing nested folders so a re-run creates nothing twice."""
import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).parents[2] / "workers" / "restore-worker"))
import contact_restore  # noqa: E402
from shared.graph_batch import BatchResponse  # noqa: E402


class _Graph:
    """In-memory mailbox folder tree: id -> (parent id or None, displayName)."""

    def __init__(self):
        self.folders = {}
        self.creates = []

    async def list_contact_folders(self, user_id, parent_folder_id=None):
        return [{"id": fid, "displayName": n} for fid, (p, n) in self.folders.items()
                if p == parent_folder_id]

    async def create_contact_folder(self, user_id, name, parent_folder_id=None):
        assert "/" not in name, f"flat folder named {name!r} instead of nesting"
        fid = f"id-{len(self.folders)}"
        self.folders[fid] = (parent_folder_id, name)
        self.creates.append((parent_folder_id, name))
        return {"id": fid}

    def path_of(self, fid):
        parent, name = self.folders[fid]
        return f"{self.path_of(parent)}/{name}" if parent else name

    @staticmethod
    def clean_contact_payload(payload):
        return payload


def _run(monkeypatch, graph, mode, root=None):
    posts = []

    class Batch:
        def __init__(self, g):
            pass

        async def batch(self, reqs):
            posts.extend((r.url, r.body["displayName"]) for r in reqs)
            return {r.id: BatchResponse(r.id, 201, {}, {"id": "new"}) for r in reqs}

    monkeypatch.setattr(contact_restore, "BatchClient", Batch)
    engine = contact_restore.ContactRestoreEngine(
        graph, SimpleNamespace(id="r"), mode=mode, graph_user_id="u", worker_id="t",
        separate_folder_root=root)
    items = [SimpleNamespace(id=str(i), external_id=f"c{i}", name=n, folder_path=f,
                             extra_data={"raw": {"displayName": n}})
             for i, (n, f) in enumerate([("Ada", "Contacts"), ("Bea", "TMV-Vendors"),
                                         ("Cal", "TMV-Vendors/TMV-Key-Accounts")])]
    result = asyncio.run(engine.run(items))
    assert (result["created"], result["failed"]) == (3, 0)
    return {n: (url.split("/contactFolders/")[1].split("/")[0] if "/contactFolders/" in url else None)
            for url, n in posts}


def test_overwrite_rebuilds_nesting_and_a_rerun_creates_nothing(monkeypatch):
    g = _Graph()
    dest = _run(monkeypatch, g, contact_restore.MODE_OVERWRITE)
    assert dest["Ada"] is None
    assert g.path_of(dest["Bea"]) == "TMV-Vendors"
    assert g.path_of(dest["Cal"]) == "TMV-Vendors/TMV-Key-Accounts"
    assert len(g.creates) == 2
    again = _run(monkeypatch, g, contact_restore.MODE_OVERWRITE)
    assert again == dest and len(g.creates) == 2


def test_separate_folder_nests_sources_under_the_target(monkeypatch):
    g = _Graph()
    g.folders["old"] = (None, "TMV-Key-Accounts")  # same name at top level must not be reused
    dest = _run(monkeypatch, g, contact_restore.MODE_SEPARATE, root="TMV-RC-Contacts-1")
    assert g.path_of(dest["Ada"]) == "TMV-RC-Contacts-1"
    assert g.path_of(dest["Bea"]) == "TMV-RC-Contacts-1/TMV-Vendors"
    assert g.path_of(dest["Cal"]) == "TMV-RC-Contacts-1/TMV-Vendors/TMV-Key-Accounts"
    assert len(g.creates) == 3


def test_a_throttled_folder_listing_is_retried_not_taken_as_empty(monkeypatch):
    """Real tenant 2026-12-09: list_contact_folders got a 429 and the engine assumed no folders, so it tried to
    create one that existed (409) and the contacts fell back to the default Contacts folder. A throttled
    listing must be waited out and retried: the existing folder is found, nothing is created."""
    import httpx
    from shared import restore_passes
    waits = []

    async def no_sleep(s):
        waits.append(s)
    monkeypatch.setattr(restore_passes.asyncio, "sleep", no_sleep)
    graph = _Graph()
    graph.folders["v"] = (None, "TMV-Vendors")
    graph.folders["k"] = ("v", "TMV-Key-Accounts")
    real, calls = graph.list_contact_folders, []

    async def throttled_once(user_id, parent_folder_id=None):
        calls.append(parent_folder_id)
        if len(calls) == 1:
            req = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
            raise httpx.HTTPStatusError("429", request=req, response=httpx.Response(
                429, headers={"Retry-After": "3"}, request=req))
        return await real(user_id, parent_folder_id)
    graph.list_contact_folders = throttled_once
    _run(monkeypatch, graph, contact_restore.MODE_OVERWRITE)
    assert graph.creates == [] and 3.0 in waits
