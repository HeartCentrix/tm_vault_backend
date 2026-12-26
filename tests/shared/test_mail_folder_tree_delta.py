"""Primary-mailbox folder tree from one paged mailFolders/delta listing (real tenant 2026-12-09).

The level-by-level childFolders walk took 385.7 s for a 1,542-folder mailbox under the backup's pacing,
and a mail backup rebuilds the tree at the start of every 10-minute provider turn: the turn ran out before
its first folder was drained, the next turn walked again, and the backup never finished. The flat listing
returned the same 1,542 ids and paths in 4 pages / 2.3 s. The walk stays for archive / recoverable roots
and as the fallback whenever the listing cannot be trusted."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import httpx
import pytest

from shared.graph_client import GraphClient

ROOT = "root-id"


def _client():
    return GraphClient(client_id="x", client_secret="y", tenant_id="z")


def _folder(fid, name, parent=ROOT, hidden=False, total=0, unread=0):
    return {"id": fid, "displayName": name, "parentFolderId": parent, "isHidden": hidden,
            "totalItemCount": total, "unreadItemCount": unread}


def _patch(monkeypatch, pages, *, walk=None, seen=None):
    async def iter_pages(self, url, params=None, headers=None):
        (seen if seen is not None else []).append((url, dict(params or {}), dict(headers or {})))
        if isinstance(pages, Exception):
            raise pages
        for p in pages:   # as measured: hidden folders come only when asked for
            yield {"value": [f for f in p if not f.get("isHidden") or (params or {}).get("includeHiddenFolders") == "true"]}

    async def fake_get(self, url, params=None, **kw):
        if "/beta/" in url:
            return {"value": [{"id": "inbox", "sizeInBytes": 777}]}
        if walk is None:
            raise AssertionError(f"walk not expected: {url}")
        walk.append(url)
        return {"value": [{"id": "walk-inbox", "displayName": "Inbox", "childFolderCount": 0}]}
    monkeypatch.setattr(GraphClient, "_iter_pages", iter_pages)
    monkeypatch.setattr(GraphClient, "_get", fake_get)


def test_primary_tree_comes_from_one_paged_delta_listing(monkeypatch):
    seen = []
    _patch(monkeypatch, [[_folder("inbox", "Inbox", total=41, unread=3), _folder("p", "Projects", "inbox")],
                         [_folder("q", "Q4", "p"), {"id": "gone", "@removed": {"reason": "deleted"}}]], seen=seen)
    tree = asyncio.run(_client().get_mail_folder_tree("u1", with_stats=True))
    assert {k: v["path"] for k, v in tree.items()} == {"inbox": "/Inbox", "p": "/Inbox/Projects", "q": "/Inbox/Projects/Q4"}
    assert tree["inbox"]["totalItemCount"] == 41 and tree["inbox"]["unreadItemCount"] == 3
    assert tree["inbox"]["sizeInBytes"] == 777 and tree["q"]["sizeInBytes"] == 0   # beta enrichment kept
    url, params, headers = seen[0]
    assert url.endswith("/users/u1/mailFolders/delta") and headers.get("Prefer") == "odata.maxpagesize=999"
    assert "sizeInBytes" not in params["$select"] and "isHidden" in params["$select"]


def test_path_only_entries_without_stats(monkeypatch):
    _patch(monkeypatch, [[_folder("inbox", "Inbox"), _folder("a", "A", "inbox")]])
    assert asyncio.run(_client().get_mail_folder_tree("u1")) == {"inbox": "/Inbox", "a": "/Inbox/A"}


def test_hidden_folders_and_their_subtrees_are_in_the_tree(monkeypatch):
    # Dev tenant 2026-12-22: 620 and 1,606 mails in a hidden folder, 0 stored, both runs COMPLETED.
    _patch(monkeypatch, [[_folder("inbox", "Inbox"), _folder("h", "Hidden", hidden=True, total=620),
                          _folder("hc", "Child", "h", total=5)]])
    tree = asyncio.run(_client().get_mail_folder_tree("u1", with_stats=True))
    assert {k: (v["path"], v["totalItemCount"]) for k, v in tree.items()} == {
        "inbox": ("/Inbox", 0), "h": ("/Hidden", 620), "hc": ("/Hidden/Child", 5)}
    assert not tree.excluded


def _walk_get(folders, seen):
    """/mailFolders and /childFolders as Microsoft documents them: hidden ones only with includeHiddenFolders=true."""
    async def get(self, url, params=None, **kw):
        params = dict(params or {})
        seen.append((url, params))
        if "/beta/" in url:
            return {"value": [{"id": "h", "sizeInBytes": 777}] if params.get("includeHiddenFolders") == "true" else []}
        parent = url.split("/mailFolders/")[1].split("/")[0] if url.endswith("/childFolders") else ROOT
        return {"value": [dict(f, childFolderCount=sum(c["parentFolderId"] == f["id"] for c in folders))
                          for f in folders if f["parentFolderId"] == parent
                          and (not f["isHidden"] or params.get("includeHiddenFolders") == "true")]}
    return get


@pytest.mark.parametrize("batch", [True, False])
def test_the_walk_lists_hidden_folders_too(monkeypatch, batch):
    """The fallback (listing refused, e.g. 403 ErrorQuotaExceeded on a full mailbox) must not lose them again."""
    from shared.graph_batch import BatchClient
    folders, seen = [_folder("inbox", "Inbox"), _folder("h", "Hidden", hidden=True, total=620),
                     _folder("hc", "Child", "h", hidden=True, total=5)], []
    get = _walk_get(folders, seen)

    async def no_listing(self, user_id, with_stats):
        return None

    async def batched(self, reqs):
        if not batch:
            raise RuntimeError("batch down")
        out = {}
        for r in reqs:
            url, _, query = r.url.partition("?")
            out[r.id] = SimpleNamespace(status=200, body=await get(None, url, dict(q.split("=", 1) for q in query.split("&"))))
        return out
    monkeypatch.setattr(GraphClient, "_mail_folder_tree_delta", no_listing)
    monkeypatch.setattr(GraphClient, "_get", get)
    monkeypatch.setattr(BatchClient, "batch", batched)
    tree = asyncio.run(_client().get_mail_folder_tree("u1", with_stats=True))
    assert {k: (v["path"], v["totalItemCount"]) for k, v in tree.items()} == {
        "inbox": ("/Inbox", 0), "h": ("/Hidden", 620), "hc": ("/Hidden/Child", 5)}
    assert tree["h"]["sizeInBytes"] == 777   # the size that catches count-neutral changes, as for visible folders


TEAMS = [_folder("inbox", "Inbox"), _folder("ch", "Conversation History"),
         _folder("tc", "Team Chat", "ch", hidden=True, total=300), _folder("sub", "Sub", "tc", total=9),
         _folder("tmd", "TeamsMessagesData", hidden=True, total=126),
         _folder("mine", "Team Chat", "inbox", hidden=True, total=2), _folder("vis", "TeamsMessagesData", "inbox", total=1)]
TEAMS_TREE = {"inbox": "/Inbox", "ch": "/Conversation History", "mine": "/Inbox/Team Chat", "vis": "/Inbox/TeamsMessagesData"}
TEAMS_LEFT_OUT = {"/Conversation History/Team Chat": 300, "/TeamsMessagesData": 126}


def test_teams_compliance_copies_are_left_out_and_named(monkeypatch):
    _patch(monkeypatch, [TEAMS])
    tree = asyncio.run(_client().get_mail_folder_tree("u1"))
    assert tree == TEAMS_TREE
    assert {f["path"]: f["items"] for f in tree.excluded} == TEAMS_LEFT_OUT


def test_the_walk_leaves_out_and_names_them_too(monkeypatch):
    from shared.graph_batch import BatchClient

    async def no_listing(self, user_id, with_stats):
        return None

    async def down(self, reqs):
        raise RuntimeError("batch down")
    monkeypatch.setattr(GraphClient, "_mail_folder_tree_delta", no_listing)
    monkeypatch.setattr(GraphClient, "_get", _walk_get(TEAMS, []))
    monkeypatch.setattr(BatchClient, "batch", down)
    tree = asyncio.run(_client().get_mail_folder_tree("u1", with_stats=True))
    assert {k: v["path"] for k, v in tree.items()} == TEAMS_TREE
    assert {f["path"]: f["items"] for f in tree.excluded} == TEAMS_LEFT_OUT


@pytest.mark.parametrize("root", ["archive", "recoverableitemsroot"])
def test_secondary_roots_are_listed_as_before(monkeypatch, root):
    seen = []

    async def get(self, url, params=None, **kw):
        seen.append((url, dict(params or {})))
        return {"id": "r", "displayName": "Root", "childFolderCount": 1} if url.endswith(root) else {"value": []}
    monkeypatch.setattr(GraphClient, "_get", get)
    from shared.graph_batch import BatchClient

    async def down(self, reqs):
        seen.extend((r.url, {}) for r in reqs)
        raise RuntimeError("batch down")
    monkeypatch.setattr(BatchClient, "batch", down)
    asyncio.run(_client().get_mail_folder_tree("u1", well_known_root=root))
    assert len(seen) == 3 and not any("includeHiddenFolders" in u or "includeHiddenFolders" in p for u, p in seen)


def test_restore_into_the_original_path_finds_a_hidden_folder(monkeypatch):
    """Without includeHiddenFolders the lookup answers [] for an existing hidden folder (dev tenant
    2026-12-22): the restore would go on to create a folder of a name that is taken."""
    async def get(self, url, params=None, **kw):
        return {"value": [{"id": "h"}] if "includeHiddenFolders=true" in str(httpx.URL(url, params=params)) else []}

    async def post(self, url, body, **kw):
        raise AssertionError("the folder exists")
    monkeypatch.setattr(GraphClient, "_get", get)
    monkeypatch.setattr(GraphClient, "_post", post)
    assert asyncio.run(_client().ensure_mail_folder_path("u1", "primary", "/TM6-Hidden/Child")) == "h"


def test_an_unresolvable_parent_falls_back_to_the_walk(monkeypatch):
    walk = []
    _patch(monkeypatch, [[_folder("inbox", "Inbox"), _folder("x", "Orphan", "missing-parent")]], walk=walk)
    tree = asyncio.run(_client().get_mail_folder_tree("u1"))
    assert walk and tree == {"walk-inbox": "/Inbox"}


def test_a_failed_listing_falls_back_to_the_walk(monkeypatch):
    req = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
    walk = []
    _patch(monkeypatch, httpx.HTTPStatusError("500", request=req, response=httpx.Response(500, request=req)), walk=walk)
    assert asyncio.run(_client().get_mail_folder_tree("u1")) == {"walk-inbox": "/Inbox"} and walk


def test_archive_and_recoverable_roots_keep_the_walk(monkeypatch):
    seen, walk = [], []
    _patch(monkeypatch, [[_folder("inbox", "Inbox")]], walk=walk, seen=seen)
    asyncio.run(_client().get_mail_folder_tree("u1", well_known_root="archive"))
    assert not seen and walk


def test_our_own_preview_folder_is_left_out_with_what_is_below_it_and_named(monkeypatch):
    """Earlier builds copied archive mail into it for a while; a folder that only looks like it is the user's."""
    ours, later = "_TMvault_enrich_ab12cd34_ff00aa", "_TMvault_enrich_ab12cd34_1765000000_ff00aa"
    _patch(monkeypatch, [[_folder("inbox", "Inbox"), _folder("t", ours, total=48), _folder("tc", "Sub", "t"),
                          _folder("del", "Deleted Items"), _folder("td", later, "del", total=3),
                          _folder("mine", "_TMvault_enrich_notes"), _folder("own", "_TMvault_restore", "inbox")]])
    tree = asyncio.run(_client().get_mail_folder_tree("u1"))
    assert dict(tree) == {"inbox": "/Inbox", "del": "/Deleted Items", "mine": "/_TMvault_enrich_notes", "own": "/Inbox/_TMvault_restore"}
    assert sorted(f["items"] for f in tree.preview_copies) == [3, 48] and tree.excluded == []
