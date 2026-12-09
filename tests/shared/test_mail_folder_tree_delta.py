"""Primary-mailbox folder tree from one paged mailFolders/delta listing (real tenant 2026-12-09).

The level-by-level childFolders walk took 385.7 s for a 1,542-folder mailbox under the backup's pacing,
and a mail backup rebuilds the tree at the start of every 10-minute provider turn: the turn ran out before
its first folder was drained, the next turn walked again, and the backup never finished. The flat listing
returned the same 1,542 ids and paths in 4 pages / 2.3 s. The walk stays for archive / recoverable roots
and as the fallback whenever the listing cannot be trusted."""
from __future__ import annotations

import asyncio

import httpx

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
        for p in pages:
            yield {"value": p}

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


def test_hidden_folders_and_their_subtrees_stay_out_like_the_walk(monkeypatch):
    _patch(monkeypatch, [[_folder("inbox", "Inbox"), _folder("h", "Hidden", hidden=True), _folder("hc", "Child", "h")]])
    assert asyncio.run(_client().get_mail_folder_tree("u1")) == {"inbox": "/Inbox"}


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
