"""Backup stores a message's mailbox tier as extra_data['source_mailbox'] (workers/backup-worker
main.py db_items). Restore must bucket by that key: Archive-folder messages go back under the
Archive folder, Recoverable Items messages to a visible primary folder, not mixed into Inbox paths."""
from __future__ import annotations

import pytest
import httpx
import os
import pathlib
import sys
from types import SimpleNamespace

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

_ROOT = pathlib.Path(__file__).resolve().parents[2]
for _p in (str(_ROOT), str(_ROOT / "workers" / "restore-worker")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import mail_restore  # noqa: E402


def _msg(ext, path, source=None):
    extra = {"raw": {"id": ext}}
    if source:
        extra["source_mailbox"] = source
    return SimpleNamespace(item_type="EMAIL", external_id=ext, folder_path=path, extra_data=extra)


def test_build_plan_buckets_by_stored_source_mailbox():
    plan = mail_restore.MailRestoreEngine.build_plan([
        _msg("a", "/Inbox"),
        _msg("b", "/2024", "archive"),
        _msg("c", "/Deletions", "recoverable"),
    ])
    assert set(plan.messages) == {("primary", "/Inbox"), ("archive", "/2024"),
                                  ("primary", "/Recoverable Items/Deletions")}


@pytest.mark.parametrize("tier,root", [
    ("primary", "mailFolders/msgfolderroot"),
    ("archive", "mailFolders('archive')"),
])
async def test_empty_folder_path_reads_the_folder_not_a_collection(tier, root):
    from shared.graph_client import GraphClient
    graph = GraphClient.__new__(GraphClient)
    calls = []

    async def get(url):
        calls.append(url)
        return {"id": "root"} if url.endswith(root) else {"value": []}

    graph._get = get
    assert await graph.ensure_mail_folder_path("u", tier, "/") == "root"
    assert await graph.ensure_mail_folder_path("u", tier, "/") == "root"
    assert calls == [f"{graph.GRAPH_URL}/users/u/{root}"]


async def test_nested_folder_lookup_preserves_display_name_and_parent():
    from shared.graph_client import GraphClient
    graph = GraphClient.__new__(GraphClient)
    name = "R&D + O'Brien #1 %20 東京"
    lookups, created = [], []

    async def get(url, params=None):
        request = httpx.Request("GET", url, params=params) if params else httpx.Request("GET", url)
        lookups.append((request.url.path, dict(request.url.params)))
        return {"value": [{"id": "folder"}]} if len(lookups) == 1 else {"value": []}

    async def post(url, data):
        created.append((url, data))
        return {"id": "child"}

    graph._get, graph._post = get, post
    assert await graph.ensure_mail_folder_path("u", "primary", f"/{name}/Sub") == "child"
    assert lookups[0][1] == {"$filter": "displayName eq 'R&D + O''Brien #1 %20 東京'", "$top": "1",
                             "includeHiddenFolders": "true"}
    assert lookups[1][0].endswith("/mailFolders/folder/childFolders")
    assert created == [(f"{graph.GRAPH_URL}/users/u/mailFolders/folder/childFolders", {"displayName": "Sub"})]


async def test_invalid_parent_response_cannot_create_child_at_mailbox_root():
    from shared.graph_client import GraphClient
    graph = GraphClient.__new__(GraphClient)
    posted = []

    async def get(url, **kwargs):
        return {"value": [{"displayName": "Inbox"}]} if "Inbox" in str((url, kwargs)) else {"value": []}

    async def post(url, data):
        posted.append(url)
        return {"id": "wrong"}

    graph._get, graph._post = get, post
    with pytest.raises(ValueError, match="folder"):
        await graph.ensure_mail_folder_path("u", "primary", "/Inbox/Work")
    assert not posted
