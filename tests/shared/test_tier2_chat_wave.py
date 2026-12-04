"""Tier-2 chat listing must not hold back a user's other workloads.

Rehearsal 2026-12: /users/{id}/chats pages 50 at a time (TM user with 6,205
chats = ~125 serial calls), and the discovery.tier2 consumer handed NOTHING to
backup until every probe — chats included — had finished. Mail / OneDrive /
Contacts / Calendar (1-2 calls each) now persist + dispatch in a first wave;
chats follow in a second wave with the same final row + metadata.
"""
from __future__ import annotations

import asyncio
import os

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

import pytest

from shared.models import ResourceType
from shared.tier2_discovery import ensure_tier2_children, run_tier2_waves
from test_tier2_archive_child import _FakeDB, _user_resource

NON_CHAT = {ResourceType.USER_MAIL, ResourceType.USER_ONEDRIVE,
            ResourceType.USER_CONTACTS, ResourceType.USER_CALENDAR}


def _graph(monkeypatch, chat_gate: asyncio.Event, chat_calls: list):
    from shared import archive_graph, config
    from shared.graph_client import GraphClient
    monkeypatch.setattr(config.settings, "ARCHIVE_BACKUP_ENABLED", False)
    monkeypatch.setattr(archive_graph, "ARCHIVE_BACKUP_ENABLED", False)
    graph = GraphClient("app", "secret", "tenant")

    async def get(url, params=None):
        if "/chats" in url:
            chat_calls.append(url)
            await chat_gate.wait()
            if "page2" in url:
                return {"value": [{"id": "c3"}]}
            return {"value": [{"id": "c1"}, {"id": "c2"}], "@odata.nextLink": url + "&page2"}
        if url.endswith("/drive"):
            return {"id": "drive", "quota": {}}
        return {"value": []}

    monkeypatch.setattr(graph, "_get", get)
    return graph


@pytest.mark.asyncio
async def test_non_chat_children_dispatched_before_chat_paging_completes(monkeypatch):
    chat_gate, chat_calls = asyncio.Event(), []
    graph = _graph(monkeypatch, chat_gate, chat_calls)
    user = _user_resource()
    dispatched: list = []
    first_dispatch = asyncio.Event()

    async def discover(uid, workloads, prior):
        out = await ensure_tier2_children(_FakeDB(), user, graph, commit=False, workloads=workloads)
        return out, str(uid), "BACKUP_ENQUEUED" if out else "NO_CONTENT"

    async def dispatch(children):
        dispatched.append(children)
        first_dispatch.set()

    task = asyncio.create_task(run_tier2_waves(
        [user.id], concurrency=4, discover=discover, dispatch=dispatch))
    await asyncio.wait_for(first_dispatch.wait(), 2)

    assert not task.done(), "chat paging is still blocked"
    assert {c.type for c in dispatched[0]} == NON_CHAT
    assert chat_calls, "chat listing runs after the first wave"

    chat_gate.set()
    results = await asyncio.wait_for(task, 2)
    assert [c.type for c in dispatched[1]] == [ResourceType.USER_CHATS]
    chats = dispatched[1][0]
    # One /chats request (first page only) — see test_tier2_chat_single_call.
    assert len(chat_calls) == 1
    assert chats.extra_data["chat_count"] is None
    assert chats.extra_data["chat_ids"] == ["c1", "c2"]
    assert results == [(dispatched[1], str(user.id), "BACKUP_ENQUEUED")]


@pytest.mark.asyncio
async def test_failed_first_wave_skips_chat_wave_and_failed_chat_wave_keeps_first_dispatch():
    calls, dispatched = [], []

    async def discover(uid, workloads, prior):
        calls.append((uid, workloads))
        if uid == "bad-first" or (uid == "bad-chats" and "chats" in workloads):
            return [], uid, "DISCOVERY_FAILED"
        if uid == "not-a-user":
            return [], None, None
        return [f"{uid}:{w}" for w in workloads if w in ("mail", "chats")], uid, "BACKUP_ENQUEUED"

    async def dispatch(ids):
        dispatched.append(ids)

    results = await run_tier2_waves(["ok", "bad-first", "bad-chats", "not-a-user"],
                                    concurrency=2, discover=discover, dispatch=dispatch)

    assert dispatched == [["ok:mail", "bad-chats:mail"], ["ok:chats"]]
    chat_wave = [u for u, w in calls if "chats" in w]
    assert chat_wave == ["ok", "bad-chats"], "failed/skipped users never reach the chat wave"
    assert results == [
        (["ok:chats"], "ok", "BACKUP_ENQUEUED"),
        ([], "bad-first", "DISCOVERY_FAILED"),
        ([], "bad-chats", "DISCOVERY_FAILED"),
        ([], None, None),
    ]


@pytest.mark.asyncio
async def test_chat_wave_sees_first_wave_result():
    priors = {}

    async def discover(uid, workloads, prior):
        if "chats" in workloads:
            priors[uid] = prior
            return [], uid, "NO_CONTENT"
        return ["m"], uid, "BACKUP_ENQUEUED"

    async def dispatch(ids):
        pass

    await run_tier2_waves(["u"], concurrency=1, discover=discover, dispatch=dispatch)
    assert priors == {"u": (["m"], "u", "BACKUP_ENQUEUED")}


@pytest.mark.asyncio
async def test_default_call_still_discovers_everything_in_one_pass(monkeypatch):
    chat_gate, chat_calls = asyncio.Event(), []
    chat_gate.set()
    graph = _graph(monkeypatch, chat_gate, chat_calls)
    out = await ensure_tier2_children(_FakeDB(), _user_resource(), graph, commit=False)
    assert {c.type for c in out} == NON_CHAT | {ResourceType.USER_CHATS}
