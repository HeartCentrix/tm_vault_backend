"""Tier-2 discovery probes are time-bounded (DISCOVERY_PROBE_TIMEOUT_S).

Azure 2026-12-04: one user's /contactFolders kept 503ing; the hardened _get
retried it for 15+ min, so the whole tier-2 message never reached the chat
wave and the next message sat in the queue. A slow probe must degrade to its
non-fatal outcome within the deadline: contacts -> folder_count 0, mandatory
probes -> discovery_pending marker, for that user only.
"""
from __future__ import annotations

import asyncio
import os

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

import pytest


def _graph(monkeypatch, hang: str, timeout: float = 0.2):
    """GraphClient whose _get hangs forever for URLs containing `hang`."""
    from shared import archive_graph, config
    from shared.graph_client import GraphClient
    monkeypatch.setattr(config.settings, "ARCHIVE_BACKUP_ENABLED", False)
    monkeypatch.setattr(archive_graph, "ARCHIVE_BACKUP_ENABLED", False)
    monkeypatch.setattr(config.settings, "DISCOVERY_PROBE_TIMEOUT_S", timeout, raising=False)
    graph = GraphClient("app", "secret", "tenant")

    async def get(url, params=None):
        if hang in url:
            await asyncio.Event().wait()  # Retry-After loop that never ends
        if "/drive" in url:
            return {"id": "d1"}
        return {"value": [{"id": "x", "name": "x"}]}

    async def pages(url):
        yield await get(url)

    monkeypatch.setattr(graph, "_iter_pages", pages)
    monkeypatch.setattr(graph, "_get", get)
    return graph


def _by_type(rows):
    return {r["type"]: r for r in rows}


def _harness(graph):
    """discover/dispatch fakes shaped like the discovery worker's."""
    dispatched: list = []
    finals: dict = {}
    first_out = asyncio.Event()

    async def discover(uid, workloads, prior):
        if prior is not None:  # outcome-only call
            finals[uid] = prior
            return [], uid, "BACKUP_ENQUEUED" if prior[0] else "NO_CONTENT"
        rows = await graph.discover_user_content(uid, workloads=workloads)
        return rows, uid, "BACKUP_ENQUEUED" if rows else "NO_CONTENT"

    async def dispatch(rows):
        dispatched.append(rows)
        first_out.set()

    return discover, dispatch, dispatched, finals, first_out


def _pairs(rows):
    return {(r["parent_external_id"], r["type"]) for r in rows}


ALL = {"USER_MAIL", "USER_ONEDRIVE", "USER_CONTACTS", "USER_CALENDAR", "USER_CHATS"}


@pytest.mark.asyncio
async def test_stuck_contacts_probe_holds_back_nothing_else(monkeypatch):
    """Owner case: u1's contacts 503-loops for minutes (300s cap). Every other
    (user, workload) — u1's own mail/chats included — dispatches within
    seconds in ONE trigger-bulk; the outcome write waits for the stuck probe."""
    from shared.tier2_discovery import run_tier2_waves
    graph = _graph(monkeypatch, hang="u1/contactFolders", timeout=300)
    discover, dispatch, dispatched, finals, first_out = _harness(graph)
    users = [f"u{i}" for i in range(1, 26)]

    task = asyncio.create_task(run_tier2_waves(
        users, concurrency=5, discover=discover, dispatch=dispatch, flush_s=0.1))
    await asyncio.wait_for(first_out.wait(), timeout=2)
    await asyncio.sleep(0.3)
    want = {(u, t) for u in users for t in ALL} - {("u1", "USER_CONTACTS")}
    assert _pairs(r for d in dispatched for r in d) == want
    assert len(dispatched) == 1, "batched per flush, not per user/workload"
    assert finals == {} and not task.done(), "outcome waits for every probe"
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.asyncio
async def test_stuck_contacts_resolves_non_fatally_at_deadline(monkeypatch):
    from shared.tier2_discovery import run_tier2_waves
    graph = _graph(monkeypatch, hang="u1/contactFolders", timeout=0.3)
    discover, dispatch, dispatched, finals, _ = _harness(graph)

    results = await asyncio.wait_for(run_tier2_waves(
        ["u1", "u2"], concurrency=2, discover=discover, dispatch=dispatch,
        flush_s=0.05), timeout=5)

    rows = [r for d in dispatched for r in d]
    late = [r for r in dispatched[-1] if r["type"] == "USER_CONTACTS"]
    assert [r["parent_external_id"] for r in late] == ["u1"]
    assert late[0]["metadata"]["folder_count"] == 0
    assert _pairs(rows) == {(u, t) for u in ("u1", "u2") for t in ALL}
    assert len(dispatched) == 2
    assert set(finals) == {"u1", "u2"} and len(finals["u1"][0]) == len(ALL)
    assert [r[2] for r in results] == ["BACKUP_ENQUEUED"] * 2


@pytest.mark.asyncio
async def test_hanging_mandatory_probe_marks_only_that_user_pending(monkeypatch):
    graph = _graph(monkeypatch, hang="u1/mailFolders")
    u1, u2 = await asyncio.wait_for(asyncio.gather(
        graph.discover_user_content("u1", workloads=["mail", "calendar"]),
        graph.discover_user_content("u2", workloads=["mail", "calendar"]),
    ), timeout=5)
    mail1 = _by_type(u1)["USER_MAIL"]["metadata"]
    assert mail1.get("discovery_pending") is True
    assert "folder_count" not in mail1
    assert _by_type(u1)["USER_CALENDAR"]["metadata"]["calendar_count"] == 1
    assert _by_type(u2)["USER_MAIL"]["metadata"]["folder_count"] == 1
    assert "discovery_pending" not in _by_type(u2)["USER_MAIL"]["metadata"]

