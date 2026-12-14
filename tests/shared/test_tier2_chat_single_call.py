"""Tier-2 USER_CHATS discovery spends ONE /chats request per user.

Rehearsal 2026-12: a TM user with 6,200 chats cost ~124 serial /chats pages
at discovery just to fill chat_count + chat_ids, then the backup lists them
all again. Discovery only needs "does this user have Teams chat access", so it
reads the first page. chat_ids keeps that first page (the backup worker's
chat_ids[:20] display-name fallback, which also feeds its drain set, sees the
same ids as before); chat_count is exact when one page holds everything, else
None (unknown — no code reads it).
"""
from __future__ import annotations

import asyncio
import os

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

import pytest

ALL_IDS = [f"19:c{i}@thread.v2" for i in range(6200)]


def _graph(monkeypatch, chat_calls: list, fail: str | None = None, total=ALL_IDS):
    from shared import archive_graph, config
    from shared.graph_client import GraphClient
    monkeypatch.setattr(config.settings, "ARCHIVE_BACKUP_ENABLED", False)
    monkeypatch.setattr(archive_graph, "ARCHIVE_BACKUP_ENABLED", False)

    async def no_sleep(_s):
        return None
    monkeypatch.setattr(asyncio, "sleep", no_sleep)
    graph = GraphClient("app", "secret", "tenant")

    async def get(url, params=None):
        assert "/chats" in url
        chat_calls.append(url)
        if fail:
            raise Exception(fail)
        page = int(url.split("page=")[1]) if "page=" in url else 0
        ids = total[page * 50:(page + 1) * 50]
        out = {"value": [{"id": i} for i in ids]}
        if (page + 1) * 50 < len(total):
            out["@odata.nextLink"] = f"{url.split('&page=')[0]}&page={page + 1}"
        return out

    async def pages(url):
        yield await get(url)

    monkeypatch.setattr(graph, "_iter_pages", pages)
    monkeypatch.setattr(graph, "_get", get)
    return graph


async def _chats_row(graph):
    [row] = await graph.discover_user_content("u1", "u1@x.com", "U One", workloads=["chats"])
    return row


@pytest.mark.asyncio
async def test_heavy_user_costs_exactly_one_chats_request(monkeypatch):
    calls: list = []
    row = await _chats_row(_graph(monkeypatch, calls))
    assert len(calls) == 1
    assert row["type"] == "USER_CHATS" and row["external_id"] == "u1:chats"
    meta = row["metadata"]
    assert meta["chat_ids"] == ALL_IDS[:50]
    assert meta["chat_ids"][:20] == ALL_IDS[:20], "backup fallback/drain ids unchanged"
    assert meta["chat_count"] is None, "unknown past one page — never a partial count"
    assert not {"license_missing", "discovery_pending"} & set(meta)


@pytest.mark.asyncio
async def test_single_page_user_keeps_exact_count(monkeypatch):
    calls: list = []
    row = await _chats_row(_graph(monkeypatch, calls, total=ALL_IDS[:3]))
    assert len(calls) == 1
    assert row["metadata"]["chat_count"] == 3
    assert row["metadata"]["chat_ids"] == ALL_IDS[:3]


@pytest.mark.asyncio
async def test_no_chats_still_creates_child(monkeypatch):
    row = await _chats_row(_graph(monkeypatch, [], total=[]))
    assert row["type"] == "USER_CHATS"
    assert row["metadata"]["chat_count"] == 0 and row["metadata"]["chat_ids"] == []


@pytest.mark.parametrize("status", ["403", "404"])
@pytest.mark.asyncio
async def test_permanent_error_is_license_missing_marker(monkeypatch, status):
    calls: list = []
    row = await _chats_row(_graph(monkeypatch, calls, fail=f"Graph {status} Forbidden"))
    assert len(calls) == 1
    assert row["type"] == "USER_CHATS"
    assert row["metadata"]["license_missing"] is True
    assert row["metadata"]["license_hint"] == "Microsoft Teams"
    assert row["metadata"]["probe_status"] == status


@pytest.mark.asyncio
async def test_transient_error_is_discovery_pending_marker(monkeypatch):
    calls: list = []
    row = await _chats_row(_graph(monkeypatch, calls, fail="Graph 503 Service Unavailable"))
    assert len(calls) == 3, "same 3-attempt retry as before"
    assert row["metadata"]["discovery_pending"] is True
    assert "license_missing" not in row["metadata"]


@pytest.mark.asyncio
async def test_upgrade_overwrites_stale_paged_metadata_and_keeps_other_keys(monkeypatch):
    """Existing TM row from the paging era: stale full chat_ids + count. The
    next discovery merge replaces both (count -> None, ids -> first page, so
    the backup's [:20] fallback is unchanged) and keeps backup-written keys."""
    import uuid
    from shared.models import Resource, ResourceStatus, ResourceType
    from shared.tier2_discovery import ensure_tier2_children
    from test_tier2_archive_child import _FakeDB, _user_resource

    user = _user_resource()
    old = Resource(
        id=uuid.uuid4(), tenant_id=user.tenant_id, type=ResourceType.USER_CHATS,
        external_id=f"{user.external_id}:chats", display_name="Chats",
        extra_data={"chat_count": 6205, "chat_ids": ALL_IDS + ["gone"],
                    "chats_delta_token": "keep-me"},
        status=ResourceStatus.DISCOVERED,
    )
    calls: list = []
    out = await ensure_tier2_children(_FakeDB(existing=old), user, _graph(monkeypatch, calls),
                                      commit=False, workloads=["chats"])
    assert out == [old] and len(calls) == 1
    assert old.extra_data["chat_count"] is None
    assert old.extra_data["chat_ids"] == ALL_IDS[:50]
    assert old.extra_data["chats_delta_token"] == "keep-me"


@pytest.mark.asyncio
@pytest.mark.parametrize("hardened", [False, True])
async def test_discovery_stops_at_wire_page_but_backup_enumerates_all(monkeypatch, hardened):
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock
    import httpx
    from shared.config import settings
    from shared.graph_client import GraphClient

    monkeypatch.setattr(settings, "GRAPH_HARDENING_ENABLED", hardened)
    monkeypatch.setattr(settings, "ARCHIVE_BACKUP_ENABLED", False)
    graph = GraphClient("app", "secret", "tenant")
    endpoint = graph.GRAPH_URL + "/users/u1/chats"
    requests = []

    async def send(request):
        requests.append(request)
        if request.url.params.get("page") == "2":
            return httpx.Response(200, json={"value": [{"id": "second"}]})
        return httpx.Response(200, json={
            "value": [{"id": "first"}], "@odata.nextLink": endpoint + "?page=2",
        })

    @asynccontextmanager
    async def transport(*a, **k):
        async with httpx.AsyncClient(transport=httpx.MockTransport(send)) as client:
            yield client

    monkeypatch.setattr(graph, "_get_token", AsyncMock(return_value="test"))
    monkeypatch.setattr(graph, "_http_session", transport)
    [row] = await graph.discover_user_content("u1", workloads=["chats"], include_archive=False)
    assert len(requests) == 1
    assert row["metadata"]["chat_ids"] == ["first"]
    assert row["metadata"]["chat_count"] is None
    assert [r["id"] for r in (await graph._get(endpoint))["value"]] == ["first", "second"]
    assert len(requests) == 3


@pytest.mark.asyncio
async def test_access_probe_closes_pager_before_discovery_returns(monkeypatch):
    graph = _graph(monkeypatch, [])
    closed = []

    async def pages(url):
        try:
            yield {"value": [], "@odata.nextLink": url + "&page=2"}
            pytest.fail("the access probe must leave further paging to backup")
        finally:
            closed.append(True)

    monkeypatch.setattr(graph, "_iter_pages", pages)
    row = await _chats_row(graph)
    assert closed == [True]
    assert row["metadata"]["chat_count"] is None


@pytest.mark.asyncio
async def test_cancel_during_first_page_closes_probe_without_retry(monkeypatch):
    graph = _graph(monkeypatch, [])
    started = asyncio.Event()
    closed = []

    async def pages(url):
        try:
            started.set()
            await asyncio.Event().wait()
            yield {"value": []}
        finally:
            closed.append(url)

    monkeypatch.setattr(graph, "_iter_pages", pages)
    task = asyncio.create_task(_chats_row(graph))
    await asyncio.wait_for(started.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=2)
    assert len(closed) == 1


@pytest.mark.asyncio
async def test_interrupted_reader_without_first_page_cannot_certify_zero_chats(monkeypatch):
    graph = _graph(monkeypatch, [])
    attempts = []

    async def pages(url):
        attempts.append(url)
        for page in []:
            yield page

    monkeypatch.setattr(graph, "_iter_pages", pages)
    row = await _chats_row(graph)
    assert len(attempts) == 3
    assert row["metadata"]["discovery_pending"] is True
    assert "chat_count" not in row["metadata"]
