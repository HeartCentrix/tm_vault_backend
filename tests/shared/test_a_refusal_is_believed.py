"""What the Graph client takes for Microsoft's last word: a 500 after three tries, a 403 of the app that is really ours."""
import asyncio
import inspect
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from shared import graph_client
from shared.capture_gaps import CaptureGaps
from shared.config import settings

pytestmark = pytest.mark.asyncio
DENIED = {"error": {"code": "Authorization_RequestDenied", "message": "Insufficient privileges to complete the operation."}}


@pytest.fixture
def graph(monkeypatch):
    """The real client over a fake network, its waits removed. ``answers``: called with (app, how many requests before)."""
    client = graph_client.GraphClient("app-1", "secret", "tenant")
    apps, answers = [], []
    monkeypatch.setattr(client, "_get_token", AsyncMock(return_value="app-1"))
    monkeypatch.setattr("shared.graph_rate_limiter.graph_rate_limiter.acquire", AsyncMock())
    monkeypatch.setattr("shared.multi_app_manager.multi_app_manager.acquire_app_token", AsyncMock())
    monkeypatch.setattr(type(client._policy.stream_bucket), "acquire", AsyncMock())

    def respond(request):
        apps.append(request.headers["Authorization"].split()[1])
        return answers[0](apps[-1], len(apps) - 1)

    async def another(refused):
        left = [app for app in ("app-2", "app-3") if app not in refused]
        return (left[0], left[0]) if left else (None, None)

    @asynccontextmanager
    async def session(*a, **k):
        yield http

    http = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    monkeypatch.setattr(client, "_http_session", session)
    monkeypatch.setattr(client, "_try_migrate_app", another)
    monkeypatch.setattr(graph_client, "asyncio", SimpleNamespace(**{**vars(asyncio), "sleep": AsyncMock()}))
    return SimpleNamespace(client=client, read=lambda: client.list_file_permissions("d", "i"), answers=answers, apps=apps)


def _gap(error):
    gaps = CaptureGaps()
    gaps.add("Sharing permissions of i", error)
    return *gaps.note()["capture_gaps"], gaps.owed


async def test_a_403_of_another_app_is_not_the_answer(graph):
    """App 1 was throttled, app 2 of the pool has no consent for this right: that named every file as refused for good."""
    graph.answers.append(lambda app, n: httpx.Response(403, json=DENIED) if app == "app-2" else
                         httpx.Response(429, headers={"Retry-After": "1"}) if n == 0 else httpx.Response(200, json={"value": [{"id": "p"}]}))
    assert await graph.read() == [{"id": "p"}] and graph.apps == ["app-1", "app-2", "app-1"]


async def test_a_403_of_our_own_app_is_asked_once(graph):
    graph.answers.append(lambda app, n: httpx.Response(403, json={"error": {"code": "accessDenied"}}))
    with pytest.raises(httpx.HTTPStatusError) as raised:
        await graph.read()
    assert graph.apps == ["app-1"] and _gap(raised.value) == ("part_not_read_403", 0)


async def test_apps_without_the_right_are_each_tried_once(graph):
    graph.answers.append(lambda app, n: httpx.Response(429, headers={"Retry-After": "1"}) if app == "app-1" and n < 6 else httpx.Response(403, json=DENIED))
    with pytest.raises(httpx.HTTPStatusError) as raised:
        await graph.read()
    assert graph.apps[:4] == ["app-1", "app-2", "app-1", "app-3"] and graph.apps.count("app-2") == graph.apps.count("app-3") == 1
    assert _gap(raised.value) == ("permission_missing", 0)   # the tenant's to grant, not Microsoft's refusal of the item


@pytest.mark.parametrize("hardened", [True, False])
@pytest.mark.parametrize("failures,requests", [(1, 2), (2, 3), (3, 3)])
async def test_a_500_is_tried_three_times(graph, monkeypatch, failures, requests, hardened):
    """_get gives a plain 500 back at once. One in ten thousand was enough to leave a large library without a clean run."""
    monkeypatch.setattr(settings, "GRAPH_HARDENING_ENABLED", hardened)
    graph.answers.append(lambda app, n: httpx.Response(500) if n < failures else httpx.Response(200, json={"value": [{"id": "p"}]}))
    if failures == 3:
        with pytest.raises(httpx.HTTPStatusError) as raised:
            await graph.read()
        assert _gap(raised.value) == ("part_not_read_500", 1)
    else:
        assert await graph.read() == [{"id": "p"}]
    assert len(graph.apps) == requests


@pytest.mark.parametrize("reader", [
    "get_user_profile", "get_user_contacts", "get_calendar_events_delta", "get_user_manager", "get_user_direct_reports",
    "get_user_group_memberships", "get_planner_plans_for_group", "get_planner_buckets", "get_planner_tasks", "get_planner_task_details",
    "get_user_todo_lists", "get_user_todo_tasks", "get_user_todo_task_checklist", "get_user_todo_task_linked_resources",
    "get_sharepoint_subsites", "list_sharepoint_site_drives", "get_bitlocker_key_value", "get_conditional_access_policy",
    "get_group_threads", "get_group_thread_posts", "get_teams_channels", "get_channel_messages", "list_channel_messages",
    "get_channel_messages_replies"])
async def test_one_passing_500_does_not_lose_a_part(graph, reader):
    """Each of these is read once per task, contact, thread or user, and one that fails makes its resource partial."""
    graph.answers.append(lambda app, n: httpx.Response(500) if n == 0 else httpx.Response(200, json={"value": [], "id": "x"}))
    read = getattr(graph.client, reader)
    wanted = [p for p in inspect.signature(read).parameters.values() if p.default is p.empty]
    await read(*("x" for _ in wanted or "x"))
    assert len(graph.apps) == 2


async def test_other_reads_get_their_500_at_once(graph):
    graph.answers.append(lambda app, n: httpx.Response(500))
    with pytest.raises(httpx.HTTPStatusError):
        await graph.client._get(f"{graph.client.GRAPH_URL}/users/x/messages")
    assert len(graph.apps) == 1


@pytest.mark.parametrize("hardened", [True, False])
async def test_when_everything_answers_500_nobody_waits_for_each_item(graph, monkeypatch, hardened):
    """Thousands of files, each asked three times with a wait between: an outage of one kind of answer took hours."""
    monkeypatch.setattr(settings, "GRAPH_HARDENING_ENABLED", hardened)
    down = [True]
    graph.answers.append(lambda app, n: httpx.Response(500) if down[0] else httpx.Response(200, json={"value": []}))
    for _ in range(30):
        with pytest.raises(httpx.HTTPStatusError):
            await graph.read()
    assert len(graph.apps) == 10 * 3 + 20
    down[0] = False
    await graph.read()
    down[0] = True
    with pytest.raises(httpx.HTTPStatusError):
        await graph.read()
    assert len(graph.apps) == 50 + 1 + 3   # one answer, and the tries are back


@pytest.mark.parametrize("body", [b"", b"[]", b"<html>", b'{"error": "no"}'])
async def test_a_403_without_a_readable_code_is_a_refusal(body):
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
    assert _gap(httpx.HTTPStatusError("403", request=request, response=httpx.Response(403, request=request, content=body))) == ("part_not_read_403", 0)
