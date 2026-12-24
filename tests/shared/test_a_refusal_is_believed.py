"""What the Graph client takes for Microsoft's last word: a 500 after three tries, a 403 of the app that is really ours."""
import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from shared import graph_client
from shared.capture_gaps import CaptureGaps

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
    return SimpleNamespace(read=lambda: client.list_file_permissions("d", "i"), answers=answers, apps=apps)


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


@pytest.mark.parametrize("failures,requests", [(1, 2), (2, 3), (3, 3)])
async def test_a_500_is_tried_three_times(graph, failures, requests):
    """_get gives a plain 500 back at once. One in ten thousand was enough to leave a large library without a clean run."""
    graph.answers.append(lambda app, n: httpx.Response(500) if n < failures else httpx.Response(200, json={"value": [{"id": "p"}]}))
    if failures == 3:
        with pytest.raises(httpx.HTTPStatusError) as raised:
            await graph.read()
        assert _gap(raised.value) == ("part_not_read_500", 1)
    else:
        assert await graph.read() == [{"id": "p"}]
    assert len(graph.apps) == requests


@pytest.mark.parametrize("body", [b"", b"[]", b"<html>", b'{"error": "no"}'])
async def test_a_403_without_a_readable_code_is_a_refusal(body):
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
    assert _gap(httpx.HTTPStatusError("403", request=request, response=httpx.Response(403, request=request, content=body))) == ("part_not_read_403", 0)
