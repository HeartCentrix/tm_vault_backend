"""A throttle spends the retry budget only with time really waited, and changing app stops once every app refused.

Dev tenant 2026-12-22 (MAIL full of one user): Exchange answered 429 without Retry-After for one mailbox to all
20 apps. Each answer charged its backoff step (60-600 s) to GRAPH_MAX_CUMULATIVE_WAIT_SECONDS, then the walk moved
to another app and skipped the sleep: 509 requests and "14,400 s" of budget in 98 s, 7 folders given up, mail PARTIAL.

Runs the real walkers, policy and app pool on a virtual clock; only the HTTP transport is faked.
"""
import asyncio
import json
import os
import selectors
import time
from types import SimpleNamespace
from urllib.parse import parse_qs

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

import httpx
import pytest

from shared import multi_app_manager as mam
from shared.config import settings
from shared.graph_batch import BatchClient, BatchRequest
from shared.graph_client import GraphClient
from shared.graph_ratelimit import GraphRetryExhaustedError

MAILBOX = "https://graph.microsoft.com/v1.0/users/u1/mailFolders/f1/messages/delta"
CAP, LONGEST_STEP = 14400, 600 * 1.2
PAGE = {"value": [{"id": "m1"}], "@odata.deltaLink": MAILBOX + "?$deltatoken=d"}


async def _walk(client, url):
    return [item async for page in client._iter_pages_hardened(url) for item in page["value"]]


async def _get(client, url):
    return (await client._get_hardened(url))["value"]


async def _post(client, url):
    return (await client._post_json(url, {"itemIds": ["a"]}))["value"]


async def _image(client, url):
    stream, _type, _size = await client.get_hosted_content("c1", "m1", "h1")
    return json.loads(b"".join([part async for part in stream]))["value"]


async def _batch(client, url):
    reply = (await BatchClient(client).batch([BatchRequest(id="a", method="GET", url="/users/u1/messages/m1")]))["a"]
    if reply.status != 200:
        raise GraphRetryExhaustedError(f"sub-request given up: {reply.status}")
    return reply.body["value"]


GAVE_UP = (GraphRetryExhaustedError, httpx.HTTPStatusError)
ROUTES = pytest.mark.parametrize("read", [_walk, _get, _post, _image])


@pytest.fixture
def graph(monkeypatch):
    """run(read, pool, answer) -> (items or exception, [(virtual second, app)] of every Graph request)."""
    skipped = 0.0
    monotonic, wall = time.monotonic, time.time
    monkeypatch.setattr(time, "monotonic", lambda: monotonic() + skipped)
    monkeypatch.setattr(time, "time", lambda: wall() + skipped)

    class Selector(selectors.DefaultSelector):
        def select(self, timeout=None):
            nonlocal skipped
            skipped += max(0.0, timeout or 0.0)
            return super().select(0)

    async def no_tenant_valve(*_a, **_k):
        return 0.0

    monkeypatch.setattr("shared.graph_rate_limiter.graph_rate_limiter.acquire", no_tenant_valve)

    def run(read, pool, answer, url=MAILBOX):
        apps = [{"index": i, "client_id": f"app-{i}", "client_secret": "s", "tenant_id": "t"} for i in range(pool)]
        monkeypatch.setattr(mam, "settings", SimpleNamespace(
            GRAPH_APPS=apps, GRAPH_APP_PACE_REQS_PER_SEC=settings.GRAPH_APP_PACE_REQS_PER_SEC))
        monkeypatch.setattr(mam, "multi_app_manager", mam.MultiAppManager())
        requests, start = [], time.monotonic()

        def transport(request):
            nonlocal skipped
            skipped += 0.2   # one round trip
            if request.url.host == "login.microsoftonline.com":
                app = parse_qs(request.content.decode())["client_id"][0]
                return httpx.Response(200, json={"access_token": app, "expires_in": 3600})
            app = request.headers["Authorization"].removeprefix("Bearer ")
            at = time.monotonic() - start
            requests.append((at, app))
            assert len(requests) < 5000, "hot loop"
            reply = answer(at, app)
            if request.url.path.endswith("/$batch") and reply.status_code != 502:
                sub = {"id": "a", "status": reply.status_code, "headers": dict(reply.headers),
                       "body": reply.json() if reply.content else {}}
                return httpx.Response(200, json={"responses": [sub]})
            return reply

        async def go():
            client = GraphClient("app-0", "s", "t")
            async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as http:
                async def shared_http():
                    return http
                client._get_shared_http = shared_http
                try:
                    return await read(client, url)
                except GAVE_UP as exc:
                    return exc

        loop = asyncio.SelectorEventLoop(Selector())
        try:
            return loop.run_until_complete(go()), requests
        finally:
            loop.close()

    return run


def _waits(requests):
    return [b - a for (a, _), (b, _) in zip(requests, requests[1:])]


@ROUTES
@pytest.mark.parametrize("pool", [1, 3, 20])
def test_mailbox_refused_to_every_app_is_waited_out_not_given_up(graph, read, pool):
    """Exchange refuses the mailbox to all apps for 30 min, no Retry-After: the listing survives it, each app is
    tried once, then every retry waits its backoff step."""
    result, requests = graph(read, pool, lambda at, app: (
        httpx.Response(429) if at < 1800 else httpx.Response(200, json=PAGE)))
    assert result == [{"id": "m1"}]
    assert len({app for _, app in requests[:pool]}) == pool   # one quick try per app of the pool in use
    waits = _waits(requests)[pool - 1:]
    assert 48 <= waits[0] <= 75                               # then the FIRST step: skipped steps are not used up
    assert min(waits) >= 48 and len(requests) <= pool + 20


@ROUTES
def test_endless_429_is_given_up_only_after_the_cap_was_really_waited(graph, read):
    result, requests = graph(read, 20, lambda at, app: httpx.Response(429))
    assert isinstance(result, GAVE_UP)
    waited = requests[-1][0]
    assert CAP - LONGEST_STEP - 60 <= waited <= CAP + 60


@ROUTES
def test_another_app_still_replaces_the_wait_when_it_is_served(graph, read):
    result, requests = graph(read, 3, lambda at, app: (
        httpx.Response(200, json=PAGE) if app == "app-1"
        else httpx.Response(429, headers={"Retry-After": "90"})))
    assert result == [{"id": "m1"}]
    assert requests[-1][0] < 30 and len(requests) <= 3


@ROUTES
def test_retry_after_from_every_app_is_waited_in_full(graph, read):
    result, requests = graph(read, 3, lambda at, app: (
        httpx.Response(429, headers={"Retry-After": "90"}) if at < 80 else httpx.Response(200, json=PAGE)))
    assert result == [{"id": "m1"}]
    assert len(requests) == 4 and 90 <= _waits(requests)[-1] <= 95


def _busiest_minute(requests):
    return max(sum(1 for t, _ in requests if at <= t < at + 60) for at, _ in requests)


@pytest.mark.parametrize("headers", [{}, {"Retry-After": "30"}])
@pytest.mark.parametrize("pool", [1, 20])
def test_batch_sub_request_outlives_a_mailbox_wide_throttle(graph, pool, headers):
    result, requests = graph(_batch, pool, lambda at, app: (
        httpx.Response(429, headers=headers) if at < 600 else httpx.Response(200, json=PAGE)))
    assert result == [{"id": "m1"}]
    assert _busiest_minute(requests) <= pool + 6 and len(requests) <= pool + 40


@pytest.mark.parametrize("headers", [{}, {"Retry-After": "30"}])
def test_batch_gives_up_only_after_the_cap_was_really_waited(graph, headers):
    result, requests = graph(_batch, 20, lambda at, app: httpx.Response(429, headers=headers))
    assert isinstance(result, GAVE_UP)
    assert CAP - 60 <= requests[-1][0] <= CAP + 900      # then its usual last attempts


@pytest.mark.parametrize("read", [_walk, _get])
def test_gateway_errors_back_off_and_end_at_the_cap(graph, read):
    """Single GET sent 502/504 to decide(), which has no rule for them: about two requests a second, no end."""
    result, requests = graph(read, 20, lambda at, app: (
        httpx.Response(502) if at < 300 else httpx.Response(200, json=PAGE)))
    assert result == [{"id": "m1"}] and _busiest_minute(requests) <= 10
    result, requests = graph(read, 20, lambda at, app: httpx.Response(504))
    assert isinstance(result, GAVE_UP) and CAP - 60 <= requests[-1][0] <= CAP * 1.1


@pytest.mark.parametrize("read", [_post, _image])
def test_other_errors_keep_their_few_attempts(graph, read):
    result, requests = graph(read, 1, lambda at, app: httpx.Response(504))
    assert isinstance(result, GAVE_UP) and len(requests) in (5, 6)
