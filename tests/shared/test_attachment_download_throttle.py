"""Mail/event attachment $value downloads must ride out Graph throttling.

Azure 32-user rehearsal: get_message_attachment_content made one GET and
raised on 429 even with Retry-After, so 20 attachments went missing and the
mailbox ended PARTIAL. Same single-shot pattern in get_event_attachment_content.
"""
import os
os.environ.setdefault('ALLOW_DEV_JWT_SECRETS', 'true')
import httpx
import pytest
from shared.graph_client import GraphClient


@pytest.mark.parametrize('fetch', [
    lambda g: g.get_message_attachment_content('u', 'm', 'a'),
    lambda g: g.get_event_attachment_content('u', 'e', 'a'),
], ids=['message', 'event'])
@pytest.mark.asyncio
async def test_attachment_download_honours_retry_after(monkeypatch, fetch):
    calls, sleeps = [], []

    def handler(request):
        calls.append(request.url.path)
        if len(calls) == 1:
            return httpx.Response(429, headers={'Retry-After': '7'})
        return httpx.Response(200, content=b'BYTES')

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    g = GraphClient('app', 'secret', 'tenant')

    async def token(*a, **k):
        return 't'

    async def fake_sleep(s):
        sleeps.append(s)

    async def shared_http():
        return http

    monkeypatch.setattr(g, '_get_token', token)
    monkeypatch.setattr(g, '_get_shared_http', shared_http)
    monkeypatch.setattr('shared.graph_client.asyncio.sleep', fake_sleep)

    assert await fetch(g) == b'BYTES'
    assert len(calls) == 2
    assert sleeps and sleeps[0] >= 7  # waited the full Retry-After before retrying
    await http.aclose()


def _client(monkeypatch, handler):
    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    g = GraphClient('app', 'secret', 'tenant')

    async def token(*a, **k):
        return 't'

    async def shared_http():
        return http

    monkeypatch.setattr(g, '_get_token', token)
    monkeypatch.setattr(g, '_get_shared_http', shared_http)
    return g, http


@pytest.mark.asyncio
async def test_attachment_download_rides_out_a_sustained_throttle(monkeypatch):
    """Azure 32-user rehearsal: Exchange answered 429 with Retry-After 2 s for minutes; five
    attempts gave a ~10 s budget, so 34k attachments were dropped as ATT-FAIL."""
    calls, sleeps = [], []

    def handler(request):
        calls.append(1)
        if len(calls) <= 30:
            return httpx.Response(429, headers={'Retry-After': '2'})
        return httpx.Response(200, content=b'BYTES')

    async def fake_sleep(s):
        sleeps.append(s)

    g, http = _client(monkeypatch, handler)
    monkeypatch.setattr('shared.graph_client.asyncio.sleep', fake_sleep)
    assert await g.get_message_attachment_content('u', 'm', 'a') == b'BYTES'
    assert len(calls) == 31
    await http.aclose()


@pytest.mark.asyncio
async def test_attachment_download_throttle_wait_is_bounded(monkeypatch):
    monkeypatch.setenv('GRAPH_THROTTLE_RETRY_BUDGET_S', '10')
    sleeps = []

    async def fake_sleep(s):
        sleeps.append(s)

    g, http = _client(monkeypatch, lambda r: httpx.Response(429, headers={'Retry-After': '2'}))
    monkeypatch.setattr('shared.graph_client.asyncio.sleep', fake_sleep)
    with pytest.raises(httpx.HTTPStatusError):
        await g.get_message_attachment_content('u', 'm', 'a')
    assert sum(sleeps) <= 10 and len(sleeps) == 5
    await http.aclose()


@pytest.mark.asyncio
async def test_mailbox_requests_per_app_never_exceed_graphs_four(monkeypatch):
    """Graph allows 4 concurrent requests per app+mailbox; the worker ran 8 $value downloads per
    mailbox on one app, so half of them were 429'd on every wave."""
    import asyncio
    inflight = {'now': 0, 'max': 0}
    release = asyncio.Event()

    async def handler(request):
        inflight['now'] += 1
        inflight['max'] = max(inflight['max'], inflight['now'])
        await release.wait()
        inflight['now'] -= 1
        if request.url.path.endswith('/attachments'):
            return httpx.Response(200, json={'value': []})
        return httpx.Response(200, content=b'B')

    g, http = _client(monkeypatch, handler)
    tasks = [asyncio.ensure_future(g.get_message_attachment_content('User', 'm', str(i)))
             for i in range(8)]
    tasks.append(asyncio.ensure_future(g.list_message_attachments('user', 'm')))
    for _ in range(50):
        await asyncio.sleep(0)
    peak = inflight['max']
    release.set()
    await asyncio.gather(*tasks, return_exceptions=True)
    await http.aclose()
    assert peak == 4


@pytest.mark.parametrize("status", [429, 503])
@pytest.mark.parametrize("header", ["0", "-5", "1e-50", "-Inf"])
async def test_throttle_cannot_replenish_its_own_wait_budget(monkeypatch, status, header):
    monkeypatch.setenv("GRAPH_THROTTLE_RETRY_BUDGET_S", "2")
    calls, waits = [], []

    def handler(request):
        calls.append(request.url.path)
        # Even the unfixed client must terminate this offline regression test.
        if len(calls) > 3:
            return httpx.Response(200, content=b"past the budget")
        return httpx.Response(status, headers={"Retry-After": header})

    async def sleep(delay):
        waits.append(delay)

    g, http = _client(monkeypatch, handler)
    monkeypatch.setattr("shared.graph_client.asyncio.sleep", sleep)
    async with http:
        with pytest.raises(httpx.HTTPStatusError) as failure:
            await g.get_message_attachment_content("u", "m", "a")
    assert failure.value.response.status_code == status
    assert len(calls) <= 3 and all(delay >= 1 for delay in waits)
    assert sum(waits) <= 2


@pytest.mark.parametrize("budget", ["inf", "NaN", "-Inf"])
async def test_download_rejects_nonfinite_throttle_budget_before_io(monkeypatch, budget):
    monkeypatch.setenv("GRAPH_THROTTLE_RETRY_BUDGET_S", budget)
    g, http = _client(monkeypatch, lambda request: pytest.fail("unexpected request"))
    async with http:
        with pytest.raises(ValueError, match="GRAPH_THROTTLE_RETRY_BUDGET_S"):
            await g.get_event_attachment_content("u", "e", "a")


@pytest.mark.parametrize("status", [429, 503])
async def test_zero_delay_retry_can_still_recover_bytes(monkeypatch, status):
    monkeypatch.setenv("GRAPH_THROTTLE_RETRY_BUDGET_S", "1")
    waits = []
    responses = iter([
        httpx.Response(status, headers={"Retry-After": "0"}),
        httpx.Response(200, content=b"full-attachment"),
    ])

    async def sleep(delay):
        waits.append(delay)

    g, http = _client(monkeypatch, lambda request: next(responses))
    monkeypatch.setattr("shared.graph_client.asyncio.sleep", sleep)
    async with http:
        assert await g.get_event_attachment_content("u", "e", "a") == b"full-attachment"
    assert waits == [1]


_GRAPH_FAILURE = (b'{"error":{"code":"InternalServerError","message":"Stream interrupted",'
                  b'"innerError":{"date":"2026-12-14","request-id":"bad-stream",'
                  b'"client-request-id":"check"}}}')


@pytest.mark.parametrize("first", [
    (200, b"first chunk" + _GRAPH_FAILURE),
    (206, b"short"),
])
@pytest.mark.asyncio
async def test_binary_read_retries_partial_success(monkeypatch, first):
    calls = []

    def respond(request):
        calls.append(request)
        return httpx.Response(first[0], content=first[1]) if len(calls) == 1 else httpx.Response(200, content=b"whole")

    async def no_wait(_):
        pass

    graph, client = _client(monkeypatch, respond)
    monkeypatch.setattr("shared.graph_client.asyncio.sleep", no_wait)
    async with client:
        assert await graph.get_message_attachment_content("u", "m", "a") == b"whole"
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_broken_stream_never_becomes_a_completed_attachment(monkeypatch):
    attempts = []

    def respond(request):
        attempts.append(request)
        return httpx.Response(200, content=b"data" + _GRAPH_FAILURE)

    async def no_wait(_):
        pass

    graph, client = _client(monkeypatch, respond)
    monkeypatch.setattr("shared.graph_client.asyncio.sleep", no_wait)
    async with client:
        with pytest.raises(httpx.RemoteProtocolError):
            await graph.get_message_attachment_content("u", "m", "a")
    assert len(attempts) == 5


@pytest.mark.asyncio
async def test_arbitrary_file_can_contain_error_text(monkeypatch):
    body = b'prefix{"error":{"code":"InternalServerError","message":"example"}}'
    graph, client = _client(monkeypatch, lambda r: httpx.Response(200, content=body))
    async with client:
        assert await graph.get_message_attachment_content("u", "m", "a") == body
