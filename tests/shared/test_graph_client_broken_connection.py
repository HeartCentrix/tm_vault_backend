"""fresh-1 2026-12-06: the Graph endpoint restarted mid-request; three workers then failed every request with
httpx.LocalProtocolError for good (one dead pooled HTTP/2 connection reused by every retry, up to the 4 h
cumulative cap), holding their backups' leases. A request failing that way must leave the next one a new pool."""
import asyncio

import httpx
import pytest


class _Inner(httpx.AsyncBaseTransport):
    def __init__(self, broken):
        self.broken, self.closed = broken, False

    async def handle_async_request(self, request):
        if self.broken:
            raise httpx.LocalProtocolError("Invalid input ConnectionInputs.SEND_HEADERS in state ConnectionState.CLOSED")
        return httpx.Response(200, json={"ok": True})

    async def aclose(self):
        self.closed = True


async def test_a_broken_connection_does_not_fail_every_later_request():
    from shared.graph_client import _FreshPoolOnBrokenConnection
    made = []

    def factory():
        made.append(_Inner(broken=not made))   # the first pool holds the dead connection
        return made[-1]
    client = httpx.AsyncClient(transport=_FreshPoolOnBrokenConnection(factory, close_after_s=0))
    url = "https://graph.microsoft.com/v1.0/users/a/mail"
    with pytest.raises(httpx.LocalProtocolError):
        await client.get(url)
    assert (await client.get(url)).status_code == 200      # the retry gets a new pool
    assert (await client.get(url)).status_code == 200
    await asyncio.sleep(0.05)
    assert len(made) == 2 and made[0].closed
    await client.aclose()
    assert made[1].closed


async def test_graph_client_shared_http_uses_it(monkeypatch):
    from shared.graph_client import GraphClient, _FreshPoolOnBrokenConnection
    monkeypatch.setenv("GRAPHCLIENT_HTTP2", "false")
    gc = GraphClient("app", "secret", "tenant")
    try:
        await gc._get_shared_http()
        assert isinstance(gc._http._transport, _FreshPoolOnBrokenConnection)
    finally:
        await gc.aclose()
