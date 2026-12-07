"""First real tenant (2026-12-06): one mailbox's [MIME-BULK] took 15 min, 9 of 11 messages failing on
RemoteProtocolError after the full 5-attempt backoff each, before the single-message retry (its own
retries, fresh pool) fetched every one in 5 s. A bulk fetch now gives a transport failure one retry and
hands the message to the single-message path."""
import httpx


class _Dead(httpx.AsyncBaseTransport):
    def __init__(self):
        self.calls = 0

    async def handle_async_request(self, request):
        self.calls += 1
        raise httpx.RemoteProtocolError("Server disconnected without sending a response.")


async def test_bulk_mime_hands_a_transport_failure_back_after_one_retry(monkeypatch):
    import shared.graph_client as gcm
    from shared.multi_app_manager import multi_app_manager
    monkeypatch.setattr(multi_app_manager, "apps", [])
    slept = []

    async def sleep(s):
        slept.append(s)
    monkeypatch.setattr(gcm.asyncio, "sleep", sleep)
    dead = _Dead()
    gc = gcm.GraphClient("app", "secret", "tenant")
    client = httpx.AsyncClient(transport=dead)

    async def token():
        return "t"

    async def shared():
        return client
    monkeypatch.setattr(gc, "_get_token", token)
    monkeypatch.setattr(gc, "_get_shared_http", shared)
    out = await gc.get_messages_mime_concurrent("user", ["m1"])
    assert isinstance(out["m1"], httpx.RemoteProtocolError)
    assert dead.calls == 2 and sum(slept) <= 2.0
    # The single-message fallback keeps its full retry budget.
    dead.calls = 0
    try:
        await gc.get_message_mime_source("user", "m1")
    except httpx.RemoteProtocolError:
        pass
    assert dead.calls == 5
    await client.aclose()
