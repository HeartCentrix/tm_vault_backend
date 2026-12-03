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
