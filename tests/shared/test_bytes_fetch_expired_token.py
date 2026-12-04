"""An expired-token 401 on a binary Graph GET must re-mint and retry.

Azure rehearsal 2026-12-04: 10 mail attachment downloads failed first pass on
401 InvalidAuthenticationToken ("Access token has expired or is not yet
valid") -- Graph returns it for a token the cache still thinks is fresh.
_get_bytes_retrying treated every 401 as permanent; other 401s still are.
"""
import os
os.environ.setdefault('ALLOW_DEV_JWT_SECRETS', 'true')
import httpx
import pytest
from shared.graph_client import GraphClient

EXPIRED = {'error': {'code': 'InvalidAuthenticationToken',
                     'message': 'Access token has expired or is not yet valid.'}}


def _client(monkeypatch, responses):
    seen, minted, waits = [], [], []

    def handler(request):
        seen.append(request.headers['Authorization'])
        return responses[min(len(seen), len(responses)) - 1]

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    g = GraphClient('app', 'secret', 'tenant')

    async def token(*a, **k):
        if g._access_token is None or not minted:
            minted.append(f't{len(minted)}')
            g._access_token = minted[-1]
        return g._access_token

    async def no_sleep(seconds):
        waits.append(seconds)

    async def shared():
        return http
    monkeypatch.setattr(g, '_get_token', token)
    monkeypatch.setattr(g, '_get_shared_http', shared)
    monkeypatch.setattr('shared.graph_client.asyncio.sleep', no_sleep)
    g.waits = waits
    return g, seen


@pytest.mark.asyncio
async def test_expired_token_401_refreshes_and_retries(monkeypatch):
    g, seen = _client(monkeypatch, [httpx.Response(401, json=EXPIRED),
                                    httpx.Response(200, content=b'BYTES')])
    assert await g.get_message_attachment_content('u', 'm', 'a') == b'BYTES'
    assert seen == ['Bearer t0', 'Bearer t1']  # the retry used a fresh token


@pytest.mark.asyncio
async def test_expired_token_401_retry_is_bounded(monkeypatch):
    g, seen = _client(monkeypatch, [httpx.Response(401, json=EXPIRED)])
    with pytest.raises(httpx.HTTPStatusError):
        await g.get_message_mime_source('u', 'm')
    assert len(seen) == 3
    # Rehearsal: two back-to-back re-mints all landed in one rejection window (3 x 401).
    assert sum(g.waits) >= 5


@pytest.mark.asyncio
async def test_other_401_gets_one_remint_then_fails(monkeypatch):
    # Real Graph also signals expiry with an empty body or another code: one waited re-mint.
    g, seen = _client(monkeypatch, [httpx.Response(401, json={'error': {'code': 'Unauthorized'}})])
    with pytest.raises(httpx.HTTPStatusError):
        await g.get_message_attachment_content('u', 'm', 'a')
    assert seen == ['Bearer t0', 'Bearer t1'] and g.waits
