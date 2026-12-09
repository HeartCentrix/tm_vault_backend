"""Writes to Microsoft wait out a 429 and resend, bounded.

2026-12-09 real tenant: a 429 (Microsoft did NOT run the request) failed restore and export items
outright. Calendar, SharePoint files, file versions and every other _post/_put/_patch/_delete
caller, plus small-file upload, MIME mail import and upload-session creation, now honour
Retry-After: at most GRAPH_WRITE_429_RETRIES resends, and only while the asked wait is
<= GRAPH_WRITE_MAX_WAIT_S. Other errors are not resent."""
import httpx
import pytest

from shared import graph_ratelimit as grl
from shared.graph_client import GraphClient

URL = "https://graph.microsoft.com/v1.0/users/u/events"


class _Sess:
    def __init__(self, handler):
        self.client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

    async def __aenter__(self):
        return self.client

    async def __aexit__(self, *exc):
        await self.client.aclose()


def _gc(handler):
    g = GraphClient.__new__(GraphClient)
    g.client_id = "app-1"
    g._http_session = lambda: _Sess(handler)

    async def _tok():
        return "tok"
    g._get_token = _tok
    return g


def _script(*codes, retry_after="7"):
    calls = []

    def handler(request):
        calls.append(request.method)
        code = codes[min(len(calls), len(codes)) - 1]
        headers = {"Retry-After": retry_after} if code == 429 else {}
        body = {"id": "x", "uploadUrl": "https://up.example/1"} if code < 400 else {"error": {"code": "TooManyRequests"}}
        return httpx.Response(code, headers=headers, json=body)
    return handler, calls


@pytest.fixture
def slept(monkeypatch):
    waits = []

    async def _sleep(seconds):
        waits.append(seconds)
    monkeypatch.setattr(grl.asyncio, "sleep", _sleep)
    return waits


WRITES = {
    "_post": lambda g: g._post(URL, {"a": 1}),
    "_put": lambda g: g._put(URL, b"bytes"),
    "_patch": lambda g: g._patch(URL, {"a": 1}),
    "_delete": lambda g: g._delete(URL),
    "upload_small_file_to_drive": lambda g: g.upload_small_file_to_drive("d", "a/b.txt", b"x"),
    "create_mime_message": lambda g: g.create_mime_message("u", b"Subject: x\r\n\r\nhi"),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("write", sorted(WRITES))
async def test_write_waits_out_429_and_resends(write, slept):
    handler, calls = _script(429, 429, 200)
    await WRITES[write](_gc(handler))
    assert len(calls) == 3
    assert slept == [7.0, 7.0]


@pytest.mark.asyncio
async def test_a_wait_longer_than_the_cap_is_not_sat_out(slept):
    handler, calls = _script(429, retry_after="1200")  # default cap 900 s (TM-scale cooldowns up to 15 min)
    with pytest.raises(httpx.HTTPStatusError):
        await _gc(handler)._post(URL, {})
    assert len(calls) == 1 and slept == []


@pytest.mark.asyncio
async def test_resends_are_bounded(monkeypatch, slept):
    monkeypatch.setenv("GRAPH_WRITE_429_RETRIES", "2")
    handler, calls = _script(429)
    with pytest.raises(httpx.HTTPStatusError):
        await _gc(handler)._post(URL, {})
    assert len(calls) == 3


@pytest.mark.asyncio
async def test_other_errors_are_not_resent(slept):
    handler, calls = _script(400)
    with pytest.raises(httpx.HTTPStatusError):
        await _gc(handler)._post(URL, {})
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_limiter_hold_before_sending_is_waited_out_and_resent(slept):
    # Real tenant 2026-12-09: the archive preview converter dropped Adele's request when the
    # shared limiter (Exchange import cooldown) raised ProviderDeferred BEFORE sending.
    from shared.provider_admission import ProviderDeferred
    sends = []

    async def send():
        sends.append(1)
        if len(sends) < 3:
            raise ProviderDeferred(None, 11.0)
        return httpx.Response(200, json={})
    resp = await grl.resend_on_429(send)
    assert resp.status_code == 200 and len(sends) == 3 and slept == [11.0, 11.0]


@pytest.mark.asyncio
async def test_long_limiter_hold_is_raised_not_sat_out(slept):
    from shared.provider_admission import ProviderDeferred

    async def send():
        raise ProviderDeferred(None, 1200.0)
    with pytest.raises(ProviderDeferred):
        await grl.resend_on_429(send)
    assert slept == []


async def _no_bytes():
    if False:
        yield b""

UPLOADS = {
    "upload_small_file_to_drive": lambda g: g.upload_small_file_to_drive("d", "a/b.txt", b"x"),
    "upload_large_file_to_drive": lambda g: g.upload_large_file_to_drive("d", "a/b.bin", b"x" * 10, 10),
    "upload_large_file_stream_to_drive": lambda g: g.upload_large_file_stream_to_drive("d", "a/b.bin", _no_bytes(), 10),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("upload", sorted(UPLOADS))
async def test_an_upload_still_throttled_fails_as_a_throttle(upload, monkeypatch, slept):
    """Past the resends, a 429 on the upload (or its session create) must stay recognisable as a
    throttle: Microsoft wrote nothing, so the restore's later pass may run the file again."""
    from shared.restore_passes import is_throttle_failure
    monkeypatch.setenv("GRAPH_WRITE_429_RETRIES", "0")
    handler, calls = _script(429)
    with pytest.raises(Exception) as err:
        await UPLOADS[upload](_gc(handler))
    assert is_throttle_failure(err.value) and len(calls) == 1


@pytest.mark.asyncio
async def test_a_ten_minute_cooldown_is_waited_out_not_failed(slept):
    # TM scale: Exchange/SharePoint can ask for ~10 min under tenant-wide load; failing at once left it to luck.
    handler, calls = _script(429, 200, retry_after="600")
    await _gc(handler)._post(URL, {})
    assert len(calls) == 2 and slept == [600.0]


# ── a 5xx / timeout on a create may mean Microsoft DID create it: never resend blindly ──

@pytest.mark.asyncio
async def test_mime_create_5xx_is_not_resent(slept):
    handler, calls = _script(503, 201)
    with pytest.raises(Exception):
        await _gc(handler).create_mime_message("u", b"Subject: x\r\n\r\nhi")
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_small_upload_with_rename_5xx_is_not_resent(slept):
    # conflictBehavior=rename: a resend after a write that landed makes "f 1.txt".
    handler, calls = _script(503, 201)
    with pytest.raises(Exception):
        await _gc(handler).upload_small_file_to_drive("d", "a/b.txt", b"x", conflict_behavior="rename")
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_small_upload_with_replace_5xx_is_resent(slept):
    handler, calls = _script(503, 201)
    await _gc(handler).upload_small_file_to_drive("d", "a/b.txt", b"x", conflict_behavior="replace")
    assert len(calls) == 2


def _recording(*outcomes):
    bodies = []

    def handler(request):
        import json as _json
        bodies.append(_json.loads(request.content))
        out = outcomes[min(len(bodies), len(outcomes)) - 1]
        if isinstance(out, Exception):
            raise out
        return httpx.Response(out, json={"id": "ev"} if out < 400 else {})
    return handler, bodies


@pytest.mark.asyncio
@pytest.mark.parametrize("first", [503, httpx.ReadTimeout("t")], ids=["503", "timeout"])
async def test_event_create_resends_with_the_same_transaction_id(first, slept):
    handler, bodies = _recording(first, 201)
    out = await _gc(handler).create_calendar_event("u", {"subject": "s"}, transaction_id="tx-1")
    assert out["id"] == "ev" and len(bodies) == 2
    assert [b["transactionId"] for b in bodies] == ["tx-1", "tx-1"]


@pytest.mark.asyncio
async def test_event_create_without_transaction_id_is_not_resent_on_5xx(slept):
    handler, bodies = _recording(503, 201)
    with pytest.raises(httpx.HTTPStatusError):
        await _gc(handler).create_calendar_event("u", {"subject": "s"})
    assert len(bodies) == 1 and "transactionId" not in bodies[0]


@pytest.mark.asyncio
async def test_event_create_4xx_is_not_resent(slept):
    handler, bodies = _recording(400, 201)
    with pytest.raises(httpx.HTTPStatusError):
        await _gc(handler).create_calendar_event("u", {"subject": "s"}, transaction_id="tx-1")
    assert len(bodies) == 1
