"""A throttled read inside provider_hold_turn_scope is slept out and sent again by the shared HTTP
adapter, so work that would restart from nothing (a SharePoint site's turn: dev tenant 2026-12-10,
227 turns of ~25 s each cut by SharePoint's ~50 s Retry-After, no row stored) keeps its progress.
Without a hold the deferral still hands the turn back."""
import asyncio
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace

import httpx
import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")


@pytest.fixture
async def adapter(monkeypatch):
    from shared import provider_http, provider_runtime as runtime
    sleeps, sent = [], []
    real_sleep = asyncio.sleep

    async def fake_sleep(seconds, *args, **kwargs):
        sleeps.append(seconds)
        await real_sleep(0)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)

    @asynccontextmanager
    async def admitted(limiter, context, **kwargs):
        yield
    monkeypatch.setattr(provider_http, "_admitted", admitted)

    async def nothing(*args, **kwargs):
        return None
    monkeypatch.setattr(provider_http, "_clear_failing", nothing)
    monkeypatch.setattr(provider_http.AdmittedHttpClient, "_cooldown_after_send", nothing)
    monkeypatch.setattr(runtime, "account_provider_attempt", nothing)

    @asynccontextmanager
    async def scope(*args, **kwargs):
        yield
    monkeypatch.setattr(runtime, "provider_attempt_scope", scope)   # unit bookkeeping needs a DB
    monkeypatch.setattr(runtime, "provider_transfer_scope", scope)

    def handler(request):
        sent.append(str(request.url))
        if len(sent) == 1:
            return httpx.Response(429, headers={"Retry-After": "50"}, json={})
        return httpx.Response(200, json={"value": ["ok"]})

    raw = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    owner = SimpleNamespace(tenant_id="tenant", client_id="app")
    client = provider_http.AdmittedHttpClient(raw, owner, limiter=SimpleNamespace())
    execution = runtime.ProviderExecution(None, None)
    marker = runtime._EXECUTION.set(execution)
    yield runtime, client, execution, sleeps, sent
    runtime._EXECUTION.reset(marker)


async def test_held_throttled_read_waits_and_is_sent_again(adapter):
    runtime, client, execution, sleeps, sent = adapter
    async with runtime.provider_hold_turn_scope():
        response = await client.get("https://graph.microsoft.com/v1.0/sites/s/lists")
    assert response.status_code == 200 and response.json() == {"value": ["ok"]}
    assert len(sent) == 2 and execution.deferred is None
    assert any(49 < s <= 50 for s in sleeps)


async def test_held_throttled_stream_waits_and_is_opened_again(adapter):
    runtime, client, execution, sleeps, sent = adapter
    async with runtime.provider_hold_turn_scope():
        async with client.stream("GET", "https://graph.microsoft.com/v1.0/sites/s/lists") as response:
            await response.aread()
    assert response.status_code == 200 and len(sent) == 2 and execution.deferred is None


async def test_without_a_hold_the_throttle_still_hands_the_turn_back(adapter):
    runtime, client, execution, sleeps, sent = adapter
    with pytest.raises(runtime.ProviderTurnDeferred):
        await client.get("https://graph.microsoft.com/v1.0/sites/s/lists")
    assert len(sent) == 1 and execution.deferred is not None


async def test_a_sharepoint_site_backup_runs_with_its_turn_held(monkeypatch):
    """Every turn of a site restarted it from its first list; under SharePoint's ~50 s throttles no turn
    ever finished (dev tenant 2026-12-10: 12 sites stuck for 80 min)."""
    import importlib.util, pathlib, sys
    from shared import provider_runtime as runtime
    path = pathlib.Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py"
    spec = importlib.util.spec_from_file_location("held_sp_worker", path)
    bw = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = bw
    spec.loader.exec_module(bw)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    seen = []

    async def site(*args, **kwargs):
        seen.append(runtime._HOLD.get() is not None)
        return {"item_count": 0}
    monkeypatch.setattr(worker, "_backup_sharepoint_site", site, raising=False)
    assert await worker.backup_sharepoint(None, None, None, None, {}) == {"item_count": 0}
    assert seen == [True] and runtime._HOLD.get() is None


async def test_a_response_body_that_stops_arriving_times_out(adapter, monkeypatch):
    """tmv-a 2026-12-10: two mailbox turns waited 25+ minutes in aread() on a mailFolders/delta
    response; on the shared HTTP/2 connection other streams kept the socket busy, so httpx's per-read
    timeout (600 s) never fired and the turn hung with its lease renewed."""
    import httpx
    from shared import provider_http
    runtime, client, execution, sleeps, sent = adapter
    monkeypatch.setenv("PROVIDER_RESPONSE_READ_S", "0.05")

    class Stalled(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'{"value": ['
            await asyncio.Event().wait()          # the rest never arrives

    async def handler(request):
        return httpx.Response(200, stream=Stalled())
    client.raw = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    with pytest.raises(httpx.ReadTimeout):
        await asyncio.wait_for(client.get("https://graph.microsoft.com/v1.0/users/u/mailFolders/delta"), 5)


async def test_a_response_that_never_starts_times_out(adapter, monkeypatch):
    """tmv-a 2026-12-10: the shared inbox's attachment step waited 15+ minutes for response headers on the
    shared HTTP/2 connection (httpcore _receive_response); the body deadline alone did not cover it."""
    import httpx
    runtime, client, execution, sleeps, sent = adapter
    monkeypatch.setenv("PROVIDER_RESPONSE_READ_S", "0.05")

    async def handler(request):
        await asyncio.Event().wait()                 # no headers ever
    client.raw = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    with pytest.raises(httpx.ReadTimeout):
        await asyncio.wait_for(client.get("https://graph.microsoft.com/v1.0/users/u/messages/m/attachments"), 5)
    with pytest.raises(httpx.ReadTimeout):
        async def opened():
            async with client.stream("GET", "https://graph.microsoft.com/v1.0/users/u/messages/m/$value"):
                pass
        await asyncio.wait_for(opened(), 5)
