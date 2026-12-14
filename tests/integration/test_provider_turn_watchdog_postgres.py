"""A provider turn that stops making progress ends (LIVENESS-AUDIT L1): its lease was renewed every 30 s
for as long as the database answered, so one parked await held the snapshot IN_PROGRESS and the job
RUNNING forever. The watchdog suspends a stalled turn with a durable strike and fails it after
PROVIDER_TURN_STALL_STRIKES; throttle and admission waits, and bodies still arriving, are not stalls."""
import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
import test_chat_catalogue_postgres as _catalogue

from shared import models, provider_work as work

store = _catalogue.store

pytestmark = pytest.mark.integration


@pytest.fixture
def stall(monkeypatch):
    monkeypatch.setenv('PROVIDER_TURN_STALL_S', '0.3')


async def enqueue(store, continuation=None):
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        return await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0,
                                      continuation=continuation)


def runner(store, resume, settle=None):
    from shared.provider_runtime import ProviderWorkRunner
    return ProviderWorkRunner(store.factory, resume, settle or AsyncMock(), renew_s=0.05)


async def work_row(store, work_id):
    async with store.factory() as db:
        return await db.get(models.ProviderWork, work_id)


async def complete(store, claim):
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, claim.snapshot_id)).status = models.SnapshotStatus.COMPLETED


async def parked(claim):
    await asyncio.Event().wait()   # e.g. a queue whose producer died


async def test_a_parked_turn_is_suspended_with_a_durable_strike(store, stall, capsys):
    receipt = await enqueue(store, {'message': {'jobId': 'kept'}})
    result = await asyncio.wait_for(runner(store, parked).run_once(), 10)
    assert result['provider_waiting']
    row = await work_row(store, receipt.work_id)
    assert row.state == 'WAITING' and row.last_reason == 'turn_stalled'
    assert row.continuation['stall_strikes'] == 1
    assert row.continuation['message'] == {'jobId': 'kept'}, 'the intake message must survive the strike'
    assert 'asyncio task dump' in capsys.readouterr().out, 'the stall prints where the turn was parked'


async def test_a_turn_that_stalls_every_time_fails_its_snapshot_with_the_reason(store, stall):
    receipt = await enqueue(store)
    calls = []

    async def stalls(claim):
        calls.append(1)
        await parked(claim)

    async def settle(work_id):   # the worker's single-resource settlement
        async with store.factory.begin() as db:
            row = await db.get(models.ProviderWork, work_id)
            snapshot = await db.get(models.Snapshot, row.snapshot_id)
            (await db.get(models.Job, row.job_id)).status = (models.JobStatus.FAILED
                if snapshot.status == models.SnapshotStatus.FAILED else models.JobStatus.COMPLETED)
        async with store.factory.begin() as db:
            await work.finish_parent_settlement(db, work_id)

    turns = runner(store, stalls, settle)
    for _ in range(3):
        assert (await asyncio.wait_for(turns.run_once(), 10))['provider_waiting']
    await asyncio.wait_for(turns.run_once(), 10)   # the next claim fails it instead of running it again
    assert len(calls) == 3
    assert await turns.settle_once()
    async with store.factory() as db:
        snapshot = await db.get(models.Snapshot, receipt.snapshot_id)
        job = await db.get(models.Job, receipt.job_id)
        row = await db.get(models.ProviderWork, receipt.work_id)
    assert snapshot.status == models.SnapshotStatus.FAILED
    reason = snapshot.extra_data['degraded_reason']
    assert reason.startswith('no progress for ') and reason.endswith(' min in 3 turns'), reason
    assert job.status == models.JobStatus.FAILED
    assert row.state == 'FAILED' and not row.parent_settle_pending


async def test_a_turn_that_swallows_the_first_cancel_is_cancelled_again(store, stall):
    receipt = await enqueue(store)
    swallowed = []

    async def swallow_once(claim):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            swallowed.append(1)   # py3.11 wait_for returns an inner result that finished in the same tick
        await asyncio.Event().wait()

    result = await asyncio.wait_for(runner(store, swallow_once).run_once(), 10)
    assert swallowed == [1] and result['provider_waiting']
    assert (await work_row(store, receipt.work_id)).continuation['stall_strikes'] == 1


async def test_a_cancel_deaf_turn_stops_renewing_and_records_its_strike(store, stall, monkeypatch):
    from shared import heartbeat
    exits = []
    monkeypatch.setattr(heartbeat, '_fatal_exit', lambda code=1: exits.append(code))
    monkeypatch.setenv('PROVIDER_ZOMBIE_EXIT_AFTER', '1')
    receipt = await enqueue(store)
    release = asyncio.Event()

    async def deaf(claim):   # e.g. a transport close that outlives every cancel
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                pass

    turns = runner(store, deaf)
    turn = asyncio.create_task(turns.run_once())
    try:
        for _ in range(200):   # the zombie's strike is its last write
            first = await work_row(store, receipt.work_id)
            if (first.continuation or {}).get('stall_strikes'):
                break
            await asyncio.sleep(0.05)
        await asyncio.sleep(0.3)
        later = await work_row(store, receipt.work_id)
        assert later.lease_expires_at == first.lease_expires_at, 'the zombie turn is still renewing its lease'
        assert later.state == 'RESUMING' and later.continuation['stall_strikes'] == 1
        assert exits == [1], 'the process must leave once it holds PROVIDER_ZOMBIE_EXIT_AFTER zombies'
    finally:
        release.set()
        await asyncio.wait({turn}, timeout=5)


async def test_a_held_throttle_longer_than_the_stall_bound_is_not_a_stall(store, stall):
    from shared.provider_admission import ProviderDeferred, ProviderRequestContext
    from shared.provider_runtime import ProviderTurnDeferred, provider_request_scope, wait_held_deferral
    receipt = await enqueue(store)

    async def throttled_once(claim):
        try:
            async with provider_request_scope():
                raise ProviderDeferred(ProviderRequestContext('tenant', 'app', 'graph'), 1.0,
                                       stage='provider_throttle', status=429)
        except ProviderTurnDeferred as deferred:
            await wait_held_deferral(deferred)   # Microsoft's Retry-After, slept out in the turn
        await complete(store, claim)
        return {'outcome': 'ok'}

    assert await asyncio.wait_for(runner(store, throttled_once).run_once(), 10) == {'outcome': 'ok'}
    assert (await work_row(store, receipt.work_id)).state == 'COMPLETED'


async def test_a_slow_body_that_keeps_arriving_is_not_a_stall(store, stall):
    from contextlib import asynccontextmanager
    from shared.provider_http import AdmittedHttpClient
    receipt = await enqueue(store)

    class Owner:
        tenant_id, client_id = 'tenant', 'app'

    class Limiter:
        @asynccontextmanager
        async def admit(self, context, **kwargs):
            yield

    class Slow(httpx.AsyncByteStream):
        async def __aiter__(self):
            for _ in range(8):   # 0.8 s of body, longer than the 0.3 s bound
                await asyncio.sleep(0.1)
                yield b'x'

    async def download(claim):
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, stream=Slow()))) as raw:
            client = AdmittedHttpClient(raw, Owner(), limiter=Limiter())
            async with client.stream('GET', 'https://graph.microsoft.com/v1.0/drives/d/items/i/content') as response:
                assert await response.aread() == b'x' * 8
        await complete(store, claim)
        return {'outcome': 'ok'}

    assert await asyncio.wait_for(runner(store, download).run_once(), 10) == {'outcome': 'ok'}
    assert (await work_row(store, receipt.work_id)).state == 'COMPLETED'


async def test_durable_progress_clears_the_strikes(store, stall):
    from shared.provider_runtime import yield_provider_turn
    receipt = await enqueue(store)
    assert (await asyncio.wait_for(runner(store, parked).run_once(), 10))['provider_waiting']

    async def stores_then_yields(claim):
        async with store.factory.begin() as db:
            snapshot = await db.get(models.Snapshot, claim.snapshot_id)
            db.add(models.SnapshotItem(id=uuid4(), snapshot_id=snapshot.id, tenant_id=store.tenant,
                backend_id=store.backend, item_type='EMAIL', external_id='m1', name='m1', content_size=10))
        yield_provider_turn()   # fair checkpoint after storing an item

    assert (await asyncio.wait_for(runner(store, stores_then_yields).run_once(), 10))['provider_waiting']
    row = await work_row(store, receipt.work_id)
    assert row.last_reason == 'fair_checkpoint'
    assert 'stall_strikes' not in row.continuation, row.continuation
    assert 'no_progress_turns' not in row.continuation, row.continuation


async def test_a_handler_with_its_own_longer_guard_is_not_cut_at_the_default(store, stall):
    from shared.provider_runtime import extend_turn_stall
    receipt = await enqueue(store)

    async def archive_like(claim):
        extend_turn_stall(5)       # e.g. ARCHIVE_STALL_ABORT_S + 600: the archive guard acts first
        await asyncio.sleep(0.8)   # silent longer than the 0.3 s default
        await complete(store, claim)
        return {'outcome': 'ok'}

    assert await asyncio.wait_for(runner(store, archive_like).run_once(), 10) == {'outcome': 'ok'}
    assert (await work_row(store, receipt.work_id)).state == 'COMPLETED'


@pytest.mark.parametrize('after_carry_s', [0, 0.8])
async def test_an_inline_carry_statement_is_not_struck_but_silence_after_it_is(store, stall, monkeypatch, after_carry_s):
    """COPY_WORK_ENABLED=false runs carry-forward INSERT...SELECTs inside the turn; one > 1 h is on record. While a
    turn holds a carry slot its bound is the database's statement backstop (DB_COMMAND_TIMEOUT_S), not the default."""
    from sqlalchemy import text
    from shared import database
    monkeypatch.setattr(database, 'async_session_factory', store.factory)
    monkeypatch.setenv('DB_COMMAND_TIMEOUT_S', '30')
    receipt = await enqueue(store)

    async def carries(claim):
        async with database.carry_forward_slot_session(str(claim.snapshot_id), lane='giant', what='mail carry') as db:
            await db.execute(text('SELECT pg_sleep(0.8)'))   # the copy: silent longer than the 0.3 s default
        await asyncio.sleep(after_carry_s)                      # outside the carry the default applies again
        await complete(store, claim)
        return {'outcome': 'ok'}

    result = await asyncio.wait_for(runner(store, carries).run_once(), 10)
    if after_carry_s:
        assert result['provider_waiting'], 'silence after the carry is a stall'
        assert (await work_row(store, receipt.work_id)).continuation['stall_strikes'] == 1
    else:
        assert result == {'outcome': 'ok'}
        assert (await work_row(store, receipt.work_id)).state == 'COMPLETED'
