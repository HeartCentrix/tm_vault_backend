"""How a provider turn ends decides whether its backup can loop forever (LIVENESS-AUDIT L10, L12, L7)."""
import asyncio
from unittest.mock import AsyncMock
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import update
import test_chat_catalogue_postgres as _catalogue
from test_provider_turn_watchdog_postgres import complete, enqueue, runner, work_row

from shared import models, provider_work as work

store = _catalogue.store

pytestmark = pytest.mark.integration


async def expire_lease(store, work_id):
    async with store.factory.begin() as db:
        await db.execute(update(models.ProviderWork).where(models.ProviderWork.id == work_id)
            .values(lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)))


async def fails(claim):
    raise RuntimeError('graph client could not be built')   # e.g. before the handler's own try


@pytest.fixture
def no_progress(monkeypatch):
    monkeypatch.setenv('PROVIDER_NO_PROGRESS_TURNS', '3')
    monkeypatch.setenv('PROVIDER_NO_PROGRESS_MIN_S', '3600')


async def test_a_turn_that_fails_every_time_fails_its_snapshot_only_after_count_and_age(store, no_progress):
    receipt = await enqueue(store)
    turns = runner(store, fails)
    for attempt in range(4):
        with pytest.raises(RuntimeError):
            await asyncio.wait_for(turns.run_once(), 10)
        await expire_lease(store, receipt.work_id)   # the error leaves the lease to lapse, as before
    row = await work_row(store, receipt.work_id)
    assert row.continuation['no_progress_turns'] == 4, row.continuation
    assert row.state == 'RESUMING', 'past the count but under PROVIDER_NO_PROGRESS_MIN_S: still retried'
    # Two hours of failing: an outage this long is not a blip.
    async with store.factory.begin() as db:
        stored = await db.get(models.ProviderWork, receipt.work_id)
        stored.continuation = {**stored.continuation,
            'first_no_progress_at': (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()}
    assert await asyncio.wait_for(turns.run_once(), 10) is None   # settled at the claim, never run again
    async with store.factory() as db:
        snapshot = await db.get(models.Snapshot, receipt.snapshot_id)
        row = await db.get(models.ProviderWork, receipt.work_id)
    assert snapshot.status == models.SnapshotStatus.FAILED
    assert snapshot.extra_data['degraded_reason'] == '4 attempts failed without progress: RuntimeError'
    assert row.state == 'FAILED' and row.parent_settle_pending


async def test_a_worker_that_died_mid_turn_counts_as_a_failed_attempt(store, no_progress):
    receipt = await enqueue(store)
    async with store.factory.begin() as db:
        await work.claim_due_work(db, owner_id=uuid4())
    await expire_lease(store, receipt.work_id)   # OOM-killed: no turn end was ever written
    async with store.factory.begin() as db:
        assert await work.claim_due_work(db, owner_id=uuid4()) is not None
    row = await work_row(store, receipt.work_id)
    assert row.continuation['no_progress_turns'] == 1
    assert row.continuation['last_error'].startswith('lease expired')


async def test_fair_checkpoint_deferrals_never_count_as_failures(store, monkeypatch):
    from shared.provider_runtime import yield_provider_turn
    monkeypatch.setenv('PROVIDER_NO_PROGRESS_TURNS', '1')
    monkeypatch.setenv('PROVIDER_NO_PROGRESS_MIN_S', '0')
    receipt = await enqueue(store)

    async def yields(claim):
        yield_provider_turn()   # also throttles, congestion, holds, busy slots: a pause, not a failure

    turns = runner(store, yields)
    for _ in range(50):
        assert (await asyncio.wait_for(turns.run_once(), 10))['provider_waiting']
    row = await work_row(store, receipt.work_id)
    assert row.state == 'WAITING' and 'no_progress_turns' not in row.continuation, row.continuation


async def test_a_straggler_request_after_a_turn_ends_normally_is_refused(store):
    from shared.provider_runtime import ProviderTurnDeferred, provider_request_scope
    await enqueue(store)
    late, outcome, stragglers = asyncio.Event(), [], []

    async def straggler():   # a lane the turn's join never saw (no request yet when the turn ended)
        await late.wait()
        try:
            async with provider_request_scope():
                outcome.append('sent')
        except ProviderTurnDeferred as deferred:
            outcome.append(deferred.error.stage)

    async def resume(claim):
        stragglers.append(asyncio.create_task(straggler()))
        await complete(store, claim)
        return {'outcome': 'ok'}

    assert await asyncio.wait_for(runner(store, resume).run_once(), 10) == {'outcome': 'ok'}
    late.set()
    await asyncio.wait_for(stragglers[0], 5)
    assert outcome == ['turn_ended'], 'a lane kept sending Graph requests for a turn that had ended'


async def test_a_handler_that_returns_with_its_snapshot_still_running_fails_it_with_the_reason(store):
    receipt = await enqueue(store)

    async def returns_early(claim):
        return None   # e.g. `except ChatCatalogueWorkLeaseMoved: return` while the provider lease is intact

    async def settle(work_id):
        async with store.factory.begin() as db:
            row = await db.get(models.ProviderWork, work_id)
            snapshot = await db.get(models.Snapshot, row.snapshot_id)
            if snapshot.status == models.SnapshotStatus.IN_PROGRESS:
                return False
            (await db.get(models.Job, row.job_id)).status = models.JobStatus.FAILED
        async with store.factory.begin() as db:
            return await work.finish_parent_settlement(db, work_id)

    await asyncio.wait_for(runner(store, returns_early, settle).run_once(), 10)
    async with store.factory() as db:
        snapshot = await db.get(models.Snapshot, receipt.snapshot_id)
        job = await db.get(models.Job, receipt.job_id)
        row = await db.get(models.ProviderWork, receipt.work_id)
    assert snapshot.status == models.SnapshotStatus.FAILED
    assert snapshot.extra_data['degraded_reason'] == 'handler_returned_nonterminal'
    assert row.state == 'FAILED' and not row.parent_settle_pending, 'settlement must not retry forever'
    assert job.status == models.JobStatus.FAILED


async def test_a_partition_coordinator_still_hands_its_snapshot_to_the_shards(store):
    receipt = await enqueue(store)

    async def coordinator(claim):   # fans out shards; _finalize_partitioned_snapshot settles the snapshot
        async with store.factory.begin() as db:
            snapshot = await db.get(models.Snapshot, claim.snapshot_id)
            snapshot.extra_data = {**(snapshot.extra_data or {}), 'partitioned': True}
        return {'partitioned': True}

    await asyncio.wait_for(runner(store, coordinator).run_once(), 10)
    async with store.factory() as db:
        snapshot = await db.get(models.Snapshot, receipt.snapshot_id)
        row = await db.get(models.ProviderWork, receipt.work_id)
    assert snapshot.status == models.SnapshotStatus.IN_PROGRESS
    assert row.state == 'COMPLETED' and row.parent_settle_pending


FENCE = 'another live capture owns this chat; deferring finalization'


async def fenced(claim):
    from shared.chat_catalogue import ChatCatalogueWorkLeaseMoved
    raise ChatCatalogueWorkLeaseMoved(FENCE)   # a chat-level fence; the provider lease is still ours


async def due_now(store, work_id):
    async with store.factory.begin() as db:
        await db.execute(update(models.ProviderWork).where(models.ProviderWork.id == work_id)
            .values(next_eligible_at=datetime.now(timezone.utc)))


async def test_work_held_by_another_owner_for_now_is_a_counted_retry_not_a_failed_snapshot(store):
    receipt = await enqueue(store)
    before = datetime.now(timezone.utc)
    assert (await asyncio.wait_for(runner(store, fenced).run_once(), 10))['provider_waiting']
    async with store.factory() as db:
        snapshot = await db.get(models.Snapshot, receipt.snapshot_id)
        row = await db.get(models.ProviderWork, receipt.work_id)
    assert snapshot.status == models.SnapshotStatus.IN_PROGRESS
    assert row.state == 'WAITING' and row.last_reason == 'ownership_moved'
    assert row.next_eligible_at > before + timedelta(seconds=30), 'a short backoff, not an immediate re-run'
    assert row.continuation['no_progress_turns'] == 1


async def test_a_fence_that_never_clears_settles_with_its_reason_after_count_and_age(store, monkeypatch):
    monkeypatch.setenv('PROVIDER_NO_PROGRESS_TURNS', '2')
    monkeypatch.setenv('PROVIDER_NO_PROGRESS_MIN_S', '3600')
    receipt = await enqueue(store)
    turns = runner(store, fenced)
    for _ in range(2):
        assert (await asyncio.wait_for(turns.run_once(), 10))['provider_waiting']
        await due_now(store, receipt.work_id)
    async with store.factory.begin() as db:
        stored = await db.get(models.ProviderWork, receipt.work_id)
        stored.continuation = {**stored.continuation,
            'first_no_progress_at': (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()}
    assert await asyncio.wait_for(turns.run_once(), 10) is None
    async with store.factory() as db:
        snapshot = await db.get(models.Snapshot, receipt.snapshot_id)
    assert snapshot.status == models.SnapshotStatus.FAILED
    assert snapshot.extra_data['degraded_reason'] == (
        f'2 attempts failed without progress: ChatCatalogueWorkLeaseMoved: {FENCE}')


async def test_when_provider_ownership_really_moved_this_worker_writes_nothing(store):
    from shared.provider_runtime import ProviderWorkRunner
    receipt = await enqueue(store)
    thief = uuid4()
    seen = {}

    async def stolen(claim):   # another worker reclaimed the row mid-turn
        async with store.factory.begin() as db:
            row = await db.get(models.ProviderWork, claim.work_id)
            row.generation, row.lease_owner_id = row.generation + 1, thief
        async with store.factory() as db:
            row = await db.get(models.ProviderWork, claim.work_id)
            seen.update(state=row.state, generation=row.generation, continuation=dict(row.continuation),
                        next_eligible_at=row.next_eligible_at)
        await fenced(claim)

    with pytest.raises(work.ProviderWorkConflict):
        await asyncio.wait_for(ProviderWorkRunner(store.factory, stolen, AsyncMock()).run_once(), 10)
    row = await work_row(store, receipt.work_id)
    assert (row.state, row.generation, row.lease_owner_id) == (seen['state'], seen['generation'], thief)
    assert row.continuation == seen['continuation'] and row.next_eligible_at == seen['next_eligible_at']
