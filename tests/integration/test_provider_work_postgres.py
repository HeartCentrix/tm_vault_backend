"""Durable provider ownership and scheduling against disposable PostgreSQL."""
import asyncio
from datetime import datetime, timedelta, timezone
from uuid import uuid4
import pytest
from sqlalchemy import event, func, select, text, update
import test_chat_catalogue_postgres as _catalogue
from shared import models
from shared import provider_work as work

store = _catalogue.store

pytestmark = pytest.mark.integration

async def enqueue(store, *, weight=1):
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        receipt = await work.ensure_work(db, snapshot_id=scope.snapshot_id,
            snapshot_token=0, job_token=0, weight=weight, continuation={'kind': 'single'})
    return receipt

async def claim(store):
    async with store.factory.begin() as db:
        return await work.claim_due_work(db, owner_id=uuid4())

async def test_defer_preserves_budget_age_and_fences_duplicate_delivery(store):
    receipt = await enqueue(store)
    first = await claim(store)
    assert first.work_id == receipt.work_id
    assert await claim(store) is None
    async with store.factory.begin() as db:
        unit = await work.record_unit_checkpoint(db, first, unit_key='chat:a', kind='chat',
            attempts=2, waited_s=7, reconciliations=1)
        created, deadline = unit.created_at, unit.deadline_at
        due = datetime.now(timezone.utc) + timedelta(hours=2)
        suspended = await work.suspend_current_work(db, first, next_eligible_at=due, reason='throttled')
        assert await work.has_pending_provider(db, snapshot_id=receipt.snapshot_id)
    assert await claim(store) is None
    async with store.factory.begin() as db:
        assert await work.suspend_current_work(db, first, next_eligible_at=due, reason='throttled') == suspended
        await db.execute(update(models.ProviderWork).values(next_eligible_at=datetime.now(timezone.utc)))
    resumed = await claim(store)
    assert resumed.generation > first.generation
    assert resumed.parent_token > first.parent_token
    async with store.factory.begin() as db:
        with pytest.raises(work.ProviderWorkConflict):
            await work.record_unit_checkpoint(db, first, unit_key='chat:a', kind='chat')
    async with store.factory.begin() as db:
        unit = await work.record_unit_checkpoint(db, resumed, unit_key='chat:a', kind='chat')
        assert (unit.attempts, unit.reconciliations) == (2, 1)
        assert unit.waited_s >= 7206
        assert (unit.created_at, unit.deadline_at) == (created, deadline)

async def test_expired_claim_recovers_without_broker_and_old_owner_cannot_finish(store):
    await enqueue(store)
    first = await claim(store)
    async with store.factory.begin() as db:
        await db.execute(update(models.ProviderWork).values(lease_expires_at=datetime.now(timezone.utc)-timedelta(seconds=1)))
    replacement = await claim(store)
    assert replacement.generation > first.generation
    async with store.factory.begin() as db:
        with pytest.raises(work.ProviderWorkConflict):
            await work.finish_work(db, first)
    async with store.factory.begin() as db:
        await work.finish_work(db, replacement)
        assert await work.has_pending_provider(db, snapshot_id=replacement.snapshot_id)
        assert not await work.finish_parent_settlement(db, replacement.work_id)
        snapshot = await db.get(models.Snapshot, replacement.snapshot_id)
        snapshot.status = models.SnapshotStatus.COMPLETED
        (await db.get(models.Job, replacement.job_id)).status = models.JobStatus.COMPLETED
        await db.flush()
        assert await work.finish_parent_settlement(db, replacement.work_id)
        assert not await work.has_pending_provider(db, snapshot_id=replacement.snapshot_id)

async def test_cancelled_parent_never_claims_and_cancellation_invalidates_owner(store):
    receipt = await enqueue(store)
    first = await claim(store)
    async with store.factory.begin() as db:
        await work.cancel_provider_work(db, snapshot_id=receipt.snapshot_id)
    assert await claim(store) is None
    async with store.factory.begin() as db:
        with pytest.raises(work.ProviderWorkConflict):
            await work.renew_work(db, first)
        assert not await work.has_pending_provider(db, snapshot_id=receipt.snapshot_id)

async def test_positive_weight_and_aging_allow_backlogged_custom_policy_progress(store):
    low = await enqueue(store, weight=1)
    high = await enqueue(store, weight=8)
    seen = []
    for _ in range(25):
        current = await claim(store)
        seen.append(current.work_id)
        async with store.factory.begin() as db:
            await work.suspend_current_work(db, current, next_eligible_at=datetime.now(timezone.utc), reason='checkpoint')
    assert low.work_id in seen and high.work_id in seen
    assert max(i for i, value in enumerate(seen) if value == low.work_id) >= 15

async def test_aggregate_database_capacity_and_pending_receipts(store):
    for _ in range(5):
        await enqueue(store)
    async with store.factory.begin() as db:
        control = await db.get(models.ProviderWorkControl, 'global')
        control.total_capacity = 2
        control.tenant_capacity = 2
    first, second = await claim(store), await claim(store)
    assert first and second and await claim(store) is None
    async with store.factory.begin() as db:
        await work.record_unit_checkpoint(db, first, unit_key='page', kind='planning')
        with pytest.raises(work.ProviderWorkConflict, match='pending units'):
            await work.finish_work(db, first)
    async with store.factory.begin() as db:
        await work.record_unit_checkpoint(db, first, unit_key='page', kind='planning', state='COMPLETED')
        await work.finish_work(db, first)
    assert await claim(store)

async def test_chat_suspend_is_nonterminal_and_exact_attempt_links_are_removed(store, monkeypatch):
    monkeypatch.setenv('CHAT_CAPTURE_RESUME', 'false')   # the kill switch path; resume keeps them (below)
    from dataclasses import replace
    from test_chat_catalogue_postgres import message
    from shared import chat_catalogue
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    owner = await claim(store)
    scope = replace(scope, snapshot_lease_token=owner.snapshot_token, job_lease_token=owner.job_token)
    lease = await store.begin(scope, observation_hash_version=2)
    await store.stage(lease, [message()])
    due = datetime.now(timezone.utc) + timedelta(hours=1)
    async with store.factory.begin() as db:
        await chat_catalogue.suspend_capture(db, lease=lease, claim=owner, unit_key='chat:a', next_eligible_at=due)
        assert await db.get(models.SnapshotChatInventory, (scope.snapshot_id, scope.chat_id)) is None
        assert not await db.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == scope.snapshot_id))
        assert (await db.get(models.ChatCaptureAttempt, lease.attempt_id)).state == 'SUPERSEDED'
        assert await work.has_pending_provider(db, snapshot_id=scope.snapshot_id)
    fresh = await store.begin(scope, observation_hash_version=2)
    assert fresh.generation > lease.generation
    assert fresh.staged_inventory_id != lease.staged_inventory_id
    with pytest.raises(chat_catalogue.ChatCatalogueConflict):
        await store.stage(lease, [message()])

async def test_runner_commits_long_wait_and_resumes_without_message_publish(store):
    from shared.provider_runtime import ProviderWorkRunner, provider_request_scope, account_provider_attempt
    from shared.provider_admission import ProviderDeferred, ProviderRequestContext
    receipt = await enqueue(store)
    calls = 0
    async def resume(owner):
        nonlocal calls
        calls += 1
        await account_provider_attempt()
        if calls == 1:
            async with provider_request_scope():
                raise ProviderDeferred(ProviderRequestContext('tenant', 'app', 'graph'), 3600)
        async with store.factory.begin() as db:   # a handler settles its snapshot before it returns (L7)
            (await db.get(models.Snapshot, owner.snapshot_id)).status = models.SnapshotStatus.COMPLETED
        return {'completed': True}
    async def settle(work_id):
        async with store.factory.begin() as db:
            await work.finish_parent_settlement(db, work_id)
    runner = ProviderWorkRunner(store.factory, resume, settle, concurrency=1)
    assert (await runner.run_once())['provider_waiting']
    assert await runner.run_once() is None
    async with store.factory.begin() as db:
        row = await db.get(models.ProviderWork, receipt.work_id)
        assert row.lease_owner_id is None
        row.next_eligible_at = datetime.now(timezone.utc)
    assert (await runner.run_once())['completed']
    async with store.factory() as db:
        unit = await db.scalar(select(models.ProviderWorkUnit))
        assert unit.attempts == 32 and unit.state == 'COMPLETED'
        assert (await db.get(models.ProviderWork, receipt.work_id)).state == 'COMPLETED'

async def test_chat_siblings_suspend_without_partial_and_completed_receipts_survive(store, source_adapter):
    from shared.provider_runtime import ProviderWorkRunner, provider_request_scope
    from shared.provider_admission import ProviderDeferred, ProviderRequestContext
    source = source_adapter.source
    source.chats = [{'id': 'aa_done'}, {'id': 'defer'}, {'id': 'sibling'}]
    calls = {'defer': 0}
    async def pages(cid):
        if cid == 'defer' and calls['defer'] == 0:
            calls['defer'] += 1
            async with provider_request_scope():
                raise ProviderDeferred(ProviderRequestContext('tenant', 'app', 'graph'), 600)
        yield []
    source.iter_message_pages = pages
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    async def resume(owner):
        return await source_adapter.run(scope, concurrency=1,
            snapshot_lease_token=owner.snapshot_token, job_lease_token=owner.job_token)
    async def settle(work_id):
        async with store.factory.begin() as db:
            await work.finish_parent_settlement(db, work_id)
    runner = ProviderWorkRunner(store.factory, resume, settle, concurrency=1)
    assert (await runner.run_once())['provider_waiting']
    async with store.factory.begin() as db:
        assert not (await db.scalars(select(models.SnapshotChatInventory).where(
            models.SnapshotChatInventory.coverage_status == 'PARTIAL'))).all()
        for row in (await db.scalars(select(models.ProviderWork))).all():
            row.next_eligible_at = datetime.now(timezone.utc)
    result = await runner.run_once()
    assert result['outcome'] == 'complete'
    async with store.factory() as db:
        assert len((await db.scalars(select(models.SnapshotChatInventory))).all()) == 3
        attempts = (await db.scalars(select(models.ChatCaptureAttempt).order_by(models.ChatCaptureAttempt.generation))).all()
        assert any(attempt.state == 'SUPERSEDED' for attempt in attempts)
        assert all(row.state == 'COMPLETED' for row in (await db.scalars(select(models.ProviderWorkUnit))).all())

from test_chat_catalogue_entry_postgres import source_adapter

async def test_worker_intake_is_durable_and_resume_does_not_reclaim_snapshot(store, monkeypatch, worker_module):
    from shared.provider_runtime import ProviderWorkRunner
    from unittest.mock import AsyncMock
    scope = await store.new_scope()
    async with store.factory() as db:
        snapshot = await db.get(models.Snapshot, scope.snapshot_id)
    monkeypatch.setenv('PROVIDER_WORK_ENABLED', 'true')
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'provider-intake'
    worker._heartbeat = None
    observed = []
    async def execute(job_id, message, resource_id):
        current = work.current_claim()
        async with store.factory() as db:
            resource = await db.get(models.Resource, scope.resource_id)
        resumed = await worker.create_snapshot(resource, message, job_id)
        observed.append((current, resumed.lease_token, message['priority']))
        async with store.factory.begin() as db:
            live = await db.get(models.Snapshot, resumed.id)
            live.status = models.SnapshotStatus.COMPLETED
        return {'completed': True}
    worker._process_single_backup = execute
    first = await worker.process_backup_message({'jobId': str(snapshot.job_id), 'resourceId': str(scope.resource_id)})
    assert first['provider_waiting'] and observed == []
    worker._settle_provider_parent = AsyncMock()
    runner = ProviderWorkRunner(store.factory, worker.resume_provider_work, worker._settle_provider_parent)
    await runner.run_once()
    assert len(observed) == 1
    current, token, priority = observed[0]
    assert current.snapshot_token == token == 1 and priority == 5
    async with store.factory() as db:
        assert (await db.get(models.ProviderWork, current.work_id)).state == 'COMPLETED'

# Keep the expensive worker import behind its existing test fixture.
import importlib.util
from pathlib import Path
_worker_spec = importlib.util.spec_from_file_location('provider_worker_fixture', Path(__file__).parents[1] / 'workers/test_durable_copy_worker_handoff.py')
_worker_fixture = importlib.util.module_from_spec(_worker_spec)
_worker_spec.loader.exec_module(_worker_fixture)
worker_module = _worker_fixture.worker_module

async def test_expired_turn_fences_live_old_capture_and_new_observations_start_now(store):
    from dataclasses import replace
    from test_chat_catalogue_postgres import message
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    first = await claim(store)
    lease = await store.begin(replace(scope, snapshot_lease_token=first.snapshot_token, job_lease_token=first.job_token))
    await store.stage(lease, [message()])
    async with store.factory.begin() as db:
        await db.execute(update(models.ProviderWork).values(lease_expires_at=datetime.now(timezone.utc)-timedelta(seconds=1)))
    fresh = await claim(store)
    current = await store.begin(replace(scope, snapshot_lease_token=fresh.snapshot_token, job_lease_token=fresh.job_token))
    assert current.generation > lease.generation
    async with store.factory() as db:
        assert not await db.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == scope.snapshot_id))

async def test_provider_recovery_cannot_adopt_a_replacement_parent_generation(store):
    pending = await enqueue(store)
    async with store.factory.begin() as db:
        await db.execute(update(models.Snapshot).where(models.Snapshot.id == pending.snapshot_id).values(lease_token=9))
    assert await claim(store) is None
    async with store.factory() as db:
        assert (await db.get(models.Snapshot, pending.snapshot_id)).lease_token == 9

async def test_required_copy_handoff_releases_provider_without_blocking_copy_resume(store, monkeypatch):
    from shared import copy_workflow
    from shared.provider_runtime import ProviderWorkRunner
    from uuid import uuid4
    monkeypatch.setenv('COPY_WORK_ENABLED', 'true')
    monkeypatch.setattr(copy_workflow, 'async_session_factory', store.factory)
    await enqueue(store)
    delegated = []
    async def resume(owner):
        with copy_workflow.copy_collection(owner.snapshot_id, expected_snapshot_token=owner.snapshot_token,
                expected_job_token=owner.job_token):
            delegated.append(await copy_workflow.defer_current_copy('CHAT_CARRY', {}))
            return await copy_workflow.seal_current_copy({'resume_kind': 'user_content', 'result': {'item_count': 0}})
    async def settle(work_id):
        raise AssertionError('copy workflow owns the parent settlement now')
    runner = ProviderWorkRunner(store.factory, resume, settle)
    assert (await runner.run_once())['copy_waiting']
    async with store.factory.begin() as db:
        provider = await db.scalar(select(models.ProviderWork))
        assert provider.state == 'COMPLETED' and not provider.parent_settle_pending
        await db.execute(update(models.CopyWorkTask).values(state='COMPLETED'))
    resumed = await copy_workflow.begin_resume(store.factory, delegated[0].workflow_id, uuid4())
    assert resumed is not None

async def test_migration17_is_additive_idempotent_and_retains_durable_receipts(store):
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    spec = importlib.util.spec_from_file_location('provider_migration', Path(__file__).parents[2] / 'alembic/versions/0017_provider_work.py')
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    def apply(conn):
        with Operations.context(MigrationContext.configure(conn)):
            migration.upgrade()
            migration.upgrade()
            with pytest.raises(RuntimeError, match='forward migration'):
                migration.downgrade()
    async with store.engine.begin() as conn:
        for model in (models.ProviderWorkUnit, models.ProviderWork, models.ProviderWorkControl, models.ProviderWorkQueue):
            await conn.run_sync(model.__table__.drop)
        await conn.run_sync(apply)
    assert await enqueue(store)

async def test_provider_summary_is_content_free_and_scoped_to_requested_jobs(store, monkeypatch):
    from shared.provider_observability import provider_work_summaries
    pending = await enqueue(store)
    unrelated = await enqueue(store)
    active = await claim(store)
    async with store.factory.begin() as db:
        await work.record_unit_checkpoint(db, active, unit_key='opaque-secret-reference', kind='chat')
        summaries = await provider_work_summaries(db, job_ids=[pending.job_id])
    assert set(summaries) == {str(pending.job_id)}
    assert 'opaque-secret-reference' not in str(summaries)
    assert str(unrelated.job_id) not in str(summaries)
    assert summaries[str(pending.job_id)]['pending_leaves'] == 1

@pytest.mark.parametrize('same_run, state, failed_units', [(True, 'COMPLETE', 0), (False, 'INCOMPLETE', 1)])
async def test_an_attempt_its_run_made_good_leaves_no_unfinished_work(store, same_run, state, failed_units):
    """The screen turns a Done run with unfinished work into Partial. What another run backed up does not count."""
    from shared.provider_observability import provider_work_summaries
    broke, good = await finished(store, 'FAILED'), await finished(store)
    async with store.factory.begin() as db:
        first, second = [await db.get(models.Snapshot, r.snapshot_id) for r in (broke, good)]
        first.status, second.resource_id = models.SnapshotStatus.FAILED, first.resource_id
        second.created_at = first.created_at + timedelta(minutes=5)
        run = str(uuid4())
        for receipt, batch in ((broke, run), (good, run if same_run else str(uuid4()))):
            job = await db.get(models.Job, receipt.job_id)
            job.spec = {**(job.spec or {}), 'batch_id': batch}
    async with store.factory() as db:
        summary = (await provider_work_summaries(db, job_ids=[broke.job_id, good.job_id]))[str(broke.job_id)]
    assert (summary['state'], summary['failed_units']) == (state, failed_units)


async def test_continuous_high_weight_arrivals_cannot_starve_backlogged_custom_work(store):
    low = await enqueue(store, weight=1)
    served = []
    for index in range(40):
        await enqueue(store, weight=8)
        owner = await claim(store)
        served.append(owner.work_id)
        async with store.factory.begin() as db:
            if owner.work_id == low.work_id:
                await work.suspend_current_work(db, owner, next_eligible_at=datetime.now(timezone.utc), reason='checkpoint')
            else:
                await work.finish_work(db, owner)
    assert served.count(low.work_id) >= 4
    assert all(low.work_id in served[start:start+16] for start in range(25))

async def test_chat_fair_checkpoint_keeps_published_receipt_and_finishes_active_observations(store, source_adapter, monkeypatch):
    from shared.provider_runtime import ProviderWorkRunner
    from unittest.mock import AsyncMock
    source = source_adapter.source
    source.chats = [{'id': 'a'}, {'id': 'b'}, {'id': 'c'}, {'id': 'd'}]
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    # The DB fairness decision is separately exercised by the sustained-arrivals test.
    monkeypatch.setattr('shared.provider_runtime.other_provider_work_waiting', AsyncMock(return_value=True))
    monkeypatch.setenv('CHAT_TURN_MIN_SECONDS', '0')  # pin per-chat checkpoint behaviour
    async def resume(owner):
        return await source_adapter.run(scope, concurrency=2,
            snapshot_lease_token=owner.snapshot_token, job_lease_token=owner.job_token)
    runner = ProviderWorkRunner(store.factory, resume, AsyncMock())
    assert (await runner.run_once())['provider_waiting']
    async with store.factory() as db:
        published = (await db.scalars(select(models.SnapshotChatInventory))).all()
        # The first finisher asks to hand back; its free slot keeps capturing (c) while the other
        # chat still holds the turn, then both stop and d waits for the next turn.
        assert len(published) == 3 and all(row.coverage_status == 'COMPLETE' for row in published)
        assert all(attempt.state == 'PUBLISHED' for attempt in (await db.scalars(select(models.ChatCaptureAttempt))).all())
    assert (await runner.run_once())['outcome'] == 'complete'
    # Each source observation ran exactly twice; fairness did not restart a proof.
    assert sorted(source.message_calls) == ['a', 'a', 'b', 'b', 'c', 'c', 'd', 'd']

async def test_swallowed_defer_cannot_complete_and_remaining_provider_tasks_are_joined(store):
    import asyncio
    from unittest.mock import AsyncMock
    from shared.provider_runtime import ProviderWorkRunner, provider_request_scope, ProviderTurnDeferred
    from shared.provider_admission import ProviderDeferred, ProviderRequestContext
    await enqueue(store)
    started, closed = asyncio.Event(), asyncio.Event()
    child_tasks = []
    async def child():
        try:
            async with provider_request_scope():
                started.set()
                await asyncio.Event().wait()
        finally:
            closed.set()
    async def resume(owner):
        child_tasks.append(asyncio.create_task(child()))
        await started.wait()
        try:
            async with provider_request_scope():
                raise ProviderDeferred(ProviderRequestContext('tenant','app','graph'), 600)
        except ProviderTurnDeferred:
            return {'legacy_collector_swallowed': True}
    runner = ProviderWorkRunner(store.factory, resume, AsyncMock())
    try:
        result = await runner.run_once()
        assert result.get('provider_waiting') and closed.is_set()
        assert child_tasks[0].done()
    finally:
        for task in child_tasks:
            task.cancel()
        await asyncio.gather(*child_tasks, return_exceptions=True)

async def test_renew_can_finish_owned_receipt_after_snapshot_becomes_terminal(store):
    await enqueue(store)
    owner = await claim(store)
    async with store.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, owner.snapshot_id)
        snapshot.status = models.SnapshotStatus.COMPLETED
    async with store.factory.begin() as db:
        await work.renew_work(db, owner)
        await work.finish_work(db, owner)
        assert not await work.finish_parent_settlement(db, owner.work_id)
        (await db.get(models.Job, owner.job_id)).status = models.JobStatus.COMPLETED
        await db.flush()
        assert await work.finish_parent_settlement(db, owner.work_id)

async def test_lost_lease_interrupts_turn_without_removing_worker_capacity(store):
    import asyncio
    from unittest.mock import AsyncMock
    from shared.provider_runtime import ProviderWorkRunner
    await enqueue(store)
    started = asyncio.Event()
    async def resume(owner):
        started.set()
        await asyncio.Event().wait()
    runner = ProviderWorkRunner(store.factory, resume, AsyncMock(), renew_s=.01)
    task = asyncio.create_task(runner.run_once())
    await started.wait()
    async with store.factory.begin() as db:
        await work.cancel_provider_work(db, snapshot_id=(await db.scalar(select(models.ProviderWork.snapshot_id))))
    assert (await asyncio.wait_for(task, 2))['provider_lease_lost']
    await enqueue(store)
    runner.resume_callback = AsyncMock(return_value={'completed': True})
    assert (await runner.run_once())['completed']

async def test_summary_distinguishes_cooldown_ready_running_and_expired(store):
    from shared.provider_observability import provider_work_summaries
    receipts = [await enqueue(store) for _ in range(4)]
    now = datetime.now(timezone.utc)
    states = [dict(state='WAITING', next_eligible_at=now + timedelta(minutes=5)),
              dict(state='WAITING', next_eligible_at=now - timedelta(seconds=10)),
              dict(state='RESUMING', lease_expires_at=now + timedelta(minutes=5)),
              dict(state='RESUMING', lease_expires_at=now - timedelta(seconds=10))]
    async with store.factory.begin() as db:
        for receipt, values in zip(receipts, states):
            await db.execute(update(models.ProviderWork).where(models.ProviderWork.id == receipt.work_id).values(**values))
        summaries = await provider_work_summaries(db, job_ids=[r.job_id for r in receipts])
    keys = ('cooldown_leaves', 'ready_leaves', 'running_leaves', 'expired_lease_leaves')
    for index, receipt in enumerate(receipts):
        row = summaries[str(receipt.job_id)]
        assert [row[key] for key in keys] == [int(index == n) for n in range(4)]
    assert summaries[str(receipts[3].job_id)]['state'] == 'WAITING'

async def test_sibling_checkpoints_do_not_exclusively_lock_shared_job(store):
    from sqlalchemy import text
    first_scope = await store.new_scope()
    second_scope = await store.new_scope()
    async with store.factory.begin() as db:
        new_resource = models.Resource(id=uuid4(), tenant_id=store.tenant, type=models.ResourceType.USER_MAIL, external_id=str(uuid4()), display_name="Sibling")
        db.add(new_resource)
        await db.flush()
        job_id = await db.scalar(select(models.Snapshot.job_id).where(models.Snapshot.id == first_scope.snapshot_id))
        await db.execute(update(models.Snapshot).where(models.Snapshot.id == second_scope.snapshot_id).values(job_id=job_id, resource_id=new_resource.id))
        for scope in (first_scope, second_scope):
            await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0, continuation={'kind':'single'})
    first, second = await claim(store), await claim(store)
    assert first.job_id == second.job_id
    async with store.factory.begin() as a:
        await work.record_unit_checkpoint(a, first, unit_key='one', kind='mail')
        async with store.factory.begin() as b:
            await b.execute(text("SET LOCAL lock_timeout='250ms'"))
            await work.record_unit_checkpoint(b, second, unit_key='two', kind='mail')

async def test_only_work_no_free_worker_picked_up_makes_a_turn_hand_back(store):
    # Railway 2026-11-04: free workers claim due work within ~2 s, yet a running chat turn handed
    # back whenever any other work was due, idling its lanes for work that never needed its slot.
    from sqlalchemy import func
    from shared.provider_runtime import ProviderExecution, _EXECUTION, other_provider_work_waiting
    await enqueue(store)
    mine = await claim(store)
    other = await enqueue(store)
    async def due_since(seconds):
        async with store.factory.begin() as db:
            await db.execute(update(models.ProviderWork).where(models.ProviderWork.id == other.work_id)
                .values(state='WAITING', next_eligible_at=func.clock_timestamp() - timedelta(seconds=seconds)))
    token = _EXECUTION.set(ProviderExecution(store.factory, mine))
    try:
        await due_since(2)
        assert not await other_provider_work_waiting()
        await due_since(60)
        assert await other_provider_work_waiting()
    finally:
        _EXECUTION.reset(token)

async def renew_concurrently(store, owner):
    async def renew():
        async with store.factory.begin() as db:
            await work.renew_work(db, owner)
    import asyncio
    return asyncio.create_task(renew())


async def test_lease_renewal_never_waits_for_a_snapshot_another_writer_holds(store):
    """Railway 2026-11-05 07:23:27 deadlock: a lease renewal locked its work row, then waited to update
    the snapshot's lease, while another transaction had already written that snapshot and was
    locking the same work row. A busy snapshot keeps its lease until the next renewal."""
    import asyncio
    from sqlalchemy import text
    await enqueue(store)
    owner = await claim(store)
    async with store.factory.begin() as a:
        await a.execute(update(models.Snapshot).where(models.Snapshot.id == owner.snapshot_id)
            .values(extra_data={'written': 'first'}))
        renewal = await renew_concurrently(store, owner)
        await asyncio.wait_for(asyncio.shield(renewal), 5)
        await a.execute(text("SET LOCAL lock_timeout='250ms'"))
        await a.execute(select(models.ProviderWork.id).where(models.ProviderWork.id == owner.work_id).with_for_update())


async def test_lease_renewal_and_a_work_row_first_counter_flush_both_finish(store):
    """Railway 2026-11-05 11:15-11:33, 7 deadlocks: OneDrive/mail counter flushes lock their work row,
    then update the snapshot's counters; a renewal that took the snapshot first deadlocked with them."""
    import asyncio
    await enqueue(store)
    owner = await claim(store)
    async with store.factory.begin() as a:
        await a.execute(select(models.ProviderWork.id).where(models.ProviderWork.id == owner.work_id).with_for_update())
        renewal = await renew_concurrently(store, owner)
        await asyncio.sleep(0.5)
        await a.execute(update(models.Snapshot).where(models.Snapshot.id == owner.snapshot_id).values(item_count=7))
    await asyncio.wait_for(renewal, 5)


@pytest.mark.parametrize('message_type,list_key,payload_key', [
    ('BACKUP_CHATS_PARTITION', 'chatIds', 'chat_ids'),
    ('BACKUP_MAIL_PARTITION', 'folderIds', 'folder_ids'),
    ('BACKUP_SHAREPOINT_PARTITION', 'driveIds', 'drive_ids'),
    ('BACKUP_GROUPS_PARTITION', 'channelIds', 'channel_ids'),
    ('BACKUP_ENTRA_PARTITION', 'categoryIds', 'category_ids')])
async def test_tm_scale_partition_intake_stays_bounded(store, monkeypatch, worker_module,
                                                        message_type, list_key, payload_key):
    """TM finding A: a shard of 50,000 ids (TM sent 15-73 KB lists) is accepted.
    The shard reads its ids from snapshot_partitions.payload, so the work row keeps none."""
    scope = await store.new_scope()
    ids = [f'19:{uuid4()}_{uuid4()}@unq.gbl.spaces' for _ in range(50_000)]
    async with store.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, scope.snapshot_id)
        part = models.SnapshotPartition(snapshot_id=snapshot.id, tenant_id=scope.tenant_id,
            resource_id=scope.resource_id, job_id=snapshot.job_id, partition_type='CHATS',
            partition_index=0, payload={payload_key: ids})
        db.add(part)
    monkeypatch.setenv('PROVIDER_WORK_ENABLED', 'true')
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'provider-intake'
    message = {'messageType': message_type, 'partitionId': str(part.id), 'snapshotId': str(snapshot.id),
               'jobId': str(snapshot.job_id), 'tenantId': str(scope.tenant_id),
               'resourceId': str(scope.resource_id), list_key: ids, 'partitionIndex': 0}
    assert await worker._enqueue_provider_message(message)
    async with store.factory() as db:
        row = (await db.execute(select(models.ProviderWork).where(
            models.ProviderWork.partition_id == part.id))).scalar_one()
    stored = row.continuation['message']
    assert list_key not in stored and stored['partitionId'] == str(part.id)
    import json
    assert len(json.dumps(row.continuation).encode()) < 1024


@pytest.mark.parametrize('partition_type,payload_key,ids', [
    ('CHATS', 'chat_ids', [f'19:{uuid4()}_{uuid4()}@unq.gbl.spaces' for _ in range(776)]),
    ('CHATS', 'chat_ids', [f'19:{uuid4()}_{uuid4()}@unq.gbl.spaces' for _ in range(50_000)]),
    ('MAIL_FOLDERS', 'folder_ids', [f'AAMkAD{uuid4().hex}{uuid4().hex}{uuid4().hex}AAA=' for _ in range(400)])])
async def test_reconciler_republished_shard_intake_stays_bounded(store, monkeypatch, worker_module,
                                                                 partition_type, payload_key, ids):
    """A shard the scheduler re-sends carries its id list in a 'payload' dict, not a list
    field; intake must still keep only the envelope (TM finding A, re-send path)."""
    import json
    from types import SimpleNamespace
    from shared import reconciler
    scope = await store.new_scope()
    payload = {payload_key: ids, 'resource_type': 'USER_MAIL'} if partition_type == 'MAIL_FOLDERS' else {payload_key: ids}
    async with store.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, scope.snapshot_id)
        part = models.SnapshotPartition(snapshot_id=snapshot.id, tenant_id=scope.tenant_id,
            resource_id=scope.resource_id, job_id=snapshot.job_id, partition_type=partition_type,
            partition_index=0, payload=payload)
        db.add(part)
    published = []
    class Bus:
        async def publish(self, queue, message, **kw):
            published.append(message)
    stats = reconciler.SweepStats()
    stats.requeue_payloads.append(reconciler._partition_envelope(SimpleNamespace(
        id=part.id, snapshot_id=snapshot.id, partition_type=partition_type, partition_index=0,
        drive_id=None, file_ids=None, payload=payload)))
    assert await reconciler.republish_partition_messages(stats, message_bus=Bus()) == 1
    monkeypatch.setenv('PROVIDER_WORK_ENABLED', 'true')
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'provider-intake'
    assert await worker._enqueue_provider_message(published[0])
    async with store.factory() as db:
        row = (await db.execute(select(models.ProviderWork).where(
            models.ProviderWork.partition_id == part.id))).scalar_one()
    stored = row.continuation['message']
    assert stored['partitionId'] == str(part.id) and stored['messageType'] == published[0]['messageType']
    assert all(not isinstance(v, (dict, list)) for v in stored.values())
    assert len(json.dumps(row.continuation).encode()) < 1024


async def test_queue_floor_lookups_use_the_parent_index(store):
    """provider_work_queues never shrinks. 'parent_key IS NOT DISTINCT FROM $1' cannot use
    ix_provider_queue_finish, so every intake and cooled resume seq-scanned it (1.3 s at 1M rows)."""
    first = await enqueue(store)
    owner = await claim(store)
    async with store.factory.begin() as db:
        await work.suspend_current_work(db, owner, next_eligible_at=datetime.now(timezone.utc) + timedelta(hours=1),
            reason='throttled')
        await db.execute(update(models.ProviderWork).values(next_eligible_at=datetime.now(timezone.utc)))
        row = await db.get(models.ProviderWork, first.work_id)
        # Grow the children (tenants stay few, so 'parent_key IS NULL' is cheap either way).
        for scope, parent in (('POLICY', row.tenant_queue_key), ('RESOURCE', row.policy_queue_key)):
            await db.execute(text("INSERT INTO provider_work_queues (key, scope, parent_key, tenant_id, weight, virtual_finish) "
                "SELECT md5(:scope || g) || md5(g::text), :scope, :parent, :tenant, 1, 0 FROM generate_series(1, 10000) g"),
                {'scope': scope, 'parent': parent, 'tenant': row.tenant_id})
        await db.execute(text('ANALYZE provider_work_queues'))
    floors = []
    def record(conn, cursor, statement, parameters, context, executemany):
        if 'max(provider_work_queues.virtual_finish)' in statement:
            floors.append((statement, parameters))
    event.listen(store.engine.sync_engine, 'before_cursor_execute', record)
    try:
        assert (await claim(store)).work_id == first.work_id  # cooled resume re-floors its 3 queues
        await enqueue(store)  # intake floors tenant, policy and resource queues
    finally:
        event.remove(store.engine.sync_engine, 'before_cursor_execute', record)
    assert len(floors) == 6
    async with store.engine.connect() as conn:
        plans = ['\n'.join((await conn.exec_driver_sql('EXPLAIN ' + sql, params)).scalars()) for sql, params in floors]
    assert not [plan for plan in plans if 'Seq Scan on provider_work_queues' in plan], plans
    assert not [sql for sql, _ in floors if 'IS NOT DISTINCT FROM' in sql]


async def test_jobs_for_one_resource_reuse_its_resource_queue(store):
    """A RESOURCE queue keyed by job id added one provider_work_queues row per resource per run."""
    first = await enqueue(store)
    owner = await claim(store)
    async with store.factory.begin() as db:
        await work.finish_work(db, owner)
    second = await enqueue(store)
    async with store.factory() as db:
        keys = {(await db.get(models.ProviderWork, receipt.work_id)).resource_queue_key for receipt in (first, second)}
        rows = await db.scalar(select(func.count()).select_from(models.ProviderWorkQueue)
            .where(models.ProviderWorkQueue.scope == 'RESOURCE'))
    assert (len(keys), rows) == (1, 1)


async def test_shard_fence_checks_never_reload_its_id_lists(store, monkeypatch, worker_module):
    """TM scale A1: every checkpoint/renewal re-read the shard's whole id list (cost per shard grew
    with the square of its ids). The ids are read once per turn, by _claim_partition."""
    scope = await store.new_scope()
    ids = [f'19:{n}@thread.v2' for n in range(5_000)]
    async with store.factory.begin() as db:
        part = models.SnapshotPartition(snapshot_id=scope.snapshot_id, tenant_id=scope.tenant_id,
            resource_id=scope.resource_id, job_id=(await db.get(models.Snapshot, scope.snapshot_id)).job_id,
            partition_type='CHATS', partition_index=0, payload={'chat_ids': ids}, file_ids=ids[:3])
        db.add(part)
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0,
            partition_id=part.id, partition_token=0)
    owner = await claim(store)
    assert owner.partition_id == part.id
    seen = []
    def record(conn, cursor, statement, parameters, context, executemany):
        seen.append(statement)
    event.listen(store.engine.sync_engine, 'before_cursor_execute', record)
    try:
        async with store.factory.begin() as db:
            await work.record_unit_checkpoint(db, owner, unit_key='chat:a', kind='chat')
            await work.renew_work(db, owner)
    finally:
        event.remove(store.engine.sync_engine, 'before_cursor_execute', record)
    assert any('snapshot_partitions' in sql for sql in seen)
    assert not [sql for sql in seen if 'snapshot_partitions.payload' in sql or 'snapshot_partitions.file_ids' in sql]
    # The one read per turn still hands the shard its ids.
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'fence-columns'
    with work.work_scope(owner):
        got = await worker._claim_partition(part.id, 'fence-columns')
    assert got['payload']['chat_ids'] == ids and got['file_ids'] == ids[:3]


async def finished(store, state='COMPLETED', *, settle=True, units=3, age_days=15):
    """One receipt, run to `state` with `units` chat units, settled and aged by `age_days`."""
    receipt = await enqueue(store)
    owner = await claim(store)
    assert owner.work_id == receipt.work_id
    async with store.factory.begin() as db:
        for index in range(units):
            await work.record_unit_checkpoint(db, owner, unit_key=f'chat:{index}', kind='chat',
                state='FAILED' if state != 'COMPLETED' and index == 0 else 'COMPLETED')
        if state == 'CANCELLED':
            await work.cancel_provider_work(db, snapshot_id=owner.snapshot_id)
        else:
            await work.finish_work(db, owner, state=state)
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, owner.snapshot_id)).status = models.SnapshotStatus.COMPLETED
        (await db.get(models.Job, owner.job_id)).status = models.JobStatus.COMPLETED
        await db.flush()
        if settle and state != 'CANCELLED':
            assert await work.finish_parent_settlement(db, owner.work_id)
        old = func.now() - timedelta(days=age_days)
        await db.execute(update(models.ProviderWork).where(models.ProviderWork.id == owner.work_id)
            .values(next_eligible_at=old, completed_at=old))
    return owner


async def surviving(store, receipts):
    async with store.factory() as db:
        rows = set((await db.scalars(select(models.ProviderWork.id).where(
            models.ProviderWork.id.in_([r.work_id for r in receipts])))).all())
        units = dict((await db.execute(select(models.ProviderWorkUnit.work_id, func.count())
            .group_by(models.ProviderWorkUnit.work_id))).all())
    return {r.work_id for r in receipts} - rows, units


async def test_prune_deletes_only_old_settled_completed_receipts(store):
    """provider_work rows and their units (one per chat per run) were only ever removed with their
    snapshot: 10 years of every user's chats is billions of unit rows nothing reads again."""
    from shared.provider_observability import provider_work_summaries
    old = await finished(store)
    recent = await finished(store, age_days=1)
    unsettled = await finished(store, settle=False)
    failed, partial, cancelled = [await finished(store, state) for state in ('FAILED', 'PARTIAL', 'CANCELLED')]
    reopened = await finished(store)
    async with store.factory.begin() as db:
        await db.execute(update(models.Snapshot).where(models.Snapshot.id == reopened.snapshot_id)
            .values(status=models.SnapshotStatus.IN_PROGRESS))
    waiting = await enqueue(store)
    resuming = await claim(store)
    queued = await enqueue(store)
    async with store.factory.begin() as db:
        await db.execute(update(models.ProviderWork).where(models.ProviderWork.id.in_(
            [resuming.work_id, queued.work_id])).values(next_eligible_at=func.now() - timedelta(days=15)))
    everything = [old, recent, unsettled, failed, partial, cancelled, reopened, waiting, queued]

    assert await work.prune_settled_work(store.factory, days=14) == 1
    gone, units = await surviving(store, everything)
    assert gone == {old.work_id}
    assert old.work_id not in units
    assert [units[r.work_id] for r in (recent, unsettled, failed, partial, cancelled, reopened)] == [3] * 6
    assert await work.prune_settled_work(store.factory, days=14) == 0
    async with store.factory() as db:
        summaries = await provider_work_summaries(db, job_ids=[old.job_id, failed.job_id])
    assert set(summaries) == {str(failed.job_id)}
    assert summaries[str(failed.job_id)]['state'] == 'INCOMPLETE'


async def test_prune_respects_its_batch_and_deadline(store):
    receipts = [await finished(store) for _ in range(5)]
    assert await work.prune_settled_work(store.factory, days=14, batch=2) == 2
    gone, units = await surviving(store, receipts)
    assert len(gone) == 2 and sorted(units.values()) == [3, 3, 3]
    # A spent deadline stops the unit batches; a receipt is never deleted with units left to cascade.
    import time
    assert await work.prune_settled_work(store.factory, days=14, deadline=time.monotonic()) == 0
    assert (await surviving(store, receipts))[0] == gone
    assert await work.prune_settled_work(store.factory, days=14, batch=2) == 2


async def test_prune_skips_a_snapshot_being_deleted_instead_of_waiting(store):
    """Retention's batch delete cascades snapshot -> provider_work -> units. Waiting on those rows
    while holding others could deadlock it; the prune leaves them to the cascade."""
    import asyncio
    deleting, other = await finished(store), await finished(store)
    async with store.engine.connect() as retention:
        await retention.begin()
        await retention.execute(text('DELETE FROM snapshots WHERE id=:s'), {'s': deleting.snapshot_id})
        assert await asyncio.wait_for(work.prune_settled_work(store.factory, days=14), 10) == 1
        await retention.commit()
    assert (await surviving(store, [deleting, other]))[0] == {deleting.work_id, other.work_id}


async def test_prune_reaches_receipts_reclaimed_after_their_leaf_finished(store):
    """A worker lost after committing its terminal snapshot but before finish_work leaves the receipt
    RESUMING; the reclaim settled it COMPLETED with no completed_at, so the prune kept it forever and
    every call walked past it again. Receipts written that way before the fix go too."""
    await enqueue(store)
    owner = await claim(store)
    async with store.factory.begin() as db:
        await work.record_unit_checkpoint(db, owner, unit_key='chat:0', kind='chat', state='COMPLETED')
        (await db.get(models.Snapshot, owner.snapshot_id)).status = models.SnapshotStatus.COMPLETED
        (await db.get(models.Job, owner.job_id)).status = models.JobStatus.COMPLETED
        await db.execute(update(models.ProviderWork).values(lease_expires_at=func.now() - timedelta(seconds=1)))
    assert await claim(store) is None
    async with store.factory.begin() as db:
        assert await work.finish_parent_settlement(db, owner.work_id)
        row = await db.get(models.ProviderWork, owner.work_id)
        assert (row.state, row.completed_at is not None) == ('COMPLETED', True)
        old = func.now() - timedelta(days=15)
        await db.execute(update(models.ProviderWork).where(models.ProviderWork.id == owner.work_id)
            .values(next_eligible_at=old, completed_at=old))
    legacy = await finished(store)
    async with store.factory.begin() as db:
        await db.execute(update(models.ProviderWork).where(models.ProviderWork.id == legacy.work_id)
            .values(completed_at=None))
    assert await work.prune_settled_work(store.factory, days=14) == 2
    gone, units = await surviving(store, [owner, legacy])
    assert gone == {owner.work_id, legacy.work_id} and not units


async def test_chat_progress_extends_unit_and_planning_deadline_up_to_a_ceiling(store, monkeypatch):
    """Finding D[5]: the deadline is an idle budget (time since durable progress), capped in total."""
    await enqueue(store)
    owner = await claim(store)
    soon = datetime.now(timezone.utc) + timedelta(hours=1)
    async with store.factory.begin() as db:
        await work.record_unit_checkpoint(db, owner, unit_key='planning', kind='planning', deadline_at=soon)
        await work.record_unit_checkpoint(db, owner, unit_key='planning', kind='planning', state='COMPLETED')
        await work.record_unit_checkpoint(db, owner, unit_key='chat:x', kind='chat', deadline_at=soon)
        await work.record_unit_checkpoint(db, owner, unit_key='chat:other', kind='chat', deadline_at=soon)
    async with store.factory.begin() as db:
        await work.record_unit_checkpoint(db, owner, unit_key='chat:x', kind='chat', extend=True)
    async with store.factory() as db:
        units = {u.unit_key: u for u in (await db.scalars(select(models.ProviderWorkUnit))).all()}
    floor = datetime.now(timezone.utc) + timedelta(seconds=604800 - 60)
    assert units['chat:x'].deadline_at >= floor and units['planning'].deadline_at >= floor
    assert units['chat:other'].deadline_at == soon  # only the progressing chat and the planning unit
    # A deferral checkpoint is not progress.
    async with store.factory.begin() as db:
        await work.record_unit_checkpoint(db, owner, unit_key='chat:other', kind='chat')
    async with store.factory() as db:
        assert (await db.scalar(select(models.ProviderWorkUnit.deadline_at).where(
            models.ProviderWorkUnit.unit_key == 'chat:other'))) == soon
    # No extension passes the absolute ceiling counted from the unit's creation.
    monkeypatch.setenv('PROVIDER_UNIT_MAX_TOTAL_S', '7200')
    async with store.factory.begin() as db:
        await work.record_unit_checkpoint(db, owner, unit_key='chat:other', kind='chat', extend=True)
        row = await db.scalar(select(models.ProviderWorkUnit).where(models.ProviderWorkUnit.unit_key == 'chat:other'))
        assert row.deadline_at <= row.created_at + timedelta(seconds=7200)
        assert row.deadline_at > soon


# Finding D[6]: a long chat resumes mid-way after a deferral, lease loss or restart.
_EPOCH = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _created(index, count=300):
    return (_EPOCH + timedelta(minutes=count - index)).strftime('%Y-%m-%dT%H:%M:%S.123Z')


class _Pager:
    """Graph /chats/{id}/messages: createdDateTime desc, 50 per page, optional `createdDateTime lt`."""
    def __init__(self, source, count=300):
        self.messages = [{'id': f'm{i:03d}', 'createdDateTime': _created(i, count), 'body': {'content': f'body {i}'},
                          'attachments': []} for i in range(count)]
        self.calls, self.fail, self.on_call = [], None, None
        source.chats = [{'id': 'long'}]
        source.iter_message_pages = self.pages

    async def pages(self, chat_id, before=None):
        from copy import deepcopy
        if self.on_call is not None:
            self.on_call(len(self.calls))
        mark = before.strftime('%Y-%m-%dT%H:%M:%S') if before is not None else None
        rows = [m for m in self.messages if mark is None or m['createdDateTime'][:19] < mark]
        call = len(self.calls)
        self.calls.append([before, 0])
        for start in range(0, len(rows), 50):
            if self.fail is not None:
                await self.fail(call, start // 50)
            self.calls[call][1] += 1
            yield deepcopy(rows[start:start + 50])


async def _defer():
    from shared.provider_runtime import provider_request_scope
    from shared.provider_admission import ProviderDeferred, ProviderRequestContext
    async with provider_request_scope():
        raise ProviderDeferred(ProviderRequestContext('tenant', 'app', 'graph'), 600)


async def _chat_runner(store, source_adapter):
    from unittest.mock import AsyncMock
    from shared.provider_runtime import ProviderWorkRunner
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    async def resume(owner):
        return await source_adapter.run(scope, concurrency=1,
            snapshot_lease_token=owner.snapshot_token, job_lease_token=owner.job_token)
    return scope, ProviderWorkRunner(store.factory, resume, AsyncMock(), concurrency=1)


async def _due(store):
    async with store.factory.begin() as db:
        await db.execute(update(models.ProviderWork).values(next_eligible_at=datetime.now(timezone.utc)))


async def _published(store, scope):
    async with store.factory() as db:
        attempts = (await db.scalars(select(models.ChatCaptureAttempt).where(
            models.ChatCaptureAttempt.snapshot_id == scope.snapshot_id))).all()
        association = await db.get(models.SnapshotChatInventory, (scope.snapshot_id, 'long'))
        keys = (await db.scalars(select(models.SnapshotItem.external_id).where(
            models.SnapshotItem.snapshot_id == scope.snapshot_id))).all()
        inventory = await db.get(models.ChatInventory, association.inventory_id) if association else None
    return attempts, association, keys, inventory


@pytest.fixture
def resume_enabled(monkeypatch):
    monkeypatch.setenv('CHAT_CAPTURE_RESUME', 'true')
    monkeypatch.setenv('CHAT_RESUME_CHECKPOINT_S', '0')


async def test_deferred_chat_resumes_from_cursor_and_publishes_complete(store, source_adapter, resume_enabled):
    pager = _Pager(source_adapter.source)
    async def fail(call, page):
        if call == 0 and page == 3:
            await _defer()
    pager.fail = fail
    scope, runner = await _chat_runner(store, source_adapter)
    assert (await runner.run_once())['provider_waiting']
    pager.fail = None
    await _due(store)
    assert (await runner.run_once())['outcome'] == 'complete'
    # Page 3 ends at m149: the resumed listing starts just above it, not at page 1.
    boundary = datetime.fromisoformat(_created(149)[:19]).replace(tzinfo=timezone.utc) + timedelta(seconds=1)
    assert pager.calls[1][0] == boundary
    assert [before for before, _ in pager.calls[2:]] == [None]   # pass 2 is a full, unfiltered listing
    assert sum(pages for _, pages in pager.calls[1:]) <= 4 + 6
    attempts, association, keys, inventory = await _published(store, scope)
    assert [(a.generation, a.state) for a in attempts] == [(2, 'PUBLISHED')]
    assert association.coverage_status == 'COMPLETE' and inventory.item_count == 300
    assert len(keys) == len(set(keys)) == 300


async def _suspended_with_rows(store, resume_enabled_env=True):
    from dataclasses import replace
    from test_chat_catalogue_postgres import message
    from shared import chat_catalogue
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    owner = await claim(store)
    scope = replace(scope, snapshot_lease_token=owner.snapshot_token, job_lease_token=owner.job_token)
    lease = await store.begin(scope, observation_hash_version=2)
    await store.stage(lease, [message()])
    async with store.factory.begin() as db:
        await chat_catalogue.suspend_capture(db, lease=lease, claim=owner, unit_key='chat:a',
                                             next_eligible_at=datetime.now(timezone.utc) + timedelta(hours=1))
    return scope, owner, lease


async def _links(store, scope):
    async with store.factory() as db:
        return (await db.scalars(select(models.SnapshotItem.external_id).where(
            models.SnapshotItem.snapshot_id == scope.snapshot_id))).all()


async def test_cancelled_chat_suspension_keeps_staged_rows_until_a_fresh_capture(store, resume_enabled):
    """Finding D[11]: suspension is O(1); the rows stay for the resume (a fresh begin drops them)."""
    from shared import chat_catalogue
    scope, _, lease = await _suspended_with_rows(store)
    assert len(await _links(store, scope)) == 1
    async with store.factory() as db:
        attempt = await db.get(models.ChatCaptureAttempt, lease.attempt_id)
        assert (attempt.state, attempt.failure_reason) == ('SUPERSEDED', 'resumable')
    fresh = await store.begin(scope, observation_hash_version=2)
    assert fresh.generation > lease.generation and not await _links(store, scope)
    with pytest.raises(chat_catalogue.ChatCatalogueConflict):
        await store.stage(lease, [__import__('test_chat_catalogue_postgres').message()])


async def test_resume_fences_the_old_lease_and_keeps_its_rows(store, resume_enabled):
    from shared import chat_catalogue
    from test_chat_catalogue_postgres import message
    scope, _, lease = await _suspended_with_rows(store)
    async with store.factory.begin() as db:
        resumed = await chat_catalogue.resume_capture(db, scope=scope, attempt_id=lease.attempt_id, observation_hash_version=2)
    assert (resumed.attempt_id, resumed.staged_inventory_id) == (lease.attempt_id, lease.staged_inventory_id)
    assert resumed.generation == lease.generation + 1
    with pytest.raises(chat_catalogue.ChatCatalogueWorkLeaseMoved):
        await store.stage(lease, [message(graph_id='zombie')])
    assert len(await _links(store, scope)) == 1
    await store.stage(resumed, [message()])   # the same version again is a no-op
    assert len(await _links(store, scope)) == 1


async def test_gc_keeps_a_resumable_capture_while_its_backup_runs(store, resume_enabled):
    from test_chat_catalogue_gc_postgres import collect
    scope, _, lease = await _suspended_with_rows(store)
    await collect(store)
    async with store.factory() as db:
        assert await db.get(models.ChatCaptureAttempt, lease.attempt_id) is not None
        assert await db.get(models.ChatInventory, lease.staged_inventory_id) is not None
    assert len(await _links(store, scope)) == 1
    # Once the backup is over (a cancelled job), GC drops the kept rows with the capture.
    async with store.factory.begin() as db:
        await db.execute(update(models.Snapshot).where(models.Snapshot.id == scope.snapshot_id)
                         .values(status=models.SnapshotStatus.FAILED))
    await collect(store)
    async with store.factory() as db:
        assert await db.get(models.ChatCaptureAttempt, lease.attempt_id) is None
    assert not await _links(store, scope)


async def test_leaf_finish_drops_rows_of_a_capture_no_turn_resumed(store, source_adapter, resume_enabled):
    """A chat suspended mid-way that then leaves the user's list must not leave partial rows behind."""
    pager = _Pager(source_adapter.source)
    async def fail(call, page):
        if call == 0 and page == 3:
            await _defer()
    pager.fail = fail
    scope, runner = await _chat_runner(store, source_adapter)
    assert (await runner.run_once())['provider_waiting']
    assert len(await _links(store, scope)) >= 150
    source_adapter.source.chats = []
    await _due(store)
    # The chat's unit stays open (no turn walks it again): finishing the work refuses, as before resume.
    with pytest.raises(work.ProviderWorkConflict, match='pending units'):
        await runner.run_once()
    assert not await _links(store, scope)


async def test_exhausted_work_drops_rows_of_unresumed_captures(store, resume_enabled):
    scope, owner, lease = await _suspended_with_rows(store)
    async with store.factory.begin() as db:
        await work.fail_exhausted_work(db, owner)
    assert not await _links(store, scope)


def _boundary(index):
    return datetime.fromisoformat(_created(index)[:19]).replace(tzinfo=timezone.utc) + timedelta(seconds=1)


async def _deferred_then_resumed(store, source_adapter, pager, defer_call=0, defer_page=3, between=None):
    async def fail(call, page):
        if call == defer_call and page == defer_page:
            await _defer()
    pager.fail = fail
    scope, runner = await _chat_runner(store, source_adapter)
    assert (await runner.run_once())['provider_waiting']
    pager.fail = None
    if between is not None:
        between()
    await _due(store)
    assert (await runner.run_once())['outcome'] == 'complete'
    return scope


async def test_short_turns_after_a_one_message_first_page_still_move_the_cursor(store, source_adapter, resume_enabled, monkeypatch):
    """Adele, tmv-a 2026-12-10: a resumed listing's first page held only the message at the cursor, so the
    turn's first save moved nothing and armed the 60 s save timer; Teams cooldowns ended every turn ~20 s in,
    and 3,000 turns re-listed the same pages. A save that moves nothing must not hold back the next one."""
    from copy import deepcopy
    monkeypatch.setenv('CHAT_RESUME_CHECKPOINT_S', '60')   # the default: turns end long before it
    pager, befores = _Pager(source_adapter.source), []
    async def pages(chat_id, before=None):
        call = len(befores)
        befores.append(before)
        mark = before.strftime('%Y-%m-%dT%H:%M:%S') if before is not None else None
        rows = [m for m in pager.messages if mark is None or m['createdDateTime'][:19] < mark]
        chunks = ([rows[:1]] + [rows[i:i + 50] for i in range(1, len(rows), 50)]) if before else \
            [rows[i:i + 50] for i in range(0, len(rows), 50)]
        for n, chunk in enumerate(chunks):
            if call < 2 and n == 2:
                await _defer()
            yield deepcopy(chunk)
    source_adapter.source.iter_message_pages = pages
    scope, runner = await _chat_runner(store, source_adapter)
    assert (await runner.run_once())['provider_waiting']
    await _due(store)
    assert (await runner.run_once())['provider_waiting']
    await _due(store)
    assert (await runner.run_once())['outcome'] == 'complete'
    assert befores[1] is not None and befores[2] < befores[1]
    attempts, association, keys, inventory = await _published(store, scope)
    assert association.coverage_status == 'COMPLETE' and len(keys) == len(set(keys)) == 300


@pytest.mark.parametrize('edited', [10, 149], ids=['above_cursor', 'in_overlap'])
async def test_message_edited_while_suspended_restarts_and_keeps_the_new_version(store, source_adapter, resume_enabled, edited):
    """Above the cursor pass 2 sees the edit; in the re-listed overlap the staged key changes version.
    Either is source movement: the capture restarts and publishes the edited message once."""
    pager = _Pager(source_adapter.source)
    def edit():
        pager.messages[edited]['body'] = {'content': 'edited'}
    scope = await _deferred_then_resumed(store, source_adapter, pager, between=edit)
    attempts, association, keys, inventory = await _published(store, scope)
    assert sorted(a.state for a in attempts) == ['FAILED', 'PUBLISHED']
    assert association.coverage_status == 'COMPLETE' and inventory.item_count == 300
    assert len(keys) == len(set(keys)) == 300
    async with store.factory() as db:
        bodies = (await db.scalars(select(models.ChatItemVersion.payload).join(models.ChatInventoryItem,
            models.ChatInventoryItem.version_id == models.ChatItemVersion.id).where(
            models.ChatInventoryItem.inventory_id == inventory.id, models.ChatItemVersion.graph_id == f'm{edited:03d}'))).all()
    assert [b['body']['content'] for b in bodies] == ['edited']


async def test_unresolved_hosted_list_freezes_the_cursor(store, source_adapter, resume_enabled):
    """A failed read must be retried by the next turn: the cursor never passes it."""
    from shared.chat_capture_graph import ChatGraphError
    pager = _Pager(source_adapter.source)
    pager.messages[60]['body'] = {'content': '<img src="https://graph.microsoft.com/v1.0/chats/long/messages/m060/hostedContents/aWQ9/$value">'}
    source = source_adapter.source
    failures = [ChatGraphError('hosted list unavailable', status_code=503)]
    async def hosted(chat_id, message_id):
        source.hosted_calls.append((chat_id, message_id))
        if failures:
            raise failures.pop()
        if False:
            yield {}
    source.iter_hosted_contents = hosted
    scope = await _deferred_then_resumed(store, source_adapter, pager)
    assert pager.calls[1][0] == _boundary(49)   # page 2 (m050-m099) failed: the cursor stayed after page 1
    _, association, keys, inventory = await _published(store, scope)
    assert association.coverage_status == 'COMPLETE' and len(keys) == len(set(keys)) == 300


async def test_message_created_during_a_capture_belongs_to_the_next_backup(store, source_adapter, resume_enabled):
    pager = _Pager(source_adapter.source)
    def arrive(call):
        if call == 1:   # pass 2 of the first turn
            pager.messages.insert(0, {'id': 'new', 'createdDateTime': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
                                      'body': {'content': 'new'}, 'attachments': []})
    pager.on_call = arrive
    scope, runner = await _chat_runner(store, source_adapter)
    assert (await runner.run_once())['outcome'] == 'complete'
    attempts, association, keys, inventory = await _published(store, scope)
    assert [a.state for a in attempts] == ['PUBLISHED']   # no source-movement restart
    assert association.coverage_status == 'COMPLETE' and inventory.item_count == 300
    assert association.started_at <= datetime.now(timezone.utc)


async def test_deferral_in_pass_two_resumes_without_listing_pass_one_again(store, source_adapter, resume_enabled, monkeypatch):
    monkeypatch.setenv('CHAT_CAPTURE_RESUME_SECOND_PASS', 'false')   # pass 2 without its own cursor
    pager = _Pager(source_adapter.source)
    scope = await _deferred_then_resumed(store, source_adapter, pager, defer_call=1, defer_page=2)
    assert [before for before, _ in pager.calls[2:]] == [None]   # turn 2: pass 2 only, unfiltered
    attempts, association, keys, inventory = await _published(store, scope)
    assert [(a.generation, a.state) for a in attempts] == [(2, 'PUBLISHED')]
    assert association.coverage_status == 'COMPLETE' and len(keys) == len(set(keys)) == 300


@pytest.mark.parametrize('reclaimed', [True, False], ids=['owner_expired_claim', 'stale_active'])
async def test_capture_of_a_lost_turn_is_resumed_by_the_next_owner(store, resume_enabled, reclaimed):
    """Lease loss or a restart: the next claim keeps the capture's rows (O(1)) and its owner adopts it.
    A capture left active by an earlier owner's tokens is adopted too, instead of blocking the turn."""
    from dataclasses import replace
    from test_chat_catalogue_postgres import message
    from shared import chat_catalogue
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    first = await claim(store)
    lease = await store.begin(replace(scope, snapshot_lease_token=first.snapshot_token, job_lease_token=first.job_token),
                              observation_hash_version=2)
    await store.stage(lease, [message()])
    if reclaimed:
        async with store.factory.begin() as db:
            await db.execute(update(models.ProviderWork).values(lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)))
        owner = await claim(store)
        tokens = dict(snapshot_lease_token=owner.snapshot_token, job_lease_token=owner.job_token)
        async with store.factory() as db:
            attempt = await db.get(models.ChatCaptureAttempt, lease.attempt_id)
            assert (attempt.state, attempt.failure_reason) == ('SUPERSEDED', 'resumable')
    else:
        async with store.factory.begin() as db:
            snapshot = await db.get(models.Snapshot, scope.snapshot_id)
            snapshot.lease_token = int(snapshot.lease_token or 0) + 1
            tokens = dict(snapshot_lease_token=snapshot.lease_token, job_lease_token=first.job_token)
    assert len(await _links(store, scope)) == 1
    async with store.factory.begin() as db:
        resumed = await chat_catalogue.resume_capture(db, scope=replace(scope, **tokens),
            attempt_id=lease.attempt_id, observation_hash_version=2)
    assert resumed.generation == lease.generation + 1
    await store.stage(resumed, [message()])
    assert len(await _links(store, scope)) == 1


async def test_finished_chat_restarts_the_work_idle_deadline(store, source_adapter):
    """Finding D[5]: the planning unit capped the whole work 7 days after its first turn."""
    scope, runner = await _chat_runner(store, source_adapter)
    first = await claim(store)
    soon = datetime.now(timezone.utc) + timedelta(hours=1)
    async with store.factory.begin() as db:
        await work.record_unit_checkpoint(db, first, unit_key='planning', kind='planning', deadline_at=soon)
        await db.execute(update(models.ProviderWork).values(lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)))
    assert (await runner.run_once())['outcome'] == 'complete'
    async with store.factory() as db:
        planning = await db.scalar(select(models.ProviderWorkUnit.deadline_at).where(models.ProviderWorkUnit.unit_key == 'planning'))
    assert planning >= datetime.now(timezone.utc) + timedelta(seconds=604800 - 60)


async def test_pass_two_resumes_from_its_cursor_by_default(store, source_adapter, resume_enabled, monkeypatch):
    """Adele, tmv-a 2026-12-10: Teams cooldowns ended every turn ~4 pages into pass 2, which then re-listed
    from the newest message each turn and never finished. Pass 2 keeps its cursor unless switched off."""
    monkeypatch.delenv('CHAT_CAPTURE_RESUME_SECOND_PASS', raising=False)
    pager = _Pager(source_adapter.source)
    await _deferred_then_resumed(store, source_adapter, pager, defer_call=1, defer_page=3)
    assert [before for before, _ in pager.calls[2:]] == [_boundary(149)]


@pytest.fixture
def second_pass_resume(resume_enabled, monkeypatch):
    monkeypatch.setenv('CHAT_CAPTURE_RESUME_SECOND_PASS', 'true')


async def test_deferral_inside_pass_two_resumes_from_its_cursor(store, source_adapter, second_pass_resume):
    """Part B of D[6]: at 200x one pass outlasts the gap between deferrals. Pass 2 keeps a cursor
    too; the next turn lists only older messages and proves the rest against the staged rows."""
    pager = _Pager(source_adapter.source)
    scope = await _deferred_then_resumed(store, source_adapter, pager, defer_call=1, defer_page=3)
    assert [before for before, _ in pager.calls[2:]] == [_boundary(149)]
    assert pager.calls[2][1] == 4   # m149-m299: the second of the cursor is listed again, not the first 150
    attempts, association, keys, inventory = await _published(store, scope)
    assert [(a.generation, a.state) for a in attempts] == [(2, 'PUBLISHED')]
    assert association.coverage_status == 'COMPLETE' and inventory.item_count == 300
    assert len(keys) == len(set(keys)) == 300


async def test_pass_two_goes_on_when_the_database_has_no_shared_memory_for_a_parallel_query(store, source_adapter, second_pass_resume):
    """Dev tenant 2026-12-26, a chat of 100,000 messages: comparing pass 2 with the staged rows was planned as a parallel
    query, PostgreSQL refused it ("could not resize shared memory segment"), and after 75 minutes the whole chat was dropped."""
    from sqlalchemy import event
    refused = []

    def compare(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith('SELECT chat_inventory_items.logical_key, chat_item_versions.id'):
            refused.append(statement)
            statement = statement.replace('WHERE ', 'WHERE room_for_a_parallel_query() AND ', 1)
        return statement, parameters
    async with store.factory.begin() as db:
        await db.execute(text("""CREATE FUNCTION room_for_a_parallel_query() RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN
            IF current_setting('max_parallel_workers_per_gather')::int > 0 THEN
                RAISE EXCEPTION 'could not resize shared memory segment' USING ERRCODE = '53100'; END IF;
            RETURN true; END $$"""))
    engine = store.factory.kw['bind'].sync_engine
    event.listen(engine, 'before_cursor_execute', compare, retval=True)
    try:
        pager = _Pager(source_adapter.source)
        scope = await _deferred_then_resumed(store, source_adapter, pager, defer_call=1, defer_page=3)
    finally:
        event.remove(engine, 'before_cursor_execute', compare)
    attempts, association, keys, inventory = await _published(store, scope)
    assert refused and [before for before, _ in pager.calls[2:]] == [_boundary(149)]   # nothing was read again
    assert [(a.generation, a.state) for a in attempts] == [(2, 'PUBLISHED')]
    assert association.coverage_status == 'COMPLETE' and len(keys) == len(set(keys)) == 300


@pytest.mark.parametrize('change,index,restarted', [('edit', 200, True), ('delete', 200, True), ('edit', 10, False)],
                         ids=['edit_unverified', 'delete_unverified', 'edit_after_its_second_read'])
async def test_change_while_pass_two_is_suspended(store, source_adapter, second_pass_resume, change, index, restarted):
    """Below the pass-2 cursor a change is movement (a changed row differs from its staged version,
    a deleted one leaves the staged count unmatched); the capture restarts and publishes the source
    as it now is. Above it the message was read by both passes before the change, as without resume."""
    pager = _Pager(source_adapter.source)
    def between():
        if change == 'edit':
            pager.messages[index]['body'] = {'content': 'edited'}
        else:
            del pager.messages[index]
    scope = await _deferred_then_resumed(store, source_adapter, pager, defer_call=1, defer_page=3, between=between)
    attempts, association, keys, inventory = await _published(store, scope)
    count = 299 if change == 'delete' else 300
    assert sorted(a.state for a in attempts) == (['FAILED', 'PUBLISHED'] if restarted else ['PUBLISHED'])
    assert association.coverage_status == 'COMPLETE' and inventory.item_count == count
    assert len(keys) == len(set(keys)) == count
    if change == 'edit':
        async with store.factory() as db:
            bodies = (await db.scalars(select(models.ChatItemVersion.payload).join(models.ChatInventoryItem,
                models.ChatInventoryItem.version_id == models.ChatItemVersion.id).where(
                models.ChatInventoryItem.inventory_id == inventory.id, models.ChatItemVersion.graph_id == f'm{index:03d}'))).all()
        assert [b['body']['content'] for b in bodies] == ['edited' if restarted else f'body {index}']


async def test_pass_two_cursor_is_not_saved_past_an_item_that_differs(store, source_adapter, second_pass_resume):
    """An edit between the two reads of turn 1: pass 2 must not save a cursor past it, or turn 2 would
    skip it and publish the first read's version as verified."""
    pager = _Pager(source_adapter.source)
    def edit(call):
        if call == 1:
            pager.messages[10]['body'] = {'content': 'edited'}
    pager.on_call = edit
    scope = await _deferred_then_resumed(store, source_adapter, pager, defer_call=1, defer_page=3)
    assert pager.calls[2][0] is None   # turn 2 re-reads pass 2 from the newest message
    attempts, association, keys, inventory = await _published(store, scope)
    assert sorted(a.state for a in attempts) == ['FAILED', 'PUBLISHED']
    assert association.coverage_status == 'COMPLETE' and len(keys) == len(set(keys)) == 300


async def test_chat_making_progress_outlives_the_idle_budget_within_one_turn(store, source_adapter, resume_enabled, monkeypatch):
    """Finding D[5]: a turn reads the unit deadline once; progress inside the same turn must move the
    running deadline too, or a chat longer than the idle budget is cut off and its rows dropped."""
    monkeypatch.setenv('PROVIDER_UNIT_MAX_AGE_S', '1.5')
    pager = _Pager(source_adapter.source)
    async def slow(call, page):
        if call == 0:
            await asyncio.sleep(0.5)   # pass 1 takes ~3 s, twice the idle budget, moving its cursor every page
    pager.fail = slow
    scope, runner = await _chat_runner(store, source_adapter)
    assert (await runner.run_once())['outcome'] == 'complete'
    attempts, association, keys, inventory = await _published(store, scope)
    assert [a.state for a in attempts] == ['PUBLISHED']
    assert association.coverage_status == 'COMPLETE' and inventory.item_count == 300


async def test_suspended_capture_skips_fast_paths_that_would_drop_it(store, source_adapter, resume_enabled, monkeypatch):
    """A fast path begins its own capture (dropping the suspended one) and may then reject: the full read
    would restart from page 1 every turn, so a big chat whose fast path keeps failing never finished."""
    from shared import chat_capture
    pager = _Pager(source_adapter.source)
    fast = []

    async def rejecting_fast_path(*, scope, session_factory, folder_path=None, **_):
        fast.append(scope.chat_id)
        lease = await chat_capture.run_catalogue_transaction(session_factory, lambda db: chat_capture.catalogue.begin_capture(
            db, scope=scope, folder_path=folder_path, observation_hash_version=2))
        return await chat_capture._reject(scope, session_factory, lease, "test_fast_path", {})
    def install():
        monkeypatch.setattr(chat_capture, 'reuse_unchanged_chat', rejecting_fast_path)
        monkeypatch.setattr(chat_capture, 'reconcile_unchanged_chat', rejecting_fast_path)
    await _deferred_then_resumed(store, source_adapter, pager, between=install)
    boundary = datetime.fromisoformat(_created(149)[:19]).replace(tzinfo=timezone.utc) + timedelta(seconds=1)
    assert pager.calls[1][0] == boundary   # resumed from the cursor, not page 1
    assert fast == []


async def test_cooled_resume_and_intake_take_queue_rows_in_one_order(store):
    """Azure rehearsal 2026-12-03 20:25:15 deadlock on provider_work_queues. A cooled resume
    re-floored its RESOURCE queue, then (same transaction) charged the next pick tenant ->
    policy -> resource. An intake for that resource holds tenant and policy and waits on the
    resource queue, so the two waited on each other."""
    cooled = await enqueue(store)
    owner = await claim(store)
    async with store.factory.begin() as db:
        await work.suspend_current_work(db, owner, next_eligible_at=datetime.now(timezone.utc) + timedelta(hours=1),
            reason='throttled')
        await db.execute(update(models.ProviderWork).where(models.ProviderWork.id == cooled.work_id)
            .values(next_eligible_at=datetime.now(timezone.utc)))
        # A ready sibling on the same tenant and policy, on another resource.
        sibling = await store.new_scope()
        mine = await db.get(models.Resource, sibling.resource_id)
        other = models.Resource(id=uuid4(), tenant_id=store.tenant, type=models.ResourceType.USER_MAIL,
            external_id=str(uuid4()), display_name='Sibling', sla_policy_id=mine.sla_policy_id)
        db.add(other)
        await db.flush()
        await db.execute(update(models.Snapshot).where(models.Snapshot.id == sibling.snapshot_id)
            .values(resource_id=other.id))
        ready = await work.ensure_work(db, snapshot_id=sibling.snapshot_id, snapshot_token=0, job_token=0,
            continuation={'kind': 'single'})
        row = await db.get(models.ProviderWork, ready.work_id)
        await db.execute(update(models.ProviderWorkQueue).where(models.ProviderWorkQueue.key == row.resource_queue_key)
            .values(virtual_finish=50))  # the cooled receipt is picked first
        policy_key = row.policy_queue_key
        assert (await db.get(models.ProviderWork, cooled.work_id)).policy_queue_key == policy_key
    fresh = await store.new_scope()  # a new run of the cooled receipt's resource

    async def waiting(count):
        for _ in range(200):
            async with store.engine.connect() as conn:  # pg_stat_activity is a per-transaction snapshot
                if await conn.scalar(text("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                        " AND wait_event_type = 'Lock'")) >= count:
                    return
            await asyncio.sleep(0.02)
        raise AssertionError(f'expected {count} lock waiters')

    async def intake():
        async with store.factory.begin() as db:
            await work.ensure_work(db, snapshot_id=fresh.snapshot_id, snapshot_token=0, job_token=0,
                continuation={'kind': 'single'})

    async with store.factory.begin() as holder:
        # Hold the policy queue so the intake stops between its tenant and resource queues.
        await holder.execute(select(models.ProviderWorkQueue.key).where(models.ProviderWorkQueue.key == policy_key)
            .with_for_update())
        intake_task = asyncio.create_task(intake())
        await waiting(1)
        claim_task = asyncio.create_task(claim(store))
        await waiting(2)
    results = await asyncio.wait_for(asyncio.gather(intake_task, claim_task, return_exceptions=True), 30)
    assert not [r for r in results if isinstance(r, BaseException)], results
    assert results[1] is not None


async def test_deadlock_aborted_intake_is_replayed_not_lost(store, monkeypatch, worker_module):
    """A deadlock victim's intake must commit on replay, not fail the message after its
    snapshot was already created."""
    scope = await store.new_scope()
    async with store.factory() as db:
        snapshot = await db.get(models.Snapshot, scope.snapshot_id)
    monkeypatch.setenv('PROVIDER_WORK_ENABLED', 'true')
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'provider-intake'
    worker._heartbeat = None
    real, calls = work.ensure_work, []

    class Deadlock(Exception):
        sqlstate = '40P01'

    async def ensure_once_deadlocked(session, **kwargs):
        calls.append(kwargs['snapshot_id'])
        if len(calls) == 1:
            await real(session, **kwargs)  # the aborted attempt's writes must roll back
            raise Deadlock('deadlock detected')
        return await real(session, **kwargs)

    monkeypatch.setattr(work, 'ensure_work', ensure_once_deadlocked)
    first = await worker.process_backup_message({'jobId': str(snapshot.job_id), 'resourceId': str(scope.resource_id)})
    assert first['provider_waiting'] and len(calls) == 2
    async with store.factory() as db:
        rows = (await db.scalars(select(models.ProviderWork).where(models.ProviderWork.job_id == snapshot.job_id))).all()
    assert len(rows) == 1 and rows[0].state == 'WAITING'

async def test_completed_unit_without_inventory_takes_a_later_capture_receipt(store):
    # 5b00dad finished refused chats with receipt 'None'; after the upgrade the export fallback
    # captures them in the same run. That is the first inventory, not a changed one.
    await enqueue(store)
    first = await claim(store)
    async with store.factory.begin() as db:
        await work.record_unit_checkpoint(db, first, unit_key='chat:a', kind='chat', state='COMPLETED', receipt_id='None')
        unit = await work.record_unit_checkpoint(db, first, unit_key='chat:a', kind='chat', state='COMPLETED', receipt_id='inv-1')
        assert unit.receipt_id == 'inv-1'
        with pytest.raises(work.ProviderWorkConflict):
            await work.record_unit_checkpoint(db, first, unit_key='chat:a', kind='chat', state='COMPLETED', receipt_id='inv-2')


async def test_resource_done_is_claimed_once_across_workers(store):
    """tmv-a 2026-12-10: every worker's settlement sweep re-settled a finished resource until its batch
    job ended, and each logged resource_done again (6 copies per resource). The line is claimed once
    on the work row, whichever worker gets there first."""
    from shared import resource_progress
    receipt = await enqueue(store)
    claims = await asyncio.gather(*(resource_progress.first_done(store.factory, 'provider_work', receipt.work_id)
                                    for _ in range(6)))
    assert sorted(claims) == [False] * 5 + [True]
    assert not await resource_progress.first_done(store.factory, 'provider_work', receipt.work_id)


async def _bulk_intake(store, monkeypatch, worker_module, job_id, resource_ids):
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'provider-intake'
    assert await worker._enqueue_provider_message({'jobId': str(job_id), 'resourceIds': [str(r) for r in resource_ids]})
    async with store.factory() as db:
        return await db.get(models.Job, job_id)


async def test_bulk_intake_with_no_member_left_settles_the_job(store, monkeypatch, worker_module):
    """L8 root: every member's resource is gone, so intake acks having created no work. The job
    must settle here; left QUEUED with 0 snapshots the scheduler republished it forever."""
    scope = await store.new_scope()
    job_id, gone = uuid4(), [uuid4(), uuid4()]
    async with store.factory.begin() as db:
        db.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=scope.tenant_id,
                          status=models.JobStatus.QUEUED, batch_resource_ids=gone))
    job = await _bulk_intake(store, monkeypatch, worker_module, job_id, gone)
    assert job.status == models.JobStatus.FAILED and job.completed_at is not None
    assert 'none of its 2 resources exist' in job.error_message


async def test_bulk_intake_keeps_a_job_that_already_has_work(store, monkeypatch, worker_module):
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        job = await db.get(models.Job, (await db.get(models.Snapshot, scope.snapshot_id)).job_id)
        job.status, job.resource_id, job.batch_resource_ids = models.JobStatus.QUEUED, None, [uuid4()]
    job = await _bulk_intake(store, monkeypatch, worker_module, job.id, job.batch_resource_ids)
    assert job.status == models.JobStatus.QUEUED and job.error_message is None


async def test_lease_renewal_survives_an_archive_transaction_holding_the_snapshot(store, monkeypatch):
    """Archive classify/reuse/overlay run whole-inventory statements inside ArchiveCapture.lock. Held FOR
    UPDATE, renewal's _owned (KEY SHARE) waited at most PROVIDER_OWNED_LOCK_TIMEOUT_S (120 s), then the turn
    was cancelled and the overlay rolled back; the next turn redid it and was cut again (1.1 M items)."""
    from shared.archive_capture import ArchiveCapture, ArchiveFence
    monkeypatch.setenv('PROVIDER_OWNED_LOCK_TIMEOUT_S', '0.5')
    await enqueue(store)
    owner = await claim(store)
    async with store.factory() as db:
        snap = await db.get(models.Snapshot, owner.snapshot_id)
        job = await db.get(models.Job, owner.job_id)
        fence = ArchiveFence(snap.id, snap.job_id, snap.resource_id, job.tenant_id, snap.lease_token,
                             job.lease_token, snapshot_owner=snap.lease_owner_id)
    ledger = ArchiveCapture(store.factory, fence)
    async with store.factory.begin() as a:
        await ledger.lock(a)      # held as across _overlay's statements
        renewal = await renew_concurrently(store, owner)
        await asyncio.wait_for(asyncio.shield(renewal), 5)


async def test_a_shard_does_not_take_the_snapshot_lease_while_sibling_work_is_live(store, monkeypatch, worker_module):
    """Pin: create_snapshot's dead-lease re-claim (lease_token + 1) must never run in a provider turn. A shard
    re-claiming a partitioned snapshot whose visible lease only looks expired (a sibling's long statement holds
    the row) would fence out every writer that captured the snapshot token (copy workflows, archive). The
    provider path returns the owned snapshot before that UPDATE; only the legacy path reaches it."""
    from types import SimpleNamespace
    monkeypatch.setenv('PROVIDER_WORK_ENABLED', 'true')
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    scope = await store.new_scope()
    shards = [uuid4(), uuid4()]
    async with store.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, scope.snapshot_id)
        snapshot.extra_data = {'partitioned': True}
        snapshot.lease_owner_id, snapshot.lease_token = uuid4(), 5
        snapshot.lease_expires_at = datetime.now(timezone.utc) - timedelta(hours=1)
        for index, pid in enumerate(shards):
            db.add(models.SnapshotPartition(id=pid, snapshot_id=snapshot.id, tenant_id=store.tenant,
                resource_id=store.resource, job_id=snapshot.job_id, drive_id='', file_ids=[], partition_index=index,
                total_files=1, total_bytes_est=0, partition_type='MAIL_FOLDERS', status='IN_PROGRESS', lease_token=1))
    async with store.factory.begin() as db:
        for pid in shards:
            await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=5, job_token=0,
                                   partition_id=pid, partition_token=1)
    shard = await claim(store)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id, worker._heartbeat = 'sibling-shard', SimpleNamespace(worker_uuid=uuid4())
    async with store.factory() as db:
        resource = await db.get(models.Resource, store.resource)
    with work.work_scope(shard):
        resumed = await worker.create_snapshot(resource, {'partitionId': str(shard.partition_id)}, snapshot.job_id)
    assert resumed.id == scope.snapshot_id
    async with store.factory() as db:
        assert (await db.get(models.Snapshot, scope.snapshot_id)).lease_token == 5
