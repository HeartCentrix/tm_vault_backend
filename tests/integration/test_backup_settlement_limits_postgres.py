"""Finalization must reach an honest outcome even across worker restarts."""
import asyncio
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError

from shared import copy_workflow, models, provider_work as work
from shared.copy_runtime import CopyWorkRunner
from shared.provider_runtime import ProviderWorkRunner
import test_chat_catalogue_postgres as _catalogue
import test_copy_worker_handoff_postgres as _handoff
from test_copy_runtime_postgres import pending
from test_provider_settlement_postgres import completed
from test_provider_work_postgres import enqueue

store = _catalogue.store
bw = _handoff.bw

pytestmark = pytest.mark.integration


def past():
    return datetime.now(timezone.utc) - timedelta(minutes=3)


async def retry_provider(store, receipt, callback, turns=11):
    """Move the clock between turns, replacing the runner on every retry."""
    for _ in range(turns):
        async with store.factory.begin() as db:
            row = await db.get(models.ProviderWork, receipt.work_id)
            if not row.parent_settle_pending:
                return
            assert row.lease_owner_id is None
            row.next_eligible_at = past()
        runner = ProviderWorkRunner(store.factory, None, callback)
        try:
            await runner.settle_once(receipt.work_id)
        except (TimeoutError, RuntimeError) as exc:
            assert str(exc) == 'injected fault'


@pytest.mark.parametrize('outcome', ['timeout', 'exception', 'pending', 'unconfirmed'])
async def test_terminal_provider_child_is_never_replayed_or_stranded(store, outcome):
    receipt = await enqueue(store)
    turns, callbacks = [], []

    async def resume(owner):
        turns.append(owner.work_id)
        async with store.factory.begin() as db:
            snap = await db.get(models.Snapshot, receipt.snapshot_id)
            snap.status = models.SnapshotStatus.COMPLETED
            snap.item_count, snap.bytes_total = 19, 505
            snap.delta_token = 'keep'
        return 'done'

    async def broken(wid):
        callbacks.append(wid)
        if outcome == 'timeout':
            raise TimeoutError('injected fault')
        if outcome == 'exception':
            raise RuntimeError('injected fault')
        return outcome == 'unconfirmed'

    assert await ProviderWorkRunner(store.factory, resume, broken).run_once() == 'done'
    await retry_provider(store, receipt, broken)
    async with store.factory() as db:
        job = await db.get(models.Job, receipt.job_id)
        snap = await db.get(models.Snapshot, receipt.snapshot_id)
        row = await db.get(models.ProviderWork, receipt.work_id)
        assert job.status == models.JobStatus.COMPLETED and job.completed_at
        assert (job.items_processed, job.bytes_processed) == (19, 505)
        assert snap.delta_token == 'keep' and snap.status == models.SnapshotStatus.COMPLETED
        assert not row.parent_settle_pending and row.state == 'COMPLETED'
    assert turns == [receipt.work_id] and len(callbacks) == 5


async def never(_):
    return False


@pytest.mark.parametrize('status,expected', [('FAILED', 'FAILED'), ('PARTIAL', 'PARTIAL'),
                                             ('PENDING_DELETION', 'FAILED'), ('SKIPPED', 'PARTIAL')])
async def test_parent_repair_does_not_invent_success(store, status, expected):
    receipt = await completed(store)
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, receipt.snapshot_id)).status = models.SnapshotStatus[status]
    await retry_provider(store, receipt, never)
    async with store.factory() as db:
        assert (await db.get(models.Job, receipt.job_id)).status.value == expected
        assert (await db.get(models.Snapshot, receipt.snapshot_id)).status.value == status
        assert not (await db.get(models.ProviderWork, receipt.work_id)).parent_settle_pending


async def test_settlement_waits_for_active_partition_then_fails_unpublished_snapshot(store):
    receipt = await completed(store)
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, receipt.snapshot_id)
        snap.status = models.SnapshotStatus.IN_PROGRESS
        snap.extra_data = {'partitioned': True}
        snap.lease_owner_id = snap.lease_expires_at = None
        part = models.SnapshotPartition(id=uuid4(), snapshot_id=snap.id, job_id=snap.job_id,
            tenant_id=store.tenant, resource_id=store.resource, partition_index=0, status='IN_PROGRESS')
        db.add(part)
    await retry_provider(store, receipt, never)
    async with store.factory.begin() as db:
        assert (await db.get(models.Job, receipt.job_id)).status.value == 'RUNNING'
        assert (await db.get(models.Snapshot, receipt.snapshot_id)).status.value == 'IN_PROGRESS'
        assert (await db.get(models.ProviderWork, receipt.work_id)).parent_settle_pending
        (await db.get(models.SnapshotPartition, part.id)).status = 'COMPLETED'
    await retry_provider(store, receipt, never)
    async with store.factory() as db:
        snap = await db.get(models.Snapshot, receipt.snapshot_id)
        assert snap.status == models.SnapshotStatus.FAILED and snap.extra_data['copy_required_failed']
        assert (await db.get(models.Job, receipt.job_id)).status.value == 'FAILED'
        assert not (await db.get(models.ProviderWork, receipt.work_id)).parent_settle_pending


async def shards_done(store, receipt, resource_type, partition_type, payload):
    """Every shard of the backup is COMPLETED; the step that closes it has not run."""
    async with store.factory.begin() as db:
        (await db.get(models.Resource, store.resource)).type = resource_type
        snap = await db.get(models.Snapshot, receipt.snapshot_id)
        snap.status, snap.extra_data = models.SnapshotStatus.IN_PROGRESS, {'partitioned': True}
        snap.lease_owner_id = snap.lease_expires_at = None
        db.add(models.SnapshotPartition(id=uuid4(), snapshot_id=snap.id, job_id=snap.job_id, tenant_id=store.tenant,
            resource_id=store.resource, partition_index=0, partition_type=partition_type, status='COMPLETED',
            payload=payload))


async def minute_sweep(store):
    from shared.reconciler import sweep_orphans
    async with store.factory.begin() as db:     # a table outside the ORM metadata
        await db.execute(text('CREATE TABLE IF NOT EXISTS worker_heartbeats (worker_id uuid, last_seen_at timestamp)'))
    async with store.factory() as db:
        await sweep_orphans(db)


async def test_a_mailbox_whose_last_step_was_cut_off_stays_failed_and_gives_its_cursors_back(store, bw, monkeypatch):
    """Rollout rehearsal 2026-12-24: the 60 s limit cut the step that carries a mailbox's unchanged messages over from
    the last backup. Its snapshot was settled FAILED, then the minute sweep saw only COMPLETED shards and wrote
    COMPLETED. A retry read on from the shards' cursors: the mail of the failed run was in no backup."""
    from shared import backup_settlement
    receipt = await completed(store)
    await shards_done(store, receipt, models.ResourceType.USER_MAIL, 'MAIL_FOLDERS', {'folder_ids': ['inbox'],
        'carry_forward': {'resumed_any': True, 'drained_keys': ['inbox'], 'excluded_paths': [], 'tombstoned_ids': ['m-9']}})
    async with store.factory.begin() as db:
        db.add(models.MailFolderDelta(resource_id=store.resource, folder_id='inbox', delta_token='after-the-new-mail'))
    monkeypatch.setenv('COPY_WORK_ENABLED', 'true')        # the default outside the tests
    monkeypatch.setattr(bw, 'async_session_factory', store.factory)
    monkeypatch.setattr(copy_workflow, 'async_session_factory', store.factory)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = 'cut-off-carry'
    carries, run_callback = [], backup_settlement.run_callback

    async def slow_carry(**_):
        carries.append(1)
        await asyncio.sleep(60)

    async def short_limit(callback, work_id, seconds, renew=None):
        try:
            return await run_callback(callback, work_id, 1)
        except TimeoutError:
            raise TimeoutError('injected fault')

    monkeypatch.setattr(bw, '_carry_forward_prior_mail_snapshot_items', slow_carry)
    monkeypatch.setattr(backup_settlement, 'run_callback', short_limit)
    await retry_provider(store, receipt, worker._settle_provider_parent)
    assert 1 < len(carries) <= 5    # a later try takes it over: nobody else is at it (a slow machine is cut off before it)
    await minute_sweep(store)
    async with store.factory() as db:
        assert (await db.get(models.Snapshot, receipt.snapshot_id)).status == models.SnapshotStatus.FAILED

    await worker._reconcile_stale_mail_carry_state(store.resource)      # what the next run does first
    async with store.factory() as db:
        assert await db.scalar(select(models.MailFolderDelta.delta_token)) is None
    await minute_sweep(store)
    async with store.factory() as db:
        assert (await db.get(models.Snapshot, receipt.snapshot_id)).status == models.SnapshotStatus.FAILED


async def test_a_drive_whose_last_step_was_cut_off_is_still_completed_by_its_shards(store):
    """Nothing but a mailbox's carry is left to that step: every file is stored, the cursor was never promoted."""
    receipt = await completed(store)
    await shards_done(store, receipt, models.ResourceType.USER_ONEDRIVE, 'ONEDRIVE_FILES', {})
    await retry_provider(store, receipt, never)
    await minute_sweep(store)
    async with store.factory() as db:
        assert (await db.get(models.Snapshot, receipt.snapshot_id)).status == models.SnapshotStatus.COMPLETED


async def test_copy_callback_errors_do_not_loop_on_a_finished_snapshot(store):
    target, _, wid, _ = await pending(store, task_state='COMPLETED')
    async with store.factory.begin() as db:
        row = await db.get(models.CopyWorkflow, wid)
        row.state, row.parent_settle_pending = 'COMPLETED', True
        snap = await db.get(models.Snapshot, target.snapshot_id)
        snap.status = models.SnapshotStatus.PARTIAL
    calls = []

    async def broken(workflow_id):
        calls.append(workflow_id)
        raise TimeoutError('injected fault')

    await retry_copy(store, wid, broken)
    async with store.factory() as db:
        assert (await db.get(models.Job, snap.job_id)).status == models.JobStatus.PARTIAL
        assert not (await db.get(models.CopyWorkflow, wid)).parent_settle_pending
    assert len(calls) == 5


async def retry_copy(store, wid, callback, turns=11):
    for _ in range(turns):
        async with store.factory.begin() as db:
            row = await db.get(models.CopyWorkflow, wid)
            if row.state in ('COMPLETED', 'FAILED', 'PARTIAL') and not row.parent_settle_pending:
                return
            row.lease_expires_at = past()
            snap = await db.get(models.Snapshot, row.target_snapshot_id)
            snap.lease_expires_at = past()
        runner = CopyWorkRunner(store.factory, callback)
        await runner.recover_once()
        await runner.close()


@pytest.mark.parametrize('before_claim', [False, True])
async def test_repeated_copy_resume_crash_preserves_existing_data_and_fails_closed(store, before_claim):
    target, task, wid, _ = await pending(store, task_state='COMPLETED')
    async with store.factory.begin() as db:
        db.add(models.SnapshotItem(snapshot_id=target.snapshot_id, tenant_id=store.tenant, item_type='EMAIL',
            external_id='retained', name='retained', content_size=35, backend_id=store.backend, extra_data={}))

    async def crash(workflow_id):
        if not before_claim:
            await copy_workflow.begin_resume(store.factory, workflow_id, uuid4())
        raise RuntimeError('injected fault')

    await retry_copy(store, wid, crash, turns=15)
    async with store.factory() as db:
        snap = await db.get(models.Snapshot, target.snapshot_id)
        row = await db.get(models.CopyWorkflow, wid)
        assert row.state == 'FAILED' and not row.parent_settle_pending
        assert (await db.get(models.CopyWorkTask, task)).state == 'COMPLETED'
        assert snap.status == models.SnapshotStatus.FAILED and snap.extra_data['copy_required_failed']
        assert (await db.get(models.Job, snap.job_id)).status == models.JobStatus.FAILED
        assert await db.scalar(select(models.SnapshotItem.content_size).where(
            models.SnapshotItem.snapshot_id == snap.id, models.SnapshotItem.external_id == 'retained')) == 35


async def test_five_legitimate_shard_waits_do_not_consume_real_finalization_attempt(store):
    receipt = await completed(store)
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, receipt.snapshot_id)
        snap.status = models.SnapshotStatus.IN_PROGRESS
        snap.lease_owner_id = snap.lease_expires_at = None
        snap.extra_data = {'partitioned': True}
        part = models.SnapshotPartition(id=uuid4(), snapshot_id=snap.id, job_id=snap.job_id,
            tenant_id=store.tenant, resource_id=store.resource, partition_index=0, status='IN_PROGRESS')
        db.add(part)
    await retry_provider(store, receipt, never, turns=5)
    async with store.factory.begin() as db:
        (await db.get(models.SnapshotPartition, part.id)).status = 'COMPLETED'

    async def finish(work_id):
        async with store.factory.begin() as db:
            (await db.get(models.Snapshot, receipt.snapshot_id)).status = models.SnapshotStatus.COMPLETED
            (await db.get(models.Job, receipt.job_id)).status = models.JobStatus.COMPLETED
            assert await work.finish_parent_settlement(db, work_id)

    await retry_provider(store, receipt, finish, turns=1)
    async with store.factory() as db:
        assert (await db.get(models.Job, receipt.job_id)).status.value == 'COMPLETED'
        assert not (await db.get(models.ProviderWork, receipt.work_id)).parent_settle_pending


@pytest.mark.parametrize("kind", ['provider', 'copy'])
async def test_callback_child_cancellation_does_not_kill_background_runner(store, kind):
    async def cancelled(_):
        raise asyncio.CancelledError()

    if kind == 'provider':
        receipt = await completed(store)
        runner = ProviderWorkRunner(store.factory, None, cancelled)
        await runner.settle_once(receipt.work_id)
        async with store.factory() as db:
            assert (await db.get(models.ProviderWork, receipt.work_id)).parent_settle_pending
    else:
        _, _, wid, _ = await pending(store, task_state='COMPLETED')
        runner = CopyWorkRunner(store.factory, cancelled)
        assert await runner.recover_once() == 0
        async with store.factory() as db:
            assert (await db.get(models.CopyWorkflow, wid)).state == 'WAITING'
        await runner.close()


async def test_copy_receipt_with_failed_required_copy_cannot_give_clean_job(store):
    target, _, wid, _ = await pending(store, task_state='FAILED')
    async with store.factory.begin() as db:
        wf = await db.get(models.CopyWorkflow, wid)
        wf.state, wf.parent_settle_pending = 'PARTIAL', True
        snap = await db.get(models.Snapshot, target.snapshot_id)
        snap.status = models.SnapshotStatus.COMPLETED
        snap.extra_data = {'copy_required_failed': True}
    await retry_copy(store, wid, never)
    async with store.factory() as db:
        assert (await db.get(models.Job, snap.job_id)).status == models.JobStatus.PARTIAL


async def test_no_success_while_second_bulk_member_is_active(store):
    receipt = await completed(store)
    sibling_id = uuid4()
    async with store.factory.begin() as db:
        db.add(models.Resource(id=sibling_id, tenant_id=store.tenant, type=models.ResourceType.USER_CHATS,
            external_id="other", display_name="Second"))
        await db.flush()
        job = await db.get(models.Job, receipt.job_id)
        job.batch_resource_ids = [store.resource, sibling_id]
        other = models.Snapshot(id=uuid4(), job_id=job.id, resource_id=sibling_id,
            backend_id=store.backend, status=models.SnapshotStatus.IN_PROGRESS)
        db.add(other)
    await retry_provider(store, receipt, never, turns=6)
    async with store.factory.begin() as db:
        assert (await db.get(models.Job, receipt.job_id)).status == models.JobStatus.RUNNING
        (await db.get(models.Snapshot, other.id)).status = models.SnapshotStatus.PARTIAL
    await retry_provider(store, receipt, never)
    async with store.factory() as db:
        assert (await db.get(models.Job, receipt.job_id)).status == models.JobStatus.PARTIAL
        assert not (await db.get(models.ProviderWork, receipt.work_id)).parent_settle_pending


async def test_stale_generation_cannot_close_another_workers_job(store):
    from shared.backup_settlement import recover

    receipt = await completed(store)
    async with store.factory.begin() as db:
        old = await work.claim_parent_settlement(db, owner_id=uuid4())
        (await db.get(models.ProviderWork, receipt.work_id)).lease_expires_at = past()
    async with store.factory.begin() as db:
        replacement = await work.claim_parent_settlement(db, owner_id=uuid4())
    async with store.factory.begin() as db:
        assert not await recover(db, models.ProviderWork, old.work_id, old.owner_id, old.generation)
    async with store.factory() as db:
        row = await db.get(models.ProviderWork, receipt.work_id)
        assert row.parent_settle_pending and row.lease_owner_id == replacement.owner_id
        assert (await db.get(models.Job, receipt.job_id)).status.value == 'RUNNING'


async def test_concurrent_copy_settlement_uses_one_callback(store):
    target, _, wid, _ = await pending(store, task_state='COMPLETED')
    async with store.factory.begin() as db:
        wf = await db.get(models.CopyWorkflow, wid)
        wf.state, wf.parent_settle_pending = 'COMPLETED', True
        (await db.get(models.Snapshot, target.snapshot_id)).status = models.SnapshotStatus.COMPLETED
    calls = []

    async def called_once(workflow_id):
        calls.append(workflow_id)
        await asyncio.sleep(.04)

    runners = [CopyWorkRunner(store.factory, called_once) for _ in range(8)]
    await asyncio.gather(*(runner._resume(wid) for runner in runners))
    assert calls == [wid]
    for runner in runners:
        await runner.close()


@pytest.mark.parametrize('stage', ['copy', 'provider'])
async def test_explicit_cancellation_clears_pending_without_upgrading_snapshot(store, stage):
    if stage == 'provider':
        receipt = await completed(store)
        model, key = models.ProviderWork, receipt.work_id
    else:
        _, _, key, _ = await pending(store, task_state='COMPLETED')
        model = models.CopyWorkflow
    async with store.factory.begin() as db:
        row = await db.get(model, key)
        row.state, row.parent_settle_pending = 'COMPLETED', True
        sid = row.target_snapshot_id if stage == 'copy' else row.snapshot_id
        snap = await db.get(models.Snapshot, sid)
        snap.status = models.SnapshotStatus.IN_PROGRESS
        (await db.get(models.Job, row.job_id)).status = models.JobStatus.CANCELLED
    if stage == 'provider':
        await retry_provider(store, receipt, never)
    else:
        await retry_copy(store, key, never)
    async with store.factory() as db:
        assert (await db.get(models.Job, row.job_id)).status == models.JobStatus.CANCELLED
        assert (await db.get(models.Snapshot, sid)).status != models.SnapshotStatus.COMPLETED
        assert not (await db.get(model, key)).parent_settle_pending


async def test_superseded_sealed_copy_does_not_block_the_new_owner(store):
    target, _, wid, _ = await pending(store, task_state='COMPLETED')
    replacement = uuid4()
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, target.snapshot_id)
        snap.lease_token += 1
        expected = snap.lease_token
        snap.lease_owner_id = replacement
    await retry_copy(store, wid, never)
    async with store.factory() as db:
        snap = await db.get(models.Snapshot, target.snapshot_id)
        assert (snap.lease_token, snap.lease_owner_id) == (expected, replacement)
        assert snap.status.value == 'IN_PROGRESS'
        assert (await db.get(models.Job, snap.job_id)).status.value == 'RUNNING'
        row = await db.get(models.CopyWorkflow, wid)
        assert row.state == 'FAILED' and not row.parent_settle_pending


async def test_completed_copy_preserves_published_inventory(store):
    target, _, wid, _ = await pending(store, task_state='COMPLETED')
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, target.snapshot_id)
        snap.status = models.SnapshotStatus.COMPLETED
        snap.item_count = 5
        row = await db.get(models.CopyWorkflow, wid)
        row.state, row.parent_settle_pending = 'COMPLETED', True
    await retry_copy(store, wid, never)
    async with store.factory() as db:
        assert (await db.get(models.Job, snap.job_id)).status == models.JobStatus.COMPLETED
        assert (await db.get(models.Snapshot, target.snapshot_id)).item_count == 5
        assert not (await db.get(models.CopyWorkflow, wid)).parent_settle_pending


async def test_real_partition_worker_reaches_a_terminal_state_after_rollup_timeouts(store, bw, monkeypatch):
    from test_copy_parent_settlement_postgres import partition_work, worker_for

    scope, workflows = await partition_work(store, monkeypatch, bw)
    worker = worker_for(bw)
    updates = []

    async def broken(*args, **kwargs):
        updates.append(1)
        raise TimeoutError('injected fault')

    worker.update_job_status = broken
    async with store.factory.begin() as db:
        (await db.get(models.CopyWorkControl, 'global')).enabled = True
    await retry_copy(store, workflows[0], worker.resume_copy_workflow)
    async with store.factory() as db:
        snap = await db.get(models.Snapshot, scope.snapshot_id)
        assert snap.status == models.SnapshotStatus.COMPLETED and snap.item_count == 1
        assert (await db.get(models.Job, snap.job_id)).status == models.JobStatus.COMPLETED
        assert not (await db.get(models.CopyWorkflow, workflows[0])).parent_settle_pending
    assert 1 < len(updates) <= 6
    worker.get_graph_client.assert_not_called()


async def test_a_lost_lease_at_each_attempt_is_still_bounded(store):
    receipt = await completed(store)
    for _ in range(5):
        async with store.factory.begin() as db:
            owner = await work.claim_parent_settlement(db, owner_id=uuid4())
            assert owner.work_id == receipt.work_id
            (await db.get(models.ProviderWork, receipt.work_id)).lease_expires_at = past()
    await ProviderWorkRunner(store.factory, None, never).settle_once(receipt.work_id)
    async with store.factory() as db:
        assert (await db.get(models.Job, receipt.job_id)).status == models.JobStatus.COMPLETED
        assert not (await db.get(models.ProviderWork, receipt.work_id)).parent_settle_pending


async def test_busy_receipt_does_not_park_the_settlement_loop_during_release(store):
    receipt = await completed(store)
    async with store.factory.begin() as db:
        claim = await work.claim_parent_settlement(db, owner_id=uuid4())
        assert claim.work_id == receipt.work_id
    async with store.factory.begin() as holder:
        await holder.get(models.ProviderWork, claim.work_id, with_for_update=True)
        async with store.factory.begin() as db:
            assert not await asyncio.wait_for(work.release_parent_settlement(db, claim), 1)
    async with store.factory.begin() as db:
        assert await work.release_parent_settlement(db, claim)


@pytest.mark.parametrize('kind', ['provider', 'copy'])
async def test_finalizer_swallowing_first_cancellation_cannot_park_worker(store, monkeypatch, kind):
    original = asyncio.timeout
    stopped = asyncio.Event()

    async def ignores_first_cancel(_):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()

    if kind == 'provider':
        receipt = await completed(store)
        runner = ProviderWorkRunner(store.factory, None, ignores_first_cancel)
        target = runner.settle_once(receipt.work_id)
    else:
        _, _, wid, _ = await pending(store, task_state='COMPLETED')
        runner = CopyWorkRunner(store.factory, ignores_first_cancel)
        target = runner._resume(wid)
    monkeypatch.setattr(asyncio, 'timeout', lambda seconds: original(.03 if seconds in (60, 80) else seconds))
    task = asyncio.create_task(target)
    try:
        done, _ = await asyncio.wait([task], timeout=2)
        assert done and stopped.is_set()
        if kind == 'provider':
            with pytest.raises(TimeoutError):
                await task
        else:
            assert not await task
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_same_worker_cannot_finish_an_old_copy_generation(store):
    target, _, wid, _ = await pending(store, task_state='COMPLETED')
    owner = uuid4()
    previous = await copy_workflow.begin_resume(store.factory, wid, owner)
    with copy_workflow.resuming_copy_workflow(wid):
        async with store.factory.begin() as db:
            (await db.get(models.CopyWorkflow, wid)).lease_expires_at = past()
        replacement = await asyncio.create_task(copy_workflow.begin_resume(store.factory, wid, owner))
        assert replacement.generation > previous.generation
        async with store.factory.begin() as db:
            (await db.get(models.Snapshot, target.snapshot_id)).status = models.SnapshotStatus.COMPLETED
        assert not await copy_workflow.finish_resume(store.factory, wid, owner)
    async with store.factory() as db:
        current = await db.get(models.CopyWorkflow, wid)
        assert current.state == 'RESUMING' and current.generation == replacement.generation


async def test_superseded_dispatch_cannot_release_copy_pins(store):
    target, _, wid, _ = await pending(store, task_state='COMPLETED')
    async with store.factory.begin() as db:
        wf = await db.get(models.CopyWorkflow, wid)
        wf.state, wf.parent_settle_pending = 'COMPLETED', True
        snap = await db.get(models.Snapshot, target.snapshot_id)
        snap.status = models.SnapshotStatus.COMPLETED
        (await db.get(models.Job, snap.job_id)).status = models.JobStatus.COMPLETED
    runner = CopyWorkRunner(store.factory, never)
    try:
        old = await runner._reserve_callback(wid)
        async with store.factory.begin() as db:
            (await db.get(models.CopyWorkflow, wid)).lease_expires_at = past()
        new = await runner._reserve_callback(wid)
        assert new[0] > old[0]
        with copy_workflow.dispatching(wid, runner.owner_id, old[0]):
            assert not await copy_workflow.finish_parent_settlement(store.factory, wid)
        async with store.factory() as db:
            assert (await db.get(models.CopyWorkflow, wid)).parent_settle_pending
        with copy_workflow.dispatching(wid, runner.owner_id, new[0]):
            assert await copy_workflow.finish_parent_settlement(store.factory, wid)
    finally:
        await runner.close()


async def test_recovery_retries_after_parent_lock_without_repeating_the_callback(store):
    receipt = await completed(store)
    calls = []

    async def broken(wid):
        calls.append(wid)
        raise TimeoutError('injected fault')

    await retry_provider(store, receipt, broken, turns=5)
    assert len(calls) == 5
    async with store.factory.begin() as held:
        await held.get(models.Job, receipt.job_id, with_for_update=True)
        with pytest.raises(DBAPIError) as failure:
            await asyncio.wait_for(retry_provider(store, receipt, broken, turns=1), 15)
        assert failure.value.orig.sqlstate == '55P03'
        row = await held.get(models.ProviderWork, receipt.work_id)
        assert row.parent_settle_pending and row.lease_owner_id is None
        row.next_eligible_at = past()
    runners = [ProviderWorkRunner(store.factory, None, broken) for _ in range(8)]
    results = await asyncio.gather(*(r.settle_once(receipt.work_id) for r in runners))
    assert sum(results) == 1 and len(calls) == 5
    async with store.factory() as db:
        assert (await db.get(models.Job, receipt.job_id)).status == models.JobStatus.COMPLETED
        assert not (await db.get(models.ProviderWork, receipt.work_id)).parent_settle_pending
