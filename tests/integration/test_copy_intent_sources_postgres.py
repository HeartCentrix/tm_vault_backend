"""Required sources are fixed and pinned before a copy intent can wait."""
import asyncio
from datetime import datetime
from uuid import uuid4

import pytest
from sqlalchemy import delete, func, select, text

import test_chat_catalogue_postgres as _catalogue
from test_archive_receipt_regressions import worker_module
from shared import copy_executor, copy_work, copy_workflow, models
from shared.retention_cleanup import _delete_snapshots

store = _catalogue.store

pytestmark = pytest.mark.integration


async def source(store, *, day=1, kind='TEAMS_CHAT_MESSAGE', external='message', metadata=None,
                 name='selected', parent=None):
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, scope.snapshot_id)
        snapshot.status = models.SnapshotStatus.COMPLETED
        snapshot.created_at = datetime(2026, 1, day)
        snapshot.item_count, snapshot.bytes_total = 1, 7
        db.add(models.SnapshotItem(snapshot_id=snapshot.id, tenant_id=store.tenant,
            item_type=kind, external_id=external, parent_external_id=parent, name=name,
            content_size=7, backend_id=store.backend, extra_data=metadata or {}))
    return scope.snapshot_id


async def target(store):
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, scope.snapshot_id)).created_at = datetime(2026, 1, 20)
    return scope.snapshot_id


async def enqueue(store, sid, kind='CHAT_CARRY', **params):
    async with store.factory.begin() as db:
        return await copy_work.enqueue(db, copy_work.CopyRequest(kind=kind,
            lane='micro' if kind == 'LEGACY_CHAT_ATTACHMENTS' else 'giant',
            target_snapshot_id=sid, params=params))


async def apply(store, task_id):
    async with store.factory.begin() as db:
        task = await db.get(models.CopyWorkTask, task_id)
        await copy_executor.prepare_manifest(db, task)
    while True:
        async with store.factory.begin() as db:
            task = await db.get(models.CopyWorkTask, task_id)
            batch = await copy_executor.copy_manifest_batch(db, task, limit=50)
            task.checkpoint = batch['cursor']
        if batch['done']:
            return


@pytest.mark.parametrize(('kind', 'item_type'), [('CHAT_CARRY', 'TEAMS_CHAT_MESSAGE'), ('MAIL_CARRY', 'EMAIL')])
async def test_implicit_predecessor_is_pinned_before_first_prepare_and_retention(store, kind, item_type):
    await source(store, day=1, kind=item_type, name='older')
    chosen = await source(store, day=2, kind=item_type)
    sid = await target(store)
    task = await enqueue(store, sid, kind)
    assert task.params.get('prior_snapshot_id') == str(chosen)
    assert not task.prepared
    await copy_workflow.initialize_copy_guards(store.factory)
    async with store.factory.begin() as db:
        pins = (await db.scalars(select(models.CopyWorkItem.source_snapshot_id)
            .where(models.CopyWorkItem.task_id == task.id, models.CopyWorkItem.ordinal < 0))).all()
        assert pins == [chosen]
        assert await _delete_snapshots(db, {chosen}) == 0
    await source(store, day=3, kind=item_type, name='too late')
    await apply(store, task.id)
    async with store.factory() as db:
        assert list(await db.scalars(select(models.SnapshotItem.name)
            .where(models.SnapshotItem.snapshot_id == sid))) == ['selected']


async def test_lost_fixed_source_never_falls_back_to_older_or_empty_history(store):
    await source(store, day=1, name='older')
    chosen = await source(store, day=2)
    sid = await target(store)
    task = await enqueue(store, sid)
    # Simulate externally corrupted/deleted pins: even this must not turn
    # source loss into a successful copy of an older or empty predecessor.
    async with store.factory.begin() as db:
        await db.execute(delete(models.CopyWorkItem).where(models.CopyWorkItem.task_id == task.id))
        await db.execute(delete(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == chosen))
        await db.execute(delete(models.Snapshot).where(models.Snapshot.id == chosen))
    with pytest.raises(ValueError, match='source'):
        await apply(store, task.id)


@pytest.mark.parametrize('kind', ['CHAT_CARRY', 'MAIL_CARRY'])
async def test_verified_no_predecessor_does_not_choose_history_that_arrives_later(store, kind):
    sid = await target(store)
    task = await enqueue(store, sid, kind)
    await source(store, kind='EMAIL' if kind == 'MAIL_CARRY' else 'TEAMS_CHAT_MESSAGE')
    await apply(store, task.id)
    async with store.factory() as db:
        assert await db.scalar(select(func.count()).select_from(models.SnapshotItem)
            .where(models.SnapshotItem.snapshot_id == sid)) == 0
        saved = await db.get(models.CopyWorkTask, task.id)
        assert saved.params['prior_snapshot_id'] is None


async def test_same_workflow_tasks_share_intent_time_source_before_any_preparation(store):
    chosen = await source(store)
    sid = await target(store)
    first = await enqueue(store, sid, selector_label='one')
    await source(store, day=2, name='newer')
    second = await enqueue(store, sid, selector_label='two')
    assert first.params.get('prior_snapshot_id') == second.params.get('prior_snapshot_id') == str(chosen)
    again = await enqueue(store, sid, **first.params)
    assert again.id == first.id


async def test_new_capture_attempt_does_not_inherit_old_intent_source(store):
    chosen = await source(store)
    sid = await target(store)
    first = await enqueue(store, sid)
    assert first.params.get('prior_snapshot_id') == str(chosen)
    await copy_workflow.initialize_copy_guards(store.factory)
    async with store.factory.begin() as db:
        await copy_workflow.cancel_copy_work(db, workflow_id=first.workflow_id, terminal_state='FAILED')
        (await db.get(models.Snapshot, sid)).lease_token += 1
    newer = await source(store, day=2, name='new attempt')
    second = await enqueue(store, sid)
    assert second.capture_attempt > first.capture_attempt
    assert second.params['prior_snapshot_id'] == str(newer)


async def chat_membership(store):
    async with store.factory.begin() as db:
        thread = models.ChatThread(tenant_id=store.tenant, chat_id='chat-a')
        db.add(thread)
        await db.flush()
        db.add(models.ChatThreadMessage(chat_thread_id=thread.id, message_external_id='m1'))


async def test_p8_candidate_snapshots_are_pinned_without_copying_payloads_until_prepare(store):
    await chat_membership(store)
    chosen = await source(store, kind='CHAT_ATTACHMENT', external='m1::attachment', parent='m1',
                          metadata={'chat_id': 'chat-a', 'large': 'x' * 100000})
    sid = await target(store)
    task = await enqueue(store, sid, 'LEGACY_CHAT_ATTACHMENTS', chat_id='chat-a')
    await copy_workflow.initialize_copy_guards(store.factory)
    async with store.factory.begin() as db:
        pins = list(await db.scalars(select(models.CopyWorkItem).where(models.CopyWorkItem.task_id == task.id)))
        assert len(pins) == 1 and pins[0].ordinal < 0
        assert pins[0].source_snapshot_id == chosen and pins[0].payload == {'copy_source_pin': True}
        assert await _delete_snapshots(db, {chosen}) == 0
    await source(store, day=2, kind='CHAT_ATTACHMENT', external='m1::attachment', parent='m1',
                 metadata={'chat_id': 'chat-a'}, name='not in source intent')
    await apply(store, task.id)
    async with store.factory() as db:
        assert list(await db.scalars(select(models.SnapshotItem.name)
            .where(models.SnapshotItem.snapshot_id == sid))) == ['selected']


async def test_p8_initial_empty_candidate_set_does_not_expand_after_wait(store):
    await chat_membership(store)
    sid = await target(store)
    task = await enqueue(store, sid, 'LEGACY_CHAT_ATTACHMENTS', chat_id='chat-a')
    await source(store, kind='CHAT_ATTACHMENT', external='m1::attachment', parent='m1', metadata={'chat_id': 'chat-a'})
    await apply(store, task.id)
    async with store.factory() as db:
        assert await db.scalar(select(func.count()).select_from(models.SnapshotItem)
            .where(models.SnapshotItem.snapshot_id == sid)) == 0


async def test_p8_candidate_being_deleted_is_not_a_source(store):
    """TM finding F: a retention teardown of any snapshot holding one of the chat's attachments
    failed the intent, and the backup sat IN_PROGRESS. The doomed snapshot is simply not a
    candidate: the task pins the live copy and prepare ranks the same candidate set."""
    await chat_membership(store)
    kept = await source(store, day=1, kind='CHAT_ATTACHMENT', external='m1::attachment', parent='m1',
                        metadata={'chat_id': 'chat-a'})
    doomed = await source(store, day=2, kind='CHAT_ATTACHMENT', external='m1::attachment', parent='m1',
                          metadata={'chat_id': 'chat-a'}, name='being deleted')
    sid = await target(store)
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, doomed)).status = models.SnapshotStatus.PENDING_DELETION
    task = await enqueue(store, sid, 'LEGACY_CHAT_ATTACHMENTS', chat_id='chat-a')
    assert task.state == 'READY' and task.params['_copy_p8_source_count'] == 1
    async with store.factory() as db:
        assert list(await db.scalars(select(models.CopyWorkItem.source_snapshot_id)
            .where(models.CopyWorkItem.task_id == task.id, models.CopyWorkItem.ordinal < 0))) == [kept]
    await apply(store, task.id)
    async with store.factory() as db:
        assert list(await db.scalars(select(models.SnapshotItem.name)
            .where(models.SnapshotItem.snapshot_id == sid))) == ['selected']


async def wait_for_row_lock(store, operation):
    for _ in range(100):
        assert not operation.done(), 'intent registration did not serialize on the source/workflow lock'
        async with store.factory() as db:
            if await db.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
                "WHERE application_name=:app AND wait_event_type='Lock')"), {'app': store.schema}):
                return
        await asyncio.sleep(0.01)
    pytest.fail('intent registration did not reach the expected PostgreSQL row lock')


async def test_retention_claim_racing_source_registration_never_causes_older_fallback(store):
    await source(store, day=1, name='older')
    chosen = await source(store, day=2)
    sid = await target(store)
    async with store.factory() as holder:
        snapshot = await holder.get(models.Snapshot, chosen, with_for_update=True)
        snapshot.status = models.SnapshotStatus.PENDING_DELETION
        await holder.flush()
        operation = asyncio.create_task(enqueue(store, sid))
        try:
            await wait_for_row_lock(store, operation)
            await holder.commit()
            task = await operation
        finally:
            if not operation.done():
                operation.cancel()
            await asyncio.gather(operation, return_exceptions=True)
    assert task.state == 'FAILED'
    assert task.error == {'code': 'copy_source_unavailable', 'sources': 1, 'pinnable': 0}
    async with store.factory() as db:
        stored = await db.get(models.CopyWorkTask, task.id)
        assert stored.state == 'FAILED' and not stored.params.get('_copy_source_fixed')
        assert await db.scalar(select(func.count()).select_from(models.CopyWorkItem)) == 0


async def test_concurrent_workflow_intents_inherit_first_committed_source_selection(store):
    chosen = await source(store)
    sid = await target(store)
    async with store.factory() as first:
        original = await copy_work.enqueue(first, copy_work.CopyRequest(kind='CHAT_CARRY', lane='giant',
            target_snapshot_id=sid, params={'selector_label': 'first'}))
        await source(store, day=2, name='newer')
        operation = asyncio.create_task(enqueue(store, sid, selector_label='second'))
        try:
            await wait_for_row_lock(store, operation)
            await first.commit()
            later = await operation
        finally:
            if not operation.done():
                operation.cancel()
            await asyncio.gather(operation, return_exceptions=True)
    assert original.params['prior_snapshot_id'] == later.params['prior_snapshot_id'] == str(chosen)


async def test_p8_pin_budget_fails_only_its_task_and_the_backup_settles_partial(store, monkeypatch):
    await chat_membership(store)
    await source(store, day=1, kind='CHAT_ATTACHMENT', external='m1::one', parent='m1', metadata={'chat_id': 'chat-a'})
    await source(store, day=2, kind='CHAT_ATTACHMENT', external='m1::two', parent='m1', metadata={'chat_id': 'chat-a'})
    sid = await target(store)
    monkeypatch.setenv('COPY_INTENT_SOURCE_PIN_MAX', '1')
    monkeypatch.setenv('COPY_WORK_ENABLED', 'true')
    monkeypatch.setattr(copy_workflow, '_COPY_GUARDS_ACTIVE', False)
    monkeypatch.setattr(copy_workflow, 'async_session_factory', store.factory)
    # TM finding F: this raised at registration, was kept as the capture's error and failed
    # seal ('required copy intent persistence failed'), leaving the backup IN_PROGRESS.
    with copy_workflow.copy_collection(sid):
        deferred = await copy_workflow.defer_current_copy(
            'LEGACY_CHAT_ATTACHMENTS', {'target_snapshot_id': str(sid), 'chat_id': 'chat-a'}, lane='micro')
        assert (await copy_workflow.seal_current_copy({'resume_kind': 'user_content'}))['copy_waiting']
    async with store.factory() as db:
        task = await db.get(models.CopyWorkTask, deferred.task_id)
        assert task.state == 'FAILED'
        assert task.error == {'code': 'copy_source_pin_limit', 'limit': 1, 'sources_at_least': 2}
        assert not task.params.get('_copy_p8_sources_fixed')
        assert await db.scalar(select(func.count()).select_from(models.CopyWorkItem)) == 0
    assert await copy_workflow.begin_resume(store.factory, deferred.workflow_id, uuid4()) is not None
    async with store.factory() as db:
        assert (await db.get(models.Snapshot, sid)).extra_data['copy_required_failed'] is True


async def test_source_lookup_that_keeps_timing_out_fails_the_copy_task_not_the_backup(store, monkeypatch):
    """TM finding F: one timed-out source lookup raised at registration, was kept as the
    capture's error and failed the whole resource at seal hours later, leaving it IN_PROGRESS.
    It now retries, then registers the task FAILED so the snapshot settles through the
    existing copy_required_failed -> PARTIAL path."""
    chosen = await source(store)
    sid = await target(store)
    monkeypatch.setenv('COPY_INTENT_SOURCE_LOCK_MS', '50')
    monkeypatch.setattr(copy_work, 'PIN_RETRY_BASE_S', 0.01)
    async with store.factory() as holder:
        await holder.get(models.Snapshot, chosen, with_for_update=True)
        task = await enqueue(store, sid)
    assert task.state == 'FAILED' and task.error['code'] == 'copy_source_pin_timeout'
    async with store.factory() as db:
        stored = await db.get(models.CopyWorkTask, task.id)
        assert stored.state == 'FAILED' and not stored.params.get('_copy_source_fixed')


async def test_source_lookup_that_times_out_once_is_retried_and_pinned(store, monkeypatch):
    """TM case 1: the lookup took over 120 s cold and 22 ms on the next try."""
    chosen = await source(store)
    sid = await target(store)
    monkeypatch.setenv('COPY_INTENT_SOURCE_LOCK_MS', '50')
    monkeypatch.setattr(copy_work, 'PIN_RETRY_BASE_S', 0.3)
    async with store.factory() as holder:
        await holder.get(models.Snapshot, chosen, with_for_update=True)
        operation = asyncio.create_task(enqueue(store, sid))
        await asyncio.sleep(0.15)
        await holder.rollback()
    task = await operation
    assert task.state == 'READY' and task.params['prior_snapshot_id'] == str(chosen)


def test_default_source_lookup_budget_is_sixty_seconds(monkeypatch):
    monkeypatch.delenv('COPY_INTENT_SOURCE_STATEMENT_MS', raising=False)
    import inspect
    assert "'COPY_INTENT_SOURCE_STATEMENT_MS', '60000'" in inspect.getsource(copy_executor.pin_intent_sources)


async def test_p8_retention_claim_during_the_pin_statement_falls_back_to_the_live_candidate(store):
    """Same end state as test_p8_candidate_being_deleted_is_not_a_source, but the claim commits
    while the pin waits on the doomed row: the retry no longer sees it as a candidate."""
    await chat_membership(store)
    kept = await source(store, day=1, kind='CHAT_ATTACHMENT', external='m1::attachment', parent='m1',
                        metadata={'chat_id': 'chat-a'})
    doomed = await source(store, day=2, kind='CHAT_ATTACHMENT', external='m1::attachment', parent='m1',
                          metadata={'chat_id': 'chat-a'}, name='being deleted')
    sid = await target(store)
    async with store.factory() as holder:
        snapshot = await holder.get(models.Snapshot, doomed, with_for_update=True)
        snapshot.status = models.SnapshotStatus.PENDING_DELETION
        await holder.flush()
        operation = asyncio.create_task(enqueue(store, sid, 'LEGACY_CHAT_ATTACHMENTS', chat_id='chat-a'))
        try:
            await wait_for_row_lock(store, operation)
            await holder.commit()
            task = await operation
        finally:
            if not operation.done():
                operation.cancel()
            await asyncio.gather(operation, return_exceptions=True)
    assert task.state == 'READY' and task.params['_copy_p8_source_count'] == 1, (task.state, task.error)
    async with store.factory() as db:
        assert list(await db.scalars(select(models.CopyWorkItem.source_snapshot_id)
            .where(models.CopyWorkItem.task_id == task.id, models.CopyWorkItem.ordinal < 0))) == [kept]


async def failed_copy(store, snapshot_id):
    async with store.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, snapshot_id)
        snapshot.status = models.SnapshotStatus.PARTIAL
        snapshot.extra_data = {**(snapshot.extra_data or {}), 'copy_required_failed': True}


async def test_file_versions_prior_is_one_the_copy_pin_accepts(store, monkeypatch, worker_module):
    """The worker took the newest COMPLETED/PARTIAL snapshot as its prior even when a copy in it
    had failed. The pin refuses that source, so every FILE_VERSIONS carry failed and the new
    snapshot became the next run's failed prior: one failed copy made every later backup PARTIAL.
    Later files must keep the prior the first file chose, so maps and carries share one snapshot."""
    from types import SimpleNamespace
    good = await source(store, day=1, kind='FILE', external='f1', metadata={'source_etag': 'e1'})
    await failed_copy(store, await source(store, day=2, kind='FILE', external='f1', metadata={'source_etag': 'e2'}))
    sid = await target(store)
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    snapshot = SimpleNamespace(id=sid, resource_id=store.resource)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'file-versions-prior'
    await worker._load_prior_file_version_state(snapshot, 'f1')
    assert snapshot._prior_snap_id == str(good) and snapshot._prior_etag_by_file == {'f1': 'e1'}
    task = await enqueue(store, sid, 'FILE_VERSIONS', prior_snap_id=snapshot._prior_snap_id, file_ids=['f1'])
    assert task.state == 'READY', task.error
    await source(store, day=3, kind='FILE', external='f2', metadata={'source_etag': 'newer prior'})
    await worker._load_prior_file_version_state(snapshot, 'f2')
    assert snapshot._prior_snap_id == str(good) and 'f2' not in snapshot._prior_etag_by_file


async def test_archive_baseline_is_a_prior_the_copy_pin_accepts(store, monkeypatch):
    """The richest recent archive snapshot won even when a copy in it had failed; carrying from it
    then failed, and it stayed the richest, so every later run hit the same failed prior."""
    from test_archive_capture_postgres import capture, content_row
    from test_archive_runner_postgres import archive
    from shared import database
    good, failed = await capture(store), await capture(store)
    async with store.factory.begin() as db:
        for ledger, count in ((good, 1), (failed, 2)):
            snapshot = await db.get(models.Snapshot, ledger.fence.snapshot_id)
            snapshot.status, snapshot.item_count = models.SnapshotStatus.COMPLETED, count
            for n in range(count):
                row = content_row(store, ledger, iid=f'i{n}')
                row['extra_data'] = row.pop('metadata')
                db.add(models.SnapshotItem(**row))
    await failed_copy(store, failed.fence.snapshot_id)
    current = await capture(store)
    monkeypatch.setattr(database, 'async_session_factory', store.factory)
    legacy, _ = await archive._default_load_prev(str(store.resource), str(current.fence.snapshot_id))
    chosen, _ = await current.baseline()
    assert chosen == good.fence.snapshot_id and legacy == str(good.fence.snapshot_id)


@pytest.mark.parametrize('sqlstate', ['40P01', '40001'])
async def test_source_lookup_that_hits_a_deadlock_or_serialization_failure_once_is_retried(store, monkeypatch, sqlstate):
    """A deadlock / serialization abort of the pin statement is as transient as a timeout: retried
    (bounded), not raised into the capture."""
    from sqlalchemy.exc import DBAPIError
    chosen = await source(store)
    sid = await target(store)
    monkeypatch.setattr(copy_work, 'PIN_RETRY_BASE_S', 0.01)
    real, calls = copy_executor.pin_intent_sources, []

    async def flaky(session, task):
        calls.append(1)
        if len(calls) == 1:
            orig = type('PgError', (Exception,), {'sqlstate': sqlstate})('aborted')
            raise DBAPIError('pin', {}, orig)
        return await real(session, task)
    monkeypatch.setattr(copy_executor, 'pin_intent_sources', flaky)
    task = await enqueue(store, sid)
    assert len(calls) == 2 and task.state == 'READY' and task.params['prior_snapshot_id'] == str(chosen)
