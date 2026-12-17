"""Chat lock contention must not park a provider or mark an unread chat complete."""
import asyncio
import os
from dataclasses import replace
from datetime import datetime, timezone

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError

from shared import models, provider_work as work
from shared.chat_capture_graph import ChatGraphError
from shared.db_retry import first_db_sqlstate
from test_provider_work_postgres import claim as take_claim
from test_chat_capture_postgres import adapters, _two_chat_backup
from test_provider_turn_watchdog_postgres import complete, enqueue, runner, stall, store, work_row

pytestmark = pytest.mark.integration


async def test_watchdog_can_persist_strike_while_resource_is_still_locked(store, stall):
    receipt = await enqueue(store, {'message': {'jobId': 'kept'}})
    started = asyncio.Event()

    async def parked(_claim):
        started.set()
        await asyncio.Event().wait()

    turn = asyncio.create_task(runner(store, parked).run_once())
    try:
        await asyncio.wait_for(started.wait(), 5)
        async with store.factory.begin() as writer:
            await writer.scalar(select(models.Resource.id).where(
                models.Resource.id == store.resource).with_for_update())
            done, _ = await asyncio.wait([turn], timeout=3)
            assert done, 'even the watchdog suspension waited on the resource lock'
            assert turn.result()['provider_waiting']
            row = await work_row(store, receipt.work_id)
            assert row.state == 'WAITING' and row.last_reason == 'turn_stalled'
            assert row.continuation['stall_strikes'] == row.continuation['no_progress_turns'] == 1
            assert row.continuation['message'] == {'jobId': 'kept'}
            assert row.lease_owner_id is None
    finally:
        await asyncio.wait_for(turn, 5)


@pytest.mark.parametrize('denied', [False, True])
async def test_busy_link_defers_before_watchdog_and_resumes_without_skipping_denied_chat(
        store, adapters, denied):
    first = await _two_chat_backup(store, adapters)
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        receipt = await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    chats = {'chat-alpha', 'chat-beta'}
    checked = asyncio.Event()
    ready = asyncio.Event()
    linked = []

    async def probe(cid):
        checked.set()
        await ready.wait()
        if denied and cid == 'chat-beta':
            raise ChatGraphError('Forbidden', status_code=403)
        return datetime(2020, 1, 1, tzinfo=timezone.utc)

    async def resume(claim):
        current = replace(scope, snapshot_lease_token=claim.snapshot_token, job_lease_token=claim.job_token)
        result = await adapters.capture.link_unchanged_chats(
            scopes={cid: replace(current, chat_id=cid) for cid in chats},
            folders={cid: 'chats/' + cid for cid in chats}, filter_hashes={}, session_factory=store.factory,
            source_snapshot_id=first.snapshot_id, latest_change=probe, whole_snapshot=True, external_chats=set())
        linked.append(result)
        if denied:
            assert result == {'chat-alpha'}
            # This chat is still owed a direct read or export. It was not certified by the failed probe.
            remaining = await adapters.capture.capture_chat_inventory(
                scope=replace(current, chat_id='chat-beta'), graph_client=object(), storage=adapters.storage,
                session_factory=store.factory, folder_path='chats/chat-beta')
            assert remaining.outcome == 'complete'
        await complete(store, claim)
        return {'linked': len(result)}

    turns = runner(store, resume)
    turn = asyncio.create_task(turns.run_once())
    try:
        await asyncio.wait_for(checked.wait(), 5)
        async with store.factory.begin() as writer:
            await writer.scalar(select(models.Resource.id).where(
                models.Resource.id == scope.resource_id).with_for_update())
            ready.set()
            done, _ = await asyncio.wait([turn], timeout=8)
            assert done, 'a resource lock parked the publication until the watchdog'
            assert turn.result()['provider_waiting']
            row = await work_row(store, receipt.work_id)
            assert row.state == 'WAITING' and row.last_reason == 'chat_db_busy'
            assert row.continuation['no_progress_turns'] == 1 and 'stall_strikes' not in row.continuation
            assert not linked and await turns.run_once() is None
            async with store.factory.begin() as db:
                assert not await db.scalar(select(models.SnapshotChatInventory.chat_id).where(
                    models.SnapshotChatInventory.snapshot_id == scope.snapshot_id))
                waiting = await db.get(models.ProviderWork, receipt.work_id)
                waiting.next_eligible_at = datetime.now(timezone.utc)
    finally:
        ready.set()
        await asyncio.wait_for(turn, 5)
    assert (await asyncio.wait_for(turns.run_once(), 10))['linked'] == 2 - denied
    assert (await work_row(store, receipt.work_id)).state == 'COMPLETED'


async def test_concurrent_job_progress_cannot_block_suspension_or_lose_a_sibling_update(store):
    receipt = await enqueue(store)
    owner = await take_claim(store)
    due = datetime.now(timezone.utc)
    async with store.factory.begin() as writer:
        job = await writer.get(models.Job, receipt.job_id)
        job.result = {'sibling': 'committing'}
        await writer.flush()  # NO KEY UPDATE, compatible with the ownership guard.
        async with store.factory.begin() as db:
            await asyncio.wait_for(work.suspend_current_work(
                db, owner, next_eligible_at=due, reason='shared_chat_wait'), 2)
        assert (await work_row(store, receipt.work_id)).state == 'WAITING'
    async with store.factory() as db:
        assert (await db.get(models.Job, receipt.job_id)).result['sibling'] == 'committing'
        snapshot = await db.get(models.Snapshot, receipt.snapshot_id)
        assert snapshot.extra_data['provider_phase'] == 'WAITING'
        assert snapshot.extra_data['provider_next_eligible_at'] == due.isoformat()
    assert (await take_claim(store)).work_id == receipt.work_id


async def test_busy_unit_rolls_back_entire_suspension_and_preserves_checkpoint(store, monkeypatch):
    monkeypatch.setenv('PROVIDER_OWNED_LOCK_TIMEOUT_S', '0.2')
    receipt = await enqueue(store)
    owner = await take_claim(store)
    async with store.factory.begin() as db:
        await work.record_unit_checkpoint(db, owner, unit_key='chat-a', kind='chat', state='RUNNING',
                                          checkpoint={'resume': 17})
    async with store.factory.begin() as writer:
        unit = await writer.scalar(select(models.ProviderWorkUnit).where(
            models.ProviderWorkUnit.work_id == owner.work_id).with_for_update())
        with pytest.raises(SQLAlchemyError) as error:
            async with store.factory.begin() as db:
                await asyncio.wait_for(work.suspend_current_work(
                    db, owner, next_eligible_at=datetime.now(timezone.utc), reason='turn_stalled', stalled=True), 2)
        assert first_db_sqlstate(error.value) == '55P03'
        row = await work_row(store, receipt.work_id)
        assert row.state == 'RESUMING' and row.generation == owner.generation
        assert not (row.continuation or {}).get('stall_strikes')
    async with store.factory.begin() as db:
        await work.suspend_current_work(
            db, owner, next_eligible_at=datetime.now(timezone.utc), reason='turn_stalled', stalled=True)
        saved = await db.get(models.ProviderWorkUnit, unit.id)
        assert saved.state == 'PENDING' and saved.checkpoint == {'resume': 17}
    assert (await work_row(store, receipt.work_id)).continuation['stall_strikes'] == 1


async def test_exhaustion_counts_inherited_overwritten_and_removed_rows_once(store):
    """Use TMVAULT_REPEAT_SCALE=1 to repeat with fresh statistics missing for 146,300 messages."""

    large = os.getenv('TMVAULT_REPEAT_SCALE') == '1'
    messages, removed = (146300, 5852) if large else (40, 3)
    base = await store.new_scope()
    receipt = await enqueue(store)
    async with store.factory.begin() as db:
        await db.execute(text("""
            INSERT INTO snapshot_items (id, snapshot_id, tenant_id, external_id, item_type, name, content_size, backend_id)
            SELECT gen_random_uuid(), :base, :tenant, 'message-' || i, 'TEAMS_CHAT_MESSAGE', 'message', 3, :backend
            FROM generate_series(1, :messages) i
        """), dict(base=base.snapshot_id, tenant=store.tenant, backend=store.backend, messages=messages))
        (await db.get(models.Snapshot, base.snapshot_id)).status = models.SnapshotStatus.COMPLETED
        await db.flush()
        (await db.get(models.Snapshot, receipt.snapshot_id)).overlay_base_id = base.snapshot_id
        await db.flush()
        await db.execute(text("""
            INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id)
            SELECT :sid, 'TEAMS_CHAT_MESSAGE', 'message-' || i FROM generate_series(1, :removed) i
        """), dict(sid=receipt.snapshot_id, removed=removed))
        db.add(models.SnapshotItem(snapshot_id=receipt.snapshot_id, tenant_id=store.tenant,
            external_id=f'message-{messages}', item_type='TEAMS_CHAT_MESSAGE', name='updated',
            content_size=17, backend_id=store.backend))
    owner = await take_claim(store)
    async with store.factory.begin() as db:
        await db.execute(text("SET LOCAL statement_timeout='10s'"))
        await work.fail_exhausted_work(db, owner, reason='test exhausted retry budget')
        result = await db.get(models.Snapshot, receipt.snapshot_id)
        assert result.status == models.SnapshotStatus.PARTIAL
        assert result.item_count == messages - removed
        assert result.bytes_total == 3 * (messages - removed - 1) + 17
        assert result.extra_data['copy_required_failed'] is True


async def test_stricter_db_lock_limit_survives_publication_and_suspension(store):
    from shared.chat_catalogue import run_chat_publication

    await enqueue(store)
    owner = await take_claim(store)
    async with store.factory.begin() as db:
        await db.execute(text("SET LOCAL lock_timeout = '80ms'"))
        await work.suspend_current_work(db, owner, next_eligible_at=datetime.now(timezone.utc),
                                        reason='shared_chat_wait')
        assert await db.scalar(text('SHOW lock_timeout')) == '80ms'

    async def check(session):
        return await session.scalar(text('SHOW lock_timeout'))

    async with store.factory() as db:
        from sqlalchemy.ext.asyncio import async_sessionmaker
        async with db.begin():
            await db.execute(text("SET LOCAL lock_timeout = '80ms'"))
            nested = async_sessionmaker(await db.connection(), join_transaction_mode='create_savepoint')
            with work.work_scope(owner):
                assert await run_chat_publication(nested, check, 'chat_link_source') == '80ms'


async def test_publication_statement_bound_respects_a_stricter_operator_limit(store, monkeypatch):
    from sqlalchemy.ext.asyncio import async_sessionmaker
    from shared.chat_catalogue import run_chat_publication

    monkeypatch.setenv('CHAT_PUBLICATION_STATEMENT_TIMEOUT_S', '90')
    await enqueue(store)
    owner = await take_claim(store)

    async def check(session):
        return await session.scalar(text('SHOW statement_timeout'))

    for operator, expected in (('0', '90s'), ('10min', '90s'), ('80ms', '80ms')):
        async with store.factory() as db:
            async with db.begin():
                await db.execute(text(f"SET LOCAL statement_timeout = '{operator}'"))
                nested = async_sessionmaker(await db.connection(), join_transaction_mode='create_savepoint')
                with work.work_scope(owner):
                    assert await run_chat_publication(nested, check, 'chat_link_copy') == expected
