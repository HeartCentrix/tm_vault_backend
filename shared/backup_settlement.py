"""Last-resort backup settlement from durable evidence, independent of worker callbacks."""
import asyncio
from contextvars import ContextVar
from datetime import timedelta
import logging
import os

from sqlalchemy import exists, func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import defer

from shared import models as m
from shared.batch_rollup import BULK_HAS_GAPS_SQL
from shared.copy_work import TERMINAL_TASKS

logger = logging.getLogger(__name__)
CALLBACK_LIMIT = 5
CALLBACK_SECONDS = 60
RENEW_SECONDS = 10     # of a claim that lasts 120
_ACTIVE = ('DRAINING', 'WAITING', 'RESUMING')
_KEY = '_settlement_attempts'
_PROGRESS = ContextVar('settlement_progress', default=None)


async def progressed():
    """For a closing step whose length depends on the backup (a large mailbox): call it after each finished piece of
    the work. Its claim is renewed and its time limit starts again. Anywhere else it does nothing."""
    if (moved := _PROGRESS.get()) is not None:
        await moved()


def was_cut_off():
    """An error in a task that is being cancelled is part of that: the database driver reports a closed connection."""
    return bool((task := asyncio.current_task()) and task.cancelling())


async def run_callback(callback, work_id, seconds, renew=None):
    """Keep the timeout on the owner. A callback can suppress its own cancellation.
    ``seconds`` is all the time a callback has, or, with ``renew``, the time without ``progressed``."""
    limit, loop = asyncio.timeout(seconds), asyncio.get_running_loop()
    renewed = loop.time()

    async def moved():
        nonlocal renewed
        if loop.time() - renewed > RENEW_SECONDS:
            try:
                kept = await renew()
            except Exception:
                logger.warning('backup_settlement_renewal_failed work_id=%s', work_id, exc_info=True)
                kept = False
            if not kept:    # another worker may be at it: stop as if cut off, not as a failed step
                raise asyncio.CancelledError('settlement claim lost')
            renewed = loop.time()
        limit.reschedule(loop.time() + seconds)
    token = _PROGRESS.set(moved if renew else None)
    try:
        task = asyncio.create_task(callback(work_id))
    finally:
        _PROGRESS.reset(token)
    try:
        async with limit:
            return await asyncio.shield(task)
    finally:
        if not task.done():
            # Give the driver time to roll back. Never wait forever on a cancelled child.
            for grace in (0.25, 1):
                task.cancel()
                done, _ = await asyncio.wait([task], timeout=grace)
                if done:
                    if not task.cancelled():
                        task.exception()
                    break
            else:
                logger.error('backup_settlement_cancel_ignored work_id=%s', work_id)
                task.add_done_callback(lambda t: None if t.cancelled() else t.exception())


async def reserve_attempt(db, row, phase):
    """Charge before dispatch, including a lost process. Never use source-turn generations as attempts."""
    data = dict(row.continuation or {})
    previous = data.get(_KEY) or {}
    count = previous.get(phase, 0) + 1
    if phase == 'parent' and count > 1:
        # Coordinators can return False while a shard is waiting for Graph. Even
        # after a long cooldown the real finalizer must get its full budget.
        sid = row.snapshot_id if isinstance(row, m.ProviderWork) else row.target_snapshot_id
        if await _busy(db, snapshot_id=sid):
            count = 0
    data[_KEY] = {phase: min(count, CALLBACK_LIMIT + 1)}
    row.continuation = data
    return count


# The receipt that carries the unchanged mail of a mailbox in parts is at it: its lease is live. The mailbox's other
# receipts wait, however long it takes. Alias s: the snapshot.
MAIL_CARRY_HELD = ("(s.extra_data->>'mail_carry_forward_pending' = 'true' AND EXISTS (SELECT 1 FROM provider_work w WHERE w.snapshot_id = s.id "
                   "AND w.id::text || ':' || w.generation = s.extra_data->>'mail_union_carry_by' AND w.lease_expires_at > clock_timestamp()))")


async def _busy(db, *, snapshot_id=None, job_id=None):
    """Only active work is a barrier. Other terminal receipts can be waiting for this same parent."""
    provider, copy, part = m.ProviderWork, m.CopyWorkflow, m.SnapshotPartition
    provider_query = select(provider.id).where(provider.state.in_(_ACTIVE))
    copy_query = select(copy.id).where(copy.state.in_(_ACTIVE))
    parts = select(part.id).where(part.status.notin_(('COMPLETED', 'FAILED')))
    if snapshot_id:
        provider_query = provider_query.where(provider.snapshot_id == snapshot_id)
        if await db.scalar(text(f"SELECT EXISTS (SELECT 1 FROM snapshots s WHERE s.id = :s AND {MAIL_CARRY_HELD})"), {"s": snapshot_id}):
            return True
        copy_query = copy_query.where(copy.target_snapshot_id == snapshot_id)
        parts = parts.where(part.snapshot_id == snapshot_id)
    else:
        provider_query = provider_query.where(provider.job_id == job_id)
        copy_query = copy_query.where(copy.job_id == job_id)
        parts = parts.where(part.job_id == job_id)
    return await db.scalar(select(exists(provider_query) | exists(copy_query) | exists(parts)))


async def _roll_up(db, job, now):
    """The worker may have failed after committing the snapshot but before closing its job."""
    if job.status.value in ('COMPLETED', 'PARTIAL', 'FAILED', 'CANCELLED'):
        return True
    if job.status.value == 'CANCELLING' or await _busy(db, job_id=job.id):
        return False
    # Use committed snapshot counters, never a scan of individual items. Match the
    # reconciler's intake grace and the normal bulk finalizer's coverage rule.
    counts = (await db.execute(text("""
        SELECT count(*) FILTER (WHERE status='IN_PROGRESS') AS active,
               count(*) FILTER (WHERE status IN ('COMPLETED','PARTIAL','SKIPPED')) AS usable,
               count(*) FILTER (WHERE status <> 'COMPLETED'
                    OR extra_data->>'copy_required_failed' = 'true'
                    OR extra_data->>'skipped_concurrent' = 'true'
                    OR coalesce(extra_data->>'provider_refused', '{}') <> '{}') AS gaps,
               coalesce(sum(item_count),0) AS items, CAST(coalesce(sum(bytes_total),0) AS bigint) AS bytes,
               max(created_at) AS latest
        FROM snapshots WHERE job_id=:job"""), {'job': job.id})).one()
    if counts.active:
        return False
    gaps = bool(counts.gaps) or await db.scalar(select(
        exists(select(m.CopyWorkflow.id).where(m.CopyWorkflow.job_id == job.id,
            m.CopyWorkflow.state.in_(('FAILED', 'PARTIAL')))) |
        exists(select(m.ProviderWork.id).where(m.ProviderWork.job_id == job.id,
            m.ProviderWork.state.in_(('FAILED', 'PARTIAL')))) |
        exists(select(m.SnapshotPartition.id).where(m.SnapshotPartition.job_id == job.id,
            m.SnapshotPartition.status == 'FAILED'))))
    if job.batch_resource_ids:
        missing, uncovered = (await db.execute(text(f"""
            SELECT EXISTS (SELECT 1 FROM unnest(j.batch_resource_ids) AS r(id)
                           JOIN resources res ON res.id=r.id WHERE NOT EXISTS
                            (SELECT 1 FROM snapshots s WHERE s.job_id=j.id AND s.resource_id=r.id)),
                   {BULK_HAS_GAPS_SQL}
            FROM jobs j WHERE j.id=:job"""), {'job': job.id})).one()
        if missing and counts.latest and counts.latest > now - timedelta(minutes=10):
            return False
        gaps |= uncovered
    if not counts.usable:
        job.status = m.JobStatus.FAILED
    else:
        job.status = m.JobStatus.PARTIAL if gaps else m.JobStatus.COMPLETED
    job.completed_at = now
    job.items_processed, job.bytes_processed = counts.items, counts.bytes
    job.result = {**(job.result or {}), 'item_count': counts.items, 'bytes_total': counts.bytes,
                  'settlement_recovered': True}
    if job.status == m.JobStatus.FAILED:
        job.error_message = job.error_message or 'Backup finalization exhausted without a verified restore point'
    else:
        job.progress_pct = 100
    job.lease_owner_id = job.lease_expires_at = None
    job.lease_token += 1
    return True


async def _mailbox_carried(db, snap):
    """Is the unchanged mail of a mailbox backed up in parts in ``snap``? None: not such a mailbox, or its parts noted
    nothing for a carry (nothing of theirs is stored, or an older build ran them)."""
    from shared.mail_turn_resume import mail_read_is_over
    if (os.getenv('MAIL_CARRY_FORWARD_ENABLED') or '').strip().lower() in ('0', 'false', 'no', 'off'):
        return None
    if await db.scalar(select(m.Resource.type).where(m.Resource.id == snap.resource_id)) != m.ResourceType.USER_MAIL:
        return None
    parts = (await db.execute(select(m.SnapshotPartition.status, m.SnapshotPartition.payload).where(
        m.SnapshotPartition.snapshot_id == snap.id, m.SnapshotPartition.partition_type == 'MAIL_FOLDERS'))).all()
    noted = [(p.payload or {}).get('carry_forward') for p in parts]
    if not any(noted) or not any(p.status == 'COMPLETED' for p in parts):
        return None
    extra = snap.extra_data or {}
    if extra.get('mail_carry_forward_failed') or extra.get('copy_mail_cursor_states'):
        return False    # or carried, but copy work still holds the cursors: they would stay behind the mail
    if mail_read_is_over(snap) or (extra.get('mail_union_carry_claimed') and not extra.get('mail_carry_forward_pending')):
        return True
    # Every part read its folders from the start: the first backup, there is nothing to carry.
    return all(n and not n.get('resumed_any') and n.get('excluded_paths') is not None for n in noted)


async def _close_by_parts(db, snap):
    """Everything is stored and only the closing was cut off: the status its parts give it, as the finalizer's."""
    from shared.snapshot_reuse import inventory_totals
    parts = (await db.execute(select(m.SnapshotPartition.status, m.SnapshotPartition.failure_state).where(
        m.SnapshotPartition.snapshot_id == snap.id))).all()
    lost = any(p.status == 'FAILED' or int((p.failure_state or {}).get('files_failed') or 0) > 0 for p in parts)
    try:
        async with db.begin_nested():
            if counted := (snap.extra_data or {}).get('mail_totals'):
                snap.item_count, snap.bytes_total, snap.new_item_count, snap.bytes_added = counted
            else:
                snap.item_count, snap.bytes_total = await inventory_totals(
                    db, snap.id, ('CHAT_ATTACHMENT', 'EMAIL_ATTACHMENT', 'CHAT_HOSTED_CONTENT'))
    except DBAPIError:
        logger.warning('backup_settlement_totals_skipped snapshot_id=%s', snap.id)
    extra = snap.extra_data or {}
    snap.status = m.SnapshotStatus.PARTIAL if lost or extra.get('degraded_reason') else m.SnapshotStatus.COMPLETED
    # Claimed: a source for the next run, whose cursors are past this one's mail.
    snap.extra_data = {**extra, 'mail_union_carry_claimed': True, 'mail_carry_forward_pending': False}


async def recover(db, model, work_id, owner, generation):
    """Fence the fallback exactly like cancellation. Keep all writes in one transaction."""
    from shared.copy_workflow import release_copy_inputs

    await db.execute(text("SET LOCAL lock_timeout = '2s'"))
    await db.execute(text("SET LOCAL statement_timeout = '30s'"))
    hint = await db.get(model, work_id)
    if hint is None:
        return False
    copy = model is m.CopyWorkflow
    sid = hint.target_snapshot_id if copy else hint.snapshot_id
    job = await db.scalar(select(m.Job).options(defer(m.Job.spec)).where(m.Job.id == hint.job_id).with_for_update())
    snap = await db.get(m.Snapshot, sid, with_for_update=True)
    part = await db.get(m.SnapshotPartition, hint.partition_id, with_for_update=True) if hint.partition_id else None
    row = await db.get(model, work_id, populate_existing=True, with_for_update=True)
    clock = await db.scalar(select(func.clock_timestamp()))
    if (not row or not job or not snap or row.generation != generation or row.lease_owner_id != owner
            or not row.lease_expires_at or row.lease_expires_at <= clock
            or job.type != m.JobType.BACKUP or job.tenant_id != row.tenant_id or job.id != row.job_id
            or snap.job_id != job.id or (row.target_snapshot_id if copy else row.snapshot_id) != sid
            or snap.resource_id != row.resource_id or job.status == m.JobStatus.CANCELLING
            or (row.partition_id and (not part or part.id != row.partition_id or part.snapshot_id != sid
                or part.job_id != job.id or part.tenant_id != job.tenant_id or part.resource_id != row.resource_id))):
        return False
    resume = copy and row.state in ('WAITING', 'RESUMING')
    if not resume and not (row.parent_settle_pending and row.state in ('COMPLETED', 'PARTIAL', 'FAILED')):
        return False
    now = clock.replace(tzinfo=None)
    if copy and await db.scalar(select(exists(select(m.CopyWorkTask.id).where(
            m.CopyWorkTask.workflow_id == work_id, m.CopyWorkTask.capture_attempt == row.capture_attempt,
            m.CopyWorkTask.state.notin_(TERMINAL_TASKS))))):
        return False

    leaf = part or snap
    if job.status == m.JobStatus.CANCELLED or (resume and leaf.lease_token > row.parent_lease_token):
        # The operator or a replacement owns the outcome. Retire just this
        # obligation, never write the newer leaf or invalidate its lease.
        row.parent_settle_pending = False
        row.lease_owner_id = row.lease_expires_at = None
        if resume:
            row.state = 'CANCELLED' if job.status == m.JobStatus.CANCELLED else 'FAILED'
            row.completed_at = clock
        if copy:
            await release_copy_inputs(db, work_id)
        return True
    if resume:
        if leaf.lease_token < row.parent_lease_token:
            logger.error('copy_resume_future_fence workflow_id=%s', work_id)
            return False
        if leaf.lease_expires_at and leaf.lease_expires_at > clock and snap.status == m.SnapshotStatus.IN_PROGRESS:
            return False
        unfinished = part.status not in ('COMPLETED', 'FAILED') if part else snap.status == m.SnapshotStatus.IN_PROGRESS
        if unfinished and job.status.value not in ('CANCELLED', 'FAILED', 'COMPLETED', 'PARTIAL'):
            if part:
                part.status, part.completed_at = 'FAILED', now
                part.failure_state = {**(part.failure_state or {}), 'reason': 'copy_resume_exhausted'}
            else:
                snap.status, snap.completed_at = m.SnapshotStatus.FAILED, now
            snap.extra_data = {**(snap.extra_data or {}), 'copy_required_failed': True,
                               'degraded_reason': 'Required copy resume exhausted', 'copy_phase': 'FAILED'}
            leaf.lease_owner_id = leaf.lease_expires_at = None
        if unfinished:
            row.state = 'FAILED'
        else:
            # A crash after the leaf committed does not invalidate its copy.
            failed = await db.scalar(select(exists(select(m.CopyWorkTask.id).where(
                m.CopyWorkTask.workflow_id == work_id, m.CopyWorkTask.capture_attempt == row.capture_attempt,
                m.CopyWorkTask.state != 'COMPLETED'))))
            row.state = 'COMPLETED' if not failed and (leaf.status == 'COMPLETED' or leaf.status == 'PARTIAL' and (snap.extra_data or {}).get('archive_recoverable_open')) else 'PARTIAL'
        row.completed_at, row.parent_settle_pending = clock, True
        await db.flush()

    if snap.status == m.SnapshotStatus.IN_PROGRESS:
        if (snap.lease_expires_at and snap.lease_expires_at > clock) or await _busy(db, snapshot_id=sid):
            row.continuation = {**row.continuation, _KEY: {}}
            return False
        if not part and snap.lease_token != row.parent_lease_token:
            # A superseded provider receipt cannot adjudicate a live replacement.
            if snap.lease_token < row.parent_lease_token:
                return False
            row.parent_settle_pending = False
            row.lease_owner_id = row.lease_expires_at = None
            if copy:
                await release_copy_inputs(db, work_id)
            return True
        snap.completed_at = now
        carried = await _mailbox_carried(db, snap)
        if carried and not (snap.extra_data or {}).get('copy_required_failed'):
            await _close_by_parts(db, snap)
        else:
            # A finished partition alone cannot certify that final checks or publication succeeded.
            snap.status = m.SnapshotStatus.FAILED
            snap.extra_data = {**(snap.extra_data or {}), 'copy_required_failed': True,
                               'failure_reason': 'Snapshot finalization exhausted before publication'}
            if carried is False or snap.extra_data.get('mail_carry_forward_pending'):
                # The shards' cursors moved on and the mailbox's unchanged mail was not carried over: never COMPLETED
                # (reconciler STEP D), and the next run gives those cursors back first, however soon it starts.
                snap.extra_data = {**snap.extra_data, 'mail_carry_forward_failed': True}
        snap.lease_owner_id = snap.lease_expires_at = None
        await db.flush()
    elif (snap.status == m.SnapshotStatus.COMPLETED and not (snap.extra_data or {}).get('mail_carry_forward_failed')
            and await _mailbox_carried(db, snap) is False):
        # An older build writes the status before it carries the unchanged mail over.
        snap.status = m.SnapshotStatus.FAILED
        snap.extra_data = {**(snap.extra_data or {}), 'copy_required_failed': True, 'mail_carry_forward_failed': True,
                           'failure_reason': 'Snapshot finalization exhausted before publication'}
        await db.flush()

    if not await _roll_up(db, job, now):
        row.continuation = {**row.continuation, _KEY: {}}
        return False
    row.parent_settle_pending = False
    row.lease_owner_id = row.lease_expires_at = None
    if copy:
        await release_copy_inputs(db, work_id)
    else:
        row.last_reason = 'parent_settlement_recovered'
    await db.flush()
    logger.warning('backup_settlement_recovered work_id=%s snapshot_id=%s job_id=%s status=%s',
                   work_id, sid, job.id, job.status.value)
    return True
