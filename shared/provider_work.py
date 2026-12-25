"""Database-only provider continuation and fencing; no external I/O here."""
from __future__ import annotations
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
import json
import math
import os
import time
from uuid import UUID, uuid4
from sqlalchemy import case, exists, func, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased, defer
from shared.models import (Job, Snapshot, SnapshotPartition, Resource, SlaPolicy,
    ProviderWork, ProviderWorkUnit, ProviderWorkQueue, ProviderWorkControl)

ACTIVE = ('DRAINING', 'WAITING', 'RESUMING')
TERMINAL = ('COMPLETED', 'PARTIAL', 'FAILED', 'CANCELLED')
_CURRENT = ContextVar('provider_work_claim', default=None)
_SETTLING = ContextVar('provider_parent_settlement', default=False)
_GUARDS = False

class ProviderWorkConflict(RuntimeError):
    pass

@dataclass(frozen=True)
class ProviderClaim:
    work_id: UUID
    snapshot_id: UUID
    partition_id: UUID | None
    job_id: UUID
    owner_id: UUID | None
    generation: int
    parent_token: int
    snapshot_token: int
    job_token: int
    weight: int = 1
    settlement_attempt: int = 0


def enabled():
    return os.getenv('PROVIDER_WORK_ENABLED', 'true').lower() in ('true', '1', 'yes', 'on')


def kill_switch_warning():
    if enabled():
        return None
    return ('[PROVIDER_WORK] WARNING: PROVIDER_WORK_ENABLED=false (kill switch). Reapers no longer see live work: '
            'a backup statement longer than ~25 min (archive classify) can be swept FAILED while it runs, and a '
            'second job can back up the same resource meanwhile. Re-enable as soon as the incident allows.')


def guards_enabled():
    return _GUARDS or enabled() or _CURRENT.get() is not None or isinstance(_SETTLING.get(), ProviderClaim)


async def initialize_guards(factory):
    global _GUARDS
    from sqlalchemy.exc import SQLAlchemyError
    from shared.db_retry import _chain
    try:
        async with factory() as session:
            pending = await session.scalar(select(exists(select(ProviderWork.id).where(
                ProviderWork.state.in_(ACTIVE) | ProviderWork.parent_settle_pending))))
            control = await session.get(ProviderWorkControl, 'global')
            _GUARDS = _GUARDS or enabled() or bool(pending or (control and control.enabled))
    except SQLAlchemyError as exc:
        if enabled() or not any(getattr(e, 'sqlstate', None) == '42P01' for e in _chain(exc)):
            raise
    return guards_enabled()


@contextmanager
def work_scope(claim):
    token = _CURRENT.set(claim)
    try:
        yield claim
    finally:
        _CURRENT.reset(token)


@contextmanager
def settling_parent(claim=None):
    token = _SETTLING.set(claim or _SETTLING.get() or True)
    try:
        yield
    finally:
        _SETTLING.reset(token)


def current_claim():
    return _CURRENT.get()


def settlement_claim():
    """The receipt whose closing step this is, if one is running."""
    claim = _SETTLING.get()
    return claim if isinstance(claim, ProviderClaim) else None


def _uuid(value):
    return UUID(str(value)) if value is not None else None


def _key(*values):
    return hashlib.sha256(json.dumps(values, default=str, separators=(',', ':')).encode()).hexdigest()


def _bounded(value):
    encoded = json.dumps(value, allow_nan=False, separators=(',', ':'))
    if len(encoded.encode()) > 8192:
        raise ValueError('provider continuation must be bounded; use unit rows')
    return value


def _count_turn(row, now, *, progressed=False, stalled=False, error=None):
    """Durable no-progress accounting in the work row's continuation (LIVENESS-AUDIT L1, L10): the turn clock
    lives on one worker and begin_turn resets it on reclaim, so strikes must persist. Only a turn that ended
    by error, stall or lost lease without durable progress counts; throttle, congestion, hold, fair-checkpoint
    and busy-slot deferrals never do. Durable progress (a stored item, a unit checkpoint) clears it all."""
    continuation = dict(row.continuation or {})
    if progressed:
        for key in ('stall_strikes', 'no_progress_turns', 'first_no_progress_at'):
            continuation.pop(key, None)
    if stalled:
        continuation['stall_strikes'] = continuation.get('stall_strikes', 0) + 1
        error = error or 'turn stalled without progress'
    if error is not None and not progressed:
        continuation['no_progress_turns'] = continuation.get('no_progress_turns', 0) + 1
        continuation.setdefault('first_no_progress_at', now.isoformat())
        continuation['last_error'] = str(error)[:200]
    row.continuation = _bounded(continuation)


def _exhausted(continuation, now):
    """Why a work row must stop being retried, or None."""
    continuation = continuation or {}
    strikes = int(os.getenv('PROVIDER_TURN_STALL_STRIKES', '3'))
    if strikes > 0 and continuation.get('stall_strikes', 0) >= strikes:
        minutes = float(os.getenv('PROVIDER_TURN_STALL_S', '1800')) / 60
        return f"no progress for {minutes:.0f} min in {continuation['stall_strikes']} turns"
    # Count AND age: a shorter infrastructure outage must not fail every job it touched.
    turns, first = int(os.getenv('PROVIDER_NO_PROGRESS_TURNS', '10')), continuation.get('first_no_progress_at')
    if (turns > 0 and continuation.get('no_progress_turns', 0) >= turns and first and
            (now - datetime.fromisoformat(first)).total_seconds() >= float(os.getenv('PROVIDER_NO_PROGRESS_MIN_S', '7200'))):
        return f"{continuation['no_progress_turns']} attempts failed without progress: {continuation.get('last_error')}"
    return None


async def record_turn(session, claim, *, progressed=False, stalled=False, error=None):
    """One fenced update of the accounting of a turn that leaves its lease to lapse (an error, a turn that
    never unwinds); the reclaim then knows it was counted."""
    row, *_ = await _owned(session, claim, share_job=True)
    _count_turn(row, await session.scalar(select(func.clock_timestamp())), progressed=progressed, stalled=stalled,
                error=error)
    row.continuation = {**row.continuation, 'turn_accounted': True}
    await session.flush()


def _receipt(row, *, settlement_attempt=0):
    return ProviderClaim(row.id, row.snapshot_id, row.partition_id, row.job_id,
        row.lease_owner_id, row.generation, row.parent_lease_token,
        row.snapshot_lease_token, row.job_lease_token, row.weight, settlement_attempt)


async def _parents(session, snapshot_id, partition_id=None, *, skip_locked=False, share_job=False):
    sid = _uuid(snapshot_id)
    # Look up the ID inside the job query. Keep the separate Job -> Snapshot
    # locks and recheck the relationship after any wait for the second lock.
    parent_id = select(Snapshot.job_id).where(Snapshot.id == sid).scalar_subquery()
    # Read-only guards need no batch array, result or spec. Return scalar
    # columns so we never leave a partially loaded Job in the identity map.
    query = (select(Job.id, Job.tenant_id, Job.status, Job.priority, Job.lease_token)
             if share_job else select(Job).options(defer(Job.spec)))
    result = await session.execute(query.where(Job.id == parent_id)
        .with_for_update(skip_locked=skip_locked, read=True, key_share=True)
        .execution_options(populate_existing=True))
    job = result.one_or_none() if share_job else result.scalar_one_or_none()
    if job is None:
        raise ProviderWorkConflict('provider parent locked or removed')
    # Leaf rows are validated here; writers UPDATE afterwards (implicit NO KEY UPDATE).
    snapshot = await session.scalar(select(Snapshot).where(Snapshot.id == sid, Snapshot.job_id == job.id)
        .with_for_update(skip_locked=skip_locked, read=True, key_share=True)
        .execution_options(populate_existing=True))
    if snapshot is None:
        raise ProviderWorkConflict('provider parent locked or removed')
    partition = await session.scalar(select(SnapshotPartition).where(SnapshotPartition.id == _uuid(partition_id))
        .with_for_update(skip_locked=skip_locked, read=True, key_share=True).execution_options(populate_existing=True)) if partition_id else None
    if partition_id and (partition is None or partition.snapshot_id != sid or partition.job_id != job.id
                         or partition.tenant_id != job.tenant_id or partition.resource_id != snapshot.resource_id):
        raise ProviderWorkConflict('provider parent locked or removed')
    return job, snapshot, partition


def _active(job, snapshot, partition):
    return (job.status.value in ('RUNNING', 'QUEUED', 'PENDING', 'RETRYING') and
        snapshot.status.value == 'IN_PROGRESS' and (partition is None or partition.status in ('IN_PROGRESS', 'QUEUED')))


async def ensure_work(session, *, snapshot_id, snapshot_token, job_token, partition_id=None,
                      partition_token=None, weight=None, policy_id=None, continuation=None):
    job, snapshot, partition = await _parents(session, snapshot_id, partition_id, share_job=True)
    resource = await session.get(Resource, snapshot.resource_id)
    leaf = partition or snapshot
    if (not _active(job, snapshot, partition) or resource is None or resource.tenant_id != job.tenant_id
        or (partition and (partition.snapshot_id != snapshot.id or partition.tenant_id != job.tenant_id))
        or (partition is not None and partition_token != partition.lease_token)
        or (partition is None and (snapshot_token != snapshot.lease_token or job_token != job.lease_token))):
        raise ProviderWorkConflict('provider parent ownership changed')
    leaf_key = ('partition:' + str(partition.id)) if partition else ('snapshot:' + str(snapshot.id))
    existing = await session.scalar(select(ProviderWork).where(ProviderWork.leaf_key == leaf_key).with_for_update())
    if existing is not None:
        return _receipt(existing)
    weight = max(1, min(8, 6 - int(job.priority or 5))) if weight is None else weight
    if type(weight) is not int or weight <= 0:
        raise ValueError('provider policy needs a positive weight')
    message = (continuation or {}).get('message') or {}
    effective_policy = message.get('slaPolicyId') or message.get('sla_policy_id') or (message.get('spec') or {}).get('sla_policy_id')
    policy_id = _uuid(policy_id or effective_policy or resource.sla_policy_id)
    if policy_id:
        policy = await session.get(SlaPolicy, policy_id)
        if policy is None or policy.tenant_id != resource.tenant_id:
            raise ProviderWorkConflict('provider SLA tenant mismatch')
    tenant_key = _key('tenant', resource.tenant_id)
    # Effective weight is immutable, including the no-policy priority fallback.
    policy_key = _key('policy', tenant_key, policy_id, weight)
    # One clock per resource, not per job: rows stay bounded by resources, not by run history.
    resource_key = _key('resource', policy_key, resource.id)
    for key, scope, parent, share in ((tenant_key, 'TENANT', None, 1),
            (policy_key, 'POLICY', tenant_key, weight), (resource_key, 'RESOURCE', policy_key, 1)):
        floor = await session.scalar(select(func.coalesce(func.max(ProviderWorkQueue.virtual_finish), 0))
            .where(ProviderWorkQueue.parent_key == parent))  # == None renders IS NULL; both use the index
        column = {'TENANT': ProviderWork.tenant_queue_key, 'POLICY': ProviderWork.policy_queue_key,
            'RESOURCE': ProviderWork.resource_queue_key}[scope]
        idle = ~exists(select(ProviderWork.id).where(column == key,
            (ProviderWork.state.in_(('DRAINING', 'RESUMING')) | ((ProviderWork.state == 'WAITING')
                & (ProviderWork.next_eligible_at <= func.clock_timestamp())
                & (func.coalesce(ProviderWork.continuation['queue_was_cooling'].as_string(), 'false') != 'true')))))
        statement = insert(ProviderWorkQueue).values(key=key, scope=scope, parent_key=parent,
            tenant_id=resource.tenant_id, weight=share, virtual_finish=float(floor))
        await session.execute(statement.on_conflict_do_update(index_elements=['key'],
            set_={'virtual_finish': func.greatest(ProviderWorkQueue.virtual_finish, float(floor))}, where=idle))
    await session.execute(insert(ProviderWorkControl).values(id='global', enabled=True).on_conflict_do_nothing())
    row = ProviderWork(id=uuid4(), leaf_key=leaf_key, tenant_id=resource.tenant_id,
        resource_id=resource.id, job_id=job.id, snapshot_id=snapshot.id,
        partition_id=partition.id if partition else None, sla_policy_id=policy_id, weight=weight,
        tenant_queue_key=tenant_key, policy_queue_key=policy_key, resource_queue_key=resource_key,
        parent_lease_token=leaf.lease_token, snapshot_lease_token=snapshot.lease_token,
        job_lease_token=job.lease_token, continuation=_bounded(continuation or {}), state='WAITING')
    session.add(row)
    # The durable row is the outbox. No broker receipt is required for recovery.
    leaf.lease_owner_id = None
    leaf.lease_expires_at = None
    await session.flush()
    return _receipt(row)


async def _lock_budget(session, *, suspension=False):
    # Keep a stricter PostgreSQL limit. A suspension has stopped renewing and
    # must still be able to roll back before its claim expires.
    ms = max(0, int(float(os.getenv('PROVIDER_OWNED_LOCK_TIMEOUT_S') or 120) * 1000))
    if suspension:
        ms = min(ms or 5000, 5000)
    return await session.scalar(text("""
        SELECT current_setting('lock_timeout'), set_config('lock_timeout', CASE
            WHEN current_setting('lock_timeout')::interval > interval '0'
             AND (:ms = 0 OR current_setting('lock_timeout')::interval < :ms * interval '1 millisecond')
            THEN current_setting('lock_timeout') ELSE CAST(:ms AS text) END, true)
        """), {'ms': ms})


async def _owned(session, claim, *, allow_terminal=False, share_job=True):
    # A row lock held by a stuck transaction fails this call instead of parking the turn.
    # Default = the provider lease: a longer wait always ends in ProviderWorkConflict anyway,
    # so a slow holder (archive classify holds the snapshot FOR UPDATE) costs no more than today.
    prior_lock_timeout = await _lock_budget(session)
    job, snapshot, partition = await _parents(session, claim.snapshot_id, claim.partition_id, share_job=share_job)
    row = await session.scalar(select(ProviderWork).where(ProviderWork.id == claim.work_id).with_for_update()
        .execution_options(populate_existing=True))
    # The lease clock must be sampled AFTER the work row lock is acquired.
    now = await session.scalar(text("SELECT clock_timestamp(), set_config('lock_timeout', :prior, true)"),
                               {'prior': prior_lock_timeout})
    leaf = partition or snapshot
    if (row is None or row.state not in ('DRAINING', 'RESUMING') or row.generation != claim.generation
        or row.job_id != job.id or row.job_id != claim.job_id or row.snapshot_id != snapshot.id
        or row.partition_id != claim.partition_id or row.tenant_id != job.tenant_id
        or row.resource_id != snapshot.resource_id
        or row.lease_owner_id != claim.owner_id or row.lease_expires_at is None or row.lease_expires_at <= now
        or (not _active(job, snapshot, partition) and not (allow_terminal and job.status.value != 'CANCELLED'
            and (leaf.status.value if hasattr(leaf.status, 'value') else leaf.status) in ('COMPLETED', 'PARTIAL', 'FAILED')))
        or leaf.lease_token != claim.parent_token
        or leaf.lease_owner_id != claim.owner_id
        or (partition is None and (snapshot.lease_token != claim.snapshot_token or job.lease_token != claim.job_token))):
        raise ProviderWorkConflict('provider work ownership changed')
    return row, job, snapshot, partition


async def claim_due_work(session, *, owner_id, lease_seconds=120):
    if lease_seconds <= 0:
        raise ValueError('provider lease must be positive')
    owner_id = _uuid(owner_id)
    # The cluster-wide control lock covers only capacity, the fair choice and a committed
    # reservation (it counts as running at once); validation runs in the caller's transaction.
    for _ in range(64):
        async with AsyncSession(session.bind, expire_on_commit=False) as reserving:
            async with reserving.begin():
                reserved = await _reserve_due_work(reserving, owner_id=owner_id, lease_seconds=lease_seconds)
        if reserved is not _RESORT:
            break
    else:
        return None
    if reserved is None:
        return None
    # ponytail: if this transaction aborts, the reservation holds its slot until the lease
    # expires (lease_seconds), like a worker that crashed right after claiming.
    return await _admit_reserved(session, reserved, owner_id=owner_id)


# A cooled queue was re-floored and committed; choose again in a fresh transaction.
_RESORT = object()


@dataclass(frozen=True)
class _Reservation:
    work_id: UUID
    snapshot_id: UUID
    partition_id: UUID | None
    generation: int
    prior: tuple


async def _charge(session, row, amount):
    keys = (row.tenant_queue_key, row.policy_queue_key, row.resource_queue_key)
    # Match ensure_work's tenant -> policy -> resource lock order before charging.
    await session.execute(select(ProviderWorkQueue.key).where(ProviderWorkQueue.key.in_(keys))
        .order_by(case({key: index for index, key in enumerate(keys)}, value=ProviderWorkQueue.key))
        .with_for_update())
    await session.execute(update(ProviderWorkQueue).where(ProviderWorkQueue.key.in_(keys))
        .values(virtual_finish=ProviderWorkQueue.virtual_finish + amount / ProviderWorkQueue.weight))


async def _reserve_due_work(session, *, owner_id, lease_seconds):
    control_query = (select(ProviderWorkControl).where(ProviderWorkControl.id == 'global')
        .with_for_update(skip_locked=True))
    control = await session.scalar(control_query)
    if control is None:
        await session.execute(insert(ProviderWorkControl).values(id='global', enabled=enabled()).on_conflict_do_nothing())
        control = await session.scalar(control_query)
    if control is None or not control.enabled:
        return None
    now = await session.scalar(select(func.clock_timestamp()))
    running = (ProviderWork.state.in_(('DRAINING', 'RESUMING')) & (ProviderWork.lease_expires_at > now))
    if (await session.scalar(select(func.count()).select_from(ProviderWork).where(running))) >= control.total_capacity:
        return None
    tq, pq, rq = (aliased(ProviderWorkQueue) for _ in range(3))
    due = (((ProviderWork.state == 'WAITING') & (ProviderWork.next_eligible_at <= now)) |
        (ProviderWork.state.in_(('DRAINING', 'RESUMING')) & (ProviderWork.lease_expires_at <= now)))
    skipped = []
    for _ in range(64):
        row = await session.scalar(select(ProviderWork).join(tq, tq.key == ProviderWork.tenant_queue_key)
            .join(pq, pq.key == ProviderWork.policy_queue_key).join(rq, rq.key == ProviderWork.resource_queue_key)
            .where(due, ProviderWork.protocol_version == control.epoch, ProviderWork.id.notin_(skipped),
                ProviderWork.tenant_id.notin_(select(ProviderWork.tenant_id).where(running)
                    .group_by(ProviderWork.tenant_id).having(func.count() >= control.tenant_capacity)))
            .order_by(tq.virtual_finish, pq.virtual_finish, rq.virtual_finish, ProviderWork.queue_entered_at, ProviderWork.id)
            .limit(1).with_for_update(of=ProviderWork, skip_locked=True).execution_options(populate_existing=True))
        if row is None:
            return None
        # Skip a leaf whose parents are busy without waiting under the control lock.
        probe = select(Job.id).join(Snapshot, Snapshot.job_id == Job.id).where(Snapshot.id == row.snapshot_id)
        if row.partition_id:
            probe = probe.join(SnapshotPartition, SnapshotPartition.snapshot_id == Snapshot.id).where(
                SnapshotPartition.id == row.partition_id)
        if await session.scalar(probe.with_for_update(skip_locked=True, read=True, key_share=True)) is None:
            skipped.append(row.id)
            continue
        if (row.continuation or {}).get('queue_was_cooling'):
            for key, column in ((row.tenant_queue_key, ProviderWork.tenant_queue_key),
                    (row.policy_queue_key, ProviderWork.policy_queue_key),
                    (row.resource_queue_key, ProviderWork.resource_queue_key)):
                ready_peer = await session.scalar(select(exists(select(ProviderWork.id).where(
                    ProviderWork.id != row.id, column == key,
                    ProviderWork.state.in_(('DRAINING', 'RESUMING')) | ((ProviderWork.state == 'WAITING')
                        & (ProviderWork.next_eligible_at <= now)
                        & (func.coalesce(ProviderWork.continuation['queue_was_cooling'].as_string(), 'false') != 'true'))))))
                if not ready_peer:
                    queue = await session.get(ProviderWorkQueue, key)
                    floor = await session.scalar(select(func.max(ProviderWorkQueue.virtual_finish))
                        .where(ProviderWorkQueue.parent_key == queue.parent_key))
                    queue.virtual_finish = max(queue.virtual_finish, floor or 0)
            row.continuation = {**row.continuation, 'queue_was_cooling': False}
            await session.flush()
            # Re-sort after changing service clocks, in a new transaction: charging the next pick
            # here would lock its tenant queue while holding this resource queue, the reverse of
            # ensure_work's tenant -> policy -> resource order (rehearsal deadlock 2026-12-03).
            return _RESORT
        prior = (row.state, row.lease_owner_id, row.lease_expires_at)
        row.state, row.lease_owner_id = 'RESUMING', owner_id
        row.lease_expires_at = now + timedelta(seconds=lease_seconds)
        row.generation += 1
        await _charge(session, row, 1.0)
        await session.flush()
        return _Reservation(row.id, row.snapshot_id, row.partition_id, row.generation, prior)
    return None


async def _admit_reserved(session, reserved, *, owner_id):
    async def reservation(release):
        row = await session.scalar(select(ProviderWork).where(ProviderWork.id == reserved.work_id)
            .with_for_update().execution_options(populate_existing=True))
        if (row is None or row.state != 'RESUMING' or row.generation != reserved.generation
                or row.lease_owner_id != owner_id):
            return None  # cancelled or re-reserved meanwhile; that writer owns the row now
        if release:
            # A turn that never ran: put the row back as it was and refund its fair charge.
            row.state, row.lease_owner_id, row.lease_expires_at = reserved.prior
            await _charge(session, row, -1.0)
        return row
    try:
        job, snapshot, partition = await _parents(session, reserved.snapshot_id, reserved.partition_id,
            skip_locked=True, share_job=True)
    except ProviderWorkConflict:
        await reservation(release=True)
        return None
    row = await reservation(release=False)
    if row is None:
        return None
    if not _active(job, snapshot, partition):
        await reservation(release=True)
        leaf_status = partition.status if partition else snapshot.status.value
        terminal = leaf_status in ('COMPLETED', 'PARTIAL', 'FAILED')
        unresolved = await session.scalar(select(exists(select(ProviderWorkUnit.id).where(
            ProviderWorkUnit.work_id == row.id, ProviderWorkUnit.state != 'COMPLETED'))))
        row.state = (('PARTIAL' if leaf_status == 'COMPLETED' and unresolved else leaf_status)
            if terminal and job.status.value != 'CANCELLED' else 'CANCELLED')
        row.parent_settle_pending = terminal and row.state != 'CANCELLED'
        row.completed_at = await session.scalar(select(func.clock_timestamp()))
        await session.execute(update(ProviderWorkUnit).where(ProviderWorkUnit.work_id == row.id,
            ProviderWorkUnit.state.in_(('PENDING', 'RUNNING'))).values(state='FAILED'))
        row.generation += 1
        return None
    leaf = partition or snapshot
    if (leaf.lease_token != row.parent_lease_token or (partition is None and
        (snapshot.lease_token != row.snapshot_lease_token or job.lease_token != row.job_lease_token))):
        await reservation(release=True)
        row.state, row.last_reason, row.parent_settle_pending = 'FAILED', 'parent_generation_changed', False
        row.completed_at = await session.scalar(select(func.clock_timestamp()))
        row.generation += 1
        row.lease_owner_id = row.lease_expires_at = None
        return None
    # A copy continuation owns its distinct drain until its receipts settle.
    from shared.models import CopyWorkflow
    copy = await session.scalar(select(CopyWorkflow).where(CopyWorkflow.target_snapshot_id == snapshot.id,
        CopyWorkflow.partition_id.is_not_distinct_from(row.partition_id), CopyWorkflow.state.in_(ACTIVE)).with_for_update())
    if copy is not None and copy.state != 'DRAINING':
        await reservation(release=True)
        return None
    from shared.models import ChatCaptureAttempt, SnapshotChatInventory
    from shared.chat_catalogue import RESUMABLE, drop_attempt_links, resume_enabled
    # Expired provider ownership fences the capture even while its longer
    # local keeper lease remains live. Only exact unpublished links move.
    while True:
        old_attempts = (await session.scalars(select(ChatCaptureAttempt).where(
            ChatCaptureAttempt.snapshot_id == snapshot.id,
            ChatCaptureAttempt.partition_id.is_not_distinct_from(row.partition_id),
            (ChatCaptureAttempt.partition_lease_token if partition else ChatCaptureAttempt.snapshot_lease_token) == leaf.lease_token,
            ChatCaptureAttempt.state.in_(('CREATED','ENUMERATING','CONTENT_PENDING','VERIFYING','READY')),
            ~exists(select(SnapshotChatInventory.chat_id).where(
                SnapshotChatInventory.snapshot_id == snapshot.id,
                SnapshotChatInventory.chat_id == ChatCaptureAttempt.chat_id)))
            .order_by(ChatCaptureAttempt.id).limit(128).with_for_update())).all()
        if not old_attempts:
            break
        for attempt in old_attempts:
            if resume_enabled():
                # Its staged rows carry over: the chat's next capture resumes it (O(1) in this claim).
                attempt.state, attempt.failure_reason = 'SUPERSEDED', RESUMABLE
                continue
            await drop_attempt_links(session, snapshot.id, attempt.staged_inventory_id)
            attempt.state, attempt.failure_reason = 'SUPERSEDED', 'provider_owner_expired'
        await session.flush()
    leaf.lease_token += 1
    leaf.lease_owner_id, leaf.lease_expires_at = owner_id, row.lease_expires_at
    if partition:
        partition.status = 'IN_PROGRESS'
    snapshot.extra_data = {**(snapshot.extra_data or {}), 'provider_phase': 'RUNNING', 'provider_next_eligible_at': None}
    row.parent_lease_token, row.snapshot_lease_token, row.job_lease_token = leaf.lease_token, snapshot.lease_token, job.lease_token
    if copy is not None:
        copy.parent_lease_token, copy.snapshot_lease_token, copy.job_lease_token = row.parent_lease_token, row.snapshot_lease_token, row.job_lease_token
    now = await session.scalar(select(func.clock_timestamp()))
    continuation = dict(row.continuation or {})
    accounted = continuation.pop('turn_accounted', False)
    if accounted or reserved.prior[0] in ('DRAINING', 'RESUMING'):
        row.continuation = continuation
        if not accounted:   # its turn never wrote an end: the worker crashed, was OOM-killed or lost the DB
            _count_turn(row, now, error='lease expired: the worker running the turn was lost')
    await session.flush()
    exhausted = _exhausted(row.continuation, now)
    if exhausted:
        # The one decision point for every way a turn ends without progress (stall, zombie, error, crash):
        # settle the leaf with the reason instead of running the work again.
        await fail_exhausted_work(session, _receipt(row), reason=exhausted)
        return None
    return _receipt(row)


async def renew_work(session, claim, *, lease_seconds=120):
    row, _, snapshot, partition = await _owned(session, claim, allow_terminal=True, share_job=True)
    expiry = await session.scalar(select(func.clock_timestamp())) + timedelta(seconds=lease_seconds)
    row.lease_expires_at = expiry
    # Never wait for the parent row while holding this work row. Writers take the two in both orders:
    # waiting deadlocked against one that wrote the snapshot first (Railway 2026-11-05 07:23:27), and
    # taking the snapshot first deadlocked 7 times against counter flushes that lock the work row
    # first (11:15-11:33). A busy parent keeps its lease to the next renewal.
    # ponytail: 4 consecutive busy renewals (30 s cadence, 120 s lease) would let the parent lease lapse.
    leaf = partition or snapshot
    model = SnapshotPartition if partition is not None else Snapshot
    if await session.scalar(select(model.id).where(model.id == leaf.id)
            .with_for_update(skip_locked=True, key_share=True)) is not None:
        leaf.lease_expires_at = expiry
    return claim


async def record_unit_checkpoint(session, claim, *, unit_key, kind, state='PENDING', checkpoint=None,
        receipt_id=None, source_version=None, attempts=0, waited_s=0, reconciliations=0, deadline_at=None,
        extend=False, report_change=False):
    """extend: durable progress (a chat resume cursor moved, a chat finished). The unit's and the
    work's planning deadlines then count PROVIDER_UNIT_MAX_AGE_S from now, never past
    PROVIDER_UNIT_MAX_TOTAL_S after the unit was created; a 200x chat needs more than 7 days."""
    # Checkpoints do not mutate the shared job; siblings can validate it together.
    await _owned(session, claim, allow_terminal=state in ('COMPLETED', 'FAILED'), share_job=True)
    if (not unit_key or len(unit_key) > 128 or state not in ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED')
        or type(attempts) is not int or attempts < 0 or not math.isfinite(waited_s) or waited_s < 0
        or type(reconciliations) is not int or reconciliations < 0):
        raise ValueError('invalid provider unit checkpoint')
    now = await session.scalar(select(func.clock_timestamp()))
    row = await session.scalar(select(ProviderWorkUnit).where(ProviderWorkUnit.work_id == claim.work_id,
        ProviderWorkUnit.unit_key == unit_key).with_for_update())
    if row is None:
        row = ProviderWorkUnit(id=uuid4(), work_id=claim.work_id, unit_key=unit_key, kind=kind,
            source_version=source_version, attempts=0, waited_s=0, reconciliations=0,
            deadline_at=deadline_at or now + timedelta(seconds=float(os.getenv('PROVIDER_UNIT_MAX_AGE_S', '604800'))))
        session.add(row)
    elif row.kind != kind or row.source_version != source_version:
        raise ProviderWorkConflict('provider unit identity changed')
    # Compare under the unit lock. Replaying a completed child or the same
    # cursor must not erase a parent's strikes or extend a stuck turn's budget.
    changed = ((row.state != 'COMPLETED' and (
        state == 'COMPLETED' or (checkpoint is not None and checkpoint != (row.checkpoint or {}))))
        or (receipt_id is not None and row.receipt_id != receipt_id
            and (row.state != 'COMPLETED' or state == 'COMPLETED')))
    explicit_extension = not report_change and checkpoint is None and receipt_id is None and state == 'PENDING'
    if extend and (changed or explicit_extension):
        # Planning is COMPLETED at every turn end, so it moves by a direct UPDATE whatever its state.
        idle, total = (float(os.getenv(name, default)) for name, default in
                       (('PROVIDER_UNIT_MAX_AGE_S', '604800'), ('PROVIDER_UNIT_MAX_TOTAL_S', '2592000')))
        await session.flush()
        await session.execute(update(ProviderWorkUnit).where(ProviderWorkUnit.work_id == claim.work_id,
            ProviderWorkUnit.unit_key.in_({unit_key, 'planning'})).values(deadline_at=func.greatest(
                ProviderWorkUnit.deadline_at, func.least(now + timedelta(seconds=idle),
                    ProviderWorkUnit.created_at + timedelta(seconds=total)))).execution_options(synchronize_session=False))
        await session.refresh(row, ['deadline_at'])
    if row.state == 'COMPLETED':
        if state == 'COMPLETED' and receipt_id is not None and row.receipt_id != receipt_id:
            # A chat done without an inventory ('None': refused or hosted elsewhere) may gain its first
            # one later in the run (export fallback, incl. units left by 5b00dad); that is no change.
            if row.receipt_id not in (None, 'None'):
                raise ProviderWorkConflict('provider receipt changed')
            row.receipt_id = receipt_id
            await session.flush()
        return (row, changed) if report_change else row
    row.state = state
    row.attempts += attempts
    row.waited_s += waited_s
    row.reconciliations += reconciliations
    if checkpoint is not None:
        row.checkpoint = _bounded(checkpoint)
    if receipt_id is not None:
        row.receipt_id = receipt_id
    await session.flush()
    return (row, changed) if report_change else row


async def suspend_current_work(session, claim, *, next_eligible_at, reason, continuation=None,
                               progressed=False, stalled=False, error=None):
    # Lost commit acknowledgement re-reads the deterministic suspension receipt.
    hint = await session.get(ProviderWork, claim.work_id)
    if hint and hint.state == 'WAITING' and hint.suspension_generation == claim.generation:
        return _receipt(hint)
    prior = await _lock_budget(session, suspension=True)
    row, parent, snapshot, partition = await _owned(session, claim)
    leaf = partition or snapshot
    # One shared job can have thousands of in-flight resources. Its UI hint
    # is best effort. Never wait for, or overwrite, a sibling's result.
    job = await session.scalar(select(Job).options(defer(Job.spec)).where(Job.id == parent.id)
        .with_for_update(key_share=True, skip_locked=True).execution_options(populate_existing=True))
    now = await session.scalar(select(func.clock_timestamp()))
    await session.execute(update(ProviderWorkUnit).where(ProviderWorkUnit.work_id == row.id,
        ProviderWorkUnit.state.in_(('PENDING', 'RUNNING'))).values(
            state='PENDING', next_eligible_at=next_eligible_at,
            waited_s=ProviderWorkUnit.waited_s + max(0, (next_eligible_at - now).total_seconds())))
    # Dirty the parents and work only after the unit UPDATE. Otherwise its ORM
    # autoflush writes the strike first. A second UPDATE of the same row in
    # this transaction rechecks unchanged foreign keys and can park the
    # watchdog behind the very resource lock it just cancelled.
    if job is not None:
        job.result = {**(job.result or {}), 'provider_phase': 'WAITING', 'provider_next_eligible_at': next_eligible_at.isoformat()}
    snapshot.extra_data = {**(snapshot.extra_data or {}), 'provider_phase': 'WAITING', 'provider_next_eligible_at': next_eligible_at.isoformat()}
    if progressed or stalled or error is not None:
        _count_turn(row, now, progressed=progressed, stalled=stalled, error=error)
    row.state, row.next_eligible_at = 'WAITING', next_eligible_at
    row.suspension_generation = claim.generation
    row.last_reason = str(reason)[:80]
    row.generation += 1
    if continuation is not None:
        row.continuation = _bounded(continuation)
    if next_eligible_at > now + timedelta(milliseconds=10):
        row.continuation = {**(row.continuation or {}), 'queue_was_cooling': True}
    leaf.lease_token += 1
    row.parent_lease_token = leaf.lease_token
    row.snapshot_lease_token = snapshot.lease_token
    row.lease_owner_id = leaf.lease_owner_id = None
    row.lease_expires_at = leaf.lease_expires_at = None
    await session.flush()
    await session.execute(text("SELECT set_config('lock_timeout', :prior, true)"), {'prior': prior})
    return _receipt(row)


async def finish_work(session, claim, *, state='COMPLETED', handler_returned=False):
    """``handler_returned``: the turn's handler returned normally (ProviderWorkRunner), so its leaf must be
    terminal by now unless another owner settles it: the shards of a partitioned snapshot
    (_finalize_partitioned_snapshot) or an active copy workflow. The copy hand-off itself finishes the row
    before the runner gets here."""
    from shared.provider_runtime import check_provider_turn
    check_provider_turn()
    row, _, snapshot, partition = await _owned(session, claim, allow_terminal=True)
    if state not in ('COMPLETED', 'PARTIAL', 'FAILED'):
        raise ValueError('invalid provider completion')
    # The work row is locked. Read both unit outcomes from one database snapshot.
    units = select(ProviderWorkUnit.id).where(ProviderWorkUnit.work_id == row.id)
    pending, failed, completed_at = (await session.execute(select(
        units.where(ProviderWorkUnit.state.in_(('PENDING', 'RUNNING'))).exists(),
        units.where(ProviderWorkUnit.state.in_(('FAILED', 'CANCELLED'))).exists(),
        func.clock_timestamp()))).one()
    if pending:
        raise ProviderWorkConflict('provider work still has pending units')
    leaf_status = partition.status if partition else snapshot.status.value
    if handler_returned and leaf_status in ('IN_PROGRESS', 'QUEUED') and not (
            (partition is None and (snapshot.extra_data or {}).get('partitioned'))
            or await _copy_owns_leaf(session, row)):
        # LIVENESS-AUDIT L7: settled COMPLETED with the leaf still running, its settlement failed every 30 s
        # forever and parent_settle_pending hid the row from every reaper.
        return await fail_exhausted_work(session, claim, reason='handler_returned_nonterminal')
    if state == 'COMPLETED':
        if leaf_status == 'FAILED':
            state = 'FAILED'
        elif failed or leaf_status == 'PARTIAL':
            state = 'PARTIAL'
    row.state, row.parent_settle_pending = state, True
    row.completed_at = completed_at
    row.lease_owner_id, row.lease_expires_at = None, None
    await session.flush()


async def _copy_owns_leaf(session, row):
    from shared.models import CopyWorkflow
    return bool(await session.scalar(select(exists(select(CopyWorkflow.id).where(
        CopyWorkflow.target_snapshot_id == row.snapshot_id,
        CopyWorkflow.partition_id.is_not_distinct_from(row.partition_id), CopyWorkflow.state.in_(ACTIVE))))))


async def fail_exhausted_work(session, claim, *, reason=None):
    """Settle a spent original budget once, retaining already durable content. ``reason``: why the work
    stops (shown as the snapshot's degraded reason); default the spent planning budget."""
    from shared.models import CopyWorkflow, SnapshotStatus
    # Copy cancellation below also writes Job.result; do not upgrade a shared lock.
    row, _, snapshot, partition = await _owned(session, claim, allow_terminal=True, share_job=False)
    await session.execute(update(ProviderWorkUnit).where(ProviderWorkUnit.work_id == row.id,
        ProviderWorkUnit.state.in_(('PENDING', 'RUNNING'))).values(state='FAILED'))
    # A never-sealed copy drain cannot outlive its failed source capture.
    from shared.copy_workflow import cancel_copy_work
    copies = (await session.scalars(select(CopyWorkflow.id).where(
        CopyWorkflow.target_snapshot_id == snapshot.id,
        CopyWorkflow.partition_id.is_not_distinct_from(row.partition_id),
        CopyWorkflow.state.in_(ACTIVE)))).all()
    for copy_id in copies:
        await cancel_copy_work(session, workflow_id=copy_id, reason='provider_budget_exhausted', terminal_state='FAILED')
    from shared.chat_catalogue import drop_unresumed_captures
    await drop_unresumed_captures(session, snapshot.id, row.partition_id)
    snapshot.extra_data = {**(snapshot.extra_data or {}), 'degraded_reason':
        reason or (snapshot.extra_data or {}).get('degraded_reason') or 'provider retry budget exhausted',
        'provider_phase': 'INCOMPLETE'}
    now = await session.scalar(select(func.clock_timestamp()))
    if partition:
        partition.status = 'FAILED'
        partition.failure_state = {**(partition.failure_state or {}), 'reason': 'provider_budget_exhausted'}
        partition.completed_at = now.replace(tzinfo=None)
    elif snapshot.status.value == 'IN_PROGRESS':
        from shared.database import RECOVERY_INVENTORY_TOTALS
        count, size = (await session.execute(text(RECOVERY_INVENTORY_TOTALS), {'sid': snapshot.id})).one()
        snapshot.item_count, snapshot.bytes_total = count, size
        snapshot.status = SnapshotStatus.PARTIAL if count else SnapshotStatus.FAILED
        # The run never reached its carry-forward/seal: its rows are a delta, never a prior
        # (G check, CHAT/MAIL carry and the mail reuse all skip this flag).
        snapshot.extra_data = {**snapshot.extra_data, 'copy_required_failed': True}
        snapshot.completed_at = now.replace(tzinfo=None)
    await session.flush()
    await finish_work(session, claim, state='FAILED')
    row.last_reason = (reason or 'provider_budget_exhausted')[:80]


async def claim_parent_settlement(session, *, owner_id, work_id=None, lease_seconds=120):
    """Claim one terminal receipt without consuming provider execution capacity."""
    if lease_seconds <= 0:
        raise ValueError('provider settlement lease must be positive')
    now = func.clock_timestamp()
    # A live shard still owns the snapshot. Reclaiming its coordinator (or
    # each finished sibling) every 30 seconds cannot finish it. Keep the
    # receipt pending so an expired lease or the last shard reopens settlement.
    sibling = aliased(ProviderWork)
    live_shard = exists(select(sibling.id).where(
        sibling.snapshot_id == ProviderWork.snapshot_id, sibling.partition_id.is_not(None),
        sibling.state.in_(('DRAINING', 'RESUMING')), sibling.lease_expires_at > now))
    query = select(ProviderWork).where(ProviderWork.parent_settle_pending, ~live_shard,
        ProviderWork.state.in_(('COMPLETED', 'PARTIAL', 'FAILED')),
        ProviderWork.next_eligible_at <= now,
        ProviderWork.lease_expires_at.is_(None) | (ProviderWork.lease_expires_at <= now))
    if work_id is not None:
        query = query.where(ProviderWork.id == _uuid(work_id))
    row = await session.scalar(query.order_by(ProviderWork.created_at, ProviderWork.id)
        .limit(1).with_for_update(skip_locked=True).execution_options(populate_existing=True))
    if row is None:
        return None
    row.generation += 1
    row.lease_owner_id = _uuid(owner_id)
    row.lease_expires_at = await session.scalar(select(func.clock_timestamp())) + timedelta(seconds=lease_seconds)
    from shared.backup_settlement import reserve_attempt
    attempt = await reserve_attempt(session, row, 'parent')
    await session.flush()
    return _receipt(row, settlement_attempt=attempt)


def _claim_matches(claim):
    return (ProviderWork.id == claim.work_id, ProviderWork.job_id == claim.job_id,
            ProviderWork.snapshot_id == claim.snapshot_id, ProviderWork.partition_id == claim.partition_id,
            ProviderWork.generation == claim.generation, ProviderWork.lease_owner_id == claim.owner_id)


async def release_parent_settlement(session, claim, *, retry_seconds=30):
    """Only the current settler can release its lease and defer an unfinished receipt."""
    if retry_seconds < 0:
        raise ValueError('provider settlement retry must be nonnegative')
    # Cancellation/replacement may already own this receipt. Do not park the
    # settlement runner in its finally block. An unreturned lease will expire.
    owned = select(ProviderWork.id).where(*_claim_matches(claim),
        ProviderWork.state.in_(('COMPLETED', 'PARTIAL', 'FAILED')),
        ProviderWork.lease_expires_at > func.clock_timestamp()).with_for_update(skip_locked=True)
    result = await session.execute(update(ProviderWork).where(ProviderWork.id == owned.scalar_subquery())
        .values(lease_owner_id=None, lease_expires_at=None,
            next_eligible_at=func.clock_timestamp() + timedelta(seconds=retry_seconds))
        .execution_options(synchronize_session=False))
    return result.rowcount == 1


async def renew_parent_settlement(session, claim, *, lease_seconds=120):
    """A closing step that makes progress keeps its claim. False: somebody else has it."""
    now = func.clock_timestamp()
    result = await session.execute(update(ProviderWork).where(*_claim_matches(claim), ProviderWork.parent_settle_pending,
        ProviderWork.lease_expires_at > now).values(lease_expires_at=now + timedelta(seconds=lease_seconds))
        .execution_options(synchronize_session=False))
    return result.rowcount == 1


async def finish_parent_settlement(session, work_id):
    hint = await session.get(ProviderWork, _uuid(work_id))
    if hint is None:
        return False
    job, snapshot, _ = await _parents(session, hint.snapshot_id, hint.partition_id)
    row = await session.scalar(select(ProviderWork).where(ProviderWork.id == hint.id).with_for_update()
        .execution_options(populate_existing=True))
    if (row is None or row.snapshot_id != snapshot.id or row.job_id != job.id
            or row.tenant_id != job.tenant_id or row.resource_id != snapshot.resource_id):
        raise ProviderWorkConflict('provider settlement parent changed')
    settlement = _SETTLING.get()
    if isinstance(settlement, ProviderClaim):
        now = await session.scalar(select(func.clock_timestamp()))
        if (row.id != settlement.work_id or row.generation != settlement.generation
            or row.job_id != settlement.job_id or row.snapshot_id != settlement.snapshot_id
            or row.partition_id != settlement.partition_id
            or row.lease_owner_id != settlement.owner_id or row.lease_expires_at is None
            or row.lease_expires_at <= now or not row.parent_settle_pending or row.state == 'CANCELLED'):
            raise ProviderWorkConflict('provider settlement ownership changed')
    if row.state not in TERMINAL:
        raise ProviderWorkConflict('provider work has not finished')
    # A bulk member is settled once its snapshot is: the member that finishes last flips the
    # job (reconciler STEP C is the backstop). Retrying every 30 s until the job ended cost
    # ~33 finalizer queries/s with 999 of 1000 members done (L13).
    if (snapshot.status.value not in ('COMPLETED', 'PARTIAL', 'FAILED', 'CANCELLED', 'SKIPPED')
            or (job.status.value not in ('COMPLETED', 'PARTIAL', 'FAILED', 'CANCELLED')
                and not job.batch_resource_ids)):
        return False
    row.parent_settle_pending = False
    row.lease_owner_id = row.lease_expires_at = None
    return True


def _guard_claim():
    settlement = _SETTLING.get()
    if isinstance(settlement, ProviderClaim):
        return settlement
    from shared.provider_runtime import current_execution
    execution = current_execution()
    return None if execution and execution.deferred else _CURRENT.get()


def pending_provider_sql(snapshot_expr=None, partition_expr=None, job_expr=None):
    if not guards_enabled():
        return 'TRUE'
    conditions = []
    for column, value in (('snapshot_id', snapshot_expr), ('partition_id', partition_expr), ('job_id', job_expr)):
        if value is not None:
            conditions.append('pw.' + column + '=' + value)
    if not conditions:
        raise ValueError('provider guard needs parent scope')
    active = "pw.state IN ('DRAINING','WAITING','RESUMING')"
    if not _SETTLING.get():
        active = '(' + active + ' OR pw.parent_settle_pending)'
    own = _guard_claim()
    exclusion = f" AND pw.id <> '{_uuid(own.work_id)}'::uuid" if own else ''
    predicate = 'NOT EXISTS (SELECT 1 FROM provider_work pw WHERE ' + active + ' AND ' + ' AND '.join(conditions) + exclusion + ')'
    if own:
        state = "ow.state IN ('COMPLETED','PARTIAL','FAILED') AND ow.parent_settle_pending" if isinstance(_SETTLING.get(), ProviderClaim) else "ow.state='RESUMING'"
        partition = (f"ow.partition_id='{_uuid(own.partition_id)}'::uuid"
                     if own.partition_id else "ow.partition_id IS NULL")
        # NOW() is frozen at transaction start and can outlive the lease.
        predicate += (
            f" AND EXISTS (SELECT 1 FROM provider_work ow WHERE ow.id='{_uuid(own.work_id)}'::uuid"
            f" AND ow.job_id='{_uuid(own.job_id)}'::uuid AND ow.snapshot_id='{_uuid(own.snapshot_id)}'::uuid"
            f" AND {partition} AND ow.generation={int(own.generation)} AND {state}"
            f" AND ow.lease_owner_id='{_uuid(own.owner_id)}'::uuid AND ow.lease_expires_at > clock_timestamp())")
    return '(' + predicate + ')'


def pending_provider_check(*, snapshot_id=None, partition_id=None, job_id=None):
    """An expired owner blocks settlement even when no other work is pending."""
    conditions = []
    for column, value in ((ProviderWork.snapshot_id, snapshot_id), (ProviderWork.partition_id, partition_id), (ProviderWork.job_id, job_id)):
        if value is not None:
            conditions.append(column == _uuid(value))
    if not conditions:
        raise ValueError('provider guard needs parent scope')
    own = _guard_claim()
    if own:
        state = (ProviderWork.state.in_(('COMPLETED', 'PARTIAL', 'FAILED')) & ProviderWork.parent_settle_pending
            if isinstance(_SETTLING.get(), ProviderClaim) else ProviderWork.state == 'RESUMING')
        valid = select(ProviderWork.id).where(*_claim_matches(own), state,
            ProviderWork.lease_expires_at > func.clock_timestamp()).exists()
        conditions.append(ProviderWork.id != own.work_id)
    active = ProviderWork.state.in_(ACTIVE)
    if not _SETTLING.get():
        active = active | ProviderWork.parent_settle_pending
    pending = select(ProviderWork.id).where(active, *conditions).exists()
    return (~valid | pending) if own else pending


async def has_pending_provider(session, *, snapshot_id=None, partition_id=None, job_id=None):
    return bool(await session.scalar(select(pending_provider_check(
        snapshot_id=snapshot_id, partition_id=partition_id, job_id=job_id))))


async def cancel_provider_work(session, *, snapshot_id=None, partition_id=None, job_id=None, reason='cancelled'):
    conditions = []
    for column, value in ((ProviderWork.snapshot_id, snapshot_id), (ProviderWork.partition_id, partition_id), (ProviderWork.job_id, job_id)):
        if value is not None:
            conditions.append(column == _uuid(value))
    if not conditions:
        raise ValueError('provider cancellation needs parent scope')
    rows = (await session.scalars(select(ProviderWork).where(ProviderWork.state.in_(ACTIVE) | ProviderWork.parent_settle_pending,
        *conditions).order_by(ProviderWork.job_id, ProviderWork.snapshot_id, ProviderWork.id))).all()
    for hint in rows:
        _, snapshot, partition = await _parents(session, hint.snapshot_id, hint.partition_id)
        row = await session.scalar(select(ProviderWork).where(ProviderWork.id == hint.id).with_for_update())
        row.state, row.parent_settle_pending, row.last_reason = 'CANCELLED', False, str(reason)[:80]
        row.generation += 1
        leaf = partition or snapshot
        if leaf.lease_token == row.parent_lease_token:
            leaf.lease_token += 1
            leaf.lease_owner_id = leaf.lease_expires_at = None
        row.lease_owner_id = row.lease_expires_at = None
        await session.execute(update(ProviderWorkUnit).where(ProviderWorkUnit.work_id == row.id,
            ProviderWorkUnit.state.in_(('PENDING', 'RUNNING'))).values(state='CANCELLED'))
    return len(rows)


# A settled COMPLETED receipt idle for :days on a terminal snapshot. No reader needs it again
# (Activity renders COMPLETE and no summary alike) and nothing reopens it (ensure_work needs an
# IN_PROGRESS snapshot). now(), not clock_timestamp(): ix_provider_work_due serves the range. The
# snapshot is a per-row lookup, so no plan hash-joins all of snapshots. A reclaim settled receipts
# without completed_at before it stamped one; they finished after next_eligible_at, so that ages them.
_PRUNABLE = ("w.state='COMPLETED' AND NOT w.parent_settle_pending AND w.next_eligible_at < now()-make_interval(days=>:days)"
    " AND COALESCE(w.completed_at, w.next_eligible_at) < now()-make_interval(days=>:days)"
    " AND (SELECT s.status FROM snapshots s WHERE s.id=w.snapshot_id)<>'IN_PROGRESS'")


async def prune_settled_work(factory, *, days, batch=5000, deadline=None):
    """Delete up to `batch` settled COMPLETED receipts (and their units) idle for `days`.

    Units are reached only through their receipt, and every cascade (snapshot, job, resource,
    retention's batches) deletes the receipt first: locking receipts with SKIP LOCKED is enough to
    never wait on, or deadlock with, one. ponytail: FAILED/PARTIAL/CANCELLED receipts keep their
    units (Activity INCOMPLETE and the OneDrive rescue's per-snapshot flip read them), so what
    remains grows with the failure rate; not measured on Railway. Upgrade: roll INCOMPLETE up
    into job.result, then prune those too."""
    params = {'days': days, 'batch': batch}
    async with factory() as db:
        ids = [str(i) for i in (await db.scalars(text('SELECT w.id FROM provider_work w WHERE ' + _PRUNABLE
            + ' ORDER BY w.next_eligible_at LIMIT :batch'), params)).all()]
    if not ids:
        return 0
    params['ids'] = ids
    # Units first, in bounded statements: one chat user's receipt can hold thousands. OFFSET 0
    # keeps the per-receipt index probe; a join may seq-scan every kept failure's units.
    while deadline is None or time.monotonic() < deadline:
        async with factory.begin() as db:
            deleted = (await db.execute(text(
                'DELETE FROM provider_work_units WHERE id = ANY(ARRAY(SELECT u.id FROM provider_work w'
                ' CROSS JOIN LATERAL (SELECT id FROM provider_work_units WHERE work_id=w.id OFFSET 0) u'
                ' WHERE w.id = ANY(CAST(:ids AS uuid[])) AND ' + _PRUNABLE
                + ' LIMIT :batch FOR KEY SHARE OF w SKIP LOCKED))'), params)).rowcount
        if deleted < batch:
            break
    # Only receipts with no unit left: the cascade never deletes an unbounded remainder.
    async with factory.begin() as db:
        return (await db.execute(text(
            'DELETE FROM provider_work WHERE id = ANY(ARRAY(SELECT w.id FROM provider_work w'
            ' WHERE w.id = ANY(CAST(:ids AS uuid[])) AND ' + _PRUNABLE
            + ' AND NOT EXISTS (SELECT 1 FROM provider_work_units u WHERE u.work_id=w.id)'
            ' FOR UPDATE SKIP LOCKED))'), params)).rowcount
