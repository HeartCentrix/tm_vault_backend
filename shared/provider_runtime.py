"""Bounded provider turns, durable recovery and cooperative deferral."""
from __future__ import annotations
import asyncio
from contextlib import nullcontext, asynccontextmanager, contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import logging
import os
import time
from uuid import uuid4
from sqlalchemy import event, exists, func, select
from sqlalchemy.orm import Session, object_session
from shared import provider_error, provider_work as work, resource_progress
from shared.db_retry import run_db_transaction
from shared.models import ProviderWork, ProviderWorkUnit, Resource, Snapshot, SnapshotItem, SnapshotPartition
from shared.provider_admission import ProviderDeferred

logger = logging.getLogger(__name__)
_EXECUTION = ContextVar('provider_execution', default=None)
_UNIT = ContextVar('provider_unit', default=None)
_ATTEMPT = ContextVar('provider_prepared_attempt', default=None)
_PREPAID_STORAGE = ContextVar('prepaid_storage_bytes', default=None)
_TRANSFER = ContextVar('provider_logical_transfer', default=None)
_RECEIPT = ContextVar('provider_receipt_drain', default=None)
_LIVE_WAIT = ContextVar('provider_live_wait', default=None)
_HOLD = ContextVar('provider_hold_turn', default=None)
_DRAIN_EXPIRED = 'provider_concurrency_drain_expired'
_TURN_STALLED = 'provider_turn_stalled'
CONCURRENCY_DRAIN_SECONDS = 300
_RENEW_TIMEOUT_S = 60  # Includes waiting for control capacity. Leases last 120 seconds.
OWNERSHIP_RETRY_S = 60   # work another owner or a chat-level fence holds for now is retried this much later


_PENDING_WRITES = 'tmvault_pending_snapshot_writes'


def pending_writes(session, snapshot_id, items, size):
    """Flush is not a receipt. Keep totals on the transaction until the outer commit."""
    entry = resource_progress.current()
    if not items or session is None or entry is None or entry.snapshot != str(snapshot_id):
        return
    tx = session.get_nested_transaction() or session.get_transaction()
    if tx is None:
        return
    counts = session.info.setdefault(_PENDING_WRITES, {}).setdefault(tx, [entry, 0, 0])
    counts[1] += items
    counts[2] += size


@event.listens_for(SnapshotItem, 'after_insert')
def _pending_item(mapper, connection, row):
    pending_writes(object_session(row), row.snapshot_id, 1, row.content_size or 0)


@event.listens_for(Session, 'after_commit')
def _committed_items(session):
    pending = session.info.get(_PENDING_WRITES)
    if not pending:
        return
    tx = session.get_nested_transaction() or session.get_transaction()
    counts = pending.pop(tx, None)
    if not counts:
        return
    entry, items, size = counts
    if tx.nested:
        # RELEASE SAVEPOINT can still be undone by a rollback of its parent.
        parent = pending.setdefault(tx.parent, [entry, 0, 0])
        parent[1] += items
        parent[2] += size
    elif entry is resource_progress.current():
        resource_progress.stored(items, size)


@event.listens_for(Session, 'after_transaction_end')
def _forget_uncommitted_items(session, transaction):
    # Also runs for implicit rollback, failed flush and close without commit.
    pending = session.info.get(_PENDING_WRITES)
    if pending is not None:
        pending.pop(transaction, None)
        if not pending or transaction.parent is None:
            session.info.pop(_PENDING_WRITES, None)


class ProviderTurnDeferred(BaseException):
    """Control flow across legacy error collectors; runner commits suspension."""
    def __init__(self, error):
        self.error = error
        self.next_eligible_at = error.next_eligible_at
        super().__init__(getattr(error, 'stage', 'provider_wait'))


class ProviderBudgetExhausted(RuntimeError):
    pass


class _Permit:
    def __init__(self, semaphore):
        self.semaphore, self.held = semaphore, True

    def release(self):
        if self.held:
            self.held = False
            self.semaphore.release()


class ExecutionBudget:
    """One process budget shared by content lanes; control has its own reserve."""
    def __init__(self, *, content=8, control=2, resident_bytes=128 * 1024 * 1024):
        if min(content, control, resident_bytes) < 1:
            raise ValueError('execution capacity must be positive')
        self.content = asyncio.Semaphore(content)
        self.control = asyncio.Semaphore(control)
        self.resident_bytes, self.used_bytes = resident_bytes, 0
        self._bytes_changed = asyncio.Condition()

    @asynccontextmanager
    async def permit(self, *, control=False):
        """Yields the permit: ``release()`` gives it back before the block ends."""
        permit = _Permit(self.control if control else self.content)
        await permit.semaphore.acquire()
        try:
            yield permit
        finally:
            permit.release()

    async def acquire_bytes(self, amount):
        if type(amount) is not int or not 0 <= amount <= self.resident_bytes:
            raise ValueError('byte reservation must fit the process budget')
        async with self._bytes_changed:
            await self._bytes_changed.wait_for(lambda: self.used_bytes + amount <= self.resident_bytes)
            self.used_bytes += amount

    async def release_bytes(self, amount):
        async with self._bytes_changed:
            self.used_bytes -= amount
            self._bytes_changed.notify_all()

    @asynccontextmanager
    async def bytes(self, amount, *, includes_storage=False):
        allowance = amount if includes_storage is True else includes_storage
        if allowance is not False and (type(allowance) is not int or not 0 <= allowance <= amount):
            raise ValueError('invalid prepaid storage allowance')
        await self.acquire_bytes(amount)
        token = _PREPAID_STORAGE.set((self, asyncio.current_task(), allowance)) if allowance is not False else None
        try:
            yield
        finally:
            if token is not None:
                _PREPAID_STORAGE.reset(token)
            await asyncio.shield(self.release_bytes(amount))


_budget = None

def execution_budget():
    global _budget
    if _budget is None:
        _budget = ExecutionBudget(content=int(os.getenv('PROVIDER_EXECUTION_CAPACITY', '8')),
            control=int(os.getenv('PROVIDER_CONTROL_RESERVE', '2')),
            resident_bytes=int(os.getenv('PROVIDER_RESIDENT_BYTES', str(512 * 1024 * 1024))))
    return _budget


@asynccontextmanager
async def storage_buffer_budget(amount):
    """Consume an explicit same-task prepaid scope, or reserve standalone buffers."""
    budget = execution_budget()
    prepaid = _PREPAID_STORAGE.get()
    if prepaid and prepaid[0] is budget and prepaid[1] is asyncio.current_task():
        if amount > prepaid[2]:
            raise ValueError('storage buffers exceed prepaid reservation')
        yield
    else:
        async with budget.bytes(amount):
            yield


@dataclass
class ProviderExecution:
    factory: object
    claim: work.ProviderClaim
    deferred: ProviderDeferred | None = None
    attempt_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    planning_unit: object = None
    lease_lost: bool = False
    owner_task: object = field(default_factory=asyncio.current_task)
    provider_tasks: set = field(default_factory=set)
    congestion: ProviderDeferred | None = None
    drain_deadline: float | None = None
    drain_task: object = None
    transfers: set = field(default_factory=set)
    transfers_changed: asyncio.Event = field(default_factory=asyncio.Event)
    drain_callbacks: set = field(default_factory=set)
    # Held deferrals raised to a task and not yet waited out (wait_held_deferral): one still here when the
    # turn's work returns was swallowed by a collector, so the turn is a deferral, never complete.
    unwaited: dict = field(default_factory=dict)
    stall_s: float = 0.0          # extend_turn_stall: this turn's own no-progress bound, above the default
    stalled: bool = False         # the watchdog found the turn without progress and is ending it
    ended: bool = False           # the turn's work has unwound; the watchdog stops cancelling it
    progressed: bool = False      # a durable unit checkpoint this turn
    items_at_start: int = 0       # resource_progress items when the turn began (stored items are durable)

    def defer(self, error):
        if self.deferred is None or error.next_eligible_at > self.deferred.next_eligible_at:
            self.deferred = error
        return ProviderTurnDeferred(self.deferred)


@dataclass
class UnitExecution:
    key: str
    kind: str
    deadline_at: datetime
    created_at: datetime
    reconciliations: int
    remaining: int = 0
    checkpoint: dict | None = None
    timer: object = None   # the running asyncio.timeout of deadline_at, moved by checkpoint_unit(extend=True)


@dataclass
class PreparedAttempt:
    execution: ProviderExecution
    unit: UnitExecution
    owner_task: object
    consumed: bool = False


@dataclass(eq=False)
class ProviderTransfer:
    execution: ProviderExecution
    owner_task: object
    deadline: float | None
    implicit: bool = False
    active: bool = False


def current_execution():
    return _EXECUTION.get()


def current_unit():
    return _UNIT.get()


@asynccontextmanager
async def provider_live_wait_scope(remaining=None):
    """Keep bounded source preparation alive through local admission contention.
    ``remaining``: the caller's own budget when there is no provider unit."""
    execution, unit = current_execution(), current_unit()
    if remaining is None:
        remaining = ((unit.deadline_at - datetime.now(timezone.utc)).total_seconds()
                     if unit else 1800)
    marker = _LIVE_WAIT.set((execution, time.monotonic() + max(0, remaining)))
    try:
        check_provider_turn()
        yield
    finally:
        _LIVE_WAIT.reset(marker)


@asynccontextmanager
async def provider_transfer_scope(*, timeout=None, implicit=False):
    """Keep one admitted file alive across range gaps, storage and buffered receipts."""
    execution, task = current_execution(), asyncio.current_task()
    inherited = _TRANSFER.get()
    if execution is None or (inherited and inherited.execution is execution
            and (not inherited.implicit or inherited.owner_task is task)):
        yield inherited
        return
    deadlines = [time.monotonic() + timeout] if timeout is not None and timeout > 0 else []
    unit = current_unit()
    if unit is not None:
        deadlines.append(time.monotonic() + (unit.deadline_at - datetime.now(timezone.utc)).total_seconds())
    transfer = ProviderTransfer(execution, task, min(deadlines) if deadlines else None, implicit)
    marker = _TRANSFER.set(transfer)
    try:
        await before_provider_admission()
        yield transfer
    finally:
        _TRANSFER.reset(marker)
        execution.transfers.discard(transfer)
        execution.transfers_changed.set()


@contextmanager
def provider_drain_callback(callback):
    execution = current_execution()
    registered = execution is not None and callback not in execution.drain_callbacks
    if registered:
        execution.drain_callbacks.add(callback)
    try:
        yield
    finally:
        if registered:
            execution.drain_callbacks.discard(callback)


@contextmanager
def provider_receipt_scope():
    """Allow bounded proof/receipt work through local congestion, never provider limits."""
    marker = _RECEIPT.set(current_execution())
    try:
        yield
    finally:
        _RECEIPT.reset(marker)


def _can_drain(execution):
    transfer = _TRANSFER.get()
    return (_RECEIPT.get() is execution or
        bool(transfer and transfer.execution is execution and transfer.active))


async def before_provider_admission(*, withdraw=None):
    check_provider_turn()
    execution = current_execution()
    if execution is None or execution.congestion is None:
        return
    if _can_drain(execution):
        if time.monotonic() >= execution.drain_deadline:
            raise ProviderTurnDeferred(execution.congestion)
        return
    if withdraw is not None:
        await withdraw()
    await asyncio.shield(execution.drain_task)
    raise ProviderTurnDeferred(execution.deferred or execution.congestion)


def provider_admission_granted():
    """A Redis grant activates a logical transfer; racing new grants must be released."""
    check_provider_turn()
    execution, transfer = current_execution(), _TRANSFER.get()
    if execution is None:
        return True
    if execution.congestion is not None and not _can_drain(execution):
        return False
    if transfer and transfer.execution is execution and not transfer.active:
        transfer.active = True
        if _RECEIPT.get() is not execution:
            execution.transfers.add(transfer)
    return True


async def _drain_congestion(execution):
    marker = _TRANSFER.set(None)
    deadline = asyncio.timeout_at(execution.drain_deadline)
    try:
        try:
            async with deadline:
                while execution.transfers:
                    execution.transfers_changed.clear()
                    await execution.transfers_changed.wait()
                with provider_receipt_scope():
                    for callback in tuple(execution.drain_callbacks):
                        await callback()
        except TimeoutError:
            if not deadline.expired():
                raise
            execution.defer(execution.congestion)
            for transfer in tuple(execution.transfers):
                transfer.owner_task.cancel(_DRAIN_EXPIRED)
        else:
            execution.defer(execution.congestion)
    finally:
        _TRANSFER.reset(marker)


async def wait_provider_concurrency(error, *, wait=None, withdraw=None):
    """Keep live admission waits in-turn; otherwise drain local concurrency."""
    execution = current_execution()
    live = _LIVE_WAIT.get()
    if live is not None and live[0] is execution and error.reason in ('concurrency', 'rate'):
        check_provider_turn()
        await (wait or asyncio.sleep)(min(error.retry_after, max(0, live[1] - time.monotonic())))
        check_provider_turn()
        return True
    if error.reason != 'concurrency' or execution is None:
        return False
    if not _can_drain(execution) and withdraw is not None:
        # This task now waits for sibling receipts, not for a network grant.
        # Leaving it queued would block the receipt requests that release the turn.
        await withdraw()
    if execution.congestion is None:
        execution.congestion = error
        deadlines = [time.monotonic() + CONCURRENCY_DRAIN_SECONDS]
        deadlines.extend(transfer.deadline for transfer in execution.transfers if transfer.deadline is not None)
        unit = current_unit()
        if unit is not None:
            deadlines.append(time.monotonic() + (unit.deadline_at - datetime.now(timezone.utc)).total_seconds())
        execution.drain_deadline = min(deadlines)
        execution.drain_task = asyncio.create_task(_drain_congestion(execution))
    await before_provider_admission()
    await (wait or asyncio.sleep)(min(error.retry_after, max(0, execution.drain_deadline - time.monotonic())))
    return True


def check_provider_turn():
    execution = _EXECUTION.get()
    if execution and (execution.deferred or execution.lease_lost):
        # A lost lease belongs to another owner now: no further requests in its name.
        raise ProviderTurnDeferred(execution.deferred or ProviderDeferred(None, 0, stage='lease_lost'))
    live = _LIVE_WAIT.get()
    if live is not None and live[0] is execution and time.monotonic() >= live[1]:
        raise ProviderBudgetExhausted('provider unit original deadline exhausted')


@asynccontextmanager
async def provider_hold_turn_scope(*, live=True, max_wait=None):
    """Work that starts over when cut short (a refused chat's export capture: its staged rows are dropped and
    the next turn re-reads the whole export; fresh-1 2026-12-05, 26k rows, never finished): a provider deferral
    raised inside is this task's own (defer_provider), slept out by the request that met it
    (wait_held_deferral) and the request sent again, for at most GRAPH_MAX_CUMULATIVE_WAIT_SECONDS in all.
    Past that the turn is handed back as before; cancellation (shutdown, lost work lease) still stops it."""
    execution = current_execution()
    marker = _HOLD.set((execution, [float(os.getenv('GRAPH_MAX_CUMULATIVE_WAIT_SECONDS', '14400'))], max_wait))
    try:
        if execution is None or not live:
            yield
        else:
            # Local admission contention waits in place too (no turn-wide congestion drain).
            async with provider_live_wait_scope():
                yield
    finally:
        _HOLD.reset(marker)


def _turn_hold():
    """Every turn waits out short provider throttles in place (provider_hold_turn_scope): a turn handed back on
    each brief 429 re-ran its resource's current step from the start, and under steady throttling never
    finished it (tmv-a 2026-12-10: SharePoint sites, a user's contacts while her mail ran, chats).
    PROVIDER_HOLD_TURNS=false restores handing the turn back on every deferral. live=False: the turn-wide
    hold must not pin the turn to the planning unit's deadline (a chat's progress moves its own unit's)."""
    if os.getenv('PROVIDER_HOLD_TURNS', 'true').strip().lower() in ('0', 'false', 'no', 'off'):
        return nullcontext()
    return provider_hold_turn_scope(live=False, max_wait=float(os.getenv('PROVIDER_HOLD_MAX_WAIT_S', '120')))


def _held(execution):
    hold = _HOLD.get()
    return hold is not None and hold[0] is execution


async def wait_held_deferral(deferred):
    """Sleep until ``deferred``'s next eligible time (Microsoft's Retry-After, the admission rate window) so its
    request can be sent again; a deferral outside provider_hold_turn_scope, or past its wait budget, ends the turn."""
    execution = current_execution()
    wait = max(0.0, (deferred.next_eligible_at - datetime.now(timezone.utc)).total_seconds())
    if not _held(execution):
        raise deferred
    if execution is not None:
        execution.unwaited.pop(id(deferred.error), None)   # handled here: waited out, or handed back below
    _, left, max_wait = _HOLD.get()
    # Past the turn's wait budget, or a single wait longer than PROVIDER_HOLD_MAX_WAIT_S: hand the turn back
    # (frees the worker slot); shorter throttles are slept out where they happened.
    if wait > left[0] or (max_wait is not None and wait > max_wait):
        if execution is None:
            raise deferred.error
        raise execution.defer(deferred.error) from deferred.error
    left[0] -= wait
    check_provider_turn()
    resource_progress.throttled(wait)
    logger.info('provider_held_wait stage=%s wait_s=%.1f budget_left_s=%.0f %s',
                getattr(deferred.error, 'stage', None), wait, left[0], resource_progress.label())
    await asyncio.sleep(wait)
    check_provider_turn()


def defer_provider(error):
    execution = _EXECUTION.get()
    if _held(execution):
        # This task's own wait (wait_held_deferral), not the turn's: siblings and later requests go on.
        if execution is not None:
            execution.unwaited[id(error)] = error
        raise ProviderTurnDeferred(error) from error
    if execution is None:
        raise error
    # The cause is this task's own response; a sibling deferred by the same turn has none.
    raise execution.defer(error) from error


@asynccontextmanager
async def provider_request_scope():
    check_provider_turn()
    execution, task = current_execution(), asyncio.current_task()
    if execution and task is not execution.owner_task and task not in execution.provider_tasks:
        execution.provider_tasks.add(task)
        task.add_done_callback(execution.provider_tasks.discard)
    try:
        yield
    except ProviderDeferred as error:
        defer_provider(error)


@asynccontextmanager
async def unit_scope(unit_key, kind, *, checkpoint=None, deadline_at=None):
    execution = _EXECUTION.get()
    if execution is None:
        yield None
        return
    check_provider_turn()
    unit = await run_db_transaction(execution.factory, lambda session:
        work.record_unit_checkpoint(session, execution.claim, unit_key=unit_key, kind=kind,
            checkpoint=checkpoint, deadline_at=deadline_at))
    state = UnitExecution(unit.unit_key, unit.kind, unit.deadline_at, unit.created_at, unit.reconciliations,
                          checkpoint=unit.checkpoint)
    if datetime.now(timezone.utc) >= state.deadline_at:
        raise ProviderBudgetExhausted('provider unit original deadline exhausted')
    token = _UNIT.set(state)
    try:
        yield state
    finally:
        _UNIT.reset(token)


@asynccontextmanager
async def provider_attempt_scope(context=None):
    """Prepare durable allowance before admission; return it if no send starts.

    Reservations remain crash-conservative. Concurrent requests each hold one
    allowance, so consuming an admitted attempt never needs a DB transaction.
    """
    check_provider_turn()
    execution, unit = _EXECUTION.get(), _UNIT.get()
    if execution is None:
        yield
        return
    async with execution.attempt_lock:
        check_provider_turn()
        if unit is None:
            if execution.planning_unit is None:
                async with unit_scope('planning', 'planning') as planning:
                    execution.planning_unit = planning
            unit = execution.planning_unit
        if datetime.now(timezone.utc) >= unit.deadline_at:
            raise ProviderBudgetExhausted('provider unit original deadline exhausted')
        if unit.remaining == 0:
            await run_db_transaction(execution.factory, lambda session:
                work.record_unit_checkpoint(session, execution.claim, unit_key=unit.key,
                    kind=unit.kind, attempts=16))
            # Another prepared request can refund allowance during the DB wait.
            unit.remaining += 16
        check_provider_turn()
        unit.remaining -= 1
    attempt = PreparedAttempt(execution, unit, asyncio.current_task())
    marker = _ATTEMPT.set(attempt)
    try:
        yield
    finally:
        if not attempt.consumed:
            unit.remaining += 1
        _ATTEMPT.reset(marker)


async def account_provider_attempt(context=None):
    """Consume prepared allowance before HTTP; standalone callers reserve as needed."""
    check_provider_turn()
    execution = _EXECUTION.get()
    if execution is None:
        return
    attempt = _ATTEMPT.get()
    if (attempt is not None and attempt.execution is execution
            and attempt.owner_task is asyncio.current_task() and not attempt.consumed):
        if datetime.now(timezone.utc) >= attempt.unit.deadline_at:
            raise ProviderBudgetExhausted('provider unit original deadline exhausted')
        attempt.consumed = True
        return
    # Standalone callers retain durable accounting without an HTTP adapter.
    async with provider_attempt_scope(context):
        await account_provider_attempt(context)


async def checkpoint_unit(*, receipt_id=None, state='COMPLETED', reconciliations=0, checkpoint=None, extend=False):
    execution, unit = _EXECUTION.get(), _UNIT.get()
    if execution is None or unit is None:
        return
    row, changed = await run_db_transaction(execution.factory, lambda session:
        work.record_unit_checkpoint(session, execution.claim, unit_key=unit.key,
            kind=unit.kind, state=state, receipt_id=receipt_id, reconciliations=reconciliations,
            checkpoint=checkpoint, extend=extend, report_change=True))
    execution.progressed = execution.progressed or changed
    unit.reconciliations, unit.checkpoint = row.reconciliations, row.checkpoint
    if extend and row.deadline_at > unit.deadline_at:
        # Progress inside a turn moves its running deadline too, not only the next turn's.
        unit.deadline_at = row.deadline_at
        if unit.timer is not None:
            unit.timer.reschedule(asyncio.get_running_loop().time()
                                  + (row.deadline_at - datetime.now(timezone.utc)).total_seconds())


# Due work still unclaimed this long means every worker is busy. Free workers poll every second and
# claim due work within ~2 s (Railway 2026-11-04), so handing back for fresher work only idles lanes.
_STARVED_AFTER = timedelta(seconds=15)


async def other_provider_work_waiting():
    execution = current_execution()
    if execution is None:
        return False
    async with execution.factory() as session:
        return bool(await session.scalar(select(exists(select(ProviderWork.id).where(
            ProviderWork.id != execution.claim.work_id, ProviderWork.state == 'WAITING',
            ProviderWork.next_eligible_at <= func.clock_timestamp() - _STARVED_AFTER)))))


def yield_provider_turn():
    defer_provider(ProviderDeferred(None, 0, stage='fair_checkpoint'))


@asynccontextmanager
async def provider_slot(semaphore, *, stage, retry_seconds=10):
    """A claimed provider leaf must not idle on its lease behind work already holding this
    worker's slots: hand the lease back so a worker with a free slot runs it. Legacy
    consumers (no provider work) keep waiting for the slot."""
    # ponytail: re-claim churn every retry_seconds while all slots are busy; claim-time
    # slot awareness in the runner would avoid it if the churn ever shows up in DB load.
    if current_execution() is not None and semaphore.locked():
        defer_provider(ProviderDeferred(None, retry_seconds, stage=stage))
    async with semaphore:
        yield


def extend_turn_stall(seconds):
    """Raise this turn's no-progress bound (PROVIDER_TURN_STALL_S) for a handler with its own, longer stall
    guard that must act first (archive), or a legitimately silent phase longer than the default."""
    execution = current_execution()
    if execution is not None:
        execution.stall_s = max(execution.stall_s, float(seconds))


def _statement_bound():
    """The database's own statement backstop: the bound while resource_progress.long_statement() is open."""
    return float(os.getenv('DB_COMMAND_TIMEOUT_S') or max(14400.0,
        float(os.getenv('ARCHIVE_STATEMENT_TIMEOUT_S') or 1800) + 300))


def _progressed(execution):
    """Durable progress this turn: a unit checkpoint, or a stored item."""
    entry = resource_progress.current()
    return execution.progressed or (entry is not None and entry.items > execution.items_at_start)


def _failure_text(error):
    """A failed attempt for the work row and, if it settles, the snapshot's customer-visible degraded reason:
    the class name, plus the message only of our own fixed-string conflicts. Remote text (Graph bodies,
    URLs, tokens) never: the same rule as workflow_error_details for the logs."""
    from shared.chat_catalogue import ChatCatalogueConflict
    from shared.copy_work import CopyWorkConflict
    if isinstance(error, (work.ProviderWorkConflict, ChatCatalogueConflict, CopyWorkConflict)):
        return f'{type(error).__name__}: {resource_progress._clean(error, 200)}'
    return type(error).__name__


def _watchdog_on():
    return os.getenv('PROVIDER_TURN_WATCHDOG', '1').strip().lower() not in ('0', 'false', 'no', 'off')


async def _join_provider_tasks(execution):
    # A child that outlives cancel (fresh-1: a stuck transport close) must not hold the turn and
    # its renewed lease forever. Abandoned children cannot write: ending the turn moves the lease.
    execution.ended = True   # every way a turn ends joins here first: the watchdog stops cancelling it
    deadline = time.monotonic() + float(os.getenv('PROVIDER_TASK_JOIN_TIMEOUT_S', '30'))
    drain = {execution.drain_task} if execution.drain_task is not None else set()
    while True:
        tasks = drain or {task for task in execution.provider_tasks if not task.done()}
        drain = set()
        if not tasks:
            return
        for task in tasks:
            task.cancel()
        # asyncio.wait, not gather: a cancelled gather still waits for every child.
        done, stuck = await asyncio.wait(tasks, timeout=max(0, deadline - time.monotonic()))
        for task in done:
            task.cancelled() or task.exception()  # retrieved, as gather(return_exceptions) did
        if stuck:
            claim = execution.claim
            logger.warning('provider_task_join_abandoned work_id=%s snapshot_id=%s tasks=%s',
                getattr(claim, 'work_id', None), getattr(claim, 'snapshot_id', None),
                sorted(f'{task.get_name()}:{getattr(task.get_coro(), "__qualname__", "?")}' for task in stuck))
            return


class ProviderWorkRunner:
    def __init__(self, factory, resume_callback, settle_callback, *, concurrency=8, poll_s=1,
                 owner_id=None, budget=None, renew_s=30):
        self.factory, self.resume_callback, self.settle_callback = factory, resume_callback, settle_callback
        self.concurrency, self.poll_s = max(1, concurrency), poll_s
        self.renew_s = max(.01, renew_s)
        self.owner_id, self.budget = owner_id or uuid4(), budget or execution_budget()
        self._tasks, self._closing = set(), False
        self._wake = asyncio.Event()
        self._zombies = 0   # stalled turns in this process that never unwound (_abandon)

    def wake(self):
        self._wake.set()

    async def start(self):
        await work.initialize_guards(self.factory)
        if not self._tasks:
            for index in range(self.concurrency):
                self._tasks.add(asyncio.create_task(self._worker(), name=f'provider-work-{index}'))
            self._tasks.add(asyncio.create_task(self._settle(), name='provider-settlement'))
            self._tasks.add(asyncio.create_task(resource_progress.heartbeat(), name='resource-progress'))

    async def close(self):
        self._closing = True
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

    def _stalled(self, execution):
        """The no-progress watchdog (LIVENESS-AUDIT L1): a turn whose resource has not moved, nor waited out a
        throttle or admission, for PROVIDER_TURN_STALL_S (default 1800) is ended. Its lease was renewed as long
        as the database answered, so one parked await held the snapshot IN_PROGRESS and the job RUNNING forever."""
        entry = resource_progress.current()
        if entry is None or not _watchdog_on():
            return False
        bound = max(float(os.getenv('PROVIDER_TURN_STALL_S', '1800')), execution.stall_s,
                    _statement_bound() if entry.long_statements else 0)
        if bound <= 0:
            return False
        idle = resource_progress.idle_s(entry)
        if idle <= bound:
            return False
        from shared.asyncio_handlers import dump_task_stacks
        print(dump_task_stacks(), flush=True)   # where the turn is parked: the evidence for the fix
        claim = execution.claim
        logger.warning('provider_turn_stalled work_id=%s snapshot_id=%s %s idle_s=%.0f bound_s=%.0f',
            claim.work_id, claim.snapshot_id, resource_progress.label(entry, snapshot=False), idle, bound)
        execution.stalled = True
        if execution.deferred is None:
            # Every lane's next provider request ends too.
            execution.deferred = ProviderDeferred(None, 0, stage='turn_stalled')
        return True

    async def _abandon(self, execution):
        """A stalled turn that ignores every cancel (a transport close or swallowed cancel that never returns):
        record its strike in one fenced update and stop renewing, so the lease lapses and another worker
        reclaims it (the generation bump fences this zombie). Its turn permit, semaphore slots and bytes never
        come back, so after PROVIDER_ZOMBIE_EXIT_AFTER (default 3) of them the process leaves the way a worker
        that lost its heartbeat does (heartbeat._fatal_exit) and the platform restarts it."""
        execution.lease_lost = True
        self._zombies += 1
        claim = execution.claim
        logger.error('provider_turn_zombie work_id=%s snapshot_id=%s generation=%s zombies=%d',
            claim.work_id, claim.snapshot_id, claim.generation, self._zombies)
        try:
            async with asyncio.timeout(30):
                await run_db_transaction(self.factory, lambda session:
                    work.record_turn(session, claim, progressed=_progressed(execution), stalled=True))
        except Exception as error:
            logger.warning('provider_turn_zombie_strike_failed work_id=%s error_type=%s',
                claim.work_id, type(error).__name__)
        limit = int(os.getenv('PROVIDER_ZOMBIE_EXIT_AFTER', '3'))
        if limit > 0 and self._zombies >= limit:
            print(f'[PROVIDER_WORK] FATAL: {self._zombies} stalled provider turns ignore cancellation '
                  f'(PROVIDER_ZOMBIE_EXIT_AFTER={limit}); exiting so the worker restarts', flush=True)
            from shared import heartbeat
            heartbeat._fatal_exit(1)

    async def _renew(self, execution, owner_task):
        async def renew(session):
            await work.renew_work(session, execution.claim)
            # A busy reader can produce responses forever without advancing a cursor.
            # Check the existing planning budget even on turns with no new requests.
            # A nested checkpoint can extend it in the database, so only consult the
            # row when the cached deadline is due, under the renewed ownership fence.
            planning = execution.planning_unit
            if planning and not execution.ended and datetime.now(timezone.utc) >= planning.deadline_at:
                return await session.scalar(select(ProviderWorkUnit.deadline_at).where(
                    ProviderWorkUnit.work_id == execution.claim.work_id, ProviderWorkUnit.unit_key == 'planning'))

        cancels = 0
        try:
            while True:
                await asyncio.sleep(self.renew_s)
                if not execution.ended and (execution.stalled or self._stalled(execution)):
                    cancels += 1
                    if cancels > 2:
                        return await self._abandon(execution)
                    # Every tick until the turn unwinds: py3.11 wait_for can swallow one cancel.
                    owner_task.cancel(_TURN_STALLED)
                # This task is also the watchdog. It cannot wait for the general
                # statement timeout while its owner is parked and the lease expires.
                async with asyncio.timeout(_RENEW_TIMEOUT_S), self.budget.permit(control=True):
                    deadline = await run_db_transaction(self.factory, renew)
                if deadline is not None and not execution.ended and not execution.stalled:
                    planning = execution.planning_unit
                    planning.deadline_at = max(planning.deadline_at, deadline)
                    if datetime.now(timezone.utc) >= planning.deadline_at:
                        # One fenced suspension. Re-entry checks the durable deadline
                        # before running any handler and settles exhausted work.
                        execution.stalled = True
                        execution.deferred = ProviderDeferred(None, 0, stage='turn_deadline')
                        cancels += 1
                        owner_task.cancel(_TURN_STALLED)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            from shared.provider_observability import workflow_error_details
            reason, locations = workflow_error_details(error)
            logger.warning('provider_lease_renewal_failed work_id=%s snapshot_id=%s generation=%s error_type=%s reason=%s locations=%s',
                execution.claim.work_id, execution.claim.snapshot_id, execution.claim.generation,
                type(error).__name__, reason, locations)
            execution.lease_lost = True
            # A client may swallow the first cancellation. Never renew after
            # losing ownership, and leave cleanup alone once the handler exited.
            for _ in range(2):
                if execution.ended or self._closing:
                    return
                owner_task.cancel()
                await asyncio.sleep(self.renew_s)
            if not execution.ended and not self._closing:
                await self._abandon(execution)

    async def run_once(self):
        entered = time.monotonic()
        async with self.budget.permit():
            admitted = time.monotonic()
            claim = await run_db_transaction(self.factory, lambda session:
                work.claim_due_work(session, owner_id=self.owner_id))
            if claim is None:
                return None
            started = time.monotonic()
            progress = resource_progress.begin_turn(claim.work_id, snapshot=claim.snapshot_id,
                partition=claim.partition_id, **await self._describe(claim))
            who = resource_progress.label(snapshot=False)
            logger.info('provider_turn_started work_id=%s snapshot_id=%s %s job_id=%s generation=%s local_slot_wait_s=%.3f claim_transaction_s=%.3f',
                claim.work_id, claim.snapshot_id, who, claim.job_id, claim.generation, admitted-entered, started-admitted)
            execution = ProviderExecution(self.factory, claim, items_at_start=getattr(progress[0], 'items', 0))
            token = _EXECUTION.set(execution)
            cancellations = execution.owner_task.cancelling()
            renewer = asyncio.create_task(self._renew(execution, execution.owner_task))
            try:
                with work.work_scope(claim):
                    async with unit_scope('planning', 'planning') as planning:
                        execution.planning_unit = planning
                        async with _turn_hold():
                            result = await self.resume_callback(claim)
                        if execution.unwaited:
                            # A held deferral a collector swallowed: its request never succeeded.
                            raise execution.defer(max(execution.unwaited.values(),
                                                      key=lambda e: e.next_eligible_at))
                        check_provider_turn()
                        if execution.drain_task is not None:
                            await asyncio.shield(execution.drain_task)
                            check_provider_turn()
                        async with self.factory() as session:
                            handed = await session.get(ProviderWork, claim.work_id)
                            if handed.state in work.TERMINAL and handed.last_reason == 'copy_handoff':
                                return {'copy_waiting': True}
                        await checkpoint_unit()
                    await run_db_transaction(self.factory, lambda session:
                        work.finish_work(session, claim, handler_returned=True))
                renewer.cancel()
                await asyncio.gather(renewer, return_exceptions=True)
                await self._settle_after_turn(claim.work_id)
                return result
            except (ProviderDeferred, ProviderTurnDeferred) as deferred:
                error = deferred.error if isinstance(deferred, ProviderTurnDeferred) else deferred
                for held in execution.unwaited.values():
                    execution.defer(held)   # siblings' held throttles: the turn waits for the latest of them
                return await self._commit_deferral(execution, error, renewer)
            except ProviderBudgetExhausted:
                await _join_provider_tasks(execution)
                with work.work_scope(claim):
                    await run_db_transaction(self.factory, lambda session:
                        work.fail_exhausted_work(session, claim))
                renewer.cancel()
                await asyncio.gather(renewer, return_exceptions=True)
                await self._settle_after_turn(claim.work_id)
                return {'provider_exhausted': True, 'provider_work_id': str(claim.work_id)}
            except asyncio.CancelledError as cancelled:
                if (cancelled.args == (_DRAIN_EXPIRED,) and execution.congestion is not None
                        and not execution.lease_lost and not self._closing):
                    return await self._commit_deferral(execution, execution.congestion, renewer)
                if execution.stalled and not execution.lease_lost and not self._closing:
                    return await self._commit_deferral(execution, execution.deferred, renewer)
                # A cancelled child propagates CancelledError without cancelling
                # this worker. Count the interrupted attempt and keep the consumer
                # alive. A real shutdown or loss of ownership takes its own path.
                if (not self._closing and not execution.lease_lost and not execution.ended
                        and execution.owner_task.cancelling() == cancellations):
                    return await self._commit_deferral(execution, ProviderDeferred(
                        None, OWNERSHIP_RETRY_S, stage='child_cancelled'), renewer,
                        failure='provider child task cancelled')
                await _join_provider_tasks(execution)
                # Only an owned nonterminal leaf can be released; user cancellation
                # wins under the same parent locks. A hard crash is lease-recovered.
                # A renewal can fail while the original lease is still valid.
                # Without a counted backoff, that leaf is immediately reclaimed
                # forever. A replacement owner or cancelled job rejects this write.
                lost = execution.lease_lost and not self._closing and not execution.stalled
                retry = OWNERSHIP_RETRY_S if lost else 0
                with suppress(work.ProviderWorkConflict):
                    await run_db_transaction(self.factory, lambda session:
                        work.suspend_current_work(session, claim,
                            next_eligible_at=datetime.now(timezone.utc) + timedelta(seconds=retry),
                            reason='renewal_failed' if lost else 'worker_interrupted',
                            progressed=_progressed(execution) if lost else False,
                            error='provider lease renewal failed' if lost else None))
                if execution.lease_lost and not self._closing:
                    return {'provider_lease_lost': True}
                raise
            except Exception as error:
                from shared.chat_catalogue import ChatCatalogueWorkLeaseMoved, ChatPublicationBusy
                if isinstance(error, ChatCatalogueWorkLeaseMoved) and not execution.lease_lost and not self._closing:
                    # Another owner or a chat-level fence holds the work for now: a counted retry after a short
                    # backoff (L10 settles it after its count and age), never a failed snapshot at once. If the
                    # provider lease itself moved, the fenced suspension raises ProviderWorkConflict and writes nothing.
                    stage = 'chat_db_busy' if isinstance(error, ChatPublicationBusy) else 'ownership_moved'
                    return await self._commit_deferral(execution, ProviderDeferred(None, OWNERSHIP_RETRY_S,
                        stage=stage), renewer, failure=_failure_text(error))
                from shared.provider_observability import workflow_error_details
                reason, locations = workflow_error_details(error)
                resource_progress.error(f'{type(error).__name__}: {reason}')
                provider_error.note(error, 'turn')
                logger.warning('provider_turn_error work_id=%s snapshot_id=%s %s job_id=%s generation=%s error_type=%s reason=%s locations=%s',
                    claim.work_id, claim.snapshot_id, who, claim.job_id, claim.generation,
                    type(error).__name__, reason, locations)
                await _join_provider_tasks(execution)   # the turn ends first: the watchdog stops cancelling it
                # The lease is left to lapse as before; count the failed attempt (LIVENESS-AUDIT L10) so a
                # turn that fails every time settles instead of retrying every ~2 min for the 7-day budget.
                with suppress(Exception):   # a moved lease or terminal leaf: nothing of ours to count
                    await run_db_transaction(self.factory, lambda session: work.record_turn(
                        session, claim, progressed=_progressed(execution), error=_failure_text(error)))
                raise
            finally:
                logger.info('provider_turn_ended work_id=%s snapshot_id=%s %s elapsed_s=%.3f',
                    claim.work_id, claim.snapshot_id, who, time.monotonic()-started)
                if execution.deferred is None:
                    # However the turn ended, a lane it left behind (abandoned by the join, or one that swallowed
                    # its cancel) must not keep sending requests and holding admission slots in its name.
                    execution.deferred = ProviderDeferred(None, 0, stage='turn_ended')
                await _join_provider_tasks(execution)
                renewer.cancel()
                await asyncio.gather(renewer, return_exceptions=True)
                _EXECUTION.reset(token)
                resource_progress.end_turn(progress)
                await provider_error.flush(self.factory, claim.snapshot_id)

    async def _describe(self, claim):
        """The claimed snapshot's resource type and name for the logs (looked up once per work on this worker)."""
        if resource_progress.known(claim.work_id):
            return {}
        try:
            async with asyncio.timeout(5), self.factory() as session:
                row = (await session.execute(select(Resource.type, Resource.display_name)
                    .join(Snapshot, Snapshot.resource_id == Resource.id)
                    .where(Snapshot.id == claim.snapshot_id))).first()
            return {'type': getattr(row[0], 'value', row[0]), 'name': row[1]} if row else {}
        except Exception:
            return {}

    async def _commit_deferral(self, execution, error, renewer, failure=None):
        """``failure``: the turn counts as one attempt without progress (LIVENESS-AUDIT L10)."""
        execution.defer(error)
        await _join_provider_tasks(execution)
        # Stop renewing before the suspension moves the lease; a renewal after it fails and
        # would cancel this turn mid-commit.
        renewer.cancel()
        await asyncio.gather(renewer, return_exceptions=True)
        error, claim = execution.deferred, execution.claim
        stage = 'turn_stalled' if execution.stalled else getattr(error, 'stage', 'provider_wait')
        progressed, stalled = _progressed(execution), execution.stalled
        await run_db_transaction(self.factory, lambda session:
            work.suspend_current_work(session, claim, next_eligible_at=error.next_eligible_at,
                reason=stage, progressed=progressed, stalled=stalled, error=failure))
        logger.info('provider_turn_deferred work_id=%s snapshot_id=%s %s stage=%s reason=%s scope=%s retry_after_s=%s next_eligible_at=%s',
            claim.work_id, claim.snapshot_id, resource_progress.label(snapshot=False), stage,
            getattr(error, 'reason', None), getattr(error, 'scope', None),
            error.retry_after, error.next_eligible_at)
        return {'provider_waiting': True, 'provider_work_id': str(claim.work_id)}

    async def _worker(self):
        while not self._closing:
            try:
                if await self.run_once() is not None:
                    continue
            except asyncio.CancelledError:
                raise
            except Exception as error:
                logger.warning('provider_turn_failed error_type=%s', type(error).__name__)
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._wake.wait(), self.poll_s)
            self._wake.clear()

    async def _settle_after_turn(self, work_id):
        """After the leaf commits, only the durable settlement receipt is retryable."""
        try:
            await self.settle_once(work_id)
        except Exception as exc:
            # settle_once releases the claim with a delay. Never report the
            # completed handler as failed or run its side effects a second time.
            logger.warning("provider_settlement_deferred work_id=%s error_type=%s", work_id, type(exc).__name__)

    async def settle_once(self, work_id=None):
        async with self.budget.permit(control=True) as slot:
            claim = await run_db_transaction(self.factory, lambda session:
                work.claim_parent_settlement(session, owner_id=self.owner_id, work_id=work_id))
            if claim is None:
                return False
            cancellations = asyncio.current_task().cancelling()
            try:
                with work.settling_parent(claim):
                    # Leave recovery time inside the 120-second claim if a callback stalls.
                    from shared import backup_settlement
                    if claim.settlement_attempt > backup_settlement.CALLBACK_LIMIT:
                        async with asyncio.timeout(60):
                            await run_db_transaction(self.factory, lambda db: backup_settlement.recover(
                                db, ProviderWork, claim.work_id, claim.owner_id, claim.generation))
                    else:
                        async def renew():
                            slot.release()  # a long one must not keep the turns' renewals waiting for control capacity
                            return await run_db_transaction(self.factory, lambda db: work.renew_parent_settlement(db, claim))
                        await backup_settlement.run_callback(self.settle_callback, claim.work_id,
                                                             backup_settlement.CALLBACK_SECONDS, renew)
            except asyncio.CancelledError:
                if self._closing or asyncio.current_task().cancelling() != cancellations:
                    raise
                logger.warning('provider_settlement_child_cancelled work_id=%s', claim.work_id)
            finally:
                await run_db_transaction(self.factory, lambda session:
                    work.release_parent_settlement(session, claim))
            return True

    async def _settle(self):
        while not self._closing:
            try:
                for _ in range(32):
                    if self._closing or not await self.settle_once():
                        break
            except asyncio.CancelledError:
                raise
            except Exception as error:
                logger.warning('provider_settlement_failed error_type=%s', type(error).__name__)
            await asyncio.sleep(max(1, self.poll_s))
