"""Per-resource backup progress in the worker logs, so `docker logs` alone answers what each running
resource is doing: one ``resource_progress`` line per running resource every
RESOURCE_PROGRESS_INTERVAL_S, ``resource_stalled`` (WARNING) once nothing moved for RESOURCE_STALL_S,
and one ``resource_done`` line when its snapshot settles.

Fed from shared choke points (the provider turn, throttle waits, every Graph response, list pages,
snapshot_items inserts) through a ContextVar the turn sets, so handlers pass nothing. Every hook
swallows its own errors and is O(1): logging must never break or slow a backup.
"""
from __future__ import annotations
import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
import functools
import json
import logging
import os
import re
import time

logger = logging.getLogger(__name__)

_CURRENT = ContextVar('resource_progress', default=None)
# Work id -> Entry. Kept between turns of the same work on this worker so counters add up across
# deferrals; dropped by resource_done or after an hour without a turn.
_ENTRIES = {}
_REPORTED = {}   # snapshot ids already summarised (partition siblings settle the same snapshot)
_URL = re.compile(r'https?://\S+')
_IDLE_DROP_S = 3600


def _env(name, default):
    try:
        return float(os.getenv(name, default))
    except ValueError:
        return float(default)


def _safe(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception:
            return None
    return wrapper


@dataclass
class Entry:
    key: str
    type: str = '?'
    name: str = '?'
    snapshot: str = ''
    partition: str = ''
    step: str = 'start'
    api: str = ''
    turn_started: float | None = None   # None between turns
    last_progress: float = field(default_factory=time.monotonic)
    alive_until: float = 0.0   # end of the latest throttle/admission wait: the turn watchdog's clock, not progress
    long_statements: int = 0   # long_statement()s open in this turn
    last_seen: float = field(default_factory=time.monotonic)
    turns: int = 0
    requests: int = 0
    pages: int = 0
    fetched: int = 0
    items: int = 0
    bytes: int = 0
    done: int | None = None
    total: int | None = None
    throttle_waits: int = 0
    throttle_wait_s: float = 0.0
    admission_waits: int = 0
    admission_wait_s: float = 0.0
    pace_wait_s: float = 0.0   # our own per-route pacing (chat token buckets), not Microsoft's
    errors: int = 0
    last_error: str = ''


def current():
    return _CURRENT.get()


def known(key):
    return str(key) in _ENTRIES


def _clean(text, limit=160):
    return _URL.sub('<url>', str(text)).replace('\n', ' ')[:limit]


def label(entry=None, *, snapshot=True):
    """``type=.. name=".." snapshot=..`` of the current (or given) resource, '' outside one."""
    entry = entry or _CURRENT.get()
    if entry is None:
        return ''
    text = f'type={entry.type} name={json.dumps(entry.name, ensure_ascii=False)}'
    text += f' snapshot={entry.snapshot}' if snapshot else ''
    return text + (f' partition={entry.partition}' if entry.partition else '')


def begin_turn(key, *, snapshot, partition=None, type=None, name=None):
    """Make ``key``'s entry current for this turn and every task it starts; pass the result to end_turn."""
    entry = None
    try:
        key = str(key)
        entry = _ENTRIES.get(key) or _ENTRIES.setdefault(key, Entry(key))
        entry.snapshot, entry.partition = str(snapshot), str(partition) if partition else ''
        entry.type, entry.name = str(type or entry.type), str(name or entry.name)
        entry.turn_started = entry.last_progress = entry.last_seen = time.monotonic()
        entry.turns += 1
        entry.step, entry.done, entry.total = 'start', None, None   # handlers restate these each turn
    except Exception:
        entry = None
    return entry, _CURRENT.set(entry)


def end_turn(handle):
    entry, token = handle
    _CURRENT.reset(token)
    if entry is not None:
        entry.turn_started, entry.last_seen = None, time.monotonic()


def _moved(entry):
    entry.last_progress = time.monotonic()


@_safe
def progress(step=None, *, items=0, bytes=0, done=None, total=None, advance=0):
    """A handler's own progress point: phase, stored items/bytes, done of total (``advance`` adds to done)."""
    entry = _CURRENT.get()
    if entry is None:
        return
    if step:
        entry.step = str(step)
    entry.items += int(items or 0)
    entry.bytes += int(bytes or 0)
    if advance:
        entry.done = (entry.done or 0) + int(advance)
    elif done is not None:
        entry.done = int(done)
    if total is not None:
        entry.total = int(total)
    _moved(entry)


@_safe
def stored(items, bytes=0):
    progress(items=items, bytes=bytes)


def _api(path):
    # Path only (query strings carry delta/skip tokens); ids, mailbox addresses and long keys dropped.
    keep = [s for s in str(path).split('?')[0].split('/')
            if s and s not in ('v1.0', 'beta') and len(s) < 24 and '@' not in s and not re.search(r'\d{4}', s)]
    return '/'.join(keep[-4:])


@_safe
def response(status, path=''):
    """Every provider HTTP response: a 2xx/3xx/404 is the resource moving."""
    entry = _CURRENT.get()
    if entry is None:
        return
    entry.requests += 1
    if path:
        entry.api = _api(path)
    if int(status) < 400 or int(status) == 404:
        _moved(entry)


@_safe
def counted(reply):
    """``response`` for an httpx reply, once: a client's response hook and our admission may both see it."""
    if not reply.extensions.get('resource_counted'):
        reply.extensions['resource_counted'] = True
        response(reply.status_code, reply.request.url.path)


@_safe
def page(data):
    """One list page read (``value`` rows) — a contacts delta walk shows its count growing."""
    entry = _CURRENT.get()
    if entry is None:
        return
    entry.pages += 1
    entry.fetched += len(data.get('value') or ()) if isinstance(data, dict) else 0
    _moved(entry)


@_safe
def throttled(wait_s):
    """A Microsoft throttle (429/503 Retry-After) slept out for this resource."""
    entry = _CURRENT.get()
    if entry is not None:
        alive_for(wait_s)
        entry.throttle_waits += 1
        entry.throttle_wait_s += max(0.0, float(wait_s))


@_safe
def alive_for(wait_s):
    """A wait that is not a stall (Microsoft's Retry-After, our own admission, a carry slot): the turn
    watchdog counts the resource as alive until it ends. Steady throttling must never strike a turn."""
    entry = _CURRENT.get()
    if entry is not None:
        entry.alive_until = max(entry.alive_until, time.monotonic() + max(0.0, float(wait_s)))


@contextmanager
def long_statement():
    """A DB statement that may legitimately run longer than PROVIDER_TURN_STALL_S (an inline carry-forward
    INSERT...SELECT with COPY_WORK_ENABLED=false; one over an hour is on record): while it runs the turn
    watchdog's bound is the database's statement backstop (provider_runtime._statement_bound). Counted, not
    saved and restored, so concurrent lanes cannot shorten each other's bound."""
    entry = _CURRENT.get()
    if entry is None:
        yield
        return
    entry.long_statements += 1
    try:
        yield
    finally:
        entry.long_statements -= 1
        _moved(entry)   # the statement ended: silence is measured from here


def idle_s(entry, now=None):
    """Seconds since ``entry`` last moved or ended a wait; the turn watchdog's stall clock."""
    return (time.monotonic() if now is None else now) - max(entry.last_progress, entry.alive_until)


@_safe
def admission_wait(wait_s):
    """A wait for our own provider admission (rate window / shared slots)."""
    entry = _CURRENT.get()
    if entry is not None:
        entry.admission_waits += 1
        entry.admission_wait_s += max(0.0, float(wait_s))


@_safe
def paced(wait_s):
    """A wait for our own request pacing (chat route token buckets)."""
    entry = _CURRENT.get()
    if entry is not None:
        entry.pace_wait_s += max(0.0, float(wait_s))


@_safe
def error(reason):
    entry = _CURRENT.get()
    if entry is not None:
        entry.errors += 1
        entry.last_error = _clean(reason)


def _line(entry, now):
    done = '?' if entry.done is None else entry.done
    total = '?' if entry.total is None else entry.total
    text = (f'{label(entry)} step={entry.step} api={entry.api or "-"} requests={entry.requests} '
            f'pages={entry.pages} fetched={entry.fetched} items={entry.items} bytes={entry.bytes} '
            f'done/total={done}/{total} since_last_progress_s={now - entry.last_progress:.0f} '
            f'throttle_waits={entry.throttle_waits} throttle_wait_s={entry.throttle_wait_s:.0f} '
            f'admission_waits={entry.admission_waits} admission_wait_s={entry.admission_wait_s:.0f} '
            f'errors={entry.errors} turn_age_s={now - entry.turn_started:.0f}')
    return text + (f' last_error={json.dumps(entry.last_error, ensure_ascii=False)}' if entry.last_error else '')


def emit(now=None):
    """One line per resource with a running turn on this worker; drops long-idle entries."""
    now = time.monotonic() if now is None else now
    stall_s = _env('RESOURCE_STALL_S', 300)
    for key, entry in list(_ENTRIES.items()):
        if entry.turn_started is None:
            if now - entry.last_seen > _IDLE_DROP_S:
                _ENTRIES.pop(key, None)
            continue
        if stall_s > 0 and now - entry.last_progress >= stall_s:
            logger.warning('resource_stalled %s', _line(entry, now))
        else:
            logger.info('resource_progress %s', _line(entry, now))


async def heartbeat():
    interval = _env('RESOURCE_PROGRESS_INTERVAL_S', 60)
    if interval <= 0:
        return
    while True:
        await asyncio.sleep(interval)
        try:
            emit()
        except Exception as exc:
            logger.debug('resource_progress_emit_failed error_type=%s', type(exc).__name__)


_LEVELS = {'COMPLETED': logging.INFO, 'SKIPPED': logging.INFO, 'PARTIAL': logging.WARNING}


@_safe
def done(snapshot, resource=None):
    """``resource_done`` for a settled snapshot, once per snapshot per worker. PARTIAL logs at WARNING
    and FAILED at ERROR, each with the reason the snapshot recorded.
    ponytail: throttle/error totals cover this worker's turns only; turns on other workers log their own."""
    sid = str(snapshot.id)
    if sid in _REPORTED:
        return
    status = str(getattr(snapshot.status, 'value', snapshot.status))
    entries = [e for e in list(_ENTRIES.values()) if e.snapshot == sid]
    for e in entries:
        _ENTRIES.pop(e.key, None)
    rtype = getattr(getattr(resource, 'type', None), 'value', getattr(resource, 'type', None))
    rtype = rtype or next((e.type for e in entries), '?')
    name = getattr(resource, 'display_name', None) or next((e.name for e in entries), '?')
    extra = snapshot.extra_data or {}
    reason = extra.get('failure_reason') or extra.get('degraded_reason') or extra.get('error') or ''
    if status in ('PARTIAL', 'FAILED') and not reason:
        reason = 'none recorded'
    duration = snapshot.duration_secs
    if duration is None and snapshot.started_at and snapshot.completed_at:
        duration = (snapshot.completed_at - snapshot.started_at).total_seconds()
    logger.log(_LEVELS.get(status, logging.ERROR),
        'resource_done type=%s name=%s snapshot=%s status=%s items=%s bytes=%s duration_s=%s turns=%d '
        'throttle_waits=%d throttle_wait_s=%.0f errors=%d reason=%s',
        rtype, json.dumps(str(name), ensure_ascii=False), sid, status, snapshot.item_count or 0,
        snapshot.bytes_total or 0, '?' if duration is None else f'{float(duration):.0f}',
        sum(e.turns for e in entries), sum(e.throttle_waits for e in entries),
        sum(e.throttle_wait_s for e in entries), sum(e.errors for e in entries),
        json.dumps(_clean(reason, 300), ensure_ascii=False) if reason else '-')
    if len(_REPORTED) > 10000:
        _REPORTED.clear()
    _REPORTED[sid] = None


_RECORD_SQL = """UPDATE snapshots SET extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) || jsonb_build_object(
    CAST(:key AS text), (SELECT COALESCE(jsonb_agg(e ORDER BY n), '[]'::jsonb) FROM jsonb_array_elements(
        COALESCE(extra_data::jsonb -> CAST(:key AS text), '[]'::jsonb) || jsonb_build_array(CAST(:entry AS jsonb)))
        WITH ORDINALITY t(e, n) WHERE n > jsonb_array_length(COALESCE(extra_data::jsonb -> CAST(:key AS text), '[]'::jsonb)) + 1 - :cap),
    CAST(:key AS text) || '_dropped', COALESCE((extra_data::jsonb ->> (CAST(:key AS text) || '_dropped'))::int, 0)
        + GREATEST(jsonb_array_length(COALESCE(extra_data::jsonb -> CAST(:key AS text), '[]'::jsonb)) + 1 - :cap, 0)))::json
    WHERE id = CAST(:sid AS uuid)"""


async def record(session_factory, snapshot_id, key, entry, cap):
    """Append ``entry`` to the list snapshots.extra_data[key], keeping the newest ``cap``; ``<key>_dropped``
    counts the rest. One atomic jsonb statement (other writers keep their keys), its own short transaction,
    5 s lock wait at most. Durable diagnostics: worker logs rotate (TM 2026-12-22). Never fails the caller."""
    try:
        import asyncio
        from sqlalchemy import text
        async with asyncio.timeout(10), session_factory() as session:
            await session.execute(text("SET LOCAL lock_timeout = '5s'"))
            await session.execute(text(_RECORD_SQL), {"sid": str(snapshot_id), "key": key, "cap": max(1, int(cap)),
                                                      "entry": json.dumps(entry, default=str)})
            await session.commit()
    except Exception as exc:
        logger.warning('diagnostic_record_failed key=%s snapshot=%s error=%s', key, snapshot_id, type(exc).__name__)


_DONE_ONCE_SQL = {
    table: ("UPDATE " + table + " SET continuation = (COALESCE(continuation::jsonb, '{}'::jsonb) "
            "|| '{\"progress_done_logged\": true}'::jsonb)::json WHERE id = CAST(:id AS uuid) "
            "AND COALESCE(continuation::jsonb ->> 'progress_done_logged', '') <> 'true' RETURNING id")
    for table in ('provider_work', 'copy_workflows')
}


async def first_done(session_factory, table, row_id):
    """True for the one caller that claims ``row_id``'s resource_done line: every worker's settlement
    sweep re-settles a finished resource until its batch job ends (tmv-a 2026-12-10: 6 copies each).
    A failed claim returns True: a duplicate line beats a missing one."""
    try:
        from sqlalchemy import text
        async with session_factory.begin() as session:
            return (await session.execute(text(_DONE_ONCE_SQL[table]), {'id': str(row_id)})).first() is not None
    except Exception:
        return True
