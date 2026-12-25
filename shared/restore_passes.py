"""Whole-job extra passes for restore items Microsoft throttled.

resend_on_429 (graph_ratelimit) already resends one write a bounded number of times. Past that
the item fails; at TM scale (huge mailboxes, calendars, SharePoint) a long throttle window would
leave the job PARTIAL. Here a restore loop parks such items and runs them again after the
throttle window, up to RESTORE_THROTTLE_PASSES passes in all.

Only throttle failures are re-run: Microsoft provably did not perform the write (HTTP 429, or our
limiter held it unsent). A 5xx, timeout or dropped connection may have executed the write, so a
re-run could duplicate the item: those stay failed.

    passes = ThrottlePasses(items)
    async for item in passes:              # or: async for batch in passes.each_pass()
        try:
            ...restore item...
        except Exception as e:
            if passes.retry_later(item, e):
                continue
            failed += 1
    failed += len(passes.left)             # parked, then the job was cancelled
"""
from __future__ import annotations

import asyncio
import contextvars
import os
import sys
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, List, Optional

import httpx

from shared import provider_error
from shared.graph_ratelimit import parse_retry_after
from shared.provider_admission import ProviderDeferred
from shared.provider_read import ProviderReadError

# (job_id, async () -> bool cancelled), bound once per restore job by the worker.
_JOB: contextvars.ContextVar = contextvars.ContextVar("restore_job", default=(None, None))


# Items of the bound job that reached their outcome (restored, failed or skipped). A list, so the
# engines' child tasks (which copy the context) all add to the one counter.
_DONE: contextvars.ContextVar = contextvars.ContextVar("restore_done", default=None)


# Truthy when the bound job was already RUNNING at intake: a worker restart made RabbitMQ redeliver
# it, so items the first run created are already in Microsoft. The worker binds the job's
# created_at (naive UTC): nothing the first run made is older.
_RESUMED: contextvars.ContextVar = contextvars.ContextVar("restore_resumed", default=False)
_CREATED: contextvars.ContextVar = contextvars.ContextVar("restore_created", default=None)   # jobs.created_at

# The bound job's failed items, named in jobs.result (the first FAILED_ITEMS_CAP).
_FAILED: contextvars.ContextVar = contextvars.ContextVar("restore_failed", default=None)
FAILED_ITEMS_CAP = 50
# {what was left out: [how many, the first names]}: said in the result, not a failure (Microsoft's definite answer).
_NOTED: contextvars.ContextVar = contextvars.ContextVar("restore_noted", default=None)

# Extended property stamped on every contact / event / mail a restore creates (value restore_key(item)).
# A resumed run lists the target with it expanded and skips items already there. On a mail it is the last
# write (sender, dates and every attachment are there). Never change it.
RESTORE_KEY_PROP = "String {796ecb0b-6b0f-4ab1-aba8-5cef673b224e} Name TMVaultRestoreKey"


def bind_job(job_id, cancelled: Optional[Callable[[], Awaitable[bool]]], resumed=False, created_at=None) -> None:
    """``resumed``: False, or True / the job's created_at (datetime) for a re-run."""
    _JOB.set((job_id, cancelled))
    _CREATED.set(created_at)
    _DONE.set([0])
    _RESUMED.set(resumed)
    _FAILED.set([])
    _NOTED.set({})


def restore_created_utc() -> datetime:
    """Stable timestamp for generated restore folder names across worker restarts."""
    created = _CREATED.get()
    if not isinstance(created, datetime):
        return datetime.now(timezone.utc)
    if created.tzinfo is None:
        return created.replace(tzinfo=timezone.utc)
    return created.astimezone(timezone.utc)


def restore_day() -> str:
    """'YYYY-MM-DD' (UTC) of the bound job's creation, for "Restored by TM/<day>": a run resumed after
    midnight lands in the first run's folder, not a new one (every item again)."""
    return restore_created_utc().strftime("%Y-%m-%d")


def job_resumed() -> bool:
    return bool(_RESUMED.get())


def resumed_since() -> Optional[datetime]:
    """A resumed job's created_at (UTC); None when not resumed or unknown."""
    since = _RESUMED.get()
    if not isinstance(since, datetime):
        return None
    return since if since.tzinfo else since.replace(tzinfo=timezone.utc)


def item_failed(item_id, external_id, name, reason, link=None, error=None, cause=None) -> None:
    """``link``: where the user still finds the item (a link attachment's address), never cut."""
    # ``cause``: its key in shared/exclusion_side when it is not about an answer of Microsoft.
    # ``error``: its provider_error record when it was handled earlier; else the one being handled now, if there is one.
    error = error or cause is None and provider_error.note(sys.exc_info()[1], "restore_item", item=item_id)
    failed = _FAILED.get()
    if failed is not None and len(failed) < FAILED_ITEMS_CAP:
        failed.append({"item_id": str(item_id), "external_id": external_id, "name": name,
                       "reason": str(reason or "")[:300], **({"link": link} if link else {}),
                       **({"cause": cause} if cause else {}), **provider_error.ref(error)})


def failed_items() -> list:
    return list(_FAILED.get() or [])


def item_noted(what: str, name) -> None:
    """``name`` was restored without something, or left out, and that is no failure: ``what`` in the job's result."""
    noted = _NOTED.get()
    if noted is not None:
        entry = noted.setdefault(what, [0, []])
        entry[0] += 1
        if len(entry[1]) < 5:
            entry[1].append(str(name))


def item_notes() -> list:
    """The bound job's notes, for manual_actions."""
    return [f"{n} {what}: {', '.join(names)}{f' and {n - len(names)} more' if n > len(names) else ''}."
            for what, (n, names) in (_NOTED.get() or {}).items()]


def restore_key(item_id) -> str:
    return f"{_JOB.get()[0]}:{item_id}"


def with_restore_key(payload: dict, item_id) -> dict:
    """``payload`` plus the restore-key extended property for ``item_id``: rides on the create."""
    return {**payload, "singleValueExtendedProperties": [
        *(payload.get("singleValueExtendedProperties") or []),
        {"id": RESTORE_KEY_PROP, "value": restore_key(item_id)}]}


def item_done(n: int = 1) -> None:
    """An item of the running restore/export job reached its outcome: drives the job's progress."""
    done = _DONE.get()
    if done is not None:
        done[0] += n


def items_done() -> int:
    done = _DONE.get()
    return done[0] if done is not None else 0


def progress_pct(done: int, total: int) -> int:
    """Job bar between the worker's 5% start and 100% at settle: 5..95 by items finished."""
    if total <= 0:
        return 5
    return 5 + int(90 * min(done, total) / total)


async def report_progress(job_id, total: int, write: Callable[[int, int], Awaitable[None]],
                          every: float = 15.0, heartbeat: float = 60.0) -> None:
    """Until cancelled: every ``every`` s write (pct, done) when more items finished, and log it;
    with nothing new for ``heartbeat`` s, still log that the job is working. On cancel, write the
    items finished since the last tick (else the job's count stops short, e.g. 1031 of 1050)."""
    last, quiet = 0, 0.0
    while True:
        try:
            await asyncio.sleep(every)
        except asyncio.CancelledError:
            if items_done() > last:
                await write(progress_pct(items_done(), total), items_done())
            raise
        done = items_done()
        if done > last:
            last, quiet = done, 0.0
            pct = progress_pct(done, total)
            print(f"[restore] job={job_id} progress {done}/{total} items ({pct}%)", flush=True)
            await write(pct, done)
        else:
            quiet += every
            if quiet >= heartbeat:
                quiet = 0.0
                print(f"[restore] job={job_id} working: {done}/{total} items done", flush=True)


def current_job_id():
    return _JOB.get()[0]


def is_throttle_failure(exc: BaseException) -> bool:
    """Microsoft did NOT perform the write. GraphRetryExhaustedError mixes 429 with 5xx and
    transport errors, so it is not one."""
    if isinstance(exc, ProviderDeferred):
        return True   # held unsent by the limiter
    if isinstance(exc, ProviderReadError):
        return exc.status_code == 429
    return (isinstance(exc, httpx.HTTPStatusError) and exc.response is not None
            and exc.response.status_code == 429)


def is_retryable_read_failure(exc: BaseException) -> bool:
    """A backup READ Microsoft did not serve for now: a throttle, or a 502-504 / transport give-up after the
    client's own retries (GraphRetryExhaustedError mixes them). Unlike a write, a read is safe to repeat, so
    a backup keeps the item pending and reads it again in a later pass or the next run."""
    from shared.graph_ratelimit import GraphRetryExhaustedError
    if is_throttle_failure(exc) or isinstance(exc, (GraphRetryExhaustedError, httpx.TransportError)):
        return True
    if isinstance(exc, ProviderReadError):
        return exc.status_code in (502, 503, 504)
    return (isinstance(exc, httpx.HTTPStatusError) and exc.response is not None
            and exc.response.status_code in (502, 503, 504))


def write_may_have_run(exc: BaseException) -> bool:
    """A write that failed in a way Microsoft may still have performed it: a 5xx, a timeout or a
    dropped connection (not a 429: that one provably did nothing). Resend only after checking."""
    from shared.graph_ratelimit import GraphRetryExhaustedError
    if is_throttle_failure(exc):
        return False
    if isinstance(exc, (GraphRetryExhaustedError, httpx.TransportError)):
        return True
    code = getattr(getattr(exc, "response", None), "status_code", None)
    if isinstance(exc, ProviderReadError):
        code = exc.status_code
    return isinstance(code, int) and 500 <= code < 600


def _retry_after(exc: BaseException) -> Optional[float]:
    if isinstance(exc, ProviderReadError):
        return exc.retry_after
    resp = getattr(exc, "response", None)   # a timeout / dropped connection has none
    return parse_retry_after(resp.headers.get("Retry-After")) if resp is not None else None


class ThrottlePasses:
    def __init__(self, items):
        self._items = list(items)
        self._parked: List[tuple] = []
        self._final = True   # outside a pass nothing is parked: it would never run again
        self.left: List[Any] = []

    def retry_later(self, item, exc: BaseException) -> bool:
        """True: a throttle failure, parked to run again in the next pass. False: count it failed."""
        if self._final or not is_throttle_failure(exc):
            return False
        self._parked.append((item, exc))
        return True

    async def each_pass(self):
        passes = max(1, int(os.getenv("RESTORE_THROTTLE_PASSES", "5")))
        job_id, cancelled = _JOB.get()
        batch = self._items
        for n in range(1, passes + 1):
            self._final, self._parked = n == passes, []
            yield batch
            self._final = True
            if not self._parked:
                return
            asked = [w for w in (_retry_after(e) for _, e in self._parked) if w]
            wait = min(max(asked or [float(os.getenv("RESTORE_THROTTLE_WAIT_S", "60"))]),
                       float(os.getenv("RESTORE_THROTTLE_MAX_WAIT_S", "900")))
            batch = [item for item, _ in self._parked]
            print(f"[restore] job={job_id} pass {n + 1}/{passes}: retrying {len(batch)} "
                  f"throttled items after {wait:.0f}s", flush=True)
            if await _cancelled_while_waiting(wait, cancelled):
                print(f"[restore] job={job_id} cancelled: {len(batch)} throttled items not retried", flush=True)
                self.left = batch
                return

    async def __aiter__(self):
        async for batch in self.each_pass():
            for item in batch:
                parked = len(self._parked)
                yield item
                if len(self._parked) == parked:   # the loop finished it (not parked for a later pass)
                    item_done()


async def retry_throttled(call: Callable[[], Awaitable[Any]]):
    """Await ``call()``; while Microsoft throttles it (429 / limiter hold) or answers 5xx / drops it, wait its
    Retry-After (RESTORE_THROTTLE_WAIT_S if none, at most RESTORE_THROTTLE_MAX_WAIT_S) and call again, up to
    RESTORE_THROTTLE_PASSES calls; then raise the last error. For steps that are safe to repeat (look up
    before create), e.g. resolving a restore's target folder — the step every item of that folder needs."""
    passes = max(1, int(os.getenv("RESTORE_THROTTLE_PASSES", "5")))
    for attempt in range(passes):
        try:
            return await call()
        except Exception as exc:
            if attempt == passes - 1 or not (is_throttle_failure(exc) or write_may_have_run(exc)
                                             or is_retryable_read_failure(exc)):
                raise
            wait = min(_retry_after(exc) or float(os.getenv("RESTORE_THROTTLE_WAIT_S", "60")),
                       float(os.getenv("RESTORE_THROTTLE_MAX_WAIT_S", "900")))
            print(f"[restore] job={current_job_id()} throttled ({type(exc).__name__}); retrying in {wait:.0f}s "
                  f"({attempt + 1}/{passes - 1})", flush=True)
            if await _cancelled_while_waiting(wait, _JOB.get()[1]):
                raise


async def _cancelled_while_waiting(seconds: float, cancelled) -> bool:
    while True:
        if cancelled is not None and await cancelled():
            return True
        if seconds <= 0:
            return False
        step = min(seconds, 15.0)
        await asyncio.sleep(step)
        seconds -= step
