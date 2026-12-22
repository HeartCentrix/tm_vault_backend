"""Graph API rate-limit policy — central retry / backoff / pacing brain.

One `RateLimitPolicy` instance per GraphClient. Owns the decision of how
long to sleep after a 429/503 and when to give up and raise so the
RabbitMQ redeliver path can resume.

Spec: docs/superpowers/specs/2026-04-19-graph-api-throttle-hardening-design.md
"""
from __future__ import annotations

import asyncio
import email.utils
import logging
import math
import os
from contextlib import asynccontextmanager
from collections import deque
import random
import time
from dataclasses import dataclass, field
from typing import List, Optional

logger = logging.getLogger(__name__)


def retry_wait(status: Optional[int], retry_after: Optional[float], attempt: int) -> float:
    """Throttling (429, or 503 carrying Retry-After) honours the server and backs off.
    A Microsoft server error is not load: retry after a short fixed wait, never above 10 s."""
    if status is None:
        # No response at all (dropped connection): network trouble, back off.
        return float(2 ** min(attempt, 5))
    if status == 429 or (status == 503 and retry_after is not None):
        # Never faster than the backoff floor: Teams sends Retry-After 0 and throttles again.
        return float(max(retry_after or 0, 2 ** min(attempt, 5)))
    return min(float(retry_after if retry_after is not None else 2), 10.0)


async def resend_on_429(send):
    """Send a write to Microsoft; on 429 (Microsoft did not run it), or when the shared limiter holds
    it unsent in a cooldown (ProviderDeferred), wait the asked time and send again.

    Bounded so a throttle can never become a loop: at most GRAPH_WRITE_429_RETRIES resends, and
    only while the wait asked for is <= GRAPH_WRITE_MAX_WAIT_S; past either, the 429 response is
    returned for the caller to fail on. Any other status is returned at once (never resent).
    ``send`` is a zero-arg coroutine factory returning an httpx-style response."""
    from shared.provider_admission import ProviderDeferred
    retries = int(os.getenv("GRAPH_WRITE_429_RETRIES", "8"))
    max_wait = float(os.getenv("GRAPH_WRITE_MAX_WAIT_S", "900"))  # TM scale: sit out cooldowns up to 15 min
    for attempt in range(retries + 1):
        try:
            resp = await send()
        except ProviderDeferred as held:
            # The shared limiter held the write in a Microsoft cooldown: it was never sent.
            if attempt == retries or (held.retry_after or 0.0) > max_wait:
                raise
            await asyncio.sleep(held.retry_after or 5.0)
            continue
        if resp.status_code != 429 or attempt == retries:
            return resp
        delay = parse_retry_after(resp.headers.get("Retry-After"))
        delay = 5.0 if delay is None else delay
        if delay > max_wait:
            return resp
        await asyncio.sleep(delay)
    return resp


def parse_retry_after(header_value: Optional[str]) -> Optional[float]:
    """Parse a Retry-After header value (seconds-int OR HTTP-date).

    Returns seconds-to-wait as float, or None if the value is missing /
    unparseable. Microsoft Graph always sends seconds today, but the HTTP
    spec allows dates — we handle both so a future format change doesn't
    silently crash the worker.
    """
    if header_value is None:
        return None
    raw = header_value.strip()
    if not raw:
        return None
    try:
        return float(int(raw))
    except ValueError:
        pass
    # Try HTTP-date.
    try:
        dt = email.utils.parsedate_to_datetime(raw)
        if dt is None:
            return None
        delta = dt.timestamp() - time.time()
        return max(delta, 0.0)
    except (TypeError, ValueError):
        return None


def jittered(base_seconds: float, ratio: float) -> float:
    """Apply uniform ±ratio jitter.

    Result is `base * uniform(1 - ratio, 1 + ratio)`. Caps at 0 so we never
    return negative sleep.
    """
    if ratio <= 0:
        return base_seconds
    factor = 1.0 + random.uniform(-ratio, ratio)
    return max(base_seconds * factor, 0.0)


@dataclass
class BackoffWalker:
    """Walks a configured sleep-sequence, tracks cumulative wait, loops on exhaustion.

    Used when 429/503 arrives without a Retry-After header. Each call to
    `.next()` returns the next jittered sleep duration and records it so
    callers can check `.exceeded_cumulative_cap()` before sleeping again.
    `.ask()` / `.settle()` is the same for a wait the caller may skip.
    """

    sequence: List[int]
    jitter_ratio: float = 0.2
    _index: int = field(default=0, init=False)
    _cumulative: float = field(default=0.0, init=False)
    _asked: Optional[tuple] = field(default=None, init=False)   # (wait, is a step, asked at): not settled yet

    def next(self) -> float:
        if not self.sequence:
            return 0.0
        base = float(self.sequence[self._index % len(self.sequence)])
        self._index += 1
        wait = jittered(base, self.jitter_ratio)
        self._cumulative += wait
        return wait

    def ask(self, wait: Optional[float] = None) -> float:
        """The wait to ask for now: ``wait`` (the server's own) or the next step. Charged by settle()."""
        step = wait is None
        if step:
            wait = jittered(float(self.sequence[self._index % len(self.sequence)]), self.jitter_ratio) \
                if self.sequence else 0.0
        self._asked = (wait, step, time.monotonic())
        return wait

    def settle(self) -> None:
        """Charge the last asked wait with the time that really passed since, at most the wait itself. A caller
        that changed app instead, or slept less, did not wait: 509 skipped sleeps spent 14,400 s of budget in
        98 s and 7 mail folders were given up (dev tenant 2026-12-22). A skipped step is asked again."""
        if self._asked is None:
            return
        (wait, step, asked_at), self._asked = self._asked, None
        waited = min(wait, time.monotonic() - asked_at)
        self._cumulative += waited
        if step and waited >= wait - 0.1:   # a timer may fire a clock tick early
            self._index += 1

    def cumulative_wait(self) -> float:
        return self._cumulative

    def exceeded_cumulative_cap(self, cap_seconds: float) -> bool:
        return self._cumulative >= cap_seconds

    def reset(self) -> None:
        self._index = 0
        self._cumulative = 0.0


class HostThrottle:
    """Admission for one throttled host (SharePoint REST): SharePoint throttles the app across
    the whole tenant, so one 429 pauses every request to the host, and in-flight requests adapt
    (halve once per throttle window, grow back on success, never above the configured ceiling).

    ``shared`` (optional, async ``get()``/``put(deadline)``) spreads the pause to other processes.
    It fails open to the local pause: a coordinator outage must not stop backups."""

    _SYNC_EVERY = 1.0
    _SHARED_OUTAGE_BACKOFF = 60.0

    def __init__(self, max_concurrency: int, shared=None):
        self.max = max(1, int(max_concurrency))
        self.limit = float(self.max)
        self.in_flight = 0
        self.paused_until = 0.0  # epoch seconds, comparable across processes
        self._shared = shared
        self._shared_down_until = 0.0
        self._next_sync = 0.0
        self._cond = asyncio.Condition()

    def _shared_up(self) -> bool:
        return self._shared is not None and time.time() >= self._shared_down_until

    def _shared_failed(self, exc: Exception) -> None:
        self._shared_down_until = time.time() + self._SHARED_OUTAGE_BACKOFF
        logging.getLogger(__name__).warning("host_throttle_shared_unavailable error=%s", type(exc).__name__)

    async def _sync(self) -> None:
        now = time.time()
        if not self._shared_up() or now < self._next_sync:
            return
        self._next_sync = now + self._SYNC_EVERY
        try:
            deadline = await self._shared.get()
        except Exception as exc:
            self._shared_failed(exc)
            return
        if deadline:
            self.paused_until = max(self.paused_until, float(deadline))

    async def _wait_pause(self) -> None:
        await self._sync()
        deadline = self.paused_until
        while deadline > time.time():
            await asyncio.sleep(deadline - time.time())
            if self.paused_until <= deadline:
                return
            deadline = self.paused_until

    @asynccontextmanager
    async def slot(self):
        while True:
            await self._wait_pause()
            async with self._cond:
                if self.in_flight < int(self.limit):
                    self.in_flight += 1
                    break
                await self._cond.wait()
        try:
            yield
        finally:
            async with self._cond:
                self.in_flight -= 1
                self._cond.notify_all()

    async def throttled(self, seconds: float) -> None:
        now = time.time()
        if now >= self.paused_until:
            self.limit = max(1.0, self.limit / 2)
        self.paused_until = max(self.paused_until, now + max(0.0, seconds))
        if self._shared_up():
            try:
                await self._shared.put(self.paused_until)
            except Exception as exc:
                self._shared_failed(exc)

    def succeeded(self) -> None:
        self.limit = min(float(self.max), self.limit + 1.0 / self.limit)


class AsyncTokenBucket:
    """Token bucket pacing, asyncio-safe, priority-aware.

    Tokens accrue at `rate_per_sec`. `acquire()` blocks until one is
    available. `capacity` allows short bursts up to that many tokens.

    rate_per_sec=0 disables pacing — `acquire()` always returns
    immediately. This is the degraded-mode fallback so turning a pace
    knob to 0 in env disables it without code changes.

    Waiting priorities receive positive weighted round-robin shares (1..8).
    Higher priority receives more turns; sustained urgent traffic cannot
    starve a normal waiter. Within each priority, arrivals remain FIFO.
    """

    def __init__(self, rate_per_sec: float, capacity: int = 1):
        self._rate = max(rate_per_sec, 0.0)
        self._capacity = max(capacity, 1)
        self._tokens = float(self._capacity)
        self._last_refill = time.monotonic()
        # Condition wraps an internal Lock; all state under _cond.
        self._cond = asyncio.Condition()
        self._waiting = {}
        self._turns = tuple(p for p in range(7, -1, -1) for _ in range(p + 1))
        self._turn = 0

    def _next_waiter(self):
        for offset in range(len(self._turns)):
            turn = (self._turn + offset) % len(self._turns)
            queue = self._waiting.get(self._turns[turn])
            if queue:
                return queue[0], turn
        return None, self._turn

    def _refill_tokens(self) -> None:
        """Advance the token count based on monotonic time elapsed.
        Caller MUST hold the condition lock."""
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(
            self._capacity, self._tokens + elapsed * self._rate
        )
        self._last_refill = now

    async def acquire(self, cost: float = 1.0, priority: int = 0) -> None:
        """Wait for a real token and a fair turn; cancellation leaves no waiter.

        A provider turn waits at most PROVIDER_PACE_WAIT_S, then defers with a log line. The
        per-app bucket is shared by every client on the app in this process: on fresh-1, mail
        attachment 429s held it at the 0.25/s floor behind a FIFO of mail waiters, and an
        archive turn sat silently in that queue for 56 min with its lease renewed."""
        if not math.isfinite(cost) or cost <= 0 or cost > self._capacity:
            raise ValueError("pacing cost must fit capacity")
        if self._rate <= 0:
            return
        from shared.provider_runtime import current_execution, defer_provider
        if current_execution() is None:
            return await self._acquire(cost, priority)
        bound = float(os.getenv("PROVIDER_PACE_WAIT_S", "60"))
        try:
            async with asyncio.timeout(bound) as timer:
                return await self._acquire(cost, priority)
        except TimeoutError:
            if not timer.expired():
                raise
        from shared.provider_admission import ProviderDeferred
        logger.warning("provider_pace_wait_deferred waited_s=%.1f rate_per_s=%.2f queued=%d",
            bound, self._rate, sum(len(q) for q in self._waiting.values()))
        defer_provider(ProviderDeferred(None, 30, stage="app_pace_wait"))

    async def _acquire(self, cost: float, priority: int) -> None:
        priority = min(7, max(0, int(priority)))
        ticket = object()
        async with self._cond:
            queue = self._waiting.setdefault(priority, deque())
            queue.append(ticket)
            try:
                while True:
                    self._refill_tokens()
                    selected, turn = self._next_waiter()
                    if selected is ticket and self._tokens >= cost:
                        self._tokens -= cost
                        self._turn = (turn + 1) % len(self._turns)
                        return
                    wait = max((cost - self._tokens) / self._rate, 0.01)
                    # In-task timeout, not wait_for: on 3.11 wait_for runs cond.wait() as its own task and
                    # can swallow a cancel, wedging the lock (fresh-1 2026-12-05: a mail turn hung 2 h).
                    try:
                        async with asyncio.timeout(wait):
                            await self._cond.wait()
                    except TimeoutError:
                        pass
            finally:
                queue.remove(ticket)
                if not queue:
                    del self._waiting[priority]
                self._cond.notify_all()

    def rate(self) -> float:
        return self._rate


@dataclass
class PolicyAction:
    """Decision returned by RateLimitPolicy for one response."""
    should_sleep: bool
    sleep_seconds: float
    exhausted: bool
    reason: str


class RateLimitPolicy:
    """Per-stream retry + pacing state machine.

    Call `.decide(status_code, retry_after)` after every Graph response.
    Returns a `PolicyAction` telling the caller whether to sleep, for
    how long, or to raise because the cumulative cap is exhausted.

    Pacing is enforced separately via the bucket properties. Callers are
    expected to `await policy.stream_bucket.acquire()` and
    `await policy.app_bucket.acquire()` BEFORE every request.
    """

    def __init__(
        self,
        *,
        stream_rate: float,
        app_rate: float,
        throttle_sequence: List[int],
        transient_sequence: List[int],
        jitter_ratio: float,
        cumulative_cap_s: float,
        stream_capacity: int = 1,
        app_capacity: int = 1,
    ):
        self.stream_bucket = AsyncTokenBucket(stream_rate, stream_capacity)
        self.app_bucket = AsyncTokenBucket(app_rate, app_capacity)
        self._throttle_walker = BackoffWalker(throttle_sequence, jitter_ratio)
        self._transient_walker = BackoffWalker(transient_sequence, jitter_ratio)
        self._cumulative_cap = cumulative_cap_s

    def for_operation(self):
        """Share pacing buckets, but never retry counters between operations."""
        import copy
        operation = copy.copy(self)
        operation._throttle_walker = BackoffWalker(
            list(self._throttle_walker.sequence), self._throttle_walker.jitter_ratio)
        operation._transient_walker = BackoffWalker(
            list(self._transient_walker.sequence), self._transient_walker.jitter_ratio)
        return operation

    def decide(
        self, *, status_code: int, retry_after: Optional[str]
    ) -> PolicyAction:
        if status_code in (429, 503):
            walker = self._throttle_walker
            walker.settle()
            parsed = parse_retry_after(retry_after)
            if parsed is not None:
                parsed = max(parsed, 1.0)   # Retry-After 0 would never spend the budget
            wait = walker.ask(parsed)
            exhausted = walker.cumulative_wait() + wait >= self._cumulative_cap
            if parsed is not None:
                # Trust the server. Still count it toward the cumulative cap.
                if exhausted:
                    return PolicyAction(
                        should_sleep=False, sleep_seconds=0.0,
                        exhausted=True,
                        reason=f"cumulative-cap-hit-after-retry-after-{parsed}s",
                    )
                return PolicyAction(
                    should_sleep=True, sleep_seconds=parsed,
                    exhausted=False, reason=f"retry-after-{parsed}s",
                )
            if exhausted:
                return PolicyAction(
                    should_sleep=False, sleep_seconds=0.0,
                    exhausted=True, reason=f"cumulative-cap-hit-at-{wait:.0f}s",
                )
            return PolicyAction(
                should_sleep=True, sleep_seconds=wait,
                exhausted=False, reason=f"backoff-{wait:.0f}s",
            )
        return PolicyAction(
            should_sleep=False, sleep_seconds=0.0,
            exhausted=False, reason=f"no-sleep-for-{status_code}",
        )

    def decide_transient_error(self) -> PolicyAction:
        wait = self._transient_walker.next()
        if self._transient_walker.exceeded_cumulative_cap(self._cumulative_cap):
            return PolicyAction(
                should_sleep=False, sleep_seconds=0.0,
                exhausted=True, reason="cumulative-cap-hit-transient",
            )
        return PolicyAction(
            should_sleep=True, sleep_seconds=wait,
            exhausted=False, reason=f"transient-backoff-{wait:.0f}s",
        )

    def reset_on_success(self) -> None:
        """Reset walkers after a clean response. Cumulative cap stays in place."""
        self._throttle_walker.settle()
        self._throttle_walker._index = 0
        self._transient_walker._index = 0


class GraphRetryExhaustedError(Exception):
    """Cumulative-wait cap hit on a stream. Caller should raise, let
    RabbitMQ redeliver, and the next worker resumes from checkpoint.
    ``answer``: Microsoft's last one, for provider_error (not ``response``: callers read a status there as a verdict)."""

    def __init__(self, *args, answer=None):
        super().__init__(*args)
        self.answer = answer
