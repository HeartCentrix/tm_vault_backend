"""Whole-job extra passes for restore items Microsoft throttled (shared/restore_passes.py).

A throttle failure is one where Microsoft provably did NOT perform the write (HTTP 429, or our
limiter held the request unsent): only those are re-run. 5xx / timeouts / transport errors may
have executed, so re-running them could duplicate the item: they are never retried."""
import asyncio
import httpx
import pytest

from shared import restore_passes as rp
from shared.graph_ratelimit import GraphRetryExhaustedError
from shared.provider_admission import ProviderDeferred
from shared.provider_read import ProviderReadError


def _http(status, retry_after=None):
    req = httpx.Request("POST", "https://graph.microsoft.com/v1.0/x")
    headers = {"Retry-After": retry_after} if retry_after is not None else {}
    return httpx.HTTPStatusError(str(status), request=req,
                                 response=httpx.Response(status, headers=headers, request=req))


@pytest.fixture
def waits(monkeypatch):
    waited = []

    async def _sleep(s):
        waited.append(s)
    monkeypatch.setattr(rp.asyncio, "sleep", _sleep)
    monkeypatch.delenv("RESTORE_THROTTLE_PASSES", raising=False)
    return waited


def test_throttle_failure_definition():
    assert rp.is_throttle_failure(_http(429))
    assert rp.is_throttle_failure(ProviderDeferred(None, 30))
    assert rp.is_throttle_failure(ProviderReadError("x", status=429))
    for not_safe in (_http(500), _http(503, "5"), _http(504), _http(400), httpx.ReadTimeout("t"),
                     httpx.ConnectError("c"), ProviderReadError("x", status=503),
                     GraphRetryExhaustedError("cap"), RuntimeError("429"), ValueError()):
        assert not rp.is_throttle_failure(not_safe), not_safe


async def _restore(items, outcomes, waits_unused=None):
    """Sequential restore loop as the workers write it: outcomes[item] is a list of results per try."""
    tries = {i: 0 for i in items}
    done, failed = [], []
    passes = rp.ThrottlePasses(items)
    async for item in passes:
        result = outcomes[item][tries[item]]
        tries[item] += 1
        try:
            if isinstance(result, BaseException):
                raise result
            done.append(item)
        except Exception as e:
            if passes.retry_later(item, e):
                continue
            failed.append(item)
    failed += passes.left
    return done, failed, tries


async def test_only_throttled_items_run_again_and_counts_end_clean(waits):
    outcomes = {"a": ["ok"], "b": [_http(429, "7"), "ok"], "c": [_http(500)],
                "d": [ProviderDeferred(None, 12), "ok"]}
    done, failed, tries = await _restore(list(outcomes), outcomes)
    assert sorted(done) == ["a", "b", "d"] and failed == ["c"]
    assert tries == {"a": 1, "b": 2, "c": 1, "d": 2}      # the 5xx item is never re-sent
    assert waits == [12]                                  # the longest Retry-After asked for


async def test_passes_are_bounded(waits, monkeypatch):
    monkeypatch.setenv("RESTORE_THROTTLE_PASSES", "3")
    outcomes = {"a": [_http(429, "1")] * 5}
    done, failed, tries = await _restore(["a"], outcomes)
    assert (done, failed, tries["a"]) == ([], ["a"], 3)


async def test_wait_is_capped_and_defaulted(waits, monkeypatch):
    await _restore(["a"], {"a": [_http(429, "9999"), "ok"]})
    first = sum(waits)
    await _restore(["a"], {"a": [_http(429), "ok"]})      # no Retry-After
    assert (first, sum(waits) - first) == (900, 60)


async def test_cancelled_job_stops_retrying(waits):
    async def cancelled():
        return True
    rp.bind_job("job-1", cancelled)
    try:
        outcomes = {"a": [_http(429), "ok"], "b": ["ok"]}
        done, failed, tries = await _restore(["a", "b"], outcomes)
    finally:
        rp.bind_job(None, None)
    assert (done, failed, tries["a"]) == (["b"], ["a"], 1)


async def test_batch_form_for_concurrent_engines(waits):
    seen = []
    passes = rp.ThrottlePasses(["a", "b"])
    async for batch in passes.each_pass():
        seen.append(list(batch))
        for item in batch:
            if item == "a" and len(seen) == 1:
                assert passes.retry_later(item, _http(429, "2"))
    assert seen == [["a", "b"], ["a"]] and passes.left == []


def test_retry_later_outside_a_pass_never_parks_an_item():
    assert not rp.ThrottlePasses(["a"]).retry_later("a", _http(429))


async def test_tm_scale_default_is_five_passes(waits):
    outcomes = {"a": [_http(429, "1")] * 9}
    done, failed, tries = await _restore(["a"], outcomes)
    assert (failed, tries["a"]) == (["a"], 5)


def test_retryable_read_failure_definition():
    """A backup READ is safe to repeat: a throttle, or a 502-504 / transport give-up after the client's own
    retries, is read again by a later pass or the next run. A 4xx (or a 500, which Microsoft answers for
    some items every time) is not a gap a retry closes."""
    for retry in (_http(429), ProviderDeferred(None, 30), ProviderReadError("x", status=429), _http(503),
                  _http(502), _http(504), ProviderReadError("x", status=503), GraphRetryExhaustedError("cap"),
                  httpx.ReadTimeout("t"), httpx.ConnectError("c")):
        assert rp.is_retryable_read_failure(retry), retry
    for final in (_http(400), _http(403), _http(404), _http(410), _http(500), RuntimeError("429"), ValueError()):
        assert not rp.is_retryable_read_failure(final), final


# ── Job progress: a restore reports items finished, not a flat 5% until the end (real tenant
#    2026-12-09: 1,050 contacts restored while the job read 5% with no log for 13 minutes). ──

async def test_progress_counts_each_item_once_when_it_reaches_its_outcome(waits):
    rp.bind_job("job-1", None)
    outcomes = {"a": ["ok"], "b": [_http(429, "7"), "ok"], "c": [_http(500)], "d": ["ok"]}
    seen = []
    passes = rp.ThrottlePasses(list(outcomes))
    tries = {i: 0 for i in outcomes}
    async for item in passes:
        seen.append(rp.items_done())
        result = outcomes[item][tries[item]]
        tries[item] += 1
        if isinstance(result, BaseException) and passes.retry_later(item, result):
            continue
    # b is parked in pass 1 (not done), then done in pass 2: 4 items, never 5.
    assert rp.items_done() == 4
    assert seen == [0, 1, 1, 2, 3]


def test_item_done_outside_a_restore_job_is_a_noop():
    import contextvars
    assert contextvars.Context().run(lambda: (rp.item_done(), rp.items_done())[1]) == 0


def test_progress_pct_moves_between_start_and_finish_only():
    assert [rp.progress_pct(d, 1050) for d in (0, 1, 525, 1050, 2000)] == [5, 5, 50, 95, 95]
    assert rp.progress_pct(3, 0) == 5


async def test_progress_reporter_writes_and_logs_as_items_finish(monkeypatch, capsys):
    rp.bind_job("job-2", None)
    writes, ticks = [], []

    async def sleep(s):
        ticks.append(s)
        if len(ticks) > 3:
            raise asyncio.CancelledError
        rp.item_done(10 if len(ticks) != 2 else 0)   # tick 2: nothing new finished
    monkeypatch.setattr(rp.asyncio, "sleep", sleep)

    async def write(pct, done):
        writes.append((pct, done))
    with pytest.raises(asyncio.CancelledError):
        await rp.report_progress("job-2", 20, write, every=15)
    assert writes == [(50, 10), (95, 20)]          # only when the count moved; never backwards
    out = capsys.readouterr().out
    assert "job=job-2 progress 10/20 items (50%)" in out and "progress 20/20 items (95%)" in out


async def test_progress_reporter_saves_the_last_items_when_stopped():
    """Real tenant 2026-12-09: 1,050 contacts restored, job showed items_processed=1031 — the items
    finished after the last 15 s tick were never written because the reporter was just cancelled."""
    rp.bind_job("job-3", None)
    writes = []

    async def write(pct, done):
        writes.append((pct, done))
    task = asyncio.create_task(rp.report_progress("job-3", 50, write, every=3600))
    await asyncio.sleep(0)
    rp.item_done(50)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert writes == [(95, 50)]
