"""A provider turn never sits silently in a shared per-app pacing queue.

tmv-fresh-1 (065664a, 3da9719): the archive turn on backup-worker-heavy-6 logged
provider_turn_started and then nothing for 56 min. Mail attachment 429s on the same
worker held the shared per-app bucket (multi_app_manager) at its 0.25/s floor with a
FIFO queue of mail waiters; the archive's first folder page queued behind all of them
with no timeout and no log. A worker restart cleared the in-process queue and the
archive resumed at once.
"""
import asyncio
import logging

import pytest


async def test_provider_turn_behind_a_congested_app_bucket_defers_with_a_log(monkeypatch, caplog):
    from shared import provider_runtime as runtime
    from shared.graph_ratelimit import AsyncTokenBucket
    monkeypatch.setenv("PROVIDER_PACE_WAIT_S", "0.2")
    bucket = AsyncTokenBucket(0.25, 1)  # the app rate floor under 429 storms
    await bucket.acquire()
    # Mail attachment listings (no provider turn) already queued on the same app bucket.
    mail = [asyncio.create_task(bucket.acquire()) for _ in range(50)]
    await asyncio.sleep(0.01)
    marker = runtime._EXECUTION.set(runtime.ProviderExecution(None, None))
    try:
        with caplog.at_level(logging.WARNING), pytest.raises(runtime.ProviderTurnDeferred) as raised:
            # Without a bound this waits ~200 s behind the mail queue.
            await asyncio.wait_for(bucket.acquire(), 3)
    finally:
        runtime._EXECUTION.reset(marker)
        for task in mail:
            task.cancel()
        await asyncio.gather(*mail, return_exceptions=True)
    assert raised.value.error.stage == "app_pace_wait"
    assert "provider_pace_wait_deferred" in caplog.text
    assert not bucket._waiting  # the deferred turn left no queue entry behind


async def test_legacy_caller_still_waits_for_its_pacing_token(monkeypatch):
    from shared.graph_ratelimit import AsyncTokenBucket
    monkeypatch.setenv("PROVIDER_PACE_WAIT_S", "0.05")
    bucket = AsyncTokenBucket(5.0, 1)
    await bucket.acquire()
    await asyncio.wait_for(bucket.acquire(), 2)  # 0.2 s wait > bound: no turn, no defer


def test_task_dump_lists_every_task_with_its_await_point():
    from shared.asyncio_handlers import dump_task_stacks

    async def parked_on_pacing_bucket():
        await asyncio.Event().wait()

    async def main():
        task = asyncio.create_task(parked_on_pacing_bucket(), name="archive-turn")
        await asyncio.sleep(0)
        text = dump_task_stacks()
        task.cancel()
        return text

    text = asyncio.run(main())
    assert "archive-turn" in text and "parked_on_pacing_bucket" in text


async def test_cancelled_and_timed_out_waiters_never_wedge_the_bucket():
    # tmv-fresh-1 2026-12-05: a mail attachment turn on backup-worker-4 hung for 2 h, its lease renewed, with
    # 132 orphaned Condition.wait tasks (from asyncio.wait_for) stuck re-acquiring the bucket's lock while
    # the turn's attachment tasks were being cancelled. Every waiter must end, and leave the bucket usable.
    import random
    from shared.graph_ratelimit import AsyncTokenBucket
    bucket = AsyncTokenBucket(200.0, 1)
    rng = random.Random(7)
    async def waiter(i):
        for _ in range(30):
            try:
                async with asyncio.timeout(rng.uniform(0.001, 0.02)):
                    await bucket._acquire(1.0, i % 8)
            except TimeoutError:
                pass
    tasks = [asyncio.create_task(waiter(i)) for i in range(150)]
    for _ in range(40):
        await asyncio.sleep(rng.uniform(0, 0.01))
        rng.choice(tasks).cancel()
    done, pending = await asyncio.wait(tasks, timeout=20)
    for task in pending:
        task.cancel()
    assert not pending, f"{len(pending)} waiters wedged"
    assert not bucket._cond.locked() and not bucket._waiting
    async with asyncio.timeout(1):
        await bucket._acquire(1.0, 0)


def test_task_dump_shows_nested_wait_site_without_local_variables():
    from shared.asyncio_handlers import dump_task_stacks

    async def pending_publication(argument):
        await asyncio.Event().wait()

    async def chat_turn():
        await pending_publication('never-export-probe-value')

    async def main():
        task = asyncio.create_task(chat_turn(), name='backup-turn')
        try:
            await asyncio.sleep(0)
            return dump_task_stacks()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    output = asyncio.run(main())
    assert 'in pending_publication\n' in output
    assert 'never-export-probe-value' not in output
