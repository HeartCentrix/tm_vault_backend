"""First real-tenant backup (2026-12-06, sites "Retail" and "Mark 8 Project Team"): a provider
turn pause (ProviderTurnDeferred, a BaseException) killed every SharePoint consumer that met it
(they only caught Exception), so drive_queue.join() never returned. The turn kept renewing its
lease forever: snapshot IN_PROGRESS with 0 items, provider_work RESUMING, never resumed.

A pause must drain the queues and end the turn so the runner can commit the suspension."""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
_spec = importlib.util.spec_from_file_location("bw_sp_pipeline", _REPO_ROOT / "workers" / "backup-worker" / "main.py")
_bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_sp_pipeline"] = _bw
try:
    _spec.loader.exec_module(_bw)
except Exception as exc:  # pragma: no cover
    pytest.skip(f"backup-worker module failed to import: {exc}", allow_module_level=True)

from shared.provider_admission import ProviderDeferred
from shared.provider_runtime import ProviderTurnDeferred


def _pause():
    return ProviderTurnDeferred(ProviderDeferred(None, 0, stage="test_pause"))


def _run(coro):
    return asyncio.run(asyncio.wait_for(coro, 5))


def test_handler_pause_drains_every_item_then_ends_the_turn():
    # 61 drive items (Mark 8), 20 consumers: every handler call after the pause re-raises it.
    q = asyncio.Queue(maxsize=8)
    handled = []

    async def handle(item):
        handled.append(item)
        raise _pause()

    async def producer():
        for i in range(61):
            await q.put(i)

    async def main():
        await _bw.drain_sp_pipeline([producer()], [(q, handle, 20)])

    with pytest.raises(ProviderTurnDeferred):
        _run(main())
    assert sorted(handled) == list(range(61))


def test_producer_pause_ends_the_turn_after_queued_items():
    q = asyncio.Queue()
    handled = []

    async def handle(item):
        handled.append(item)

    async def producer():
        for i in range(5):
            await q.put(i)
        raise _pause()

    async def main():
        await _bw.drain_sp_pipeline([producer()], [(q, handle, 2)])

    with pytest.raises(ProviderTurnDeferred):
        _run(main())
    assert sorted(handled) == list(range(5))


def test_no_pause_returns_producer_results_with_their_failures():
    q1, q2 = asyncio.Queue(), asyncio.Queue()
    handled = []

    async def handle(item):
        handled.append(item)

    async def ok():
        await q1.put("a")
        await q2.put("b")
        return "done"

    async def broken():
        raise RuntimeError("enumeration died")

    async def main():
        return await _bw.drain_sp_pipeline([ok(), broken()], [(q1, handle, 3), (q2, handle, 1)])

    results = _run(main())
    assert results[0] == "done" and isinstance(results[1], RuntimeError)
    assert sorted(handled) == ["a", "b"]


async def _pipeline_with_consumers_cancelled(*cancel_args, maxsize=0, execution=None):
    """Both consumers are mid-transfer (handle never returns) when they are cancelled; with ``maxsize`` the
    producer is also blocked on put."""
    q = asyncio.Queue(maxsize=maxsize)
    owners = []

    async def handle(item):
        owners.append(asyncio.current_task())
        await asyncio.Event().wait()

    async def producer():
        for i in range(6):
            await q.put(i)

    pipeline = asyncio.ensure_future(_bw.drain_sp_pipeline([producer()], [(q, handle, 2)]))
    async def both_active():
        while len(owners) < 2:
            if pipeline.done():
                await pipeline
                pytest.fail("pipeline ended before cancellation")
            await asyncio.sleep(0)

    await asyncio.wait_for(both_active(), 1)
    for _ in range(3):
        await asyncio.sleep(0)
    if execution is not None:
        execution.defer(ProviderDeferred(None, 0, stage="concurrency"))
    for task in owners:
        task.cancel(*cancel_args)
    await asyncio.wait_for(pipeline, 1)


def test_consumers_killed_by_drain_expiry_defer_the_turn():
    # LIVENESS-AUDIT L4: a congestion drain past its deadline cancels every consumer mid-transfer; with no
    # consumer left, queue.join() waited forever and the turn renewed its lease forever.
    from shared import provider_runtime

    async def main():
        execution = provider_runtime.ProviderExecution(None, None)
        token = provider_runtime._EXECUTION.set(execution)
        try:
            await _pipeline_with_consumers_cancelled(provider_runtime._DRAIN_EXPIRED, execution=execution)
        finally:
            provider_runtime._EXECUTION.reset(token)

    with pytest.raises(ProviderTurnDeferred):
        asyncio.run(main())


def test_plain_consumer_cancel_ends_the_pipeline():
    with pytest.raises(RuntimeError, match="consumer"):
        asyncio.run(_pipeline_with_consumers_cancelled())


def test_consumer_cancel_also_frees_a_producer_blocked_on_put():
    with pytest.raises(RuntimeError, match="consumer"):
        asyncio.run(_pipeline_with_consumers_cancelled(maxsize=1))


@pytest.mark.parametrize("lost", [False, True])
def test_closed_provider_turn_cannot_start_buffered_transfers(lost):
    from shared import provider_runtime as runtime

    async def main():
        execution = runtime.ProviderExecution(None, None)
        token = runtime._EXECUTION.set(execution)
        queue = asyncio.Queue(maxsize=2048)
        started = []

        async def produce():
            for n in range(5000):
                await queue.put(n)

        async def transfer(item):
            started.append(item)
            if not item:
                if lost:
                    execution.lease_lost = True
                    runtime.check_provider_turn()
                raise execution.defer(_pause().error)

        try:
            with pytest.raises(ProviderTurnDeferred) as exc:
                await _bw.drain_sp_pipeline([produce()], [(queue, transfer, 20)])
            assert exc.value.error.stage == ("lease_lost" if lost else "test_pause")
            assert queue.empty()
            await queue.join()
            assert len(started) == 1
        finally:
            runtime._EXECUTION.reset(token)

    _run(main())
