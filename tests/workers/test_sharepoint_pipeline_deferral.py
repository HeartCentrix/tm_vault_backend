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
