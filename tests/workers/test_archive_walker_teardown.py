"""Regression: the archive folder walk must end when its lanes are cancelled mid-unwind.

The census finished (every folder scope
complete, 1,646 items discovered) and the turn then sat 90 min with no request, no error and
no log. The worker's task dump showed one walk lane left, cancelled yet still running,
parked on ``changed.wait()``.

How it got there:

  * a fair checkpoint handed the turn back, so every lane raised at about the same time;
  * the first lane to finish ended the walk, which cancels the lanes still running;
  * the other lanes were already unwinding and waiting for the walker's lock to count
    themselves out; the cancel hit that wait, so ``active`` was never decremented;
  * one lane outlived its cancel, saw ``active > 0`` and waited for lanes that no longer
    existed. Which callee swallowed the cancel was not captured; asyncio.wait_for on
    Python 3.11 does (it returns the result when its inner future is already done) and
    SQLAlchemy's pool checkout waits through it.
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys
import types
from datetime import datetime, timezone

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://u:p@localhost/db")

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
_MOD_PATH = _REPO_ROOT / "workers" / "backup-worker" / "archive_backup.py"
_spec = importlib.util.spec_from_file_location("archive_backup_teardown_test", _MOD_PATH)
ab = importlib.util.module_from_spec(_spec)  # type: ignore[arg-type]
sys.modules["archive_backup_teardown_test"] = ab
assert _spec and _spec.loader
_spec.loader.exec_module(ab)  # type: ignore[union-attr]

from shared.provider_runtime import ProviderTurnDeferred  # noqa: E402

LANES = 6


def _handed_back():
    return ProviderTurnDeferred(types.SimpleNamespace(
        next_eligible_at=datetime.now(timezone.utc), stage="fair_checkpoint"))


class _Ledger:
    """Five folder scopes. Once they are claimed, the claim made after the first lane has
    handed back holds the walker's lock and outlives its cancel."""

    def __init__(self, graph):
        self.graph = graph
        self.scopes = [{"scope_key": f"s{n}", "phase": "items", "page_ordinal": 1,
                        "next_url": f"https://graph.example/folders/{n}/items"} for n in range(LANES - 1)]
        self.hold = asyncio.Event()
        self.idle = 0

    async def claim_scope(self):
        if self.scopes:
            return self.scopes.pop()
        if self.graph.first_handed_back and not self.graph.others.is_set():
            self.graph.others.set()         # the remaining lanes hand back while this claim has the lock
            try:
                await self.hold.wait()
            except asyncio.CancelledError:
                pass                        # the cancel a callee swallowed
        self.idle += 1
        return None


class _Graph:
    """Every page read ends in a fair-checkpoint hand-back: one lane first, the rest a tick later."""

    def __init__(self):
        self.first, self.others = asyncio.Event(), asyncio.Event()
        self.first_handed_back = False
        self.reading = 0

    async def _get(self, url, params=None, on_activity=None, on_page=None):
        self.reading += 1
        if url.endswith("/0/items"):
            await self.first.wait()
            self.first_handed_back = True
        else:
            await self.others.wait()
        raise _handed_back()


async def test_walk_ends_when_lanes_are_cancelled_while_counting_themselves_out():
    graph = _Graph()
    ledger = _Ledger(graph)
    walker = ab._DurableArchiveWalker(graph, ledger, types.SimpleNamespace(ARCHIVE_FOLDER_CONCURRENCY=LANES),
                                      lambda *a, **kw: None)
    run = asyncio.create_task(walker.run())
    while graph.reading < LANES - 1 or not ledger.idle:     # five lanes reading, the sixth waiting for work
        await asyncio.sleep(0)
    graph.first.set()

    done, _ = await asyncio.wait({run}, timeout=2)
    if not done:
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)
        pytest.fail("the walk never ended: a lane that outlived its cancel waited for lanes already gone")
    with pytest.raises(ProviderTurnDeferred):
        run.result()


class _TreeLedger:
    """A root folder whose last page stores two child folders while an idle lane's claim is in flight."""

    def __init__(self):
        self.pending = ["root"]
        self.gate = None                    # the next empty claim waits here: its query already ran
        self.stale_claim_started = asyncio.Event()

    async def claim_scope(self):
        if self.pending:
            key = self.pending.pop(0)
            return {"scope_key": key, "phase": "items", "page_ordinal": 1,
                    "next_url": f"https://graph.example/folders/{key}"}
        if self.gate is not None:
            gate, self.gate = self.gate, None
            self.stale_claim_started.set()
            await gate.wait()
        return None

    async def page(self, scope, page, request_url):
        self.pending.extend(page["value"])
        return True


class _TreeGraph:
    def __init__(self, ledger):
        self.ledger = ledger
        self.release = asyncio.Event()
        self.in_flight = self.peak = 0

    async def _get(self, url, params=None, on_activity=None, on_page=None):
        if url.endswith("/root"):
            gate = self.ledger.gate = asyncio.Event()
            await on_page({"value": []}, url)               # wakes the idle lane: it claims, finds nothing yet
            await self.ledger.stale_claim_started.wait()
            await on_page({"value": ["a", "b"]}, url)       # stored while that claim is in flight
            gate.set()
            return
        self.in_flight += 1
        self.peak = max(self.peak, self.in_flight)
        try:
            await self.release.wait()
        finally:
            self.in_flight -= 1


async def test_lane_whose_claim_missed_new_folders_stays_to_read_them():
    """Counting out without the lock must not cost lanes: "nothing to claim, nobody reading" from a
    claim that ran while the last reader stored folders and finished is stale, not the end."""
    ledger = _TreeLedger()
    graph = _TreeGraph(ledger)
    walker = ab._DurableArchiveWalker(graph, ledger, types.SimpleNamespace(ARCHIVE_FOLDER_CONCURRENCY=2),
                                      lambda *a, **kw: None)
    run = asyncio.create_task(walker.run())
    for _ in range(200):
        if graph.peak == 2 or run.done():
            break
        await asyncio.sleep(0.005)
    graph.release.set()
    await asyncio.wait_for(run, 2)
    assert graph.peak == 2, "the second lane left on a stale claim; the folders were read one at a time"
    assert ledger.pending == []
