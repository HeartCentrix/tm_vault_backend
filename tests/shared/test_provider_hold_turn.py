"""Work that restarts from nothing when cut short (a refused chat's export capture, fresh-1 2026-12-05: 26k rows)
holds its turn: a provider deferral is slept out in place, up to GRAPH_MAX_CUMULATIVE_WAIT_SECONDS, instead of
handing the turn back. Cancellation (shutdown, lost lease) still stops it."""
import asyncio

import pytest


@pytest.fixture
async def turn(monkeypatch):
    from shared import provider_runtime as runtime
    sleeps = []
    real_sleep = asyncio.sleep

    async def fake_sleep(seconds, *args, **kwargs):
        sleeps.append(seconds)
        await real_sleep(0)
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    execution = runtime.ProviderExecution(None, None)
    marker = runtime._EXECUTION.set(execution)
    yield runtime, execution, sleeps
    runtime._EXECUTION.reset(marker)


def throttled(seconds):
    from shared.provider_admission import ProviderDeferred
    return ProviderDeferred(None, seconds, stage="provider_throttle", status=429)


async def test_held_deferral_sleeps_its_wait_and_leaves_the_turn_running(turn):
    runtime, execution, sleeps = turn
    async with runtime.provider_hold_turn_scope():
        with pytest.raises(runtime.ProviderTurnDeferred) as raised:
            async with runtime.provider_request_scope():
                raise throttled(120)
        assert execution.deferred is None          # the turn itself is not handed back
        await runtime.wait_held_deferral(raised.value)
        runtime.check_provider_turn()               # and the next request may go
    assert len(sleeps) == 1 and 119 < sleeps[0] <= 120


async def test_held_waits_past_the_cumulative_budget_hand_the_turn_back(turn, monkeypatch):
    runtime, execution, sleeps = turn
    monkeypatch.setenv("GRAPH_MAX_CUMULATIVE_WAIT_SECONDS", "100")
    async def deferral(seconds):
        try:
            async with runtime.provider_request_scope():
                raise throttled(seconds)
        except runtime.ProviderTurnDeferred as deferred:
            return deferred
    async with runtime.provider_hold_turn_scope():
        await runtime.wait_held_deferral(await deferral(60))
        with pytest.raises(runtime.ProviderTurnDeferred):
            await runtime.wait_held_deferral(await deferral(60))
    assert len(sleeps) == 1
    assert execution.deferred is not None and execution.deferred.stage == "provider_throttle"


async def test_without_a_hold_a_deferral_still_hands_the_turn_back(turn):
    runtime, execution, sleeps = turn
    with pytest.raises(runtime.ProviderTurnDeferred) as raised:
        async with runtime.provider_request_scope():
            raise throttled(5)
    assert execution.deferred is not None
    with pytest.raises(runtime.ProviderTurnDeferred):
        await runtime.wait_held_deferral(raised.value)
    assert sleeps == []


async def test_cancellation_during_a_held_wait_stops_it(monkeypatch):
    from shared import provider_runtime as runtime
    marker = runtime._EXECUTION.set(runtime.ProviderExecution(None, None))
    try:
        async def held():
            async with runtime.provider_hold_turn_scope():
                try:
                    async with runtime.provider_request_scope():
                        raise throttled(60)   # under PROVIDER_HOLD_MAX_WAIT_S, so it is held
                except runtime.ProviderTurnDeferred as deferred:
                    await runtime.wait_held_deferral(deferred)
        task = asyncio.create_task(held())
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        runtime._EXECUTION.reset(marker)


async def test_a_wait_longer_than_the_single_wait_cap_hands_the_turn_back(turn, monkeypatch):
    """Every backup turn now waits out short throttles in place; a long one (past
    PROVIDER_HOLD_MAX_WAIT_S) still frees the worker slot for other work."""
    runtime, execution, sleeps = turn
    monkeypatch.setenv("PROVIDER_HOLD_MAX_WAIT_S", "120")
    async def deferral(seconds):
        try:
            async with runtime.provider_request_scope():
                raise throttled(seconds)
        except runtime.ProviderTurnDeferred as deferred:
            return deferred
    async with runtime.provider_hold_turn_scope():
        # An explicit hold (chat export capture, SharePoint) keeps the whole wait budget: handing it back
        # drops what it staged, so a long throttle is still slept out there.
        await runtime.wait_held_deferral(await deferral(600))
    assert len(sleeps) == 1 and execution.deferred is None
    async with runtime._turn_hold():
        await runtime.wait_held_deferral(await deferral(50))          # short: waited out
        with pytest.raises(runtime.ProviderTurnDeferred):
            await runtime.wait_held_deferral(await deferral(600))     # the turn-wide hold hands it back
    assert len(sleeps) == 2 and execution.deferred is not None


async def test_every_turn_runs_its_work_held(monkeypatch):
    """Contacts — Megan Bowen (tmv-a 2026-12-10): 13 turns of 0.2-10 s each ended by a short Exchange
    throttle, each re-reading from the start while her mail ran. The runner holds every turn."""
    import inspect
    from shared import provider_runtime as runtime
    src = inspect.getsource(runtime.ProviderWorkRunner.run_once)
    assert "_turn_hold()" in src and "resume_callback(claim)" in src.split("_turn_hold()", 1)[1].split("\n", 2)[1]


async def test_no_request_goes_out_for_a_turn_whose_lease_was_lost(turn):
    runtime, execution, _ = turn
    execution.lease_lost = True   # renewal failed: another owner (or a cancel) holds the work now
    with pytest.raises(runtime.ProviderTurnDeferred) as raised:
        async with runtime.provider_request_scope():
            pytest.fail('a request was sent for a turn that no longer owns its lease')
    assert raised.value.error.stage == "lease_lost"
