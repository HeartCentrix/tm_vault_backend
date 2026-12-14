"""Retry counters must survive replays even when each attempt runs on a different worker."""

import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from shared import models, provider_runtime as runtime, resource_progress
import test_chat_catalogue_postgres as catalogue
import test_copy_worker_handoff_postgres as handoff
from test_provider_turn_endings_postgres import expire_lease
from test_provider_turn_watchdog_postgres import enqueue, runner, work_row

store = catalogue.store
bw = handoff.bw
pytestmark = pytest.mark.integration


def item(store, point, name="m"):
    return dict(
        id=uuid4(),
        snapshot_id=point,
        tenant_id=store.tenant,
        backend_id=store.backend,
        external_id=name,
        name=name,
        item_type="EMAIL",
        content_size=9,
    )


async def attempt(store, key, handler):
    with pytest.raises(RuntimeError, match="blocked at the same operation"):
        await asyncio.wait_for(runner(store, handler).run_once(), 10)
    await expire_lease(store, key)


@pytest.mark.parametrize(
    "mode",
    [
        "orm_rollback",
        "bulk_rollback",
        "savepoint_rollback",
        "outer_rollback",
        "page",
        "completed",
    ],
)
async def test_replay_cannot_clear_the_failure_budget(store, bw, monkeypatch, mode):
    monkeypatch.setenv("PROVIDER_NO_PROGRESS_TURNS", "2")
    monkeypatch.setenv("PROVIDER_NO_PROGRESS_MIN_S", "0")
    ticket = await enqueue(store)

    async def stuck(claim):
        if mode == "page":
            await runtime.checkpoint_unit(
                state="PENDING", checkpoint={"offset": 5}, extend=True
            )
        elif mode == "completed":
            async with runtime.unit_scope("chat:A", "chat"):
                await runtime.checkpoint_unit(receipt_id="already-saved", extend=True)
        else:
            async with store.factory() as db:
                nested = (
                    await db.begin_nested()
                    if mode in ("savepoint_rollback", "outer_rollback")
                    else None
                )
                row = item(store, claim.snapshot_id)
                if mode == "bulk_rollback":
                    await bw._insert_snapshot_items(db, [row])
                else:
                    db.add(models.SnapshotItem(**row))
                    await db.flush()
                if mode == "savepoint_rollback":
                    await nested.rollback()
                    await db.commit()
                else:
                    if nested is not None:
                        await nested.commit()
                    await db.rollback()
        raise RuntimeError("blocked at the same operation")

    if mode in ("page", "completed"):
        await attempt(store, ticket.work_id, stuck)
        assert not (await work_row(store, ticket.work_id)).continuation.get(
            "no_progress_turns"
        )
    for strikes in (1, 2):
        await attempt(store, ticket.work_id, stuck)
        assert (await work_row(store, ticket.work_id)).continuation.get(
            "no_progress_turns"
        ) == strikes
    assert await asyncio.wait_for(runner(store, stuck).run_once(), 10) is None
    async with store.factory() as db:
        row = await db.get(models.ProviderWork, ticket.work_id)
        point = await db.get(models.Snapshot, ticket.snapshot_id)
        assert row.state == "FAILED" and row.parent_settle_pending
        assert point.status == models.SnapshotStatus.FAILED
        assert (
            await db.scalar(
                select(func.count())
                .select_from(models.SnapshotItem)
                .where(models.SnapshotItem.snapshot_id == point.id)
            )
            == 0
        )
        assert "without progress" in point.extra_data["degraded_reason"]


@pytest.mark.parametrize("mode", ["orm", "bulk", "savepoint", "page"])
async def test_committed_advances_reset_strikes(store, bw, monkeypatch, mode):
    monkeypatch.setenv("PROVIDER_NO_PROGRESS_TURNS", "2")
    monkeypatch.setenv("PROVIDER_NO_PROGRESS_MIN_S", "0")
    ticket = await enqueue(store)

    async def fail(claim):
        raise RuntimeError("blocked at the same operation")

    async def writes(claim):
        if mode == "page":
            await runtime.checkpoint_unit(state="PENDING", checkpoint={"offset": 7})
        else:
            async with store.factory.begin() as db:
                row = item(store, claim.snapshot_id)
                if mode == "bulk":
                    await bw._insert_snapshot_items(db, [row])
                elif mode == "savepoint":
                    async with db.begin_nested():
                        db.add(models.SnapshotItem(**row))
                else:
                    db.add(models.SnapshotItem(**row))
                    await db.flush()
                assert not runtime._progressed(runtime.current_execution())
            assert resource_progress.current().items == 1
        await fail(claim)

    await attempt(store, ticket.work_id, fail)
    await attempt(store, ticket.work_id, writes)
    assert not (await work_row(store, ticket.work_id)).continuation.get(
        "no_progress_turns"
    )


@pytest.mark.parametrize("renewal", ["blocked", "failed", "swallow_cancel"])
async def test_a_broken_renewal_cannot_park_or_repeat_the_same_turn(
    store, monkeypatch, renewal
):
    from shared import provider_work

    monkeypatch.setattr(runtime, "_RENEW_TIMEOUT_S", 0.12, raising=False)
    monkeypatch.setattr(runtime, "OWNERSHIP_RETRY_S", 0)
    monkeypatch.setenv("PROVIDER_NO_PROGRESS_TURNS", "2")
    monkeypatch.setenv("PROVIDER_NO_PROGRESS_MIN_S", "0")
    ticket = await enqueue(store)
    called = []

    async def faulty(session, claim):
        if renewal == "blocked":
            await asyncio.Event().wait()
        raise RuntimeError("lease renewal unavailable")

    async def idle(claim):
        called.append(claim.generation)
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if renewal == "swallow_cancel":
                await asyncio.Event().wait()
            raise

    monkeypatch.setattr(provider_work, "renew_work", faulty)
    for strike in (1, 2):
        assert await asyncio.wait_for(runner(store, idle).run_once(), 2) == {
            "provider_lease_lost": True
        }
        waiting = await work_row(store, ticket.work_id)
        assert waiting.state == "WAITING"
        assert waiting.continuation.get("no_progress_turns") == strike
        assert waiting.continuation["last_error"] == "provider lease renewal failed"
    assert await asyncio.wait_for(runner(store, idle).run_once(), 2) is None
    assert (await work_row(store, ticket.work_id)).state == "FAILED"
    assert len(set(called)) == len(called) == 2


async def test_child_cancellation_is_bounded_and_does_not_kill_the_worker(store, monkeypatch):
    monkeypatch.setenv("PROVIDER_NO_PROGRESS_TURNS", "2")
    monkeypatch.setenv("PROVIDER_NO_PROGRESS_MIN_S", "0")
    monkeypatch.setattr(runtime, "OWNERSHIP_RETRY_S", 0)
    ticket = await enqueue(store)
    generations = []

    async def cancelled_child(claim):
        generations.append(claim.generation)
        child = asyncio.create_task(asyncio.sleep(10))
        child.cancel()
        await child

    worker = runner(store, cancelled_child)
    for strike in (1, 2):
        assert (await asyncio.wait_for(worker.run_once(), 2))["provider_waiting"]
        row = await work_row(store, ticket.work_id)
        assert row.last_reason == "child_cancelled"
        assert row.continuation["no_progress_turns"] == strike
    assert await asyncio.wait_for(worker.run_once(), 2) is None
    assert (await work_row(store, ticket.work_id)).state == "FAILED"
    assert len(set(generations)) == len(generations) == 2


async def test_busy_loop_cannot_renew_past_original_deadline(store, monkeypatch):
    monkeypatch.setenv("PROVIDER_UNIT_MAX_AGE_S", "0.35")
    ticket = await enqueue(store)
    calls = []

    async def repeats(claim):
        calls.append(claim.generation)
        # Bound the faulty reader itself. The subsequent PostgreSQL suspension
        # and settlement must not consume the reader's two-second allowance.
        async with asyncio.timeout(2):
            while True:
                resource_progress.response(200)
                await asyncio.sleep(0.02)

    worker = runner(store, repeats)
    assert (await asyncio.wait_for(worker.run_once(), 10))["provider_waiting"]
    assert (await asyncio.wait_for(worker.run_once(), 10))["provider_exhausted"]
    assert (await work_row(store, ticket.work_id)).state == "FAILED"
    assert len(calls) == 1


async def test_nested_progress_preserves_the_extended_deadline(store, monkeypatch):
    from test_provider_turn_watchdog_postgres import complete
    monkeypatch.setenv("PROVIDER_UNIT_MAX_AGE_S", "0.6")
    await enqueue(store)

    async def advancing(claim):
        async with runtime.unit_scope("reader", "chat"):
            for cursor in range(4):
                await asyncio.sleep(0.23)
                await runtime.checkpoint_unit(state="PENDING", checkpoint={"cursor": cursor}, extend=True)
            await runtime.checkpoint_unit()
        await complete(store, claim)
        return "complete"

    assert await asyncio.wait_for(runner(store, advancing).run_once(), 3) == "complete"


async def test_resume_after_commit_replays_two_items_exactly_once(store, bw):
    from test_provider_turn_watchdog_postgres import complete
    ticket = await enqueue(store)
    owners = []

    async def interrupted(claim):
        owners.append(claim.generation)
        async with store.factory.begin() as db:
            await bw._insert_snapshot_items(db, [item(store, claim.snapshot_id, "first")])
        raise RuntimeError("blocked at the same operation")

    async def redelivery(claim):
        owners.append(claim.generation)
        async with store.factory.begin() as db:
            await bw._insert_snapshot_items(
                db, [item(store, claim.snapshot_id, name) for name in ("first", "second")]
            )
        await complete(store, claim)
        return "complete"

    await attempt(store, ticket.work_id, interrupted)
    assert await asyncio.wait_for(runner(store, redelivery).run_once(), 3) == "complete"
    row = await work_row(store, ticket.work_id)
    assert row.state == "COMPLETED"
    assert len(set(owners)) == len(owners) == 2
    async with store.factory() as db:
        keys = await db.scalars(select(models.SnapshotItem.external_id).where(
            models.SnapshotItem.snapshot_id == row.snapshot_id
        ))
        assert sorted(keys) == ["first", "second"]
    assert await asyncio.wait_for(runner(store, redelivery).run_once(), 3) is None
    assert len(owners) == 2


async def test_worker_shutdown_releases_the_turn_without_charging_a_failure(store):
    from test_provider_turn_watchdog_postgres import complete

    ticket = await enqueue(store)
    entered = asyncio.Event()

    async def pending(claim):
        entered.set()
        await asyncio.Event().wait()

    task = asyncio.create_task(runner(store, pending).run_once())
    await asyncio.wait_for(entered.wait(), 3)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 3)
    waiting = await work_row(store, ticket.work_id)
    assert waiting.state == "WAITING" and waiting.last_reason == "worker_interrupted"
    assert not (waiting.continuation or {}).get("no_progress_turns")

    async def recovered(claim):
        await complete(store, claim)
        return "finished"

    assert await asyncio.wait_for(runner(store, recovered).run_once(), 3) == "finished"
    assert (await work_row(store, ticket.work_id)).state == "COMPLETED"


async def test_failed_replays_keep_the_committed_item_and_mark_the_snapshot_partial(store, bw, monkeypatch):
    monkeypatch.setenv("PROVIDER_NO_PROGRESS_TURNS", "2")
    monkeypatch.setenv("PROVIDER_NO_PROGRESS_MIN_S", "0")
    ticket = await enqueue(store)
    attempts = []

    async def interrupted(claim):
        attempts.append(claim.generation)
        async with store.factory.begin() as db:
            await bw._insert_snapshot_items(db, [item(store, claim.snapshot_id, "kept")])
        raise RuntimeError("blocked at the same operation")

    for _ in range(3):
        await attempt(store, ticket.work_id, interrupted)
    assert await asyncio.wait_for(runner(store, interrupted).run_once(), 3) is None
    assert len(set(attempts)) == len(attempts) == 3
    row = await work_row(store, ticket.work_id)
    assert row.state == "FAILED" and row.parent_settle_pending
    async with store.factory() as db:
        point = await db.get(models.Snapshot, row.snapshot_id)
        assert point.status == models.SnapshotStatus.PARTIAL
        assert point.item_count == 1 and point.bytes_total == 9
        assert "without progress" in point.extra_data["degraded_reason"]
        assert (await db.scalars(select(models.SnapshotItem.external_id).where(
            models.SnapshotItem.snapshot_id == point.id
        ))).all() == ["kept"]
