"""A chat resource keeps a fresh provider turn long enough to do real work.

On 2026-11-03 Railway logs showed chat resources yielding after every single
chat (``fair_checkpoint``) because some other work was always waiting; each
resume re-claimed the turn and re-listed every chat, so 10 users finished
~3 chats per minute on 20 replicas. A turn now yields only after
``CHAT_TURN_MIN_SECONDS`` of its own work.
"""
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select

from test_chat_catalogue_postgres import store
from test_chat_catalogue_entry_postgres import source_adapter
from shared import models
from shared import provider_work as work

pytestmark = pytest.mark.integration


async def test_fresh_turn_captures_every_chat_before_yielding(store, source_adapter, monkeypatch):
    from shared.provider_runtime import ProviderWorkRunner
    source = source_adapter.source
    source.chats = [{"id": "a"}, {"id": "b"}, {"id": "c"}]
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    monkeypatch.setattr("shared.provider_runtime.other_provider_work_waiting", AsyncMock(return_value=True))

    async def resume(owner):
        return await source_adapter.run(scope, concurrency=2,
            snapshot_lease_token=owner.snapshot_token, job_lease_token=owner.job_token)

    runner = ProviderWorkRunner(store.factory, resume, AsyncMock())
    result = await runner.run_once()
    assert result.get("outcome") == "complete", result
    async with store.factory() as db:
        assert len((await db.scalars(select(models.SnapshotChatInventory))).all()) == 3
    assert source.list_calls == 2  # one listing plus the final visibility check, no re-list


async def test_turn_lasts_longer_than_a_slow_chat_listing(store, source_adapter, monkeypatch):
    """Each turn re-lists every chat at 1 request/s per user (6,205 chats = 125 pages today).
    A turn that may yield as soon as the floor passes spends most of its time listing, and the
    number of lists per run grows with the chat count, so the cost grows with its square. The
    turn keeps working for a multiple of its listing time before it hands back."""
    import asyncio
    from shared.provider_runtime import ProviderWorkRunner
    source = source_adapter.source
    source.chats = [{"id": "a"}, {"id": "b"}, {"id": "c"}]
    listing = source.iter_chats
    async def slow_listing():
        await asyncio.sleep(0.5)
        async for chat in listing():
            yield chat
    source.iter_chats = slow_listing
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    monkeypatch.setenv("CHAT_TURN_MIN_SECONDS", "0")
    monkeypatch.setattr("shared.provider_runtime.other_provider_work_waiting", AsyncMock(return_value=True))

    async def resume(owner):
        return await source_adapter.run(scope, concurrency=1,
            snapshot_lease_token=owner.snapshot_token, job_lease_token=owner.job_token)

    result = await ProviderWorkRunner(store.factory, resume, AsyncMock()).run_once()
    assert result.get("outcome") == "complete", result
    assert source.list_calls == 2  # one listing plus the final visibility check, no re-list


async def _turns_until_done(store, source_adapter, scope, monkeypatch, *, between=None):
    """Run fair turns that hand back after every chat; return the chats refreshed per turn."""
    from shared import chat_catalogue_entry as entry
    from shared.provider_runtime import ProviderWorkRunner
    monkeypatch.setenv("CHAT_TURN_MIN_SECONDS", "0")
    monkeypatch.setattr("shared.provider_runtime.other_provider_work_waiting", AsyncMock(return_value=True))
    refreshed, turn = [], [0]
    real = entry.refresh_catalogue_progress
    async def counting(session, chat_scope):
        refreshed.append((turn[0], chat_scope.chat_id))
        return await real(session, chat_scope)
    monkeypatch.setattr(entry, "refresh_catalogue_progress", counting)
    async def resume(owner):
        result = await source_adapter.run(scope, concurrency=1,
            snapshot_lease_token=owner.snapshot_token, job_lease_token=owner.job_token)
        if result.get("outcome"):
            # The worker settles the snapshot inline after the catalogue run (the caller of
            # run_chat_catalogue_resource); a turn may not return with its leaf still running (L7).
            async with store.factory.begin() as db:
                (await db.get(models.Snapshot, scope.snapshot_id)).status = models.SnapshotStatus.COMPLETED
        return result
    runner = ProviderWorkRunner(store.factory, resume, AsyncMock())
    for turn[0] in range(20):
        result = await runner.run_once()
        if result.get("outcome"):
            return result, refreshed
        if between is not None:
            await between(turn[0])
    raise AssertionError("chat run did not finish in 20 turns")


async def test_resumed_turn_does_not_walk_published_chats_again(store, source_adapter, monkeypatch):
    """A resumed turn walked every chat this snapshot had already published, refreshing progress
    over all of its inventories under the snapshot lock for each one: chats x turns. It now
    settles them from one query and refreshes once, so a turn costs the same however many
    chats came before it."""
    source_adapter.source.chats = [{"id": c} for c in "abcdef"]
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    result, refreshed = await _turns_until_done(store, source_adapter, scope, monkeypatch)
    assert result.get("outcome") == "complete", result
    per_turn = {}
    for turn, cid in refreshed:
        per_turn.setdefault(turn, []).append(cid)
    assert len(per_turn) == 6  # one chat per turn: it really resumed
    assert all(len(cids) <= 2 for cids in per_turn.values()), per_turn  # the new chat + one replay


async def test_resumed_turn_of_a_user_without_a_cursor_does_not_walk_its_linked_chats_again(store, source_adapter, monkeypatch):
    """Dev tenant 2026-12-22 (P-1): a user whose last backup was PARTIAL has no feed cursor; its unchanged chats are
    linked in bulk, which opens no provider unit. The turn after a hand-back took "no closed unit" for "died after
    publishing" and walked every linked chat one by one (2,661 chats: 403 s), refreshing progress for each."""
    source = source_adapter.source
    clean, broken = list("abcde"), ["y", "z"]
    source.chats = [{"id": c} for c in clean + broken]
    source.latest_change = datetime(2020, 1, 1, tzinfo=timezone.utc)
    fine = source.iter_message_pages

    async def pages(chat_id):
        if chat_id in broken:
            raise RuntimeError("message listing failed")
        async for page in fine(chat_id):
            yield page
    source.iter_message_pages = pages
    prior = await store.new_scope()
    assert (await source_adapter.run(prior))["outcome"] == "partial"
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, prior.snapshot_id)).status = models.SnapshotStatus.PARTIAL
    source.iter_message_pages = fine
    source.message_calls.clear()

    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    result, refreshed = await _turns_until_done(store, source_adapter, scope, monkeypatch)
    assert result.get("outcome") == "complete", result
    assert max(turn for turn, _ in refreshed) >= 1   # it really handed back and resumed
    assert set(source.message_calls) == set(broken)   # the clean chats were linked, not read
    assert [entry for entry in refreshed if entry[1] in clean] == []
    async with store.factory() as db:
        states = dict((await db.execute(select(models.SnapshotChatInventory.chat_id, models.SnapshotChatInventory.coverage_status)
            .where(models.SnapshotChatInventory.snapshot_id == scope.snapshot_id))).all())
        assert states == dict.fromkeys(clean + broken, "COMPLETE")
        assert (await db.scalar(select(models.ProviderWork.state))) == "COMPLETED"


async def test_resumed_turn_still_walks_a_published_chat_whose_unit_never_closed(store, source_adapter, monkeypatch):
    """A worker can die after a chat is published and before its provider unit is closed. The
    work cannot finish while a unit is pending, so the next turn walks that chat to close it."""
    source_adapter.source.chats = [{"id": c} for c in "abc"]
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0)
    from shared import chat_catalogue_entry as entry
    reopened = []
    async def reopen_first_chat(turn):
        if turn:
            return
        async with store.factory.begin() as db:
            unit = await db.scalar(select(models.ProviderWorkUnit).where(models.ProviderWorkUnit.kind == "chat"))
            unit.state = "PENDING"
            reopened.append(unit.unit_key)
    result, refreshed = await _turns_until_done(store, source_adapter, scope, monkeypatch, between=reopen_first_chat)
    assert result.get("outcome") == "complete", result
    assert reopened and (1, reopened[0]) in [(t, entry._chat_unit_key(c)) for t, c in refreshed]
    async with store.factory() as db:
        assert (await db.scalar(select(models.ProviderWork.state))) == "COMPLETED"
        assert not (await db.scalars(select(models.ProviderWorkUnit.unit_key)
            .where(models.ProviderWorkUnit.state != "COMPLETED"))).all()


async def test_resumed_turn_with_nothing_left_to_capture_notices_a_cancel_before_the_final_listing(
        store, source_adapter):
    """With every chat settled from the database no capture runs, so nothing checked for a
    cancel until after the final full re-list (about 2 minutes for 6,205 chats)."""
    source = source_adapter.source
    source.chats = [{"id": c} for c in "ab"]
    scope = await store.new_scope()
    assert (await source_adapter.run(scope))["outcome"] == "complete"
    lists = source.list_calls
    class Cancelled(Exception):
        pass
    async def cancelled():
        if source.list_calls > lists:
            raise Cancelled()
    with pytest.raises(Cancelled):
        await source_adapter.run(scope, check_cancelled=cancelled)
    assert source.list_calls == lists + 1  # the turn's listing, no final re-list
