"""The chat change feed moves on every settled run; each chat keeps its own baseline.

TM 2026-12-21 (finding 2): a few chats per user never complete, so USER_CHATS was PARTIAL every run and the
per-user delta cursor stayed at the last COMPLETE run. Every cycle replayed the feed from there, re-read the
chats changed since, and linked one by one every chat published only in later PARTIAL backups. A chat that is
not COMPLETE in the newest backup now owes its own re-read; the other chats and the feed move on."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import select, text, update

from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_chat_catalogue_entry_postgres import delta_cursor, legacy_scope, source_adapter  # noqa: F401
from test_chat_bulk_link_scale_postgres import _clone, _view
from test_chat_overlay_postgres import point_content
from shared import models

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _exact_clock(monkeypatch):
    # Changes in these tests happen seconds after the captures they follow: no overlap window, so a probe
    # calls a chat changed exactly when Microsoft would (its newest change is after its captured read).
    monkeypatch.setenv("CHAT_INCREMENTAL_OVERLAP_MIN", "0")
    monkeypatch.setenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "1000000")


def log_feed(source):
    """Graph as one change log: a deltaLink is a position in it (a round returns every chat changed after
    it), a new feed returns the chats changed after ``since``, and the per-chat check answers each chat's
    newest change."""
    state = SimpleNamespace(log=[], rounds=[], checks=[], newest={})

    async def delta(link, *, since=None):
        if link:
            state.rounds.append(link)
            changed = {cid for _, cid in state.log[int(link.split("-")[1]):]}
        else:
            state.rounds.append(("since", since))
            changed = {cid for at, cid in state.log if at > since}
        return changed, f"pos-{len(state.log)}"

    async def latest(chat_id):
        state.checks.append(chat_id)
        return state.newest.get(chat_id) or datetime(2020, 1, 1, tzinfo=timezone.utc)

    def change(chat_id, at=None):
        at = at or datetime.now(timezone.utc)
        state.log.append((at, chat_id))
        state.newest[chat_id] = max(at, state.newest.get(chat_id, at))
    source.message_delta, source.latest_message_change, state.change = delta, latest, change
    return state


def add_chats(source, names, *, stuck=()):
    from shared.chat_capture_graph import ChatGraphError
    for name in names:
        source.chats.append({"id": name, "topic": name})
        attachments = [{"id": "ref-" + name, "contentType": "reference",
                        "contentUrl": f"https://example.sharepoint.com/sites/x/{name}"}] if name in stuck else []
        source.messages[name] = [{"id": "m-" + name, "body": {"content": name}, "attachments": attachments}]

    async def refused(url):   # Microsoft keeps refusing the stuck chats' files: they never complete
        raise ChatGraphError("refused", status_code=403)
    source.resolve_file = refused


async def set_status(store, snapshot_id, status):
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == snapshot_id).values(status=status))


async def histories(store, snapshot_id):
    async with store.factory() as session:
        return dict((await session.execute(select(models.ChatCaptureAttempt.chat_id,
            models.ChatCaptureAttempt.evidence_history).where(models.ChatCaptureAttempt.snapshot_id == snapshot_id,
            models.ChatCaptureAttempt.state == "PUBLISHED"))).all())


def bulk_linked(history, base):
    return {cid for cid, entries in history.items()
            if any(isinstance(e, dict) and e.get("delta_unchanged_since_snapshot") == str(base) for e in entries or ())}


async def test_one_stuck_chat_moves_the_cursor_and_is_the_only_reread(store, source_adapter):
    source = source_adapter.source
    feed = log_feed(source)
    add_chats(source, ["chat-1", "chat-2", "chat-3", "stuck"], stuck={"stuck"})
    first = await legacy_scope(store)
    result = await source_adapter.run(first)
    assert result["outcome"] == "partial" and "attachments unresolved" in result["failure_reason"]
    cursor = await delta_cursor(store, first.resource_id)
    assert cursor is not None and cursor["snapshot_id"] == str(first.snapshot_id)
    await set_status(store, first.snapshot_id, models.SnapshotStatus.PARTIAL)
    before = await _view(store, first.snapshot_id)

    feed.change("chat-2")
    source.message_calls.clear()
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "partial"
    assert feed.rounds[-1] == cursor["link"]
    assert set(source.message_calls) == {"stuck", "chat-2"}
    assert bulk_linked(await histories(store, second.snapshot_id), first.snapshot_id) == {"chat-alpha", "chat-1", "chat-3"}
    assert (await delta_cursor(store, first.resource_id))["snapshot_id"] == str(second.snapshot_id)
    await set_status(store, second.snapshot_id, models.SnapshotStatus.PARTIAL)

    # The next cycle starts from the second backup: nothing replayed, only the stuck chat is read again.
    source.message_calls.clear()
    third = await store.new_scope()
    assert (await source_adapter.run(third))["outcome"] == "partial"
    assert set(source.message_calls) == {"stuck"}
    assert bulk_linked(await histories(store, third.snapshot_id), second.snapshot_id) == {
        "chat-alpha", "chat-1", "chat-2", "chat-3"}
    assert await _view(store, first.snapshot_id) == before   # older recovery points are untouched


async def test_change_during_capture_of_partial_run_is_reread(store, source_adapter):
    """The run's feed position is taken before any chat is read, so an edit made while it reads is named by
    the next round, even though the run is PARTIAL and its capture of that chat looked COMPLETE."""
    source = source_adapter.source
    feed = log_feed(source)
    add_chats(source, ["chat-1", "stuck"], stuck={"stuck"})
    original = source.iter_message_pages

    async def pages(chat_id):
        async for page in original(chat_id):
            yield page
        if chat_id == "chat-1" and not feed.log:
            # Edited right after this read, with a timestamp the capture's own window cannot see.
            feed.change("chat-1", at=datetime.now(timezone.utc) - timedelta(hours=1))
    source.iter_message_pages = pages
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "partial"
    await set_status(store, first.snapshot_id, models.SnapshotStatus.PARTIAL)
    source.message_calls.clear()
    second = await store.new_scope()
    await source_adapter.run(second)
    assert "chat-1" in source.message_calls


async def test_crash_before_finish_reuses_the_round(store, source_adapter, monkeypatch):
    from shared import chat_catalogue_entry as entry
    source = source_adapter.source
    feed = log_feed(source)
    add_chats(source, ["chat-1", "stuck"], stuck={"stuck"})
    first = await legacy_scope(store)
    await source_adapter.run(first)
    await set_status(store, first.snapshot_id, models.SnapshotStatus.PARTIAL)
    feed.change("chat-1")
    real, calls = entry.compact_chat_overlay, []

    async def crash_once(session, snapshot_id):
        calls.append(snapshot_id)
        if len(calls) == 1:
            raise RuntimeError("worker died during finish")
        return await real(session, snapshot_id)
    monkeypatch.setattr(entry, "compact_chat_overlay", crash_once)
    second = await store.new_scope()
    with pytest.raises(RuntimeError):
        await source_adapter.run(second)
    assert (await delta_cursor(store, first.resource_id))["snapshot_id"] == str(first.snapshot_id)
    rounds = list(feed.rounds)
    assert (await source_adapter.run(second))["outcome"] == "partial"
    assert feed.rounds == rounds   # the recorded round is reused: no change skipped or replayed
    assert (await delta_cursor(store, first.resource_id)) == {"link": "pos-1", "snapshot_id": str(second.snapshot_id),
        "principal": first.principal_id, "scope": source.permission_scope_hash}


async def test_redelivered_settled_run_never_repromotes(store, source_adapter):
    """Finish committed but the run was delivered again before its status was written: a new round from the
    run's own cursor would move the checkpoint past changes of chats the run had already read."""
    source = source_adapter.source
    feed = log_feed(source)
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    cursor = await delta_cursor(store, first.resource_id)
    feed.change("chat-alpha")
    assert (await source_adapter.run(first))["outcome"] == "complete"
    assert await delta_cursor(store, first.resource_id) == cursor
    assert len(feed.rounds) == 1


async def test_upgrade_from_old_cursor_restarts_feed_at_partial_prior(store, source_adapter):
    """TM after upgrade: the cursor is at an old COMPLETE backup S0 and every later backup is PARTIAL. The first
    run starts the feed at the newest PARTIAL backup instead of replaying everything since S0."""
    source = source_adapter.source
    feed = log_feed(source)
    add_chats(source, ["chat-1", "stuck"])
    old = await legacy_scope(store)
    assert (await source_adapter.run(old))["outcome"] == "complete"
    s0_cursor = await delta_cursor(store, old.resource_id)
    await set_status(store, old.snapshot_id, models.SnapshotStatus.COMPLETED)
    source.messages["stuck"][0]["attachments"] = [{"id": "ref-stuck", "contentType": "reference",
                                                   "contentUrl": "https://example.sharepoint.com/sites/x/stuck"}]
    feed.change("stuck")
    feed.change("chat-1")   # read by the PARTIAL backup below; must not be read again after the upgrade
    partial = await store.new_scope()
    assert (await source_adapter.run(partial))["outcome"] == "partial"
    async with store.factory.begin() as session:   # what the old code left: the cursor still at S0
        resource = await session.get(models.Resource, old.resource_id)
        resource.extra_data = {**resource.extra_data, "chat_delta_cursor": s0_cursor}
    await set_status(store, partial.snapshot_id, models.SnapshotStatus.PARTIAL)
    day_ago = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=1)
    async with store.factory.begin() as session:
        job = await session.scalar(select(models.Snapshot.job_id).where(models.Snapshot.id == partial.snapshot_id))
        await session.execute(text("UPDATE snapshots SET created_at = :t, started_at = :t WHERE id = :s"),
                              {"t": day_ago, "s": partial.snapshot_id})
        await session.execute(text("UPDATE snapshots SET created_at = :t, started_at = :t WHERE id = :s"),
                              {"t": day_ago - timedelta(days=1), "s": old.snapshot_id})
        await session.execute(text("UPDATE jobs SET created_at = :t WHERE id = :j"), {"t": day_ago, "j": job})
    # The edits the PARTIAL backup read happened before its run started.
    feed.log[:] = [(day_ago.replace(tzinfo=timezone.utc) - timedelta(hours=6), cid) for _, cid in feed.log]
    feed.newest = {cid: at for at, cid in feed.log}
    views = [await _view(store, s) for s in (old.snapshot_id, partial.snapshot_id)]

    source.message_calls.clear()
    upgraded = await store.new_scope()
    assert (await source_adapter.run(upgraded))["outcome"] == "partial"
    assert feed.rounds[-1] == ("since", day_ago.replace(tzinfo=timezone.utc))   # when the PARTIAL backup's run began
    assert set(source.message_calls) == {"stuck"}
    assert bulk_linked(await histories(store, upgraded.snapshot_id), partial.snapshot_id) == {"chat-alpha", "chat-1"}
    assert (await delta_cursor(store, old.resource_id))["snapshot_id"] == str(upgraded.snapshot_id)
    assert [await _view(store, s) for s in (old.snapshot_id, partial.snapshot_id)] == views


CHATS, CHANGED, STUCK = 6500, 10, 5


async def test_unchanged_cycle_cost_is_o_changed_at_scale(store, source_adapter, caplog):
    """6,500 chats, 5 that never complete, 10 changed per cycle, two cycles: the second cycle reads only its own
    10 changed chats and the 5 stuck ones, probes every other chat once and links them in bulk."""
    import logging
    source = source_adapter.source
    feed = log_feed(source)
    template = await legacy_scope(store)
    assert (await source_adapter.run(template))["outcome"] == "complete"
    async with store.factory() as db:
        attempt = await db.scalar(text("SELECT id FROM chat_capture_attempts WHERE snapshot_id = :s AND state = 'PUBLISHED'"),
                                  {"s": template.snapshot_id})
    names = [f"chat-{c}" for c in range(1, CHATS + 1)]
    stuck = names[:STUCK]
    prior = await store.new_scope()
    async with store.factory.begin() as db:
        await _clone(db, template=attempt, snapshot=prior.snapshot_id, chats=CHATS, messages=2, tag="p", scope=template)
        await db.execute(text("UPDATE snapshot_chat_inventories SET coverage_status = 'PARTIAL', failure_reason = "
                              "'attachments unresolved' WHERE snapshot_id = :s AND chat_id = ANY(CAST(:c AS text[]))"),
                         {"s": prior.snapshot_id, "c": stuck})
        await db.execute(text("UPDATE snapshots SET status = 'PARTIAL' WHERE id = :s"), {"s": prior.snapshot_id})
        resource = await db.get(models.Resource, prior.resource_id)
        resource.extra_data = {**resource.extra_data, "chat_delta_cursor": {"link": "pos-0",
            "snapshot_id": str(prior.snapshot_id), "principal": prior.principal_id, "scope": source.permission_scope_hash}}
    source.chats, source.messages = [], {}
    add_chats(source, names, stuck=set(stuck))

    counts = []
    for cycle in (1, 2):
        changed = names[STUCK + cycle * CHANGED:STUCK + (cycle + 1) * CHANGED]
        for cid in changed:
            feed.change(cid)
        source.message_calls.clear()
        checks = len(feed.checks)
        caplog.clear()
        target = await store.new_scope()
        with caplog.at_level(logging.INFO, logger="shared.chat_capture"):
            assert (await source_adapter.run(target))["outcome"] == "partial"
        history = await histories(store, target.snapshot_id)
        probes = feed.checks[checks:]
        one_by_one = sum(r.getMessage().startswith("chat_incremental_linked ") for r in caplog.records)
        counts.append(dict(cycle=cycle, reads=len(set(source.message_calls)), probes=len(probes),
                           distinct_probes=len(set(probes)), per_chat_links=one_by_one,
                           bulk_linked=len(bulk_linked(history, prior.snapshot_id if cycle == 1 else previous)),
                           published=len(history)))
        print(f"\nSCALE_CURSOR chats={CHATS} stuck={STUCK} changed={CHANGED} {counts[-1]}")
        assert set(source.message_calls) == set(changed) | set(stuck)
        await set_status(store, target.snapshot_id, models.SnapshotStatus.PARTIAL)
        previous = target.snapshot_id
    for count in counts:
        assert count["probes"] == count["distinct_probes"] <= CHATS - STUCK - CHANGED
        assert count["per_chat_links"] == 0
        assert count["bulk_linked"] == CHATS - STUCK - CHANGED


async def test_turn_resumed_from_an_old_round_still_retries_the_partial_priors_chats(store, source_adapter):
    """Mid-upgrade: a turn of the old build recorded its round from the old cursor S0 and the new build resumes
    it. A chat failed in the newer PARTIAL prior must still be read, not linked from S0's clean capture."""
    source = source_adapter.source
    feed = log_feed(source)
    add_chats(source, ["stuck"])
    old = await legacy_scope(store)
    assert (await source_adapter.run(old))["outcome"] == "complete"
    await set_status(store, old.snapshot_id, models.SnapshotStatus.COMPLETED)
    source.messages["stuck"][0]["attachments"] = [{"id": "ref-stuck", "contentType": "reference",
                                                   "contentUrl": "https://example.sharepoint.com/sites/x/stuck"}]
    partial = await store.new_scope()
    assert (await source_adapter.run(partial, full_backup=True))["outcome"] == "partial"
    await set_status(store, partial.snapshot_id, models.SnapshotStatus.PARTIAL)
    resumed = await store.new_scope()
    async with store.factory.begin() as session:
        resource = await session.get(models.Resource, old.resource_id)
        resource.extra_data = {**resource.extra_data, "chat_delta_pending": {
            "snapshot_id": str(resumed.snapshot_id), "link": "pos-0", "since_snapshot": str(old.snapshot_id),
            "changed": [], "principal": old.principal_id, "scope": source.permission_scope_hash}}
    source.message_calls.clear()
    assert (await source_adapter.run(resumed))["outcome"] == "partial"
    assert "stuck" in source.message_calls


@pytest.mark.parametrize("never_complete", [False, True])
async def test_upgrade_of_a_user_who_is_always_partial_loses_nothing(store, source_adapter, monkeypatch, never_complete):
    """TM's shape: the cursor at an old COMPLETE backup, two newer PARTIAL backups of the old rule (the switch off
    is that rule), then this build; or no backup was ever COMPLETE and there is no cursor. Every run holds exactly what Teams holds; the failing chat blocks no other
    chat, never becomes its own baseline, and its edit is there as soon as it can be read, without a new change."""
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    feed, denied = log_feed(source), set()
    add_chats(source, ["chat-1", "chat-2", "stuck"])
    original = source.iter_message_pages

    async def pages(chat_id):
        if chat_id in denied:
            raise ChatGraphError("Graph capture metadata failed with HTTP 500", status_code=500)
        async for page in original(chat_id):
            yield page
    source.iter_message_pages = pages

    def edit(chat_id, body):
        source.messages[chat_id][0]["body"] = {"content": body}
        feed.change(chat_id)

    async def run(status, *, missing=(), scope=None):
        scope = scope or await store.new_scope()
        source.message_calls.clear()
        result = await source_adapter.run(scope)
        await set_status(store, scope.snapshot_id, status)
        rows, published = await point_content(store, scope.snapshot_id)
        assert published == {chat["id"] for chat in source.chats} - set(missing), result
        assert rows == sorted((c, m["id"], m["body"]["content"]) for c in published for m in source.messages[c])
        return scope
    PARTIAL, COMPLETED = models.SnapshotStatus.PARTIAL, models.SnapshotStatus.COMPLETED
    monkeypatch.setenv("CHAT_DELTA_PROMOTE_ON_PARTIAL", "false")
    denied.update({"stuck"} if never_complete else ())
    old = await run(PARTIAL if never_complete else COMPLETED, missing=denied, scope=await legacy_scope(store))
    denied.add("stuck")
    edit("stuck", "edited while it fails")
    edit("chat-1", "one")
    await run(PARTIAL, missing={"stuck"})
    add_chats(source, ["chat-3"])
    edit("chat-1", "two")
    last_old = await run(PARTIAL, missing={"stuck"})
    cursor = await delta_cursor(store, old.resource_id)
    assert cursor is None if never_complete else cursor["snapshot_id"] == str(old.snapshot_id)

    monkeypatch.delenv("CHAT_DELTA_PROMOTE_ON_PARTIAL")
    edit("chat-2", "changed since")
    upgraded = await run(PARTIAL, missing={"stuck"})
    assert set(source.message_calls) == {"chat-2"}   # not chat-1 and chat-3 again; the stuck chat was asked and refused
    assert bulk_linked(await histories(store, upgraded.snapshot_id), last_old.snapshot_id) == {"chat-alpha", "chat-1", "chat-3"}
    edit("chat-3", "three")
    following = await run(PARTIAL, missing={"stuck"})
    assert set(source.message_calls) == {"chat-3"}
    assert (await delta_cursor(store, old.resource_id))["snapshot_id"] == str(following.snapshot_id)
    denied.clear()
    healed = await run(COMPLETED)   # nothing changed since: the edit is two cursor moves old
    assert set(source.message_calls) == {"stuck"}
    assert "delta_unchanged_since_snapshot" not in str((await histories(store, healed.snapshot_id))["stuck"])


async def test_the_switch_goes_back_to_the_last_complete_run_and_forward_again(store, source_adapter, monkeypatch):
    """CHAT_DELTA_PROMOTE_ON_PARTIAL=false: the cursor stays where it is until a run is complete, wherever a newer
    build left it; every run replays from there. On again, the feed restarts at the newest backup."""
    source = source_adapter.source
    feed = log_feed(source)
    add_chats(source, ["chat-1", "chat-2", "stuck"], stuck={"stuck"})
    first = await legacy_scope(store)

    async def run(scope=None):
        scope = scope or await store.new_scope()
        source.message_calls.clear()
        assert (await source_adapter.run(scope))["outcome"] == "partial"
        await set_status(store, scope.snapshot_id, models.SnapshotStatus.PARTIAL)
        return scope
    await run(first)
    left = await delta_cursor(store, first.resource_id)
    assert left["snapshot_id"] == str(first.snapshot_id)
    monkeypatch.setenv("CHAT_DELTA_PROMOTE_ON_PARTIAL", "false")
    for number in (1, 2):
        feed.change(f"chat-{number}")
        await run()
        assert feed.rounds[-1] == left["link"] and await delta_cursor(store, first.resource_id) == left
        assert set(source.message_calls) == {"stuck", *(f"chat-{n}" for n in range(1, number + 1))}
    monkeypatch.setenv("CHAT_DELTA_PROMOTE_ON_PARTIAL", "true")
    again = await run()
    assert feed.rounds[-1][0] == "since" and set(source.message_calls) == {"stuck"}
    assert (await delta_cursor(store, first.resource_id))["snapshot_id"] == str(again.snapshot_id)


@pytest.mark.parametrize("total,old", [(60, 30)])
async def test_chats_published_only_in_later_partial_backups_link_in_bulk(store, source_adapter, caplog, total, old):
    """TM: 3,300 chats per user per cycle linked one transaction each, because the cursor's old backup did not hold them
    COMPLETE. From the newest backup they all link in one step, on the first run after the upgrade already."""
    import logging
    source = source_adapter.source
    feed = log_feed(source)
    template = await legacy_scope(store)
    assert (await source_adapter.run(template))["outcome"] == "complete"
    async with store.factory() as db:
        attempt = await db.scalar(text("SELECT id FROM chat_capture_attempts WHERE snapshot_id = :s AND state = 'PUBLISHED'"),
                                  {"s": template.snapshot_id})
    names = [f"chat-{c}" for c in range(1, total + 1)]
    clean, newest = await store.new_scope(), await store.new_scope()
    async with store.factory.begin() as db:
        await _clone(db, template=attempt, snapshot=clean.snapshot_id, chats=old, messages=2, tag="c", scope=template)
        await _clone(db, template=attempt, snapshot=newest.snapshot_id, chats=total, messages=2, tag="n", scope=template)
        await db.execute(text("UPDATE snapshot_chat_inventories SET coverage_status = 'PARTIAL', failure_reason = "
                              "'attachments unresolved' WHERE snapshot_id = :s AND chat_id = 'chat-1'"), {"s": newest.snapshot_id})
        await db.execute(text("UPDATE snapshots SET status = 'COMPLETED' WHERE id = :s"), {"s": clean.snapshot_id})
        await db.execute(text("UPDATE snapshots SET status = 'PARTIAL' WHERE id = :s"), {"s": newest.snapshot_id})
        resource = await db.get(models.Resource, template.resource_id)
        resource.extra_data = {**resource.extra_data, "chat_delta_cursor": {"link": "pos-0", "snapshot_id": str(clean.snapshot_id),
            "principal": template.principal_id, "scope": source.permission_scope_hash}}
    source.chats, source.messages = [], {}
    add_chats(source, names, stuck={"chat-1"})
    source.message_calls.clear(), caplog.clear()
    target = await store.new_scope()
    with caplog.at_level(logging.INFO, logger="shared.chat_capture"):
        assert (await source_adapter.run(target))["outcome"] == "partial"
    one_by_one = sum(r.getMessage().startswith("chat_incremental_linked ") for r in caplog.records)
    print(f"\nLATER_ONLY chats={total} in_cursor_backup={old} one_by_one={one_by_one} reads={len(set(source.message_calls))}")
    assert set(source.message_calls) == {"chat-1"} and one_by_one == 0
    assert len(bulk_linked(await histories(store, target.snapshot_id), newest.snapshot_id)) == total - 1


@pytest.mark.parametrize("began,finished", [("true", "false"), ("false", "true")], ids=["new-then-old", "old-then-new"])
async def test_workers_of_both_rules_on_one_run_lose_nothing(store, source_adapter, monkeypatch, began, finished):
    """Rolling deploy: a turn of one rule records the round, a turn of the other finishes the run (the switch is the old
    rule). Changes before and during the run are in it or in the next one."""
    from shared.provider_admission import ProviderDeferred
    from shared.provider_runtime import ProviderTurnDeferred
    source = source_adapter.source
    feed = log_feed(source)
    add_chats(source, ["chat-1", "chat-2", "stuck"], stuck={"stuck"})

    def edit(chat_id, body):
        source.messages[chat_id][0]["body"] = {"content": body}
        feed.change(chat_id)

    async def run(scope=None, **changes):
        scope = scope or await store.new_scope()
        assert (await source_adapter.run(scope, **changes))["outcome"] == "partial"
        await set_status(store, scope.snapshot_id, models.SnapshotStatus.PARTIAL)
        return scope
    await run(await legacy_scope(store))
    edit("chat-1", "before")
    calls, mixed = [], await store.new_scope()

    async def hand_back():
        calls.append(1)
        if len(calls) == 3:
            raise ProviderTurnDeferred(ProviderDeferred(None, 1, stage="test_wait"))
    monkeypatch.setenv("CHAT_DELTA_PROMOTE_ON_PARTIAL", began)
    with pytest.raises(ProviderTurnDeferred):
        await source_adapter.run(mixed, check_cancelled=hand_back)
    edit("chat-2", "between the turns")
    monkeypatch.setenv("CHAT_DELTA_PROMOTE_ON_PARTIAL", finished)
    await run(mixed)
    monkeypatch.setenv("CHAT_DELTA_PROMOTE_ON_PARTIAL", "true")
    last = await run()
    rows, published = await point_content(store, last.snapshot_id)
    assert published == {"chat-alpha", "chat-1", "chat-2", "stuck"}
    assert rows == sorted((c, m["id"], m["body"]["content"]) for c in published for m in source.messages[c])


async def test_messages_of_a_chat_failing_in_a_partial_run_are_captured_by_the_next(store, source_adapter):
    """2026-12-01, 12,183 messages lost: a failed run moved its cursor past messages it had not stored. The same trap here:
    the feed names chat x, x fails in that PARTIAL run, the feed moves on and is silent about x from then on, and x's own
    newest change is older than its last COMPLETE read, so the direct check calls it unchanged too. It is not COMPLETE
    in that backup, so the next run reads it."""
    from shared.chat_capture_graph import ChatGraphError
    from test_chat_export_fallback_postgres import chat_items
    source = source_adapter.source
    feed = log_feed(source)
    add_chats(source, ["chat-1", "x"])
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await set_status(store, first.snapshot_id, models.SnapshotStatus.COMPLETED)

    source.messages["x"] = [{"id": "m-x2", "body": {"content": "arrived"}, "attachments": []}, *source.messages["x"]]
    feed.change("x")
    feed.newest["x"] = datetime(2021, 1, 1, tzinfo=timezone.utc)
    pages = source.iter_message_pages

    async def failing(chat_id):
        if chat_id == "x":
            raise ChatGraphError("Graph capture metadata failed with HTTP 503", status_code=503)
        async for page in pages(chat_id):
            yield page
    source.iter_message_pages = failing
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "partial"
    await set_status(store, second.snapshot_id, models.SnapshotStatus.PARTIAL)
    assert (await delta_cursor(store, first.resource_id))["snapshot_id"] == str(second.snapshot_id)

    source.iter_message_pages = pages
    source.message_calls.clear()
    third = await store.new_scope()
    assert (await source_adapter.run(third))["outcome"] == "complete"
    assert feed.rounds[-1] == "pos-1" and set(source.message_calls) == {"x"}
    assert await chat_items(store, third.snapshot_id, "x") == {"m-x", "m-x2"}


async def test_a_refused_restart_starts_the_feed_now_and_costs_one_run(store, source_adapter):
    """Microsoft may refuse a feed that starts hours back. The run then checks every chat itself, and the feed started now
    is the next run's position: not another refusal in every cycle."""
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    feed = log_feed(source)
    add_chats(source, ["chat-1", "chat-2", "stuck"], stuck={"stuck"})
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "partial"
    await set_status(store, first.snapshot_id, models.SnapshotStatus.PARTIAL)
    async with store.factory.begin() as session:   # as an old build leaves it: PARTIAL backup, no cursor
        resource = await session.get(models.Resource, first.resource_id)
        resource.extra_data = {k: v for k, v in resource.extra_data.items() if k != "chat_delta_cursor"}
        await session.execute(text("UPDATE snapshots SET created_at = created_at - interval '8 hours'"))
    answer, hour_ago = source.message_delta, datetime.now(timezone.utc) - timedelta(hours=1)

    async def refused(link, *, since=None):
        if link is None and since < hour_ago:
            raise ChatGraphError("Graph capture metadata failed with HTTP 400", status_code=400)
        return await answer(link, since=since)
    source.message_delta = refused
    for number in (1, 2):
        feed.change(f"chat-{number}")
        source.message_calls.clear()
        scope = await store.new_scope()
        assert (await source_adapter.run(scope))["outcome"] == "partial"
        await set_status(store, scope.snapshot_id, models.SnapshotStatus.PARTIAL)
        assert set(source.message_calls) == {"stuck", f"chat-{number}"}
        assert (await delta_cursor(store, first.resource_id))["snapshot_id"] == str(scope.snapshot_id)
    assert [r if isinstance(r, str) else r[0] for r in feed.rounds[-2:]] == ["since", "pos-1"]
