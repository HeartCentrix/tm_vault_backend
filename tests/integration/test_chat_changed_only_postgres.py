"""Changed-only chat reads: a chat the per-user delta feed reports changed is rebuilt from its prior
COMPLETE capture plus the feed's message payloads, reading Graph only for those messages (one edit
in a 1,369-message chat re-read ~28 pages). The result must equal a full re-read exactly; any doubt
reads the whole chat."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import func, select, update

from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_chat_catalogue_entry_postgres import legacy_scope, source_adapter  # noqa: F401
from shared import models

pytestmark = pytest.mark.integration

# Created two days ago; edits land after the first backup read the chat (probe times are compared
# with real read times).
T0 = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(days=2)
HOSTED = "https://graph.microsoft.com/v1.0/chats/chat-alpha/messages/{}/hostedContents/aWQ9/$value"


def stamp(when):
    return when.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def msg(i, *, body=None, modified=None, hosted=False):
    created = T0 + timedelta(minutes=i)
    content = body or f"message {i}"
    if hosted:
        content += f' <img src="{HOSTED.format(f"m{i}")}">'
    return {"id": f"m{i}", "chatId": "chat-alpha", "messageType": "message", "replyToId": None,
            "createdDateTime": stamp(created), "lastModifiedDateTime": stamp(modified or created),
            "etag": stamp(modified or created), "deletedDateTime": None,
            "body": {"contentType": "html", "content": content}, "attachments": []}


class Feed:
    """The per-user delta feed: each round hands out the records queued for it."""

    def __init__(self, source):
        self.rounds, self.queue = [], []
        source.message_delta = self.delta

    async def delta(self, link, *, since=None):
        self.rounds.append(link)
        records = self.queue.pop(0) if link else []
        changed = {}
        for record in records:
            changed.setdefault(record["chatId"], []).append(deepcopy(record))
        return changed, f"link-{len(self.rounds)}"


async def settle(store, snapshot_id):
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == snapshot_id)
                              .values(status=models.SnapshotStatus.COMPLETED))


async def inventory(store, snapshot_id, chat_id="chat-alpha"):
    async with store.factory() as session:
        return sorted((await session.execute(
            select(models.ChatInventoryItem.logical_key, models.ChatInventoryItem.version_id)
            .join(models.SnapshotChatInventory, models.SnapshotChatInventory.inventory_id == models.ChatInventoryItem.inventory_id)
            .where(models.SnapshotChatInventory.snapshot_id == snapshot_id,
                   models.SnapshotChatInventory.chat_id == chat_id))).all())


@pytest.fixture
def big_chat(source_adapter):
    source = source_adapter.source
    source.messages["chat-alpha"] = [msg(i, hosted=i in (3, 40)) for i in range(120)]
    feed = Feed(source)
    latest = {"at": T0 + timedelta(minutes=119)}

    async def latest_message_change(chat_id):
        latest["calls"] = latest.get("calls", 0) + 1
        return latest["at"]
    source.latest_message_change = latest_message_change
    return source, feed, latest


async def full_reference(store, source_adapter):
    """A requested full backup re-reads the chat: the inventory a changed-only capture must equal."""
    scope = await store.new_scope()
    assert (await source_adapter.run(scope, full_backup=True))["outcome"] == "complete"
    return await inventory(store, scope.snapshot_id)


async def test_edit_new_and_deleted_message_read_only_from_the_feed(store, source_adapter, big_chat, caplog):
    source, feed, latest = big_chat
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)

    now = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=1)
    edited = msg(40, body="message 40 edited", modified=now, hosted=True)
    added = msg(500, modified=now + timedelta(seconds=1))
    deleted = {**msg(7, modified=now + timedelta(seconds=2)), "deletedDateTime": stamp(now + timedelta(seconds=2)),
               "body": {"contentType": "text", "content": ""}}
    messages = source.messages["chat-alpha"]
    messages[40], messages[7] = edited, deleted
    messages.insert(0, added)
    feed.queue.append([edited, added, deleted])
    latest["at"] = now + timedelta(seconds=2)
    latest["calls"] = 0
    reads, hosted = len(source.message_calls), len(source.hosted_calls)

    caplog.set_level("INFO")
    second = await store.new_scope()
    result = await source_adapter.run(second)
    assert result["outcome"] == "complete", result["failure_reason"]
    assert latest["calls"] == 0 and source.topup_calls == ("chat-alpha",)   # one request: its changes, newest first
    assert source.message_calls[reads:] == []                       # no page of the chat was read
    assert source.hosted_calls[hosted:] == [("chat-alpha", "m40")]  # only the edited message's images
    assert "chat_changed_only_capture chat=chat-alpha changed=2 deleted=1 reused=" in caplog.text
    await settle(store, second.snapshot_id)
    assert await inventory(store, second.snapshot_id) == await full_reference(store, source_adapter)


async def test_change_newer_than_the_feed_is_read_from_the_gap_not_the_whole_chat(store, source_adapter, big_chat, caplog):
    """The one-request check shows a change newer than the feed's newest record (the feed missed an
    edit, Railway 2026-11-05; or the user kept chatting during the run, Railway 2026-11-06: a ~4,000
    message 1:1 was re-read page by page for 3+ minutes). Only messages modified after the feed's
    newest record are listed, newest first, and the capture stays changed-only."""
    source, feed, latest = big_chat
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)

    now = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=1)
    edited = msg(5, body="edited", modified=now)
    missed = msg(9, body="edited too", modified=now + timedelta(hours=1))
    source.messages["chat-alpha"][5], source.messages["chat-alpha"][9] = edited, missed
    feed.queue.append([edited])
    latest["at"] = now + timedelta(hours=1)
    reads = len(source.message_calls)

    caplog.set_level("INFO")
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert source.message_calls[reads:] == []                  # no page of the whole chat
    assert source.topup_calls == ("chat-alpha",)
    assert "chat_changed_only_capture chat=chat-alpha changed=2 deleted=0 reused=" in caplog.text
    await settle(store, second.snapshot_id)
    assert await inventory(store, second.snapshot_id) == await full_reference(store, source_adapter)


async def test_what_the_feed_leaves_out_beside_a_newer_message_is_captured(store, source_adapter, big_chat, caplog):
    """Measured 2026-12-22: a feed resumed by its token never names an edit of a message older than the feed. Here it
    names only the newer message, which is also the chat's newest change, so nothing else shows the edit."""
    source, feed, latest = big_chat
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)

    now = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=1)
    added = msg(500, modified=now + timedelta(seconds=2))
    source.messages["chat-alpha"][5] = msg(5, body="edited", modified=now)
    source.messages["chat-alpha"][:0] = [added, {**msg(499, modified=now + timedelta(seconds=1)),
        "messageType": "systemEventMessage", "eventDetail": {"@odata.type": "#microsoft.graph.callEndedEventMessageDetail"}}]
    feed.queue.append([added])
    latest["at"] = now + timedelta(seconds=2)
    reads = len(source.message_calls)
    caplog.set_level("INFO")
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert source.message_calls[reads:] == []   # still no page of the whole chat
    assert "chat_changed_only_capture chat=chat-alpha changed=3 deleted=0 reused=" in caplog.text
    await settle(store, second.snapshot_id)
    assert await inventory(store, second.snapshot_id) == await full_reference(store, source_adapter)


async def test_an_edit_a_partial_backup_holds_is_not_taken_back_by_the_next(store, source_adapter, big_chat):
    """A user whose runs stay PARTIAL: run 2 finds the edit the feed leaves out by its own check, run 3 gets a new message
    of the same chat. Run 3 must start from run 2's capture, not from the last COMPLETE run's, which lacks the edit."""
    from shared.chat_capture_graph import ChatGraphError
    source, feed, latest = big_chat
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)

    async def refused(url):
        raise ChatGraphError("refused", status_code=403)
    source.resolve_file = refused
    source.chats.append({"id": "stuck", "topic": "stuck"})
    source.messages["stuck"] = [{"id": "s1", "body": {"content": "s"}, "attachments": [
        {"id": "ref", "contentType": "reference", "contentUrl": "https://example.sharepoint.com/sites/x/stuck"}]}]

    async def run(records):
        feed.queue.append(records)
        scope = await store.new_scope()
        assert (await source_adapter.run(scope))["outcome"] == "partial"
        async with store.factory.begin() as session:
            await session.execute(update(models.Snapshot).where(models.Snapshot.id == scope.snapshot_id)
                                  .values(status=models.SnapshotStatus.PARTIAL))
        return dict(await inventory(store, scope.snapshot_id))
    latest["at"] = datetime.now(timezone.utc).replace(microsecond=0)
    source.messages["chat-alpha"][5] = msg(5, body="edited", modified=latest["at"])
    second = await run([])
    latest["at"] += timedelta(minutes=1)
    added = msg(500, modified=latest["at"])
    source.messages["chat-alpha"].insert(0, added)
    third = await run([added])
    assert second.items() <= third.items() and len(third) == len(second) + 1


@pytest.mark.parametrize("case", ["probe_newer", "system_event", "removed", "resumed", "kill_switch", "reconcile"])
async def test_any_doubt_reads_the_whole_chat(store, source_adapter, big_chat, caplog, monkeypatch, case):
    source, feed, latest = big_chat
    first = await legacy_scope(store)
    await source_adapter.run(first)
    await settle(store, first.snapshot_id)

    now = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=1)
    edited = msg(5, body="edited", modified=now)
    source.messages["chat-alpha"][5] = edited
    records, latest["at"] = [edited], now
    if case == "probe_newer":      # the feed missed a later edit and the gap is too big to list
        missed = msg(9, body="edited too", modified=now + timedelta(hours=1))
        source.messages["chat-alpha"][9] = missed
        latest["at"] = now + timedelta(hours=1)
        monkeypatch.setenv("CHAT_CHANGED_ONLY_GAP_PAGES", "0")
    elif case == "system_event":
        records.append({**msg(600, modified=now), "messageType": "systemEventMessage"})
    elif case == "removed":
        records.append({"id": "m11", "chatId": "chat-alpha", "@removed": {"reason": "deleted"}})
    elif case == "kill_switch":
        monkeypatch.setenv("CHAT_CHANGED_ONLY_READ", "false")
    elif case == "reconcile":      # the full check is due and slicing is switched off
        monkeypatch.setenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "0")
        monkeypatch.setenv("CHAT_RECONCILE_SLICE_PAGES", "0")
    feed.queue.append(records)
    second = await store.new_scope()
    if case == "resumed":          # a resumed turn kept the changed chat ids, not the payloads
        feed.queue.clear()
        async with store.factory.begin() as session:
            resource = await session.get(models.Resource, second.resource_id)
            resource.extra_data = {**resource.extra_data, "chat_delta_pending": {
                "snapshot_id": str(second.snapshot_id), "link": "link-9", "since_snapshot": str(first.snapshot_id),
                "changed": ["chat-alpha"], "principal": second.principal_id, "scope": source.permission_scope_hash}}
    reads = len(source.message_calls)
    caplog.set_level("INFO")
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert "chat-alpha" in source.message_calls[reads:]
    if case != "kill_switch":
        assert "chat_changed_only_fallback chat=chat-alpha reason=" in caplog.text
    await settle(store, second.snapshot_id)
    assert await inventory(store, second.snapshot_id) == await full_reference(store, source_adapter)


async def test_one_edit_never_loads_the_prior_chat_into_memory(store, source_adapter, big_chat):
    """Changed-only loaded the prior capture's payloads and then the staged chat's payloads (~14 KB
    per item; out of memory at ~9x) to rebuild a chat for one edited message."""
    import gc
    import tracemalloc
    source, feed, latest = big_chat
    source.messages["chat-alpha"] = [msg(i, body="x" * 65536 + str(i)) for i in range(320)]
    latest["at"] = T0 + timedelta(minutes=319)
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)
    now = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=1)
    edited = msg(40, body="message 40 edited", modified=now)
    source.messages["chat-alpha"][40] = edited
    feed.queue.append([edited])
    latest["at"] = now
    reads = len(source.message_calls)
    second = await store.new_scope()
    gc.collect()
    tracemalloc.start()
    try:
        result = await source_adapter.run(second)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert result["outcome"] == "complete" and source.message_calls[reads:] == []
    assert peak < 8 * 1024 * 1024, f"one edit held {peak / 1024 / 1024:.1f} MiB for 21 MB of prior payloads"
async def test_changed_chat_rebuild_streams_the_inventory(store, source_adapter, caplog):
    """Each changed chat loaded its whole prior inventory and then the whole rebuilt one, payloads
    included, both resident at once (37k rows for TM's biggest chat, 8 chats in parallel). Only keys
    and observation hashes are held now."""
    import tracemalloc
    source = source_adapter.source
    count, width = 2000, 16384
    source.messages["chat-alpha"] = [msg(i, body=f"message {i} " + "x" * width) for i in range(count)]
    feed = Feed(source)
    latest = {"at": T0 + timedelta(minutes=count - 1)}

    async def latest_message_change(chat_id):
        return latest["at"]
    source.latest_message_change = latest_message_change
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)

    now = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=1)
    edited = msg(5, body="edited", modified=now)
    source.messages["chat-alpha"][5] = edited
    feed.queue.append([edited])
    latest["at"] = now
    caplog.set_level("INFO")
    second = await store.new_scope()
    tracemalloc.start()
    try:
        result = await source_adapter.run(second)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert result["outcome"] == "complete", result["failure_reason"]
    assert "chat_changed_only_capture chat=chat-alpha changed=1 deleted=0" in caplog.text
    assert peak < count * width / 2, peak


async def test_refused_database_copy_stages_the_kept_rows_in_batches(store, source_adapter, big_chat, monkeypatch, caplog):
    from shared import chat_catalogue as catalogue
    source, feed, latest = big_chat
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)

    now = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=1)
    edited = msg(40, body="message 40 edited", modified=now, hosted=True)
    source.messages["chat-alpha"][40] = edited
    feed.queue.append([edited])
    latest["at"] = now
    batches, stage = [], catalogue.stage_versions

    async def refused(session, **kwargs):
        return None   # refused (copy_versions contract)

    async def counting(session, **kwargs):
        batches.append(len(kwargs["items"]))
        return await stage(session, **kwargs)
    monkeypatch.setattr(catalogue, "copy_versions", refused)
    monkeypatch.setattr(catalogue, "stage_versions", counting)
    caplog.set_level("INFO")
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert "chat_changed_only_capture chat=chat-alpha changed=1 deleted=0" in caplog.text
    assert batches and max(batches) <= 200
    await settle(store, second.snapshot_id)
    monkeypatch.setattr(catalogue, "stage_versions", stage)
    assert await inventory(store, second.snapshot_id) == await full_reference(store, source_adapter)


def created(message):
    return datetime.fromisoformat(message["createdDateTime"].replace("Z", "+00:00"))


def sliceable(source, hidden=()):
    """Graph's createdDateTime-desc listing below a cursor, in bounded slices, and the single-message GET
    (None: 404). ``hidden`` messages are left out of listings but still answer the GET."""
    calls = []

    async def message_slice(chat_id, before, *, max_pages):
        calls.append(before)
        rows = sorted((m for m in source.messages[chat_id] if m["id"] not in hidden), key=created, reverse=True)
        rows = [m for m in rows if before is None or created(m) < before]
        return deepcopy(rows[:50 * max_pages]), len(rows) <= 50 * max_pages

    async def get_message(chat_id, message_id):
        return deepcopy(next((m for m in source.messages[chat_id] if m["id"] == message_id), None))
    source.message_slice, source.get_message = message_slice, get_message
    return calls


async def message_ids(store, snapshot_id):
    async with store.factory() as session:
        return set((await session.scalars(select(models.ChatItemVersion.graph_id)
            .join(models.ChatInventoryItem, models.ChatInventoryItem.version_id == models.ChatItemVersion.id)
            .join(models.SnapshotChatInventory, models.SnapshotChatInventory.inventory_id == models.ChatInventoryItem.inventory_id)
            .where(models.SnapshotChatInventory.snapshot_id == snapshot_id))).all())


async def provenance(store, snapshot_id):
    async with store.factory() as session:
        attempt = await session.scalar(select(models.ChatCaptureAttempt).where(
            models.ChatCaptureAttempt.snapshot_id == snapshot_id, models.ChatCaptureAttempt.state == "PUBLISHED"))
    return next(e for e in attempt.evidence_history if isinstance(e, dict) and e.get("source_observed_at"))


async def test_weekly_full_check_reads_one_bounded_slice_per_run(store, source_adapter, monkeypatch, caplog):
    """The weekly full read listed every page of a due chat in one run (TM's biggest chat ~750 pages at
    1 request/s; at 200x longer than the week itself). Each due run now checks one slice of at most
    CHAT_RECONCILE_SLICE_PAGES pages below a cursor, newest first, and keeps the full read's guarantees
    window by window: an edit the modification time does not show is re-read, a message Graph no longer
    has (single GET: 404) is dropped, one the listing skipped but the GET still returns is kept. A quiet
    window is linked, not rebuilt; the cycle's start becomes the chat's last full check."""
    from shared import chat_catalogue as catalogue
    source = source_adapter.source
    source.messages["chat-alpha"] = [msg(i) for i in range(130)]       # 3 pages, oldest first
    feed = Feed(source)
    feed.queue.extend([[]] * 10)                                        # the feed never reports the chat

    async def latest_message_change(chat_id):
        return T0 + timedelta(minutes=129)
    source.latest_message_change = latest_message_change
    hidden = set()
    slices = sliceable(source, hidden)
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)
    monkeypatch.setenv("CHAT_RECONCILE_SLICE_PAGES", "1")
    monkeypatch.setenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "0")          # always due
    copies, copy = [], catalogue.copy_versions

    async def counting(session, **kwargs):
        copies.append(kwargs["excluded_groups"])
        return await copy(session, **kwargs)
    monkeypatch.setattr(catalogue, "copy_versions", counting)
    reads = len(source.message_calls)

    async def rows():
        async with store.factory() as session:
            return await session.scalar(select(func.count()).select_from(models.ChatInventoryItem))

    caplog.set_level("INFO")
    before = await rows()
    second = await store.new_scope()                                    # run 2: m81..m129, unchanged
    assert (await source_adapter.run(second))["outcome"] == "complete"
    await settle(store, second.snapshot_id)
    assert slices == [None] and copies == [] and await rows() == before
    assert await inventory(store, second.snapshot_id) == await inventory(store, first.snapshot_id)
    cycle = await provenance(store, second.snapshot_id)
    assert cycle["reconcile_cursor"] and cycle["reconcile_started_at"]

    messages = source.messages["chat-alpha"]
    messages[70] = {**messages[70], "body": {"contentType": "html", "content": "edited, same modification time"}}
    del messages[75]                                                    # gone from Graph
    hidden.add("m60")                                                   # skipped by the listing only
    messages.pop(10)                                                    # gone, in the last window
    third = await store.new_scope()                                     # run 3: m30..m80
    assert (await source_adapter.run(third))["outcome"] == "complete"
    await settle(store, third.snapshot_id)
    assert slices[1:] == [created(msg(80)) + timedelta(seconds=1)]
    kept = await message_ids(store, third.snapshot_id)
    assert "m75" not in kept and {"m60", "m10", "m70"} <= kept

    fourth = await store.new_scope()                                    # run 4: m0..m29, the listing ends
    assert (await source_adapter.run(fourth))["outcome"] == "complete"
    await settle(store, fourth.snapshot_id)
    assert slices[2:] == [created(msg(29)) + timedelta(seconds=1)]     # slice 2 listed 50 of m29..m80
    assert "m10" not in await message_ids(store, fourth.snapshot_id)
    assert source.message_calls[reads:] == []                           # never a whole-chat read
    done = await provenance(store, fourth.snapshot_id)
    assert not done.get("reconcile_cursor") and done["full_observed_at"] == cycle["reconcile_started_at"]
    monkeypatch.setattr(catalogue, "copy_versions", copy)
    assert await inventory(store, fourth.snapshot_id) == await full_reference(store, source_adapter)


@pytest.mark.parametrize("slow", ["listing", "rebuild"])
async def test_slice_past_the_capture_deadline_publishes_nothing(store, source_adapter, monkeypatch, slow):
    """The slice runs inside the capture budget: past the deadline nothing is published, the cursor stays,
    and no live attempt is left holding the chat."""
    import asyncio
    source = source_adapter.source
    source.messages["chat-alpha"] = [msg(i) for i in range(130)]
    feed = Feed(source)
    feed.queue.extend([[]] * 5)

    async def latest_message_change(chat_id):
        return T0 + timedelta(minutes=129)
    source.latest_message_change = latest_message_change
    slices = sliceable(source)
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)
    monkeypatch.setenv("CHAT_RECONCILE_SLICE_PAGES", "1")
    monkeypatch.setenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "0")
    monkeypatch.setenv("CHAT_CAPTURE_DEADLINE_S", "0.2")
    from shared import chat_catalogue as catalogue
    listing, copy = source.message_slice, catalogue.copy_versions

    async def slow_listing(*args, **kwargs):
        await asyncio.sleep(5)
        return await listing(*args, **kwargs)

    async def slow_copy(session, **kwargs):
        await asyncio.sleep(5)
        return await copy(session, **kwargs)
    if slow == "listing":
        source.message_slice = slow_listing
    else:                        # inside the rebuild: an edit the modification time does not show
        source.messages["chat-alpha"][100] = msg(100, body="edited")
        monkeypatch.setattr(catalogue, "copy_versions", slow_copy)
    second = await store.new_scope()
    result = await source_adapter.run(second)
    assert result["outcome"] != "complete"
    async with store.factory() as session:
        states = (await session.scalars(select(models.ChatCaptureAttempt.state).where(
            models.ChatCaptureAttempt.snapshot_id == second.snapshot_id))).all()
    assert "PUBLISHED" not in states and not set(states) & {"CREATED", "ENUMERATING", "CONTENT_PENDING", "VERIFYING", "READY"}
    assert ("FAILED" in states) == (slow == "rebuild")                 # the rebuild's attempt was discarded
    assert await message_ids(store, second.snapshot_id) == set()


async def test_changed_chat_due_for_its_full_check_reads_one_slice_not_every_page(store, source_adapter, monkeypatch, caplog):
    """A chat the feed reports changed while its full check is due was read whole; the slice now rides
    along the changed-only rebuild: the feed's edit and the slice's window are re-read, the rest copied."""
    source = source_adapter.source
    source.messages["chat-alpha"] = [msg(i) for i in range(130)]
    feed = Feed(source)
    latest = {"at": T0 + timedelta(minutes=129)}

    async def latest_message_change(chat_id):
        return latest["at"]
    source.latest_message_change = latest_message_change
    slices = sliceable(source)
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)
    monkeypatch.setenv("CHAT_RECONCILE_SLICE_PAGES", "1")
    monkeypatch.setenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "0")

    now = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=1)
    edited = msg(5, body="edited", modified=now)                        # outside the first window
    messages = source.messages["chat-alpha"]
    messages[5] = edited
    del messages[100]                                                   # gone, inside the first window
    feed.queue.extend([[edited], [], []])
    latest["at"] = now
    reads = len(source.message_calls)
    caplog.set_level("INFO")
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    await settle(store, second.snapshot_id)
    assert slices == [None] and source.message_calls[reads:] == []
    assert "chat_changed_only_capture chat=chat-alpha changed=1 deleted=0" in caplog.text
    assert "m100" not in await message_ids(store, second.snapshot_id)
    assert (await provenance(store, second.snapshot_id))["reconcile_cursor"]
    assert await inventory(store, second.snapshot_id) == await full_reference(store, source_adapter)


async def test_changed_only_without_a_due_sweep_never_loads_the_prior_rows(store, source_adapter, big_chat, caplog, monkeypatch):
    """Only the sweep's link compares with the prior rows: a plain changed chat (TM's biggest ~37k rows,
    8 in parallel) must not load and hold its whole inventory every run."""
    from shared import chat_capture
    source, feed, latest = big_chat
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)
    now = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=1)
    edited = msg(40, body="message 40 edited", modified=now)
    source.messages["chat-alpha"][40] = edited
    feed.queue.append([edited])
    latest["at"] = now
    loads, real = [], chat_capture._prior_rows

    async def spy(*args, **kwargs):
        loads.append(kwargs)
        return await real(*args, **kwargs)
    monkeypatch.setattr(chat_capture, "_prior_rows", spy)
    caplog.set_level("INFO")
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert "chat_changed_only_capture chat=chat-alpha changed=1 deleted=0" in caplog.text
    assert loads == []
    await settle(store, second.snapshot_id)
    assert await inventory(store, second.snapshot_id) == await full_reference(store, source_adapter)
