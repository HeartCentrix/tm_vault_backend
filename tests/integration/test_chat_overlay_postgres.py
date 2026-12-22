"""Chat overlay snapshots: an incremental where some chats changed owns only the changed chats'
rows; every unchanged chat is inherited from the full base snapshot through
snapshot_items_effective() instead of being copied (TM scale: most users have one changed chat
a day, and the copy wrote every row of every unchanged chat every day)."""
from __future__ import annotations

from datetime import datetime, timezone

import pytest
from sqlalchemy import select, text, update

from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_chat_catalogue_entry_postgres import api, delta_source, legacy_scope, source_adapter  # noqa: F401
from shared import chat_catalogue, models

pytestmark = pytest.mark.integration

OLD = datetime(2020, 1, 1, tzinfo=timezone.utc)


async def settle(store, snapshot_id):
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == snapshot_id)
                              .values(status=models.SnapshotStatus.COMPLETED))


async def own_rows(store, snapshot_id):
    async with store.factory() as session:
        return sorted(tuple(r) for r in (await session.execute(text(
            "SELECT metadata->>'chat_id', external_id, chat_version_id FROM snapshot_items WHERE snapshot_id = :s"),
            {"s": snapshot_id})).all())


async def keys_of(store, snapshot_id, chat):
    async with store.factory() as session:
        return set(await session.scalars(text(
            "SELECT external_id FROM snapshot_items WHERE snapshot_id = :s AND metadata->>'chat_id' = :c"),
            {"s": snapshot_id, "c": chat}))


async def removals(store, snapshot_id):
    async with store.factory() as session:
        return set(await session.scalars(text(
            "SELECT external_id FROM snapshot_overlay_removals WHERE snapshot_id = :s"), {"s": snapshot_id}))


async def effective(store, snapshot_id):
    async with store.factory() as session:
        return sorted((await session.execute(text(
            "SELECT external_id, chat_version_id FROM snapshot_items_effective(:s)"), {"s": snapshot_id})).all())


async def expected_rows(store, snapshot_id):
    """What a full copy holds: every published chat inventory's (key, version), one row each."""
    async with store.factory() as session:
        return sorted((await session.execute(select(models.ChatInventoryItem.logical_key, models.ChatInventoryItem.version_id)
            .join(models.SnapshotChatInventory, models.SnapshotChatInventory.inventory_id == models.ChatInventoryItem.inventory_id)
            .where(models.SnapshotChatInventory.snapshot_id == snapshot_id))).all())


def chats(source, *names):
    for name in names:
        source.chats.append({"id": name, "topic": name})
        source.messages[name] = [{"id": f"{name}-m{i}", "body": {"content": f"{name} {i}"}, "attachments": []}
                                 for i in range(3)]


def changed_only(source, *names):
    async def latest(chat_id):
        return datetime.now(timezone.utc) if chat_id in names else OLD
    source.latest_message_change = latest


@pytest.fixture(autouse=True)
def small_tenant(monkeypatch):
    # Three-message chats: one changed chat is far above the 25% compaction ratio meant for real users.
    monkeypatch.setenv("CHAT_OVERLAY_MAX_RATIO", "1")
    monkeypatch.delenv("CHAT_OVERLAY_ENABLED", raising=False)   # default on


async def test_incremental_with_one_changed_chat_owns_only_that_chats_rows(store, source_adapter, caplog):
    source = source_adapter.source
    chats(source, "chat-beta", "chat-gamma", "chat-delta")
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=OLD)
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)

    # beta edited; delta left the user's chats: unchanged alpha + gamma are inherited, not copied.
    source.messages["chat-beta"][1]["body"] = {"content": "edited"}
    source.chats = [c for c in source.chats if c["id"] != "chat-delta"]
    changed_only(source, "chat-beta")
    feed.append({"chat-beta"})
    second = await store.new_scope()
    caplog.set_level("INFO")
    assert (await source_adapter.run(second))["outcome"] == "complete"
    async with store.factory() as session:
        snapshot = await session.get(models.Snapshot, second.snapshot_id)
    assert snapshot.overlay_base_id == first.snapshot_id
    assert "chat_overlay_compacted" not in caplog.text   # CHAT_OVERLAY_DIFF_RULE off: no extra counts
    own = await own_rows(store, second.snapshot_id)
    # Only beta's edited message is owned; its two unchanged messages are inherited from the base.
    assert [chat for chat, *_ in own] == ["chat-beta"]
    # Removed: the chat that left, and the edited message's earlier version; nothing else of beta.
    assert await removals(store, second.snapshot_id) == (await keys_of(store, first.snapshot_id, "chat-delta")
                                                          | {key for _, key, _ in own})
    assert await effective(store, second.snapshot_id) == await expected_rows(store, second.snapshot_id)
    async with store.factory() as session:
        counted = await api().catalogue_snapshot_result(session, second.snapshot_id)
    assert counted["item_count"] == 7 and counted["new_item_count"] == 1
    await settle(store, second.snapshot_id)

    # Next day gamma changes: still one level over the first full base; beta (changed since the base)
    # carries only its edited message, not the whole chat again (Railway 2026-11-06: four chats with
    # 1-7 new messages re-copied 4,084 identical rows + 4,084 removals on a no-change run).
    source.messages["chat-gamma"].append({"id": "chat-gamma-new", "body": {"content": "new"}, "attachments": []})
    changed_only(source, "chat-gamma")
    feed.append({"chat-gamma"})
    third = await store.new_scope()
    assert (await source_adapter.run(third))["outcome"] == "complete"
    async with store.factory() as session:
        assert (await session.get(models.Snapshot, third.snapshot_id)).overlay_base_id == first.snapshot_id
    own = await own_rows(store, third.snapshot_id)
    assert [chat for chat, *_ in own] == ["chat-beta", "chat-gamma"]
    # beta, linked this run, copies only its edited message; that key's base version is removed beside the copy
    # (harmless: the own row wins, and a superseded capture can never uncover it).
    assert await removals(store, third.snapshot_id) == (await keys_of(store, first.snapshot_id, "chat-delta")
                                                         | {key for chat, key, _ in own if chat == "chat-beta"})
    assert await effective(store, third.snapshot_id) == await expected_rows(store, third.snapshot_id)
    # The earlier overlay is untouched.
    assert await effective(store, second.snapshot_id) == await expected_rows(store, second.snapshot_id)


@pytest.mark.parametrize("env", [{"CHAT_OVERLAY_ENABLED": "false"}, {"CHAT_OVERLAY_MAX_RATIO": "0.25"},
                                 {"CHAT_OVERLAY_MAX_AGE_DAYS": "0"}])
async def test_kill_switch_and_compaction_copy_every_unchanged_chat_as_before(store, source_adapter, monkeypatch, env):
    source = source_adapter.source
    chats(source, "chat-beta")
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=OLD)
    first = await legacy_scope(store)
    await source_adapter.run(first)
    await settle(store, first.snapshot_id)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    changed_only(source, "chat-beta")
    feed.append({"chat-beta"})
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    async with store.factory() as session:
        assert (await session.get(models.Snapshot, second.snapshot_id)).overlay_base_id is None
    assert sorted((k, v) for _, k, v in await own_rows(store, second.snapshot_id)) == await expected_rows(store, second.snapshot_id)


async def test_per_chat_link_copies_from_an_overlay_source(store, source_adapter, caplog, monkeypatch):
    """Without the feed, each unchanged chat links its prior capture one by one; when that capture's
    backup is an overlay, its rows are read through snapshot_items_effective (not re-staged)."""
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    chats(source, "chat-beta")
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=OLD)
    first = await legacy_scope(store)
    await source_adapter.run(first)
    await settle(store, first.snapshot_id)
    changed_only(source, "chat-beta")
    feed.append({"chat-beta"})
    second = await store.new_scope()
    await source_adapter.run(second)
    await settle(store, second.snapshot_id)
    async with store.factory() as session:
        assert (await session.get(models.Snapshot, second.snapshot_id)).overlay_base_id == first.snapshot_id

    changed_only(source)
    monkeypatch.setenv("CHAT_DELTA_BULK_LINK", "false")   # no feed at all (a failed resume restarts it at the prior)
    third = await store.new_scope()
    caplog.set_level("INFO")
    assert (await source_adapter.run(third))["outcome"] == "complete"
    assert "chat_incremental_linked" in caplog.text and "chat_incremental_reused" not in caplog.text
    assert await effective(store, third.snapshot_id) == await expected_rows(store, third.snapshot_id)


# ---- Overlay vs copy twin: every catalogue reader must answer the same for both. ----

CARD = {"id": "card-1", "contentType": "application/vnd.microsoft.card.adaptive", "content": "{}"}


async def overlay_and_twin(store, source_adapter, monkeypatch):
    """(base, overlay, twin): ``overlay`` inherits chat-alpha + chat-gamma from ``base`` and owns
    chat-beta; ``twin`` is the same backup written the copy way (every row its own). All COMPLETED."""
    monkeypatch.setenv("CHAT_OVERLAY_ENABLED", "true")
    monkeypatch.setenv("CHAT_OVERLAY_MAX_RATIO", "1")
    source = source_adapter.source
    chats(source, "chat-beta", "chat-gamma")
    source.messages["chat-alpha"][0]["attachments"] = [CARD]
    source.messages["chat-alpha"][0]["body"] = {"content": 'see <attachment id="card-1"></attachment>'}
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=OLD)
    base = await legacy_scope(store)
    assert (await source_adapter.run(base))["outcome"] == "complete"
    await settle(store, base.snapshot_id)
    source.messages["chat-beta"][1]["body"] = {"content": "edited"}
    changed_only(source, "chat-beta")
    feed.append({"chat-beta"})
    overlay = await store.new_scope()
    assert (await source_adapter.run(overlay))["outcome"] == "complete"
    await settle(store, overlay.snapshot_id)
    twin = await materialized_twin(store, overlay.snapshot_id)
    async with store.factory() as session:
        assert (await session.get(models.Snapshot, overlay.snapshot_id)).overlay_base_id == base.snapshot_id
    return base.snapshot_id, overlay.snapshot_id, twin


async def materialized_twin(store, overlay_id):
    """A full snapshot holding exactly the overlay's effective rows and chat associations."""
    from uuid import uuid4
    twin, job = uuid4(), uuid4()
    async with store.factory.begin() as session:
        source = await session.get(models.Snapshot, overlay_id)
        session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=store.tenant,
                               resource_id=source.resource_id, status=models.JobStatus.COMPLETED))
        await session.flush()
        extra = {k: v for k, v in (source.extra_data or {}).items() if not k.startswith("chat_overlay_")}
        session.add(models.Snapshot(id=twin, resource_id=source.resource_id, job_id=job, backend_id=source.backend_id,
                                    status=source.status, type=source.type, extra_data=extra,
                                    created_at=source.created_at, started_at=source.started_at))
        await session.flush()
        await session.execute(text(
            "INSERT INTO snapshot_chat_inventories (snapshot_id, chat_id, tenant_id, inventory_id, capture_attempt_id, "
            "coverage_status, started_at, finished_at, failure_reason, uploaded_bytes, live_new_items) "
            "SELECT :t, chat_id, tenant_id, inventory_id, capture_attempt_id, coverage_status, started_at, finished_at, "
            "failure_reason, uploaded_bytes, live_new_items FROM snapshot_chat_inventories WHERE snapshot_id = :o"),
            {"t": twin, "o": overlay_id})
        await session.execute(text(
            "INSERT INTO snapshot_items (id, snapshot_id, tenant_id, external_id, parent_external_id, item_type, name, "
            "folder_path, content_hash, content_checksum, content_size, blob_path, encryption_key_id, backup_version, "
            "metadata, is_deleted, backend_id, chat_version_id, created_at) "
            "SELECT gen_random_uuid(), :t, tenant_id, external_id, parent_external_id, item_type, name, folder_path, "
            "content_hash, content_checksum, content_size, blob_path, encryption_key_id, backup_version, metadata, "
            "is_deleted, backend_id, chat_version_id, created_at FROM snapshot_items_effective(:o)"), {"t": twin, "o": overlay_id})
    return twin


async def test_chat_rows_label_inherited_rows_with_the_logical_snapshot(store, source_adapter, monkeypatch):
    from shared.snapshot_reuse import chat_rows
    base, overlay, twin = await overlay_and_twin(store, source_adapter, monkeypatch)
    async with store.factory() as session:
        rows, scope = await chat_rows(session, [overlay])
        got = sorted((r.snapshot_id, r.external_id, r.chat_version_id) for r in (await session.scalars(
            select(rows).where(scope))).all())
        plain, plain_scope = await chat_rows(session, [twin])
        assert plain is models.SnapshotItem   # a full snapshot keeps today's plain query
        want = sorted((overlay, r.external_id, r.chat_version_id) for r in (await session.scalars(
            select(plain).where(plain_scope))).all())
    assert got == want and len(got) == 8   # alpha 1 + card, beta 3, gamma 3


async def test_chat_rows_scoped_to_one_chat_read_only_that_chats_effective_rows(store, source_adapter, monkeypatch):
    """chat_id pushes the chat's version ids into each branch of the effective set, so a one-chat
    browse page of an overlay reads that chat's rows instead of the whole effective chat set."""
    from shared.snapshot_reuse import chat_rows
    _base, overlay, twin = await overlay_and_twin(store, source_adapter, monkeypatch)
    async with store.factory() as session:
        for chat in ("chat-alpha", "chat-beta", "chat-gamma", "chat-missing"):
            rows, scope = await chat_rows(session, [overlay], chat_id=chat)
            got = sorted((r.snapshot_id, r.external_id, r.chat_version_id) for r in (await session.scalars(
                select(rows).where(scope))).all())
            plain, plain_scope = await chat_rows(session, [twin])
            want = sorted((overlay, r.external_id, r.chat_version_id) for r in (await session.scalars(
                select(plain).where(plain_scope))).all() if (r.extra_data or {}).get("chat_id") == chat)
            assert got == want, chat
            assert len(got) == {"chat-alpha": 2, "chat-beta": 3, "chat-gamma": 3, "chat-missing": 0}[chat]


# ---- Linking cost: O(chats + what changed since the base), never O(rows of the chat set). ----

def items(name, n=5, edited=False):
    from test_chat_catalogue_postgres import message
    return [message(f"{name} {j}{' edited' if edited and j == n - 1 else ''}", graph_id=f"{name}-m{j}") for j in range(n)]


async def snapshot_items_read(session):
    return int(await session.scalar(text(
        "SELECT COALESCE(seq_tup_read, 0) + COALESCE(idx_tup_fetch, 0) FROM pg_stat_xact_user_tables "
        "WHERE relname = 'snapshot_items' AND schemaname = current_schema()")) or 0)


async def production_plans(store):
    """TM's schema has (snapshot_id, item_type); a few-hundred-row table is seq-scanned whatever the query."""
    async with store.factory.begin() as session:
        await session.execute(text("CREATE INDEX IF NOT EXISTS idx_snapshot_items_snapshot_type "
                                   "ON snapshot_items (snapshot_id, item_type)"))
        await session.execute(text("ANALYZE"))


async def link(store, target, source_id, chats):
    """publish_unchanged_inventories of ``chats`` from their publication in ``source_id``: (linked, rows read)."""
    from dataclasses import replace
    async with store.factory.begin() as session:
        rows = (await session.execute(select(models.SnapshotChatInventory.chat_id, models.SnapshotChatInventory.inventory_id,
            models.ChatCaptureAttempt.evidence).join(models.ChatCaptureAttempt,
            models.ChatCaptureAttempt.id == models.SnapshotChatInventory.capture_attempt_id).where(
            models.SnapshotChatInventory.snapshot_id == source_id, models.SnapshotChatInventory.chat_id.in_(chats)))).all()
        await session.execute(text("SET LOCAL enable_seqscan = off"))
        before = await snapshot_items_read(session)
        linked = await chat_catalogue.publish_unchanged_inventories(session,
            scopes={chat: replace(target, chat_id=chat) for chat in chats},
            links={chat: (inventory, evidence, []) for chat, inventory, evidence in rows},
            folders={chat: f"chats/{chat}" for chat in chats}, source_snapshot_id=source_id)
        return linked, await snapshot_items_read(session) - before


async def test_overlay_link_cost_independent_of_unchanged_chats(store):
    """A base of k whole chats plus chat-x, then an overlay that changed chat-x; linking every chat of that
    overlay reads chat-x's rows and per-chat rows only, whatever k (TM: 6,205 chats, 747k rows a day)."""
    from dataclasses import replace
    reads = {}
    for k in (10, 40):
        base = await store.new_scope()
        names = [f"chat-{k}-{i}" for i in range(k)]
        for name in [*names, "chat-x"]:
            await store.capture(items(name), scope=replace(base, chat_id=name))
        await settle(store, base.snapshot_id)
        middle = await store.new_scope()
        assert await link(store, middle, base.snapshot_id, names)
        await store.capture(items("chat-x", edited=True), scope=replace(middle, chat_id="chat-x"))
        async with store.factory.begin() as session:
            await chat_catalogue.compact_chat_overlay(session, middle.snapshot_id)
        await settle(store, middle.snapshot_id)
        await production_plans(store)
        latest = await store.new_scope()
        linked, reads[k] = await link(store, latest, middle.snapshot_id, [*names, "chat-x"])
        assert len(linked) == k + 1
        async with store.factory() as session:
            assert (await session.get(models.Snapshot, latest.snapshot_id)).overlay_base_id == base.snapshot_id
        assert await effective(store, latest.snapshot_id) == await expected_rows(store, latest.snapshot_id)
        assert [chat for chat, *_ in await own_rows(store, latest.snapshot_id)] == ["chat-x"]   # its edited message
    assert reads[40] <= reads[10], reads   # the planner may check the removals first, and skip the own-row probe


async def test_single_chat_link_and_copy_versions_read_only_that_chat(store):
    from dataclasses import replace
    reads = {}
    for k in (10, 40):
        source = await store.new_scope()
        names = [f"chat-{k}-{i}" for i in range(k)]
        for name in names:
            await store.capture(items(name), scope=replace(source, chat_id=name))
        await settle(store, source.snapshot_id)
        await production_plans(store)
        target = await store.new_scope()
        async with store.factory() as session:
            published = {row.chat_id: row for row in (await session.execute(select(models.SnapshotChatInventory.chat_id,
                models.SnapshotChatInventory.inventory_id, models.ChatCaptureAttempt.evidence).join(models.ChatCaptureAttempt,
                models.ChatCaptureAttempt.id == models.SnapshotChatInventory.capture_attempt_id).where(
                models.SnapshotChatInventory.snapshot_id == source.snapshot_id))).all()}
        unchanged = await store.begin(replace(target, chat_id=names[0]))
        copying = await store.begin(replace(target, chat_id=names[1]))
        async with store.factory.begin() as session:
            await session.execute(text("SET LOCAL enable_seqscan = off"))
            before = await snapshot_items_read(session)
            assert (await chat_catalogue.publish_unchanged_inventory(session, lease=unchanged,
                inventory_id=published[names[0]].inventory_id, source_snapshot_id=source.snapshot_id,
                evidence=published[names[0]].evidence, history=[])).outcome == "complete"
            assert await chat_catalogue.copy_versions(session, lease=copying, inventory_id=published[names[1]].inventory_id,
                                              source_snapshot_id=source.snapshot_id)
            reads[k] = await snapshot_items_read(session) - before
    assert reads[10] == reads[40] <= 4 * 2 * 5, reads


async def test_overlay_never_resurrects_rows_of_a_discarded_attempt(store):
    """A capture staged before the overlay was built, then superseded: its base rows stay hidden."""
    from dataclasses import replace
    base = await store.new_scope()
    await store.capture(items("chat-a"), scope=replace(base, chat_id="chat-a"))
    await store.capture(items("chat-x"), scope=replace(base, chat_id="chat-x"))
    await settle(store, base.snapshot_id)
    target = await store.new_scope()
    x = replace(target, chat_id="chat-x")
    await store.stage(await store.begin(x), items("chat-x", edited=True))   # raised before publishing
    assert await link(store, target, base.snapshot_id, ["chat-a"])
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_capture_attempts SET expires_at = now() - interval '1 minute' "
                                   "WHERE snapshot_id = :s AND chat_id = 'chat-x'"), {"s": target.snapshot_id})
    # The retry supersedes it (deleting its rows); the chat's last message is gone at the source.
    await store.capture(items("chat-x", n=4), scope=x)
    async with store.factory.begin() as session:
        await chat_catalogue.compact_chat_overlay(session, target.snapshot_id)
    assert await effective(store, target.snapshot_id) == await expected_rows(store, target.snapshot_id)


async def test_overlay_of_a_base_with_a_stuck_capture_stays_exact(store):
    """A capture that raised in the base left staged rows no published chat owns."""
    from dataclasses import replace
    base = await store.new_scope()
    await store.capture(items("chat-a"), scope=replace(base, chat_id="chat-a"))
    await store.stage(await store.begin(replace(base, chat_id="chat-s")), items("chat-s"))
    await settle(store, base.snapshot_id)
    target = await store.new_scope()
    assert await link(store, target, base.snapshot_id, ["chat-a"])
    assert await effective(store, target.snapshot_id) == await expected_rows(store, target.snapshot_id)


async def test_overlay_of_a_base_with_an_unresumed_capture_stays_exact(store, monkeypatch):
    """CHAT_CAPTURE_RESUME: a suspended capture no turn resumed before the base ended (requeue cap, stale
    sweep, terminal admit) keeps its staged rows; no published chat owns them, so they are not inherited."""
    from dataclasses import replace
    monkeypatch.setenv("CHAT_CAPTURE_RESUME", "true")
    base = await store.new_scope()
    await store.capture(items("chat-a"), scope=replace(base, chat_id="chat-a"))
    lease = await store.begin(replace(base, chat_id="chat-s"))
    await store.stage(lease, items("chat-s"))
    async with store.factory.begin() as session:
        attempt = await session.get(models.ChatCaptureAttempt, lease.attempt_id)
        attempt.state, attempt.failure_reason = "SUPERSEDED", chat_catalogue.RESUMABLE
    await settle(store, base.snapshot_id)
    target = await store.new_scope()
    assert await link(store, target, base.snapshot_id, ["chat-a"])
    assert await effective(store, target.snapshot_id) == await expected_rows(store, target.snapshot_id)


# ---- P2.1 CHAT_OVERLAY_DIFF_RULE: decide on the source's compacted diff; overlay on zero-link runs. ----

async def overlay_base(store, snapshot_id):
    async with store.factory() as session:
        return (await session.get(models.Snapshot, snapshot_id)).overlay_base_id


@pytest.fixture
def diff_rule(monkeypatch):
    monkeypatch.setenv("CHAT_OVERLAY_DIFF_RULE", "true")
    monkeypatch.setenv("CHAT_OVERLAY_MAX_RATIO", "0.25")


async def full_base(store, source_adapter, extra_beta=0):
    """chat-alpha (1 row), chat-beta (3 + extra_beta rows), chat-gamma (3 rows), settled COMPLETED."""
    from shared.chat_capture_graph import ChatGraphError  # noqa: F401
    source = source_adapter.source
    chats(source, "chat-beta", "chat-gamma")
    source.messages["chat-beta"] += [{"id": f"chat-beta-x{i}", "body": {"content": f"x {i}"}, "attachments": []}
                                     for i in range(extra_beta)]
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=OLD)
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)
    return first, feed


async def test_zero_link_run_builds_an_overlay_owning_only_changed_rows(store, source_adapter, diff_rule, caplog):
    """No cursor (the feed failed): nothing bulk links, yet the run is still an overlay of the full base,
    and after compaction it owns only the edited message (today: a full copy of every chat)."""
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    first, feed = await full_base(store, source_adapter)
    source.messages["chat-beta"][1]["body"] = {"content": "edited"}
    changed_only(source, "chat-beta")
    feed.append(ChatGraphError("gone", status_code=410))
    second = await store.new_scope()
    caplog.set_level("INFO")
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert await overlay_base(store, second.snapshot_id) == first.snapshot_id
    assert "chat_overlay_compacted" in caplog.text and "own=1 removals=1 base_rows=7" in caplog.text
    own = await own_rows(store, second.snapshot_id)
    assert [chat for chat, *_ in own] == ["chat-beta"]                  # the edited message only
    assert await removals(store, second.snapshot_id) == {key for _, key, _ in own}
    assert await effective(store, second.snapshot_id) == await expected_rows(store, second.snapshot_id)


async def test_one_edit_in_a_big_chat_keeps_the_overlay(store, source_adapter, diff_rule):
    """chat-beta holds 60% of the rows; one edited message is 1 own row + 1 removal, under the 25% ratio.
    Today the ratio counts the whole changed chat before compaction and writes a full copy."""
    source = source_adapter.source
    first, feed = await full_base(store, source_adapter, extra_beta=3)
    source.messages["chat-beta"][1]["body"] = {"content": "edited"}
    changed_only(source, "chat-beta")
    feed.append({"chat-beta"})
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert await overlay_base(store, second.snapshot_id) == first.snapshot_id
    own = await own_rows(store, second.snapshot_id)
    assert [chat for chat, *_ in own] == ["chat-beta"]
    assert await removals(store, second.snapshot_id) == {key for _, key, _ in own}
    assert await effective(store, second.snapshot_id) == await expected_rows(store, second.snapshot_id)


async def test_source_diff_over_the_ratio_rebases_the_next_run(store, source_adapter, diff_rule, caplog):
    source = source_adapter.source
    first, feed = await full_base(store, source_adapter, extra_beta=3)
    for message in source.messages["chat-beta"][:3]:
        message["body"] = {"content": "rewritten"}
    changed_only(source, "chat-beta")
    feed.append({"chat-beta"})
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert await overlay_base(store, second.snapshot_id) == first.snapshot_id   # decided on the base: diff 0
    await settle(store, second.snapshot_id)
    before = await effective(store, second.snapshot_id)

    # second's compacted diff: 3 own + 3 removals > 0.25 x 10 rows, so the next point is a new full base.
    source.messages["chat-gamma"][0]["body"] = {"content": "edited"}
    changed_only(source, "chat-gamma")
    feed.append({"chat-gamma"})
    third = await store.new_scope()
    caplog.set_level("INFO")
    assert (await source_adapter.run(third))["outcome"] == "complete"
    assert await overlay_base(store, third.snapshot_id) is None
    assert "chat_overlay_diff_declined" in caplog.text
    assert await effective(store, third.snapshot_id) == await expected_rows(store, third.snapshot_id)
    assert await effective(store, second.snapshot_id) == before


@pytest.mark.parametrize("dirt", ["legacy", "stray"])
async def test_only_a_clean_catalogue_base_is_used(store, source_adapter, diff_rule, monkeypatch, caplog, dirt):
    """A base not in catalogue format, or holding a row no association owns, would leak rows into the
    overlay (nothing records their removal): such a run writes a full copy instead."""
    monkeypatch.setenv("CHAT_OVERLAY_MAX_RATIO", "1")
    source = source_adapter.source
    first, feed = await full_base(store, source_adapter)
    async with store.factory.begin() as session:
        if dirt == "legacy":
            await session.execute(text("UPDATE snapshots SET extra_data = (extra_data::jsonb - 'chat_inventory_format')::json "
                                       "WHERE id = :s"), {"s": first.snapshot_id})
        else:
            await session.execute(text(
                "INSERT INTO snapshot_items (id, snapshot_id, tenant_id, external_id, parent_external_id, item_type, name, "
                "folder_path, content_hash, content_checksum, content_size, blob_path, encryption_key_id, backup_version, "
                "metadata, is_deleted, backend_id, chat_version_id, created_at) "
                "SELECT gen_random_uuid(), snapshot_id, tenant_id, 'stray', parent_external_id, item_type, name, folder_path, "
                "content_hash, content_checksum, content_size, blob_path, encryption_key_id, backup_version, metadata, "
                "is_deleted, backend_id, chat_version_id, created_at FROM snapshot_items WHERE snapshot_id = :s "
                "AND metadata->>'chat_id' = 'chat-gamma' LIMIT 1"), {"s": first.snapshot_id})
    source.messages["chat-beta"][1]["body"] = {"content": "edited"}
    changed_only(source, "chat-beta")
    feed.append({"chat-beta"})
    second = await store.new_scope()
    caplog.set_level("INFO")
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert await overlay_base(store, second.snapshot_id) is None
    assert await effective(store, second.snapshot_id) == await expected_rows(store, second.snapshot_id)
    if dirt == "stray":
        assert "chat_overlay_base_mismatch" in caplog.text


async def test_failed_chat_after_a_zero_link_overlay_is_absent(store, source_adapter, diff_rule):
    """The overlay is built before any chat is read: a chat whose capture then fails stays removed
    (its base rows hidden, its staged rows dropped), exactly as in a full copy."""
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    first, feed = await full_base(store, source_adapter)
    changed_only(source, "chat-beta")
    original = source.iter_message_pages

    async def denied(chat_id):
        if chat_id == "chat-beta":
            yield [{"id": "chat-beta-m0", "body": {"content": "partial page"}, "attachments": []}]
            raise ChatGraphError("Graph capture metadata failed with HTTP 403", status_code=403)
        async for page in original(chat_id):
            yield page
    source.iter_message_pages = denied
    feed.append(ChatGraphError("gone", status_code=410))
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "partial"
    assert await overlay_base(store, second.snapshot_id) == first.snapshot_id
    expected = await expected_rows(store, second.snapshot_id)
    assert not {key for key, _ in expected if key.startswith("chat-beta")}
    assert await effective(store, second.snapshot_id) == expected


async def test_full_backup_stays_a_full_copy(store, source_adapter, diff_rule):
    from shared.chat_capture_graph import ChatGraphError
    first, feed = await full_base(store, source_adapter)
    changed_only(source_adapter.source)
    feed.append(ChatGraphError("gone", status_code=410))
    second = await store.new_scope()
    assert (await source_adapter.run(second, full_backup=True))["outcome"] == "complete"
    assert await overlay_base(store, second.snapshot_id) is None


@pytest.mark.parametrize("case", ["kill_switch", "resumed_turn"])
async def test_zero_link_overlay_is_a_no_op(store, source_adapter, diff_rule, monkeypatch, case):
    """CHAT_OVERLAY_ENABLED=false keeps the full copy; a resumed turn of an overlay leaves it as it is."""
    from shared.chat_capture_graph import ChatGraphError
    first, feed = await full_base(store, source_adapter)
    changed_only(source_adapter.source)
    if case == "kill_switch":
        monkeypatch.setenv("CHAT_OVERLAY_ENABLED", "false")
    monkeypatch.setenv("CHAT_DELTA_BULK_LINK", "false")   # nothing links: no feed (a failed resume restarts it)
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    if case == "kill_switch":
        assert await overlay_base(store, second.snapshot_id) is None
    else:
        before = (await own_rows(store, second.snapshot_id), await removals(store, second.snapshot_id))
        assert await overlay_base(store, second.snapshot_id) == first.snapshot_id
        assert (await source_adapter.run(second))["outcome"] == "complete"   # a resumed turn of the same snapshot
        assert await overlay_base(store, second.snapshot_id) == first.snapshot_id
        assert (await own_rows(store, second.snapshot_id), await removals(store, second.snapshot_id)) == before
    assert await effective(store, second.snapshot_id) == await expected_rows(store, second.snapshot_id)


# ---- Oracle: CHAT_OVERLAY_DIFF_RULE + CHAT_DELTA_PROMOTE_ON_PARTIAL off vs on over ten runs. ----

async def mark(store, snapshot_id, status):
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == snapshot_id).values(status=status))


async def point_content(store, snapshot_id):
    """(chat, message id, body) of every effective message, and the chats the point publishes."""
    async with store.factory() as session:
        rows = (await session.execute(text(
            "SELECT e.metadata->>'chat_id', v.graph_id, (v.payload::jsonb)->'body'->>'content' "
            "FROM snapshot_items_effective(:s) e JOIN chat_item_versions v ON v.id = e.chat_version_id "
            "WHERE e.item_type = 'TEAMS_CHAT_MESSAGE'"), {"s": snapshot_id})).all()
        published = set(await session.scalars(text(
            "SELECT chat_id FROM snapshot_chat_inventories WHERE snapshot_id = "
            "(SELECT COALESCE(reuse_chain_root_id, id) FROM snapshots WHERE id = :s)"), {"s": snapshot_id}))
    return sorted(tuple(r) for r in rows), published


@pytest.mark.parametrize("flag", ["false", "true"])
async def test_ten_runs_hold_the_source_state_with_and_without_the_p2_flags(store, source_adapter, monkeypatch, flag):
    """Every point's messages equal the source's for its published chats, and earlier points never
    change: zero-link runs, a chat leaving, a hard delete, a PARTIAL run, every chat changed, no change,
    a new chat. Same answers with the P2 flags off and on."""
    from shared.chat_capture_graph import ChatGraphError
    from shared.chat_catalogue_entry import _graph_time
    monkeypatch.setenv("CHAT_OVERLAY_DIFF_RULE", flag)
    monkeypatch.setenv("CHAT_DELTA_PROMOTE_ON_PARTIAL", flag)
    monkeypatch.setenv("CHAT_OVERLAY_MAX_RATIO", "0.25")
    source = source_adapter.source
    names = ("chat-beta", "chat-gamma", "chat-delta", "chat-eps")
    chats(source, *names)
    for name in names:
        source.messages[name] += [{"id": f"{name}-x{i}", "body": {"content": f"x{i}"}, "attachments": []} for i in range(5)]
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=OLD)
    original = source.iter_message_pages
    touched = {}

    def now():
        return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    async def latest(chat_id):   # the chat's newest change, hard deletes included
        times = [_graph_time(m["lastModifiedDateTime"]) for m in source.messages.get(chat_id, [])
                 if m.get("lastModifiedDateTime")]
        return max([OLD, *times, *([touched[chat_id]] if chat_id in touched else [])])
    source.latest_message_change = latest

    def edit(chat, i, body):
        source.messages[chat][i]["body"] = {"content": body}
        source.messages[chat][i]["lastModifiedDateTime"] = now()

    history = []

    async def run(outcome, status=models.SnapshotStatus.COMPLETED, scope=None):
        scope = scope or await store.new_scope()
        assert (await source_adapter.run(scope))["outcome"] == outcome, len(history)
        await mark(store, scope.snapshot_id, status)
        rows, published = await point_content(store, scope.snapshot_id)
        assert rows == sorted((c, m["id"], m["body"]["content"]) for c in published for m in source.messages[c]), len(history)
        async with store.factory() as session:
            root = await session.scalar(text("SELECT COALESCE(reuse_chain_root_id, id) FROM snapshots WHERE id = :s"),
                                        {"s": scope.snapshot_id})
        assert await effective(store, scope.snapshot_id) == await expected_rows(store, root)
        for earlier, before in history:
            assert (await point_content(store, earlier))[0] == before
        history.append((scope.snapshot_id, rows))

    await run("complete", scope=await legacy_scope(store))                                      # 0 base
    edit("chat-beta", 1, "e1")
    feed.append(ChatGraphError("gone", status_code=410))
    await run("complete")                                                                       # 1 zero-link
    source.messages["chat-gamma"].append({"id": "g-new", "body": {"content": "n"}, "attachments": [],
                                          "lastModifiedDateTime": now()})
    feed.append({"chat-gamma"})
    await run("complete")                                                                       # 2 cursor
    source.chats = [c for c in source.chats if c["id"] != "chat-delta"]
    del source.messages["chat-beta"][2]
    touched["chat-beta"] = datetime.now(timezone.utc)
    feed.append(ChatGraphError("gone", status_code=410))
    await run("complete")                                                       # 3 chat left + hard delete

    async def denied(chat_id):
        if chat_id == "chat-gamma":
            raise ChatGraphError("Graph capture metadata failed with HTTP 403", status_code=403)
        async for page in original(chat_id):
            yield page
    source.iter_message_pages = denied
    edit("chat-gamma", 0, "gx")
    feed.append({"chat-gamma"})
    await run("partial", models.SnapshotStatus.PARTIAL)                                         # 4 PARTIAL
    source.iter_message_pages = original
    edit("chat-alpha", 0, "a2")
    feed.append({"chat-alpha"})
    await run("complete")                                                                       # 5 after PARTIAL
    for name in ("chat-alpha", "chat-beta", "chat-gamma", "chat-eps"):
        edit(name, 0, f"all-{name}")
    feed.append({"chat-alpha", "chat-beta", "chat-gamma", "chat-eps"})
    await run("complete")                                                                       # 6 every chat changed
    feed.append(set())
    await run("complete")                                                                       # 7 no change
    source.chats.append({"id": "chat-new", "topic": "new"})
    source.messages["chat-new"] = [{"id": "nn", "body": {"content": "nn"}, "attachments": []}]
    feed.append({"chat-new"})
    await run("complete")                                                                       # 8 new chat
    edit("chat-eps", 3, "late")
    feed.append(ChatGraphError("gone", status_code=410))
    await run("complete")                                                                       # 9 zero-link again
