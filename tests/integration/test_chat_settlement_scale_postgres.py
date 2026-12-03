"""Chat settlement reads what changed since the prior backup, never the whole chat set (TM scale:
6,205-chat backups, chats for ~5k users, 10-year retention). Each answer equals the earlier
whole-set queries (kept here as oracles)."""
from __future__ import annotations

from dataclasses import replace
from uuid import uuid4

import pytest
from sqlalchemy import text, update

from test_chat_catalogue_postgres import store, message  # noqa: F401  (fixture)
from shared import models
from shared.chat_catalogue_entry import catalogue_snapshot_result, source_unavailable_items
from shared.chat_catalogue_identity import SOURCE_UNAVAILABLE_FIELD, CapturedChatItem

pytestmark = pytest.mark.integration

_TOTALS = ("SELECT count(*) FILTER (WHERE e.item_type NOT IN ('CHAT_ATTACHMENT', 'CHAT_HOSTED_CONTENT')), "
           "COALESCE(sum(e.content_size), 0) FROM snapshot_items_effective(CAST(:s AS uuid)) e ")


async def oracle(session, snapshot_id, prior):
    """The whole-set settlement this file replaces (NOT IN over the prior's effective rows)."""
    count, size = (await session.execute(text(_TOTALS), {"s": str(snapshot_id)})).one()
    if prior is None:
        new = (count, size)
    else:
        new = tuple((await session.execute(text(_TOTALS + "WHERE e.chat_version_id NOT IN (SELECT p.chat_version_id "
            "FROM snapshot_items_effective(CAST(:p AS uuid)) p WHERE p.chat_version_id IS NOT NULL)"),
            {"s": str(snapshot_id), "p": str(prior)})).one())
    unavailable = await session.scalar(text(
        "SELECT count(*) FROM snapshot_chat_inventories sci JOIN chat_inventory_items ii ON ii.inventory_id = sci.inventory_id "
        "JOIN chat_item_versions v ON v.id = ii.version_id WHERE sci.snapshot_id = :s AND v.object_id IS NULL "
        "AND (v.payload::jsonb) ->> :f = 'true'"), {"s": snapshot_id, "f": SOURCE_UNAVAILABLE_FIELD})
    return {"item_count": count, "bytes_total": size, "new_item_count": new[0], "bytes_added": new[1],
            "source_unavailable_items": unavailable}


async def tuples_read(session):
    """Tuples this transaction read so far, per table (pg_stat_xact_* is per transaction)."""
    return dict((await session.execute(text(
        "SELECT relname, COALESCE(seq_tup_read, 0) + COALESCE(idx_tup_fetch, 0) FROM pg_stat_xact_user_tables "
        "WHERE schemaname = current_schema() AND relname IN ('snapshot_items', 'chat_item_versions')"))).all())


async def settle(store, snapshot_id, prior):
    """(catalogue_snapshot_result + unavailable count, tuples each table read, the oracle's answer)."""
    async with store.factory.begin() as session:
        await session.execute(text("ANALYZE"))   # production tables have statistics
    async with store.factory.begin() as session:
        # Tables of a few hundred rows are seq-scanned whatever the statement; production's are not.
        await session.execute(text("SET LOCAL enable_seqscan = off"))
        before = await tuples_read(session)
        got = dict(await catalogue_snapshot_result(session, snapshot_id, force_recount=True))
        got["source_unavailable_items"] = await source_unavailable_items(session, snapshot_id)
        after = await tuples_read(session)
        want = await oracle(session, snapshot_id, prior)
    read = {table: after.get(table, 0) - before.get(table, 0) for table in ("snapshot_items", "chat_item_versions")}
    return {key: int(got[key]) for key in want}, read, {key: int(value) for key, value in want.items()}


def chat_items(name, *, edited=False):
    """Four messages; the first has a hosted image the source could not serve (kept as metadata)."""
    hosted = CapturedChatItem("CHAT_HOSTED_CONTENT", f"{name}-h", f"{name}-m0",
                              {"id": f"{name}-h", "contentType": "image/png", SOURCE_UNAVAILABLE_FIELD: True}, None)
    parent = message(f"{name} 0", graph_id=f"{name}-m0")
    parent = replace(parent, payload={**parent.payload, "hostedContents": [{"id": f"{name}-h", "contentType": "image/png"}],
        "chat_catalogue_expected_children": {"complete": True, "items": [
            {"item_type": "CHAT_HOSTED_CONTENT", "graph_id": f"{name}-h", "requires_content": True}]}})
    items = [parent, hosted,
             *(message(f"{name} {j}", graph_id=f"{name}-m{j}") for j in range(1, 4))]
    if edited:
        items[-1] = message(f"{name} edited", graph_id=f"{name}-m3")
        items.append(message(f"{name} new", graph_id=f"{name}-new"))
    return items


async def finish(store, snapshot_id):
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == snapshot_id)
                              .values(status=models.SnapshotStatus.COMPLETED))


async def history(store, k, prior=None):
    """A COMPLETED prior (unless given) and an in-progress backup of ``k`` unchanged chats, one changed
    chat, and a capture that raised mid-stage (attempt left ACTIVE with its staged rows, one of
    them already in the prior)."""
    if prior is None:
        prior = await store.new_scope()
        for i in range(k):
            await store.capture(chat_items(f"c{i}"), scope=replace(prior, chat_id=f"chat-{i}"))
        await store.capture(chat_items("x"), scope=replace(prior, chat_id="chat-changed"))
        await store.capture([message("kept", graph_id="s-m0")], scope=replace(prior, chat_id="chat-stray"))
        await finish(store, prior.snapshot_id)
    current = await store.new_scope()
    for i in range(k):
        await store.capture(chat_items(f"c{i}"), scope=replace(current, chat_id=f"chat-{i}"))
    await store.capture(chat_items("x", edited=True), scope=replace(current, chat_id="chat-changed"))
    stray = replace(current, chat_id="chat-stray")
    await store.stage(await store.begin(stray), [message("kept", graph_id="s-m0"), message("stray", graph_id="s-m1")])
    return prior, current


async def test_settlement_reads_only_changed_and_stray_chats(store):
    reads = {}
    for k in (10, 40):
        prior, current = await history(store, k)
        got, read, want = await settle(store, current.snapshot_id, prior.snapshot_id)
        assert got == want
        # The changed chat's edited + new message, and the stray capture's message the prior lacks.
        assert got["new_item_count"] == 3 and got["source_unavailable_items"] == k + 1
        reads[k] = read
    # The whole-set queries read every row of both backups and every message payload.
    assert reads[10] == reads[40], reads


async def test_first_backup_and_reuse_pointer_counts_match_the_whole_set(store):
    from shared.snapshot_reuse import point_at
    _, first = await history(store, 3, prior=await store.new_scope())   # nothing before: all new
    got, _, want = await settle(store, first.snapshot_id, None)
    assert got == want and got["new_item_count"] == got["item_count"]
    # A prior that points at a full backup compares against that backup's chats.
    async with store.factory.begin() as session:
        await session.execute(text("DELETE FROM snapshot_items WHERE snapshot_id = :s AND metadata->>'chat_id' = 'chat-stray'"),
                              {"s": first.snapshot_id})
        await session.execute(text("UPDATE chat_capture_attempts SET state = 'FAILED' WHERE snapshot_id = :s "
                                   "AND state NOT IN ('PUBLISHED', 'PARTIAL')"), {"s": first.snapshot_id})
    await finish(store, first.snapshot_id)
    pointer = await store.new_scope()
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == pointer.snapshot_id)
                              .values(type=models.SnapshotType.INCREMENTAL))
        assert await point_at(session, target_snapshot_id=pointer.snapshot_id, prior_snapshot_id=first.snapshot_id,
                              marker="chat_reused_from")
    await finish(store, pointer.snapshot_id)
    _, current = await history(store, 3, prior=pointer)
    got, _, want = await settle(store, current.snapshot_id, pointer.snapshot_id)
    assert got == want and got["new_item_count"] == 2   # the stray's two messages; the edit is in the prior


async def test_legacy_prior_makes_every_item_new(store):
    """Adoption: the prior is a legacy chat backup (rows without catalogue versions)."""
    legacy = await store.new_scope()
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == legacy.snapshot_id)
                              .values(extra_data={}, status=models.SnapshotStatus.COMPLETED))
        session.add(models.SnapshotItem(id=uuid4(), snapshot_id=legacy.snapshot_id, tenant_id=store.tenant,
            external_id="legacy-message", item_type="TEAMS_CHAT_MESSAGE", name="legacy", content_size=5,
            backend_id=store.backend))
    _, current = await history(store, 2, prior=legacy)
    got, _, want = await settle(store, current.snapshot_id, legacy.snapshot_id)
    assert got == want and got["new_item_count"] == got["item_count"]


async def test_counters_fall_back_without_evidence_and_publish_backfills_them(store):
    prior, current = await history(store, 2)
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_inventories SET evidence = (evidence::jsonb - 'primary_item_count' "
                                   "- 'unavailable_item_count')::json WHERE evidence IS NOT NULL"))
    got, _, want = await settle(store, current.snapshot_id, prior.snapshot_id)
    assert got == want
    # A later identical capture reuses the inventory and writes the counters back onto it.
    again = await store.new_scope()
    _, _, result = await store.capture(chat_items("c0"), scope=replace(again, chat_id="chat-0"))
    async with store.factory() as session:
        evidence = (await session.get(models.ChatInventory, result.inventory_id)).evidence
    assert result.reused and evidence["primary_item_count"] == 4 and evidence["unavailable_item_count"] == 1


async def test_settlement_counts_an_unresumed_capture_as_stray(store, monkeypatch):
    """CHAT_CAPTURE_RESUME: a suspended capture's kept rows are in the backup like a raised capture's."""
    monkeypatch.setenv("CHAT_CAPTURE_RESUME", "true")
    prior, current = await history(store, 3)
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_capture_attempts SET state = 'SUPERSEDED', failure_reason = 'resumable' "
                                   "WHERE snapshot_id = :s AND chat_id = 'chat-stray'"), {"s": current.snapshot_id})
    got, _, want = await settle(store, current.snapshot_id, prior.snapshot_id)
    assert got == want
