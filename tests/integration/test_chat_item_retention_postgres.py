"""Retention must preserve the exact link/inventory contract used by chat DR."""
from datetime import datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select, update

from shared import models as m, retention_cleanup as rc
from shared.chat_catalogue_dr import load_catalogue_dr_manifest
from test_chat_catalogue_postgres import store  # noqa: F401
from test_chat_catalogue_entry_postgres import source_adapter  # noqa: F401
from test_chat_overlay_postgres import overlay_and_twin, effective, expected_rows
from test_chat_overlay_dr_retention_postgres import archive, counts, dr_harness, state

pytestmark = pytest.mark.integration


async def policy(store, basis="ITEM_DATE", mode="ITEM_LEVEL"):
    async with store.factory.begin() as session:
        p = m.SlaPolicy(id=uuid4(), name="Synthetic", tenant_id=store.tenant, retention_mode=mode,
                        retention_days=7, item_retention_days=30, item_retention_basis=basis)
        session.add(p)
        await session.flush()
        await session.execute(update(m.Resource).where(m.Resource.id == store.resource).values(sla_policy_id=p.id))


async def sweep(store, monkeypatch, apply=True):
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", apply)
    async with store.factory() as session:
        return await rc.enforce_retention_for_tenant(session, store.tenant)


async def verify_archive(store, sid, directory, expected):
    assert await effective(store, sid) == await expected_rows(store, sid)
    target = dr_harness.DiskTarget(directory)
    result = await archive(store, sid, target)
    async with load_catalogue_dr_manifest(target=target, container=result.container, path=result.path,
            expected_sha256=result.sha256, tenant_id=store.tenant, snapshot_id=sid) as recovered:
        items = [item async for item in recovered.iter_items()]
    assert len(items) == expected
    assert all(item.snapshot_id == sid for item in items)


async def test_expire_one_shared_snapshot_without_changing_newer_overlay(store, source_adapter, monkeypatch, tmp_path):
    base, overlay, twin = await overlay_and_twin(store, source_adapter, monkeypatch)
    await policy(store, "SNAPSHOT")
    async with store.factory.begin() as session:
        await session.execute(update(m.Snapshot).where(m.Snapshot.id == base)
                              .values(started_at=datetime.utcnow() - timedelta(days=40)))
    before = {s: await state(store, s) for s in (base, overlay, twin)}
    assert (await sweep(store, monkeypatch, False))["would_expire_items"] == 8
    assert await state(store, base) == before[base]
    assert (await sweep(store, monkeypatch))["expired_items"] == 8
    assert (await counts(store, base))[:2] == (0, 0)
    await verify_archive(store, base, tmp_path / "base", 0)
    for sid in (overlay, twin):
        assert await state(store, sid) == before[sid]
        await verify_archive(store, sid, tmp_path / str(sid), 8)


async def test_date_expires_parent_and_card_preserving_other_chats(store, source_adapter, monkeypatch, tmp_path):
    source_adapter.source.messages["chat-alpha"][0]["createdDateTime"] = "2001-02-03T10:00:00Z"
    points = await overlay_and_twin(store, source_adapter, monkeypatch)
    await policy(store)
    assert (await sweep(store, monkeypatch, False))["would_expire_items"] == 6
    assert (await sweep(store, monkeypatch))["expired_items"] == 6
    for sid in points:
        assert (await counts(store, sid))[0] == 6
        await verify_archive(store, sid, tmp_path / str(sid), 6)
    assert not (await sweep(store, monkeypatch)).get("expired_items")
    async with store.factory() as session:
        assert len(list(await session.scalars(select(m.AuditEvent.id).where(
            m.AuditEvent.action == "RETENTION_ITEMS_EXPIRED")))) == 3


async def mixed_capture(store):
    from dataclasses import replace
    from test_chat_catalogue_postgres import message
    from test_chat_overlay_postgres import settle

    first = message(graph_id="aged")
    old = replace(first, payload={**first.payload, "createdDateTime": "2000-01-01T00:00:00Z"})
    scope, _, result = await store.capture([old, message(graph_id="undated")])
    await settle(store, scope.snapshot_id)
    return scope.snapshot_id, result.inventory_id


async def test_reader_pin_then_subset_keeps_original_evidence(store, monkeypatch, tmp_path):
    from shared.chat_catalogue_gc import acquire_catalogue_read_pins, release_catalogue_read_pins

    sid, original = await mixed_capture(store)
    await policy(store)
    owner = uuid4()
    async with store.factory.begin() as session:
        pins = await acquire_catalogue_read_pins(session, snapshot_ids=[sid], owner_kind="export", owner_id=owner)
    assert (await sweep(store, monkeypatch))["deferred_catalogue_resources"] == 1
    assert len(await effective(store, sid)) == 2
    async with store.factory.begin() as session:
        await release_catalogue_read_pins(session, pin_ids=pins, owner_id=owner)
    assert (await sweep(store, monkeypatch))["expired_items"] == 1
    async with store.factory() as session:
        prior = await session.get(m.ChatInventory, original)
        association = await session.get(m.SnapshotChatInventory, (sid, "chat-alpha"))
        current = await session.get(m.ChatInventory, association.inventory_id)
        assert prior.state == "COMPLETE" and prior.item_count == 2
        assert association.coverage_status == current.state == "PARTIAL"
        assert current.item_count == 1 and current.evidence["retained_from"] == str(original)
        assert current.membership_sha256 != prior.membership_sha256
    await verify_archive(store, sid, tmp_path, 1)


async def test_validation_failure_rolls_back_links_and_inventory(store, monkeypatch):
    from shared import chat_item_retention

    sid, original = await mixed_capture(store)
    await policy(store)
    before = await state(store, sid)

    async def reject(*args):
        raise RuntimeError("synthetic validation failure")

    monkeypatch.setattr(chat_item_retention, "_staged", reject)
    with pytest.raises(RuntimeError, match="synthetic validation"):
        await sweep(store, monkeypatch)
    assert await state(store, sid) == before
    async with store.factory() as session:
        assert list(await session.scalars(select(m.ChatInventory.id))) == [original]
        assert await session.scalar(select(m.AuditEvent.id)) is None


async def point_to(store, root):
    from sqlalchemy import text
    from shared.snapshot_reuse import point_at
    from test_chat_overlay_postgres import settle

    pointer = (await store.new_scope()).snapshot_id
    await settle(store, pointer)
    async with store.factory.begin() as session:
        assert await point_at(session, target_snapshot_id=pointer, prior_snapshot_id=root, marker="chat_reuse_of")
        await session.execute(text("""
            INSERT INTO snapshot_chat_inventories
              (snapshot_id, chat_id, tenant_id, inventory_id, capture_attempt_id,
               coverage_status, started_at, finished_at, failure_reason, uploaded_bytes)
            SELECT :pointer, chat_id, tenant_id, inventory_id, capture_attempt_id,
                   coverage_status, started_at, finished_at, failure_reason, 0
              FROM snapshot_chat_inventories WHERE snapshot_id = :root
        """), {"pointer": pointer, "root": root})
    return pointer


async def test_pointer_tracks_retained_subset_and_archives_logical_rows(store, monkeypatch, tmp_path):
    root, _ = await mixed_capture(store)
    pointer = await point_to(store, root)
    await policy(store)
    assert (await sweep(store, monkeypatch))["expired_items"] == 1
    assert await state(store, root) == await state(store, pointer)
    assert (await counts(store, pointer))[0] == 1
    await verify_archive(store, pointer, tmp_path, 1)


async def hybrid_points(store):
    from test_chat_catalogue_postgres import message
    from test_chat_overlay_postgres import settle
    anchor, _, _ = await store.capture([message(graph_id=f"anchor-{i}") for i in range(3)])
    await settle(store, anchor.snapshot_id)
    root, _ = await mixed_capture(store)
    heir = await point_to(store, root)
    await policy(store, mode="HYBRID")
    async with store.factory.begin() as session:
        for sid, days in [(anchor.snapshot_id, 90), (root, 45), (heir, 1)]:
            await session.execute(update(m.Snapshot).where(m.Snapshot.id == sid)
                                  .values(started_at=datetime.utcnow() - timedelta(days=days)))
            await rc._restate_counts(session, sid)
    return anchor.snapshot_id, root, heir


async def test_hybrid_chat_promotion_honours_reader_then_reopens_archive(store, monkeypatch, tmp_path):
    from shared.chat_catalogue_gc import acquire_catalogue_read_pins, release_catalogue_read_pins

    anchor, root, heir = await hybrid_points(store)
    owner = uuid4()
    async with store.factory.begin() as session:
        pins = await acquire_catalogue_read_pins(session, snapshot_ids=[root], owner_kind="dr", owner_id=owner)
    assert not (await sweep(store, monkeypatch, False)).get("would_delete")
    frozen = await sweep(store, monkeypatch)
    assert frozen["deleted_snapshots"] == 0 and not frozen.get("expired_items")
    assert len(await effective(store, root)) == 2
    async with store.factory.begin() as session:
        await release_catalogue_read_pins(session, pin_ids=pins, owner_id=owner)
    preview = await sweep(store, monkeypatch, False)
    assert preview["would_delete"] == preview["would_expire_items"] == 1
    applied = await sweep(store, monkeypatch)
    assert applied["deleted_snapshots"] == applied["expired_items"] == 1
    async with store.factory() as session:
        assert await session.get(m.Snapshot, root) is None
        assert (await session.get(m.Snapshot, heir)).reuse_chain_root_id is None
        events = (await session.execute(select(m.AuditEvent.action, m.AuditEvent.snapshot_id)
                  .where(m.AuditEvent.action.like("RETENTION_%")))).all()
        assert set(events) == {("RETENTION_SNAPSHOT_DELETED", root), ("RETENTION_ITEMS_EXPIRED", heir)}
    await verify_archive(store, anchor, tmp_path / "anchor", 3)
    await verify_archive(store, heir, tmp_path / "heir", 1)


async def test_hybrid_validation_failure_preserves_chat_source_and_heir(store, monkeypatch):
    from shared import chat_item_retention

    anchor, root, heir = await hybrid_points(store)
    before = {sid: await state(store, sid) for sid in (anchor, root, heir)}

    async def reject(*args):
        raise RuntimeError("synthetic failure after promotion")

    monkeypatch.setattr(chat_item_retention, "_staged", reject)
    with pytest.raises(RuntimeError, match="after promotion"):
        await sweep(store, monkeypatch)
    for sid in before:
        assert await state(store, sid) == before[sid]
    async with store.factory() as session:
        assert (await session.get(m.Snapshot, heir)).reuse_chain_root_id == root
        assert await session.scalar(select(m.AuditEvent.id).where(m.AuditEvent.action.like("RETENTION_%"))) is None
