"""Disposable inventory tests for item retention."""
from datetime import datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select, update

from shared import models as m, retention_cleanup as rc
from tests.integration.test_mail_overlay_postgres import db  # noqa: F401

pytestmark = pytest.mark.integration
OK = m.SnapshotStatus.COMPLETED
OLD = "2001-01-01T10:11:12Z"
NEW = "2099-01-01T10:11:12+05:30"


async def _resource(db, basis="ITEM_DATE", kind=m.ResourceType.USER_MAIL, mode="ITEM_LEVEL", **kwargs):
    rid = await db.resource(kind)
    async with db.factory.begin() as session:
        policy = m.SlaPolicy(id=uuid4(), name="Synthetic", tenant_id=db.tenant,
                             retention_mode=mode, item_retention_basis=basis, item_retention_days=30,
                             retention_days=1, **kwargs)
        session.add(policy)
        await session.flush()
        await session.execute(update(m.Resource).where(m.Resource.id == rid).values(sla_policy_id=policy.id))
    return rid


async def _run(db, monkeypatch, enabled=True):
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", enabled)
    async with db.factory() as session:
        return await rc.enforce_retention_for_tenant(session, db.tenant)


async def _mail(db, sid, ext, stamp):
    await db.item(sid, ext, metadata={"raw": {"receivedDateTime": stamp}})


async def test_item_date_preview_children_unknown_dates_and_idempotence(db, monkeypatch):
    rid = await _resource(db)
    sid, _ = await db.snapshot(rid, OK, item_count=6)
    for key, date in [("expired", OLD), ("recent", NEW), ("bad", "2001-02-30T00:00:00Z"), ("missing", None)]:
        await _mail(db, sid, key, date)
    await db.item(sid, "expired::1", "EMAIL_ATTACHMENT")
    await db.item(sid, "recent::2", "EMAIL_ATTACHMENT", parent="recent")
    before = await db.effective(sid)
    assert (await _run(db, monkeypatch, False))["would_expire_items"] == 2
    assert before == await db.effective(sid)
    stats = await _run(db, monkeypatch)
    assert stats["expired_items"] == 2 and stats["deleted_snapshots"] == 0
    assert {r[1] for r in await db.effective(sid)} == {"bad", "missing", "recent", "recent::2"}
    assert not (await _run(db, monkeypatch)).get("expired_items")
    async with db.factory() as session:
        point = await session.get(m.Snapshot, sid)
        assert (point.item_count, point.bytes_total) == (4, 40)
        event = (await session.scalars(select(m.AuditEvent))).one()
        assert event.action == "RETENTION_ITEMS_EXPIRED" and event.details["expired_items"] == 2


async def test_overlay_override_does_not_resurrect_or_lose_inherited_attachment(db, monkeypatch):
    rid = await _resource(db)
    base, _ = await db.snapshot(rid, OK, item_count=3)
    await _mail(db, base, "a", OLD)
    await _mail(db, base, "b", NEW)
    await db.item(base, "a::1", "EMAIL_ATTACHMENT", parent="a")
    overlay, _ = await db.snapshot(rid, OK, item_count=3, overlay_base_id=base)
    await _mail(db, overlay, "a", NEW)
    await _mail(db, overlay, "b", OLD)
    pointer, _ = await db.snapshot(rid, OK, item_count=3, reuse_of_snapshot_id=overlay, reuse_chain_root_id=overlay)
    assert (await _run(db, monkeypatch))["expired_items"] == 3
    assert [r[1] for r in await db.effective(base)] == ["b"]
    assert [r[1] for r in await db.effective(overlay)] == ["a", "a::1"]
    assert await db.effective(pointer) == await db.effective(overlay)
    async with db.factory() as session:
        assert (await session.get(m.Snapshot, pointer)).item_count == 2


async def _age(db, sid, days):
    async with db.factory.begin() as session:
        await session.execute(update(m.Snapshot).where(m.Snapshot.id == sid)
                              .values(started_at=datetime.utcnow() - timedelta(days=days)))


async def test_snapshot_age_keeps_headers_and_pins_referenced_inventory(db, monkeypatch):
    rid = await _resource(db, "SNAPSHOT")
    old, _ = await db.snapshot(rid, OK, item_count=1)
    await _age(db, old, 60)
    await _mail(db, old, "old", NEW)
    root, _ = await db.snapshot(rid, OK, item_count=1)
    await _mail(db, root, "pinned", OLD)
    pointer, _ = await db.snapshot(rid, OK, item_count=1, reuse_of_snapshot_id=root, reuse_chain_root_id=root)
    await _age(db, root, 45)
    await _age(db, pointer, 2)
    stats = await _run(db, monkeypatch)
    assert stats["expired_items"] == 1 and stats["kept_snapshots"] == 3
    assert await db.effective(old) == []
    assert [r[1] for r in await db.effective(pointer)] == ["pinned"]
    await _age(db, pointer, 31)
    assert (await _run(db, monkeypatch))["expired_items"] == 1
    assert await db.effective(pointer) == []


async def test_sparse_expiry_hides_older_file_without_erasing_earlier_recovery(db, monkeypatch):
    from tests.integration.test_retention_sparse_fold_postgres import _readers
    _, restore = _readers(db, monkeypatch)
    rid = await _resource(db, kind=m.ResourceType.USER_ONEDRIVE)
    before, _ = await db.snapshot(rid, OK, item_count=1)
    await db.item(before, "a", "ONEDRIVE_FILE", name="original", blob="a/1",
                  metadata={"source_modified": NEW})
    after, _ = await db.snapshot(rid, OK, item_count=2)
    await db.item(after, "a", "ONEDRIVE_FILE", name="edited", blob="a/2",
                  metadata={"source_modified": OLD})
    await db.item(after, "b", "ONEDRIVE_FILE", name="other", blob="b/1")
    assert await restore(after) == [("a", "edited"), ("b", "other")]
    assert (await _run(db, monkeypatch))["expired_items"] == 1
    assert await restore(before) == [("a", "original")]
    assert await restore(after) == [("b", "other")]
    async with db.factory() as session:
        marker = await session.scalar(select(m.SnapshotItem).where(
            m.SnapshotItem.snapshot_id == after, m.SnapshotItem.external_id == "a"))
        assert marker.is_deleted and not marker.blob_path and not marker.extra_data
    assert not (await _run(db, monkeypatch)).get("expired_items")


@pytest.mark.parametrize("guard", ["held", "locked", "working", "archive", "invalid"])
async def test_item_expiry_safety_guards(db, monkeypatch, guard):
    rid = await _resource(db, legal_hold_enabled=guard == "held",
                          immutability_mode="Locked" if guard == "locked" else "None",
                          archived_retention_mode="KEEP_ALL")
    sid, _ = await db.snapshot(rid, OK, item_count=1)
    await _mail(db, sid, "keep", OLD)
    if guard == "working":
        await db.snapshot(rid)
    async with db.factory.begin() as session:
        if guard == "archive":
            await session.execute(update(m.Resource).where(m.Resource.id == rid).values(status=m.ResourceStatus.ARCHIVED))
        if guard == "invalid":
            await session.execute(update(m.SlaPolicy).values(item_retention_days=0))
    assert not (await _run(db, monkeypatch)).get("expired_items")
    assert [r[1] for r in await db.effective(sid)] == ["keep"]
    async with db.factory() as session:
        assert await session.scalar(select(m.AuditEvent.id)) is None


async def test_recent_incremental_still_needs_unchanged_old_rows(db, monkeypatch):
    rid = await _resource(db, "SNAPSHOT", m.ResourceType.USER_ONEDRIVE)
    old, _ = await db.snapshot(rid, OK, item_count=2)
    await _age(db, old, 50)
    await db.item(old, "a", "ONEDRIVE_FILE", blob="a/1")
    await db.item(old, "b", "ONEDRIVE_FILE", blob="b/1")
    recent, _ = await db.snapshot(rid, OK, item_count=1)
    await _age(db, recent, 1)
    await db.item(recent, "a", "ONEDRIVE_FILE", blob="a/2")
    assert (await _run(db, monkeypatch))["expired_items"] == 1
    async with db.factory() as session:
        assert set(await session.scalars(select(m.SnapshotItem.blob_path))) == {None, "a/2", "b/1"}


async def test_item_expiry_and_audit_rollback_together(db, monkeypatch):
    rid = await _resource(db)
    sid, _ = await db.snapshot(rid, OK, item_count=1)
    await _mail(db, sid, "original", OLD)

    async def fail(*args):
        raise RuntimeError("synthetic restatement failure")

    monkeypatch.setattr(rc, "_restate_counts", fail)
    with pytest.raises(RuntimeError, match="synthetic restatement"):
        await _run(db, monkeypatch)
    assert [r[1] for r in await db.effective(sid)] == ["original"]
    async with db.factory() as session:
        assert await session.scalar(select(m.AuditEvent.id)) is None


async def test_immutable_catalogue_projection_cannot_be_pruned_in_isolation(db, monkeypatch):
    rid = await _resource(db, "SNAPSHOT")
    sid, _ = await db.snapshot(rid, OK, item_count=1)
    await _age(db, sid, 60)
    await db.item(sid, "chat-message", "TEAMS_CHAT_MESSAGE")
    async with db.factory.begin() as session:
        await session.execute(update(m.Snapshot).where(m.Snapshot.id == sid)
                              .values(extra_data={"chat_inventory_format": 1}))
    assert (await _run(db, monkeypatch))["deferred_catalogue_resources"] == 1
    assert [r[1] for r in await db.effective(sid)] == ["chat-message"]
