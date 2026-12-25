"""Exercise retention against disposable PostgreSQL with concurrent policy edits."""
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import event, select, text, update
from sqlalchemy.orm import Session

from shared import models, retention_cleanup as rc
from tests.integration.test_mail_overlay_postgres import db  # noqa: F401

pytestmark = pytest.mark.integration


async def _history(db, *, default=False, **kwargs):
    rid = await db.resource()
    pid = uuid4()
    async with db.factory.begin() as session:
        session.add(models.SlaPolicy(id=pid, tenant_id=db.tenant, name="Synthetic",
                                     retention_days=1, is_default=default, **kwargs))
        await session.flush()
        if not default:
            await session.execute(update(models.Resource).where(models.Resource.id == rid)
                                  .values(sla_policy_id=pid))
    ids = []
    for i in range(3):
        sid, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED, item_count=1)
        await db.item(sid, str(i))
        async with db.factory.begin() as session:
            await session.execute(update(models.Snapshot).where(models.Snapshot.id == sid)
                                  .values(started_at=datetime(2000, 1, i + 1)))
        ids.append(sid)
    return pid, ids


@pytest.mark.parametrize("change", ["hold", "locked", "busy", "expired"])
async def test_recheck_policy_after_preload(db, monkeypatch, change):
    pid, ids = await _history(db, default=change in ("locked", "expired"))
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", True)
    original = rc._iter_tenant_resources

    async with db.factory() as editor:
        async def after_preload(session, tenant_id):
            async for resource in original(session, tenant_id):
                values = dict(legal_hold_enabled=True)
                if change == "locked":
                    values = dict(immutability_mode="Locked")
                if change == "expired":
                    values["legal_hold_until"] = datetime.utcnow() - timedelta(days=1)
                # Preserve timestamp to exercise the hold check independently of version checks.
                await editor.execute(update(models.SlaPolicy).where(models.SlaPolicy.id == pid)
                                     .values(updated_at=models.SlaPolicy.updated_at, **values))
                if change != "busy":
                    await editor.commit()
                yield resource

        monkeypatch.setattr(rc, "_iter_tenant_resources", after_preload)
        async with db.factory() as session:
            stats = await rc.enforce_retention_for_tenant(session, db.tenant)
    deleted = {ids[1]} if change == "expired" else set()
    assert stats["deleted_snapshots"] == len(deleted)
    async with db.factory() as session:
        assert set(await session.scalars(select(models.Snapshot.id))) == set(ids) - deleted
        assert set(await session.scalars(select(models.SnapshotItem.snapshot_id))) == set(ids) - deleted
        assert set(await session.scalars(select(models.AuditEvent.snapshot_id))) == deleted


@pytest.mark.parametrize("guard", ["partition", "lease", "drain", "reopened", "unsupported"])
async def test_guards_preserve_inventory_and_report_actual_survivors(db, monkeypatch, guard):
    mode = "UNKNOWN" if guard == "unsupported" else "FLAT"
    _, ids = await _history(db, retention_mode=mode)
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", True)
    original = rc._delete_snapshots

    async def race(session, snap_ids, **kwargs):
        assert guard != "unsupported"
        assert snap_ids == {ids[1]}
        async with db.factory.begin() as writer:
            point = await writer.get(models.Snapshot, ids[1])
            if guard == "partition":
                writer.add(models.SnapshotPartition(snapshot_id=point.id, tenant_id=db.tenant,
                           resource_id=point.resource_id, job_id=point.job_id, partition_index=0,
                           partition_type="MAIL_FOLDERS", status="CLAIMED"))
            elif guard == "lease":
                point.lease_expires_at = datetime.now(timezone.utc) + timedelta(days=1)
            elif guard == "drain":
                point.hc_drain_status = "PENDING"
            else:
                point.status = models.SnapshotStatus.IN_PROGRESS
        return await original(session, snap_ids, **kwargs)

    monkeypatch.setattr(rc, "_delete_snapshots", race)
    async with db.factory() as session:
        stats = await rc.enforce_retention_for_tenant(session, db.tenant)
        assert stats["deleted_snapshots"] == 0
        assert stats["kept_snapshots"] == 3
        assert stats.get("unsupported_resources", 0) == int(guard == "unsupported")
        assert set(await session.scalars(select(models.SnapshotItem.snapshot_id))) == set(ids)
        assert await session.scalar(select(models.AuditEvent.id)) is None


async def sweep_cost(db, module, snapshots, **policy):
    """One drive with ``snapshots`` expired points: the statements of the daily sweep, and the table locks its
    transactions held when they committed."""
    rid = await db.resource(models.ResourceType.USER_ONEDRIVE)
    async with db.factory.begin() as session:
        session.add(models.SlaPolicy(id=(pid := uuid4()), tenant_id=db.tenant, name="Synthetic", **{"retention_days": 1, **policy}))
        await session.flush()
        await session.execute(update(models.Resource).where(models.Resource.id == rid).values(sla_policy_id=pid))
    for i in range(snapshots):
        sid, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED, item_count=1, bytes_total=10)
        await db.item(sid, f"file-{i}", "ONEDRIVE_FILE")
    engine, statements, held = db.factory.kw["bind"].sync_engine, [], set()

    def record(conn, cursor, statement, *_):
        if "pg_locks" not in statement:
            statements.append(" ".join(statement.split()))

    def before_commit(session):
        held.update(session.execute(text(
            "SELECT c.relname, l.mode FROM pg_locks l JOIN pg_class c ON c.oid = l.relation "
            "WHERE l.pid = pg_backend_pid() AND c.relkind = 'r' AND c.relnamespace = current_schema()::regnamespace")).tuples())

    event.listen(engine, "before_cursor_execute", record)
    event.listen(Session, "before_commit", before_commit)
    try:
        results = await module.enforce_retention_all_tenants(db.factory)
    finally:
        event.remove(engine, "before_cursor_execute", record)
        event.remove(Session, "before_commit", before_commit)
    assert "error" not in results[str(db.tenant)], results
    return statements, held, results[str(db.tenant)]


@pytest.mark.parametrize("policy", [{}, {"retention_mode": "GFS", "gfs_daily_count": 1}])
@pytest.mark.parametrize("snapshots", [5, 50])
async def test_with_deletion_off_the_sweep_only_reads_and_does_not_grow_with_history(db, monkeypatch, snapshots, policy):
    """What the customer runs every day. Tenants, policies, ids and rows of a page, one read of the drive's snapshots: the
    five statements of the sweep before these guards. No row or write lock, so nobody editing a hold or a resource waits."""
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", False)
    statements, held, stats = await sweep_cost(db, rc, snapshots, **policy)
    assert stats["would_delete"] == snapshots - 2 and stats["deleted_snapshots"] == 0   # first and last are anchors
    assert len(statements) == 5 and all(s.startswith("SELECT") for s in statements), statements
    assert not [s for s in statements if " FOR " in s]
    assert {mode for _, mode in held} == {"AccessShareLock"}, held


async def test_with_deletion_on_the_hold_is_read_again_under_a_lock(db, monkeypatch):
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", True)
    statements, held, stats = await sweep_cost(db, rc, 5)
    assert stats["deleted_snapshots"] == 3
    assert [s for s in statements if "legal_hold_enabled" in s and s.endswith("FOR SHARE SKIP LOCKED")]
    assert {("sla_policies", "RowShareLock"), ("resources", "RowShareLock")} <= held
