"""Exercise retention against disposable PostgreSQL with concurrent policy edits."""
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import select, update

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


@pytest.mark.parametrize("change", ["hold", "locked", "busy", "expired", "preview_hold"])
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
            report = []
            callback = (lambda *row: report.append(row)) if change == "preview_hold" else None
            stats = await rc.enforce_retention_for_tenant(session, db.tenant, preview=callback)
            assert not report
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


async def test_preview_matches_execution_without_writing_counters_or_audits(db, monkeypatch):
    pid, ids = await _history(db)
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", True)
    async with db.factory.begin() as session:
        point = await session.get(models.Snapshot, ids[1])
        rid = point.resource_id
        point.item_count = point.bytes_total = 0
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == ids[0])
                              .values(bytes_total=10))

    report = []
    async with db.factory() as session:
        stats = await rc.enforce_retention_for_tenant(
            session, db.tenant, preview=lambda *row: report.append(row))
    assert report == [(rid, pid, ids[1])]
    assert stats["kept_snapshots"] == 3
    assert stats["deleted_snapshots"] == 0 and stats["would_delete"] == 1
    async with db.factory() as session:
        assert (await session.get(models.Snapshot, ids[1])).item_count == 0
        assert await session.scalar(select(models.AuditEvent.id)) is None
        assert set(await session.scalars(select(models.SnapshotItem.snapshot_id))) == set(ids)
        stats = await rc.enforce_retention_for_tenant(session, db.tenant)
        assert stats["deleted_snapshots"] == 1
        assert set(await session.scalars(select(models.AuditEvent.snapshot_id))) == {ids[1]}


async def test_dry_run_excludes_active_partitions(db, monkeypatch):
    _, ids = await _history(db)
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", False)
    async with db.factory.begin() as session:
        point = await session.get(models.Snapshot, ids[1])
        session.add(models.SnapshotPartition(snapshot_id=point.id, tenant_id=db.tenant,
                    resource_id=point.resource_id, job_id=point.job_id, partition_index=0,
                    partition_type="MAIL_FOLDERS", status="QUEUED"))
    async with db.factory() as session:
        stats = await rc.enforce_retention_for_tenant(session, db.tenant)
        assert stats["would_delete"] == stats["deleted_snapshots"] == 0
        assert stats["kept_snapshots"] == 3
