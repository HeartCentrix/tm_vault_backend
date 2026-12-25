"""Retention of backups that own no rows and show those of an earlier one. And one resource that fails, which must not stop
the others."""
from datetime import datetime
from uuid import uuid4

import pytest
from sqlalchemy import select, text, update

from shared import models as m, retention_cleanup as rc
from tests.integration.test_mail_overlay_postgres import db  # noqa: F401
from tests.integration.test_retention_audit_postgres import _events

pytestmark = pytest.mark.integration
DONE, OPEN = m.SnapshotStatus.COMPLETED, m.SnapshotStatus.PARTIAL


async def _backup(db, rid, items=(), status=DONE, *, at=None, **columns):
    sid, _ = await db.snapshot(rid, status, item_count=len(items), bytes_total=10 * len(items), **columns)
    for name in items:
        await db.item(sid, name, "ARCHIVE_ITEM")
    if at:
        async with db.factory.begin() as session:
            await session.execute(update(m.Snapshot).where(m.Snapshot.id == sid).values(started_at=at, created_at=at))
    return sid


async def _pointer(db, rid, root, status, *, at=None):
    """As shared.snapshot_reuse.point_at and the archive write it."""
    sid = await _backup(db, rid, status=status, at=at)
    async with db.factory.begin() as session:
        await session.execute(text(
            "UPDATE snapshots t SET reuse_of_snapshot_id = p.id, reuse_chain_root_id = p.id, item_count = p.item_count, "
            "bytes_total = p.bytes_total, extra_data = json_build_object('archive_reused_partial_prior', p.id::text) "
            "FROM snapshots p WHERE t.id = :t AND p.id = :p"), {"t": sid, "p": root})
    return sid


async def _left(db, rid):
    async with db.factory() as session:
        return set(await session.scalars(select(m.Snapshot.id).where(m.Snapshot.resource_id == rid)))


async def test_an_unchanged_backup_is_deleted_together_with_the_first_that_show_it(db):
    """Three backups a day, nothing new: the owner of the rows and the next two leave the window on the same day."""
    rid = await db.resource()
    root = await _backup(db, rid, "abcd")
    pointers = [await _pointer(db, rid, root, DONE) for _ in range(5)]
    async with db.factory.begin() as session:
        assert await rc._delete_snapshots(session, {root, *pointers[:2]}) == 3
    assert await _left(db, rid) == set(pointers[2:])
    assert [len(await db.effective(p)) for p in pointers[2:]] == [4, 4, 4]


@pytest.mark.parametrize("failure", ["database", "code", "connection", "commit"])
async def test_one_resource_that_fails_does_not_stop_the_others(db, monkeypatch, capsys, failure):
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", True)
    pid, made = uuid4(), {}
    async with db.factory.begin() as session:
        session.add(m.SlaPolicy(id=pid, tenant_id=db.tenant, name="Synthetic", retention_days=1, is_default=True))
    for _ in range(5):
        rid = await db.resource()
        made[rid] = [await _backup(db, rid, "a", at=datetime(2000, 1, day)) for day in (1, 2, 3)]
    order = sorted(made)
    bad = order[1]
    real = rc._delete_snapshots

    async def delete(session, ids, **kwargs):
        count = await real(session, ids, **kwargs)
        if ids & set(made[bad]):
            if failure == "database":
                await session.execute(text("SELECT 1 / 0"))
            if failure == "connection":
                await session.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))
            if failure != "commit":
                raise ValueError("private provider details")
            session.add(m.AuditEvent(tenant_id=db.tenant, action=None))
        return count
    monkeypatch.setattr(rc, "_delete_snapshots", delete)

    results = await rc.enforce_retention_all_tenants(db.factory)
    stats = results[str(db.tenant)]
    assert "error" not in stats, stats
    assert (stats["checked_resources"], stats["failed_resources"], stats["deleted_snapshots"], stats["kept_snapshots"]) == (5, 1, 4, 8)
    for rid, ids in made.items():
        assert await _left(db, rid) == (set(ids) if rid == bad else {ids[0], ids[2]})
        assert [len(await db.effective(sid)) for sid in ids] == [1, int(rid == bad), 1]
    rows = await _events(db)
    run, = [e for e in rows if e.action == "RETENTION_RUN"]
    assert run.outcome == "FAILURE" and "private" not in str(run.details)
    assert (run.details["failed_resources"], run.details["deleted_snapshots"], run.details["committed_batches_only"]) == (1, 4, False)
    assert {e.snapshot_id for e in rows if e.action == "RETENTION_SNAPSHOT_DELETED"} == {ids[1] for rid, ids in made.items() if rid != bad}
    assert f"resource={bad}" in capsys.readouterr().out


async def test_a_sweep_without_a_database_ends(db, monkeypatch, capsys):
    """Not one failure for each of the resources still to come."""
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", True)
    async with db.factory.begin() as session:
        session.add(m.SlaPolicy(id=uuid4(), tenant_id=db.tenant, name="Synthetic", retention_days=1, is_default=True))
    made = {}
    for _ in range(4):
        rid = await db.resource()
        made[rid] = [await _backup(db, rid, "a", at=datetime(2000, 1, day)) for day in (1, 2, 3)]
    order, real, asked = sorted(made), rc._delete_snapshots, []

    def refused(*args, **kwargs):
        raise ConnectionRefusedError("no database")

    async def delete(session, ids, **kwargs):
        asked.append(ids)
        if len(asked) == 2:
            monkeypatch.setattr(db.factory.kw["bind"].sync_engine.dialect, "connect", refused)
            await session.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))
        return await real(session, ids, **kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(rc, "_delete_snapshots", delete)
        results = await rc.enforce_retention_all_tenants(db.factory)
    assert "error" in results[str(db.tenant)] and capsys.readouterr().out.count(" resource=") == 1
    monkeypatch.undo()
    assert [len(await _left(db, rid)) for rid in order] == [2, 3, 3, 3]
