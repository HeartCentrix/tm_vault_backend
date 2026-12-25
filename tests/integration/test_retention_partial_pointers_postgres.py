"""Retention of an unchanged archive one folder of which never answers: all its newer backups are PARTIAL pointers, which own
no rows and may not take over those of a deleted backup. And one resource that fails, which must not stop the others."""
from datetime import datetime, timedelta
from itertools import product
from uuid import uuid4

import pytest
from sqlalchemy import select, text, update

from shared import models as m, retention_cleanup as rc
from test_archive_expanded_builds_postgres import BIG, MAIN, backup, x
from test_archive_receipt_regressions import worker_module  # noqa: F401
from test_archive_runner_postgres import store  # noqa: F401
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


@pytest.mark.parametrize("root_status", [DONE, OPEN], ids=["root completed", "root partial"])
@pytest.mark.parametrize("overlay", [False, True], ids=["full", "overlay"])
async def test_no_backup_that_is_kept_loses_a_row(db, root_status, overlay):
    """Every mix of three pointers and every choice of what is deleted. The rows go to the first backup that is kept, when
    it is COMPLETED. When it is not, the backup that owns them is kept too, and only that one (an overlay takes in its base)."""
    wrong = []
    for statuses in product((DONE, OPEN), repeat=3):
        for gone in product((True, False), repeat=3):
            rid = await db.resource()
            base = await _backup(db, rid, "abcd")
            root = await _backup(db, rid, "be", root_status, overlay_base_id=base) if overlay else base
            if not overlay and root_status is OPEN:
                async with db.factory.begin() as session:
                    await session.execute(update(m.Snapshot).where(m.Snapshot.id == root).values(status=OPEN))
            pointers = [await _pointer(db, rid, root, status) for status in statuses]
            doomed = {base, root, *(p for p, dies in zip(pointers, gone) if dies)}
            kept = [(p, status) for p, status, dies in zip(pointers, statuses, gone) if not dies]
            shown = {p: await db.effective(p) for p, _ in kept}
            stays = {root} if kept and kept[0][1] is OPEN else set()
            what = ["".join(s.value[0] for s in statuses), gone]
            try:
                async with db.factory.begin() as session:
                    count = await rc._delete_snapshots(session, doomed)
            except Exception as exc:
                wrong.append((*what, str(exc).splitlines()[0][:150]))
                continue
            left = await _left(db, rid)
            if left != {p for p, _ in kept} | stays or count != len(doomed - stays):
                wrong.append((*what, "kept", len(left)))
            wrong += [(*what, "rows") for p, rows in shown.items() if await db.effective(p) != rows]
    assert not wrong, (len(wrong), wrong)


async def test_the_owner_of_the_rows_goes_with_the_last_backup_that_shows_them(db, monkeypatch):
    """Sixty days, three backups a day, a window of ten days. The archive does not change for forty of them."""
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", True)
    rid, pid = await db.resource(m.ResourceType.USER_MAIL), uuid4()
    async with db.factory.begin() as session:
        session.add(m.SlaPolicy(id=pid, tenant_id=db.tenant, name="Synthetic", retention_mode="FLAT", retention_days=10))
        await session.flush()
        await session.execute(update(m.Resource).where(m.Resource.id == rid).values(sla_policy_id=pid))
    today, sizes, owner, root = datetime.utcnow().replace(microsecond=0), [], None, None
    first = await _backup(db, rid, "abcdefgh", at=today - timedelta(days=200))       # the oldest and the largest: always kept

    async def older(days):
        async with db.factory.begin() as session:
            await session.execute(text("UPDATE snapshots SET started_at = started_at - make_interval(days => :d), "
                                       "created_at = created_at - make_interval(days => :d)"), {"d": days})
    for day in range(60):
        await older(1)
        for hour in (3, 2, 1):
            at = today - timedelta(hours=hour)
            if root is None or day >= 40:
                root = await _backup(db, rid, "abcd", OPEN, at=at)
                owner = owner or root
            else:
                await _pointer(db, rid, root, OPEN, at=at)
        results = await rc.enforce_retention_all_tenants(db.factory)
        stats = results[str(db.tenant)]
        assert "error" not in stats and not stats.get("failed_resources"), (day, stats)
        left = await _left(db, rid)
        sizes.append(len(left))
        assert (owner in left) == (day < 49), day       # ten days after the last unchanged one, of day 39
        assert first in left
    window = 3 * 10
    assert max(sizes) <= window + 3 + 2, sizes          # the day at the edge, the oldest one, and the owner
    assert sizes[-1] <= window + 3 + 1, sizes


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


@pytest.mark.parametrize("gone", [1, 2, 3])
@pytest.mark.parametrize("build", ["this", "731bba0e"])     # the archive code of "this" is that of a64217d6
async def test_a_cleaned_archive_goes_on_in_this_build_and_after_a_rollback(store, monkeypatch, worker_module, build, gone):
    silent = {MAIN + "/M.Notes/items": x.timeout}
    made = [await backup(store, monkeypatch, worker_module, x.Expanded(BIG, fails=silent), "this") for _ in range(5)]
    assert [b.status for b in made] == ["PARTIAL"] * 5

    async def runs():
        async with store.factory() as session:
            return (await session.scalars(select(m.Snapshot).order_by(m.Snapshot.started_at))).all()
    before = await runs()
    assert [s.reuse_chain_root_id for s in before] == [None] + [before[0].id] * 4
    async with store.factory.begin() as session:
        assert await rc._delete_snapshots(session, {s.id for s in before[:gone]}) == gone - 1
    after = await runs()
    assert [s.id for s in after] == [before[0].id, *(s.id for s in before[max(gone, 1):])]
    assert [await x.stored(store, s) for s in after] == [made[0].stored] * len(after) and len(made[0].stored) > 90
    assert (await backup(store, monkeypatch, worker_module, x.Expanded(BIG, fails=silent), build)).status == "PARTIAL"
    for name in (build, "this"):
        whole = await backup(store, monkeypatch, worker_module, x.Expanded(BIG), name)
        assert (whole.status, whole.stored) == ("COMPLETED", x.every_item(x.Expanded(BIG)))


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
