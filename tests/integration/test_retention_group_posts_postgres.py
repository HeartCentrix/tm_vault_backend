"""Group posts, channel messages and every other item a run stores only once: when retention removes the backup that has them,
the backups it keeps must still show them (as for files, calendar and contacts)."""
from datetime import datetime, timedelta
from itertools import product
from uuid import uuid4

import pytest
from sqlalchemy import select, text, update

from shared import models as m, retention_cleanup as rc
from tests.integration.test_mail_overlay_postgres import db, _load  # noqa: F401
from tests.integration.test_retention_sparse_fold_postgres import OK, _readers, _retire

pytestmark = pytest.mark.integration
FULL, STEP = m.SnapshotType.FULL, m.SnapshotType.INCREMENTAL
KINDS = {"GROUP": "M365_GROUP", "TEAMS": "TEAMS_CHANNEL", "CHAT": "TEAMS_CHANNEL", "EVENT": "USER_CALENDAR", "CALENDAR": "USER_CALENDAR",
         "USER": "USER_CONTACTS", "CONTACT": "USER_CONTACTS", "ONEDRIVE": "USER_ONEDRIVE", "FILE": "SHAREPOINT_SITE"}


def _restore_worker(db, monkeypatch):
    _readers(db, monkeypatch)
    restore = _load("retention_fold_restore", "workers/restore-worker/main.py")
    return restore.RestoreWorker.__new__(restore.RestoreWorker)


async def _change(db, sid, **values):
    async with db.factory.begin() as session:
        await session.execute(update(m.Snapshot).where(m.Snapshot.id == sid).values(**values))


async def _rows(db, *sids):
    async with db.factory() as session:
        return sorted((await session.execute(select(m.SnapshotItem.item_type, m.SnapshotItem.external_id, m.SnapshotItem.name).where(
            m.SnapshotItem.snapshot_id.in_(sids)))).tuples())


@pytest.mark.parametrize("item_type", [t for t in rc.SPARSE_ITEM_TYPES if not t.startswith("POWER_BI_")] + ["SOMETHING_NEW"])
async def test_what_only_a_removed_backup_stored_stays_in_the_kept_ones(db, monkeypatch, item_type):
    _, restored = _readers(db, monkeypatch)
    rid = await db.resource(m.ResourceType[KINDS.get(item_type.split("_")[0], "M365_GROUP")])
    snaps = []
    for ext in ("first", "second", "third"):
        sid, _ = await db.snapshot(rid, OK, item_count=1, bytes_total=10)
        await db.item(sid, ext, item_type, folder="g", name=ext, blob=f"b/{ext}")
        snaps.append(sid)
    before = await restored(snaps[-1])
    assert before == [("first", "first"), ("second", "second"), ("third", "third")]
    assert await _retire(db, snaps[:2]) == 2
    assert await restored(snaps[-1]) == before
    async with db.factory() as session:
        kept = await session.get(m.Snapshot, snaps[-1])
        assert (kept.item_count, kept.bytes_total) == (3, 30)


@pytest.mark.parametrize("item_type", rc.WHOLE_ITEM_TYPES + rc.OVERLAY_ITEM_TYPES)
async def test_what_every_backup_has_is_not_brought_back(db, item_type):
    rid = await db.resource(m.ResourceType.M365_GROUP)
    old, _ = await db.snapshot(rid, OK, item_count=1)
    await db.item(old, "left the group", item_type)
    kept, _ = await db.snapshot(rid, OK, item_count=1)
    await db.item(kept, "still there", item_type)
    assert await _retire(db, [old]) == 1
    assert await _rows(db, kept) == [(item_type, "still there", "still there")]


async def test_every_choice_of_removed_backups_leaves_the_kept_ones_as_they_were(db, monkeypatch):
    """New, changed and deleted messages, an id used by a message and by a reply, files and pictures of a group."""
    from shared.backup_cleanup import BlobCandidate, select_deletable_blob_paths
    worker = _restore_worker(db, monkeypatch)
    runs = [
        [("TEAMS_MESSAGE", "1", "one"), ("TEAMS_MESSAGE_REPLY", "1", "a reply of the same moment"), ("TEAMS_MESSAGE", "2", "two"),
         ("CHAT_HOSTED_CONTENT", "1:p", "picture"), ("GROUP_MAILBOX_THREAD", "t", "topic"), ("GROUP_MAILBOX_POST", "p1", "post"),
         ("GROUP_MAILBOX_ATTACHMENT", "p1::a", "letter.pdf"), ("FILE", "f", "f v1"), ("GROUP_MEMBER", "ann", "Ann")],
        [("TEAMS_MESSAGE", "1", "one, edited"), ("FILE", "f", None), ("GROUP_MEMBER", "bob", "Bob")],
        [("GROUP_MAILBOX_THREAD", "t", "topic again"), ("GROUP_MAILBOX_POST", "p2", "answer"), ("TEAMS_MESSAGE", "2", "two, edited"),
         ("GROUP_MEMBER", "bob", "Bob")],
        [("TEAMS_MESSAGE", "1", "one, edited twice"), ("GROUP_MEMBER", "bob", "Bob")],
        [("TEAMS_MESSAGE", "3", "three"), ("GROUP_MEMBER", "bob", "Bob")],
    ]
    for gone in product((True, False), repeat=4):
        rid, snaps = await db.resource(m.ResourceType.M365_GROUP), []
        for n, rows in enumerate(runs):
            sid, _ = await db.snapshot(rid, OK, item_count=len(rows), bytes_total=10 * len(rows))
            for kind, ext, name in rows:
                await db.item(sid, ext, kind, name=name or ext, blob=name and f"b/{rid}/{n}/{kind}/{ext}")
                if name is None:
                    async with db.factory.begin() as session:
                        await session.execute(text("UPDATE snapshot_items SET is_deleted = true WHERE snapshot_id = :s AND external_id = :e"),
                                              {"s": sid, "e": ext})
            snaps.append(sid)
        removed = [s for s, dies in zip(snaps, gone) if dies]
        kept = [s for s in snaps if s not in removed]

        async def seen():
            found = {}
            async with db.factory() as session:
                for sid in kept:
                    rows = await worker.fetch_snapshot_items(session, [str(sid)], [])
                    assert len({(r.item_type, r.external_id) for r in rows}) == len(rows)
                    found[sid] = sorted((r.item_type, r.external_id, r.name, r.blob_path) for r in rows if r.item_type != "GROUP_MEMBER")
            return found
        before = await seen()
        assert await _retire(db, removed) == len(removed)
        assert await seen() == before, gone
        async with db.factory() as session:
            blobs = {row[3] for rows in before.values() for row in rows if row[3]}
            plan = await select_deletable_blob_paths(session, doomed_snapshot_ids=removed or [uuid4()], candidates=[
                BlobCandidate(blob_path=b, snapshot_id=(removed or [uuid4()])[0], tenant_id=db.tenant) for b in blobs])
            assert not plan.deletable
            for sid in kept:
                point = await session.get(m.Snapshot, sid)
                own = await _rows(db, sid)
                assert (point.item_count, point.bytes_total) == (len(own), 10 * len(own)), gone


@pytest.mark.parametrize("mode", ["FLAT", "GFS", "ARCHIVED"])
async def test_the_daily_sweep_loses_no_post(db, monkeypatch, mode):
    """Forty days, three backups a day, a post and a message in each. In between a run without news."""
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", True)
    _, restored = _readers(db, monkeypatch)
    rid, pid = await db.resource(m.ResourceType.M365_GROUP), uuid4()
    rule = {"FLAT": dict(retention_mode="FLAT", retention_days=5),
            "GFS": dict(retention_mode="GFS", gfs_daily_count=3, gfs_weekly_count=2, gfs_monthly_count=1),
            "ARCHIVED": dict(retention_mode="FLAT", retention_days=5, archived_retention_mode="KEEP_LAST")}[mode]
    async with db.factory.begin() as session:
        session.add(m.SlaPolicy(id=pid, tenant_id=db.tenant, name="Synthetic", **rule))
        await session.flush()
        await session.execute(update(m.Resource).where(m.Resource.id == rid).values(
            sla_policy_id=pid, **({"status": m.ResourceStatus.ARCHIVED} if mode == "ARCHIVED" else {})))
    now, posts = datetime.utcnow().replace(microsecond=0), []
    for n in range(40 * 3):
        news = [] if n % 4 == 3 else [("GROUP_MAILBOX_POST", f"post {n:03}"), ("TEAMS_MESSAGE", f"message {n:03}")]
        sid, _ = await db.snapshot(rid, OK, item_count=len(news), bytes_total=10 * len(news))
        for kind, ext in news:
            await db.item(sid, ext, kind)
            posts.append((ext, ext))
        at = now - timedelta(hours=8 * (40 * 3 - n))
        await _change(db, sid, started_at=at, created_at=at)
    assert await restored(sid) == sorted(posts)
    stats = (await rc.enforce_retention_all_tenants(db.factory))[str(db.tenant)]
    assert stats["deleted_snapshots"] > 60 and not stats.get("failed_resources"), stats
    assert await restored(sid) == sorted(posts)
    assert len(await _rows(db, *await _left(db, rid))) == len(posts)      # each once


async def _left(db, rid):
    async with db.factory() as session:
        return list(await session.scalars(select(m.Snapshot.id).where(m.Snapshot.resource_id == rid).order_by(m.Snapshot.created_at)))


@pytest.mark.parametrize("formats, takes", [((None, None), 1), ((1, 1), None), ((1, None), None), ((None, 1), None), ((None, 1, None), 2)],
                         ids=["older writer", "catalogue", "the older writer came back", "the catalogue came", "and went"])
async def test_a_chat_of_the_catalogue_is_given_nothing(db, formats, takes):
    """Each catalogue backup has its whole inventory. What the older writer stored is read as a union by its own backups only."""
    rid, snaps = await db.resource(m.ResourceType.USER_CHATS), []
    for n, form in enumerate(formats):
        sid, _ = await db.snapshot(rid, OK, item_count=1)
        await db.item(sid, f"message {n}", "TEAMS_CHAT_MESSAGE", parent="chat")
        if form:
            await _change(db, sid, extra_data={"chat_inventory_format": form})
        snaps.append(sid)
    assert await _retire(db, snaps[:1]) == 1
    for n, sid in enumerate(snaps[1:], 1):
        names = ["message 0"] * (n == takes) + [f"message {n}"]
        assert [name for _, _, name in await _rows(db, sid)] == names


def _workspace(kinds):
    """What a run stores: (type, id, name, None = gone). W: a FULL one, D: the changes since the last."""
    state, runs = {}, []
    for n, kind in enumerate(kinds):
        state[("POWER_BI_REPORT", "sales")] = f"sales {n}"
        state[("POWER_BI_DASHBOARD", f"board {n}")] = f"board {n}"
        gone = [("POWER_BI_DASHBOARD", f"board {n - 2}")] if n >= 2 else []
        for key in gone:
            state.pop(key)
        runs.append([(*k, v) for k, v in state.items()] if kind == "W" else
                    [("POWER_BI_REPORT", "sales", f"sales {n}"), ("POWER_BI_DASHBOARD", f"board {n}", f"board {n}"), *((*k, None) for k in gone)])
        yield kind, runs[-1], sorted(state.items())


@pytest.mark.parametrize("kinds", ["WDDD", "WDWD", "DDDD"])
async def test_a_power_bi_workspace_keeps_its_points(db, monkeypatch, kinds):
    """Its later backups count from the last FULL one. When that is removed the next kept one takes its place."""
    _readers(db, monkeypatch)
    api = _load("retention_fold_api", "services/snapshot-service/main.py")
    restore = _load("retention_fold_restore", "workers/restore-worker/main.py")
    wrong = []
    for gone in product((True, False), repeat=3):
        rid, snaps, base, expected = await db.resource(m.ResourceType.POWER_BI), [], None, {}
        for kind, rows, state in _workspace(kinds):
            sid, _ = await db.snapshot(rid, OK, item_count=len(rows), bytes_total=10 * len(rows), type=FULL if kind == "W" else STEP)
            base = sid if kind == "W" else base
            if base:
                await _change(db, sid, extra_data={"workspace_id": "w", "base_full_snapshot_id": str(base)})
            for item_type, ext, name in rows:
                await db.item(sid, ext, item_type, name=name or ext)
                if name is None:
                    async with db.factory.begin() as session:
                        await session.execute(text("UPDATE snapshot_items SET is_deleted = true WHERE snapshot_id = :s AND external_id = :e"),
                                              {"s": sid, "e": ext})
            snaps.append(sid)
            expected[sid] = state

        async def seen(sid):
            async with db.factory() as session:
                shown = await api._get_power_bi_assembled_items(session, str(sid))
                picked = await session.get(m.Snapshot, sid)
                point = shown if not base else await restore._power_bi_point(session, picked, [], [])
            both = [sorted(((r.item_type, r.external_id), r.name) for r in rows) for rows in (shown, point)]
            assert both[0] == both[1]
            return both[0]
        for sid in snaps:
            assert await seen(sid) == expected[sid]
        removed = [s for s, dies in zip(snaps, gone) if dies]
        assert await _retire(db, removed) == len(removed)
        for sid in snaps:
            if sid not in removed:
                try:
                    if await seen(sid) != expected[sid]:
                        wrong.append((gone, snaps.index(sid), "other rows"))
                except Exception as exc:
                    wrong.append((gone, snaps.index(sid), str(exc)))
    assert not wrong, wrong


async def test_a_full_workspace_backup_waits_for_a_run_that_counts_from_it(db):
    rid = await db.resource(m.ResourceType.POWER_BI)
    full, _ = await db.snapshot(rid, OK, item_count=1, type=FULL)
    await db.item(full, "r", "POWER_BI_REPORT")
    step, _ = await db.snapshot(rid, OK, item_count=0, type=STEP)
    running, _ = await db.snapshot(rid, m.SnapshotStatus.IN_PROGRESS, type=STEP)
    for sid in (full, step):
        await _change(db, sid, extra_data={"workspace_id": "w", "base_full_snapshot_id": str(full)})
    assert await _retire(db, [full]) == 0
    await _change(db, running, status=OK, extra_data={"workspace_id": "w", "base_full_snapshot_id": str(full)})
    assert await _retire(db, [full]) == 1
    async with db.factory() as session:
        points = {s.id: s for s in await session.scalars(select(m.Snapshot).where(m.Snapshot.resource_id == rid))}
    assert points[step].type == FULL and {s.extra_data["base_full_snapshot_id"] for s in points.values()} == {str(step)}


async def test_an_owner_kept_for_its_pointers_takes_the_rows_itself(db, monkeypatch):
    """A mailbox with a calendar. The second backup stays, because a PARTIAL one shows its mail: the first one's event goes
    there and not past it, where it would hide the newer version."""
    _, restored = _readers(db, monkeypatch)
    rid, snaps = await db.resource(m.ResourceType.SHARED_MAILBOX), []
    for events in ({"e1": "old", "e2": "only here"}, {"e1": "new"}):
        sid, _ = await db.snapshot(rid, OK, item_count=3)
        await db.item(sid, "mail", "EMAIL")
        for ext, name in events.items():
            await db.item(sid, ext, "CALENDAR_EVENT", name=name)
        snaps.append(sid)
    pointer, _ = await db.snapshot(rid, m.SnapshotStatus.PARTIAL, reuse_of_snapshot_id=snaps[1], reuse_chain_root_id=snaps[1])
    before = [await restored(sid) for sid in (snaps[1], pointer)]
    assert ("e1", "new") in before[1] and ("e2", "only here") in before[1]
    assert await _retire(db, snaps) == 1
    assert [await restored(sid) for sid in (snaps[1], pointer)] == before
