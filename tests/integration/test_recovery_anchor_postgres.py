"""P4: Recovery reads one self-contained restore point (an "anchor") instead of unioning every
earlier restore point of the resource.

Owner acceptance (AFI pattern): every restore point shows the mailbox as captured at that backup.
Mail deleted at the source stays recoverable from every point before the deletion and is absent
from every point after it was detected - in browse, the search box, folders, counts/badges,
whole-point restore and export alike. Legacy (unstamped) history keeps today's union."""
from __future__ import annotations

import os

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")   # runnable alone: shared.config checks at import

from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import select, text

import shared.models as models
from test_chat_catalogue_postgres import store  # noqa: F401,E402  (fixture)
from test_mail_overlay_postgres import Mailbox, _load, _worker_module, carry, db  # noqa: F401,E402  (fixtures)

pytestmark = pytest.mark.integration

FAMILY_CHILD = ("CHAT_ATTACHMENT", "EMAIL_ATTACHMENT", "CHAT_HOSTED_CONTENT")


@pytest.fixture(autouse=True)
async def _bootstrap_indexes(db):
    """Production's (snapshot_id, item_type) index (bootstrap DDL only, not in the model)."""
    async with db.factory.begin() as session:
        await session.execute(text("CREATE INDEX IF NOT EXISTS idx_snapshot_items_snapshot_type "
                                   "ON snapshot_items (snapshot_id, item_type)"))


@pytest.fixture
def api(db, monkeypatch):
    module = _load("overlay_snapshot_api", "services/snapshot-service/main.py")
    monkeypatch.setattr(module, "_count_session_factory", db.factory)
    return module


@pytest.fixture
def restore():
    module = _load("overlay_restore_worker", "workers/restore-worker/main.py")
    worker = module.RestoreWorker.__new__(module.RestoreWorker)
    worker.worker_id = "test"
    return worker


async def _stamp_origin(db, sid, complete=True):
    from shared.snapshot_reuse import stamp_origin
    async with db.factory.begin() as session:
        await stamp_origin(session, sid, complete=complete)


async def _stamp(db, sid):
    async with db.factory() as session:
        return await session.scalar(text("SELECT inventory_stamp FROM snapshots WHERE id = :s"), {"s": sid})


async def _views(api, restore, db, sid):
    """What every Recovery surface shows of the EMAIL items at restore point ``sid``."""
    async with db.factory() as session:
        listed = await api.list_snapshot_emails(str(sid), page=1, size=500, folder=None, search=None, source=None,
                                                category=None, bodies="none", db=session)
        searched = await api.list_snapshot_emails(str(sid), page=1, size=500, folder=None, search="m", source=None,
                                                  category=None, bodies="none", db=session)
        folders = await api.get_snapshot_folders(snapshot_id=str(sid), item_type="EMAIL", category=None, page=1,
                                                 size=50, db=session)
        snap = await session.get(models.Snapshot, sid)
        child = await session.get(models.Resource, snap.resource_id)
        badge, _ = await api._content_snapshot_totals(session, child, snap, ["EMAIL"])
        fetched = await restore.fetch_snapshot_items(session, [str(sid)], [])
        counted = await restore.count_snapshot_items(session, [str(sid)], [])
    streamed = [i async for batch in restore.stream_snapshot_items_by_group(db.factory, [str(sid)], [])
                for i in batch]
    return SimpleNamespace(
        browse={r["externalId"] for r in listed["content"]}, browse_total=listed["totalElements"],
        search={r["externalId"] for r in searched["content"]},
        folders=sum(f["count"] for f in folders["content"]), badge=badge,
        restore={i.external_id for i in fetched if i.item_type == "EMAIL"},
        restore_all=sorted((i.item_type, i.external_id) for i in fetched), count=counted,
        export={i.external_id for i in streamed if i.item_type == "EMAIL"},
        export_all=sorted((i.item_type, i.external_id) for i in streamed))


def _mailbox(db, carry, monkeypatch, rid, overlay):
    return Mailbox(db, carry, monkeypatch, rid, overlay=overlay)


# ── The owner's scenario: Jan 1 exists, Jan 15 deleted, Feb 1 hidden, Jan 10 restorable ─────────

@pytest.mark.parametrize("overlay", [False, True], ids=["full-copy", "overlay"])
async def test_deleted_mail_is_recoverable_before_and_absent_after_the_deletion(db, carry, monkeypatch, api,
                                                                              restore, overlay):
    box = _mailbox(db, carry, monkeypatch, await db.resource(), overlay)
    jan1 = await box.run(add=[(f"m{n:02d}", ("Inbox", "Archive")[n % 2], 1) for n in range(12)])
    await _stamp_origin(db, jan1)                       # the handler's first-run origin stamp
    jan10 = await box.run(add=[("m90", "Inbox", 0)])
    jan15 = await box.run(delete=["m03"])
    feb1 = await box.run(change=["m04"])
    assert [await _stamp(db, s) for s in (jan1, jan10, jan15, feb1)] == [1, 1, 1, 1]

    for sid, has_m03 in ((jan1, True), (jan10, True), (jan15, False), (feb1, False)):
        v = await _views(api, restore, db, sid)
        for surface in (v.browse, v.search, v.restore, v.export):
            assert ("m03" in surface) is has_m03, (sid, surface)
        assert v.browse == v.restore == v.export, sid          # restore item set == browse item set
        assert v.browse_total == v.folders == v.badge == len(v.browse), sid
        assert v.count == len(v.restore_all) and v.restore_all == v.export_all, sid
    assert "m90" not in (await _views(api, restore, db, jan1)).browse


async def test_pointer_restore_point_inherits_the_stamp_and_reads_its_root(db, carry, monkeypatch, api, restore):
    box = _mailbox(db, carry, monkeypatch, await db.resource(), overlay=False)
    first = await box.run(add=[("m1", "Inbox", 0), ("m2", "Inbox", 0)])
    await _stamp_origin(db, first)
    deleted = await box.run(delete=["m2"])
    unchanged = await box.run()
    assert (await box.shape(unchanged))[1] == deleted            # a pointer at the prior full snapshot
    assert await _stamp(db, unchanged) == 1
    assert (await _views(api, restore, db, unchanged)).browse == {"m1"}


# ── Legacy history: no stamp, today's union, byte for byte ──────────────────────────────────────

async def test_legacy_unstamped_mailbox_keeps_todays_union(db, carry, monkeypatch, api, restore):
    box = _mailbox(db, carry, monkeypatch, await db.resource(), overlay=False)
    await box.run(add=[("m1", "Inbox", 1), ("m2", "Inbox", 0)])
    await box.run(delete=["m2"])
    last = box.snapshots[-1]
    assert await _stamp(db, last) is None
    v = await _views(api, restore, db, last)
    assert v.browse == v.restore == {"m1", "m2"}                  # the union still resurrects m2 (today)


# ── Writer sites: first run, inherit, PARTIAL, invalid priors ────────────────────────────────────

async def test_stamp_origin_first_run_complete_and_incomplete(db):
    from shared.snapshot_reuse import stamp_origin
    rid = await db.resource()
    first, _ = await db.snapshot(rid)
    second, _ = await db.snapshot(rid)
    third, _ = await db.snapshot(rid)
    async with db.factory.begin() as session:
        await stamp_origin(session, first, complete=False)      # a first run always equals the union
        await stamp_origin(session, second, complete=True)      # a complete enumeration
        await stamp_origin(session, third, complete=False)      # neither: no stamp
    assert [await _stamp(db, s) for s in (first, second, third)] == [1, 2, None]


async def test_a_failed_or_pending_deletion_earlier_run_does_not_block_a_first_run_stamp(db):
    from shared.snapshot_reuse import stamp_origin
    rid = await db.resource()
    await db.snapshot(rid, models.SnapshotStatus.FAILED)
    await db.snapshot(rid, models.SnapshotStatus.PENDING_DELETION)
    first, _ = await db.snapshot(rid)
    async with db.factory.begin() as session:
        await stamp_origin(session, first, complete=False)
    assert await _stamp(db, first) == 1


@pytest.mark.parametrize("prior_state, inherits", [
    (dict(status=models.SnapshotStatus.COMPLETED, inventory_stamp=1), True),
    (dict(status=models.SnapshotStatus.PARTIAL, inventory_stamp=1), True),     # a PARTIAL run keeps stamping
    (dict(status=models.SnapshotStatus.COMPLETED, inventory_stamp=2), True),
    (dict(status=models.SnapshotStatus.PARTIAL, inventory_stamp=2), False),    # complete claim, late failure
    (dict(status=models.SnapshotStatus.COMPLETED, inventory_stamp=None), False),
    (dict(status=models.SnapshotStatus.FAILED, inventory_stamp=1), False),
    (dict(status=models.SnapshotStatus.COMPLETED, inventory_stamp=1, extra_data={"mail_carry_forward_failed": True}), False),
    (dict(status=models.SnapshotStatus.COMPLETED, inventory_stamp=1, extra_data={"copy_required_failed": True}), False),
    (dict(status=models.SnapshotStatus.COMPLETED, inventory_stamp=1, extra_data={"mail_delta_only": True}), False),
    (dict(status=models.SnapshotStatus.COMPLETED, inventory_stamp=1, extra_data={"cancelled_at": "x"}), False),
    (dict(status=models.SnapshotStatus.COMPLETED, inventory_stamp=1, extra_data={"mail_secondary_gap": True}), True),
])
async def test_stamp_from_prior_only_inherits_from_a_valid_prior(db, prior_state, inherits):
    from shared.snapshot_reuse import stamp_from_prior
    rid = await db.resource()
    prior_state = dict(prior_state)
    extra = prior_state.pop("extra_data", {})
    prior, _ = await db.snapshot(rid, **prior_state)
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshots SET extra_data = CAST(:e AS json) WHERE id = :s"),
                              {"e": __import__("json").dumps(extra), "s": prior})
    target, _ = await db.snapshot(rid)
    async with db.factory.begin() as session:
        await stamp_from_prior(session, target, prior)
    assert (await _stamp(db, target) == 1) is inherits


async def test_partial_carry_run_keeps_the_chain_stamped(db, carry, monkeypatch, api, restore):
    box = _mailbox(db, carry, monkeypatch, await db.resource(), overlay=False)
    first = await box.run(add=[("m1", "Inbox", 0), ("m2", "Inbox", 0)])
    await _stamp_origin(db, first)
    degraded = await box.run(add=[("m3", "Inbox", 0)], status=models.SnapshotStatus.PARTIAL)
    after = await box.run(delete=["m1"])
    assert [await _stamp(db, s) for s in (degraded, after)] == [1, 1]
    assert (await _views(api, restore, db, after)).browse == {"m2", "m3"}


async def test_restore_point_falls_through_invalid_points_to_an_older_anchor_plus_tail(db):
    """A point that is not a valid anchor is read as an older anchor + the points after it (the tail),
    which equals the union restricted to that window."""
    from shared.snapshot_reuse import restore_point
    rid = await db.resource()
    a, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED, inventory_stamp=1)
    b, _ = await db.snapshot(rid, models.SnapshotStatus.PARTIAL, inventory_stamp=2)       # not an anchor
    c, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED, inventory_stamp=1)
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshots SET extra_data = CAST('{\"mail_secondary_gap\": true}' AS json) "
                                   "WHERE id = :s"), {"s": c})
    d, _ = await db.snapshot(rid, models.SnapshotStatus.FAILED)
    e, _ = await db.snapshot(rid)                                                        # IN_PROGRESS
    async with db.factory() as session:
        at_b = await restore_point(session, b, ["EMAIL"])
        at_e = await restore_point(session, e, ["EMAIL"])
        at_a = await restore_point(session, a, ["EMAIL"])
        none = await restore_point(session, a, ["CALENDAR_EVENT"])
    assert (at_a.anchor, at_a.tail) == (a, ())
    assert (at_b.anchor, set(at_b.tail)) == (a, {b})
    assert (at_e.anchor, set(at_e.tail)) == (a, {b, c, e})          # FAILED d never contributes
    assert none is None                                              # no family type asked: today's union


# ── Mixed families: a tier-1 mailbox keeps CALENDAR_EVENT deltas on its mail snapshots ───────────

async def test_mixed_email_and_calendar_mailbox_restores_both(db, api, restore):
    rid = await db.resource(models.ResourceType.ROOM_MAILBOX)
    one, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED, inventory_stamp=1)
    for mid in ("m1", "m2"):
        await db.item(one, mid)
    await db.item(one, "ev1", "CALENDAR_EVENT", folder="Calendar")
    two, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED, inventory_stamp=1)
    await db.item(two, "m1")                                   # m2 deleted at the source
    await db.item(two, "ev2", "CALENDAR_EVENT", folder="Calendar")   # calendar is delta-only
    v = await _views(api, restore, db, two)
    assert v.restore_all == [("CALENDAR_EVENT", "ev1"), ("CALENDAR_EVENT", "ev2"), ("EMAIL", "m1")]
    assert v.browse == {"m1"} and v.export_all == v.restore_all and v.count == 3
    async with db.factory() as session:
        cal, total = await api._paged_latest_items(session, [two, one], ["CALENDAR_EVENT"], page=1, size=50)
    assert total == 2 and {c.external_id for c in cal} == {"ev1", "ev2"}


# ── Rows read are flat in history for a stamped mailbox ─────────────────────────────────────────

async def _seed_history(db, kind, item_type, points, *, base_rows=50, rebase_every=50, metadata="{}"):
    """``points`` stamped restore points: a full base every ``rebase_every`` points, overlays on it owning
    two re-captured rows each. Inventory stays ``base_rows`` items however long the history."""
    rid = await db.resource(kind)
    async with db.factory.begin() as session:
        # Flushed commit: under synchronous_commit=off VACUUM may not hint/all-visible rows whose commit
        # WAL is unflushed, so index-only probes would count heap fetches depending on walwriter timing.
        await session.execute(text("SET LOCAL synchronous_commit = on"))
        job = uuid4()
        session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=db.tenant, resource_id=rid,
                               status=models.JobStatus.COMPLETED))
        await session.flush()
        t0, base, ids = datetime(2020, 1, 1), None, []
        for n in range(points):
            sid = uuid4()
            is_base = n % rebase_every == 0
            base = sid if is_base else base
            session.add(models.Snapshot(id=sid, resource_id=rid, job_id=job, backend_id=db.backend,
                                        status=models.SnapshotStatus.COMPLETED, inventory_stamp=1,
                                        created_at=t0 + timedelta(hours=n), started_at=t0 + timedelta(hours=n),
                                        overlay_base_id=None if is_base else base, extra_data={}))
            ids.append((sid, is_base, n))
        await session.flush()
        for sid, is_base, n in ids:
            await session.execute(text(
                "INSERT INTO snapshot_items (id, snapshot_id, tenant_id, backend_id, item_type, external_id, name, "
                "folder_path, content_size, metadata, created_at) "
                "SELECT gen_random_uuid(), :s, :t, :b, :ty, 'x' || g, 'x' || g, 'Inbox', 10, CAST(:m AS json), :at "
                "FROM generate_series(CAST(:lo AS int), CAST(:hi AS int)) g"),
                {"s": sid, "t": db.tenant, "b": db.backend, "ty": item_type, "m": metadata,
                 "at": t0 + timedelta(hours=n), "lo": 0 if is_base else n % base_rows,
                 "hi": base_rows - 1 if is_base else n % base_rows + 1})
    return rid, ids[-1][0]


async def _rows_read(session):
    row = (await session.execute(text(
        "SELECT COALESCE(sum(seq_tup_read + COALESCE(idx_tup_fetch, 0)) FILTER (WHERE relname = 'snapshot_items'), 0), "
        "COALESCE(sum(seq_tup_read + COALESCE(idx_tup_fetch, 0)) FILTER (WHERE relname = 'snapshots'), 0) "
        "FROM pg_stat_xact_user_tables"))).one()
    return int(row[0]), int(row[1])


async def _measure(db, call):
    async with db.factory() as session:
        await session.execute(text("SELECT 1"))
        before = await _rows_read(session)
        await call(session)
        after = await _rows_read(session)
        await session.rollback()
    return after[0] - before[0], after[1] - before[1]


async def _readers(api, restore, db, sid, archive_sid):
    async def stream(session):
        @asynccontextmanager
        async def factory():
            yield session
        return [i async for b in restore.stream_snapshot_items_by_group(factory, [str(sid)], []) for i in b]

    return {
        "list": lambda s: api.list_snapshot_emails(str(sid), page=1, size=50, folder=None, search=None, source=None,
                                                   category=None, bodies="none", db=s),
        "search": lambda s: api.list_snapshot_emails(str(sid), page=1, size=50, folder=None, search="x1",
                                                     source=None, category=None, bodies="none", db=s),
        "folders": lambda s: api.get_snapshot_folders(snapshot_id=str(sid), item_type="EMAIL", category=None,
                                                      page=1, size=50, db=s),
        "badge": lambda s: _badge(api, s, sid),
        "archive items": lambda s: api._serve_archive_items(s, str(archive_sid), 1, 50, None, None, "mail"),
        "archive folders": lambda s: api._serve_archive_folders(s, str(archive_sid), "mail"),
        "restore fetch": lambda s: restore.fetch_snapshot_items(s, [str(sid)], []),
        "restore count": lambda s: restore.count_snapshot_items(s, [str(sid)], []),
        "restore stream": stream,
    }


async def _badge(api, session, sid):
    snap = await session.get(models.Snapshot, sid)
    return await api._content_snapshot_totals(session, SimpleNamespace(id=snap.resource_id), snap, ["EMAIL"])


async def test_rows_read_stay_flat_in_history_for_a_stamped_mailbox(db, api, restore, monkeypatch):
    import asyncio
    monkeypatch.setattr(api, "_COUNT_CONCURRENCY", asyncio.Semaphore(0))   # COUNT on the request session
    measured = {}
    for points in (100, 2000):
        _, mail = await _seed_history(db, models.ResourceType.USER_MAIL, "EMAIL", points)
        _, archive = await _seed_history(db, models.ResourceType.USER_ARCHIVE, "ARCHIVE_ITEM", points,
                                         metadata='{"mapi_type": "IPM.Note"}')
        async with db.factory.kw["bind"].connect() as conn:   # index-only probes need a set visibility map
            conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await conn.execute(text("VACUUM ANALYZE snapshot_items"))
            await conn.execute(text("VACUUM ANALYZE snapshots"))
        readers = await _readers(api, restore, db, mail, archive)
        measured[points] = {name: await _measure(db, call) for name, call in readers.items()}
    print("rows read (snapshot_items, snapshots) at 100 vs 2000 points:",
          {name: (measured[100][name], measured[2000][name]) for name in measured[100]})
    for name in measured[100]:
        (items_small, snaps_small), (items_big, snaps_big) = measured[100][name], measured[2000][name]
        assert items_big <= 1.1 * items_small + 50, (name, measured[100][name], measured[2000][name])
        if not name.startswith("restore"):     # typed reads never list the history
            assert snaps_big <= 1.1 * snaps_small + 50, (name, measured[100][name], measured[2000][name])


# ── Phase 1: archive browse in SQL, newest version wins, paged ──────────────────────────────────

async def test_archive_item_is_categorised_by_its_newest_version_and_pages_cover_everything(db, api):
    rid = await db.resource(models.ResourceType.USER_ARCHIVE)
    one, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED)
    for n in range(7):
        await db.item(one, f"a{n}", "ARCHIVE_ITEM", folder=("Archive/Inbox", "Archive/Old")[n % 2],
                      metadata={"mapi_type": "IPM.Note", "received": f"2026-01-0{n + 1}T00:00:00Z"})
    await db.item(one, "flip", "ARCHIVE_ITEM", folder="Archive/Inbox", metadata={"mapi_type": "IPM.Note"})
    two, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED)
    await db.item(two, "flip", "ARCHIVE_ITEM", folder="Archive/Contacts", metadata={"mapi_type": "IPM.Contact"})
    async with db.factory() as session:
        mail_ids, page = [], 1
        while True:
            body = await api._serve_archive_items(session, str(two), page, 3, None, None, "mail")
            mail_ids += [r["externalId"] for r in body["content"]]
            if page >= body["totalPages"]:
                break
            page += 1
        contacts = await api._serve_archive_items(session, str(two), 1, 50, None, None, "contacts")
        mail_folders = await api._serve_archive_folders(session, str(two), "mail")
        contact_folders = await api._serve_archive_folders(session, str(two), "contacts")
    assert sorted(mail_ids) == [f"a{n}" for n in range(7)] and len(set(mail_ids)) == 7
    assert [r["externalId"] for r in contacts["content"]] == ["flip"]
    assert [r["folderPath"] for r in contacts["content"]] == ["Archive/Contacts"]
    assert sum(f["count"] for f in mail_folders["content"]) == body["totalElements"] == 7
    assert contact_folders["content"] == [{"path": "Archive/Contacts", "count": 1}]


# ── Phase 2b: nightly re-baseline of legacy mailboxes (default 20 a night) ─────────────────────────────

async def test_rebaseline_queues_only_eligible_unstamped_mailboxes_with_cursors_and_stops_after_two(db):
    from shared.mail_rebaseline import queue_rebaseline, rebaseline_hour_utc, rebaseline_per_night
    assert rebaseline_per_night({}) == 20                                  # on by default (owner 2026-12-04)
    assert rebaseline_per_night({"MAIL_REBASELINE_PER_NIGHT": "0"}) == 0   # 0 still turns it off
    assert rebaseline_hour_utc({"MAIL_REBASELINE_HOUR_UTC": "2am"}) == 2   # a bad value never stops the scheduler
    assert rebaseline_hour_utc({"MAIL_REBASELINE_HOUR_UTC": "4"}) == 4
    on, off, no_mail = uuid4(), uuid4(), uuid4()
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE tenants SET status = 'ACTIVE' WHERE id = :t"), {"t": db.tenant})
        session.add(models.SlaPolicy(id=on, tenant_id=db.tenant, name=uuid4().hex, enabled=True))
        session.add(models.SlaPolicy(id=off, tenant_id=db.tenant, name=uuid4().hex, enabled=False))
        session.add(models.SlaPolicy(id=no_mail, tenant_id=db.tenant, name=uuid4().hex, enabled=True,
                                     backup_exchange=False))
    boxes = {}
    for name, kind, policy, meta in (
            ("legacy", models.ResourceType.USER_MAIL, on, {"mail_delta_tokens_by_folder": {"f3": "t"}}),
            ("stamped", models.ResourceType.USER_MAIL, on, {}),
            ("shared", models.ResourceType.SHARED_MAILBOX, on, {}),
            ("no_cursor", models.ResourceType.USER_MAIL, on, {}),
            ("unprotected", models.ResourceType.USER_MAIL, None, {}),
            ("policy_off", models.ResourceType.USER_MAIL, off, {}),
            ("mail_off", models.ResourceType.USER_MAIL, no_mail, {}),
            ("unlicensed", models.ResourceType.USER_MAIL, on, {"license_missing": True}),
            ("gave_up", models.ResourceType.USER_MAIL, on, {"mail_rebaseline_attempts": 2})):
        rid = boxes[name] = await db.resource(kind)
        await db.snapshot(rid, models.SnapshotStatus.COMPLETED, inventory_stamp=1 if name == "stamped" else None)
        async with db.factory.begin() as session:
            await session.execute(text("UPDATE resources SET sla_policy_id = :p, status = 'ACTIVE', "
                                       "metadata = CAST(:m AS json) WHERE id = :r"),
                                  {"p": policy, "m": __import__("json").dumps(meta), "r": rid})
            for folder in (() if name == "no_cursor" else ("f1", "f2")):
                session.add(models.MailFolderDelta(resource_id=rid, folder_id=folder, delta_token="t"))
    async with db.factory.begin() as session:
        assert await queue_rebaseline(session, limit=0) == []
        queued = await queue_rebaseline(session, limit=10)
    assert set(queued) == {boxes["legacy"], boxes["shared"]}
    async with db.factory() as session:
        meta = {r.id: r.metadata for r in (await session.execute(text(
            "SELECT id, metadata::jsonb AS metadata FROM resources WHERE id = ANY(:ids)"),
            {"ids": [boxes["legacy"], boxes["shared"]]})).all()}
    assert sorted(meta[boxes["legacy"]]["mail_pending_evictions"]) == ["f1", "f2", "f3"]
    assert meta[boxes["legacy"]]["mail_rebaseline_attempts"] == 1
    assert "mail_pending_evictions" not in meta[boxes["shared"]] and meta[boxes["shared"]]["mail_rebaseline_at"]
    async with db.factory.begin() as session:
        assert await queue_rebaseline(session, limit=10) == []          # not again inside the retry window
        # Later: the evictions drained, the retry window passed, still unstamped -> one more try, then never.
        await session.execute(text(
            "UPDATE resources SET metadata = (metadata::jsonb - 'mail_pending_evictions' "
            "|| '{\"mail_rebaseline_at\": \"2000-01-01T00:00:00\"}'::jsonb)::json WHERE id = ANY(:ids)"),
            {"ids": list(queued)})
        assert set(await queue_rebaseline(session, limit=10)) == {boxes["legacy"], boxes["shared"]}
        await session.execute(text(
            "UPDATE resources SET metadata = (metadata::jsonb - 'mail_pending_evictions' "
            "|| '{\"mail_rebaseline_at\": \"2000-01-01T00:00:00\"}'::jsonb)::json WHERE id = ANY(:ids)"),
            {"ids": list(queued)})
        assert await queue_rebaseline(session, limit=10) == []


# ── Where a complete enumeration really finishes (worker origin sites) ──────────────────────────

def test_single_shard_origin_is_complete_only_without_cursors_gaps_or_fallback():
    complete = _worker_module().mail_origin_complete
    ok = dict(planned_fids=["f1", "f2"], folders_missing=set(), existing_tokens={}, streaming=True)
    assert complete(**ok)
    assert not complete(**{**ok, "folders_missing": {"f2"}})            # a folder failed: not complete
    assert not complete(**{**ok, "existing_tokens": {"f1": "t"}})        # resumed a cursor: carry era
    assert not complete(**{**ok, "planned_fids": [None]})                # all-folders fallback
    assert not complete(**{**ok, "streaming": False})


def test_partitioned_origin_needs_every_shard_folder_drained():
    complete = _worker_module().partitioned_origin_complete
    assert complete([["a", "b"], ["c"]], {"a", "b", "c"})
    assert not complete([["a", "b"], ["c"]], {"a", "c"})
    assert not complete([[None]], {"__all__"})


def test_tier1_secondary_gap_flags_only_archive_or_recoverable_losses():
    gap = _worker_module().tier1_secondary_gap
    tree = {"p1": "Inbox"}
    assert not gap(["p1", "__carry_forward__"], tree)                    # primary losses are carried/cursored
    assert gap(["__archive_tree__"], tree)
    assert gap(["__recoverable_folder__:x"], tree)
    assert gap(["archive-folder-id"], tree)                              # a secondary folder's persist failed



# ── Review fixes ────────────────────────────────────────────────────────────────────────────────

async def test_multi_snapshot_export_reads_each_restore_point(db, carry, monkeypatch, api, restore):
    """A PST export of two mailboxes' restore points streams each point as browse shows it."""
    points = []
    for _ in range(2):
        box = _mailbox(db, carry, monkeypatch, await db.resource(), overlay=False)
        first = await box.run(add=[("m1", "Inbox", 1), ("m2", "Inbox", 0)])
        await _stamp_origin(db, first)
        points.append(await box.run(delete=["m2"]))
    streamed = [i async for b in restore.stream_snapshot_items_by_group(db.factory, [str(p) for p in points], [])
                for i in b]
    async with db.factory() as session:
        counted = await restore.count_snapshot_items(session, [str(p) for p in points], [])
        fetched = await restore.fetch_snapshot_items(session, [str(p) for p in points], [])
    for sid in points:
        browse = (await _views(api, restore, db, sid)).browse
        exported = {i.external_id for i in streamed if i.item_type == "EMAIL" and i.snapshot_id in (
            await _inventory_owners(db, sid))}
        assert browse == exported == {"m1"}
    assert counted == len(streamed) == len(fetched)
    assert not [i for i in streamed if i.external_id.startswith("m2")]



async def test_download_all_from_a_sibling_tab_exports_each_resource_point_once(db, api, restore):
    """PST "Download all" started from the Calendar tab adds the user's mailbox: it exports the mailbox
    exactly as its Recovery browse shows it (newest restore point, no FAILED run, each mail once), and
    every streamed row groups under its own resource (one PST per resource and type)."""
    import sys
    module = sys.modules[type(restore).__module__]
    parent = await db.resource(models.ResourceType.ENTRA_USER)
    mail = await db.resource()
    cal = await db.resource(models.ResourceType.USER_CALENDAR)
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE resources SET parent_resource_id = :p WHERE id IN (:m, :c)"),
                              {"p": parent, "m": mail, "c": cal})
    for _ in range(5):                                   # five stamped restore points of two mails
        newest, _ = await db.snapshot(mail, models.SnapshotStatus.COMPLETED, inventory_stamp=1)
        for m in ("m1", "m2"):
            await db.item(newest, m)
        await db.item(newest, "m1::1", "EMAIL_ATTACHMENT", parent="m1", metadata={"parent_item_id": "m1"})
    failed, _ = await db.snapshot(mail, models.SnapshotStatus.FAILED, inventory_stamp=1)
    await db.item(failed, "m3")
    older_cal, _ = await db.snapshot(cal, models.SnapshotStatus.COMPLETED)
    await db.item(older_cal, "e0", "CALENDAR_EVENT", folder="Calendar")
    picked, _ = await db.snapshot(cal, models.SnapshotStatus.COMPLETED)
    await db.item(picked, "e1", "CALENDAR_EVENT", folder="Calendar")

    async with db.factory() as session:
        snaps = [str(picked)] + await module._sibling_export_snapshots(
            session, picked, {"USER_MAIL", "USER_CALENDAR", "USER_CONTACTS"})
        to_resource = (await module._export_resource_labels(session, snaps))[1]

    async def stream(types):
        return [i async for b in restore.stream_snapshot_items_by_group(db.factory, snaps, [], item_types=types)
                for i in b]
    streamed = await stream({"EMAIL", "CALENDAR_EVENT"})
    attachments = await stream({"EMAIL_ATTACHMENT"})
    assert sorted(i.external_id for i in streamed if i.item_type == "EMAIL") == sorted(
        (await _views(api, restore, db, newest)).browse) == ["m1", "m2"]
    assert sorted(i.external_id for i in streamed if i.item_type == "CALENDAR_EVENT") == ["e0", "e1"]
    assert [i.external_id for i in attachments] == ["m1::1"]
    assert {(to_resource.get(str(i.snapshot_id)), i.item_type) for i in streamed} == {
        (str(mail), "EMAIL"), (str(cal), "CALENDAR_EVENT")}


async def _download_all_from_calendar_tab(db, restore, monkeypatch, fmt):
    """Run a "Download all" (Mail+Contacts+Calendar) job started from the Calendar tab through
    process_restore_message; returns the (item_type, external_id) rows the export handler got."""
    import asyncio
    import sys
    module = sys.modules[type(restore).__module__]
    parent = await db.resource(models.ResourceType.ENTRA_USER)
    mail = await db.resource()
    cal = await db.resource(models.ResourceType.USER_CALENDAR)
    contacts = await db.resource(models.ResourceType.USER_CONTACTS)
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE resources SET parent_resource_id = :p WHERE id IN (:m, :c, :k)"),
                              {"p": parent, "m": mail, "c": cal, "k": contacts})
    for _ in range(3):                                   # three stamped restore points of two mails
        point, _ = await db.snapshot(mail, models.SnapshotStatus.COMPLETED, inventory_stamp=1)
        for m in ("m1", "m2"):
            await db.item(point, m)
        await db.item(point, "m1::1", "EMAIL_ATTACHMENT", parent="m1", metadata={"parent_item_id": "m1"})
    failed, _ = await db.snapshot(mail, models.SnapshotStatus.FAILED, inventory_stamp=1)
    await db.item(failed, "m3")
    contact_point, _ = await db.snapshot(contacts, models.SnapshotStatus.COMPLETED)
    await db.item(contact_point, "c1", "USER_CONTACT", folder="Contacts")
    picked, _ = await db.snapshot(cal, models.SnapshotStatus.COMPLETED)
    await db.item(picked, "e1", "CALENDAR_EVENT", folder="Calendar")

    got = {}

    async def handler(session, items, message, spec):
        got["rows"] = sorted((i.item_type, i.external_id) for i in items)
        got["snapshot_ids"] = message["snapshotIds"]
        return {"exported_count": len(items), "failed_count": 0}

    async def noop(*a, **kw):
        return None

    monkeypatch.setattr(module, "async_session_factory", db.factory)
    for name in ("update_job_status", "log_audit_event"):
        monkeypatch.setattr(restore, name, noop, raising=False)
    monkeypatch.setattr(restore, "export_as_zip", handler, raising=False)
    restore.semaphore = asyncio.Semaphore(1)
    await restore.process_restore_message({
        "jobId": str(uuid4()), "restoreType": "EXPORT_ZIP", "snapshotIds": [str(picked)], "itemIds": [],
        "spec": {"exportFormat": fmt, "workloads": ["Mail", "Contacts", "Calendar"]}})
    return got


@pytest.mark.parametrize("fmt", ["MBOX", "EML"])
async def test_mbox_and_eml_download_all_from_a_sibling_tab_export_every_requested_workload(
        db, restore, monkeypatch, fmt):
    """MBOX/EML "Download all" from the Calendar tab exported only the calendar; like PST it must add the
    user's mailbox and contacts, each from its newest valid restore point, every item once."""
    got = await _download_all_from_calendar_tab(db, restore, monkeypatch, fmt)
    assert got["rows"] == [("CALENDAR_EVENT", "e1"), ("EMAIL", "m1"), ("EMAIL", "m2"),
                           ("EMAIL_ATTACHMENT", "m1::1"), ("USER_CONTACT", "c1")]
    assert len(got["snapshot_ids"]) == 3


@pytest.mark.parametrize("stamped", [True, False], ids=["restore-points", "legacy-union"])
async def test_two_listed_points_of_one_mailbox_export_it_once_from_the_newest(db, api, restore, stamped):
    """Export listing two points of the SAME mailbox streamed/fetched each point's whole read, so every
    mail came out twice. Each resource exports once, from its newest listed point (PST stream, ZIP /
    EML / MBOX fetch and the count all agree)."""
    mail = await db.resource()
    extra = {"inventory_stamp": 1} if stamped else {}
    older, _ = await db.snapshot(mail, models.SnapshotStatus.COMPLETED, **extra)
    for m in ("m1", "m2"):
        await db.item(older, m)
    newer, _ = await db.snapshot(mail, models.SnapshotStatus.COMPLETED, **extra)
    for m in ("m1", "m2", "m3"):
        await db.item(newer, m)
    picks = [str(older), str(newer)]
    streamed = [i async for b in restore.stream_snapshot_items_by_group(db.factory, picks, []) for i in b]
    async with db.factory() as session:
        fetched = await restore.fetch_snapshot_items(session, picks, [])
        counted = await restore.count_snapshot_items(session, picks, [])
    expected = sorted((await _views(api, restore, db, newer)).export)
    assert expected == ["m1", "m2", "m3"]
    assert sorted(i.external_id for i in streamed) == sorted(i.external_id for i in fetched) == expected
    assert {i.snapshot_id for i in streamed} == {newer}
    assert counted == 3


@pytest.mark.parametrize("folders", [[], ["Inbox"]], ids=["ids-only", "ids-and-folder"])
async def test_explicit_item_ids_across_two_points_of_one_mailbox_each_export_once(db, restore, folders):
    """Collapsing to the newest listed point must not drop explicitly picked items: an id whose row is
    only in the older point exports too, each id once; folder matches come from the newest point only."""
    mail = await db.resource()
    older, _ = await db.snapshot(mail, models.SnapshotStatus.COMPLETED, inventory_stamp=1)
    for m in ("m1", "m2"):
        await db.item(older, m)
    newer, _ = await db.snapshot(mail, models.SnapshotStatus.COMPLETED, inventory_stamp=1)
    for m in ("m2", "m3"):
        await db.item(newer, m)
    async with db.factory() as session:
        ids = {(sid, ext): str(rid) for rid, sid, ext in (await session.execute(
            text("SELECT id, snapshot_id, external_id FROM snapshot_items"))).all()}
    item_ids = [ids[(older, "m1")], ids[(newer, "m3")]]
    picks = [str(older), str(newer)]
    # An excluded id that matches nothing forces the snapshot resolution path in fetch.
    excluded = [str(uuid4())]
    streamed = [i async for b in restore.stream_snapshot_items_by_group(
        db.factory, picks, item_ids, folder_paths=folders, excluded_item_ids=excluded) for i in b]
    async with db.factory() as session:
        fetched = await restore.fetch_snapshot_items(session, picks, item_ids, folder_paths=folders,
                                                     excluded_item_ids=excluded)
        counted = await restore.count_snapshot_items(session, picks, item_ids, folder_paths=folders,
                                                     excluded_item_ids=excluded)
    expected = ["m1", "m2", "m3"] if folders else ["m1", "m3"]
    assert sorted(i.external_id for i in streamed) == sorted(i.external_id for i in fetched) == expected
    assert counted == len(expected)


async def test_pst_download_all_from_an_empty_tab_counts_the_siblings(db, restore, monkeypatch):
    """PST "Download all" from an empty Calendar tab failed 'No snapshot items' although the user's
    mailbox had mail: the empty check ran before sibling expansion. It fails only when all are empty."""
    import asyncio
    import sys
    module = sys.modules[type(restore).__module__]
    parent = await db.resource(models.ResourceType.ENTRA_USER)
    mail = await db.resource()
    cal = await db.resource(models.ResourceType.USER_CALENDAR)
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE resources SET parent_resource_id = :p WHERE id IN (:m, :c)"),
                              {"p": parent, "m": mail, "c": cal})
    picked, _ = await db.snapshot(cal, models.SnapshotStatus.COMPLETED)
    got, failures = {}, []

    async def handler(session, items, message, spec):
        got["snapshot_ids"] = message["snapshotIds"]
        return {"exported_count": 1, "failed_count": 0}

    async def noop(*a, **kw):
        return None

    async def failure(session, job_id, exc, **kw):
        failures.append(str(exc))

    monkeypatch.setattr(module, "async_session_factory", db.factory)
    for name in ("update_job_status", "log_audit_event"):
        monkeypatch.setattr(restore, name, noop, raising=False)
    monkeypatch.setattr(restore, "handle_restore_failure", failure, raising=False)
    monkeypatch.setattr(restore, "export_as_pst", handler, raising=False)
    restore.semaphore = asyncio.Semaphore(1)

    def run():
        return restore.process_restore_message({
            "jobId": str(uuid4()), "restoreType": "EXPORT_PST", "snapshotIds": [str(picked)], "itemIds": [],
            "spec": {"exportFormat": "PST", "pstIncludeTypes": ["EMAIL", "CALENDAR_EVENT", "USER_CONTACT"],
                     "workloads": ["Mail", "Contacts", "Calendar"]}})

    with pytest.raises(ValueError, match="No snapshot items"):
        await run()                                      # tab and every sibling empty
    point, _ = await db.snapshot(mail, models.SnapshotStatus.COMPLETED)
    await db.item(point, "m1")
    await run()
    assert got["snapshot_ids"] == [str(picked), str(point)]
    assert len(failures) == 1


async def _inventory_owners(db, sid):
    """Snapshot ids whose rows make up ``sid``'s inventory (itself, its base or pointer root)."""
    async with db.factory() as session:
        return set((await session.execute(text(
            "SELECT DISTINCT snapshot_id FROM snapshot_items_effective(:s)"), {"s": sid})).scalars().all())


async def test_inherit_skips_a_delta_only_point_between_prior_and_target(db):
    from shared.snapshot_reuse import stamp_from_prior
    rid = await db.resource()
    prior, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED, inventory_stamp=1)
    between, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED)
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshots SET extra_data = CAST('{\"mail_delta_only\": true}' AS json) "
                                   "WHERE id = :s"), {"s": between})
    target, _ = await db.snapshot(rid)
    async with db.factory.begin() as session:
        await stamp_from_prior(session, target, prior)
    assert await _stamp(db, target) is None


@pytest.mark.parametrize("gap", [False, True], ids=["clean", "secondary-gap"])
async def test_deferred_mail_carry_stamps_on_resume_and_a_persisted_gap_is_never_an_anchor(store, monkeypatch, gap):
    """begin_resume inherits the pinned prior's stamp. A tier-1 secondary-tier gap persisted in the row
    (not only in the worker's memory) survives the seal and resume, so that point is never read alone."""
    import importlib
    from sqlalchemy import update
    from shared.snapshot_reuse import restore_point
    module = importlib.import_module("shared.copy_workflow")
    monkeypatch.setattr(module, "_COPY_GUARDS_ACTIVE", False)
    monkeypatch.setenv("COPY_WORK_ENABLED", "true")
    monkeypatch.setattr(module, "async_session_factory", store.factory)
    scope = await store.new_scope()
    async with store.factory.begin() as session:
        target = await session.get(models.Snapshot, scope.snapshot_id)
        prior = uuid4()
        session.add(models.Snapshot(id=prior, resource_id=target.resource_id, job_id=target.job_id,
                                    backend_id=target.backend_id, status=models.SnapshotStatus.COMPLETED,
                                    inventory_stamp=1, extra_data={},
                                    created_at=target.created_at - timedelta(hours=1)))
    if gap:   # what the tier-1 handler now writes next to its in-memory flag
        async with store.factory.begin() as session:
            await session.execute(text("UPDATE snapshots SET extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) "
                                       "|| '{\"mail_secondary_gap\": true}'::jsonb)::json WHERE id = :s"),
                                  {"s": scope.snapshot_id})
    with module.copy_collection(scope.snapshot_id):
        delegated = await module.defer_current_copy("MAIL_CARRY", {
            "target_snapshot_id": str(scope.snapshot_id), "resource_id": str(scope.resource_id),
            "prior_snapshot_id": str(prior)})
        await module.seal_current_copy({"resume_kind": "user_content", "result": {"item_count": 0}})
    async with store.factory.begin() as session:
        await session.execute(update(models.CopyWorkTask).where(models.CopyWorkTask.id == delegated.task_id)
                              .values(state="COMPLETED"))
    assert await module.begin_resume(store.factory, delegated.workflow_id, uuid4()) is not None
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == scope.snapshot_id)
                              .values(status=models.SnapshotStatus.COMPLETED))
    async with store.factory() as session:
        stamp = await session.scalar(text("SELECT inventory_stamp FROM snapshots WHERE id = :s"),
                                     {"s": scope.snapshot_id})
        point = await restore_point(session, scope.snapshot_id, ["EMAIL"])
    assert stamp == 1
    assert point.anchor == (prior if gap else scope.snapshot_id)


@pytest.mark.parametrize("drained, stamp", [(["f1", "f2", "f3"], 2), (["f1", "f3"], None)])
async def test_partitioned_all_bootstrapped_finalizer_stamps_only_a_complete_run(db, carry, drained, stamp):
    worker = _worker_module()
    rid = await db.resource()
    await db.snapshot(rid, models.SnapshotStatus.COMPLETED)          # not the first run
    sid, job = await db.snapshot(rid)
    async with db.factory.begin() as session:
        for idx, (fids, keys) in enumerate(((["f1", "f2"], [k for k in drained if k != "f3"]),
                                            (["f3"], [k for k in drained if k == "f3"]))):
            session.add(models.SnapshotPartition(
                snapshot_id=sid, tenant_id=db.tenant, resource_id=rid, job_id=job, partition_type="MAIL_FOLDERS",
                partition_index=idx, payload={"folder_ids": fids, "carry_forward": {
                    "resumed_any": False, "drained_keys": keys, "excluded_paths": [], "tombstoned_ids": []}}))

    async def nothing(*args, **kwargs):
        return None
    fake = SimpleNamespace(worker_id="test", _patch_snapshot_extra_data=nothing, _count_and_compact_mailbox=nothing,
                           _rewind_if_superseded_by_newer_prior=nothing,
                           _rewind_failed_partitioned_user_mail=nothing)
    assert await worker.BackupWorker._carry_forward_partitioned_user_mail_inner(fake, sid) == 0
    assert await _stamp(db, sid) == stamp


@pytest.mark.parametrize("start", ["mail", "calendar", "contacts"])
@pytest.mark.parametrize("kind_of_box", [models.ResourceType.SHARED_MAILBOX, models.ResourceType.ROOM_MAILBOX])
async def test_shared_mailbox_download_all_uses_same_account_as_recovery(db, api, restore, start, kind_of_box):
    import sys
    module = sys.modules[type(restore).__module__]
    types = models.ResourceType
    box = await db.resource(kind_of_box)
    account = await db.resource(types.ENTRA_USER)
    calendar = await db.resource(types.USER_CALENDAR)
    contacts = await db.resource(types.USER_CONTACTS)
    stale = await db.resource(types.USER_MAIL)
    unrelated = await db.resource(types.USER_CALENDAR)
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE resources SET external_id='shared' WHERE id IN (:b,:a)"),
                              {"b": box, "a": account})
        await session.execute(text("UPDATE resources SET parent_resource_id=:a WHERE id IN (:c,:k,:m)"),
                              {"a": account, "c": calendar, "k": contacts, "m": stale})
        other = uuid4()
        session.add(models.Tenant(id=other, org_id=(await session.get(models.Tenant, db.tenant)).org_id,
                                  display_name="Other synthetic tenant"))
        await session.flush()
        # A cross-tenant link must never be followed even if a stale parent FK points at our account.
        await session.execute(text("UPDATE resources SET tenant_id=:t, parent_resource_id=:a WHERE id=:id"),
                              {"t": other, "a": account, "id": unrelated})
    points = {}
    for key, rid, kind in [("mail", box, "EMAIL"), ("calendar", calendar, "CALENDAR_EVENT"),
                           ("contacts", contacts, "USER_CONTACT"), ("duplicate", stale, "EMAIL"),
                           ("foreign", unrelated, "CALENDAR_EVENT")]:
        sid, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED, item_count=1)
        await db.item(sid, key, kind)
        points[key] = sid
    for status in (models.SnapshotStatus.IN_PROGRESS, models.SnapshotStatus.SKIPPED):
        await db.snapshot(box, status)
    async with db.factory() as session:
        ids = await module._with_sibling_export_snapshots(session, [points[start]],
                                                        {"EMAIL", "CALENDAR_EVENT", "USER_CONTACT"})
        assert len(ids) == 3
        assert set(ids) == {str(points[k]) for k in ("mail", "calendar", "contacts")}
        body = await api.get_content_snapshots(resource_id=str(box), db=session)
        assert body["byContent"]["calendar"]["childResourceId"] == str(calendar)
        assert body["byContent"]["contacts"]["childResourceId"] == str(contacts)
    rows = [i.external_id async for batch in restore.stream_snapshot_items_by_group(
        db.factory, ids, [], item_types={"EMAIL", "CALENDAR_EVENT", "USER_CONTACT"}) for i in batch]
    assert sorted(rows) == ["calendar", "contacts", "mail"]

    if start != "mail":
        async with db.factory.begin() as session:
            point = await session.get(models.Snapshot, points["mail"])
            point.extra_data = {"skipped_concurrent": True}
            ids = await module._with_sibling_export_snapshots(
                session, [points[start]], {"EMAIL", "CALENDAR_EVENT", "USER_CONTACT"})
            assert set(ids) == {str(points[k]) for k in ("duplicate", "calendar", "contacts")}
