"""SharePoint sites and file versions: a lookup in a backup reads one row, not the whole backup.

Postgres has no statistics of the backup being written, and often none of the last one. Given such an id as a value it
takes the backup for one row, and reads or compares all of its rows for each row it looks up: a site of 300,000 rows did
not get through the carry of one list in 45 s. The tests count the rows the plans handle, not the time."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import random
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from shared import models
from shared.database import Base

pytestmark = pytest.mark.integration
SITE = "site-1"


def _worker_module():
    if "bw_lookups" not in sys.modules:
        spec = importlib.util.spec_from_file_location("bw_lookups", Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py")
        sys.modules["bw_lookups"] = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(sys.modules["bw_lookups"])
    return sys.modules["bw_lookups"]


def _handled(node):
    """Rows this plan node and all below it returned or threw away."""
    rows = sum(node.get(k, 0) for k in ("Actual Rows", "Rows Removed by Filter", "Rows Removed by Join Filter"))
    return rows * node.get("Actual Loops", 0) + sum(map(_handled, node.get("Plans", ())))


@pytest.fixture
async def db(monkeypatch):
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires explicitly configured disposable PostgreSQL")
    schema, plans, bits = "lookups_" + uuid4().hex, [], random.Random(3)

    def new_id():   # the same ids each time: their order in the indexes decides close calls of the planner
        return UUID(int=bits.getrandbits(128), version=4)
    # Postgres sends the plan of each statement as a log message. The little work memory stands for a large backup.
    engine = create_async_engine(url, connect_args={"statement_cache_size": 0, "server_settings": {
        "search_path": schema, "work_mem": "64kB", "client_min_messages": "log", "session_preload_libraries": "auto_explain",
        "auto_explain.log_min_duration": "0", "auto_explain.log_analyze": "on", "auto_explain.log_format": "json"}})

    @event.listens_for(engine.sync_engine, "connect")
    def listen(connection, _):
        connection.driver_connection.add_log_listener(lambda _, m: "plan:" in m.message and plans.append(m.message.split("plan:", 1)[1]))
    async with engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        await conn.run_sync(Base.metadata.create_all)
        for ddl in ("CREATE UNIQUE INDEX IF NOT EXISTS uq_snapshot_items_snap_ext_type ON snapshot_items(snapshot_id, external_id, item_type)",
                    "ALTER TABLE snapshot_items SET (autovacuum_enabled = false)"):   # statistics only where a test says so
            await conn.execute(text(ddl))
    factory = async_sessionmaker(engine, expire_on_commit=False)
    tenant, resource, backend, clock = new_id(), new_id(), new_id(), [datetime(2026, 12, 1)]
    async with factory.begin() as s:
        org = models.Organization(name="Synthetic", slug=uuid4().hex)
        s.add(org)
        await s.flush()
        s.add(models.Tenant(id=tenant, org_id=org.id, display_name="Synthetic"))
        s.add(models.StorageBackend(id=backend, kind="azure", name=uuid4().hex, endpoint="https://storage.invalid", config={}, secret_ref="synthetic"))
        await s.flush()
        s.add(models.Resource(id=resource, tenant_id=tenant, type=models.ResourceType.SHAREPOINT_SITE, external_id=SITE, display_name="Site"))

    async def snapshot(status="IN_PROGRESS", base=None):
        sid, job = new_id(), new_id()
        clock[0] += timedelta(hours=8)
        async with factory.begin() as s:
            s.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=tenant, resource_id=resource, status=models.JobStatus.RUNNING))
            await s.flush()
            s.add(models.Snapshot(id=sid, resource_id=resource, job_id=job, backend_id=backend, status=models.SnapshotStatus[status],
                                  created_at=clock[0], overlay_base_id=base, extra_data={}, item_count=1))
        return sid

    async def write(sid, rows):
        """rows: (item type, id, parent, metadata, name)"""
        async with factory.begin() as s:
            await s.execute(models.SnapshotItem.__table__.insert(), [dict(
                id=new_id(), snapshot_id=sid, tenant_id=tenant, backend_id=backend, item_type=kind, external_id=ext, parent_external_id=parent,
                name=name, folder_path="f", content_size=1, metadata=meta, is_deleted=False) for kind, ext, parent, meta, name in rows])

    async def remove(sid, keys):
        async with factory.begin() as s:
            for kind, ext in keys:
                await s.execute(text("INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id) VALUES (:s, :k, :e)"),
                                {"s": sid, "k": kind, "e": ext})

    async def analyze():
        async with factory.begin() as s:
            await s.execute(text("ANALYZE snapshot_items, snapshots"))

    async def q(sql, **p):
        async with factory() as s:
            return [tuple(r) for r in (await s.execute(text(sql), p)).all()]

    async def shown(sid):
        return sorted(await q("SELECT item_type, external_id, name, metadata->>'row_version' FROM snapshot_items_effective(:s)", s=sid))

    async def handled(call):
        """(what the call returns, the rows its statements handled)"""
        plans.clear()
        got = await call
        await asyncio.sleep(0)
        return got, sum(_handled(json.loads(p)["Plan"]) for p in plans)

    @asynccontextmanager
    async def slot(*_, **__):
        async with factory() as s:
            yield s
    module = _worker_module()
    monkeypatch.setattr(module, "async_session_factory", factory)
    monkeypatch.setattr(module, "carry_forward_slot_session", slot)
    worker = module.BackupWorker.__new__(module.BackupWorker)
    yield SimpleNamespace(**locals())
    async with engine.begin() as conn:
        await conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
    await engine.dispose()


def _row(i, version=1, *, lst=None, kind="SHAREPOINT_FILE", source="sp_rest"):
    lst = f"list-{i % 3}" if lst is None else lst
    return kind, f"{lst}:{i}", None, {"source": source, "site_id": SITE, "list_id": lst, "row_version": str(version)}, f"n{version}"


@pytest.mark.parametrize("step", ["the rows of the last backup", "a list carried", "the closing", "the closing, no statistics"])
async def test_a_large_site_reads_each_row_a_few_times(db, monkeypatch, step):
    from shared.sp_overlay import try_sp_overlay
    monkeypatch.setenv("SHAREPOINT_OVERLAY_MAX_RATIO", "9")
    n = 3000
    if step == "the closing, no statistics":   # but those of another site
        await db.write(await db.snapshot("COMPLETED"), [_row(i) for i in range(9)])
        await db.analyze()
    base = await db.snapshot("COMPLETED")
    await db.write(base, [_row(i) for i in range(n)])
    prior = await db.snapshot("COMPLETED", base)
    await db.write(prior, [_row(i, 2) for i in range(n // 2)])
    if step != "the closing, no statistics":
        await db.analyze()
    target = await db.snapshot()
    await db.write(target, [_row(i, 3) for i in range(0, n, 3)])
    plan = db.module.sp_overlay_plan()
    if step == "the rows of the last backup":
        async with db.factory() as s:
            snap = await s.get(models.Snapshot, target)
        got, rows = await db.handled(db.worker._previous_sp_rest_rows(snap, SITE))
        assert len(got) == n
    elif step.startswith("the closing"):
        for k in (1, 2):
            await db.worker._copy_forward_sp_list_rows(target, prior, SITE, f"list-{k}", overlay=plan)
        got, rows = await db.handled(try_sp_overlay(db.factory, target, plan))
        assert got["removed"] == 0
    else:
        got, rows = await db.handled(db.worker._copy_forward_sp_list_rows(
            target, prior, SITE, "list-1", overlay=plan))
        assert got == n // 3
    assert rows < 60 * n, f"{rows} rows handled for a site of {n}"


@pytest.mark.parametrize("days, own", [("7", 0), ("0", 3000)])
async def test_the_last_backup_is_read_once_per_run_not_once_per_list(db, monkeypatch, days, own):
    """Each carried list read the whole last backup twice, an empty one too. ``days`` 0: the full copy that is due."""
    monkeypatch.setenv("SHAREPOINT_OVERLAY_MAX_AGE_DAYS", days)
    n, plan = 3000, db.module.sp_overlay_plan()
    base = await db.snapshot("COMPLETED")
    await db.write(base, [_row(i, lst=f"list-{i % 60}") for i in range(n)])
    prior = await db.snapshot("COMPLETED", base)
    await db.write(prior, [_row(i, 2, lst=f"list-{i % 60}") for i in range(120)])
    await db.analyze()
    target = await db.snapshot()

    async def a_run():
        carried = [await db.worker._copy_forward_sp_list_rows(target, prior, SITE, f"list-{k}", overlay=plan) for k in range(90)]
        await db.worker._finish_sp_overlay(target, plan)
        return carried
    carried, rows = await db.handled(a_run())
    assert carried == [n // 60] * 60 + [0] * 30
    assert rows < 60 * n, f"{rows} rows handled for a site of {n}"
    assert await db.shown(target) == await db.shown(prior)
    assert await db.q("SELECT count(*) FROM snapshot_items WHERE snapshot_id = :s", s=target) == [(own or 120,)]


@pytest.mark.parametrize("statistics", ["of the last backup", "of neither"])
async def test_the_versions_of_a_file_are_found_without_reading_the_drive(db, statistics):
    n = 3000
    async def fill(sid, files):
        await db.write(sid, [("FILE", f"f{i}", None, {"structured": {"source_etag": f"e{i}"}}, "n") for i in files])
        await db.write(sid, [("FILE_VERSION", f"f{i}::v1", f"f{i}", {"version_id": "1"}, "n") for i in files if sid == prior or i])
    if statistics == "of neither":   # small backups of others are all Postgres knows
        for k in range(100):
            await db.write(await db.snapshot("COMPLETED"), [("FILE", f"g{k}-{i}", None, {}, "n") for i in range(10)]
                           + [("FILE_VERSION", f"g{k}-{i}::v1", f"g{k}-{i}", {}, "n") for i in range(10)])
        await db.analyze()
    prior = await db.snapshot("COMPLETED")
    await fill(prior, range(n))
    if statistics == "of the last backup":
        await db.analyze()
    target = await db.snapshot()
    await fill(target, range(n))
    (_, etags, versions), rows = await db.handled(db.module._fetch_prior_file_etag_map(
        resource_id=str(db.resource), current_snapshot_id=str(target), file_ids=["f0"], prior_snap_id=str(prior)))
    assert (etags, versions) == ({"f0": "e0"}, {"f0": {"1"}}) and rows < 100, rows
    if statistics == "of the last backup":
        copied, rows = await db.handled(db.module._carry_forward_prior_file_versions(
            target_snapshot_id=str(target), prior_snap_id=str(prior), file_ids=["f0", "f1"]))
        assert copied == 1 and rows < 100, rows


async def test_an_archive_item_is_not_compared_with_the_whole_new_backup(db, monkeypatch):
    """The older copy, without the copy worker: 512 items took 15 s in a backup of 300,000."""
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "workers/backup-worker"))
    import archive_backup
    from shared import database
    monkeypatch.setattr(database, "carry_forward_slot_session", db.slot)
    n, prior = 3000, await db.snapshot("COMPLETED")
    rows = [("ARCHIVE_ITEM", f"a{i}", "folder", {}, "n") for i in range(n)] + [("ARCHIVE_ATTACHMENT", "a0::1", "a0", {}, "n")]
    await db.write(prior, rows)
    await db.analyze()
    target = await db.snapshot()
    await db.write(target, rows[1:n])
    copied, handled = await db.handled(archive_backup._default_carry_forward(str(target), str(prior), [f"a{i}" for i in range(9)]))
    assert copied == 1 and handled < n, handled
    assert await db.shown(target) == await db.shown(prior)


# ── the same rows as before ─────────────────────────────────────────────────────────────────────

async def _random_site(db, rnd):
    """(prior, plan of one run): eight lists, and what a run does with each. ``write`` is what it stores for the list,
    ``carry`` the ids it read again (None: the list is not carried)."""
    kinds = ("SHAREPOINT_FILE", "SHAREPOINT_FOLDER", "SHAREPOINT_LIST_ITEM")
    pick = lambda rows, share: [r for r in rows if rnd.random() < share]
    changed = lambda rows, v: [(*r[:3], {**r[3], "row_version": str(v)}, f"n{v}") for r in rows]
    names = ("same", "same-2", "changed", "read-whole", "gone", "refused", "half-read", "empty")
    everything = [_row(i, lst=names[i % 7], kind=rnd.choice(kinds), source=rnd.choice(("sp_rest",) * 9 + ("graph",))) for i in range(140)]
    lists = {name: ("SHAREPOINT_LIST", name, None, {"site_id": SITE, "rest_complete": True}, "L") for name in (*names, "new")}
    base = await db.snapshot("COMPLETED")
    await db.write(base, [lists[k] for k in names] + (in_base := pick(everything, 0.8)))
    prior = base
    if rnd.random() < 0.8:
        prior = await db.snapshot("COMPLETED", base)
        await db.write(prior, changed(own := pick(everything, 0.3), 2) + [lists["same"]])
        await db.remove(prior, [r[:2] for r in pick([r for r in in_base if r not in own], 0.2)])
    of = lambda name: [r for r in everything if r[3]["list_id"] == name]
    again = pick(of("changed"), 0.5)
    run = {"same": ([], []), "same-2": ([], []), "empty": ([], []), "refused": ([], None),
           "changed": (changed(pick(again, 0.8), 3), [r[1] for r in again]),   # one read again and not stored is missing
           "read-whole": (changed(pick(of("read-whole"), 0.7), 3), None), "half-read": (changed(of("half-read")[:5], 3), None),
           "new": ([_row(900 + i, 3, lst="new") for i in range(4)], None)}
    return prior, {name: (lists[name], *run[name]) for name in run}


async def _expected(db, prior, run):
    """What the full copy, one statement for each list, held."""
    rows = {}
    for name, (own_list, written, carry) in run.items():
        rows |= {r[:2]: (r[4], r[3].get("row_version")) for r in (own_list, *written)}
        if carry is not None:
            for kind, ext, n, version in await db.q(
                    """SELECT src.item_type, src.external_id, src.name, src.metadata->>'row_version' FROM snapshot_items_effective(:p) src
                       WHERE src.metadata->>'source' = 'sp_rest' AND src.metadata->>'site_id' = 'site-1' AND src.metadata->>'list_id' = :l
                         AND NOT (src.external_id = ANY(CAST(:skip AS text[])))""", p=prior, l=name, skip=carry):
                rows.setdefault((kind, ext), (n, version))
    return sorted((*k, *v) for k, v in rows.items())


async def _run_site(db, target, prior, run, plan, stop_after=None):
    for i, (name, (own_list, written, carry)) in enumerate(run.items()):
        if i == stop_after:
            return
        async with db.factory.begin() as s:   # as the worker does: a row an earlier turn stored stays
            for kind, ext, parent, meta, label in (own_list, *written):
                await s.execute(text("INSERT INTO snapshot_items (id, snapshot_id, tenant_id, backend_id, item_type, external_id, name, folder_path, content_size, metadata, "
                                     "is_deleted) VALUES (gen_random_uuid(), :s, :t, :b, :k, :e, :n, 'f', 1, CAST(:m AS json), false) ON CONFLICT DO NOTHING"),
                                {"s": target, "t": db.tenant, "b": db.backend, "k": kind, "e": ext, "n": label, "m": json.dumps(meta)})
        if carry is not None:
            await db.worker._copy_forward_sp_list_rows(target, prior, SITE, name, skip_external_ids=carry, overlay=plan)
    await db.worker._finish_sp_overlay(target, plan)


@pytest.mark.parametrize("way", ["short form", "full copy due", "short form off", "killed between two lists", "a second worker on its libraries"])
@pytest.mark.parametrize("seed", range(6))
async def test_a_site_keeps_the_rows_it_kept_before(db, monkeypatch, seed, way):
    rnd = random.Random(seed)
    monkeypatch.setenv("SHAREPOINT_OVERLAY_MAX_RATIO", "99")
    monkeypatch.setenv("SHAREPOINT_OVERLAY_MAX_AGE_DAYS", "0" if way == "full copy due" else "9")
    monkeypatch.setenv("SHAREPOINT_OVERLAY_ENABLED", "0" if way == "short form off" else "1")
    prior, run = await _random_site(db, rnd)
    target, plan = await db.snapshot(), db.module.sp_overlay_plan
    if way == "killed between two lists":
        await _run_site(db, target, prior, run, plan(), stop_after=rnd.randrange(1, 8))
    if way == "a second worker on its libraries":
        drive = [("FILE", f"file-{i}", None, {}, "n") for i in range(20)]
        await asyncio.gather(_run_site(db, target, prior, run, plan()), *(db.write(target, [f]) for f in drive))
        assert {r for r in await db.shown(target) if r[0] == "FILE"} == {("FILE", f"file-{i}", "n", None) for i in range(20)}
    else:
        await _run_site(db, target, prior, run, plan())
    assert [r for r in await db.shown(target) if r[0] != "FILE"] == await _expected(db, prior, run)
    async with db.factory() as s:
        assert ((await s.get(models.Snapshot, target)).overlay_base_id is None) == (way in ("full copy due", "short form off"))


async def test_two_sites_of_one_run_share_one_reading(db):
    """A site and its subsite are read at the same time, with one plan."""
    prior, target, plan = await db.snapshot("COMPLETED"), await db.snapshot(), db.module.sp_overlay_plan()
    sub = [(k, e.replace("list", "sub"), p, {**m, "site_id": "site-2", "list_id": "sub-0"}, n) for k, e, p, m, n in map(_row, range(7))]
    await db.write(prior, [_row(i) for i in range(9)] + sub)
    carried, rows = await db.handled(asyncio.gather(*(
        db.worker._copy_forward_sp_list_rows(target, prior, site, name, overlay=plan, skip_external_ids=again)
        for site, name, again in ((SITE, "list-0", ["list-0:3"]), (SITE, "list-1", ()), ("site-2", "sub-0", ()), ("site-2", "list-1", ())))))
    assert carried == [2, 3, 7, 0] and rows < 100, rows
    await db.handled(db.worker._finish_sp_overlay(target, plan))
    assert [r[1] for r in await db.shown(target)] == sorted(["list-0:0", "list-0:6", "list-1:1", "list-1:4", "list-1:7"] + [r[1] for r in sub])
    # the last backup is a full one: nothing of it is copied, not even to be dropped again
    inserts = [p["Plans"][0] for p in (json.loads(x)["Plan"] for x in db.plans) if p.get("Operation") == "Insert" and p["Relation Name"] == "snapshot_items"]
    assert [p["Actual Rows"] for p in inserts] == [0]


async def test_a_list_of_another_last_backup_than_the_others_is_copied_at_once(db):
    first, second = await db.snapshot("COMPLETED"), await db.snapshot("COMPLETED")
    target, plan = await db.snapshot(), db.module.sp_overlay_plan()
    await db.write(first, [_row(i) for i in range(9)])
    await db.write(second, [_row(i, 2) for i in range(9)])
    assert await db.worker._copy_forward_sp_list_rows(target, first, SITE, "list-0", overlay=plan) == 3
    assert await db.worker._copy_forward_sp_list_rows(target, second, SITE, "list-1", overlay=plan) == 3
    await db.worker._finish_sp_overlay(target, plan)
    assert [(r[1], r[3]) for r in await db.shown(target)] == [(f"list-{i % 3}:{i}", "2" if i % 3 else "1") for i in (0, 3, 6, 1, 4, 7)]
