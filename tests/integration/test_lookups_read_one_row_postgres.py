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


# ── the same rows as before ─────────────────────────────────────────────────────────────────────

_LIST_AS_BEFORE = """SELECT src.item_type, src.external_id, src.name FROM snapshot_items_effective(CAST(:prior AS uuid)) src
    WHERE src.metadata->>'source' = 'sp_rest' AND src.metadata->>'site_id' = 'site-1'
      AND src.metadata->>'list_id' = :list AND NOT (src.external_id = ANY(CAST(:skip AS text[])))"""
_HIDDEN_AS_BEFORE = """SELECT b.item_type, b.external_id FROM snapshot_items b
    WHERE b.snapshot_id = :base AND b.item_type IN ('SHAREPOINT_LIST', 'SHAREPOINT_FILE', 'SHAREPOINT_FOLDER', 'SHAREPOINT_LIST_ITEM')
      AND NOT EXISTS (SELECT 1 FROM snapshot_items own WHERE own.snapshot_id = :tsid
                        AND own.item_type = b.item_type AND own.external_id = b.external_id)
      AND NOT (b.metadata->>'source' = 'sp_rest' AND (b.metadata->>'site_id') || ' ' || (b.metadata->>'list_id') = ANY(CAST(:inherited AS text[]))
               AND NOT b.external_id = ANY(CAST(:skip AS text[]))
               AND b.id IN (SELECT e.id FROM snapshot_items_effective(CAST(:prior AS uuid)) e WHERE e.snapshot_id = CAST(:base AS uuid)))"""
_KEPT_AS_BEFORE = """SELECT o.item_type, o.external_id, o.name FROM snapshot_items o WHERE o.snapshot_id = :tsid AND NOT EXISTS (
    SELECT 1 FROM snapshot_items b WHERE b.snapshot_id = :base AND b.item_type = o.item_type AND b.external_id = o.external_id
       AND b.name = o.name AND b.metadata::jsonb = o.metadata::jsonb)"""


@pytest.mark.parametrize("seed", range(12))
async def test_a_site_keeps_the_rows_it_kept_before(db, monkeypatch, seed):
    from shared.sp_overlay import try_sp_overlay
    monkeypatch.setenv("SHAREPOINT_OVERLAY_MAX_RATIO", "99")
    rnd = random.Random(seed)
    kinds = ("SHAREPOINT_FILE", "SHAREPOINT_FOLDER", "SHAREPOINT_LIST_ITEM")
    everything = [_row(i, kind=rnd.choice(kinds), source=rnd.choice(("sp_rest",) * 9 + ("graph",))) for i in range(90)]
    pick = lambda rows, share: [r for r in rows if rnd.random() < share]
    changed = lambda rows, v: [(*r[:3], {**r[3], "row_version": str(v)}, f"n{v}") for r in rows]
    lists = [("SHAREPOINT_LIST", f"list-{k}", None, {"site_id": SITE, "rest_complete": True}, "L") for k in range(3)]
    base = await db.snapshot("COMPLETED")
    await db.write(base, lists + (in_base := pick(everything, 0.8)))
    prior = base
    if seed % 4:
        prior = await db.snapshot("COMPLETED", base)
        await db.write(prior, changed(own := pick(everything, 0.3), 2) + [lists[0]])
        await db.remove(prior, [r[:2] for r in pick([r for r in in_base if r not in own], 0.2)])
    target, full = await db.snapshot(), await db.snapshot()
    read_again = [r for r in everything if r[1].startswith("list-0")]
    skip = [r[1] for r in pick(read_again, 0.6)]
    mine = changed(pick([r for r in read_again if r[1] in skip], 0.7), 3)
    for sid in (target, full):
        await db.write(sid, lists + mine)

    shown = await db.q("SELECT external_id, metadata->>'row_version' FROM snapshot_items_effective(:p) WHERE metadata->>'source' = 'sp_rest'", p=prior)
    async with db.factory() as s:
        snap = await s.get(models.Snapshot, target)
    assert sorted((k, v["row_version"]) for k, v in (await db.worker._previous_sp_rest_rows(snap, SITE)).items()) == sorted(shown)
    assert set((await db.worker._previous_sp_lists(snap, SITE))[1]) == {"list-0", "list-1", "list-2"}

    plan, before = db.module.sp_overlay_plan(), {tuple(r) for r in await db.q("SELECT item_type, external_id, name FROM snapshot_items WHERE snapshot_id = :s", s=full)}
    inherited = rnd.sample(["list-0", "list-1", "list-2"], 2)
    for name in inherited:
        again = skip if name == "list-0" else []
        expected = await db.q(_LIST_AS_BEFORE, prior=str(prior), list=name, skip=again)
        assert await db.worker._copy_forward_sp_list_rows(target, prior, SITE, name, skip_external_ids=again, overlay=plan) == len(expected)
        assert await db.worker._copy_forward_sp_list_rows(full, prior, SITE, name, skip_external_ids=again) == len(expected)
        before |= set(expected)
    assert {*await db.q("SELECT item_type, external_id, name FROM snapshot_items WHERE snapshot_id = :s", s=full)} == before

    hidden = await db.q(_HIDDEN_AS_BEFORE, base=base, tsid=target, prior=str(prior), skip=skip if "list-0" in inherited else [],
                        inherited=[f"{SITE} {name}" for name in inherited])
    kept = await db.q(_KEPT_AS_BEFORE, base=base, tsid=target)
    assert await try_sp_overlay(db.factory, target, plan)
    assert sorted(await db.q("SELECT item_type, external_id FROM snapshot_overlay_removals WHERE snapshot_id = :s", s=target)) == sorted(hidden)
    assert sorted(await db.q("SELECT item_type, external_id, name FROM snapshot_items WHERE snapshot_id = :s", s=target)) == sorted(kept)
