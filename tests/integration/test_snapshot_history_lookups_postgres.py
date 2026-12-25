"""Previous-backup lookups read O(1) of one resource's history (TM scale E[3], F[7], G[3]).

After 0031 (snapshots(resource_id, created_at)) no lookup seq-scans snapshots, but most still read
every snapshot of the resource: a bitmap scan plus a top-N sort, because their json / EXISTS
filters are misestimated or their order column (completed_at) has no index. 10 years at several
runs a day is 11-15k+ snapshots per resource: 1.3/8/34/296 ms at 1k/4k/16k/64k, cold 3-15 s, on
every run's finalize, every unchanged mail run and every copy source pin.

The cost tests seed 109 (A) and 5,000 (B) snapshots interleaved with a filler mailbox, plus a quiet
mailbox C whose newest 4,000 runs are reuse pointers, and assert each lookup reads about the same
buffers for B and C as for A. The semantic test runs each new statement and the old one (kept
verbatim here) for every snapshot of a mixed history as the target: same row every time.
"""
import importlib.util
import json
import os
import random
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import desc, event, func, or_, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import shared.models as models
from shared.database import Base
from shared.models import Snapshot, SnapshotStatus
from tests.integration.test_mail_overlay_postgres import _worker_module

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]


def _archive_module():
    spec = importlib.util.spec_from_file_location("archive_history_lookups", ROOT / "workers/backup-worker/archive_backup.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest_asyncio.fixture
async def pg():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires explicitly configured disposable PostgreSQL")
    schema = "history_lookups_" + uuid4().hex
    engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema},
                                                    "statement_cache_size": 0})
    async with engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    db = SimpleNamespace(engine=engine, factory=factory, tenant=uuid4(), backend=uuid4(), old_job=uuid4(), job=uuid4())
    async with factory.begin() as s:
        org = models.Organization(name="Synthetic", slug=uuid4().hex)
        s.add(org)
        await s.flush()
        s.add(models.Tenant(id=db.tenant, org_id=org.id, display_name="Synthetic"))
        s.add(models.StorageBackend(id=db.backend, kind="azure", name=uuid4().hex, endpoint="https://storage.invalid",
                                    config={}, secret_ref="synthetic-reference"))
        await s.flush()
        for job in (db.old_job, db.job):
            s.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=db.tenant, status=models.JobStatus.RUNNING))
    yield db
    async with engine.begin() as conn:
        await conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
    await engine.dispose()


async def _resources(pg, *tags):
    ids = {tag: uuid4() for tag in tags}
    async with pg.factory.begin() as s:
        for tag, rid in ids.items():
            s.add(models.Resource(id=rid, tenant_id=pg.tenant, type=models.ResourceType.USER_MAIL,
                                  external_id=tag + rid.hex, display_name=tag))
    return ids


_COLUMNS = ("id, resource_id, job_id, backend_id, type, status, created_at, started_at, completed_at, item_count, "
            "bytes_total, extra_data, reuse_of_snapshot_id, reuse_chain_root_id, overlay_base_id, lease_token, "
            "requeue_count, dr_replication_status, dr_replication_attempts, hc_drain_status")


async def _seed_scale(pg):
    """A: 109 snapshots, B: 5,000, C: 1,000 full then 4,000 reuse pointers, F: filler. Rows are
    interleaved (one per resource per step), every 13th FAILED, every 9th a ghost, the newest 100
    chat-catalogue runs, the newest 10 inside the archive's 30-day window (A has the same 10).
    Each resource ends with its IN_PROGRESS target of the current job."""
    r = await _resources(pg, "A", "B", "C", "F")
    async with pg.engine.begin() as conn:
        await conn.execute(text(f"""
            INSERT INTO snapshots ({_COLUMNS})
            SELECT md5(r.tag || g)::uuid, r.rid, :old_job, :backend, 'INCREMENTAL',
                   (CASE WHEN g % 13 = 0 THEN 'FAILED' ELSE 'COMPLETED' END)::snapshotstatus,
                   t.ts, t.ts, t.ts + interval '5 minutes',
                   CASE WHEN g % 9 = 0 THEN 0 ELSE 10 END, CASE WHEN g % 9 = 0 THEN 0 ELSE 1000 END,
                   CAST(CASE WHEN g > 4900 THEN '{{"chat_inventory_format": 1}}' ELSE '{{}}' END AS json),
                   CASE WHEN r.tag = 'C' AND g > 1000 THEN md5('C1000')::uuid END,
                   CASE WHEN r.tag = 'C' AND g > 1000 THEN md5('C1000')::uuid END,
                   NULL, 0, 0, 'pending', 0, 'NOT_APPLICABLE'
              FROM generate_series(1, 5000) g
             CROSS JOIN LATERAL (SELECT CASE WHEN g > 4990 THEN now() - make_interval(hours => 5001 - g)
                                             ELSE now() - interval '40 days' + make_interval(secs => g * 10) END) t(ts)
              JOIN (VALUES ('A', CAST(:a AS uuid)), ('B', CAST(:b AS uuid)), ('C', CAST(:c AS uuid)),
                           ('F', CAST(:f AS uuid))) r(tag, rid)
                ON r.tag <> 'A' OR g % 50 = 0 OR g > 4990
             ORDER BY g, r.tag"""),
            dict(old_job=pg.old_job, backend=pg.backend, a=r["A"], b=r["B"], c=r["C"], f=r["F"]))
        await conn.execute(text(f"""
            INSERT INTO snapshots ({_COLUMNS})
            SELECT md5(tag || 'target')::uuid, rid, :job, :backend, 'INCREMENTAL', 'IN_PROGRESS', now(), now(), NULL,
                   0, 0, CAST('{{}}' AS json), NULL, NULL, NULL, 0, 0, 'pending', 0, 'NOT_APPLICABLE'
              FROM (VALUES ('A', CAST(:a AS uuid)), ('B', CAST(:b AS uuid)), ('C', CAST(:c AS uuid))) r(tag, rid)"""),
            dict(job=pg.job, backend=pg.backend, a=r["A"], b=r["B"], c=r["C"]))
        await conn.execute(text("""
            INSERT INTO snapshot_items (id, snapshot_id, tenant_id, backend_id, external_id, item_type, name)
            SELECT gen_random_uuid(), s.id, :tenant, :backend, 'x' || s.id, t.item_type, 'x'
              FROM snapshots s CROSS JOIN (VALUES ('EMAIL'), ('ARCHIVE_ITEM')) t(item_type)
             WHERE s.status = 'COMPLETED' AND s.item_count > 0 AND s.reuse_of_snapshot_id IS NULL"""),
            dict(tenant=pg.tenant, backend=pg.backend))
        await conn.execute(text("ANALYZE"))
    targets = {}
    async with pg.engine.connect() as conn:
        for tag in ("A", "B", "C"):
            targets[tag] = (await conn.execute(text("SELECT md5(:t || 'target')::uuid"), {"t": tag})).scalar()
    return SimpleNamespace(rid=r, tsid=targets)


def _total(plan):
    if isinstance(plan, str):
        plan = json.loads(plan)
    node = plan[0]["Plan"]
    return node["Shared Hit Blocks"] + node["Shared Read Blocks"]


async def _buffers(pg, sql, params):
    async with pg.engine.connect() as conn:
        return _total((await conn.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql), params)).scalar())


async def _driver_buffers(pg, sql, params):
    async with pg.engine.connect() as conn:
        return _total((await conn.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, params)).scalar())


async def _captured(pg, marker, call):
    """The first statement containing ``marker`` that ``call`` sends, with its driver parameters."""
    seen = []

    def listen(conn, cursor, statement, parameters, context, executemany):
        if marker in statement:
            seen.append((statement, tuple(parameters)))
    event.listen(pg.engine.sync_engine, "before_cursor_execute", listen)
    try:
        await call()
    finally:
        event.remove(pg.engine.sync_engine, "before_cursor_execute", listen)
    assert seen, marker
    return seen[0]


def _rebind(params, old, new):
    swap = {str(v): new[k] for k, v in old.items()}
    return tuple(swap.get(str(p), p) for p in params)


# -- captured production statements -------------------------------------------------------------

async def _delta_statement(pg, rid, tsid, job):
    delta = _worker_module().BackupWorker._compute_snapshot_delta_from_prior

    async def call():
        async with pg.factory() as session:
            await delta(session, tsid, rid, 0, 0, current_job_id=job)
    return await _captured(pg, "completed_at DESC", call)


async def _file_versions_statement(pg, monkeypatch, rid, tsid):
    worker = _worker_module()
    monkeypatch.setattr(worker, "async_session_factory", pg.factory)
    return await _captured(pg, "created_at DESC", lambda: worker._fetch_prior_file_etag_map(
        resource_id=str(rid), current_snapshot_id=str(tsid), file_ids=["f"]))


async def _archive_prev_statement(pg, monkeypatch, rid, tsid):
    from shared import database
    monkeypatch.setattr(database, "async_session_factory", pg.factory)
    archive = _archive_module()
    return await _captured(pg, "make_interval", lambda: archive._default_load_prev(str(rid), str(tsid)))


async def _archive_baseline_statement(pg, rid, tsid):
    from shared.archive_capture import ArchiveCapture
    capture = ArchiveCapture(pg.factory, SimpleNamespace(resource_id=rid, snapshot_id=tsid))

    async def lock(db):
        return SimpleNamespace(extra_data={"archive_capture": {}})
    capture.lock = lock
    return await _captured(pg, "make_interval", capture.baseline)


def _copy_selection(kind, params, rid, tsid, jid, workflow_id=None, task_id=None):
    from shared.copy_executor import _bindings, _selection
    ctes, _ = _selection(kind, params)
    task = SimpleNamespace(id=task_id or uuid4(), workflow_id=workflow_id or uuid4(), kind=kind)
    scope = {"tenant_id": uuid4(), "resource_id": rid, "target_snapshot_id": tsid, "job_id": jid}
    return ctes + " SELECT id FROM source_choice", _bindings(task, scope, params)


# -- cost ---------------------------------------------------------------------------------------

async def _assert_flat(measure, *, slack=20, cap=60, tags=("B",)):
    small = await measure("A")
    for tag in tags:
        big = await measure(tag)
        assert big <= small + slack and big < cap, (tag, small, big)


async def test_activity_delta_prior_reads_constant_buffers(pg):
    seed = await _seed_scale(pg)

    async def measure(tag):
        sql, params = await _delta_statement(pg, seed.rid[tag], seed.tsid[tag], pg.job)
        return await _driver_buffers(pg, sql, params)
    await _assert_flat(measure, tags=("B", "C"))


async def test_activity_delta_prior_uses_its_index_under_a_generic_plan(pg):
    """With bind parameters for the status list a reused prepared statement cannot prove the
    partial index's predicate and falls back to a bitmap scan of the whole history."""
    seed = await _seed_scale(pg)
    sql, params = await _delta_statement(pg, seed.rid["B"], seed.tsid["B"], pg.job)
    literals = ", ".join(str(p) if isinstance(p, int) else f"'{p}'" for p in params)
    async with pg.engine.connect() as conn:
        raw = (await conn.get_raw_connection()).driver_connection
        await raw.execute("PREPARE delta_prior AS " + sql)
        await raw.execute("SET plan_cache_mode = force_generic_plan")
        plan = "\n".join(r[0] for r in await raw.fetch(f"EXPLAIN EXECUTE delta_prior({literals})"))
        await raw.execute("DEALLOCATE delta_prior; RESET plan_cache_mode")
    assert "ix_snapshots_resource_prior" in plan, plan


async def test_mail_prior_and_item_reuse_prior_read_constant_buffers(pg):
    from shared.item_reuse import _PRIOR_SQL
    from shared.mail_snapshot_reuse import MAIL_PRIOR_SNAPSHOT_SQL
    seed = await _seed_scale(pg)

    async def mail(tag):
        return await _buffers(pg, "SELECT " + MAIL_PRIOR_SNAPSHOT_SQL,
                              {"rid": seed.rid[tag], "tsid": seed.tsid[tag], "jid": pg.job})

    async def items(tag):
        return await _buffers(pg, _PRIOR_SQL.text, {"rid": seed.rid[tag], "sid": seed.tsid[tag]})
    await _assert_flat(mail, tags=("B", "C"))
    await _assert_flat(items, tags=("B", "C"))


async def test_file_versions_prior_reads_constant_buffers(pg, monkeypatch):
    seed = await _seed_scale(pg)

    async def measure(tag):
        sql, params = await _file_versions_statement(pg, monkeypatch, seed.rid[tag], seed.tsid[tag])
        return await _driver_buffers(pg, sql, params)
    await _assert_flat(measure)


async def test_archive_baselines_read_only_the_recent_window(pg, monkeypatch):
    """A and B have the same 10 snapshots in the last 30 days; B has 4,900 older ones."""
    seed = await _seed_scale(pg)

    async def legacy(tag):
        sql, params = await _archive_prev_statement(pg, monkeypatch, seed.rid[tag], seed.tsid[tag])
        return await _driver_buffers(pg, sql, params)

    async def capture(tag):
        sql, params = await _archive_baseline_statement(pg, seed.rid[tag], seed.tsid[tag])
        return await _driver_buffers(pg, sql, params)
    await _assert_flat(legacy, cap=200)
    await _assert_flat(capture, cap=200)


async def test_catalogue_adoption_probe_reads_constant_buffers(pg):
    from shared.chat_catalogue_entry import _PRIOR_CATALOGUE_SQL
    seed = await _seed_scale(pg)

    async def measure(tag):
        return await _buffers(pg, _PRIOR_CATALOGUE_SQL.text, {"rid": seed.rid[tag], "sid": seed.tsid[tag]})
    await _assert_flat(measure)


async def test_chat_gap_check_reads_constant_buffers(pg):
    worker = _worker_module()
    seed = await _seed_scale(pg)

    async def measure(tag):
        return await _buffers(pg, worker._CHAT_GAP_SQL, {"rid": seed.rid[tag], "sid": seed.tsid[tag]})
    await _assert_flat(measure)


@pytest.mark.parametrize("kind", ["MAIL_CARRY", "FILE_VERSIONS", "ARCHIVE_CARRY"])
async def test_copy_source_choice_reads_constant_buffers(pg, kind):
    """FILE_VERSIONS / ARCHIVE_CARRY always name their prior: an old one (outside the newest 64)."""
    seed = await _seed_scale(pg)

    async def measure(tag):
        prior = {} if kind == "MAIL_CARRY" else {
            "prior_snapshot_id": str(await _scalar(pg, "SELECT md5(:t || '100')::uuid", t=tag))}
        sql, binds = _copy_selection(kind, prior, seed.rid[tag], seed.tsid[tag], pg.job)
        return await _buffers(pg, sql, binds)
    await _assert_flat(measure, cap=80, tags=("B", "C") if kind == "MAIL_CARRY" else ("B",))


async def test_hosted_content_shard_lookup_reads_one_row_per_chat_resource(pg, monkeypatch):
    """Every inline-image request with a blob_path picks the tenant's newest chat snapshot to find
    its storage shard. Newest-of-each-chat-resource is O(chat resources), not O(every snapshot)."""
    from fastapi import HTTPException
    from test_chat_catalogue_reads import load
    api = load("history_lookups_snapshot_api", "services/snapshot-service/main.py")
    monkeypatch.setattr(api, "_load_blob_context", AsyncMock(return_value=(None, None, [])))
    chats = [uuid4() for _ in range(5)]
    async with pg.factory.begin() as s:
        s.add_all([models.Resource(id=rid, tenant_id=pg.tenant, type=models.ResourceType.USER_CHATS,
                                   external_id=rid.hex, display_name="chats") for rid in chats])
        s.add(models.ChatUrlCache(tenant_id=pg.tenant, url_sha256="a" * 64, blob_path="chats/x"))

    async def measure(per_resource):
        async with pg.engine.begin() as conn:
            await conn.execute(text(f"""
                INSERT INTO snapshots ({_COLUMNS})
                SELECT gen_random_uuid(), r, :job, :backend, 'INCREMENTAL', 'COMPLETED', t, t, t, 1, 1,
                       CAST('{{}}' AS json), NULL, NULL, NULL, 0, 0, 'pending', 0, 'NOT_APPLICABLE'
                  FROM unnest(CAST(:chats AS uuid[])) r, generate_series(1, :n) g,
                       LATERAL (SELECT now() - make_interval(hours => g)) x(t)"""),
                dict(job=pg.old_job, backend=pg.backend, chats=chats, n=per_resource))
            await conn.execute(text("ANALYZE"))
        async with pg.factory() as db:
            async def call():
                with pytest.raises(HTTPException):
                    await api.serve_hosted_content(str(pg.tenant), "a" * 64, db=db)
            sql, params = await _captured(pg, "USER_CHATS", call)
        return await _driver_buffers(pg, sql, params)
    small = await measure(40)
    big = await measure(2000)
    assert big <= small + 20 and big < 100, (small, big)


async def _scalar(pg, sql, **params):
    async with pg.engine.connect() as conn:
        return (await conn.execute(text(sql), params)).scalar()


# -- anomaly -------------------------------------------------------------------------------------

async def _anomaly(pg, monkeypatch, *, priors, deleted):
    worker_module = _worker_module()
    monkeypatch.setattr(worker_module, "async_session_factory", pg.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id, worker.audit_logger = "anomaly", SimpleNamespace(log=AsyncMock())
    rid = (await _resources(pg, "R"))["R"]
    at = datetime(2026, 11, 1)
    async with pg.factory.begin() as s:
        for n in range(priors):
            s.add(Snapshot(resource_id=rid, job_id=pg.old_job, backend_id=pg.backend, status=SnapshotStatus.COMPLETED,
                           item_count=1000, created_at=at + timedelta(hours=n), completed_at=at + timedelta(hours=n)))
        current = Snapshot(resource_id=rid, job_id=pg.job, backend_id=pg.backend, status=SnapshotStatus.COMPLETED,
                           item_count=500, extra_data={"deleted_item_count": deleted},
                           created_at=at + timedelta(days=1), completed_at=at + timedelta(days=1))
        s.add(current)
    statements = []

    def listen(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)
    event.listen(pg.engine.sync_engine, "before_cursor_execute", listen)
    try:
        await worker._check_snapshot_anomaly(current)
    finally:
        event.remove(pg.engine.sync_engine, "before_cursor_execute", listen)
    alerts = await _scalar(pg, "SELECT count(*) FROM alerts WHERE resource_id = :r", r=rid)
    return statements, alerts


async def test_anomaly_check_reads_no_history_without_deletion_evidence(pg, monkeypatch):
    statements, alerts = await _anomaly(pg, monkeypatch, priors=5, deleted=10)
    assert alerts == 0
    assert not [s for s in statements if "completed_at DESC" in s], statements


@pytest.mark.parametrize("priors,expected", [(3, 1), (2, 0)])
async def test_anomaly_alert_needs_mass_deletion_and_three_priors(pg, monkeypatch, priors, expected):
    _, alerts = await _anomaly(pg, monkeypatch, priors=priors, deleted=600)
    assert alerts == expected


# -- same answers --------------------------------------------------------------------------------

FLAGS = ["chat_carry_forward_failed", "copy_required_failed", "mail_carry_forward_failed", "mail_delta_only",
         "mail_carry_forward_pending", "mail_union_carry_claimed", "chat_gap_run", "skipped_concurrent"]


async def _seed_mixed(pg):
    """380 snapshots of one mailbox. Rows 0-19: nothing usable. 150-229: 80 FAILED attempts.
    240-319: 80 COMPLETED runs no copy may read (copy_required_failed, delta-only, no rows). Row 370:
    COMPLETED with no completed_at. The rest random: every status, ghosts, NULL started_at,
    completed_at in a different order than created_at, same-job siblings, reuse pointers,
    overlays, every flag, carry-forward partitions, unfinished gap-run partitions and unsettled
    copy workflows. Newest rows fall inside the archive's 30-day window, older ones do not."""
    rng = random.Random(20261203)
    rid = (await _resources(pg, "M"))["M"]
    now = datetime.utcnow()
    rows, items, partitions, workflows, full = [], [], [], [], []
    for i in range(380):
        sid, at = uuid4(), now - timedelta(hours=4 * (380 - i))
        status = rng.choice(["COMPLETED"] * 6 + ["PARTIAL", "FAILED", "SKIPPED", "PENDING_DELETION", "IN_PROGRESS"])
        extra = {f: True for f in FLAGS if rng.random() < 0.06}
        if rng.random() < 0.05:
            extra["cancelled_at"] = at.isoformat()
        if rng.random() < 0.4:
            extra["chat_inventory_format"] = 1
        kinds = [k for k, p in (("EMAIL", 0.7), ("TEAMS_CHAT_MESSAGE", 0.3), ("ARCHIVE_ITEM", 0.4), ("FILE", 0.2))
                 if rng.random() < p]
        reuse = overlay = None
        if i < 20:
            status = rng.choice(["FAILED", "SKIPPED"])
        elif 150 <= i < 230:
            status = "FAILED"
        elif 240 <= i < 320:
            status, extra, kinds = "COMPLETED", {"copy_required_failed": True, "mail_delta_only": True}, []
        elif full and rng.random() < 0.1:
            reuse, kinds = rng.choice(full), []
        elif full and rng.random() < 0.06:
            overlay = rng.choice(full)
        ghost = rng.random() < 0.25
        completed = at + timedelta(minutes=rng.randint(1, 600), seconds=i)  # distinct: no ties in either order
        if status not in ("COMPLETED", "PARTIAL") and rng.random() < 0.3:
            completed = None
        if i == 370:  # the one finished run with no completed_at: DESC puts it first (NULLS FIRST)
            status, completed, ghost, reuse, overlay, extra = "COMPLETED", None, False, None, None, {}
        rows.append(dict(
            id=sid, rid=rid, job=None if status == "IN_PROGRESS" else pg.job if rng.random() < 0.05 else pg.old_job,
            backend=pg.backend, status=status,
            created=at, started=None if rng.random() < 0.03 else at - timedelta(minutes=rng.randint(0, 30)),
            completed=completed,
            items=0 if ghost else rng.randint(1, 500), bytes=0 if ghost else rng.randint(1, 10**6),
            extra=json.dumps(extra), reuse=reuse, overlay=overlay))
        if status == "COMPLETED" and reuse is None and overlay is None:
            full.append(sid)
        items += [dict(sid=sid, kind=k, ext=f"{k}{sid}") for k in kinds]
        if rng.random() < 0.06:
            partitions.append(dict(sid=sid, type="MAIL_FOLDERS", status="COMPLETED",
                                   payload=json.dumps({"carry_forward": {"from": "x"}}), index=0))
        if extra.get("chat_gap_run") and rng.random() < 0.5:
            partitions.append(dict(sid=sid, type="CHATS", status="FAILED", payload="{}", index=1))
        roll = rng.random()
        if roll < 0.2:  # WAITING / parent_settle_pending / open task this attempt / open task older attempt
            workflows.append((sid, roll))
    async with pg.engine.begin() as conn:
        await conn.execute(text(f"""
            INSERT INTO snapshots ({_COLUMNS}) VALUES (:id, :rid, :job, :backend, 'INCREMENTAL',
                CAST(:status AS snapshotstatus), :created, :started, :completed, :items, :bytes, CAST(:extra AS json),
                :reuse, :reuse, :overlay, 0, 0, 'pending', 0, 'NOT_APPLICABLE')"""), rows)
        await conn.execute(text("""
            INSERT INTO snapshot_items (id, snapshot_id, tenant_id, backend_id, external_id, item_type, name)
            VALUES (gen_random_uuid(), :sid, :tenant, :backend, :ext, :kind, 'x')"""),
            [dict(r, tenant=pg.tenant, backend=pg.backend) for r in items])
        await conn.execute(text("""
            INSERT INTO snapshot_partitions (id, snapshot_id, tenant_id, resource_id, job_id, partition_type,
                partition_index, total_files, total_bytes_est, status, retry_count, enqueued_at, files_uploaded,
                bytes_uploaded, lease_token, requeue_count, payload)
            VALUES (gen_random_uuid(), :sid, :tenant, :rid, :job, :type, :index, 0, 0, :status, 0, now(), 0, 0, 0, 0,
                    CAST(:payload AS json))"""),
            [dict(p, tenant=pg.tenant, rid=rid, job=pg.old_job) for p in partitions])
    async with pg.factory.begin() as s:
        s.add_all([models.CopyWorkQueue(key=key, scope=scope, tenant_id=pg.tenant, lane="micro")
                   for key, scope in (("tq", "TENANT"), ("q", "POLICY"), ("rq", "RESOURCE"))])
        await s.flush()
        for sid, roll in workflows:
            wf = models.CopyWorkflow(tenant_id=pg.tenant, resource_id=rid, job_id=pg.old_job, target_snapshot_id=sid,
                                     leaf_key=uuid4().hex, state="WAITING" if roll < 0.05 else "COMPLETED",
                                     capture_attempt=1,
                                     parent_settle_pending=0.05 <= roll < 0.1)
            s.add(wf)
            await s.flush()
            if roll >= 0.1:  # a task still open in the current attempt (< 0.15) or an older one
                s.add(_task(pg, rid, wf.id, "MAIL_CARRY", capture_attempt=1 if roll < 0.15 else 0, state="READY"))
    return rid, [r["id"] for r in rows], full


def _task(pg, rid, workflow_id, kind, **columns):
    return models.CopyWorkTask(workflow_id=workflow_id, tenant_id=pg.tenant, resource_id=rid, queue_key="q",
                               resource_queue_key="rq", tenant_queue_key="tq", idempotency_key=uuid4().hex,
                               kind=kind, lane="micro", params=columns.pop("params", {}), **columns)


OLD_MAIL_PRIOR = (
    "(SELECT s2.id FROM snapshots s2 "
    "  WHERE s2.resource_id = :rid "
    "    AND s2.id <> :tsid "
    "    AND s2.status IN ('COMPLETED', 'PARTIAL') "
    "    AND s2.job_id IS DISTINCT FROM CAST(:jid AS UUID) "
    "    AND s2.reuse_of_snapshot_id IS NULL "
    "    AND s2.reuse_chain_root_id IS NULL "
    "    AND COALESCE(s2.extra_data->>'mail_carry_forward_failed', 'false') <> 'true' "
    "    AND COALESCE(s2.extra_data->>'copy_required_failed', 'false') <> 'true' "
    "    AND COALESCE(s2.extra_data->>'mail_delta_only', 'false') <> 'true' "
    "    AND COALESCE(s2.extra_data->>'mail_carry_forward_pending', 'false') <> 'true' "
    "    AND s2.extra_data->>'cancelled_at' IS NULL "
    "    AND s2.created_at < (SELECT t.created_at FROM snapshots t WHERE t.id = :tsid) "
    "    AND (COALESCE(s2.extra_data->>'mail_union_carry_claimed', 'false') = 'true' "
    "         OR NOT EXISTS (SELECT 1 FROM snapshot_partitions sp "
    "                         WHERE sp.snapshot_id = s2.id "
    "                           AND sp.partition_type = 'MAIL_FOLDERS' "
    "                           AND (sp.payload::jsonb) ? 'carry_forward')) "
    "    AND (s2.overlay_base_id IS NOT NULL "
    "         OR EXISTS (SELECT 1 FROM snapshot_items x "
    "                     WHERE x.snapshot_id = s2.id "
    "                       AND x.item_type IN ('EMAIL', 'EMAIL_ATTACHMENT'))) "
    "  ORDER BY s2.created_at DESC "
    "  LIMIT 1)"
)

OLD_ITEM_REUSE = """
    SELECT p.id, p.item_count, p.bytes_total FROM snapshots p
     WHERE p.resource_id = :rid AND p.id <> :sid AND p.status = 'COMPLETED'
       AND p.reuse_of_snapshot_id IS NULL AND p.reuse_chain_root_id IS NULL AND p.overlay_base_id IS NULL
       AND p.created_at < (SELECT t.created_at FROM snapshots t WHERE t.id = :sid)
       AND EXISTS (SELECT 1 FROM snapshot_items x WHERE x.snapshot_id = p.id)
     ORDER BY p.created_at DESC LIMIT 1"""

OLD_CHAT_GAP = """
                WITH attempts AS (
                    SELECT created_at, COALESCE(started_at, created_at) AS began,
                           status::text IN ('COMPLETED','PARTIAL')
                           AND extra_data->>'cancelled_at' IS NULL
                           AND COALESCE(extra_data->>'copy_required_failed','false') <> 'true'
                           AND COALESCE(extra_data->>'chat_carry_forward_failed','false') <> 'true'
                           AND NOT (COALESCE(extra_data->>'chat_gap_run','false') = 'true'
                                    AND EXISTS (SELECT 1 FROM snapshot_partitions p
                                                 WHERE p.snapshot_id = snapshots.id
                                                   AND p.status <> 'COMPLETED'))
                           AS usable
                      FROM snapshots
                     WHERE resource_id = :rid AND id <> :sid
                       AND created_at < (SELECT created_at FROM snapshots WHERE id = :sid)
                       AND status::text NOT IN ('SKIPPED','PENDING_DELETION')
                       AND COALESCE(extra_data->>'skipped_concurrent','false') <> 'true')
                SELECT (SELECT usable FROM attempts ORDER BY created_at DESC LIMIT 1) AS latest_usable,
                       (SELECT began FROM attempts WHERE usable ORDER BY created_at DESC LIMIT 1) AS since
            """


def _old_copy_eligible():
    from shared.copy_executor import COPY_SOURCE_ELIGIBLE  # unchanged by this fix
    return COPY_SOURCE_ELIGIBLE


def _old_archive_backup():
    return ("SELECT id FROM snapshots s "
            " WHERE s.resource_id = :rid AND s.id <> :tsid AND " + _old_copy_eligible() +
            "   AND EXISTS (SELECT 1 FROM snapshot_items si "
            "                WHERE si.snapshot_id = s.id "
            "                  AND si.item_type = 'ARCHIVE_ITEM') "
            " ORDER BY "
            "   (s.created_at > NOW() - make_interval(days => :days)) DESC, "
            "   s.item_count DESC NULLS LAST, "
            "   s.created_at DESC "
            " LIMIT 1")


def _old_archive_capture():
    # 0: the items its last listings left out (items_left_out); no backup here has any
    return ('''SELECT s.id, s.item_count, 0 FROM snapshots s
                WHERE s.resource_id=:rid AND s.id<>:tsid AND ''' + _old_copy_eligible() + '''
                AND (s.overlay_base_id IS NOT NULL
                     OR EXISTS (SELECT 1 FROM snapshot_items i WHERE i.snapshot_id=s.id AND i.item_type='ARCHIVE_ITEM'))
                ORDER BY (s.created_at > NOW()-make_interval(days=>:days)) DESC,s.item_count DESC NULLS LAST,s.created_at DESC LIMIT 1''')


def _old_source_choice(kind, params):
    _CHAT_TYPES = "('TEAMS_CHAT_MESSAGE','TEAMS_MESSAGE','TEAMS_MESSAGE_REPLY','CHAT_MESSAGE','CHAT_ATTACHMENT','CHAT_HOSTED_CONTENT')"
    explicit = params.get("prior_snapshot_id") or params.get("prior_snap_id")
    source_where = "s.id=CAST(:prior AS uuid)" if explicit else (
        "false" if params.get('_copy_source_fixed') else "true")
    prior = """WITH frozen_source AS MATERIALIZED (
        SELECT params->>'prior_snapshot_id' AS id FROM copy_work_tasks
         WHERE workflow_id=:workflow_id AND kind=:kind AND id<>:task_id
           AND capture_attempt=(SELECT capture_attempt FROM copy_work_tasks WHERE id=:task_id)
           AND (prepared OR COALESCE(params->>'_copy_source_fixed','false')='true')
           AND (params::jsonb) ? 'prior_snapshot_id'
         ORDER BY id LIMIT 1
    ), source_choice AS MATERIALIZED (
        SELECT s.id FROM snapshots s
         WHERE s.resource_id=:rid AND s.id<>:tsid AND """ + _old_copy_eligible() + """
           AND (NOT EXISTS (SELECT 1 FROM frozen_source)
                OR s.id=CAST((SELECT id FROM frozen_source) AS uuid))
           AND """ + source_where
    if kind == "CHAT_CARRY":
        prior += " AND EXISTS (SELECT 1 FROM snapshot_items x WHERE x.snapshot_id=s.id AND x.item_type IN " + _CHAT_TYPES + ")"
    if kind == "MAIL_CARRY":
        prior += """
           AND s.job_id IS DISTINCT FROM CAST(:jid AS uuid)
           AND s.reuse_of_snapshot_id IS NULL AND s.reuse_chain_root_id IS NULL
           AND COALESCE(s.extra_data->>'mail_carry_forward_failed','false') <> 'true'
           AND COALESCE(s.extra_data->>'mail_delta_only','false') <> 'true'
           AND COALESCE(s.extra_data->>'mail_carry_forward_pending','false') <> 'true'
           AND (COALESCE(s.extra_data->>'mail_union_carry_claimed','false')='true'
                OR NOT EXISTS (SELECT 1 FROM snapshot_partitions sp
                                WHERE sp.snapshot_id=s.id AND sp.partition_type='MAIL_FOLDERS'
                                  AND (sp.payload::jsonb) ? 'carry_forward'))
           AND (s.overlay_base_id IS NOT NULL OR EXISTS (SELECT 1 FROM snapshot_items x WHERE x.snapshot_id=s.id
                        AND x.item_type IN ('EMAIL','EMAIL_ATTACHMENT')))
        """
    return prior + " ORDER BY s.created_at DESC,s.id DESC LIMIT 1) SELECT id FROM source_choice"


def _old_delta_select(rid, tsid, job):
    filters = [
        Snapshot.resource_id == rid,
        Snapshot.id != tsid,
        Snapshot.status.in_([SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL]),
        or_(Snapshot.item_count > 0, Snapshot.bytes_total > 0),
        Snapshot.job_id != job,
    ]
    return (select(func.coalesce(Snapshot.reuse_chain_root_id, Snapshot.id), Snapshot.item_count, Snapshot.bytes_total)
            .where(*filters).order_by(desc(Snapshot.completed_at)).limit(1))


def _old_prior_catalogue(rid, sid):
    return select(Snapshot.id).where(
        Snapshot.resource_id == rid, Snapshot.id != sid,
        Snapshot.extra_data["chat_inventory_format"].as_integer() == 1,
        Snapshot.status.in_([SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL])).limit(1)


async def test_new_lookups_choose_the_same_snapshot_as_before(pg, monkeypatch):
    from shared.chat_catalogue_entry import _PRIOR_CATALOGUE_SQL
    from shared.item_reuse import _PRIOR_SQL
    from shared.mail_snapshot_reuse import MAIL_PRIOR_SNAPSHOT_SQL
    worker = _worker_module()
    rid, targets, full = await _seed_mixed(pg)
    # A frozen source: a prepared sibling task already fixed the prior (an older full snapshot).
    frozen_prior = full[len(full) // 3]
    async with pg.factory.begin() as s:
        wf = models.CopyWorkflow(tenant_id=pg.tenant, resource_id=rid, job_id=pg.job, target_snapshot_id=targets[-1],
                                 leaf_key=uuid4().hex, state="DRAINING", capture_attempt=0)
        s.add(wf)
        await s.flush()
        current = _task(pg, rid, wf.id, "MAIL_CARRY", capture_attempt=0, state="READY")
        s.add_all([current, _task(pg, rid, wf.id, "MAIL_CARRY", capture_attempt=0, state="COMPLETED", prepared=True,
                                  params={"prior_snapshot_id": str(frozen_prior)})])
    first = targets[-1]
    delta_sql, delta_params = await _delta_statement(pg, rid, first, pg.job)
    fv_sql, fv_params = await _file_versions_statement(pg, monkeypatch, rid, first)
    ab_sql, ab_params = await _archive_prev_statement(pg, monkeypatch, rid, first)
    ac_sql, ac_params = await _archive_baseline_statement(pg, rid, first)
    old_ids = {"rid": rid, "tsid": first, "jid": pg.job}
    explicit = full[len(full) // 4]
    copy_cases = [("MAIL_CARRY", {}, {}), ("MAIL_CARRY", {"_copy_source_fixed": True}, {}),
                  ("CHAT_CARRY", {}, {}), ("FILE_VERSIONS", {"prior_snapshot_id": str(explicit)}, {}),
                  ("ARCHIVE_CARRY", {"prior_snapshot_id": str(explicit)}, {}),
                  ("MAIL_CARRY", {}, {"workflow_id": wf.id, "task_id": current.id})]
    mismatches, compared = [], 0
    async with pg.engine.connect() as conn:
        async def rows(sql, params, driver=False):
            result = await (conn.exec_driver_sql(sql, params) if driver else conn.execute(
                sql if not isinstance(sql, str) else text(sql), params))
            return [tuple(r) for r in result]

        for tsid in targets:
            binds = {"rid": rid, "tsid": tsid, "sid": tsid, "jid": pg.job, "days": 30}
            new_ids = {"rid": rid, "tsid": tsid, "jid": pg.job}
            pairs = [
                ("delta", await rows(_old_delta_select(rid, tsid, pg.job), {}),
                 await rows(delta_sql, _rebind(delta_params, old_ids, new_ids), driver=True)),
                ("mail_prior", await rows("SELECT " + OLD_MAIL_PRIOR, binds),
                 await rows("SELECT " + MAIL_PRIOR_SNAPSHOT_SQL, binds)),
                ("item_reuse", await rows(OLD_ITEM_REUSE, binds), await rows(_PRIOR_SQL, binds)),
                ("file_versions", await rows("SELECT s.id FROM snapshots s WHERE s.resource_id = :rid AND "
                                             "s.id <> :tsid AND " + _old_copy_eligible() +
                                             " ORDER BY s.created_at DESC LIMIT 1", binds),
                 await rows(fv_sql, _rebind(fv_params, old_ids, new_ids), driver=True)),
                ("archive_backup", await rows(_old_archive_backup(), binds),
                 await rows(ab_sql, _rebind(ab_params, old_ids, new_ids), driver=True)),
                ("archive_capture", await rows(_old_archive_capture(), binds),
                 await rows(ac_sql, _rebind(ac_params, old_ids, new_ids), driver=True)),
                ("prior_catalogue", bool(await rows(_old_prior_catalogue(rid, tsid), {})),
                 bool(await rows(_PRIOR_CATALOGUE_SQL, binds))),
                ("chat_gap", await rows(OLD_CHAT_GAP, binds), await rows(worker._CHAT_GAP_SQL, binds)),
            ]
            for kind, params, task in copy_cases:
                new_sql, new_binds = _copy_selection(kind, params, rid, tsid, pg.job, **task)
                pairs.append((f"source_choice {kind} {sorted(params)} {sorted(task)}",
                              await rows(_old_source_choice(kind, params), new_binds), await rows(new_sql, new_binds)))
            for name, old, new in pairs:
                compared += 1
                if old != new:
                    mismatches.append((name, targets.index(tsid), old, new))
    assert compared == len(targets) * 14
    assert mismatches == [], (sorted({m[0] for m in mismatches}), mismatches[:3])
