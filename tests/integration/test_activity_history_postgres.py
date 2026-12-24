"""The Activity list over a long history, and with a date filter."""
import csv
import importlib.util
import io
import json
from datetime import datetime, timedelta
from pathlib import Path
import sys
from uuid import uuid4

import pytest
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from shared import models
from test_activity_rollup_cost_postgres import NOW, _seed_feed, db  # noqa: F401  (db: fixture)

pytestmark = pytest.mark.integration
ASK = dict(serviceType=None, start_date=None, end_date=None, operation=None, status=None, page=1, size=50, group="batch")


@pytest.fixture
def activity(db, monkeypatch):
    path = Path(__file__).resolve().parents[2] / "services/audit-service/main.py"
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location("audit_service_activity_history", path)
    api = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, api)
    spec.loader.exec_module(api)
    monkeypatch.setattr(api, "async_session_factory", db.factory)
    monkeypatch.setattr(api.settings, "BATCH_ROW_REDESIGN_ENABLED", True)     # the default

    async def ask(**changes):
        return await api.list_activities(**{**ASK, "tenantId": str(db.tenant), **changes})
    ask.api = api
    return ask


async def click(db, ago, status="COMPLETED", users=1, job="COMPLETED", snapshot="COMPLETED"):
    """One "Backup all": a row of its own, one job, one backup per user."""
    batch, scope = uuid4(), [await db.resource("ENTRA_USER") for _ in range(users)]
    at = datetime.utcnow() - ago
    async with db.factory.begin() as session:
        session.add(models.BackupBatch(id=batch, tenant_id=db.tenant, created_at=at, completed_at=at, source="manual_bulk",
                                       scope_user_ids=scope, status=status))
    job = await db.job(str(batch), ago=ago, status=job, resource_ids=scope, spec={"batch_id": str(batch)})
    for user in scope:
        await db.snapshot(job, user, snapshot, extra={"degraded_reason": "a folder was not read"} if snapshot == "PARTIAL" else None)
    return str(batch)


async def test_a_date_filter_answers(db, activity):
    old, new = await click(db, timedelta(days=40)), await click(db, timedelta(days=2))
    month = (datetime.utcnow() - timedelta(days=30)).isoformat()
    assert [row["id"] for row in (await activity(start_date=month))["items"]] == [new]
    assert [row["id"] for row in (await activity(end_date=month[:10]))["items"]] == [old]


async def test_the_end_date_includes_its_own_day(db, activity):
    """The date field sends a plain day. The list compared with its first second: "today to today" was always empty."""
    today = NOW.replace(hour=0, minute=0, second=5, microsecond=0)
    since = NOW - today
    run = await click(db, since)
    yesterday = await click(db, since + timedelta(days=1))
    user = await db.resource("ENTRA_USER")
    restore = str(await db.job("restore", ago=since, resource_id=user, type="RESTORE"))
    async with db.factory.begin() as session:
        session.add(models.AuditEvent(action="DISCOVERY_STARTED", tenant_id=db.tenant, resource_type="M365", occurred_at=today))
    day = today.date().isoformat()
    shown = (await activity(start_date=day, end_date=day))["items"]
    assert {row["operation"] for row in shown} == {"BACKUP", "RESTORE", "DISCOVERY"} and len(shown) == 3
    assert {run, restore} <= {row["id"] for row in shown}
    assert len((await activity(start_date=day, end_date=day, status="Done", operation="BACKUP"))["items"]) == 1
    assert [row["id"] for row in (await activity(end_date=f"{day}T00:00:00"))["items"]] == [yesterday]      # a time stays a time
    assert await csv_rows(activity, db, day) == 1


async def csv_rows(activity, db, day):
    out = await activity.api.export_activity_csv(tenantId=str(db.tenant), serviceType=None, start_date=day, end_date=day,
                                                 operation="BACKUP", status=None, group="batch")
    body = "".join([part if isinstance(part, str) else part.decode() async for part in out.body_iterator])
    return len(list(csv.reader(io.StringIO(body)))) - 1


async def test_a_status_filter_finds_a_run_far_down_the_list(db, activity):
    for n in range(4):
        await click(db, timedelta(hours=n))
    failed = await click(db, timedelta(days=9), "FAILED", 1, "FAILED", "FAILED")
    got = await activity(status="Failed", size=2)
    assert [row["id"] for row in got["items"]] == [failed] and got["total"] == 1


async def test_the_details_count_only_the_jobs_of_the_date_range(db, activity):
    """One run with a job on each side of the start date."""
    batch, user = str(uuid4()), await db.resource("ENTRA_USER")
    early, late = [await db.job("B", ago=timedelta(days=days), resource_ids=[user], spec={"batch_id": batch}) for days in (9, 2)]
    start = (datetime.utcnow() - timedelta(days=5)).date().isoformat()
    [row] = (await activity(start_date=start))["items"]
    assert row["id"] == batch and row["jobIds"] == [str(late)]
    [row] = (await activity())["items"]
    assert sorted(row["jobIds"]) == sorted([str(early), str(late)])


async def test_a_slow_read_of_the_details_is_said(db, activity, monkeypatch):
    """The page then lacks its backups; the page shows a note for it."""
    from shared import batch_rollup
    real = batch_rollup.build_batch_rollup_query
    monkeypatch.setattr(activity.api, "ACTIVITY_ROLLUP_TIMEOUT_MS", 300)
    monkeypatch.setattr(batch_rollup, "build_batch_rollup_query",
                        lambda **ask: text("SELECT 1 FROM pg_sleep(5) WHERE random() < 0") if ask.get("batch_ids") else real(**ask))
    await db.job("B", ago=timedelta(hours=1), resource_ids=[await db.resource("ENTRA_USER")], spec={"batch_id": str(uuid4())})
    got = await activity()
    assert got["items"] == [] and got["total"] == 1 and got["backup_rollup_timed_out"] is True


async def test_a_run_of_one_user_has_the_users_name(db, activity):
    one, two = await click(db, timedelta(hours=1)), await click(db, timedelta(hours=2), users=2)
    named = {row["id"]: row["object"] for row in (await activity())["items"]}
    assert named == {one: "ENTRA_USER 1", two: "2 users"}


async def test_beyond_the_limit_the_newest_runs_are_shown(db, activity, monkeypatch):
    monkeypatch.setattr(activity.api, "ACTIVITY_SCAN_CAP", 5)
    user, runs = await db.resource("ENTRA_USER"), [str(uuid4()) for _ in range(40)]
    for n, batch in sorted(enumerate(runs), key=lambda pair: pair[1]):      # stored in no order
        await db.job("B", ago=timedelta(hours=n), resource_ids=[user], spec={"batch_id": batch})
    got = await activity()
    assert [row["id"] for row in got["items"]] == runs[:5] and got["total_capped"]


async def test_the_details_are_planned_for_the_shown_runs_each_time(db, activity, monkeypatch):
    """From the 6th use on Postgres may reuse one plan for any ids, made for many: a page of 500 took 11 s, not 0.2 s."""
    for n in range(3):
        await click(db, timedelta(hours=n))
    async with db.factory() as session:
        url, schema = session.bind.url, await session.scalar(text("SELECT current_schema()"))
    engine = create_async_engine(url, pool_size=1, max_overflow=0, connect_args={
        "server_settings": {"search_path": schema}, "statement_cache_size": 0})
    monkeypatch.setattr(activity.api, "async_session_factory", async_sessionmaker(engine, expire_on_commit=False))
    for _ in range(9):
        assert len((await activity())["items"]) == 3
    async with engine.connect() as conn:
        kept = (await conn.execute(text("SELECT generic_plans, custom_plans FROM pg_prepared_statements "
                                        "WHERE statement LIKE '%filtered_jobs%' AND statement NOT LIKE '%generic_plans%'"))).all()
        assert (await conn.execute(text("SELECT current_setting('plan_cache_mode'), current_setting('jit')"))).one() == ("auto", "on")
    await engine.dispose()
    assert kept and all(generic == 0 and custom >= 9 for generic, custom in kept), kept


async def whole_feed(activity, tenant):
    """The feed with every run read in full, as a status filter still reads it."""
    ask = {k: v for k, v in ASK.items() if k not in ("page", "size", "group")} | {"tenantId": str(tenant)}
    legacy = await activity.api._list_activities_batch(**ask, page=1, size=5000)
    ask.pop("serviceType")
    rows = activity.api.merge_backup_batch_rows(legacy["items"], await activity.api._list_activities_batch_v2(**ask, limit=5000))
    return sorted(rows, key=lambda row: row.get("start_time") or "", reverse=True)


async def test_the_pages_show_what_the_whole_feed_shows(db, activity):
    """Scheduled runs, runs of one job without a batch, clicks of every outcome, a restore and a discovery."""
    await _seed_feed(db)
    for n, (status, job, snapshot) in enumerate([("COMPLETED", "COMPLETED", "COMPLETED"), ("PARTIAL", "PARTIAL", "PARTIAL"),
                                                 ("FAILED", "FAILED", "FAILED"), ("IN_PROGRESS", "RUNNING", "IN_PROGRESS")]):
        await click(db, timedelta(hours=5 + n), status, 1 + n % 3, job, snapshot)
    user = await db.resource("ENTRA_USER")
    await db.job("restore", ago=timedelta(hours=6, minutes=30), resource_id=user, type="RESTORE")
    await db.job("old", ago=timedelta(hours=8, minutes=30), resource_ids=[user], spec={"batch_id": "a-key-that-is-no-uuid"})
    async with db.factory.begin() as session:
        session.add(models.AuditEvent(action="DISCOVERY_STARTED", tenant_id=db.tenant, resource_type="M365",
                                      occurred_at=datetime.utcnow() - timedelta(hours=7, minutes=30)))
    full = await whole_feed(activity, db.tenant)
    assert len(full) >= 10 and "a-key-that-is-no-uuid" in [row["id"] for row in full]
    assert {"BACKUP", "RESTORE", "DISCOVERY"} == {row["operation"] for row in full}
    shown = []
    for page in range(1, len(full) // 3 + 2):
        got = await activity(page=page, size=3)
        assert got["total"] == len(full) and not got["backup_rollup_timed_out"]
        shown += got["items"]
    assert [(row["id"], row["start_time"]) for row in shown] == [(row["id"], row["start_time"]) for row in full]
    for got, row in zip(shown, full):       # jobs of one second have no order of their own
        assert {**got, "jobIds": sorted(got.get("jobIds") or [])} == {**row, "jobIds": sorted(row.get("jobIds") or [])}


async def test_a_page_costs_the_same_however_long_the_history_is(db, activity):
    """500,000 jobs: 18 s for the newest 50 rows, because every run was read in full, and the name of each click by a
    statement of its own."""
    log = []
    engine = db.factory.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", lambda conn, cur, stmt, params, ctx, many: log.append((stmt, params)))

    async def cost():
        log.clear()
        assert len((await activity(size=2))["items"]) == 2
        statements, snapshots = [s for s in log if s[0].lstrip().startswith(("SELECT", "WITH"))], 0
        async with db.factory.kw["bind"].connect() as conn:
            raw = (await conn.get_raw_connection()).driver_connection
            await raw.execute("ANALYZE jobs, snapshots, backup_batches, resources")
            for way in ("seqscan", "hashjoin", "mergejoin", "material"):        # as on big tables
                await raw.execute(f"SET enable_{way} = off")
            for stmt, params in statements:
                plan = await raw.fetchval("EXPLAIN (ANALYZE, FORMAT JSON) " + stmt, *params)
                plan = (json.loads(plan) if isinstance(plan, str) else plan)[0]["Plan"]
                nodes = [plan]
                while nodes:
                    node = nodes.pop()
                    nodes += node.get("Plans", [])
                    if node.get("Relation Name") == "snapshots":
                        snapshots += node["Actual Rows"] * node["Actual Loops"]
        return len(statements), snapshots
    for n in range(3):
        await click(db, timedelta(hours=n), users=2)
    async with db.factory.kw["bind"].begin() as conn:
        await conn.exec_driver_sql("CREATE INDEX ix_snapshots_job_id ON snapshots (job_id)")
    few = await cost()
    for n in range(3, 30):
        await click(db, timedelta(hours=n), users=2)
    assert await cost() == few
