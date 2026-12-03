"""GET /resources/with-backups (the Recovery list) on real Postgres.

TM finding B: it returned HTTP 500 for a tenant with more than 32,767 non-archived resources: the
stats query bound one parameter per resource and asyncpg refuses more than 32,767 (TM saw 34,576
and 36,755).

Scale check B: it then loaded every resource of the tenant and aggregated every restore point the
tenant ever took, so a request OOMed at ~13x resources and passed the gateway's 60 s at 10 years
of history, and the UI could only ever see the first 200 rows. It is now one paged SQL statement
with server-side search (q) and deep-link lookup (resourceId): cost O(page)."""
import contextlib
import importlib.util
import json
import os
import pathlib
import sys
from uuid import uuid4

import pytest
from sqlalchemy import event, insert, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_ROOT))
from shared import models  # noqa: E402
from shared.models import Base  # noqa: E402

pytestmark = pytest.mark.integration
_spec = importlib.util.spec_from_file_location("ss_main_tm_scale", _ROOT / "services" / "snapshot-service" / "main.py")
_ss = importlib.util.module_from_spec(_spec)
sys.modules["ss_main_tm_scale"] = _ss
_spec.loader.exec_module(_ss)

RT, RS, SS = models.ResourceType, models.ResourceStatus, models.SnapshotStatus
PLACEHOLDER = {"skipped_concurrent": True}


@contextlib.asynccontextmanager
async def _tenant():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires explicitly configured disposable PostgreSQL")
    schema = "with_backups_" + uuid4().hex
    engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema}, "statement_cache_size": 0})
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
            await conn.run_sync(Base.metadata.create_all)
        factory = async_sessionmaker(engine, expire_on_commit=False)
        tenant, backend = uuid4(), uuid4()
        async with factory.begin() as db:
            org = models.Organization(name="Synthetic", slug=uuid4().hex)
            db.add(org)
            await db.flush()
            db.add(models.Tenant(id=tenant, org_id=org.id, display_name="Synthetic"))
            db.add(models.StorageBackend(id=backend, kind="azure", name=uuid4().hex,
                   endpoint="https://storage.invalid", config={}, secret_ref="synthetic"))
        yield engine, factory, tenant, backend
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


async def _resource(db, tenant, backend, name, *, type=RT.MAILBOX, status=RS.ACTIVE, parent=None, email=None,
                    snaps=((SS.COMPLETED, None),)):
    rid = uuid4()
    await db.execute(insert(models.Resource), [{
        "id": rid, "tenant_id": tenant, "type": type, "status": status, "external_id": str(rid),
        "display_name": name, "email": email, "parent_resource_id": parent}])
    if snaps:
        await db.execute(insert(models.Snapshot), [
            {"id": uuid4(), "resource_id": rid, "backend_id": backend, "status": st, "item_count": 3, "extra_data": extra}
            for st, extra in snaps])
    return rid


async def _list(factory, tenant, *, page=1, size=50, q=None, resourceId=None):
    async with factory() as db:
        return await _ss.list_resources_with_backups(
            tenantId=str(tenant), page=page, size=size, q=q, resourceId=resourceId, db=db)


def _names(result):
    return [item["name"] for item in result["items"]]


async def test_tenant_with_40000_resources_lists_its_backed_up_resources():
    async with _tenant() as (engine, factory, tenant, backend):
        ids = [uuid4() for _ in range(40_000)]
        async with factory.begin() as db:
            for start in range(0, len(ids), 5_000):
                await db.execute(insert(models.Resource), [
                    {"id": rid, "tenant_id": tenant, "type": models.ResourceType.MAILBOX,
                     "external_id": str(rid), "display_name": f"r{n:05d}"}
                    for n, rid in enumerate(ids[start:start + 5_000], start)])
            job = uuid4()
            db.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=tenant, resource_id=ids[0],
                              status=models.JobStatus.COMPLETED))
            await db.flush()
            db.add(models.Snapshot(id=uuid4(), resource_id=ids[0], job_id=job, backend_id=backend,
                                   status=models.SnapshotStatus.COMPLETED, item_count=7))
        result = await _list(factory, tenant)
        assert [item["id"] for item in result["items"]] == [str(ids[0])]


async def test_membership_and_paging_list_every_backed_up_identity_once_in_order():
    async with _tenant() as (engine, factory, tenant, backend):
        async with factory.begin() as db:
            add = lambda *a, **k: _resource(db, tenant, backend, *a, **k)  # noqa: E731
            await add("Alice", type=RT.ENTRA_USER)
            await add("Bob", snaps=((SS.PARTIAL, {"files_failed": 3}), (SS.PARTIAL, None)))  # PARTIAL is restorable
            carol = await add("Carol", type=RT.ENTRA_USER, snaps=())  # backed up only through a Tier-2 child
            await add("Carol mail", type=RT.USER_MAIL, parent=carol)
            await add("Dan", snaps=((SS.COMPLETED, PLACEHOLDER),))  # 0-item concurrency placeholder only
            await add("Eve", type=RT.USER_MAIL)  # hidden type
            await add("Fay", status=RS.ARCHIVED)
            gus = await add("Gus", type=RT.ENTRA_USER, snaps=())
            await add("Gus mail", type=RT.USER_MAIL, parent=gus, status=RS.ARCHIVED)  # archived child counts for nothing
            await add("Hal", snaps=((SS.IN_PROGRESS, None), (SS.FAILED, None), (SS.PENDING_DELETION, None)))
            ivys = sorted([await add("Ivy"), await add("Ivy")], key=str)  # same name: id breaks the tie
        pages = [await _list(factory, tenant, page=p, size=2) for p in (1, 2, 3)]
        listed = [(item["name"], item["id"]) for result in pages for item in result["items"]]
        assert [n for n, _ in listed] == ["Alice", "Bob", "Carol", "Ivy", "Ivy"]
        assert [i for n, i in listed if n == "Ivy"] == [str(i) for i in ivys]
        assert [(r["page_number"], r["next_page_token"], r["item_number"]) for r in pages] == [
            (1, "2", 2), (2, "3", 4), (3, None, 5)]
        # O(history) to compute and nothing reads them.
        assert not {"snapshot_count", "total_items"} & set(pages[0]["items"][0])
        assert (await _list(factory, tenant, page=4, size=2))["items"] == []


async def test_q_searches_the_whole_tenant_by_name_or_email():
    async with _tenant() as (engine, factory, tenant, backend):
        async with factory.begin() as db:
            for n in range(30):
                await _resource(db, tenant, backend, f"a{n:02d}")
            await _resource(db, tenant, backend, "zz Target Person")
            await _resource(db, tenant, backend, "zz Mail Person", email="Needle.Person@example.com")
            await _resource(db, tenant, backend, "zz Target Ghost", snaps=())  # matches q, never backed up
        assert "zz Target Person" not in _names(await _list(factory, tenant, size=10))
        assert _names(await _list(factory, tenant, size=10, q="  tArGeT ")) == ["zz Target Person"]
        assert _names(await _list(factory, tenant, size=10, q="needle.person")) == ["zz Mail Person"]
        assert len((await _list(factory, tenant, size=10, q="   "))["items"]) == 10


async def test_q_treats_like_wildcards_literally():
    async with _tenant() as (engine, factory, tenant, backend):
        async with factory.begin() as db:
            for name in ("100% done", "1000 done", "a_b", "axb", "c/d"):
                await _resource(db, tenant, backend, name)
        assert _names(await _list(factory, tenant, q="0%")) == ["100% done"]
        assert _names(await _list(factory, tenant, q="a_b")) == ["a_b"]
        assert _names(await _list(factory, tenant, q="c/d")) == ["c/d"]


async def test_resource_id_deep_link_returns_the_listed_row_or_its_parent():
    async with _tenant() as (engine, factory, tenant, backend):
        async with factory.begin() as db:
            parent = await _resource(db, tenant, backend, "Parent", type=RT.ENTRA_USER, snaps=())
            child = await _resource(db, tenant, backend, "Parent mail", type=RT.USER_MAIL, parent=parent)
            never = await _resource(db, tenant, backend, "Never", snaps=())
            archived = await _resource(db, tenant, backend, "Gone", type=RT.ENTRA_USER, status=RS.ARCHIVED)
            orphan = await _resource(db, tenant, backend, "Gone mail", type=RT.USER_MAIL, parent=archived)
            for n in range(5):
                await _resource(db, tenant, backend, f"a{n}")
        for rid in (parent, child):
            result = await _list(factory, tenant, size=2, q="no such name", resourceId=rid)
            assert ([i["id"] for i in result["items"]], result["next_page_token"]) == ([str(parent)], None)
        for rid in (never, archived, orphan, uuid4()):
            assert (await _list(factory, tenant, resourceId=rid))["items"] == []


def _plan_nodes(node):
    yield node
    for sub in node.get("Plans", ()):
        yield from _plan_nodes(sub)


_HISTORY = (
    "INSERT INTO snapshots (id, resource_id, backend_id, status, item_count, dr_replication_status, "
    "dr_replication_attempts, hc_drain_status, lease_token, requeue_count, created_at) "
    "SELECT gen_random_uuid(), r.id, :b, "
    "CASE WHEN right(r.external_id, 1) ~ '[13579]' OR right(r.external_id, 6) ~ '[13579]-mail' "
    "THEN 'COMPLETED' ELSE 'FAILED' END::snapshotstatus, 5, 'pending', 0, 'NOT_APPLICABLE', 0, 0, "
    "now() - make_interval(days => d) FROM resources r CROSS JOIN generate_series(CAST(:d0 AS int), CAST(:d1 AS int)) d")


async def _explain(engine, statements):
    """EXPLAIN ANALYZE the endpoint's read after replaying its session setup in one transaction."""
    *setup, (sql, params) = statements
    async with engine.begin() as conn:
        await conn.execute(text("ANALYZE resources"))
        await conn.execute(text("ANALYZE snapshots"))
        for stmt, stmt_params in setup:
            await conn.exec_driver_sql(stmt, stmt_params or None)
        plan = (await conn.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, params)).scalar()
    return (json.loads(plan) if isinstance(plan, str) else plan)[0]["Plan"]


async def test_page_cost_is_independent_of_history_and_tenant_size():
    """1,000 backed-up identities and 1,000 whose every run failed, each with a Tier-2 child: a page
    reads an index range of resources and probes snapshots per row; it never aggregates, sorts the
    tenant or scans snapshot history, and doubling every resource's history (FAILED rows are kept
    for the retention window too) does not make the page read more."""
    async with _tenant() as (engine, factory, tenant, backend):
        async with factory.begin() as db:
            await db.execute(text(
                "INSERT INTO resources (id, tenant_id, type, status, external_id, display_name) "
                "SELECT gen_random_uuid(), :t, 'ENTRA_USER', 'ACTIVE', 'u' || g, 'user ' || lpad(g::text, 5, '0') "
                "FROM generate_series(1, 2000) g"), {"t": tenant})
            await db.execute(text(
                "INSERT INTO resources (id, tenant_id, type, status, external_id, display_name, parent_resource_id) "
                "SELECT gen_random_uuid(), tenant_id, 'USER_MAIL', 'ACTIVE', external_id || '-mail', display_name, id "
                "FROM resources WHERE tenant_id = :t AND parent_resource_id IS NULL"), {"t": tenant})
            # Odd users have restore points (own + child); even users only failed runs.
            await db.execute(text(_HISTORY), {"b": backend, "d0": 1, "d1": 15})

        statements = []
        capture = lambda conn, cur, stmt, params, ctx, many: statements.append((stmt, params))  # noqa: E731
        event.listen(engine.sync_engine, "before_cursor_execute", capture)
        try:
            result = await _list(factory, tenant, page=3, size=50)
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", capture)
        assert [i["name"] for i in result["items"]][:2] == ["user 00201", "user 00203"]
        assert result["next_page_token"] == "4"

        assert [s for s, _ in statements if "FROM" in s.upper()] == [statements[-1][0]], statements
        sql = statements[-1][0]
        assert not any(agg in sql.lower() for agg in ("group by", "count(", "sum(")), sql
        plan = await _explain(engine, statements)
        nodes = list(_plan_nodes(plan))
        assert plan["Node Type"] == "Limit", json.dumps(plan, indent=1)
        assert not [n for n in nodes if n["Node Type"] in ("Sort", "Incremental Sort", "Seq Scan", "Hash", "Aggregate")
                    ], json.dumps(plan, indent=1)
        assert any(n.get("Index Name") == "ix_resources_recovery_list" for n in nodes), json.dumps(plan, indent=1)

        async with factory.begin() as db:
            await db.execute(text(_HISTORY), {"b": backend, "d0": 16, "d1": 30})
        before = plan["Shared Hit Blocks"] + plan["Shared Read Blocks"]
        plan = await _explain(engine, statements)
        after = plan["Shared Hit Blocks"] + plan["Shared Read Blocks"]
        assert after <= before * 1.1, (before, after)


async def test_page_cost_is_independent_of_each_identitys_history_depth():
    """Identities backed up only through their Tier-2 child (the mailbox-only case), each child with
    hundreds of restore points: the child probe must stop at the first one, not scan history."""
    async with _tenant() as (engine, factory, tenant, backend):
        async with factory.begin() as db:
            await db.execute(text(
                "INSERT INTO resources (id, tenant_id, type, status, external_id, display_name) "
                "SELECT gen_random_uuid(), :t, 'ENTRA_USER', 'ACTIVE', 'u' || g, 'user ' || lpad(g::text, 5, '0') "
                "FROM generate_series(1, 40) g"), {"t": tenant})
            await db.execute(text(
                "INSERT INTO resources (id, tenant_id, type, status, external_id, display_name, parent_resource_id) "
                "SELECT gen_random_uuid(), tenant_id, 'USER_MAIL', 'ACTIVE', external_id || '-mail', display_name, id "
                "FROM resources WHERE tenant_id = :t AND parent_resource_id IS NULL"), {"t": tenant})
        deep = _HISTORY + " WHERE r.parent_resource_id IS NOT NULL"  # odd users' children: restore points
        async with factory.begin() as db:
            await db.execute(text(deep), {"b": backend, "d0": 1, "d1": 300})

        statements = []
        capture = lambda conn, cur, stmt, params, ctx, many: statements.append((stmt, params))  # noqa: E731
        event.listen(engine.sync_engine, "before_cursor_execute", capture)
        try:
            result = await _list(factory, tenant, size=10)
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", capture)
        assert [i["name"] for i in result["items"]][:2] == ["user 00001", "user 00003"]
        plan = await _explain(engine, statements)
        assert not [n for n in _plan_nodes(plan) if n["Node Type"] in ("Seq Scan", "Hash", "Aggregate")
                    ], json.dumps(plan, indent=1)
        before = plan["Shared Hit Blocks"] + plan["Shared Read Blocks"]
        async with factory.begin() as db:
            await db.execute(text(deep), {"b": backend, "d0": 301, "d1": 600})
        plan = await _explain(engine, statements)
        after = plan["Shared Hit Blocks"] + plan["Shared Read Blocks"]
        assert after <= before * 1.1, (before, after)


async def test_partial_indexes_serve_the_page_under_a_generic_plan():
    """asyncpg reuses prepared statements, and after five runs Postgres may switch to a generic plan,
    where a bind parameter cannot prove a partial index's predicate. The predicates that select
    ix_resources_recovery_list and ix_snapshots_restore_points must be literal SQL."""
    async with _tenant() as (engine, factory, tenant, backend):
        async with factory.begin() as db:
            await db.execute(text(
                "INSERT INTO resources (id, tenant_id, type, status, external_id, display_name) "
                "SELECT gen_random_uuid(), :t, 'ENTRA_USER', 'ACTIVE', 'u' || g, 'user ' || lpad(g::text, 5, '0') "
                "FROM generate_series(1, 200) g"), {"t": tenant})
            await db.execute(text(_HISTORY), {"b": backend, "d0": 1, "d1": 5})

        statements = []
        capture = lambda conn, cur, stmt, params, ctx, many: statements.append((stmt, params))  # noqa: E731
        event.listen(engine.sync_engine, "before_cursor_execute", capture)
        try:
            await _list(factory, tenant, size=10)
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", capture)
        *setup, (sql, params) = statements
        async with engine.begin() as conn:
            await conn.execute(text("ANALYZE resources"))
            await conn.execute(text("ANALYZE snapshots"))
            for stmt, stmt_params in setup:
                await conn.exec_driver_sql(stmt, stmt_params or None)
            await conn.exec_driver_sql("SET LOCAL plan_cache_mode = force_generic_plan")
            await conn.exec_driver_sql("PREPARE recovery_page AS " + sql)
            # EXECUTE takes no bind parameters: pass each value as an untyped literal.
            args = ", ".join("NULL" if v is None else "'" + str(getattr(v, "value", v)).replace("'", "''") + "'"
                             for v in params)
            plan = (await conn.exec_driver_sql(f"EXPLAIN (FORMAT JSON) EXECUTE recovery_page({args})")).scalar()
            await conn.exec_driver_sql("DEALLOCATE recovery_page")
        plan = (json.loads(plan) if isinstance(plan, str) else plan)[0]["Plan"]
        used = {n.get("Index Name") for n in _plan_nodes(plan)}
        assert {"ix_resources_recovery_list", "ix_snapshots_restore_points"} <= used, json.dumps(plan, indent=1)
