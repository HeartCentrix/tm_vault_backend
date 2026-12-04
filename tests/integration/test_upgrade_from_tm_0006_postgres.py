"""Taylor Morrison's production database was built by the old bootstrap (tm_vault_backend 98e1398
init_db) and stamped alembic 0006; snapshot_items is a plain table with PK btree(id). From that
frozen schema (tests/fixtures/tm_0006_bootstrap_schema.sql), `alembic upgrade head` must reach a
schema the runtime accepts, with no INVALID index and no redundant SI(id) index build. The frozen
schema has no snapshots(resource_id) index, so the upgrade must add one or every prior lookup
seq-scans all of snapshots."""
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool
from sqlalchemy.ext.asyncio import create_async_engine

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/tm_0006_bootstrap_schema.sql"


def _run(env, *args):
    result = subprocess.run([sys.executable, *args], cwd=ROOT, env=env, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


async def test_tm_0006_bootstrap_schema_upgrades_to_head_and_verifies():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires an explicitly disposable PostgreSQL database")
    name = "tm0006_" + uuid4().hex[:12]
    admin = create_async_engine(url, isolation_level="AUTOCOMMIT", connect_args={"statement_cache_size": 0})
    db_url = make_url(url).set(database=name)
    async with admin.connect() as conn:
        await conn.execute(text(f'CREATE DATABASE "{name}"'))
    engine = create_async_engine(db_url, poolclass=NullPool, connect_args={"statement_cache_size": 0})
    try:
        async with engine.connect() as conn:
            raw = await conn.get_raw_connection()
            await raw.driver_connection.execute(FIXTURE.read_text())  # simple protocol: whole script
        env = {**os.environ, "DATABASE_URL": db_url.render_as_string(hide_password=False),
               "DB_SCHEMA": "public", "DB_PGBOUNCER": "false"}
        _run(env, "-m", "alembic", "stamp", "0006")
        _run(env, "-m", "alembic", "upgrade", "head")
        heads = _run(env, "-m", "alembic", "heads").split()[0]
        current = _run(env, "-m", "alembic", "current").split()
        assert heads in current, current
        verify = ("import asyncio\nfrom shared.database import verify_runtime_schema\n"
                  "print('VERIFY', asyncio.run(verify_runtime_schema()))")
        assert "VERIFY True" in _run(env, "-c", verify)

        async with engine.begin() as conn:
            invalid = (await conn.execute(text(
                "SELECT indexrelid::regclass::text FROM pg_index WHERE NOT indisvalid"))).scalars().all()
            indexes = set((await conn.execute(text(
                "SELECT indexname FROM pg_indexes WHERE schemaname='public'"))).scalars())
            # Capture still journals snapshot_items writes without the SI(id) index.
            tenant, resource, snapshot = uuid4(), uuid4(), uuid4()
            await conn.execute(text("INSERT INTO tenants(id,type,display_name,status) "
                                    "VALUES(:t,'M365','t','ACTIVE')"), {"t": tenant})
            await conn.execute(text("INSERT INTO resources(id,tenant_id,type,external_id,display_name,status) "
                                    "VALUES(:r,:t,'MAILBOX','x','r','ACTIVE')"), {"r": resource, "t": tenant})
            await conn.execute(text("INSERT INTO snapshots(id,resource_id,type,status) "
                                    "VALUES(:s,:r,'FULL','COMPLETED')"), {"s": snapshot, "r": resource})
            await conn.execute(text("INSERT INTO snapshot_items(id,snapshot_id,tenant_id,external_id,item_type,name) "
                                    "VALUES(gen_random_uuid(),:s,:t,'e','EMAIL','n')"), {"s": snapshot, "t": tenant})
            journaled = await conn.scalar(text(
                "SELECT count(*) FROM protected_size_journal WHERE kind='items' AND :s=ANY(snapshot_ids)"),
                {"s": snapshot})
        assert invalid == []
        assert "ix_protected_size_snapshot_items_identity" not in indexes  # PK btree(id) reused
        assert "ix_protected_size_snapshots_page" not in indexes
        assert "ix_protected_size_snapshot_items_page" in indexes
        assert {"ix_resources_recovery_list", "ix_snapshots_restore_points"} <= indexes  # Recovery list (0032)
        assert {"tenant_dek", "encryption_config"} <= set(await _tables(engine))
        assert journaled == 1

        from shared.copy_executor import COPY_SOURCE_ELIGIBLE
        async with engine.begin() as conn:
            await conn.execute(text("INSERT INTO resources(id,tenant_id,type,external_id,display_name,status) "
                                    "SELECT gen_random_uuid(),:t,'MAILBOX','seed'||g,'r','ACTIVE' "
                                    "FROM generate_series(1,500) g"), {"t": tenant})
            await conn.execute(text("INSERT INTO snapshots(id,resource_id,type,status,created_at) "
                                    "SELECT gen_random_uuid(),r.id,'FULL','COMPLETED',now()-make_interval(days=>d) "
                                    "FROM resources r CROSS JOIN generate_series(1,40) d"))
            await conn.execute(text("ANALYZE snapshots"))
            rid, tsid = (await conn.execute(text(
                "SELECT resource_id,id FROM snapshots WHERE created_at IS NOT NULL "
                "ORDER BY created_at DESC LIMIT 1"))).one()
            # workers/backup-worker/main.py's FILE_VERSIONS prior lookup.
            plan = "\n".join((await conn.execute(text(
                "EXPLAIN SELECT s.id FROM snapshots s WHERE s.resource_id = :rid AND s.id <> :tsid AND "
                + COPY_SOURCE_ELIGIBLE + " ORDER BY s.created_at DESC LIMIT 1"),
                {"rid": rid, "tsid": tsid})).scalars())
            valid = await conn.scalar(text("SELECT indisvalid FROM pg_index "
                                           "WHERE indexrelid=to_regclass('ix_snapshots_resource_created')"))
            history = (await conn.execute(text(
                "SELECT indexrelid::regclass::text, indisvalid FROM pg_index WHERE indexrelid = ANY("
                "ARRAY[to_regclass('ix_snapshots_resource_prior'), to_regclass('ix_snapshots_resource_full'), "
                "to_regclass('ix_archive_item_receipt'), to_regclass('ix_archive_item_copy_task'), "
                "to_regclass('ix_chat_capture_attempts_chat'), to_regclass('ix_chat_capture_attempts_staged_inventory'), "
                "to_regclass('ix_snapshot_chat_inventories_attempt'), to_regclass('ix_copy_task_resource_live')])"))).all()
        assert (valid, "ix_snapshots_resource_created" in plan, "Seq Scan on snapshots" in plan) == (
            True, True, False), plan
        assert sorted(history) == [(name, True) for name in sorted((
            "ix_snapshots_resource_prior", "ix_snapshots_resource_full", "ix_archive_item_receipt",
            "ix_archive_item_copy_task", "ix_chat_capture_attempts_chat", "ix_chat_capture_attempts_staged_inventory",
            "ix_snapshot_chat_inventories_attempt", "ix_copy_task_resource_live"))]

        # Pruned copy tasks SET NULL archive_item_work.copy_task_id: per task, not per table.
        async with engine.begin() as conn:
            await conn.execute(text(
                "INSERT INTO archive_item_work (snapshot_id,capture_generation,scope_key,scope_generation,"
                "external_id,location,folder_id,display_path,page_ordinal,state,receipt) "
                "SELECT :s,gen_random_uuid(),'k',1,'e'||g,'l','f','',0,'stored','{}' FROM generate_series(1,5000) g"),
                {"s": snapshot})
            await conn.execute(text("ANALYZE archive_item_work"))
            plan = "\n".join((await conn.execute(text(
                "EXPLAIN UPDATE archive_item_work SET copy_task_id=NULL WHERE copy_task_id=:t"),
                {"t": uuid4()})).scalars())
            valid = (await conn.execute(text(
                "SELECT indexrelid::regclass::text FROM pg_index WHERE indisvalid AND indexrelid IN "
                "(to_regclass('ix_archive_item_copy_task'), to_regclass('ix_copy_workflow_prunable'))"))).scalars().all()
        assert sorted(valid) == ["ix_archive_item_copy_task", "ix_copy_workflow_prunable"]
        assert "ix_archive_item_copy_task" in plan, plan

        # 0039: the Recovery anchor stamp column and its valid partial index.
        async with engine.begin() as conn:
            stamp = await conn.scalar(text(
                "SELECT data_type FROM information_schema.columns WHERE table_name='snapshots' "
                "AND column_name='inventory_stamp' AND table_schema=current_schema()"))
            index = (await conn.execute(text(
                "SELECT indisvalid, pg_get_expr(indpred, indrelid) FROM pg_index "
                "WHERE indexrelid = to_regclass('ix_snapshots_inventory_stamp')"))).one()
        assert stamp == "smallint"
        assert index == (True, "(inventory_stamp IS NOT NULL)")

        # 0040: chat attachment same-bytes lookup index, valid.
        async with engine.begin() as conn:
            content = await conn.scalar(text(
                "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass('ix_chat_blob_objects_content')"))
        assert content is True

        # 0041: OneDrive-linked chat blob path index, valid and partial.
        async with engine.begin() as conn:
            external = (await conn.execute(text(
                "SELECT indisvalid, pg_get_expr(indpred, indrelid) FROM pg_index "
                "WHERE indexrelid = to_regclass('ix_chat_blob_objects_external_path')"))).one()
        assert external[0] is True and "chat-catalogue/v1/%" in external[1]

        # 0042: OneDrive-linked chat blob source resource, nullable (existing rows read the default store).
        async with engine.begin() as conn:
            nullable = await conn.scalar(text(
                "SELECT is_nullable FROM information_schema.columns "
                "WHERE table_name = 'chat_blob_objects' AND column_name = 'source_resource_id'"))
        assert nullable == "YES"

        # 0043: the chat catalogue NOT NULL columns keep the server defaults a fresh install has.
        async with engine.begin() as conn:
            default = await conn.scalar(text(
                "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef d JOIN pg_attribute a "
                "ON a.attrelid = d.adrelid AND a.attnum = d.adnum "
                "WHERE d.adrelid = 'chat_blob_objects'::regclass AND a.attname = 'state'"))
        assert default == "'STAGING'::character varying"
    finally:
        await engine.dispose()
        async with admin.connect() as conn:
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        await admin.dispose()


async def _tables(engine):
    async with engine.connect() as conn:
        return (await conn.execute(text("SELECT tablename FROM pg_tables WHERE schemaname='public'"))).scalars().all()
