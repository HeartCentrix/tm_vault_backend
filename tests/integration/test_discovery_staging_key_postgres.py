"""Discovery stages rows with INSERT ... ON CONFLICT (run_id, tenant_id, resource_type, external_id), which
needs a unique key on those columns. 20260616_0004 adds it, but a fresh install (bootstrap init_db, stamp
0006, upgrade head) never runs a revision before 0006, and bootstrap built only a non-unique index: every
discovery scope failed "no unique or exclusion constraint matching the ON CONFLICT specification" and a
fresh tenant discovered 0 resources (live, build 29a427b). 5b00dad installs have the same gap."""
import importlib.util
import os
import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
# The discovery worker's statement, verbatim (its module imports the whole worker).
STAGE_SQL = re.search(r'STAGE_INSERT_STMT = text\(\s*"""(.*?)"""', (ROOT / "workers/discovery-worker/main.py").read_text(),
                      re.S).group(1)
KEYS = """SELECT count(*) FROM pg_index i WHERE i.indrelid = to_regclass('resource_discovery_staging') AND i.indisunique
          AND NOT i.indisprimary"""


def _url():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires an explicitly disposable PostgreSQL database")
    return url


def _run(env, *args):
    result = subprocess.run([sys.executable, *args], cwd=ROOT, env=env, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout + result.stderr


def _upgrade_0045(conn):
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    [path] = (ROOT / "alembic/versions").glob("0045_*.py")
    spec = importlib.util.spec_from_file_location("migration_0045", path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    context = MigrationContext.configure(conn)
    with Operations.context(context), context.begin_transaction():
        migration.upgrade()


def _row(tenant, run, name):
    return {"run_id": run, "tenant_id": tenant, "resource_type": "MAILBOX", "external_id": "ext-1",
            "display_name": name, "email": None, "metadata": "{}", "resource_status": "DISCOVERED",
            "resource_hash": None, "azure_subscription_id": None, "azure_resource_group": None,
            "azure_region": None, "discovered_at": datetime.utcnow()}


async def test_fresh_install_stages_discovery_rows():
    url = _url()
    name = "fresh_stage_" + uuid4().hex[:10]
    db_url = make_url(url).set(database=name).render_as_string(hide_password=False)
    admin = create_async_engine(url, isolation_level="AUTOCOMMIT", connect_args={"statement_cache_size": 0})
    async with admin.connect() as conn:
        await conn.execute(text(f'CREATE DATABASE "{name}"'))
    try:
        env = {**os.environ, "DATABASE_URL": db_url, "DB_SCHEMA": "public", "DB_PGBOUNCER": "false"}
        # Exactly the migrate job's FRESH arm.
        _run({**env, "DB_SCHEMA_MODE": "bootstrap"}, "-c",
             "import asyncio\nfrom shared.database import init_db\nasyncio.run(init_db())")
        _run(env, "-m", "alembic", "stamp", "0006")
        _run(env, "-m", "alembic", "upgrade", "head")
        engine = create_async_engine(db_url, poolclass=NullPool, connect_args={"statement_cache_size": 0})
        try:
            async with engine.begin() as conn:
                org = await conn.scalar(text("INSERT INTO organizations (id, name, slug) VALUES "
                                             "(gen_random_uuid(), 'o', :s) RETURNING id"), {"s": uuid4().hex})
                tenant = await conn.scalar(text("INSERT INTO tenants (id, org_id, type, display_name) VALUES "
                                                "(gen_random_uuid(), :o, 'M365', 't') RETURNING id"), {"o": org})
                run = await conn.scalar(text("INSERT INTO discovery_runs (id, tenant_id, status) VALUES "
                                             "(gen_random_uuid(), :t, 'RUNNING') RETURNING id"), {"t": tenant})
                for display in ("first", "second"):
                    await conn.execute(text(STAGE_SQL.replace(":metadata", "CAST(:metadata AS jsonb)")),
                                       _row(tenant, run, display))
                staged = (await conn.execute(text(
                    "SELECT display_name FROM resource_discovery_staging WHERE run_id = :r"), {"r": run})).scalars().all()
                assert staged == ["second"]
                # 0045 again on a database that has the key: nothing changes.
                await conn.run_sync(_upgrade_0045)
                assert await conn.scalar(text(KEYS)) == 1
                assert await conn.scalar(text("SELECT to_regclass('idx_discovery_stage_lookup')")) is None
        finally:
            await engine.dispose()
    finally:
        async with admin.connect() as conn:
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        await admin.dispose()


async def test_0045_collapses_duplicates_and_keys_a_table_without_the_key():
    # The 0006 bootstrap / 5b00dad shape: non-unique idx_discovery_stage_lookup, duplicates possible.
    schema = "stage_key_" + uuid4().hex[:10]
    engine = create_async_engine(_url(), poolclass=NullPool,
                                 connect_args={"server_settings": {"search_path": schema}, "statement_cache_size": 0})
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
            await conn.execute(text("""CREATE TABLE resource_discovery_staging (id BIGSERIAL PRIMARY KEY, run_id UUID,
                tenant_id UUID NOT NULL, resource_type VARCHAR NOT NULL, external_id VARCHAR NOT NULL,
                display_name VARCHAR NOT NULL)"""))
            await conn.execute(text("CREATE INDEX idx_discovery_stage_lookup ON resource_discovery_staging "
                                    "(run_id, tenant_id, resource_type, external_id)"))
            run, tenant = uuid4(), uuid4()
            for ext, display in (("a", "old"), ("a", "new"), ("b", "only")):
                await conn.execute(text("INSERT INTO resource_discovery_staging (run_id, tenant_id, resource_type, "
                                        "external_id, display_name) VALUES (:r, :t, 'MAILBOX', :e, :d)"),
                                   {"r": run, "t": tenant, "e": ext, "d": display})
            for _ in range(2):  # idempotent
                await conn.run_sync(_upgrade_0045)
                assert sorted((await conn.execute(text(
                    "SELECT external_id, display_name FROM resource_discovery_staging"))).all()) == [("a", "new"), ("b", "only")]
                assert await conn.scalar(text(KEYS)) == 1
                assert await conn.scalar(text("SELECT to_regclass('idx_discovery_stage_lookup')")) is None
                assert await conn.scalar(text("SELECT count(*) FROM pg_constraint WHERE conname = 'uq_staging_run_resource' "
                                              "AND connamespace = to_regnamespace(current_schema())")) == 1
            await conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
    finally:
        await engine.dispose()
