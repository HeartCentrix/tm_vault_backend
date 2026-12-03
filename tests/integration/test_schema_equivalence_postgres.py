"""Taylor Morrison upgrades from the frozen 0006 bootstrap schema; a greenfield install runs the
tmvault-migrate FRESH arm (bootstrap init_db, stamp 0006, upgrade head). Both must end with the
same schema: tables, columns, indexes, constraints, triggers, functions, enums, extensions."""
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/tm_0006_bootstrap_schema.sql"

# Every row of every category below, keyed so a renamed/retyped object shows on both sides.
CATALOG = {
    "relation": """SELECT c.relname, c.relkind::text, c.relispartition::text FROM pg_class c
        WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p','v','m','S')""",
    "column": """SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull::text,
        coalesce(pg_get_expr(d.adbin, d.adrelid), '') FROM pg_attribute a
        JOIN pg_class c ON c.oid=a.attrelid AND c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p','v','m')
        LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
        WHERE a.attnum>0 AND NOT a.attisdropped""",
    "index": """SELECT i.indexrelid::regclass::text, pg_get_indexdef(i.indexrelid), i.indisvalid::text,
        i.indisunique::text FROM pg_index i JOIN pg_class c ON c.oid=i.indrelid
        WHERE c.relnamespace='public'::regnamespace""",
    "constraint": """SELECT conrelid::regclass::text, conname, contype::text, pg_get_constraintdef(oid),
        convalidated::text FROM pg_constraint WHERE connamespace='public'::regnamespace AND conrelid<>0""",
    "trigger": """SELECT tgrelid::regclass::text, tgname, pg_get_triggerdef(oid), tgenabled::text
        FROM pg_trigger WHERE NOT tgisinternal""",
    "function": """SELECT proname, pg_get_function_identity_arguments(oid), pg_get_function_result(oid),
        md5(prosrc) FROM pg_proc p WHERE pronamespace='public'::regnamespace AND NOT EXISTS (
        SELECT 1 FROM pg_depend WHERE classid='pg_proc'::regclass AND objid=p.oid AND deptype='e')""",  # extensions: own row
    "enum": """SELECT t.typname, string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder) FROM pg_type t
        JOIN pg_enum e ON e.enumtypid=t.oid WHERE t.typnamespace='public'::regnamespace GROUP BY t.typname""",
    "extension": "SELECT extname FROM pg_extension",
}

# (category, side, row) -> why it is harmless. side: "fresh" = only on fresh, "tm" = only on TM.
ALLOWED = {
    ("extension", "fresh", ("pgcrypto",)):
        "TM's database has it from deploy/taylor-morrison/k8s/01-db-bootstrap.sql, but the fixture is a "
        "pg_dump --schema=public, which never dumps extensions. No runtime SQL calls a pgcrypto function "
        "(gen_random_uuid is built in since PostgreSQL 13).",
}
# Same index (name, validity, uniqueness) on both sides; only the predicate's spelling differs. The
# fixture's pg_dump deparse `col::text = ANY ((ARRAY['A'::varchar])::text[])`, reloaded, is stored as
# `ARRAY[('A'::varchar)::text]`: the identical predicate. TM's live database, built by init_db from
# `WHERE col IN ('A', ...)`, stores the fresh spelling.
RESPELLED_INDEXES = {"idx_snapshot_items_chat_created", "idx_snapshot_items_parent_ext",
                     "ix_onedrive_file_retries_ready", "ix_snap_partition_claim",
                     "ix_snapshot_partitions_inprog_lease"}


def _run(env, *args):
    result = subprocess.run([sys.executable, *args], cwd=ROOT, env=env, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


async def _catalog(db_url):
    engine = create_async_engine(db_url, poolclass=NullPool, connect_args={"statement_cache_size": 0})
    try:
        async with engine.connect() as conn:
            return {k: {tuple(r) for r in (await conn.execute(text(q))).all()} for k, q in CATALOG.items()}
    finally:
        await engine.dispose()


def _diff(fresh, tm):
    out = []
    for cat in CATALOG:
        only = {"fresh": fresh[cat] - tm[cat], "tm": tm[cat] - fresh[cat]}
        if cat == "index":
            same = {(r[0], r[2], r[3]) for r in only["fresh"]} & {(r[0], r[2], r[3]) for r in only["tm"]}
            only = {side: {r for r in rows if not (r[0] in RESPELLED_INDEXES and (r[0], r[2], r[3]) in same)}
                    for side, rows in only.items()}
        out += [(cat, side, row) for side, rows in only.items() for row in sorted(rows)
                if (cat, side, row) not in ALLOWED]
    return out


async def test_tm_0006_upgrade_matches_fresh_install_schema():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires an explicitly disposable PostgreSQL database")
    tag = uuid4().hex[:10]
    names = {"fresh": f"tmv6_seq_fresh_{tag}", "tm": f"tmv6_seq_tm_{tag}"}
    urls = {k: make_url(url).set(database=n).render_as_string(hide_password=False) for k, n in names.items()}
    admin = create_async_engine(url, isolation_level="AUTOCOMMIT", connect_args={"statement_cache_size": 0})
    try:
        async with admin.connect() as conn:
            for n in names.values():
                await conn.execute(text(f'CREATE DATABASE "{n}"'))
        envs = {k: {**os.environ, "DATABASE_URL": u, "DB_SCHEMA": "public", "DB_PGBOUNCER": "false"}
                for k, u in urls.items()}
        # Fresh: exactly the migrate job's FRESH arm.
        _run({**envs["fresh"], "DB_SCHEMA_MODE": "bootstrap"}, "-c",
             "import asyncio\nfrom shared.database import init_db\nasyncio.run(init_db())")
        # TM: the frozen production schema at 0006.
        engine = create_async_engine(urls["tm"], poolclass=NullPool, connect_args={"statement_cache_size": 0})
        try:
            async with engine.connect() as conn:
                raw = await conn.get_raw_connection()
                await raw.driver_connection.execute(FIXTURE.read_text())
        finally:
            await engine.dispose()
        for env in envs.values():
            _run(env, "-m", "alembic", "stamp", "0006")
            _run(env, "-m", "alembic", "upgrade", "head")
        drift = _diff(await _catalog(urls["fresh"]), await _catalog(urls["tm"]))
        assert drift == [], "\n".join(map(repr, drift))
    finally:
        async with admin.connect() as conn:
            for n in names.values():
                await conn.execute(text(f'DROP DATABASE IF EXISTS "{n}" WITH (FORCE)'))
        await admin.dispose()
