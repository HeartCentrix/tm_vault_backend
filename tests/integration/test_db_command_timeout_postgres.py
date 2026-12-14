"""L6a: the app engine bounds every statement client-side (DB_COMMAND_TIMEOUT_S); the schema
bootstrap and alembic migrations, whose index builds legitimately run long, are not bounded."""
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]


def _run(env, *args):
    return subprocess.run([sys.executable, *args], cwd=ROOT, env=env, capture_output=True, text=True, timeout=600)


def _url():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires an explicitly disposable PostgreSQL database")
    return url


def test_app_engine_statement_times_out():
    env = {**os.environ, "DATABASE_URL": _url(), "DB_SCHEMA": "public", "DB_PGBOUNCER": "false",
           "DB_COMMAND_TIMEOUT_S": "1"}
    out = _run(env, "-c",
               "import asyncio\nfrom sqlalchemy import text\nfrom shared.database import engine\n"
               "async def m():\n"
               "    async with engine.connect() as c:\n"
               "        try:\n"
               "            await c.execute(text('SELECT pg_sleep(5)'))\n"
               "            print('NO-TIMEOUT')\n"
               "        except TimeoutError:\n"
               "            print('TIMED-OUT')\n"
               "asyncio.run(m())")
    assert "TIMED-OUT" in out.stdout, out.stdout + out.stderr


async def test_bootstrap_and_migrations_are_not_bounded():
    url = _url()
    name = "cmdto_" + uuid4().hex[:12]
    admin = create_async_engine(url, isolation_level="AUTOCOMMIT", connect_args={"statement_cache_size": 0})
    async with admin.connect() as conn:
        await conn.execute(text(f'CREATE DATABASE "{name}"'))
    try:
        # 1 ms would fail almost any statement if the bound reached these connections.
        env = {**os.environ, "DATABASE_URL": make_url(url).set(database=name).render_as_string(hide_password=False),
               "DB_SCHEMA": "public", "DB_PGBOUNCER": "false", "DB_COMMAND_TIMEOUT_S": "0.001"}
        for args in (("-c", "import asyncio\nfrom shared.database import init_db\nasyncio.run(init_db())"),
                     ("-m", "alembic", "stamp", "0006"), ("-m", "alembic", "upgrade", "head")):
            r = _run({**env, "DB_SCHEMA_MODE": "bootstrap"} if args[0] == "-c" else env, *args)
            assert r.returncode == 0, r.stdout + r.stderr
    finally:
        async with admin.connect() as conn:
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        await admin.dispose()
