"""0047 on Postgres: an existing shared / room mailbox account's USER_MAIL / USER_CALENDAR stop backing
the mailbox up a second time (the Tier-1 row covers them), contacts and real users are untouched, an
account protected without its mailbox row keeps backing up, and a second run changes nothing. The
Protection scope rule (shared.models.MAILBOX_ACCOUNT_SCOPE_SQL) runs on the same rows."""
import importlib.util
import os
import uuid
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]


def _migrate(conn):
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    spec = importlib.util.spec_from_file_location("m0047", ROOT / "alembic/versions/0047_mailbox_account_dedupe.py")
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    context = MigrationContext.configure(conn)
    with Operations.context(context):
        with context.begin_transaction():
            migration.upgrade()


async def test_0047_stops_the_second_mailbox_copy_and_the_scope_counts_each_mailbox_once():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires an explicitly disposable PostgreSQL database")
    from shared.models import MAILBOX_ACCOUNT_SCOPE_SQL
    name = "mbxacct_" + uuid.uuid4().hex[:12]
    engine = create_async_engine(url, connect_args={"statement_cache_size": 0,
                                                    "server_settings": {"search_path": name}})
    t = uuid.uuid4()
    rows = []   # (key, type, external_id, parent key, policy, archived)

    def add(key, rtype, ext, parent=None, policy=None, archived=False):
        rows.append((key, rtype, ext, parent, policy, archived))

    add("shared", "SHARED_MAILBOX", "acct-s", policy="p")
    add("s_user", "ENTRA_USER", "acct-s", policy="p")
    for kid in ("USER_MAIL", "USER_CALENDAR", "USER_CONTACTS"):
        add("s_" + kid, kid, "acct-s:" + kid, parent="s_user", policy="p")
    add("legacy", "SHARED_MAILBOX", "acct-l")             # mailbox row never protected...
    add("l_user", "ENTRA_USER", "acct-l", policy="p")      # ...only its account is
    add("l_USER_MAIL", "USER_MAIL", "acct-l:mail", parent="l_user", policy="p")
    add("person", "ENTRA_USER", "acct-p", policy="p")
    add("p_USER_MAIL", "USER_MAIL", "acct-p:mail", parent="person", policy="p")
    ids = {r[0]: uuid.uuid4() for r in rows}
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{name}"'))
            await conn.execute(text(
                "CREATE TABLE resources (id uuid PRIMARY KEY, tenant_id uuid, type text, status text, "
                "external_id text, parent_resource_id uuid, sla_policy_id text, archived_at timestamp, "
                "metadata json)"))
            for key, rtype, ext, parent, policy, archived in rows:
                await conn.execute(text(
                    "INSERT INTO resources VALUES (:id, :t, :ty, 'DISCOVERED', :ext, :par, :pol, "
                    "CASE WHEN :arch THEN now() END, '{\"user_id\": \"u\"}')"),
                    {"id": ids[key], "t": t, "ty": rtype, "ext": ext, "par": ids.get(parent), "pol": policy,
                     "arch": archived})
        for _ in range(2):
            async with engine.connect() as conn:
                await conn.run_sync(_migrate)
                await conn.commit()

        async with engine.connect() as conn:
            got = {k: (r[0], r[1]) for k, r in [
                (k, (await conn.execute(text("SELECT status, metadata::jsonb FROM resources WHERE id = :i"),
                                        {"i": ids[k]})).one())
                for k in ("s_USER_MAIL", "s_USER_CALENDAR", "s_USER_CONTACTS", "l_USER_MAIL", "p_USER_MAIL")]}
            users = (await conn.execute(text(
                f"SELECT count(*) FROM resources r WHERE r.type = 'ENTRA_USER' AND "
                f"{MAILBOX_ACCOUNT_SCOPE_SQL.format(a='r')}"))).scalar()
        assert got["s_USER_MAIL"] == ("INACCESSIBLE", {"user_id": "u", "covered_by_mailbox": True})
        assert got["s_USER_CALENDAR"][0] == "INACCESSIBLE"
        assert got["s_USER_CONTACTS"][0] == "DISCOVERED"
        assert got["l_USER_MAIL"][0] == "DISCOVERED"
        assert got["p_USER_MAIL"] == ("DISCOVERED", {"user_id": "u"})
        assert users == 1   # the person; both mailbox accounts count under their mailbox rows
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA IF EXISTS "{name}" CASCADE'))
        await engine.dispose()
