"""Guards for migrations that touch hot tables during an online upgrade (sync alembic connection).

A DDL statement waiting for its table lock queues every later reader/writer behind it, so one
idle-in-transaction session can stall the whole fleet. lock_timeout() bounds that wait
(MIGRATION_LOCK_TIMEOUT, default 10s) and fails with what the operator should do.
"""
import asyncio
import os
from contextlib import contextmanager

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError


@contextmanager
def lock_timeout(conn, what):
    timeout = os.environ.get("MIGRATION_LOCK_TIMEOUT", "10s")
    previous = conn.scalar(text("SELECT current_setting('lock_timeout')"))
    conn.execute(text("SELECT set_config('lock_timeout', :t, true)"), {"t": timeout})
    try:
        yield
    except DBAPIError as exc:
        if "lock timeout" not in str(exc):
            raise
        raise RuntimeError(
            f"{what}: table lock not granted within MIGRATION_LOCK_TIMEOUT={timeout}. Nothing was "
            "changed by this step; re-run the migration. Before retrying, look for sessions holding "
            "locks, usually idle in transaction: SELECT pid, state, xact_start, left(query, 80) FROM "
            "pg_stat_activity WHERE state LIKE 'idle in transaction%' OR wait_event_type = 'Lock'; "
            "end them (pg_terminate_backend(pid)) or retry in a quieter window / raise MIGRATION_LOCK_TIMEOUT."
        ) from exc
    conn.execute(text("SELECT set_config('lock_timeout', :t, true)"), {"t": previous})


def require_valid_index(conn, name, revision):
    """CREATE INDEX CONCURRENTLY IF NOT EXISTS keeps an INVALID index an interrupted build left."""
    if conn.scalar(text("SELECT NOT indisvalid FROM pg_index WHERE indexrelid = to_regclass(:n)"), {"n": name}):
        raise RuntimeError(
            f"Index {name} exists but is INVALID (an earlier concurrent build was interrupted). "
            f"Run: DROP INDEX CONCURRENTLY {name}; then re-run migration {revision}."
        )


# Non-idle client backends of the migrating role in this database whose transaction (or statement)
# began more than :s seconds ago, other than the caller.
_STALE = """SELECT pid, state, extract(epoch FROM now() - coalesce(xact_start, query_start))::int,
    left(query, 120) FROM pg_stat_activity
    WHERE datname = current_database() AND usename = current_user AND pid <> pg_backend_pid()
      AND backend_type = 'client backend' AND state IS DISTINCT FROM 'idle'
      AND coalesce(xact_start, query_start) < now() - make_interval(secs => :s)"""


async def cancel_stale_app_backends(conn, older_than_s, grace_s, log=print):
    """Before an online upgrade: a worker killed at SIGTERM leaves its statement running server-side
    (pgbouncer keeps the server connection), and every CREATE INDEX CONCURRENTLY then waits for it.
    Cancel those statements, wait grace_s, terminate what is still there. Returns [(pid, action)]."""
    stale = (await conn.execute(text(_STALE), {"s": older_than_s})).all()
    for pid, state, age, query in stale:
        log(f"tmvault-migrate: cancelling backend {pid} ({state}, {age}s): {query!r}")
        await conn.execute(text("SELECT pg_cancel_backend(:p)"), {"p": pid})
    if not stale:
        return []
    await asyncio.sleep(grace_s)
    await conn.execute(text("SELECT pg_stat_clear_snapshot()"))  # else this transaction re-reads its first view
    left = {r[0] for r in (await conn.execute(text(_STALE), {"s": older_than_s})).all()}
    for pid in left & {r[0] for r in stale}:
        log(f"tmvault-migrate: backend {pid} survived cancel; terminating")
        await conn.execute(text("SELECT pg_terminate_backend(:p, 5000)"), {"p": pid})
    return [(r[0], "terminated" if r[0] in left else "cancelled") for r in stale]
