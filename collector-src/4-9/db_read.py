"""Read the report's aggregates through a non-interactive, read-only psql session."""

import collections
import math
import os
import re
import subprocess
import threading
import time

# The deployed schema is normally tm_vault. Never take a schema name from a log or CLI.
DEPLOYED_SCHEMA = False


# One collector process, one psql client. Never retain a connection while pacing.
CONNECTIONS = threading.Lock()
LONG_READS = 300.0  # build 5: shared by the few facts queries that may run longer than 5 s (facts.collect)
DB_BUDGET = 210.0 + LONG_READS   # build 3: +60 s for the durable facts section (db_facts.json), read first
MAX_WINDOW = 420.0 + LONG_READS
MIN_GAP = 0.15
_used = 0.0
_next = 0.0
_stop = ""
_until = 0.0
_resume = 0.0
_busy_count = 0
_retries = collections.Counter()
_recovered = 0


_sessions = 0

# Keep any stricter role limits. psql variables are integer milliseconds calculated by PostgreSQL.
LIMITS = r"""SELECT
 least(5000,nullif(extract(epoch FROM current_setting('statement_timeout')::interval)*1000,0))::int AS stmt_ms,
 least(100,nullif(extract(epoch FROM current_setting('lock_timeout')::interval)*1000,0))::int AS lock_ms,
 least(3000,nullif(extract(epoch FROM current_setting('idle_in_transaction_session_timeout')::interval)*1000,0))::int AS idle_ms
\gset
"""
PRESSURE = r"""SELECT count(*) FILTER(WHERE datname IS NOT NULL) * 5 >= current_setting('max_connections')::int * 4 AS crowded,
 count(*) FILTER(WHERE datname=current_database() AND state='active' AND pid<>pg_backend_pid()
   AND wait_event_type='Lock' AND query_start < statement_timestamp()-interval '1 second')>0
 OR count(*) FILTER(WHERE datname=current_database() AND state='active' AND wait_event_type='IO')>=4 AS busy
FROM pg_catalog.pg_stat_activity
\gset
\if :crowded
\echo TM_CONNECTION_PRESSURE
\elif :busy
\echo TM_DATABASE_PRESSURE
\else
"""


def limits():
    return {
        "client_budget_s": DB_BUDGET,
        "client_elapsed_s": round(_used, 3),
        "client_launches": _sessions,
        "statement_limit_ms": 5000,
        "statement_limit_long_reads_ms": 60000,
        "lock_limit_ms": 100,
        "max_clients": 1,
        "retries": dict(_retries),
        "recovered_checks": _recovered,
        "stopped": _stop or None,
    }


def pg(sql, seconds, *, activity=False, retry_statement=False, statement_s=5):
    return attempt(sql, seconds, activity=activity, retry_statement=retry_statement, statement_s=statement_s)


def attempt(sql, seconds, *, activity, retry_statement, statement_s=5):
    """Pace reads, release psql between attempts and never turn a failed check into an empty result."""
    global _used, _next, _stop, _sessions, _until, _resume, _busy_count, _recovered
    attempts = collections.Counter()
    while True:
        with CONNECTIONS:
            now = time.monotonic()
            if not _until:
                _until = now + MAX_WINDOW
            if _stop:
                return None, _stop
            left = min(DB_BUDGET - _used, _until - now)
            if left < 0.5:
                _stop = "database_budget_exhausted"
                return None, _stop
            # Lightweight wait observations continue during table contention.
            # Other threads share a single pressure probe when the pause ends.
            if not activity and _resume >= _until:
                return None, "persistent_database_pressure"
            wake = max(_next, 0 if activity else _resume)
            if wake <= now:
                _sessions += 1
                data, status = _pg(sql, min(statement_s + 3, seconds, left), activity, statement_s)
                end = time.monotonic()
                _used += end - now
                _next = end + MIN_GAP
                if status == "ok":
                    if not activity:
                        _busy_count = 0
                    if attempts:
                        _recovered += 1
                    return data, status
                if status in ("database_pressure", "connection_pressure"):
                    if _busy_count >= 8:
                        if status == "connection_pressure":
                            _stop = "persistent_connection_pressure"
                        else:
                            _resume = _until
                        return None, "persistent_" + status
                    delay = min(20, 2 ** (_busy_count + 1))
                    _busy_count += 1
                    _resume = end + delay
                    if status == "connection_pressure":
                        _next = _resume
                elif status == "lock_timeout" and attempts[status] < 3:
                    delay = (2, 5, 10)[attempts[status]]
                elif status == "statement_timeout" and retry_statement and not attempts[status]:
                    delay = 5
                elif status == "client_timeout" and retry_statement and not attempts[status]:
                    # Permit a disconnected backend to finish its bounded statement before reconnecting.
                    _next = end + 3
                    delay = 5
                else:
                    if status == "client_timeout":
                        _next = end + 3
                    return None, status
                attempts[status] += 1
                _retries[status] += 1
                wake = end + delay
        # No open connection, transaction or client mutex during backoff.
        time.sleep(min(max(0, wake - time.monotonic()), max(0, _until - time.monotonic())))


def _pg(sql, seconds, activity, statement_s=5):
    # Inject controls in the existing read-only transaction, before the first data query.
    first, rest = sql.split("READ ONLY;\n", 1)
    if first not in ("BEGIN ", "BEGIN ISOLATION LEVEL REPEATABLE READ ") or not rest.endswith(
        "ROLLBACK;\n"
    ):
        raise ValueError("read-only transaction expected")
    fixed, body = [], rest.removesuffix("ROLLBACK;\n")
    while body.startswith("SET LOCAL "):
        line, body = body.split("\n", 1)
        fixed.append(line)
    settings = "\n".join(fixed) + "\n"
    for limit, target, variable in (
        ("statement_timeout", "5s", "stmt_ms"),
        ("lock_timeout", "100ms", "lock_ms"),
        ("idle_in_transaction_session_timeout", "3s", "idle_ms"),
    ):
        key = f"SET LOCAL {limit}='{target}';"
        if key not in settings:
            raise ValueError("missing limit")
        settings = settings.replace(key, f"SET LOCAL {limit} = :{variable};")
    if "SET LOCAL max_parallel_workers_per_gather=0;" not in settings:
        raise ValueError("parallel query not disabled")
    check = PRESSURE.replace(r"\elif :busy", r"\elif false") if activity else PRESSURE
    body = check + body + "\\endif\n"
    sql = first + "READ ONLY;\n" + LIMITS.replace("least(5000,", "least(%d," % (statement_s * 1000)) + settings + body + "ROLLBACK;\n"
    if "/* report anchor */" in sql:
        sql = sql.replace("READ ONLY;", "READ ONLY;\nSET LOCAL enable_seqscan=off;")
    if DEPLOYED_SCHEMA:
        sql = sql.replace("READ ONLY;", "READ ONLY;\nSET LOCAL search_path TO pg_catalog,tm_vault;")
    # No URI on the command line, no password prompts and no psql startup scripts.
    env = os.environ.copy()
    if not env.get("PGSERVICE") and not env.get("PGDATABASE"):
        env["PGDATABASE"] = "tmvault_prod"
    env.update(PGCONNECT_TIMEOUT="5", PGAPPNAME="tmvault-focus-49", PGCLIENTENCODING="UTF8")
    # The SQL also opens explicit READ ONLY transactions, including on pooled connections.
    try:
        proc = subprocess.run(
            ["psql", "-X", "-w", "-qAt", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=sqlstate", "-f", "-"],
            env=env,
            input=sql.encode(),
            capture_output=True,
            timeout=seconds,
        )
    except FileNotFoundError:
        return None, "psql_unavailable"
    except subprocess.TimeoutExpired:
        return None, "client_timeout"
    except OSError:
        return None, "psql_unavailable"
    if proc.returncode:
        for code, label in (
            (b"57014", "statement_timeout"),
            (b"55P03", "lock_timeout"),
            (b"42501", "permission_denied"),
            (b"58P01", "file_unavailable"),
            (b"42P01", "table_unavailable"),
            (b"42703", "column_unavailable"),
        ):
            if code in proc.stderr:
                return None, label
        return None, "connection_unavailable" if proc.returncode == 2 else "psql_failed"
    if proc.stdout.strip() == b"TM_CONNECTION_PRESSURE":
        return None, "connection_pressure"
    if proc.stdout.strip() == b"TM_DATABASE_PRESSURE":
        return None, "database_pressure"
    return proc.stdout, "ok"


def schema():
    global DEPLOYED_SCHEMA
    DEPLOYED_SCHEMA = False
    schema, status = pg(
        """BEGIN READ ONLY;
SET LOCAL statement_timeout='5s';
SET LOCAL lock_timeout='100ms';
SET LOCAL idle_in_transaction_session_timeout='3s';
SET LOCAL max_parallel_workers_per_gather=0;
SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname='tm_vault');
ROLLBACK;
""",
        10,
        activity=True,
        retry_statement=True,
    )
    if status != "ok":
        return status
    if schema.strip() not in (b"t", b"f"):
        return "unexpected_schema_response"
    DEPLOYED_SCHEMA = schema.strip() == b"t"
    return "ok"


ENUM_VALUES = set(
    """QUEUED PENDING RUNNING COMPLETED PARTIAL FAILED CANCELLED CANCELLING RETRYING
IN_PROGRESS PENDING_DELETION SKIPPED FULL INCREMENTAL PREEMPTIVE MANUAL RESUMING DRAINING READY
COMPLETE WAITING TERMINAL EXPIRED SUPERSEDED ABANDONED on""".split()
)
DATE = re.compile(r"20\d\d-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:\+00:00|Z)?")


def safe_row(row, columns, terms):
    """Only scalars, system counters, known statuses and the SQL's own categories."""
    clean = {}
    for key, value in row.items():
        if key not in columns:
            raise ValueError("unexpected output field")
        if value is None or isinstance(value, int) or (isinstance(value, float) and math.isfinite(value)):
            clean[key] = value
        elif isinstance(value, str) and (
            value in terms
            or DATE.fullmatch(value)
            or (key == "pg_version" and re.fullmatch("[0-9]{5,7}", value))
            or (key in ("http", "http_status") and re.fullmatch("[1-5][0-9]{2}", value))
            or (
                key in ("wait_event", "wait_event_type")
                and re.fullmatch("[A-Za-z][A-Za-z0-9_]{0,62}", value)
            )
        ):
            clean[key] = value
        else:
            clean[key] = "[withheld]"
    return clean
