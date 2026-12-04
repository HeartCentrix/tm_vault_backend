"""Boot-time schema sync must stay trivial and non-blocking.

``init_db`` runs on EVERY service boot (alert/auth/report/search/
resource/snapshot services, azure-workload + discovery workers,
backup-scheduler) and runs its whole index batch inside ONE
``engine.begin()`` with ``SET LOCAL lock_timeout = '2000ms'`` /
``statement_timeout = '30000ms'`` and NO per-statement savepoint
(shared/database.py::_execute_batch). So one slow DDL statement does
not just fail itself — it aborts the transaction, silently reverting
every later index, the savepointed ALTERs and ``create_all``, while the
outer handler's ``wait_for_schema_ready`` still reports success because
the required tables/columns already exist.

``snapshot_items`` is PARTITION BY HASH (snapshot_id) with 16
partitions and is sized for hundreds of millions of rows; a
non-concurrent index build there takes SHARE on the parent and every
partition (blocking worker INSERTs) and cannot finish inside 30s. This
repo already ate one production freeze from boot DDL on that table (see
``_prune_existing_add_columns``: ALTER TABLE ADD COLUMN IF NOT EXISTS
took AccessExclusiveLock and ABBA-deadlocked worker INSERTs on every
boot, crash-looping snapshot-service 2026-07-20/21).

Big-table index builds therefore belong in an alembic migration + a DBA
runbook (``CREATE INDEX CONCURRENTLY`` per partition, outside any
transaction), never in the boot path.
"""
from __future__ import annotations

import asyncio
import os
import re

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

import pytest

import shared.database as db_mod


class _FakeResult:
    def __init__(self, value=None, rows=()):
        self._value = value
        self._rows = list(rows)

    def scalar(self):
        return self._value

    def all(self):
        return list(self._rows)

    def first(self):
        return self._rows[0] if self._rows else None


class _FakeConn:
    """Records every statement init_db issues; answers catalog probes
    as 'already there' so the boot path runs to completion."""

    def __init__(self, log):
        self.log = log

    async def execute(self, stmt, params=None):
        sql = " ".join(str(stmt).split())
        self.log.append(sql)
        if "pg_try_advisory_xact_lock" in sql:
            return _FakeResult(value=True)
        if "to_regclass" in sql or "SELECT EXISTS" in sql:
            return _FakeResult(value=True)
        if "information_schema.columns" in sql:
            return _FakeResult(rows=[])
        return _FakeResult()

    async def run_sync(self, fn, *a, **kw):
        # Base.metadata.create_all — must NOT touch a real DB here.
        return None


class _Ctx:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class _FakeEngine:
    def __init__(self):
        self.statements = []

    def begin(self):
        return _Ctx(_FakeConn(self.statements))

    def connect(self):
        return _Ctx(_FakeConn(self.statements))


def _boot_statements(monkeypatch):
    monkeypatch.setenv("DB_SCHEMA_MODE", "bootstrap")
    fake = _FakeEngine()
    monkeypatch.setattr(db_mod, "engine", fake)

    async def _noop(*a, **kw):
        return None

    # Tail helpers that would reach a real DB / storage backend.
    monkeypatch.setattr(db_mod, "_seed_preset_policies_for_existing_tenants", _noop)
    import shared.storage_bootstrap as sb
    monkeypatch.setattr(sb, "ensure_storage_bootstrap", _noop)

    asyncio.run(db_mod.init_db())
    return fake.statements


_CREATE_INDEX = re.compile(r"^\s*CREATE\s+(UNIQUE\s+)?INDEX", re.IGNORECASE)


def test_boot_ddl_never_builds_an_index_on_snapshot_items_blob_path(monkeypatch):
    """A blob_path index on the 16-partition snapshot_items table cannot
    be built inside init_db's 2s-lock / 30s-statement transaction. It
    would abort the transaction on every boot, silently reverting the
    rest of schema sync AND queueing a write-blocking lock on the
    hottest table in the product. It belongs to alembic + the DBA
    runbook only."""
    statements = _boot_statements(monkeypatch)

    offenders = [
        s for s in statements
        if _CREATE_INDEX.match(s) and "snapshot_items" in s and "blob_path" in s
    ]
    assert offenders == [], (
        "init_db issues big-table index DDL on snapshot_items(blob_path) at "
        f"boot: {offenders}"
    )

    # Anti-neuter: the pre-existing index batch must still be there, so
    # this can't be satisfied by emptying index_statements.
    assert any(
        "idx_snapshot_items_tenant_checksum" in s for s in statements
    ), "boot schema sync stopped issuing its pre-existing index batch"


def test_boot_ddl_issues_no_concurrent_index_build(monkeypatch):
    """The other wrong fix: CREATE INDEX CONCURRENTLY cannot run inside
    a transaction block at all (and Postgres rejects it outright on a
    partitioned parent), so smuggling it into init_db's batch turns a
    slow boot into a guaranteed failed one."""
    statements = _boot_statements(monkeypatch)

    offenders = [s for s in statements if "CONCURRENTLY" in s.upper()]
    assert offenders == [], (
        f"CONCURRENTLY inside init_db's transaction: {offenders}"
    )


def test_runtime_boot_only_verifies_schema(monkeypatch):
    from unittest.mock import AsyncMock
    monkeypatch.delenv('DB_SCHEMA_MODE', raising=False)
    ready = AsyncMock(return_value=True)
    monkeypatch.setattr(db_mod, 'verify_runtime_schema', ready, raising=False)
    fake = _FakeEngine()
    monkeypatch.setattr(db_mod, 'engine', fake)
    asyncio.run(db_mod.init_db())
    ready.assert_awaited_once()
    assert fake.statements == []


def test_runtime_boot_rejects_missing_schema(monkeypatch):
    from unittest.mock import AsyncMock
    import pytest
    monkeypatch.setenv('DB_SCHEMA_MODE', 'verify')
    monkeypatch.setattr(db_mod, 'verify_runtime_schema', AsyncMock(return_value=False), raising=False)
    with pytest.raises(RuntimeError, match='schema.*incomplete'):
        asyncio.run(db_mod.init_db())


def test_boot_ddl_creates_the_activity_rollup_lookup_indexes(monkeypatch):
    """create_all/bootstrap databases need the same lookups migration 0020 builds concurrently:
    without them the Activity rollup nest-loops snapshots/partitions per batch (TM catalogue #20)."""
    statements = _boot_statements(monkeypatch)
    for name, table in (("ix_snapshots_job_id", "snapshots (job_id)"),
                        ("ix_snapshot_partitions_job_id", "snapshot_partitions (job_id)"),
                        ("ix_jobs_spec_batch_id", "jobs ((COALESCE((spec)::jsonb ->> 'batch_id', '')))")):
        assert any(f"CREATE INDEX IF NOT EXISTS {name} ON {table}" in s for s in statements), name


def test_boot_ddl_creates_the_snapshots_resource_history_index(monkeypatch):
    """Every prior lookup filters snapshots by resource_id and orders by created_at; migration 0031
    builds this index concurrently, bootstrap databases need it too."""
    statements = _boot_statements(monkeypatch)
    assert any("CREATE INDEX IF NOT EXISTS ix_snapshots_resource_created ON snapshots (resource_id, created_at)"
               in s for s in statements)


def test_boot_ddl_creates_the_recovery_list_indexes(monkeypatch):
    """The Recovery list pages root resources by (display_name, id) and probes each for a restore
    point; migration 0032 builds both indexes concurrently, bootstrap databases need them too."""
    statements = _boot_statements(monkeypatch)
    assert any("CREATE INDEX IF NOT EXISTS ix_resources_recovery_list ON resources (tenant_id, display_name, id) "
               "WHERE parent_resource_id IS NULL AND status <> 'ARCHIVED'" in s for s in statements)
    assert any("CREATE INDEX IF NOT EXISTS ix_snapshots_restore_points ON snapshots (resource_id) "
               "WHERE status IN ('COMPLETED', 'PARTIAL')" in s for s in statements)


def test_boot_ddl_creates_the_history_lookup_and_foreign_key_indexes(monkeypatch):
    """Migration 0034 builds these concurrently; bootstrap databases need them too, with the same
    literal predicates the lookups spell."""
    statements = _boot_statements(monkeypatch)
    for index in ("ix_snapshots_resource_prior ON snapshots (resource_id, completed_at) "
                  "WHERE status IN ('COMPLETED','PARTIAL') AND (item_count > 0 OR bytes_total > 0)",
                  "ix_snapshots_resource_full ON snapshots (resource_id, created_at) "
                  "WHERE status IN ('COMPLETED','PARTIAL') AND reuse_of_snapshot_id IS NULL "
                  "AND reuse_chain_root_id IS NULL",
                  "ix_archive_item_receipt ON archive_item_work (receipt_item_id) WHERE receipt_item_id IS NOT NULL",
                  "ix_archive_item_copy_task ON archive_item_work (copy_task_id) WHERE copy_task_id IS NOT NULL",
                  "ix_chat_capture_attempts_chat ON chat_capture_attempts (tenant_id, chat_id, created_at)",
                  "ix_chat_capture_attempts_staged_inventory ON chat_capture_attempts (staged_inventory_id)",
                  "ix_snapshot_chat_inventories_attempt ON snapshot_chat_inventories (capture_attempt_id)",
                  "ix_copy_task_resource_live ON copy_work_tasks (resource_queue_key) "
                  "WHERE state IN ('READY','RUNNING')"):
        assert any("CREATE INDEX IF NOT EXISTS " + index in s for s in statements), index


def test_boot_ddl_creates_the_work_history_prune_indexes(monkeypatch):
    """Migration 0035 builds these concurrently; bootstrap databases need them too. Without the
    first, every pruned copy task's ON DELETE SET NULL scans all of archive_item_work."""
    statements = _boot_statements(monkeypatch)
    for index in ("ix_archive_item_copy_task ON archive_item_work (copy_task_id) WHERE copy_task_id IS NOT NULL",
                  "ix_copy_workflow_prunable ON copy_workflows (completed_at) "
                  "WHERE state = 'COMPLETED' AND NOT parent_settle_pending"):
        assert any("CREATE INDEX IF NOT EXISTS " + index in s for s in statements), index


def test_boot_ddl_creates_the_chat_blob_content_index(monkeypatch):
    """Migration 0040 builds it concurrently; bootstrap databases need it for attachment reuse."""
    statements = _boot_statements(monkeypatch)
    assert any("CREATE INDEX IF NOT EXISTS ix_chat_blob_objects_content ON chat_blob_objects (tenant_id, sha256)" in s
               for s in statements)


def test_boot_ddl_creates_the_chat_blob_external_path_index(monkeypatch):
    """Migration 0041 builds it concurrently; bootstrap databases need it for the blob delete guard."""
    statements = _boot_statements(monkeypatch)
    assert any("CREATE INDEX IF NOT EXISTS ix_chat_blob_objects_external_path ON chat_blob_objects (path) "
               "WHERE path NOT LIKE 'chat-catalogue/v1/%'" in s for s in statements)


def test_boot_ddl_adds_the_chat_blob_source_resource(monkeypatch):
    """Migration 0042 adds it; bootstrapped databases need it for OneDrive-linked chat reads."""
    statements = _boot_statements(monkeypatch)
    assert any("ALTER TABLE chat_blob_objects ADD COLUMN IF NOT EXISTS source_resource_id UUID" in s
               for s in statements)


def test_boot_ddl_adds_the_inventory_stamp_and_its_index(monkeypatch):
    """Migration 0039 adds snapshots.inventory_stamp and builds its partial index concurrently;
    bootstrap databases need both, with the literal predicate restore_point spells."""
    statements = _boot_statements(monkeypatch)
    assert any("ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS inventory_stamp SMALLINT" in s for s in statements)
    assert any("CREATE INDEX IF NOT EXISTS ix_snapshots_inventory_stamp ON snapshots (resource_id, created_at) "
               "WHERE inventory_stamp IS NOT NULL" in s for s in statements)
