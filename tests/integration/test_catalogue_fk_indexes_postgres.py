"""Lookups and foreign-key actions on tables that grow every run must not scan them (TM storage growth).

* archive_item_work.receipt_item_id / copy_task_id (ON DELETE SET NULL): every snapshot_items delete
  (chat overlay compaction, mail/archive replace, snapshot cascades) and every copy task cascade ran
  UPDATE archive_item_work ... WHERE fk = $1 per deleted row: a scan of the whole archive census.
* chat_capture_attempts.staged_inventory_id: every reused chat deletes its staged inventory, whose
  foreign-key check looked for referencing attempts by scanning chat_capture_attempts.
* snapshot_chat_inventories.capture_attempt_id: catalogue GC deletes attempts; the check scanned
  every snapshot's chat links.
* chat_capture_attempts by (tenant, chat): shared-capture donor and incremental-reuse lookups run
  per chat per run and scanned every attempt of every chat.

Each test counts the sequential scans of the table during the delete (pg_stat_xact_user_tables,
before vs after inside one transaction: PG14 may still hold earlier unflushed counts), or compares
buffers at small vs larger N.
"""
import json

import pytest
from sqlalchemy import event, text

from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_copy_fair_arrivals_postgres import _grow_backlog, request
from shared import chat_capture

pytestmark = pytest.mark.integration


async def _seq_scans(conn, table):
    return (await conn.execute(text("SELECT seq_scan FROM pg_stat_xact_user_tables WHERE relid = to_regclass(:t)"),
                               {"t": table})).scalar()


async def _census(store, n, *, receipt=False, tasks=()):
    """n archive_item_work rows of a fresh snapshot, each with its own snapshot_items receipt row
    and/or one of ``tasks`` as its copy task."""
    scope = await store.new_scope()
    async with store.engine.begin() as conn:
        await conn.execute(text("""
            INSERT INTO snapshot_items (id, snapshot_id, tenant_id, backend_id, external_id, item_type, name)
            SELECT md5(CAST(CAST(:sid AS uuid) AS text) || g)::uuid, :sid, :tenant, :backend, 'x' || g, 'ARCHIVE_ITEM', 'x'
              FROM generate_series(1, :n) g"""), dict(sid=scope.snapshot_id, tenant=store.tenant, backend=store.backend, n=n))
        await conn.execute(text("""
            INSERT INTO archive_item_work (snapshot_id, capture_generation, scope_key, scope_generation, external_id,
                location, folder_id, display_path, page_ordinal, state, receipt_item_id, copy_task_id, receipt)
            SELECT :sid, :sid, 'scope', 0, 'x' || g, 'archive', 'f', '', 0, 'stored',
                   CASE WHEN :receipt THEN md5(CAST(CAST(:sid AS uuid) AS text) || g)::uuid END,
                   (CAST(:tasks AS uuid[]))[1 + g % greatest(cardinality(CAST(:tasks AS uuid[])), 1)], '{}'
              FROM generate_series(1, :n) g"""), dict(sid=scope.snapshot_id, n=n, receipt=receipt, tasks=list(tasks)))
        await conn.execute(text("ANALYZE snapshot_items, archive_item_work"))
    return scope.snapshot_id


async def test_snapshot_items_delete_does_not_scan_the_archive_census(store):
    sid = await _census(store, 3000, receipt=True)
    async with store.engine.begin() as conn:
        before = await _seq_scans(conn, "archive_item_work")
        await conn.execute(text("DELETE FROM snapshot_items WHERE snapshot_id = :sid AND external_id IN ('x1','x2','x3')"),
                           {"sid": sid})
        assert await _seq_scans(conn, "archive_item_work") == before
        assert await conn.scalar(text("SELECT count(*) FROM archive_item_work WHERE receipt_item_id IS NULL")) == 3


async def test_copy_task_delete_does_not_scan_the_archive_census(store):
    task = await request(store)
    await _grow_backlog(store, task, 20)
    async with store.engine.connect() as conn:
        tasks = list((await conn.execute(text("SELECT id FROM copy_work_tasks"))).scalars())
    await _census(store, 3000, tasks=tasks)
    async with store.engine.begin() as conn:
        before = await _seq_scans(conn, "archive_item_work")
        await conn.execute(text("DELETE FROM copy_work_tasks WHERE id = ANY(:t)"), {"t": tasks})
        assert await _seq_scans(conn, "archive_item_work") == before
        assert await conn.scalar(text("SELECT count(*) FROM archive_item_work WHERE copy_task_id IS NOT NULL")) == 0


async def _attempts(store, tag, n, *, snapshot_id=None, link=False):
    """n published attempts of n other chats (each with its staged inventory), optionally linked
    to ``snapshot_id`` as that snapshot's chat inventories."""
    params = dict(tag=tag, n=n, resource=store.resource, tenant=store.tenant, backend=store.backend, sid=snapshot_id)
    async with store.engine.begin() as conn:
        await conn.execute(text("""
            INSERT INTO chat_capture_attempts (id, snapshot_id, resource_id, tenant_id, chat_id, folder_path, principal_id,
                permission_scope_hash, authentication_context_sha256, backend_id, generation, state, expires_at,
                staged_inventory_id, evidence_history, reused_inventory, created_at)
            SELECT md5(CAST(:tag AS text) || 'a' || g)::uuid, :sid, :resource, :tenant, CAST(:tag AS text) || '-chat-' || g,
                   'chats/x', 'principal-' || g % 7, repeat('a', 64), repeat('a', 64), :backend, 0, 'PUBLISHED',
                   now() + interval '1 hour', md5(CAST(:tag AS text) || 'i' || g)::uuid, '[]', false,
                   now() - make_interval(mins => g)
              FROM generate_series(1, :n) g"""), params)
        await conn.execute(text("""
            INSERT INTO chat_inventories (id, capture_attempt_id, tenant_id, chat_id, authentication_context_sha256,
                observation_hash_version, state, item_count, logical_bytes)
            SELECT md5(CAST(:tag AS text) || 'i' || g)::uuid, md5(CAST(:tag AS text) || 'a' || g)::uuid, :tenant,
                   CAST(:tag AS text) || '-chat-' || g, repeat('a', 64), 1, 'STAGING', 0, 0
              FROM generate_series(1, :n) g"""), params)
        if link:
            await conn.execute(text("""
                INSERT INTO snapshot_chat_inventories (snapshot_id, chat_id, tenant_id, inventory_id, capture_attempt_id,
                    coverage_status, started_at, finished_at, uploaded_bytes)
                SELECT :sid, CAST(:tag AS text) || '-chat-' || g, :tenant, md5(CAST(:tag AS text) || 'i' || g)::uuid,
                       md5(CAST(:tag AS text) || 'a' || g)::uuid, 'COMPLETE', now(), now(), 0
                  FROM generate_series(1, :n) g"""), params)
        await conn.execute(text("ANALYZE chat_capture_attempts, chat_inventories, snapshot_chat_inventories"))


async def test_staged_inventory_delete_does_not_scan_capture_attempts(store):
    """A reused chat points its attempt at the kept inventory and deletes the one it staged."""
    await _attempts(store, "reuse", 3000)
    async with store.engine.begin() as conn:
        await conn.execute(text("SET CONSTRAINTS fk_chat_attempt_staged_inventory IMMEDIATE"))
        await conn.execute(text("UPDATE chat_capture_attempts SET staged_inventory_id = md5('reuse' || 'i' || 2)::uuid "
                                "WHERE id = md5('reuse' || 'a' || 1)::uuid"))
        before = await _seq_scans(conn, "chat_capture_attempts")
        await conn.execute(text("DELETE FROM chat_inventories WHERE id = md5('reuse' || 'i' || 1)::uuid"))
        assert await _seq_scans(conn, "chat_capture_attempts") == before


async def test_attempt_delete_does_not_scan_snapshot_chat_links(store):
    """Catalogue GC deletes a retired inventory and its attempts in one transaction."""
    scope = await store.new_scope()
    await _attempts(store, "gc", 3000, snapshot_id=scope.snapshot_id, link=True)
    async with store.engine.begin() as conn:
        await conn.execute(text("DELETE FROM snapshot_chat_inventories WHERE chat_id = 'gc-chat-1'"))
        before = await _seq_scans(conn, "snapshot_chat_inventories")
        await conn.execute(text("DELETE FROM chat_inventories WHERE id = md5('gc' || 'i' || 1)::uuid"))
        await conn.execute(text("DELETE FROM chat_capture_attempts WHERE id = md5('gc' || 'a' || 1)::uuid"))
        assert await _seq_scans(conn, "snapshot_chat_inventories") == before


async def test_chat_attempt_lookups_by_chat_read_constant_buffers(store):
    """Shared-capture donor search and incremental reuse, per chat per run: O(that chat's recent
    attempts), not O(every attempt of every chat)."""
    scope = await store.new_scope()
    seen = []

    def listen(conn, cursor, statement, parameters, context, executemany):
        if "FROM chat_capture_attempts" in statement and "chat_capture_attempts.created_at DESC" in statement:
            seen.append((statement, tuple(parameters)))

    async def measure(tag, n):
        await _attempts(store, tag, n)
        seen.clear()
        event.listen(store.engine.sync_engine, "before_cursor_execute", listen)
        try:
            assert await chat_capture.derive_shared_chat(scope=scope, session_factory=store.factory,
                                                         covers=lambda *_: True) is None
            assert await chat_capture.reuse_unchanged_chat(scope=scope, graph_client=None,
                                                           session_factory=store.factory) is None
        finally:
            event.remove(store.engine.sync_engine, "before_cursor_execute", listen)
        assert len(seen) == 2, seen
        out = []
        async with store.engine.connect() as conn:
            for statement, parameters in seen:
                plan = (await conn.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + statement,
                                                   parameters)).scalar()
                node = (json.loads(plan) if isinstance(plan, str) else plan)[0]["Plan"]
                out.append(node["Shared Hit Blocks"] + node["Shared Read Blocks"])
        return out
    small = await measure("small", 200)
    big = await measure("big", 4000)
    assert all(b <= s + 10 for s, b in zip(small, big)), (small, big)
