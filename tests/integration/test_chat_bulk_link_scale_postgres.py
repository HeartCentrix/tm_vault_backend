"""Bulk linking of unchanged chats against a PARTIAL prior at customer-like scale.

TMVAULT_REPEAT_SCALE=1 builds the largest customer member's shape: 6,445 chats, 670,280 prior rows,
~150 chats refusing the direct check and 17 chats incomplete in the prior. The default is small enough
for every run; the large shape needs `--timeout=0` (building it takes minutes).
"""
from __future__ import annotations

import asyncio
import os
import time
from dataclasses import replace
from datetime import datetime, timezone

import pytest
from sqlalchemy import select, text

from shared.chat_capture_graph import ChatGraphError
from test_chat_capture_postgres import adapters, message, store  # noqa: F401  (fixtures)

pytestmark = pytest.mark.integration

LARGE = os.getenv("TMVAULT_REPEAT_SCALE") == "1"
CHATS, MESSAGES = (6445, 104) if LARGE else (400, 40)
# Earlier backups of the same chats: chat_inventory_items holds every inventory ever published, so it is
# always many times one member's current chat set.
HISTORY = 1 if LARGE else 4


def _denied(chat):
    return int(chat.rsplit("-", 1)[1]) % 43 == 7   # ~2.3 % of chats refuse the direct check (403)


def _incomplete(chat):
    return int(chat.rsplit("-", 1)[1]) % 379 == 5   # the prior's PARTIAL chats (unresolved attachments)


def _changed_since_base(chat):
    return int(chat.rsplit("-", 1)[1]) % 10 == 3   # ~10 % re-captured by the PARTIAL prior itself


async def _clone(db, *, template, snapshot, chats, messages, tag, scope, extra_for=None):
    """``chats`` chats of ``messages`` messages each, published COMPLETE in ``snapshot``; every column
    the catalogue checks is the template capture's. ``extra_for``: chats whose inventory holds one more
    message, written as the snapshot's only own row of that chat (an overlay's compacted change)."""
    from shared.chat_catalogue_identity import authentication_context_fingerprint
    p = dict(template=template, snapshot=snapshot, chats=chats, messages=messages, tag=tag,
             auth=[authentication_context_fingerprint(replace(scope, chat_id=f"chat-{c}")) for c in range(1, chats + 1)])
    await db.execute(text("""
        CREATE TEMP TABLE clone_chats ON COMMIT DROP AS
        SELECT 'chat-' || c AS chat_id, c, md5(:tag || 'a' || c)::uuid AS attempt_id,
               md5(:tag || 'i' || c)::uuid AS inventory_id,
               :messages + CASE WHEN 'chat-' || c = ANY(CAST(:extra AS text[])) THEN 1 ELSE 0 END AS n
          FROM generate_series(1, :chats) c"""), dict(p, extra=list(extra_for or ())))
    await db.execute(text("""
        INSERT INTO chat_capture_attempts (id, snapshot_id, resource_id, tenant_id, chat_id, folder_path, principal_id,
            permission_scope_hash, authentication_context_sha256, backend_id, partition_id, snapshot_lease_token,
            job_lease_token, generation, state, expires_at, staged_inventory_id, evidence, evidence_history,
            reused_inventory, created_at)
        SELECT k.attempt_id, :snapshot, a.resource_id, a.tenant_id, k.chat_id, 'chats/' || k.chat_id, a.principal_id,
            a.permission_scope_hash, (CAST(:auth AS text[]))[k.c], a.backend_id, NULL, 0, 0, 1, 'PUBLISHED',
            a.expires_at, k.inventory_id, a.evidence, a.evidence_history, false, a.created_at
          FROM clone_chats k, chat_capture_attempts a WHERE a.id = :template"""), p)
    await db.execute(text("""
        INSERT INTO chat_inventories (id, capture_attempt_id, tenant_id, chat_id, authentication_context_sha256,
            observation_hash_version, state, membership_sha256, representation_sha256, item_count, logical_bytes, evidence)
        SELECT k.inventory_id, k.attempt_id, i.tenant_id, k.chat_id, (CAST(:auth AS text[]))[k.c],
            i.observation_hash_version, 'COMPLETE', md5(:tag || k.chat_id) || md5(k.chat_id), i.representation_sha256,
            k.n, 100 * k.n, i.evidence
          FROM clone_chats k, chat_capture_attempts a JOIN chat_inventories i ON i.id = a.staged_inventory_id
         WHERE a.id = :template"""), p)
    # Versions are shared by every snapshot holding the same message: keyed by chat and message only.
    await db.execute(text("""
        INSERT INTO chat_item_versions (id, tenant_id, chat_id, logical_key, item_type, graph_id, payload_sha256,
            version_sha256, payload)
        SELECT md5('v' || k.c || '-' || m)::uuid, a.tenant_id, k.chat_id, md5('k' || k.c || '-' || m) || md5(k.chat_id),
            'TEAMS_CHAT_MESSAGE', 'message-' || m, md5('p' || m) || md5('p'), md5('v' || m) || md5('v'), '{}'::json
          FROM clone_chats k CROSS JOIN generate_series(1, k.n) m, chat_capture_attempts a WHERE a.id = :template
        ON CONFLICT DO NOTHING"""), p)
    await db.execute(text("""
        INSERT INTO chat_inventory_items (inventory_id, logical_key, version_id)
        SELECT k.inventory_id, md5('k' || k.c || '-' || m) || md5(k.chat_id), md5('v' || k.c || '-' || m)::uuid
          FROM clone_chats k CROSS JOIN generate_series(1, k.n) m"""), p)
    await db.execute(text("""
        INSERT INTO snapshot_items (id, snapshot_id, tenant_id, external_id, item_type, name, folder_path, content_size,
            backend_id, chat_version_id, is_deleted, created_at)
        SELECT gen_random_uuid(), :snapshot, a.tenant_id, md5('k' || k.c || '-' || m) || md5(k.chat_id),
            'TEAMS_CHAT_MESSAGE', 'message', 'chats/' || k.chat_id, 100, a.backend_id, md5('v' || k.c || '-' || m)::uuid,
            false, now()
          FROM clone_chats k CROSS JOIN generate_series(1, k.n) m, chat_capture_attempts a
         WHERE a.id = :template AND (CAST(:extra AS text[]) = '{}' OR (k.chat_id = ANY(CAST(:extra AS text[])) AND m = k.n))
        """), dict(p, extra=[] if extra_for is None else list(extra_for)))
    await db.execute(text("""
        INSERT INTO snapshot_chat_inventories (snapshot_id, chat_id, tenant_id, inventory_id, capture_attempt_id,
            coverage_status, started_at, finished_at, uploaded_bytes)
        SELECT :snapshot, k.chat_id, a.tenant_id, k.inventory_id, k.attempt_id, 'COMPLETE', now(), now(), 0
          FROM clone_chats k, chat_capture_attempts a WHERE a.id = :template"""), p)
    await db.execute(text("DROP TABLE clone_chats"))


_TABLES = ("snapshot_items", "chat_inventory_items", "chat_item_versions", "chat_inventories",
           "chat_capture_attempts", "snapshot_chat_inventories", "snapshot_overlay_removals", "snapshots")


async def _prior(store, adapters, *, overlay, age_days=1):
    """The member's prior chat backup, PARTIAL like the customer's: ``overlay`` makes it an overlay of an
    older full backup holding every chat, with ~10 % of the chats re-captured since that base."""
    from shared.models import Snapshot, SnapshotStatus
    adapters.source.messages = [message()]
    template = await store.new_scope()
    await adapters.capture.capture_chat_inventory(scope=replace(template, chat_id="chat-template"),
        graph_client=object(), storage=adapters.storage, session_factory=store.factory, folder_path="chats/t")
    async with store.factory() as db:
        template_attempt = await db.scalar(text("SELECT id FROM chat_capture_attempts WHERE snapshot_id = :s"),
                                           {"s": template.snapshot_id})
    history = [await store.new_scope() for _ in range(HISTORY)]
    prior = await store.new_scope()
    base = await store.new_scope() if overlay else None
    async with store.factory.begin() as db:
        for table in _TABLES:   # statistics stay as an upgrade leaves them unless a test analyzes
            await db.execute(text(f"ALTER TABLE {table} SET (autovacuum_enabled = false)"))
        for n, old in enumerate(history):
            await _clone(db, template=template_attempt, snapshot=old.snapshot_id, chats=CHATS, messages=MESSAGES,
                         tag=f"h{n}", scope=template)
        await db.execute(text("CREATE INDEX IF NOT EXISTS idx_snapshot_items_snap_type_ext "
                              "ON snapshot_items (snapshot_id, item_type, external_id)"))
        await db.execute(text("CREATE INDEX IF NOT EXISTS idx_snapshot_items_snapshot_type "
                              "ON snapshot_items (snapshot_id, item_type)"))
        if overlay:
            await _clone(db, template=template_attempt, snapshot=base.snapshot_id, chats=CHATS, messages=MESSAGES, tag="b", scope=template)
            changed = [f"chat-{c}" for c in range(1, CHATS + 1) if _changed_since_base(f"chat-{c}")]
            await _clone(db, template=template_attempt, snapshot=prior.snapshot_id, chats=CHATS, messages=MESSAGES,
                         tag="p", scope=template, extra_for=changed)
            # Unchanged chats: the prior's associations name the base's inventories (they were inherited).
            await db.execute(text("""
                UPDATE snapshot_chat_inventories p SET inventory_id = b.inventory_id
                  FROM snapshot_chat_inventories b
                 WHERE p.snapshot_id = :prior AND b.snapshot_id = :base AND b.chat_id = p.chat_id
                   AND NOT (p.chat_id = ANY(CAST(:changed AS text[])))"""),
                {"prior": prior.snapshot_id, "base": base.snapshot_id, "changed": changed})
            await db.execute(text("UPDATE chat_capture_attempts p SET staged_inventory_id = s.inventory_id "
                                  "FROM snapshot_chat_inventories s WHERE s.snapshot_id = :prior "
                                  "AND s.capture_attempt_id = p.id"), {"prior": prior.snapshot_id})
            snap = await db.get(Snapshot, base.snapshot_id)
            snap.status = SnapshotStatus.COMPLETED
            await db.flush()
            await db.execute(text("UPDATE snapshots SET created_at = now() - make_interval(days => :d) WHERE id = :s"),
                             {"s": base.snapshot_id, "d": age_days + 1})
            await db.execute(text("UPDATE snapshots SET overlay_base_id = :b WHERE id = :s"),
                             {"b": base.snapshot_id, "s": prior.snapshot_id})
        else:
            await _clone(db, template=template_attempt, snapshot=prior.snapshot_id, chats=CHATS, messages=MESSAGES, tag="p", scope=template)
        incomplete = [f"chat-{c}" for c in range(1, CHATS + 1) if _incomplete(f"chat-{c}")]
        await db.execute(text("UPDATE snapshot_chat_inventories SET coverage_status = 'PARTIAL', "
                              "failure_reason = 'attachments unresolved' "
                              "WHERE snapshot_id = :s AND chat_id = ANY(CAST(:c AS text[]))"),
                         {"s": prior.snapshot_id, "c": incomplete})
        snap = await db.get(Snapshot, prior.snapshot_id)
        snap.status = SnapshotStatus.PARTIAL
        await db.flush()
        await db.execute(text("UPDATE snapshots SET created_at = now() - make_interval(days => :d) WHERE id = :s"),
                         {"s": prior.snapshot_id, "d": age_days})
    return prior


async def _rows_read(store):
    """Rows of (chat_inventory_items, snapshot_items) read so far (sequential + index fetches) by this test's sessions."""
    engine = store.factory.kw["bind"]
    await engine.dispose()   # exiting backends flush their table statistics
    async with engine.connect() as conn:
        for _ in range(50):
            if not await conn.scalar(text("SELECT count(*) FROM pg_stat_activity WHERE application_name = "
                                          "current_setting('application_name') AND pid <> pg_backend_pid()")):
                break
            await asyncio.sleep(0.1)
        await asyncio.sleep(1)   # the statistics collector applies what they sent
        await conn.execute(text("SELECT pg_stat_clear_snapshot()"))
        return [await conn.scalar(text(
            "SELECT COALESCE(seq_tup_read, 0) + COALESCE(idx_tup_fetch, 0) FROM pg_stat_user_tables "
            "WHERE relid = to_regclass(:table)"), {"table": table}) for table in ("chat_inventory_items", "snapshot_items")]


async def _link(store, adapters, prior, target):
    async def probe(cid):
        if _denied(cid):
            raise ChatGraphError("Forbidden", status_code=403)
        return datetime(2020, 1, 1, tzinfo=timezone.utc)
    chats = [f"chat-{c}" for c in range(1, CHATS + 1)]
    return await adapters.capture.link_unchanged_chats(
        scopes={cid: replace(target, chat_id=cid) for cid in chats},
        folders={cid: "chats/" + cid for cid in chats}, filter_hashes={}, session_factory=store.factory,
        source_snapshot_id=prior.snapshot_id, latest_change=probe, whole_snapshot=False, external_chats=set())


@pytest.fixture(autouse=True)
def _no_due_full_checks(monkeypatch):
    # A chat's weekly full check must not fall due while the fixture is built (it would leave the bulk link).
    monkeypatch.setenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "1000000")


@pytest.mark.parametrize("analyze", [False, True], ids=["stale-stats", "analyzed"])
@pytest.mark.parametrize("overlay,age_days", [(False, 1), (True, 1), (False, 8), (True, 8)],
                         ids=["full-prior", "overlay-prior", "aged-prior", "aged-overlay-prior"])
async def test_bulk_link_of_partial_prior_at_scale(store, adapters, overlay, age_days, analyze):
    prior = await _prior(store, adapters, overlay=overlay, age_days=age_days)
    if analyze:
        async with store.factory.begin() as db:
            for table in _TABLES:
                await db.execute(text(f"ANALYZE {table}"))
    target = await store.new_scope()
    before = await _rows_read(store)
    started = time.monotonic()
    linked = await _link(store, adapters, prior, target)
    elapsed = time.monotonic() - started
    read, items_read = (after - start for after, start in zip(await _rows_read(store), before))
    print(f"\nSCALE chats={CHATS} messages={MESSAGES} overlay={overlay} age={age_days} analyze={analyze} "
          f"linked={len(linked)} elapsed_s={elapsed:.2f} inventory_rows_read={read} "
          f"items_read={items_read}")
    # Linking reads each linked chat's inventory entries at most twice (the overlay's inherit and copy passes, or
    # one copy), never every inventory ever published (customer stall:
    # one statement walked the whole table, probing the source backup once per entry).
    assert read <= 2 * CHATS * (MESSAGES + 1)
    # And a few backup rows per entry. The weekly copy (base past CHAT_OVERLAY_MAX_AGE_DAYS) reads an overlay: without
    # statistics each entry read every row the overlay owns (15,559 entries x 20,000 own rows: 18-34 s, 1 s now).
    assert items_read <= 5 * CHATS * (MESSAGES + 1)
    # Refused checks and chats incomplete in the prior are left for their own capture, never linked.
    assert linked == {f"chat-{c}" for c in range(1, CHATS + 1)
                      if not _denied(f"chat-{c}") and not _incomplete(f"chat-{c}")}


async def _view(store, snapshot):
    """What restore and browse see: effective rows (no row ids or write times), associations, and the
    recovery totals, which must equal the effective rows' count and bytes."""
    from shared.database import RECOVERY_INVENTORY_TOTALS
    async with store.factory() as db:
        rows = sorted(tuple(map(str, row)) for row in (await db.execute(text(
            "SELECT item_type, external_id, chat_version_id, folder_path, content_size, is_deleted "
            "FROM snapshot_items_effective(:s)"), {"s": snapshot})).all())
        chats = dict((await db.execute(text("SELECT chat_id, inventory_id::text FROM snapshot_chat_inventories "
                                            "WHERE snapshot_id = :s AND coverage_status = 'COMPLETE'"),
                                       {"s": snapshot})).all())
        totals = tuple((await db.execute(text(RECOVERY_INVENTORY_TOTALS), {"sid": str(snapshot)})).one())
        attempts = await db.scalar(text("SELECT count(*) FROM chat_capture_attempts WHERE snapshot_id = :s"),
                                   {"s": snapshot})
    assert totals == (len(rows), sum(int(row[4]) for row in rows))
    return rows, chats, attempts


def _expected():
    return {f"chat-{c}" for c in range(1, CHATS + 1) if not _denied(f"chat-{c}") and not _incomplete(f"chat-{c}")}


@pytest.mark.parametrize("overlay,age_days", [(True, 1), (False, 8)], ids=["overlay-prior", "aged-prior"])
async def test_chunked_bulk_link_equals_the_per_chat_path(store, adapters, monkeypatch, caplog, overlay, age_days):
    """Same rows, chats, counts and bytes as linking each chat on its own (the path before the bulk link),
    with the copy path in bounded transactions, each logged."""
    import logging
    limit = MESSAGES * max(CHATS // 8, 1)
    monkeypatch.setenv("CHAT_LINK_CHUNK_ROWS", str(limit))
    prior = await _prior(store, adapters, overlay=overlay, age_days=age_days)
    bulk, single = await store.new_scope(), await store.new_scope()
    caplog.set_level(logging.INFO, logger="shared.chat_capture")
    started = time.monotonic()
    linked = await _link(store, adapters, prior, bulk)
    bulk_s = time.monotonic() - started
    assert linked == _expected()
    chunks = [r.getMessage() for r in caplog.records if r.getMessage().startswith("chat_link_chunk ")]
    if not overlay:
        assert len(chunks) >= 2
        assert all(int(line.split(" rows=")[1].split()[0]) <= limit + MESSAGES + 1 for line in chunks)

    async with store.factory() as db:
        sources = (await db.execute(text(
            "SELECT s.chat_id, s.inventory_id, a.evidence FROM snapshot_chat_inventories s "
            "JOIN chat_capture_attempts a ON a.id = s.capture_attempt_id WHERE s.snapshot_id = :s"),
            {"s": prior.snapshot_id})).all()
    started = time.monotonic()
    for chat, inventory, evidence in sources:
        if chat in linked:
            result = await adapters.capture._link_unchanged(scope=replace(single, chat_id=chat),
                session_factory=store.factory, folder_path="chats/" + chat, inventory_id=inventory,
                source_snapshot_id=prior.snapshot_id, source_evidence=evidence, history=[])
            assert result is not None
    single_s = time.monotonic() - started
    print(f"\nPATHS chats={len(linked)} rows={len(linked) * MESSAGES} overlay={overlay} chunks={len(chunks)} "
          f"bulk_s={bulk_s:.2f} per_chat_s={single_s:.2f}")
    (bulk_rows, bulk_chats, bulk_attempts), (single_rows, single_chats, single_attempts) = (
        await _view(store, bulk.snapshot_id), await _view(store, single.snapshot_id))
    assert bulk_rows == single_rows and len(bulk_rows) >= len(linked) * MESSAGES
    assert bulk_chats == single_chats and set(bulk_chats) == linked
    assert bulk_attempts == single_attempts == len(linked)


@pytest.mark.parametrize("slow_chunk", [1, 2])
async def test_slow_copy_falls_back_to_per_chat_and_a_retry_continues(store, adapters, monkeypatch, caplog, slow_chunk):
    """A copy statement past CHAT_PUBLICATION_STATEMENT_TIMEOUT_S rolls back only its own chunk; linking stops
    so the rest take their own small path, and a later turn links what is left without repeating any chat."""
    import logging
    from types import SimpleNamespace
    import shared.chat_catalogue as catalogue
    import shared.provider_work as provider_work
    monkeypatch.setenv("CHAT_LINK_CHUNK_ROWS", str(MESSAGES * 100))
    monkeypatch.setenv("CHAT_PUBLICATION_STATEMENT_TIMEOUT_S", "60")
    prior = await _prior(store, adapters, overlay=False, age_days=8)
    target = await store.new_scope()
    monkeypatch.setattr(provider_work, "current_claim", lambda: SimpleNamespace(snapshot_id=target.snapshot_id))
    real, calls, settings = catalogue.publish_unchanged_inventories, [], set()

    async def one_chunk_slow(session, **kwargs):
        calls.append(kwargs.get("only"))
        settings.add(tuple((await session.execute(text(
            "SELECT current_setting('statement_timeout'), current_setting('jit')"))).one()))
        if calls.count("copy") == slow_chunk:
            # Only this statement is slow. A 1 s bound on the real copies too tested the machine: 0.5 s of each was
            # JIT compilation (0.07 s the copy), more on a busy one, and chunk 1 then timed out by itself.
            await session.execute(text("SET LOCAL statement_timeout = '100ms'"))
            await session.execute(text("SELECT pg_sleep(30)"))
        return await real(session, **kwargs)
    monkeypatch.setattr(catalogue, "publish_unchanged_inventories", one_chunk_slow)
    caplog.set_level(logging.INFO, logger="shared.chat_capture")
    first = await _link(store, adapters, prior, target)
    assert len(first) == 100 * (slow_chunk - 1) and first < _expected()
    assert settings == {("1min", "off")}                    # the bound; no JIT for index probes (run_chat_publication)
    assert any(r.getMessage().startswith("chat_link_fallback ") and "sqlstate=57014" in r.getMessage()
               for r in caplog.records)
    _, chats, attempts = await _view(store, target.snapshot_id)
    assert set(chats) == first and attempts == len(first)   # the slow chunk wrote nothing

    monkeypatch.setattr(catalogue, "publish_unchanged_inventories", real)
    monkeypatch.delenv("CHAT_PUBLICATION_STATEMENT_TIMEOUT_S")
    rest = await _link(store, adapters, prior, target)
    assert rest == _expected() - first
    rows, chats, attempts = await _view(store, target.snapshot_id)
    assert set(chats) == _expected() and attempts == len(_expected())
    assert len(rows) == len(_expected()) * MESSAGES
