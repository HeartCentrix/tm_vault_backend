"""Bulk linking of unchanged chats against a PARTIAL prior at customer-like scale.

TMVAULT_REPEAT_SCALE=1 builds the largest customer member's shape: 6,445 chats, 670,280 prior rows,
~150 chats refusing the direct check and 17 chats incomplete in the prior. The default is small enough
for every run.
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
            await db.execute(text("UPDATE snapshots SET created_at = now() - interval '2 days' WHERE id = :s"),
                             {"s": base.snapshot_id})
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


async def _inventory_rows_read(store):
    """Rows of chat_inventory_items read so far (sequential + index fetches) by this test's sessions."""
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
        return await conn.scalar(text(
            "SELECT COALESCE(seq_tup_read, 0) + COALESCE(idx_tup_fetch, 0) FROM pg_stat_user_tables "
            "WHERE relid = to_regclass('chat_inventory_items')"))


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
@pytest.mark.parametrize("overlay,age_days", [(False, 1), (True, 1), (False, 8)],
                         ids=["full-prior", "overlay-prior", "aged-prior"])
async def test_bulk_link_of_partial_prior_at_scale(store, adapters, overlay, age_days, analyze):
    prior = await _prior(store, adapters, overlay=overlay, age_days=age_days)
    if analyze:
        async with store.factory.begin() as db:
            for table in _TABLES:
                await db.execute(text(f"ANALYZE {table}"))
    target = await store.new_scope()
    before = await _inventory_rows_read(store)
    started = time.monotonic()
    linked = await _link(store, adapters, prior, target)
    elapsed = time.monotonic() - started
    read = await _inventory_rows_read(store) - before
    print(f"\nSCALE chats={CHATS} messages={MESSAGES} overlay={overlay} age={age_days} analyze={analyze} "
          f"linked={len(linked)} elapsed_s={elapsed:.2f} inventory_rows_read={read}")
    # Linking reads each linked chat's inventory entries at most twice (the overlay's inherit and copy passes, or
    # one copy), never every inventory ever published (customer stall:
    # one statement walked the whole table, probing the source backup once per entry).
    assert read <= 2 * CHATS * (MESSAGES + 1)
    # Refused checks and chats incomplete in the prior are left for their own capture, never linked.
    assert linked == {f"chat-{c}" for c in range(1, CHATS + 1)
                      if not _denied(f"chat-{c}") and not _incomplete(f"chat-{c}")}
