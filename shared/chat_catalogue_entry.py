"""Resource cutover and bounded coordination for exact chat inventories."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import os
import time
from uuid import UUID

from sqlalchemy import Text, any_, bindparam, cast, func, or_, select, text
from sqlalchemy.dialects.postgresql import ARRAY, UUID as PGUUID

from shared.chat_catalogue import (_ACTIVE, RESUMABLE, incomplete_summary, ChatCatalogueConflict, ChatCatalogueIntegrityError,
    ChatCatalogueWorkLeaseMoved, _overlay_unchanged, chat_overlay_diff_rule, chat_overlay_enabled,
    compact_chat_overlay, drop_unresumed_captures, resume_enabled, run_chat_publication, ChatPublicationSlow)
from shared.chat_catalogue_identity import CaptureResult, ChatCaptureScope, authentication_context_fingerprint
from shared.copy_executor import newest_first
from shared.db_retry import run_catalogue_transaction
from shared.exclusion_side import exclusion_side
from shared.models import (ChatCaptureAttempt, ProviderWork, ChatInventory, Job, JobStatus,
    ProviderWorkUnit, Resource, ResourceType, Snapshot, SnapshotChatInventory, SnapshotItem, SnapshotPartition,
    SnapshotStatus, SnapshotType)
from shared.chat_catalogue_identity import SOURCE_UNAVAILABLE_FIELD
from shared import chat_trace, provider_error, resource_progress


class ChatCatalogueAdoptionError(RuntimeError):
    """A legacy capture cannot safely enter the immutable writer."""


class ChatCatalogueSuspended(ChatCatalogueAdoptionError):
    retryable = False


async def lock_chat_catalogue_snapshot(session, *, snapshot_id, snapshot_lease_token=None,
        partition_id=None, partition_lease_token=None, job_lease_token=None):
    """Fence settlement with the same original work tokens used for capture."""
    hint = await session.get(Snapshot, snapshot_id)
    if hint is None:
        raise ChatCatalogueWorkLeaseMoved("capture snapshot was removed")
    job = await session.scalar(select(Job).where(Job.id == hint.job_id).with_for_update(read=True, key_share=True)
        .execution_options(populate_existing=True))
    # NO KEY UPDATE: this transaction writes non-key snapshot columns and must not
    # block KEY SHARE validators of concurrent captures.
    snapshot = await session.scalar(select(Snapshot).where(Snapshot.id == snapshot_id)
        .with_for_update(key_share=True).execution_options(populate_existing=True))
    if snapshot is None or (snapshot.extra_data or {}).get("chat_inventory_format") != 1:
        raise ChatCatalogueWorkLeaseMoved("capture snapshot format or ownership changed")
    if snapshot.status in {SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL, SnapshotStatus.FAILED}:
        return snapshot
    if snapshot.status != SnapshotStatus.IN_PROGRESS or job is None or job.status not in {JobStatus.RUNNING, JobStatus.RETRYING}:
        raise ChatCatalogueWorkLeaseMoved("capture snapshot or parent job is no longer active")
    if partition_id is not None:
        partition = await session.scalar(select(SnapshotPartition).where(SnapshotPartition.id == partition_id)
            .with_for_update(read=True, key_share=True).execution_options(populate_existing=True))
        if (partition is None or partition.snapshot_id != snapshot_id or partition.resource_id != snapshot.resource_id or
                partition.status != "IN_PROGRESS" or partition_lease_token is None or
                int(partition.lease_token or 0) != partition_lease_token):
            raise ChatCatalogueWorkLeaseMoved("capture partition lease changed before settlement")
    elif ((snapshot_lease_token is None or int(snapshot.lease_token or 0) != snapshot_lease_token) or
            (job_lease_token is None or int(job.lease_token or 0) != job_lease_token)):
        raise ChatCatalogueWorkLeaseMoved("capture parent lease changed before settlement")
    return snapshot


async def adopt_chat_catalogue(session, *, resource_id, snapshot_id, writer_enabled,
                               backend_id=None, partition_id=None,
                               snapshot_lease_token=None, partition_lease_token=None, job_lease_token=None):
    """Fence every chat entry, including disabled legacy callers, before I/O."""
    hint = await session.get(Snapshot, snapshot_id)
    if hint is None or hint.resource_id != resource_id:
        raise ChatCatalogueAdoptionError("capture snapshot no longer belongs to the resource")
    # Match catalogue lock order: job -> snapshot -> resource. An opposite
    # resource/snapshot order can deadlock with a live capture's shared locks.
    job = await session.scalar(select(Job).where(Job.id == hint.job_id).with_for_update(read=True, key_share=True))
    snapshot = await session.scalar(select(Snapshot).where(Snapshot.id == snapshot_id)
        .with_for_update(key_share=True).execution_options(populate_existing=True))
    resource = await session.scalar(select(Resource).where(Resource.id == resource_id)
        .with_for_update(key_share=True).execution_options(populate_existing=True))
    if resource is None or snapshot is None or resource.type != ResourceType.USER_CHATS:
        raise ChatCatalogueAdoptionError("capture resource is missing or is not USER_CHATS")
    resource_format = (resource.extra_data or {}).get("chat_inventory_format")
    snapshot_format = (snapshot.extra_data or {}).get("chat_inventory_format")
    if snapshot_format == 1 and snapshot.status in {SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL, SnapshotStatus.FAILED}:
        return True
    if not writer_enabled:
        if resource_format == 1 or snapshot_format == 1:
            raise ChatCatalogueSuspended("catalogue writer is disabled for an adopted chat resource")
        if snapshot.status == SnapshotStatus.IN_PROGRESS:
            # Reserve this attempt before releasing the gate. Otherwise a
            # concurrent flag toggle could relabel this still-empty snapshot
            # while the approved legacy caller is about to write to it.
            snapshot.extra_data = {**(snapshot.extra_data or {}), "chat_legacy_writer_entered": True}
            await session.flush()
        return False
    if (job is None or job.tenant_id != resource.tenant_id or
            job.status not in {JobStatus.RUNNING, JobStatus.RETRYING} or
            snapshot.status != SnapshotStatus.IN_PROGRESS or resource.archived_at is not None or
            resource.deletion_queued_at is not None or str(getattr(resource.status, "value", resource.status)) == "PENDING_DELETION"):
        raise ChatCatalogueAdoptionError("capture snapshot, job or resource is no longer eligible")
    if snapshot_format != 1:
        # Another live run is legacy only with legacy evidence: it entered the legacy writer, or wrote items or
        # partitions. A concurrent catalogue run that has not adopted yet (scheduled + manual run created ms
        # apart) has none, and adopts itself; failing on it lost a whole chat backup (rehearsal 065664a).
        other = await session.scalar(select(Snapshot.id).where(Snapshot.resource_id == resource_id,
            Snapshot.id != snapshot_id, Snapshot.status == SnapshotStatus.IN_PROGRESS,
            or_(Snapshot.extra_data["chat_inventory_format"].as_integer().is_(None),
                Snapshot.extra_data["chat_inventory_format"].as_integer() != 1),
            or_(Snapshot.extra_data["chat_legacy_writer_entered"].as_boolean().is_(True),
                select(SnapshotItem.id).where(SnapshotItem.snapshot_id == Snapshot.id).exists(),
                select(SnapshotPartition.id).where(SnapshotPartition.snapshot_id == Snapshot.id).exists())).limit(1))
        items = await session.scalar(select(SnapshotItem.id).where(SnapshotItem.snapshot_id == snapshot_id).limit(1))
        partitions = await session.scalar(select(SnapshotPartition.id).where(SnapshotPartition.snapshot_id == snapshot_id).limit(1))
        if other is not None or items is not None or partitions is not None or (snapshot.extra_data or {}).get("chat_legacy_writer_entered"):
            raise ChatCatalogueAdoptionError("legacy snapshot items, partitions or another legacy run prevent catalogue adoption")
    if partition_id is not None:
        partition = await session.scalar(select(SnapshotPartition).where(SnapshotPartition.id == partition_id)
            .with_for_update(read=True, key_share=True))
        if (partition is None or partition.snapshot_id != snapshot_id or partition.resource_id != resource_id or
                partition.tenant_id != resource.tenant_id or partition.partition_type != "CHATS" or
                partition.status != "IN_PROGRESS"):
            raise ChatCatalogueAdoptionError("capture partition is not an eligible CHATS partition")
        if partition_lease_token is None or int(partition.lease_token or 0) != partition_lease_token:
            raise ChatCatalogueWorkLeaseMoved("capture partition lease token is unavailable or changed")
    elif ((snapshot_lease_token is not None and int(snapshot.lease_token or 0) != snapshot_lease_token) or
            (job_lease_token is not None and int(job.lease_token or 0) != job_lease_token)):
        raise ChatCatalogueWorkLeaseMoved("capture parent work lease token changed")
    if snapshot.backend_id is None:
        if backend_id is None:
            raise ChatCatalogueAdoptionError("catalogue capture requires a persisted storage backend")
        snapshot.backend_id = UUID(str(backend_id))
    if resource_format != 1:
        resource.extra_data = {**(resource.extra_data or {}), "chat_inventory_format": 1}
    if partition_id is None:
        prior_catalogue = await session.scalar(_PRIOR_CATALOGUE_SQL, {"rid": resource_id, "sid": snapshot_id})
        if prior_catalogue is None:
            snapshot.type = SnapshotType.FULL
    snapshot.extra_data = {**(snapshot.extra_data or {}), "chat_inventory_format": 1}
    await session.flush()
    return True


# Any finished catalogue snapshot of the resource, newest first: once one exists it is among the newest,
# so this reads O(1) of the resource's history instead of (planner's choice) all of it.
# ponytail: a resource with no finished catalogue run yet (first adoption, or runs that never reach
# COMPLETED/PARTIAL) reads its whole history each run (newest_first's fallback), as before.
_PRIOR_CATALOGUE_SQL = text("SELECT * FROM " + newest_first(
    "s.id", "s.resource_id = :rid AND s.id <> :sid AND s.status IN ('COMPLETED','PARTIAL')",
    "CAST(s.extra_data->>'chat_inventory_format' AS INTEGER) = 1", "s.created_at DESC") + " prior")


async def _prior_snapshot_id(session, snapshot):
    """The prior backup whose rows, whatever form they take, this run's delta compares with."""
    return await session.scalar(select(Snapshot.id).where(
        Snapshot.resource_id == snapshot.resource_id,
        Snapshot.id != snapshot.id, Snapshot.job_id != snapshot.job_id,
        Snapshot.status.in_([SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL]),
        Snapshot.created_at <= snapshot.created_at).order_by(Snapshot.created_at.desc(), Snapshot.id.desc()).limit(1))


# Each inventory entry's row in the backup (:s), and whether the prior backup (:p) holds that version: primary
# items, bytes, new primary items, new bytes. Both OFFSET 0 fences are load-bearing: they keep each lookup a
# per-entry index probe of (snapshot_id, external_id, item_type). Without them the planner hashes or rescans
# whole effective sets (every row of both backups; quadratic once a NOT IN outgrows work_mem). Versions are
# compared outside the fences, so no probe can use ix_snapshot_items_chat_version_id (every retained copy of
# the version: grows with history).
_PROBE_SUMS = """count(*) FILTER (WHERE e.item_type NOT IN ('CHAT_ATTACHMENT', 'CHAT_HOSTED_CONTENT')),
           COALESCE(sum(e.content_size), 0),
           count(*) FILTER (WHERE e.is_new AND e.item_type NOT IN ('CHAT_ATTACHMENT', 'CHAT_HOSTED_CONTENT')),
           COALESCE(sum(e.content_size) FILTER (WHERE e.is_new), 0)
      FROM chat_inventory_items ii
      JOIN LATERAL (
          SELECT e.item_type, e.content_size, e.chat_version_id,
                 NOT EXISTS (SELECT 1 FROM (SELECT p.chat_version_id FROM snapshot_items_effective(CAST(:p AS uuid)) p
                              WHERE p.item_type = e.item_type AND p.external_id = e.external_id OFFSET 0) p
                              WHERE p.chat_version_id = e.chat_version_id) AS is_new
            FROM snapshot_items_effective(CAST(:s AS uuid)) e
           WHERE e.external_id = ii.logical_key OFFSET 0) e ON e.chat_version_id = ii.version_id
     WHERE ii.inventory_id = ANY({inventories})"""
_PROBE = "SELECT ii.inventory_id, " + _PROBE_SUMS.format(inventories="CAST(:inventories AS uuid[])") + " GROUP BY ii.inventory_id"

# Per chat, not per row: each published chat's inventory counters (:t, the backup holding the rows), the
# inventories that differ from the prior's (:pt) association, and the probed rows of captures still ACTIVE
# or suspended and never resumed (CHAT_CAPTURE_RESUME keeps their rows) (one that raised keeps its staged
# rows, exactly its staged entries; every other end deletes them: supersede, suspend without resume, discard, a FAILED publish, provider_work's owner-expired supersede). One statement, so the
# associations and the stray rows are read from one database snapshot.
_SETTLED = """
    WITH a AS (
        SELECT sci.chat_id, sci.inventory_id, ci.logical_bytes,
               COALESCE((ci.evidence ->> 'primary_item_count')::bigint,
                        (SELECT count(*) FROM chat_inventory_items ii JOIN chat_item_versions v ON v.id = ii.version_id
                          WHERE ii.inventory_id = ci.id AND v.item_type NOT IN ('CHAT_ATTACHMENT', 'CHAT_HOSTED_CONTENT'))) AS items
          FROM snapshot_chat_inventories sci JOIN chat_inventories ci ON ci.id = sci.inventory_id
         WHERE sci.snapshot_id = CAST(:t AS uuid))
    SELECT (SELECT COALESCE(sum(items), 0) FROM a), (SELECT COALESCE(sum(logical_bytes), 0) FROM a),
           ARRAY(SELECT a.inventory_id FROM a LEFT JOIN LATERAL
                    (SELECT inventory_id FROM snapshot_chat_inventories
                      WHERE snapshot_id = CAST(:pt AS uuid) AND chat_id = a.chat_id OFFSET 0) p ON TRUE
                  WHERE p.inventory_id IS DISTINCT FROM a.inventory_id), stray.*
      FROM (SELECT """ + _PROBE_SUMS.format(inventories="""ARRAY(SELECT staged_inventory_id FROM chat_capture_attempts
                  WHERE snapshot_id = CAST(:t AS uuid) AND (state = ANY(CAST(:active AS text[]))
                        OR (state = 'SUPERSEDED' AND failure_reason = 'resumable')))""") + ") stray"


async def _probe_inventories(session, snapshot_id, prior, inventory_ids):
    """Per inventory: (primary items, bytes, new primary items, new bytes) of its rows in the backup; new: the
    prior backup (None: there is none) lacks that version. Exact, and O(entries of these inventories)
    whatever the size of either backup."""
    found, ids = {}, sorted(set(inventory_ids))
    for start in range(0, len(ids), 100):   # bounded arrays keep the planner on per-entry probes
        for inventory_id, *values in (await session.execute(text(_PROBE), {"s": str(snapshot_id),
                "p": str(prior) if prior else None, "inventories": ids[start:start + 100]})).all():
            found[inventory_id] = [int(value) for value in values]
    return found


async def catalogue_snapshot_result(session, snapshot_id, *, force_recount=False):
    """Count narrow physical links; current versions never need history payloads."""
    snapshot = await session.get(Snapshot, snapshot_id)
    if snapshot is None:
        raise ChatCatalogueConflict("capture snapshot was deleted")
    extra = snapshot.extra_data or {}
    if snapshot.status != SnapshotStatus.IN_PROGRESS and not force_recount:
        # Historical delta is an outcome of that run, not of whichever
        # previous restore points retention still happens to keep today.
        return {"chat_inventory_format": 1, "item_count": int(snapshot.item_count or 0),
            "bytes_total": int(snapshot.bytes_total or 0), "new_item_count": int(snapshot.new_item_count or 0),
            "bytes_added": int(snapshot.bytes_added or 0), "uploaded_bytes": int(extra.get("catalogue_uploaded_bytes") or 0),
            "partitioned": bool(extra.get("partitioned")), "status": snapshot.status.value, "resumed_terminal": True,
            "outcome": snapshot.status.value.lower(), "failure_reason": extra.get("failure_reason") or extra.get("error"),
            "failed": snapshot.status == SnapshotStatus.FAILED}
    from shared.snapshot_reuse import items_snapshot_id
    prior = None if snapshot.reuse_chain_root_id else await _prior_snapshot_id(session, snapshot)
    prior_rows = await items_snapshot_id(session, prior) if prior is not None else None
    if prior_rows is not None and ((await session.scalar(select(Snapshot.extra_data).where(
            Snapshot.id == prior_rows)) or {}).get("chat_inventory_format") != 1):
        prior = prior_rows = None   # a legacy backup's rows carry no catalogue version: every item is new
    count, logical_bytes, changed, *stray = (await session.execute(text(_SETTLED), {
        "t": await items_snapshot_id(session, snapshot_id), "s": str(snapshot_id), "pt": prior_rows,
        "p": str(prior) if prior else None, "active": sorted(_ACTIVE)})).one()
    new_count, new_bytes = (0, 0) if prior is not None else (count, logical_bytes)
    # A chat whose inventory is the prior's adds nothing new: a published inventory always has its rows.
    fresh = await _probe_inventories(session, snapshot_id, prior, (changed or ()) if prior is not None else ())
    count, logical_bytes = count + stray[0], logical_bytes + stray[1]
    new_count = new_count + stray[2] + sum(values[2] for values in fresh.values())
    new_bytes = new_bytes + stray[3] + sum(values[3] for values in fresh.values())
    if snapshot.reuse_chain_root_id:
        new_count, new_bytes = 0, 0
    uploaded = await session.scalar(select(func.coalesce(func.sum(SnapshotChatInventory.uploaded_bytes), 0))
        .where(SnapshotChatInventory.snapshot_id == snapshot_id)) or 0
    return {"chat_inventory_format": 1, "item_count": int(count), "bytes_total": int(logical_bytes),
        "new_item_count": int(new_count), "bytes_added": int(new_bytes), "uploaded_bytes": int(uploaded),
        "partitioned": bool(extra.get("partitioned")), "status": snapshot.status.value,
        "resumed_terminal": snapshot.status != SnapshotStatus.IN_PROGRESS, "outcome": snapshot.status.value.lower(),
        "failure_reason": extra.get("failure_reason") or extra.get("error"),
        "failed": snapshot.status == SnapshotStatus.FAILED}


async def refresh_catalogue_progress(session, scope, sweep=False):
    """Refresh after publication commits, never while holding capture SHARE locks. Each published chat is counted
    once: its association's live_new_items is set in the transaction that adds the chat to running sums
    (refreshes of one backup serialize on its row lock). sweep=True also counts every chat a failed refresh or
    a linked batch left uncounted; call it once per turn at most, never per chat (that is chats x chats again)."""
    snapshot = await lock_chat_catalogue_snapshot(session, snapshot_id=scope.snapshot_id,
        snapshot_lease_token=scope.snapshot_lease_token, job_lease_token=scope.job_lease_token,
        partition_id=scope.partition_id, partition_lease_token=scope.partition_lease_token)
    if snapshot.status != SnapshotStatus.IN_PROGRESS:
        return
    from shared.snapshot_reuse import items_snapshot_id
    prior = None if snapshot.reuse_chain_root_id else await _prior_snapshot_id(session, snapshot)
    prior_rows = await items_snapshot_id(session, prior) if prior is not None else None
    legacy = prior_rows is not None and ((await session.scalar(select(Snapshot.extra_data).where(
        Snapshot.id == prior_rows)) or {}).get("chat_inventory_format") != 1)
    # Legacy inventories without a primary summary contribute a lower bound;
    # final settlement still reconciles their complete physical inventory.
    pending = (await session.execute(text(
        "SELECT c.chat_id, c.inventory_id, COALESCE((ci.evidence ->> 'primary_item_count')::bigint, 0), ci.logical_bytes, "
        "       p.inventory_id IS NOT DISTINCT FROM c.inventory_id "
        "  FROM snapshot_chat_inventories c JOIN chat_inventories ci ON ci.id = c.inventory_id "
        # As in final settlement, use the full (snapshot_id, chat_id) key even on
        # a just-written prior with no statistics. Never rescan it for each chat.
        "  LEFT JOIN LATERAL (SELECT inventory_id FROM snapshot_chat_inventories "
        "    WHERE snapshot_id = CAST(:pt AS uuid) AND chat_id = c.chat_id OFFSET 0) p ON TRUE "
        " WHERE c.snapshot_id = :s AND c.live_new_items IS NULL" + ("" if sweep else " AND c.chat_id = :chat")),
        {"s": scope.snapshot_id, "pt": prior_rows, "chat": scope.chat_id})).all()
    if not pending:
        return
    if snapshot.reuse_chain_root_id:
        new = {row[0]: 0 for row in pending}
    elif prior is None or legacy:   # first backup, or adoption of a legacy one: everything is new
        new = {row[0]: row[2] for row in pending}
    else:
        # Activity shows new/changed messages while running (the total read as "re-backing up everything").
        # Kept apart from new_item_count, which stays the settled delta. A chat with the prior's inventory adds 0.
        probed = await _probe_inventories(session, scope.snapshot_id, prior, [row[1] for row in pending if not row[4]])
        new = {row[0]: 0 if row[4] else probed.get(row[1], [0, 0, 0, 0])[2] for row in pending}
    counted = set((await session.scalars(text(
        "UPDATE snapshot_chat_inventories c SET live_new_items = u.n "
        "  FROM unnest(CAST(:chats AS text[]), CAST(:counts AS bigint[])) AS u(chat_id, n) "
        " WHERE c.snapshot_id = :s AND c.chat_id = u.chat_id AND c.live_new_items IS NULL"
        # One key, so even a generic plan probes it rather than the backup's range.
        + ("" if sweep else " AND c.chat_id = :chat") + " RETURNING c.chat_id"),
        {"s": scope.snapshot_id, "chats": list(new), "counts": list(new.values()), "chat": scope.chat_id})).all())
    # Running sums under their own keys, combined with max(): a pre-0033 worker re-sums every chat and keeps
    # a per-chat dict under 'chat_live_new'; dropping that dict (its chats are still unmarked) never double counts.
    extra = dict(snapshot.extra_data or {})
    extra.pop("chat_live_new", None)
    for key, add in (("chat_live_items_sum", sum(row[2] for row in pending if row[0] in counted)),
                     ("chat_live_bytes_sum", sum(row[3] for row in pending if row[0] in counted)),
                     ("chat_live_new_sum", sum(new[chat] for chat in counted))):
        extra[key] = int(extra.get(key) or 0) + int(add)
    snapshot.item_count = max(int(snapshot.item_count or 0), extra["chat_live_items_sum"])
    snapshot.bytes_total = max(int(snapshot.bytes_total or 0), extra["chat_live_bytes_sum"])
    live_new = snapshot.item_count if prior is None and not snapshot.reuse_chain_root_id else extra["chat_live_new_sum"]
    extra["chat_live_new_items"] = max(int(extra.get("chat_live_new_items") or 0), int(live_new))
    if extra != (snapshot.extra_data or {}):
        snapshot.extra_data = extra
    await session.flush()


async def _exclusion_totals(session, snapshot, rows_in, now) -> list[dict]:
    """Every settled reason of the whole backup with its files and chats, most files first. A closed site (``site``)
    is asked once per run (closed_sites_answering): since when, and in how many runs, continues the prior backup's."""
    from shared.chat_catalogue_identity import EXCLUSION_LABEL
    rows = (await session.execute(text("""
        SELECT r.key, sum(r.value::bigint), count(*) FROM snapshot_chat_inventories sci JOIN chat_inventories ci ON ci.id = sci.inventory_id
          CROSS JOIN LATERAL jsonb_each_text(CASE WHEN jsonb_typeof(CAST(ci.evidence AS jsonb) -> 'unavailable_reasons') = 'object'
                                             THEN CAST(ci.evidence AS jsonb) -> 'unavailable_reasons' ELSE '{}'::jsonb END) r
         WHERE sci.snapshot_id = :s GROUP BY r.key ORDER BY 2 DESC, 1"""), {"s": rows_in})).all()
    totals = [{**{k: v for k, v in zip(EXCLUSION_LABEL, key.split("|")) if v}, "files": int(files), "chats": chats}
              for key, files, chats in rows]
    if any("site" in entry for entry in totals):
        prior = await _prior_snapshot_id(session, snapshot)
        extra = ((await session.get(Snapshot, prior)).extra_data or {}) if prior else {}
        before = ((extra.get("chat_catalogue_scopes") or {}).get("resource") or {}).get("source_exclusion_totals") or ()
        held = {entry["site"]: entry for entry in before if entry.get("site")}
        for entry in totals:
            if "site" in entry:
                known = held.get(entry["site"], {})
                entry.update(first_seen=known.get("first_seen") or now.isoformat(), last_asked=now.isoformat(),
                             times_asked=(known.get("times_asked") or 0) + 1)
    return totals


def _record_source_exclusions(metadata, snapshot_id, unavailable, outcome, totals=()):
    for entry in totals:
        if "site" in entry:   # an administrator can open it: named, with what Microsoft answered
            logging.getLogger(__name__).info(
                "chat_source_held snapshot=%s reason=%s sub_reason=%s status=%s code=%s inner_code=%s site=%s files=%d chats=%d "
                "first_seen=%s times_asked=%d side=%s", snapshot_id, *(entry.get(k) for k in (
                    "reason", "sub_reason", "http_status", "code", "inner_code", "site", "files", "chats", "first_seen", "times_asked")),
                exclusion_side(entry.get("reason"), int(entry.get("http_status") or 0), entry.get("code")))
    # This count covers the whole snapshot, including reused inventories.
    # Adding per-partition values would count the same attachment repeatedly.
    if unavailable:
        metadata["chat_source_exclusions"] = unavailable
        logging.getLogger(__name__).info(
            "chat_source_exclusions snapshot=%s metadata_only_items=%d bytes_saved=false scope_outcome=%s",
            snapshot_id, unavailable, outcome)
    else:
        metadata.pop("chat_source_exclusions", None)


async def source_unavailable_items(session, snapshot_id):
    """Source-unavailable children of the backup's published chats: one counter per inventory (publish_inventory
    writes it). An inventory published before the counter existed is counted from its versions' payloads
    until its weekly full re-read publishes it again."""
    return int(await session.scalar(text("""
        SELECT COALESCE(sum(COALESCE((ci.evidence ->> 'unavailable_item_count')::bigint,
                   (SELECT count(*) FROM chat_inventory_items ii JOIN chat_item_versions v ON v.id = ii.version_id
                     WHERE ii.inventory_id = ci.id AND v.object_id IS NULL AND (v.payload::jsonb) ->> :field = 'true'))), 0)
          FROM snapshot_chat_inventories sci JOIN chat_inventories ci ON ci.id = sci.inventory_id
         WHERE sci.snapshot_id = :s"""), {"s": snapshot_id, "field": SOURCE_UNAVAILABLE_FIELD}) or 0)


async def _export_swept(session_factory, snapshot, refused):
    """({chat id: time}, last whole-history sweep) for refused chats without a capture that the prior backup's
    export sweep found empty: their history up to that sweep (less CHAT_INCREMENTAL_OVERLAP_MIN) is known
    empty. A chat whose rows failed to capture is not in that list: it is swept in full again. Empty when
    the whole history is due again: its last sweep is older than CHAT_INCREMENTAL_RECONCILE_HOURS (the
    weekly full read every chat gets), or unknown (a backup from before this record)."""
    async with session_factory() as session:
        prior = await _prior_snapshot_id(session, snapshot)
        extra = (await session.get(Snapshot, prior)).extra_data if prior else None
    known = (((extra or {}).get("chat_catalogue_scopes") or {}).get("resource") or {})
    sweep = known.get("export_sweep") or {}
    try:
        until, full_at = (datetime.fromisoformat(sweep[k]) for k in ("until", "full_at"))
    except (KeyError, TypeError, ValueError):
        return {}, None
    period = timedelta(hours=float(os.getenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "168")))
    if datetime.now(timezone.utc) - full_at >= period:
        return {}, None
    since = until - timedelta(minutes=float(os.getenv("CHAT_INCREMENTAL_OVERLAP_MIN", "15")))
    return {cid: since for cid in refused & set(sweep.get("empty") or ())}, full_at


def _published_query(snapshot_id):
    return (select(SnapshotChatInventory, ChatInventory, ChatCaptureAttempt)
        .join(ChatInventory, ChatInventory.id == SnapshotChatInventory.inventory_id)
        .join(ChatCaptureAttempt, ChatCaptureAttempt.id == SnapshotChatInventory.capture_attempt_id)
        .where(SnapshotChatInventory.snapshot_id == snapshot_id))


def _chat_unit_key(chat_id):
    return 'chat:' + hashlib.sha256(chat_id.encode()).hexdigest()


async def _published_chat(session, scope):
    row = (await session.execute(_published_query(scope.snapshot_id)
        .where(SnapshotChatInventory.chat_id == scope.chat_id))).one_or_none()
    return None if row is None else _published_result(scope, *row)


def _published_result(scope, association, inventory, attempt):
    if inventory.authentication_context_sha256 != authentication_context_fingerprint(scope):
        raise ChatCatalogueConflict("capture configuration changed after a chat inventory was published")
    return CaptureResult("complete" if association.coverage_status == "COMPLETE" else "partial",
        inventory.id, bool(attempt.reused_inventory), inventory.item_count, inventory.logical_bytes,
        association.uploaded_bytes, association.started_at, association.finished_at, association.failure_reason)


_FOLDER_NAME_MAX = 80
_GRAPH_TIME_FRACTION = __import__("re").compile(r"\.(\d{1,})(?=[+-]|Z|$)")


def _graph_time(value):
    """Parse a Graph ISO timestamp (any fraction length, Z or offset) to aware UTC."""
    if not isinstance(value, str) or not value:
        return None
    text = _GRAPH_TIME_FRACTION.sub(lambda m: "." + (m.group(1) + "000000")[:6], value.replace("Z", "+00:00"))
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _member_history_start(member):
    value = member.get("visibleHistoryStartDateTime")
    return None if not isinstance(value, str) or value.startswith("0001-") else _graph_time(value)


def visible_history_start(chat, principal_id):
    """The principal's membership visibleHistoryStartDateTime, or None for full history.

    Teams shares a chat's history from this instant with that member; "0001-01-01"
    means everything. Unknown membership or an unparseable value keeps full history,
    so a backup never silently drops messages it cannot prove are hidden."""
    me = (principal_id or "").lower()
    for member in chat.get("members") or []:
        if isinstance(member, dict) and str(member.get("userId") or "").lower() == me:
            return _member_history_start(member)
    return None


_JOINED = {"#microsoft.graph.membersAddedEventMessageDetail", "#microsoft.graph.membersJoinedEventMessageDetail"}
_LEFT = {"#microsoft.graph.membersDeletedEventMessageDetail", "#microsoft.graph.membersLeftEventMessageDetail"}


def membership_windows(messages, principal_id):
    """[(start, end)] spans in which a former member saw the chat, oldest first, from the membersAdded/
    Joined and membersDeleted/Left system events naming them (self-leave and removal alike). An add opens
    at its visibleHistoryStartDateTime (None: the whole history Teams shared), a leave closes at its own
    time so the leave event stays visible, as in the user's own view (getAllMessages). A first event that
    is a leave means a member from the start. An add never closed ends at the add: the principal is not
    a member now and nothing says when they stopped seeing the chat."""
    me, events = (principal_id or "").lower(), []
    for raw in messages:
        detail = raw.get("eventDetail") if isinstance(raw, dict) else None
        kind = detail.get("@odata.type") if isinstance(detail, dict) else None
        created = _graph_time(raw.get("createdDateTime")) if kind in _JOINED | _LEFT else None
        if created is not None and me in {str((m or {}).get("id") or "").lower() for m in detail.get("members") or []}:
            events.append((created, kind in _JOINED, detail))
    events.sort(key=lambda e: e[0])
    windows, start, added = [], None, None
    open_ = bool(events) and not events[0][1]   # left first: a member from the start
    for created, joined, detail in events:
        if joined and not open_:
            shared = detail.get("visibleHistoryStartDateTime")
            start = None if isinstance(shared, str) and shared.startswith("0001-") else (_graph_time(shared) or created)
            open_, added = True, created
        elif not joined and open_:
            windows.append((start, created))
            open_, start = False, None
    if open_:
        windows.append((start, added))
    return windows


def _departed(chat, principal_id, home_tenant):
    """A group chat listed for the principal whose known membership no longer includes them: they left
    or were removed (Graph keeps listing it and app access returns every later message). 1:1 members never
    change; an empty member list or a chat listed under another tenant (other member identities) is unknown."""
    return (str(chat.get("chatType") or "").lower() != "oneonone" and bool(chat.get("members"))
            and (principal_id or "").lower() not in _chat_members(chat) and not _listed_elsewhere(chat, home_tenant))


# DECISION D4 (akshat-integration-be.md). A former member's group chat that Microsoft refuses (read from the Teams
# export). True: what earlier backups hold of it stays in the new one, as on master. False: only what the export
# returns, as on dev-ak (the export is known to leave some messages out).
DEPARTED_EXPORT_KEEPS_PRIOR = True


def _visibility_filter(chat, principal_id, exclude_message, scope_filter_hash, windows=None):
    """Per-chat exclusion + stable filter hash combining the configured filter and the
    principal's visible-history boundary (unchanged when history is fully visible).
    ``windows`` (a former member, see membership_windows): only messages inside them; the hash marks
    a former member's view, not the windows, which are read only when the chat is captured. Windows only
    grow (a rejoin makes them a member again), so a capture under the same hash never holds too much. The hash
    stays v1 although undated messages are left out now: Graph dates every message, and a new hash would drop
    every former member's kept capture, also of chats Microsoft no longer lets us read."""
    if windows is not None:
        def outside(raw):
            created = _graph_time(raw.get("createdDateTime"))
            if created is None or not any((start is None or start <= created) and created <= end
                                          for start, end in windows):
                return True
            return bool(exclude_message is not None and exclude_message(raw))
        return outside, hashlib.sha256(json.dumps(["chat-membership-windows-v1", scope_filter_hash],
                                                  separators=(",", ":")).encode()).hexdigest()
    boundary = visible_history_start(chat, principal_id)
    if boundary is None:
        return exclude_message, scope_filter_hash

    def excluded(raw):
        created = _graph_time(raw.get("createdDateTime"))
        if created is not None and created < boundary:
            return True
        return bool(exclude_message is not None and exclude_message(raw))

    digest = hashlib.sha256(json.dumps(["chat-visible-history-v1", scope_filter_hash, boundary.isoformat()],
                                       separators=(",", ":")).encode()).hexdigest()
    return excluded, digest


async def _membership_events(source, chat_id):
    """The chat's membership system events (one read of its pages; only for a former member)."""
    events = []
    async for page in source.iter_message_pages(chat_id):
        events.extend(raw for raw in page if isinstance(raw, dict) and isinstance(raw.get("eventDetail"), dict)
                      and raw["eventDetail"].get("@odata.type") in _JOINED | _LEFT)
    return events


def chat_folder(chat, principal_id):
    """Folder label for a chat: topic, else the other members (1:1 → the other person,
    group → "A, B, C" or "A, B +N more"), else a hash. Labels are presentation only."""
    topic = chat.get("topic")
    if isinstance(topic, str) and topic.strip():
        display = topic.strip()
    else:
        me = (principal_id or "").lower()
        others = []
        for member in chat.get("members") or []:
            if not isinstance(member, dict):
                continue
            name = member.get("displayName")
            if isinstance(name, str) and name.strip() and str(member.get("userId") or "").lower() != me:
                others.append(name.strip())
        others.sort(key=lambda n: (n.casefold(), n))  # Graph's member order varies between runs
        if not others:
            display = "Chat " + hashlib.sha256(chat["id"].encode()).hexdigest()[:8]
        elif str(chat.get("chatType") or "").lower() == "oneonone":
            display = others[0]
        else:
            picked = []
            for name in others:
                candidate = ", ".join([*picked, name])
                if picked and len(candidate) > _FOLDER_NAME_MAX:
                    break
                picked.append(name)
            display = ", ".join(picked)
            if len(picked) < len(others):
                display += f" +{len(others) - len(picked)} more"
    return "chats/" + display.replace("/", "-")


_POSTPONED = object()
_REFUSED = object()
_REFUSED_ELSEWHERE = "hosted in another organization's tenant; Microsoft refuses app access"
_INACCESSIBLE = "Microsoft refused access; its Teams export shows no messages to this user"
_NO_THREAD = ("Microsoft has no message thread for this chat (404/410 Not Found, e.g. a meeting chat nobody wrote in); "
              "its Teams export shows no messages to this user")


def _capture_order(chat_ids, principal, first=()):
    """Members of one group chat must not all reach it at the same moment: each would capture
    and upload it in full before any could derive from another's finished capture. Chats
    other members are waiting on this member to capture (``first``) come first."""
    return sorted(chat_ids, key=lambda cid: (cid not in first,
                                             hashlib.sha256((principal + "\x00" + cid).encode()).digest()))


def _chat_members(chat):
    return {str(m.get("userId") or "").lower() for m in chat.get("members") or [] if isinstance(m, dict)}


def _capture_owner(chat, principal, peers, *, skip_owner=None):
    """The member whose backup captures a shared chat in this run; the others copy their visible
    part of it. It is the one who sees the most history (earliest visibleHistoryStartDateTime,
    full history first) among this member and the chat's members backed up in this run
    (``peers``, lower-case). Graph lists every member's start, and ties go to a fixed hash,
    so every member's worker picks the same capturer whatever order the workers run in.
    Excluding the owner selects one alternate among current members, or none."""
    # Only current members: a donor must be a member to be copied from, and someone who left still
    # lists the chat but is invisible to the members' workers.
    me = (principal or "").lower()
    # Look up members in the run index. Preserve the first membership record,
    # exactly as visible_history_start does for repeated user IDs.
    candidates = {}
    for record in chat.get("members") or ():
        if not isinstance(record, dict):
            continue
        key = str(record.get("userId") or "").lower()
        if key != skip_owner and (key == me or key in peers) and key not in candidates:
            candidates[key] = record
    if not candidates:
        return me if skip_owner is None else None
    if len(candidates) == 1:
        return next(iter(candidates))

    def rank(member):
        start = _member_history_start(candidates[member])
        return (start is not None, start or datetime.min.replace(tzinfo=timezone.utc),
                hashlib.sha256((str(chat.get("id")) + "\x00" + member).encode()).digest())
    return min(candidates, key=rank)


def _hosted_elsewhere(chat, home_tenant, result) -> bool:
    """A chat hosted in another organization's tenant that Microsoft let us read nothing of
    (it answers app access with 403): listed as hosted elsewhere, not our failure. Graph lists
    some cross-organization chats as chatType unknownFutureValue with no tenantId at all
    (Railway 2026-11-04: every such chat answered 403 InsufficientPrivileges)."""
    # An export capture that ran (cut short or rejected) read the chat: ours to finish, not hosted-elsewhere
    # (fresh-1 2026-12-06: the 26k-row meeting chat, capped after three interrupted tries, reported complete).
    return (_listed_elsewhere(chat, home_tenant) and result.outcome == "failed" and not result.item_count
            and result.failure_reason not in _EXPORT_READ_IT)


_EXPORT_READ_IT = ("chat_export_fallback interrupted", "chat_export_fallback rejected")


def _listed_elsewhere(chat, home_tenant) -> bool:
    chat = chat or {}
    tenant = chat.get("tenantId")
    elsewhere = (tenant.lower() != home_tenant.lower() if isinstance(tenant, str) and tenant
                 else chat.get("chatType") == "unknownFutureValue")
    return isinstance(home_tenant, str) and bool(home_tenant) and elsewhere


async def _refused_elsewhere(source, chat, home_tenant):
    """One request settles a chat listed under another organization that Microsoft refuses (403):
    no capture attempt, so nothing is postponed or waited on (Railway 2026-11-05: Rohit's 92 such
    chats were re-attempted every run, ~7 of a 25-minute incremental). None means capture it."""
    if not _listed_elsewhere(chat, home_tenant):
        return None
    from shared.chat_capture_graph import ChatGraphError
    try:
        await source.latest_message_change(chat["id"])
    except ChatGraphError as exc:
        if exc.status_code == 403:
            now = datetime.now(timezone.utc)
            return CaptureResult("failed", None, False, 0, 0, 0, now, now, _REFUSED_ELSEWHERE)
    return None


_REFUSING_STATUSES = (403, 404, 410)


def _message_read_refused(evidence_history):
    """The status (truthy) with which Microsoft refused this chat's messages outright, else None: listing
    them answered 403 ("Tenant Id mismatch", InsufficientPrivileges, "The chat is no longer accessible"),
    or 404/410 NotFound (TM 2026-12: meeting chats, on every read). 401, 429 and 5xx are not refusals."""
    return next((error["status_code"] for entry in evidence_history or [] if isinstance(entry, dict)
                 for error in entry.get("capture_errors") or [] if isinstance(error, dict)
                 if error.get("phase") == "message_enumeration" and error.get("status_code") in _REFUSING_STATUSES), None)


EXPORT_INTERRUPTS_PER_RUN = 3


def _refused_in_this_run(state, failure_reason, evidence_history, interrupted=0) -> bool:
    """Refused (above) earlier in this snapshot's run: later turns settle it without reading it again (Azure
    rehearsal 2026-12-04: re-read every turn, 2 paced requests plus waits each). It stays failed, so the
    snapshot is PARTIAL and names it, and the next backup reads it again. It still goes to the export sweep
    (``_refused``) each turn until that captures it, or rejects it: a rejected export attempt keeps only its
    provenance, and retrying re-read the whole export every turn for good (fresh-1 2026-12-05: 26k rows)."""
    # An export capture a handed-back turn cut short is retried next turn, ``EXPORT_INTERRUPTS_PER_RUN`` times:
    # one that outlasts every turn (fresh-1 2026-12-05: 26k rows) would otherwise restart at page 1 for good.
    return state == "FAILED" and (bool(_message_read_refused(evidence_history))
                                  or failure_reason == "chat_export_fallback rejected"
                                  or interrupted >= EXPORT_INTERRUPTS_PER_RUN)


async def _refused(session_factory, snapshot_id, cid, result):
    """The status (truthy) with which Microsoft refused this chat's messages outright (nothing read): settled
    from another tenant's listing (403), or this snapshot's latest attempt failed listing them
    (``_message_read_refused``). None otherwise."""
    if result.outcome != "failed" or result.item_count:
        return None
    if result.failure_reason == _REFUSED_ELSEWHERE:
        return 403, None, None
    async with session_factory() as session:
        history = await session.scalar(select(ChatCaptureAttempt.evidence_history).where(
            ChatCaptureAttempt.snapshot_id == snapshot_id, ChatCaptureAttempt.chat_id == cid)
            .order_by(ChatCaptureAttempt.generation.desc()).limit(1))
    status = _message_read_refused(history)
    if not status:
        return None
    error = next((e for entry in history or [] if isinstance(entry, dict) for e in entry.get("capture_errors") or []
                  if isinstance(e, dict) and e.get("phase") == "message_enumeration" and e.get("status_code") == status), {})
    return status, error.get("provider_code"), error.get("provider_inner_code")


_CHAT_KINDS = {"oneOnOne": "1:1 chat", "group": "group chat", "meeting": "meeting chat"}


def _refusal_detail(chat, home_tenant, status, codes):
    """Why Microsoft refused a chat, for the customer: HTTP status, Graph code and inner code as Microsoft
    answered, the chat's type and whether it is hosted in this organization (its listed tenantId)."""
    chat = chat or {}
    code, inner = codes or (None, None)
    answer = f"HTTP {status}" + (f" {code}" if code else "") + (f", inner {inner}" if inner else "")
    tenant = chat.get("tenantId")
    where = ("hosted in another organization" if _listed_elsewhere(chat, home_tenant) else
             "hosted in this organization" if isinstance(tenant, str) and tenant else "hosting organization not listed")
    return f" ({answer}; {_CHAT_KINDS.get(chat.get('chatType'), 'chat')} {where})"


def _delta_enabled() -> bool:
    return os.getenv("CHAT_DELTA_BULK_LINK", "true").strip().lower() not in ("0", "false", "no", "off")


def _promote_on_partial() -> bool:
    """Off: the feed cursor moves only when a run is complete, as before."""
    return os.getenv("CHAT_DELTA_PROMOTE_ON_PARTIAL", "true").strip().lower() not in ("0", "false", "no", "off")


async def _merge_resource_metadata(session, resource_id, add: dict, drop=(), *, expected_pending=None):
    """Merge keys into a resource's metadata in the database (other writers keep theirs)."""
    await session.execute(text("""UPDATE resources SET metadata = ((COALESCE(metadata::jsonb, '{}'::jsonb)
        - CAST(:drop AS text[])) || CAST(:add AS jsonb))::json WHERE id = :resource
        AND (CAST(:expected AS jsonb) IS NULL OR
             COALESCE(metadata::jsonb->'chat_delta_pending', '{}'::jsonb) = CAST(:expected AS jsonb))"""),
        {"resource": resource_id, "drop": list(drop), "add": json.dumps(add),
         "expected": json.dumps(expected_pending) if expected_pending is not None else None})


async def _chat_delta_round(session_factory, source, *, resource_id, snapshot_id, principal, since, prior=None):
    """This snapshot's round of the principal's chat-message delta feed, recorded on the resource so a
    resumed turn reuses it: (ids of chats changed since the snapshot whose run started the saved
    cursor, or None when unknown; that snapshot's id). The new cursor is promoted when this snapshot
    settles with anything published, complete or not: the feed is per user and certifies no chat, and a
    chat not COMPLETE in the cursor's snapshot is read again (retry_chats). A cursor older than ``prior``
    (the newest settled backup: an upgrade from a build that promoted only complete runs, or the cursor's
    backup is gone) is not replayed: a new feed starts at ``prior``'s run start and ``prior`` is the baseline.
    None when the feed is not used."""
    feed = (chat_trace.TURN.get() or {}).setdefault("feed", {"mode": "off"})
    if not _delta_enabled() or not hasattr(source, "message_delta"):
        return None
    async with session_factory() as session:
        metadata = (await session.get(Resource, resource_id)).extra_data or {}
        pending, saved = metadata.get("chat_delta_pending") or {}, metadata.get("chat_delta_cursor") or {}
        try:
            cursor_at = await session.scalar(select(Snapshot.created_at).where(
                Snapshot.id == UUID(saved["snapshot_id"]))) if saved.get("snapshot_id") else None
        except ValueError:
            cursor_at = None
        # How old the saved feed position is: its backup's start.
        feed["cursor_at"] = cursor_at.isoformat() if cursor_at else None
        anchor = stale = None
        if prior is not None and _promote_on_partial():
            # Every COMPLETE chat of the prior was read, derived (donor read after its job started) or checked
            # unchanged after its job started.
            times = (await session.execute(select(Snapshot.created_at, Snapshot.started_at, Job.created_at)
                .outerjoin(Job, Job.id == Snapshot.job_id).where(Snapshot.id == prior))).one()
            anchor = min(t for t in times if t is not None).replace(tzinfo=timezone.utc)
            stale = saved.get("snapshot_id") != str(prior) and (cursor_at is None or cursor_at < times[0])
    if (pending.get("snapshot_id") == str(snapshot_id) and pending.get("principal") == principal
            and pending.get("scope") == source.permission_scope_hash):
        changed = pending.get("changed")
        feed["mode"] = "pending"
        return (None if changed is None else set(changed)), pending.get("since_snapshot")
    if saved.get("snapshot_id") == str(snapshot_id):
        # Redelivered after this run's finish promoted its round: a new round from there would move the
        # checkpoint past edits of chats this run already read. Its chats are all settled.
        feed["mode"] = "settled"
        return None
    changed = link = since_snapshot = None
    if (saved.get("link") and not stale and saved.get("principal") == principal
            and saved.get("scope") == source.permission_scope_hash):
        try:
            changed, link = await source.message_delta(saved["link"])
            since_snapshot, feed["mode"] = saved.get("snapshot_id"), "resumed"
        except Exception as exc:
            logging.getLogger(__name__).warning("chat_delta_resume_failed resource=%s error=%s status=%s snapshot=%s",
                                                resource_id, type(exc).__name__, getattr(exc, "status_code", None), snapshot_id)
            changed, feed["mode"] = None, "resume_failed:" + type(exc).__name__
    if link is None:
        overlap = timedelta(minutes=float(os.getenv("CHAT_INCREMENTAL_OVERLAP_MIN", "15")))
        # From the newest backup; if Microsoft refuses that, from now: this run then checks every chat itself, and
        # the next one has a position.
        starts = [(anchor - overlap, prior)] if anchor is not None else []
        for start, base in [*starts, (since - timedelta(minutes=5), None)]:
            try:
                fresh, link = await source.message_delta(None, since=start)
            except Exception as exc:
                logging.getLogger(__name__).warning("chat_delta_start_failed resource=%s error=%s status=%s snapshot=%s",
                                                    resource_id, type(exc).__name__, getattr(exc, "status_code", None), snapshot_id)
                feed["mode"] = "start_failed:" + type(exc).__name__
                continue
            started = "restarted" if base else "started"
            feed["mode"] = started if feed["mode"] == "off" else feed["mode"] + "+" + started
            if base:
                changed, since_snapshot = fresh, str(prior)
                logging.getLogger(__name__).info("chat_delta_restarted resource=%s snapshot=%s base=%s stale=%s changed=%s",
                                                 resource_id, snapshot_id, prior, bool(stale), len(fresh))
            break
    old_pending = pending
    pending = {"snapshot_id": str(snapshot_id), "link": link, "since_snapshot": since_snapshot,
               "changed": sorted(changed) if changed is not None else None,
               "principal": principal, "scope": source.permission_scope_hash,
               "hash_links": True}   # this build began the run: see chat_hash_links

    async def record(session):
        await _merge_resource_metadata(session, resource_id, {"chat_delta_pending": pending},
                                       expected_pending=old_pending)
    await run_catalogue_transaction(session_factory, record)
    return changed, since_snapshot


async def stamp_chat_list_done(session_factory, snapshot_id):
    """Status only (Activity shows "Finding chats…" until it lands): the user's chat list is enumerated.
    One atomic jsonb merge (refresh_catalogue_progress and other writers keep their keys); first stamp wins, so a
    resumed turn's re-list writes nothing; settled backups are never touched. Never fails the backup."""
    try:
        async with session_factory() as session:
            await session.execute(text("""
                UPDATE snapshots SET extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb)
                    || jsonb_build_object('chat_list_done_at', CAST(:at AS text)))::json
                 WHERE id = CAST(:sid AS uuid) AND status = 'IN_PROGRESS'
                   AND NOT (COALESCE(extra_data::jsonb, '{}'::jsonb) ? 'chat_list_done_at')"""),
                {"sid": str(snapshot_id), "at": datetime.now(timezone.utc).isoformat()})
            await session.commit()
    except Exception as exc:
        logging.getLogger(__name__).warning("chat_list_done_stamp_failed snapshot=%s error=%s",
                                            snapshot_id, type(exc).__name__)


async def _chat_list(source):
    chats = {}
    async for chat in source.iter_chats():
        cid = chat.get("id") if isinstance(chat, dict) else None
        if not isinstance(cid, str) or not cid:
            raise ChatCatalogueIntegrityError("chat listing contains an invalid source identity")
        observed = {"id": cid, "topic": chat.get("topic"), "chatType": chat.get("chatType")}
        if cid in chats and {k: chats[cid][k] for k in observed} != observed:
            raise ChatCatalogueConflict("chat listing changed while it was being enumerated")
        chats[cid] = {**observed, "members": chat.get("members") or [], "tenantId": chat.get("tenantId")}
    return chats


def _turn_waits(entry):
    return {"requests": entry.requests, "retry_after_s": entry.throttle_wait_s, "admission_s": entry.admission_wait_s,
            "pace_s": entry.pace_wait_s} if entry is not None else {}


async def run_chat_catalogue_resource(*, snapshot_id, session_factory, **kwargs):
    """Return None only for an eligible disabled legacy path; never downgrade.
    full_backup: a requested full backup re-reads every chat (no unchanged-chat reuse).
    Every turn, however it ends, logs ``chat_turn_phases`` and appends its record to
    snapshots.extra_data.chat_turns (newest CHAT_TURN_RECORDS_MAX, default 48; chat_turns_dropped counts the
    rest): phases, chat counts by path, direct checks and what they overruled, the feed round, refused chats,
    the export sweep, requests and Microsoft/our waits. TM 2026-12-22: worker logs rotate, the database stays."""
    turn = {"phases": {}, "paths": {}, "probes": 0, "probes_shared": 0, "probe_changed": 0, "feed_missed": 0}
    token, began, before = chat_trace.TURN.set(turn), time.monotonic(), _turn_waits(resource_progress.current())
    end = "finished"
    try:
        return await _run_chat_turn(snapshot_id=snapshot_id, session_factory=session_factory, **kwargs)
    except BaseException as exc:
        from shared.provider_runtime import ProviderTurnDeferred
        end = ("deferred:" + (chat_trace.label(str(exc)) or "other") if isinstance(exc, ProviderTurnDeferred)
               else "cancelled" if isinstance(exc, asyncio.CancelledError) else "error:" + type(exc).__name__)
        raise
    finally:
        chat_trace.TURN.reset(token)
        if "at" in turn:
            after = _turn_waits(resource_progress.current())
            record = {k: v for k, v in turn.items() if not k.startswith("_")}
            record.update({k: round(v - before.get(k, 0), 1) for k, v in after.items()} if after
                          else dict.fromkeys(("requests", "retry_after_s", "admission_s", "pace_s")))
            record.update(end=end, s=round(time.monotonic() - began, 1),
                          phases={k: round(v, 2) for k, v in turn["phases"].items()})
            logging.getLogger(__name__).info("chat_turn_phases snapshot=%s chats=%s captured=%s end=%s %s", snapshot_id,
                record.get("chats"), record.get("processed"), end,
                " ".join(f"{k}_s={turn['phases'].get(k, 0):.2f}" for k in ("list", "delta", "link", "capture", "final_list", "finish")))
            if end != "cancelled":
                await resource_progress.record(session_factory, snapshot_id, "chat_turns", record,
                                               os.getenv("CHAT_TURN_RECORDS_MAX") or 48)


async def _run_chat_turn(*, resource_id, snapshot_id, writer_enabled, graph_client,
        session_factory, storage, partition_filter=None, partition_id=None,
        exclude_message=None, scope_filter_hash=None, check_cancelled=None, concurrency=1,
        snapshot_lease_token=None, partition_lease_token=None, job_lease_token=None, full_backup=False):
    from shared.provider_runtime import (unit_scope, checkpoint_unit, check_provider_turn,
        ProviderTurnDeferred, current_execution, other_provider_work_waiting, yield_provider_turn)
    from shared.chat_capture import (capture_changed_only, capture_chat_inventory, capture_from_export, derive_shared_chat,
                                     export_fallback_enabled, reconcile_unchanged_chat, reuse_unchanged_chat,
                                     SHARED_CAPTURE_BUSY, _EXPORT_EPOCH, AskAgain, closed_sites_answering)
    from shared.provider_admission import ProviderDeferred
    from shared.provider_runtime import defer_provider
    from shared.chat_capture_graph import pinned_chat_source, effective_capture_scope_hash
    from shared.chat_capture_storage import lost_content_known
    if type(concurrency) is not int or concurrency < 1:
        raise ValueError("chat capture concurrency must be positive")
    if exclude_message is not None and not scope_filter_hash:
        raise ValueError("chat exclusions require a stable configured scope hash")
    async def cancel_check():
        check_provider_turn()
        if check_cancelled is not None:
            await check_cancelled()
    await cancel_check()
    async def prepare(session):
        return await adopt_chat_catalogue(session, resource_id=resource_id, snapshot_id=snapshot_id,
            writer_enabled=writer_enabled, backend_id=storage.active_backend_id(),
            partition_id=partition_id, snapshot_lease_token=snapshot_lease_token,
            partition_lease_token=partition_lease_token, job_lease_token=job_lease_token)
    if not await run_catalogue_transaction(session_factory, prepare):
        return None
    async with session_factory() as session:
        snapshot = await session.get(Snapshot, snapshot_id)
        resource = await session.get(Resource, resource_id)
        if snapshot.status != SnapshotStatus.IN_PROGRESS:
            return await catalogue_snapshot_result(session, snapshot_id)
        principal = (resource.extra_data or {}).get("user_id") or resource.external_id
        # Files a build up to 731bba0e lost to a raw "#" in their link are asked for again (hash_link_debt)
        # until a run this build began has moved the cursor, complete or not: a chat it left incomplete is read
        # whole again anyway. Files nobody answered for (still_owed) keep it open for this user, three runs in all.
        # A later backup of an old build is not the marked one and re-opens the check.
        prior = await _prior_snapshot_id(session, snapshot)
        hash_links = AskAgain(prior is not None and (resource.extra_data or {}).get("chat_hash_links") != str(prior))
        tenant_id, backend_id = resource.tenant_id, snapshot.backend_id
        if partition_id is None:
            # Capture omitted parent tokens ONCE before source work; later
            # finalizers must not read a replacement owner's token.
            if snapshot_lease_token is None:
                snapshot_lease_token = int(snapshot.lease_token or 0)
            if job_lease_token is None:
                job_lease_token = int((await session.get(Job, snapshot.job_id)).lease_token or 0)
        # Other members' chat backups in this run, planned or started: a shared chat is captured once,
        # by the member who sees the most history; the others copy it. The batch creates its backups
        # one by one (Railway: 16 s apart), so the planned list counts members whose backup is not
        # created yet.
        job_id, peers = snapshot.job_id, {}
        if job_id:
            planned = set((await session.get(Job, job_id)).batch_resource_ids or [])
            planned |= set((await session.scalars(select(Snapshot.resource_id).where(Snapshot.job_id == job_id))).all())
            planned.discard(resource.id)
            if planned:
                peer_ids = any_(bindparam(None, list(planned), type_=ARRAY(PGUUID(as_uuid=True))))
                members = select(Resource.id, Resource.external_id, Resource.extra_data["user_id"].as_string()).where(
                    Resource.id == peer_ids, Resource.id != resource.id, Resource.tenant_id == tenant_id,
                    Resource.type == ResourceType.USER_CHATS)
                peers = {str(user or external).lower(): rid
                         for rid, external, user in (await session.execute(members)).all()}
        published = set((await session.scalars(select(SnapshotChatInventory.chat_id)
            .where(SnapshotChatInventory.snapshot_id == snapshot_id))).all())
        allowed = None
        if partition_filter is not None:
            if not isinstance(partition_filter, dict) or "chatIds" not in partition_filter:
                raise ChatCatalogueAdoptionError("chat partition scope has no chatIds allowlist")
            ids = partition_filter["chatIds"]
            if not isinstance(ids, list) or any(not isinstance(cid, str) or not cid for cid in ids):
                raise ChatCatalogueAdoptionError("chat partition allowlist contains invalid source identities")
            allowed = set(ids)
        if partition_id is not None:
            payload = await session.scalar(select(SnapshotPartition.payload).where(SnapshotPartition.id == partition_id))
            if allowed != set((payload or {}).get("chat_ids") or []):
                raise ChatCatalogueAdoptionError("chat partition allowlist differs from its claimed scope")
    started = datetime.now(timezone.utc)
    turn = chat_trace.TURN.get()
    turn = turn if turn is not None else {"phases": {}, "paths": {}}
    turn.update(at=started.isoformat(), _started=started)
    def path(name):
        turn["paths"][name] = turn["paths"].get(name, 0) + 1
    # Yielding costs a re-claim and a full chat re-list; keep a fresh turn
    # productive for at least this long after its listing before fair checkpoints apply.
    turn_started, min_turn_s = time.monotonic(), float(os.getenv("CHAT_TURN_MIN_SECONDS", "60"))
    # errors: resource-level problems; incomplete: {chat id: why that chat is not complete}.
    errors, completed, planned, selected, external, incomplete = [], 0, 0, set(), [], {}
    stopped = {}   # {chat id: provider_error record of the exception that ended its capture}
    inaccessible = {}   # refused, and the user's whole Teams export holds nothing of it: named, not PARTIAL
    chats = {}   # the run's chat listing; names the chats the summary lists
    # Chats Microsoft refused directly this turn (403/404/410), captured after the loop from one export sweep.
    refused, refused_status, export_empty, export_fallback = {}, {}, [], export_fallback_enabled()
    refused_codes = {}   # chat id: (Graph code, inner code) of its refusal
    export_window = {}   # this turn's export sweep: since, until, full_at (last whole-history sweep)
    laps, lap_at, processed = turn["phases"], [turn_started], 0
    def lap(name):
        now = time.monotonic()
        laps[name], lap_at[0] = laps.get(name, 0) + now - lap_at[0], now
    try:
        async with pinned_chat_source(graph_client, principal_id=principal) as source:
            source.snapshot_id = snapshot_id
            chats = await _chat_list(source)
            lap("list")
            await stamp_chat_list_done(session_factory, snapshot_id)
            # The next turn lists every chat again (1 request/s per user), so a turn works for at
            # least 4x its own listing time: listing stays under 1/5 of the run instead of growing
            # with chats x turns. ponytail: a stored per-run chat list would drop re-lists entirely.
            turn_started, min_turn_s = time.monotonic(), max(min_turn_s, 4 * laps["list"])
            selected = set(chats) if allowed is None else set(chats) & allowed
            planned = len(chats) if allowed is None else len(allowed)
            turn["chats"] = planned
            if allowed is not None and allowed - set(chats):
                errors.append("some planned chats are no longer visible to the capture principal")
            if published - selected and allowed is None:
                errors.append("chat membership changed across capture attempts")
            shared_capture = os.getenv("CHAT_SHARED_CAPTURE", "true").lower() not in ("0", "false", "no", "off")
            me = principal.lower()
            owners = {cid: _capture_owner(chats[cid], principal, peers) for cid in selected} if shared_capture else {}
            mine_for_others = {cid for cid, owner in owners.items()
                               if owner == me and any(uid in peers for uid in _chat_members(chats[cid]))}
            keys = _capture_order(selected, principal, mine_for_others) if shared_capture else sorted(selected)
            # Each user's backup holds the history Teams shares with that user; a former member's, only the
            # periods they were a member (windows read when the chat is captured; none read hides everything).
            departed = {cid for cid in keys if _departed(chats[cid], principal, getattr(source, "home_tenant_id", None))}
            filters = {cid: _visibility_filter(chats[cid], principal, exclude_message, scope_filter_hash,
                                               () if cid in departed else None) for cid in keys}
            windows_read = set()
            def chat_scope(cid):
                return ChatCaptureScope(snapshot_id, resource_id, tenant_id, cid, principal,
                    effective_capture_scope_hash(source.permission_scope_hash, filters[cid][1]),
                    backend_id, partition_id, snapshot_lease_token=snapshot_lease_token,
                    partition_lease_token=partition_lease_token, job_lease_token=job_lease_token)
            def covers_for(cid):
                chat, mine = chats[cid], visible_history_start(chats[cid], principal)
                members = {str(m.get("userId") or "").lower() for m in chat.get("members") or [] if isinstance(m, dict)}
                def covers(donor, recorded_filter):
                    # The donor's capture holds everything this member sees: same configured
                    # filter, and its visible history starts no later than this member's.
                    if (donor or "").lower() not in members:
                        return False
                    if recorded_filter != _visibility_filter(chat, donor, exclude_message, scope_filter_hash)[1]:
                        return False
                    theirs = visible_history_start(chat, donor)
                    return theirs is None or (mine is not None and theirs <= mine)
                return covers
            async def owner_will_capture(cid, final):
                """Another member of this run sees more of the chat and has not captured it yet."""
                owner = owners.get(cid)
                if owner is None or owner == me:
                    return False
                async with session_factory() as session:
                    theirs = (await session.execute(select(Snapshot.id, Snapshot.status).where(
                        Snapshot.job_id == job_id, Snapshot.resource_id == peers[owner])
                        .order_by(Snapshot.created_at.desc()).limit(1))).first()
                    if theirs is None:
                        # Its backup is not created yet: leave the chat for later, never wait on it at the end.
                        return not final
                    if theirs.status != SnapshotStatus.IN_PROGRESS:
                        return False
                    if await session.scalar(select(SnapshotChatInventory.chat_id).where(
                            SnapshotChatInventory.snapshot_id == theirs.id, SnapshotChatInventory.chat_id == cid).limit(1)) is not None:
                        return False
                    # Its own attempt failed (Microsoft 403/423...): it will not publish the chat, and members
                    # waiting on such capturers waited on each other for good (Railway 2026-11-05).
                    latest = await session.scalar(select(ChatCaptureAttempt.state).where(
                        ChatCaptureAttempt.snapshot_id == theirs.id, ChatCaptureAttempt.chat_id == cid)
                        .order_by(ChatCaptureAttempt.created_at.desc()).limit(1))
                    if latest is None and final:
                        waited = set((await session.scalars(select(ProviderWork.snapshot_id).where(
                            ProviderWork.snapshot_id.in_((theirs.id, snapshot_id)),
                            ProviderWork.last_reason == "shared_chat_wait").distinct())).all())
                        if theirs.id in waited:
                            # A parked owner may lack this chat entirely. Avoid a mutual wait.
                            return False
                        # A large incremental can spend many minutes checking unrelated chats before
                        # starting this one. After one hand-back, let one alternate read its own view
                        # through normal capture. An active attempt or published inventory wins above.
                        if (snapshot_id in waited and not full_backup and partition_id is None and allowed is None
                                and _capture_owner(chats[cid], principal, peers, skip_owner=owner) == me):
                            logging.getLogger(__name__).info(
                                "chat_shared_alternate snapshot=%s owner_snapshot=%s chat_hash=%s",
                                snapshot_id, theirs.id, hashlib.sha256(cid.encode()).hexdigest())
                            return False
                    return latest != "FAILED"
            async def capture(cid, final=True):
                await cancel_check()
                scope = chat_scope(cid)
                async with session_factory() as session:
                    previous = await _published_chat(session, scope)
                    # A suspended capture goes straight to its resume: every fast path begins a capture of
                    # its own (dropping the kept rows) and may then reject, restarting the read at page 1.
                    latest = (await session.execute(select(ChatCaptureAttempt.state, ChatCaptureAttempt.failure_reason,
                        ChatCaptureAttempt.evidence_history).where(
                        ChatCaptureAttempt.snapshot_id == scope.snapshot_id, ChatCaptureAttempt.chat_id == cid)
                        .order_by(ChatCaptureAttempt.generation.desc()).limit(1))).first()
                    resuming = resume_enabled() and latest is not None and tuple(latest[:2]) == ("SUPERSEDED", RESUMABLE)
                    interrupted = 0
                    if latest is not None and latest.failure_reason == "chat_export_fallback interrupted":
                        interrupted = await session.scalar(select(func.count()).select_from(ChatCaptureAttempt).where(
                            ChatCaptureAttempt.snapshot_id == scope.snapshot_id, ChatCaptureAttempt.chat_id == cid,
                            ChatCaptureAttempt.failure_reason == "chat_export_fallback interrupted"))
                via = None
                if previous is None and latest is not None and _refused_in_this_run(*latest, interrupted):
                    now = datetime.now(timezone.utc)
                    previous, via = CaptureResult("failed", None, False, 0, 0, 0, now, now, latest.failure_reason), "refused_before"
                fast = not full_backup and not resuming and cid not in retry_chats
                if previous is None:
                    previous = await _refused_elsewhere(source, chats[cid], getattr(source, "home_tenant_id", None))
                    via = via or (previous and "elsewhere")
                denied_membership = None
                if previous is None and cid in departed:
                    if fast and cid not in changed_chats:
                        # A former member sees nothing new: their own trimmed capture stands, no chat read.
                        kept = dict(scope=scope, session_factory=session_factory, scope_filter_hash=filters[cid][1],
                                    folder_path=chat_folder(chats[cid], principal), frozen=True)
                        previous = (hash_links and await reconcile_unchanged_chat(source=source, storage=storage,
                            hash_links=hash_links, **kept)) or await reuse_unchanged_chat(graph_client=source, **kept)
                        via = via or (previous and "reused")
                    if previous is None and cid not in windows_read:
                        windows_read.add(cid)
                        from shared.chat_capture_graph import ChatGraphError
                        try:
                            windows = membership_windows(await _membership_events(source, cid), principal)
                        except ChatGraphError as exc:
                            if exc.status_code not in _REFUSING_STATUSES:
                                raise
                            # Without the member's windows a donor would publish an empty
                            # inventory as complete. Only the principal's export can settle it.
                            denied_membership = exc.status_code, getattr(exc, "code", None), getattr(exc, "inner_code", None)
                            now = datetime.now(timezone.utc)
                            previous = CaptureResult("failed", None, False, 0, 0, 0, now, now,
                                                     "chat membership history unavailable")
                            windows = None
                        if windows is not None:
                            if not windows:
                                logging.getLogger(__name__).warning("chat_membership_unknown resource=%s chat=%s: not a "
                                    "member and no membership event names them; nothing of the chat is kept", resource_id, cid)
                            filters[cid] = _visibility_filter(chats[cid], principal, exclude_message, scope_filter_hash, windows)
                busy = False
                if previous is None and shared_capture and not resuming:
                    previous = await derive_shared_chat(scope=scope, session_factory=session_factory,
                        covers=covers_for(cid), folder_path=chat_folder(chats[cid], principal),
                        exclude_message=filters[cid][0], scope_filter_hash=filters[cid][1])
                    busy = previous is SHARED_CAPTURE_BUSY
                    if busy:
                        previous = None
                    via = via or (previous and "derived")
                if previous is None and fast and cid not in changed_chats:
                    # Changed-only capture checks for missed edits itself. Never discard a positive feed.
                    previous = await reuse_unchanged_chat(scope=scope, graph_client=source,
                        session_factory=session_factory, folder_path=chat_folder(chats[cid], principal),
                        exclude_message=filters[cid][0], scope_filter_hash=filters[cid][1], hash_links=hash_links)
                    via = via or (previous and "reused")
                if previous is None and shared_capture and (busy or await owner_will_capture(cid, final)):
                    # Another member of this run is capturing it (busy) or will: leave it for now.
                    if not final:
                        path("postponed")
                        return _POSTPONED
                    if current_execution() is not None:
                        # The turn hands back after the other postponed chats (some are ready by
                        # now); on resume this chat derives from the finished capture.
                        waiting.append(cid)
                        path("shared_wait")
                        return _POSTPONED
                async with unit_scope(_chat_unit_key(cid), 'chat'):
                    result = previous
                    if result is None and cid in changed_chats and fast:
                        # The feed's records of this chat replace only the messages they name.
                        result = await capture_changed_only(scope=scope, source=source,
                            records=feed_records.get(cid), since_snapshot_id=since_snapshot,
                            session_factory=session_factory, storage=storage, folder_path=chat_folder(chats[cid], principal),
                            exclude_message=filters[cid][0], scope_filter_hash=filters[cid][1], hash_links=hash_links)
                        via = via or (result and "changed_only")
                    elif result is None and fast:
                        # Its weekly full check is due: one bounded slice of it instead of every page.
                        result = await reconcile_unchanged_chat(scope=scope, source=source, storage=storage,
                            session_factory=session_factory, folder_path=chat_folder(chats[cid], principal),
                            exclude_message=filters[cid][0], scope_filter_hash=filters[cid][1], hash_links=hash_links)
                        via = via or (result and "reconciled")
                    if result is None:
                        result = await capture_chat_inventory(scope=scope, graph_client=source, storage=storage,
                            session_factory=session_factory, folder_path=chat_folder(chats[cid], principal),
                            exclude_message=filters[cid][0], scope_filter_hash=filters[cid][1])
                        via = via or "full"
                    if export_fallback and (refusal := denied_membership or await _refused(session_factory, snapshot_id, cid, result)):
                        refused[cid] = result   # its unit is settled with the export fallback below
                        refused_status[cid], refused_codes[cid] = refusal[0], refusal[1:]
                        path("refused")
                        return _REFUSED
                    path(via or "other")
                    try:
                        await run_catalogue_transaction(session_factory,
                            lambda session: refresh_catalogue_progress(session, scope))
                    except Exception as exc:
                        # Progress is advisory; a failed refresh cannot undo a
                        # durable publication or replay Graph/storage work.
                        logging.getLogger(__name__).warning("chat live progress refresh failed (%s)", type(exc).__name__)
                    # A chat hosted in another organization is done, not failed (same rule as the snapshot).
                    done = result.outcome == 'complete' or _hosted_elsewhere(
                        chats.get(cid), getattr(source, "home_tenant_id", None), result)
                    # A finished chat is progress: the work's idle deadline restarts (finding D[5]).
                    await checkpoint_unit(receipt_id=str(result.inventory_id), state='COMPLETED' if done else 'FAILED',
                                          extend=done)
                    return result
            changed_chats, feed_records, since_snapshot = set(), {}, None
            retry_chats = set()
            if (snapshot.extra_data or {}).get("chat_reused_prior"):
                # Delivered again after an earlier turn pointed the whole backup at its unchanged source.
                completed, keys = completed + len(keys), []
            if partition_id is None and allowed is None:
                link_source = None
                delta = await _chat_delta_round(session_factory, source, resource_id=resource_id,
                    snapshot_id=snapshot_id, principal=principal, since=started, prior=prior)
                changed, since_snapshot = delta if delta is not None else (None, None)
                # Each chat's baseline is its COMPLETE publication in the backup this run starts from; a chat
                # without one there (incomplete, failed, never reached, new) owes a full read. The newest
                # settled backup counts too (a turn resumed from an older round): an old, clean inventory must
                # never hide a newer failed capture.
                bases = {UUID(str(since_snapshot)) if since_snapshot else None, prior} - {None}
                if not full_backup:
                    async with session_factory() as session:
                        for base in bases:
                            status = await session.scalar(select(Snapshot.status).where(Snapshot.id == base))
                            if status is None or status == SnapshotStatus.COMPLETED:
                                continue
                            if base == prior and status == SnapshotStatus.PARTIAL:
                                link_source = prior
                            retry_chats |= set(keys).difference(await session.scalars(
                                select(SnapshotChatInventory.chat_id).where(SnapshotChatInventory.snapshot_id == base,
                                    SnapshotChatInventory.coverage_status == "COMPLETE")))
                    if prior is not None and hasattr(source, "site_opened"):
                        hash_links = hash_links._replace(sites=await closed_sites_answering(
                            session_factory, source, prior, job_id or snapshot_id, tenant_id))
                    hash_links = hash_links._replace(lost=await lost_content_known(session_factory, tenant_id))
                # A fresh round carries each changed chat's records; a resumed turn only their ids.
                changed_chats = set(changed or ())
                feed_records = changed if isinstance(changed, dict) else {}
                turn["retry"] = len(retry_chats)
                if changed is not None:   # the feed names what changed: a chat it leaves out and a check overrules is a miss
                    turn["_feed_active"] = True
                    turn.setdefault("feed", {}).update(changed=len(changed_chats),
                        changed_hashes=sorted(chat_trace.chat_hash(c) for c in changed_chats)[:200])
                if changed is not None and not full_backup:
                    # A resumed turn does not walk chats this snapshot already linked, and a chat hosted in
                    # another tenant at the cursor's snapshot that the feed shows unchanged is listed again
                    # without a request (Railway 2026-11-05: Rohit's 243 linked chats were walked again and
                    # his 92 hosted-elsewhere chats probed again after a fair hand-back).
                    async with session_factory() as session:
                        linked_before = set((await session.scalars(select(ChatCaptureAttempt.chat_id).where(
                            ChatCaptureAttempt.snapshot_id == snapshot_id, ChatCaptureAttempt.state == "PUBLISHED",
                            cast(ChatCaptureAttempt.evidence_history, Text).like("%delta_unchanged_since_snapshot%")))).all()) if published else set()
                        since = await session.get(Snapshot, since_snapshot) if since_snapshot else None
                    known = (((since.extra_data or {}).get("chat_catalogue_scopes") or {}).get("resource") or {}) if since else {}
                    # With the export fallback, only chats whose export sweep also came back empty are skipped:
                    # a backup from before it (no such list) tries each once.
                    known_external = set(known.get("external_tenant_chats") or [])
                    if export_fallback:
                        known_external &= set(known.get("export_fallback_empty") or [])
                    home = getattr(source, "home_tenant_id", None)
                    still_external = {cid for cid in (known_external & set(keys)) - changed_chats - retry_chats if _listed_elsewhere(chats[cid], home)}
                    done_before = (linked_before & set(keys)) | still_external
                    completed += len(done_before)
                    external.extend(sorted(still_external))
                    export_empty.extend(still_external if export_fallback else ())
                    keys = [cid for cid in keys if cid not in done_before]
                lap("delta")
                # A first backup with gaps may never have had a clean cursor.
                # Batch the same direct checks as the individual path for its COMPLETE
                # chats only. This source cannot serve as a delta or whole-backup anchor.
                link_source = since_snapshot or (link_source if delta is not None else None)
                unchanged = [cid for cid in keys if cid not in changed_chats
                             and cid not in published and cid not in retry_chats]
                if unchanged and link_source and not full_backup and hash_links:
                    from shared.chat_capture import hash_link_debt
                    from shared.snapshot_reuse import items_snapshot_id
                    async with session_factory() as session:
                        rows_in = await items_snapshot_id(session, link_source)
                    owed = await hash_link_debt(session_factory, hash_links, snapshot_id=rows_in)
                    unchanged = [cid for cid in unchanged if cid not in owed]   # they take the per-chat path
                if unchanged and link_source and not full_backup:
                    from shared.chat_capture import link_unchanged_chats
                    from shared.config import settings
                    # First turn, every chat unchanged: the backup may point at its source (exact match only).
                    linked = await link_unchanged_chats(scopes={cid: chat_scope(cid) for cid in unchanged},
                        folders={cid: chat_folder(chats[cid], principal) for cid in unchanged},
                        filter_hashes={cid: filters[cid][1] for cid in unchanged},
                        session_factory=session_factory, source_snapshot_id=link_source,
                        latest_change=source.latest_message_change,
                        changed_since=source.changed_chats_since if settings.CHAT_ALLMESSAGES_CHANGE_SWEEP else None,
                        whole_snapshot=bool(since_snapshot) and not published and len(unchanged) == len(keys), external_chats=set(external))
                    turn["linked"] = len(linked)
                    if linked:
                        completed += len(linked)
                        keys = [cid for cid in keys if cid not in linked]
                        try:
                            await run_catalogue_transaction(session_factory,   # once per turn: sweep
                                lambda session: refresh_catalogue_progress(session, chat_scope(next(iter(linked))), sweep=True))
                        except Exception as exc:
                            logging.getLogger(__name__).warning("chat live progress refresh failed (%s)", type(exc).__name__)
            if partition_id is None and allowed is None and not full_backup and chat_overlay_enabled() \
                    and chat_overlay_diff_rule():
                # Nothing linked (no cursor, every chat changed or due) still makes an overlay, not a full copy:
                # every base row is removed now, each chat captured below re-adds its rows, and compaction at
                # finish turns the identical ones back into inherited rows. No-op when the bulk link built it,
                # on a resumed turn, for a pointer, or when the rule declines. full_backup is the re-base lever.
                async def overlay_nothing_linked(session):
                    from shared.snapshot_reuse import items_snapshot_id
                    snapshot = await lock_chat_catalogue_snapshot(session, snapshot_id=snapshot_id,
                        snapshot_lease_token=snapshot_lease_token, job_lease_token=job_lease_token)
                    prior = since_snapshot or await _prior_snapshot_id(session, snapshot)
                    if prior is not None:
                        await _overlay_unchanged(session, {"snapshot": snapshot_id, "chats": [], "inventories": [],
                            "folders": [], "source": await items_snapshot_id(session, prior)}, 0)
                try:
                    await run_chat_publication(session_factory, overlay_nothing_linked, "chat_link_overlay")
                except ChatPublicationSlow:
                    pass   # rolled back: every chat below writes its own rows, as without an overlay
            lap("link")
            settled, left = set(), published & set(keys)
            if left:
                # A resumed turn settles the chats this snapshot already published from one query. Walking
                # each again refreshed progress over all its inventories under the snapshot lock: chats x turns.
                execution = current_execution()
                async with session_factory() as session:
                    rows = {row[0].chat_id: row for row in (await session.execute(_published_query(snapshot_id)
                        .where(SnapshotChatInventory.chat_id == any_(bindparam(None, sorted(left), type_=ARRAY(Text)))))).all()}
                    unclosed = set() if execution is None else set((await session.scalars(select(ProviderWorkUnit.unit_key)
                        .where(ProviderWorkUnit.work_id == execution.claim.work_id,
                               ProviderWorkUnit.state.not_in(("COMPLETED", "FAILED"))))).all())
                for cid in keys:
                    # A unit left open (worker died after publishing) keeps the work from finishing: walk it.
                    # A chat linked in bulk never had one: walking those cost a user without a feed cursor
                    # 403 s for 2,661 chats after every hand-back (dev tenant 2026-12-22).
                    if cid not in rows or _chat_unit_key(cid) in unclosed:
                        continue
                    try:
                        result = _published_result(chat_scope(cid), *rows[cid])
                    except ChatCatalogueConflict:
                        continue  # the walk reports it
                    if result.outcome == "complete":
                        completed += 1
                    elif _hosted_elsewhere(chats.get(cid), getattr(source, "home_tenant_id", None), result):
                        completed += 1
                        external.append(cid)
                    else:
                        incomplete[cid] = result.failure_reason or "chat capture has incomplete coverage"
                    settled.add(cid)
                keys = [cid for cid in keys if cid not in settled]
                if settled:
                    # One sweep counts every chat a failed refresh left uncounted.
                    try:
                        await run_catalogue_transaction(session_factory,   # once per turn: sweep
                            lambda session: refresh_catalogue_progress(session, chat_scope(min(settled)), sweep=True))
                    except Exception as exc:
                        logging.getLogger(__name__).warning("chat live progress refresh failed (%s)", type(exc).__name__)
                await cancel_check()  # with nothing left to capture, no worker checks before the final re-list
            remaining, postponed, waiting = iter(keys), [], []
            yield_requested, processed = False, 0
            # A turn handed back for fairness still waits for captures already running. Free
            # slots keep working until exactly those captures finish (Railway 2026-11-04 22:18:
            # backups idled 15-35 min behind 1-2 huge chats); then no new chat starts.
            running, holders = set(), set()
            async def worker(final):
                nonlocal completed, yield_requested, processed, holders
                for cid in remaining:
                    if yield_requested and not (holders & running):
                        return
                    await cancel_check()
                    token = object()
                    running.add(token)
                    try:
                        result = await capture(cid, final)
                    except (Exception, asyncio.CancelledError) as exc:
                        result = exc
                    finally:
                        running.discard(token)
                    await cancel_check()
                    if result is _POSTPONED:
                        postponed.append(cid)
                        continue
                    if result is _REFUSED:
                        processed += 1
                        continue
                    if isinstance(result, asyncio.CancelledError):
                        raise result
                    if isinstance(result, ChatCatalogueWorkLeaseMoved):
                        raise result
                    if isinstance(result, ChatCatalogueConflict):
                        async with session_factory() as session:
                            try:
                                previous = await _published_chat(session, chat_scope(cid))
                            except ChatCatalogueConflict:
                                previous = None
                            if previous is not None:
                                result = previous
                            else:
                                active = await session.scalar(select(ChatCaptureAttempt.id).where(
                                    ChatCaptureAttempt.snapshot_id == snapshot_id, ChatCaptureAttempt.chat_id == cid,
                                    ChatCaptureAttempt.state.in_(["CREATED", "ENUMERATING", "CONTENT_PENDING", "VERIFYING", "READY"]),
                                    ChatCaptureAttempt.expires_at > func.clock_timestamp()).limit(1))
                                if active is not None:
                                    raise ChatCatalogueWorkLeaseMoved("another live capture owns this chat; deferring finalization")
                    if isinstance(result, BaseException):
                        incomplete[cid] = f"chat capture did not complete ({type(result).__name__})"
                        stopped[cid] = provider_error.note(result, "chat", snapshot=snapshot_id, chat=cid)
                    elif result.outcome == "complete":
                        completed += 1
                    elif _hosted_elsewhere(chats.get(cid), getattr(source, "home_tenant_id", None), result):
                        completed += 1
                        external.append(cid)
                    else:
                        incomplete[cid] = result.failure_reason or "chat capture has incomplete coverage"
                    processed += 1
                    if (not yield_requested and cid not in published and time.monotonic() - turn_started >= min_turn_s
                            and await other_provider_work_waiting()):
                        yield_requested, holders = True, set(running)
            for final in (False, True):
                if final:
                    # Chats another member was capturing come last, by then usually derivable.
                    if not postponed or yield_requested:
                        break
                    remaining = iter(list(postponed))
                workers = [asyncio.create_task(worker(final)) for _ in range(min(concurrency, len(keys)))]
                try:
                    await asyncio.gather(*workers)
                except ProviderTurnDeferred:
                    # Provider pause is cooperative. Ownership loss and explicit
                    # cancellation still interrupt siblings through finally below.
                    await asyncio.gather(*workers, return_exceptions=True)
                    raise
                finally:
                    for task in workers:
                        task.cancel()
                    await asyncio.gather(*workers, return_exceptions=True)
            turn["processed"] = processed
            if refused:
                from shared.provider_runtime import ProviderBudgetExhausted
                for cid in refused:
                    # The export (getAllMessages) is already the user's own view: no former-member windows.
                    if cid in departed and not DEPARTED_EXPORT_KEEPS_PRIOR:
                        # Export deltas preserve absent rows. Never seed a former member's
                        # export from a capture made while they still had full history.
                        digest = hashlib.sha256(json.dumps(
                            ["chat-departed-export-v1", scope_filter_hash], separators=(",", ":")
                        ).encode()).hexdigest()
                        filters[cid] = (exclude_message, digest)
                    else:
                        filters[cid] = _visibility_filter(chats[cid], principal, exclude_message, scope_filter_hash)
                swept = ({}, None) if full_backup else await _export_swept(session_factory, snapshot, set(refused))
                try:
                    fallen, swept_empty = await capture_from_export(
                        scopes={cid: chat_scope(cid) for cid in refused}, source=source,
                        session_factory=session_factory, storage=storage,
                        folders={cid: chat_folder(chats[cid], principal) for cid in refused},
                        filters={cid: filters[cid] for cid in refused}, swept=swept[0], window=export_window)
                    export_window.update(empty=sorted(swept_empty), full_at=export_window["until"]
                                         if export_window["since"] <= _EXPORT_EPOCH else swept[1])
                except (ChatCatalogueConflict, ProviderBudgetExhausted):
                    raise
                except Exception as exc:
                    # Best effort: the refused chats keep today's outcome (hosted elsewhere, or failed).
                    logging.getLogger(__name__).warning("chat_export_fallback_sweep_failed error=%s status=%s snapshot=%s",
                        type(exc).__name__, getattr(exc, "status_code", None), snapshot_id)
                    fallen, swept_empty = {}, set()
                home = getattr(source, "home_tenant_id", None)
                turn["refused_chats"] = [{"chat": chat_trace.chat_hash(cid), "type": chat_trace.label((chats.get(cid) or {}).get("chatType")),
                    "elsewhere": _listed_elsewhere(chats.get(cid), home), "status": refused_status.get(cid),
                    "code": (refused_codes.get(cid) or (None, None))[0], "inner": (refused_codes.get(cid) or (None, None))[1],
                    "export_rows": getattr(fallen.get(cid), "item_count", 0) or 0} for cid in sorted(refused)][:100]
                if "since" in export_window:
                    turn["export"] = {**{k: export_window[k].isoformat() for k in ("since", "until") if export_window.get(k)},
                                      **{k: export_window.get(k) for k in ("s", "rows", "chats")}, "empty": len(swept_empty)}
                for cid, failed in sorted(refused.items()):
                    result = fallen.get(cid, failed)
                    elsewhere = _hosted_elsewhere(chats.get(cid), getattr(source, "home_tenant_id", None), result)
                    if cid not in fallen:
                        export_empty.append(cid)
                    # Graph cannot prove such a chat empty (qfion 2026-12-04: lastMessagePreview null and no export
                    # rows on readable chats holding a message), so it is named, not counted complete in silence.
                    hidden = not elsewhere and cid in swept_empty
                    if result.outcome == "complete" or elsewhere or hidden:
                        completed += 1
                        if elsewhere and result.outcome != "complete":
                            external.append(cid)
                        elif hidden:
                            inaccessible[cid] = (_INACCESSIBLE if refused_status.get(cid) == 403 else _NO_THREAD) + _refusal_detail(
                                chats.get(cid), getattr(source, "home_tenant_id", None), refused_status.get(cid), refused_codes.get(cid))
                            logging.getLogger(__name__).info("chat_inaccessible chat=%s reason=refused_export_empty", cid)
                    else:
                        incomplete[cid] = result.failure_reason or "chat capture has incomplete coverage"
                    done = result.outcome == "complete" or elsewhere or hidden
                    async with unit_scope(_chat_unit_key(cid), 'chat'):
                        await checkpoint_unit(receipt_id=str(result.inventory_id), state='COMPLETED' if done else 'FAILED',
                                              extend=done)
            if waiting:
                # Re-check soon: the capturing member usually publishes within seconds. Jitter spreads the
                # members waiting on one capture. Each re-check re-lists this member's chats.
                from shared.graph_ratelimit import jittered
                defer_provider(ProviderDeferred(None, jittered(float(os.getenv("CHAT_SHARED_WAIT_SECONDS", "15")), 0.2),
                                                stage="shared_chat_wait"))
            lap("capture")
            if yield_requested and processed < len(keys):
                yield_provider_turn()
            # No chat read this turn: nothing to re-check, and a full re-list costs pages at 1 request/s per user.
            # An empty listing is still confirmed: an empty backup must not rest on one answer.
            if processed or settled or allowed is not None or not chats:
                final_chats = set(await _chat_list(source))
                if (allowed is None and final_chats != set(chats)) or (allowed is not None and allowed - final_chats):
                    errors.append("chat visibility changed during resource capture")
                lap("final_list")
    except asyncio.CancelledError:
        raise
    except ChatCatalogueWorkLeaseMoved:
        raise
    except Exception as exc:
        await cancel_check()
        errors.append(f"chat source enumeration did not complete ({type(exc).__name__})")
    await cancel_check()
    finished = datetime.now(timezone.utc)
    still_owed = False
    if hash_links.links and partition_id is None and allowed is None:
        # Files of this backup's complete chats the heal could not ask for (an outage): the next runs try again,
        # three in all, also for a user who stays PARTIAL. An incomplete chat is read whole next time anyway.
        from shared.chat_capture import hash_link_debt
        from shared.snapshot_reuse import items_snapshot_id
        async with session_factory() as session:
            rows_in = await items_snapshot_id(session, snapshot_id)
        still_owed = bool((await hash_link_debt(session_factory, AskAgain(), snapshot_id=rows_in)).keys() - incomplete.keys())
    async def finish(session):
        snapshot = await lock_chat_catalogue_snapshot(session, snapshot_id=snapshot_id,
            snapshot_lease_token=snapshot_lease_token, partition_id=partition_id,
            partition_lease_token=partition_lease_token, job_lease_token=job_lease_token)
        if snapshot.status == SnapshotStatus.IN_PROGRESS:
            await drop_unresumed_captures(session, snapshot_id, partition_id)
            # Changed chats were staged whole after the overlay was built: keep only what changed.
            await compact_chat_overlay(session, snapshot_id)
        result = await catalogue_snapshot_result(session, snapshot_id)
        if snapshot.status != SnapshotStatus.IN_PROGRESS:
            return result
        known = await session.scalar(select(func.count()).select_from(SnapshotChatInventory)
            .where(SnapshotChatInventory.snapshot_id == snapshot_id)) or 0
        complete = not errors and not incomplete and completed == planned
        if partition_id is None and allowed is None and _delta_enabled():
            saved = (await session.get(Resource, resource_id)).extra_data or {}
            pending, heal_runs = saved.get("chat_delta_pending") or {}, int(saved.get("chat_hash_link_runs") or 0) + 1
            # Discard only our own candidate. Any run that published chats moves the feed: the next run's
            # baseline per chat is its COMPLETE publication here, and every other chat is read again
            # (retry_chats). A run that published nothing keeps the last checkpoint.
            if pending.get("snapshot_id") == str(snapshot_id):
                update = {}
                turn["cursor_promoted"] = bool((complete or known and _promote_on_partial()) and pending.get("link"))
                if turn["cursor_promoted"]:
                    update["chat_delta_cursor"] = {
                        "link": pending["link"], "snapshot_id": str(snapshot_id),
                        "principal": pending["principal"], "scope": pending["scope"]}
                    if pending.get("hash_links") and still_owed and heal_runs < 3:
                        update["chat_hash_link_runs"] = heal_runs
                    elif pending.get("hash_links"):
                        update["chat_hash_links"] = str(snapshot_id)
                await _merge_resource_metadata(session, resource_id, update, drop=(
                    "chat_delta_pending", *(["chat_hash_link_runs"] if "chat_hash_links" in update else [])), expected_pending=pending)
        outcome = "complete" if complete else ("partial" if known or result["item_count"] else "failed")
        turn.update(incomplete=len(incomplete), refused=len(refused), outcome=outcome)
        # extra_data.failure_reason (UI/API): which chats are incomplete and why, then resource-level problems.
        summary = [incomplete_summary(incomplete, planned)] if incomplete else []
        reason = "; ".join([*summary, *dict.fromkeys(errors)])[:300] or None
        # An unchanged backup may point at an earlier one and own no rows: its files without bytes are that one's.
        from shared.snapshot_reuse import items_snapshot_id
        rows_in = await items_snapshot_id(session, snapshot_id)
        unavailable = await source_unavailable_items(session, rows_in)
        # Which chats hold the settled refusals and why (publish_inventory's per-inventory reasons): 50 chats, the
        # first chat of every reason before the second of any, and how many there are. Inventories from before the
        # reasons were kept have none, from before the names were kept per reason only ``names``.
        with_refusals = [] if not unavailable else (await session.execute(text("""
            WITH held AS (SELECT sci.chat_id, CAST(ci.evidence AS jsonb) AS e
                  FROM snapshot_chat_inventories sci JOIN chat_inventories ci ON ci.id = sci.inventory_id
                 WHERE sci.snapshot_id = :s AND jsonb_typeof(CAST(ci.evidence AS jsonb) -> 'unavailable_reasons') = 'object'),
            nth AS (SELECT chat_id, row_number() OVER (PARTITION BY why ORDER BY chat_id) AS n
                      FROM held, jsonb_object_keys(e -> 'unavailable_reasons') AS why)
            SELECT chat_id, e -> 'unavailable_reasons', e -> 'unavailable_names', e -> 'unavailable_examples', count(*) OVER ()
              FROM held JOIN (SELECT chat_id, min(n) AS n FROM nth GROUP BY 1) first USING (chat_id)
             ORDER BY n, chat_id LIMIT 50"""), {"s": rows_in})).all()
        excluded = [{"chat_id": cid, "reasons": reasons, "names": names or [], **({"examples": examples} if examples else {})}
                    for cid, reasons, names, examples, _ in with_refusals]
        totals = await _exclusion_totals(session, snapshot, rows_in, finished) if unavailable else []
        fallback = sorted(set((await session.scalars(select(ChatCaptureAttempt.chat_id).where(
            ChatCaptureAttempt.snapshot_id == snapshot_id, ChatCaptureAttempt.state == "PUBLISHED",
            cast(ChatCaptureAttempt.evidence_history, Text).like('%"export_fallback"%')))).all()))
        # Microsoft's answer behind the first 50 (as many as the Activity API lists), from each chat's last attempt.
        noted = {cid: next((e[provider_error.REF] for entry in history or [] if isinstance(entry, dict)
                            for e in entry.get("capture_errors") or [] if isinstance(e, dict) and e.get(provider_error.REF)), None)
                 for cid, history in (await session.execute(select(ChatCaptureAttempt.chat_id, ChatCaptureAttempt.evidence_history).where(
                     ChatCaptureAttempt.snapshot_id == snapshot_id, ChatCaptureAttempt.chat_id.in_(sorted(incomplete)[:50]))
                     .order_by(ChatCaptureAttempt.generation))).all()} if incomplete else {}
        key = str(partition_id) if partition_id is not None else "resource"
        metadata_before = snapshot.extra_data or {}
        record = {"complete": complete, "planned_chats": planned, "completed_chats": completed,
            "external_tenant_chats": sorted(external), "source_unavailable_items": unavailable,
            "source_exclusion_chats": excluded, "source_exclusion_chat_count": with_refusals[0][4] if with_refusals else 0,
            "source_exclusion_totals": totals,
            # A failed chat has no inventory row and its attempt is GC'd once the snapshot settles:
            # this is the only record naming it (rehearsal 2026-12-04, same-tenant 403 meeting chat).
            "incomplete_chats": [{"chat_id": cid, "reason": incomplete[cid], **provider_error.ref(noted.get(cid) or stopped.get(cid))}
                                 for cid in sorted(incomplete)],
            "incomplete_chat_count": len(incomplete),
            # Captured from the user's Teams export (Microsoft refused the direct read): partial fidelity.
            "export_fallback_chats": fallback,
            "export_fallback_empty": sorted(set(export_empty)),
            # The last export sweep (until) and whole-history sweep (full_at): the next run's empty refused
            # chats are swept from here (_export_swept). An earlier turn's value is kept by a turn without one.
            "export_sweep": ({"empty": export_window["empty"], **{k: export_window[k].isoformat()
                                  for k in ("until", "full_at") if export_window.get(k)}} if "empty" in export_window
                             else ((metadata_before.get("chat_catalogue_scopes") or {}).get(key) or {}).get("export_sweep")),
            "inaccessible_chats": [{"chat_id": cid, "reason": inaccessible[cid]} for cid in sorted(inaccessible)],
            "inaccessible_chat_count": len(inaccessible),
            # Display names of the chats listed above (the Activity drilldown shows names, not Graph ids).
            "chat_names": {cid: chat_folder(chats[cid], principal).removeprefix("chats/")
                           for cid in {*incomplete, *inaccessible, *fallback, *sorted(external)[:50],
                                       *(e["chat_id"] for e in excluded)} if cid in chats},
            "selection_sha256": hashlib.sha256(json.dumps(sorted(selected), separators=(",", ":")).encode()).hexdigest(),
            "filter_sha256": scope_filter_hash, "started_at": started.isoformat(), "finished_at": finished.isoformat(),
            "failure_reason": reason}
        metadata = dict(snapshot.extra_data or {})
        metadata["chat_catalogue_scopes"] = {**metadata.get("chat_catalogue_scopes", {}), key: record}
        _record_source_exclusions(metadata, snapshot_id, unavailable, outcome, totals)
        metadata["catalogue_uploaded_bytes"] = result["uploaded_bytes"]
        snapshot.extra_data = metadata
        await session.flush()
        return {**result, "outcome": outcome, "failure_reason": reason, "failed": outcome == "failed",
            "_snapshot_lease_token": snapshot_lease_token, "_job_lease_token": job_lease_token,
            "_partition_lease_token": partition_lease_token}
    lap_at[0] = time.monotonic()
    result = await run_catalogue_transaction(session_factory, finish)
    lap("finish")
    return result
