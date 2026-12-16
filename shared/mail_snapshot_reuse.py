"""An unchanged USER_MAIL incremental reuses its prior full snapshot instead of copying it forward.

The reuse snapshot owns zero ``snapshot_items`` rows; ``reuse_of_snapshot_id`` and
``reuse_chain_root_id`` both name the prior full snapshot, and readers resolve through
``shared.snapshot_reuse``. Railway 2026-11-05 (incremental #9): all 10 mailboxes were unchanged,
yet each copied its whole mailbox (Rohit 7,085 rows: 280 s wall for 31 s of copying).
"""
from __future__ import annotations

import os

from sqlalchemy import text

from shared.copy_executor import newest_first, nul_safe_metadata

# Prior = newest COMPLETED/PARTIAL snapshot of a DIFFERENT job that actually holds mail rows (a
# 0-row run - fingerprint-skip, empty delta - must not restart the chain empty; an overlay holds
# its base's rows even when it owns none), is not a reuse-chain pointer, and did not itself fail
# its carry-forward or a required copy (its inventory is known-incomplete).
# Shared by the carry-forward (its copy source) and the reuse (its pointer target), so both always
# name the same snapshot. Binds :rid, :tsid, :jid.
# Read newest-first through 0034's full-snapshot index (reuse pointers skipped), so a quiet mailbox's
# run costs O(1) of its history, not O(quiet period).
MAIL_PRIOR_SNAPSHOT_SQL = newest_first(
    "s.id",
    "s.resource_id = :rid AND s.id <> :tsid AND s.status IN ('COMPLETED', 'PARTIAL') "
    "AND s.reuse_of_snapshot_id IS NULL AND s.reuse_chain_root_id IS NULL "
    "AND s.created_at < (SELECT t.created_at FROM snapshots t WHERE t.id = :tsid)",
    "s.job_id IS DISTINCT FROM CAST(:jid AS UUID) "
    "    AND COALESCE(s.extra_data->>'mail_carry_forward_failed', 'false') <> 'true' "
    "    AND COALESCE(s.extra_data->>'copy_required_failed', 'false') <> 'true' "
    "    AND COALESCE(s.extra_data->>'mail_delta_only', 'false') <> 'true' "
    "    AND COALESCE(s.extra_data->>'mail_carry_forward_pending', 'false') <> 'true' "
    "    AND s.extra_data->>'cancelled_at' IS NULL "
    "    AND (COALESCE(s.extra_data->>'mail_union_carry_claimed', 'false') = 'true' "
    "         OR NOT EXISTS (SELECT 1 FROM snapshot_partitions sp "
    "                         WHERE sp.snapshot_id = s.id "
    "                           AND sp.partition_type = 'MAIL_FOLDERS' "
    "                           AND (sp.payload::jsonb) ? 'carry_forward')) "
    "    AND (s.overlay_base_id IS NOT NULL "
    "         OR EXISTS (SELECT 1 FROM snapshot_items x "
    "                     WHERE x.snapshot_id = s.id "
    "                       AND x.item_type IN ('EMAIL', 'EMAIL_ATTACHMENT')))",
    "s.created_at DESC",
)


async def attachment_recheck_plan(session, snapshot, folder_ids):
    """Choose folders before fingerprint skipping. Reuse the same inventory as mail carry."""
    args = {"rid": str(snapshot.resource_id), "tsid": str(snapshot.id),
            "jid": str(snapshot.job_id) if snapshot.job_id else None}
    prior = (await session.execute(text(
        "SELECT p.id, p.status::text AS status, p.extra_data->'mail_attachment_recheck' AS plan "
        f"FROM snapshots p WHERE p.id = {MAIL_PRIOR_SNAPSHOT_SQL}"), args)).first()
    if prior is None:
        return {}
    if prior.plan is not None:
        # New workers queue only fresh skip receipts. No inventory scan on normal runs.
        affected = set(prior.plan.get("due") or {})
        if prior.status == "PARTIAL" and prior.plan.get("folders"):
            # A failed walk can carry the old skip into the partial point. Only
            # durable folder receipts prove that its fresh read actually ran.
            completed = await session.scalars(text("""
                SELECT f.id FROM snapshots s,
                    unnest(CAST(:folders AS text[])) AS f(id)
                WHERE s.id = :sid AND (
                    s.extra_data->'copy_mail_checkpoint_tokens'->>f.id IS NOT NULL
                    OR (s.extra_data->'mail_drained_folders'->f.id->>'fresh' = 'true'
                        AND s.extra_data->'mail_drained_folders'->f.id->>'token' IS NOT NULL))
            """), {"sid": prior.id, "folders": prior.plan["folders"]})
            affected.update(set(prior.plan["folders"]).difference(completed))
    else:
        # Old carries copied the message marker without the snapshot counter. A reuse
        # pointer has no rows of its own. A successful upgraded reuse has
        # already checked the same immutable inventory.
        history = await session.scalar(text(
            "SELECT EXISTS (SELECT 1 FROM snapshots h WHERE h.resource_id = :rid "
            "AND h.status IN ('COMPLETED','PARTIAL') AND h.extra_data->'mail_attachments_skipped' IS NOT NULL) "
            "AND NOT EXISTS (SELECT 1 FROM snapshots r WHERE r.resource_id = :rid AND r.status='COMPLETED' "
            "AND r.reuse_of_snapshot_id=:sid AND r.extra_data->'mail_attachment_recheck' IS NOT NULL)"),
            {"rid": args["rid"], "sid": prior.id})
        if not history:
            return {}
        m = nul_safe_metadata("e")
        affected = await session.scalars(text(
            f"SELECT DISTINCT {m}->'raw'->>'parentFolderId' "
            "FROM snapshot_items_effective(CAST(:sid AS uuid)) e "
            f"WHERE e.item_type='EMAIL' AND {m}->>'attachments_skipped' IS NOT NULL"),
            {"sid": prior.id})
    folders = sorted(set(folder_ids).intersection(affected))
    return {"source": str(prior.id), "folders": folders} if folders else {}


async def reuse_unchanged_mail_snapshot(session, *, resource_id, target_snapshot_id, current_job_id,
                                        keep_folder_ids=None):
    """Point ``target_snapshot_id`` (which wrote no rows) at the carry-forward's prior snapshot and copy
    its totals (nothing new, nothing added). Returns the prior id, or None with nothing written when
    there is no prior, the prior is PARTIAL (a pointer may only name a COMPLETED snapshot; an older
    COMPLETED one would miss the PARTIAL run's mail), or the target already owns rows. Pointers
    always name a full snapshot, so a chain is never more than one hop. ``keep_folder_ids`` (the
    shared/room mailbox carry's folder whitelist): every prior message must sit in one of them, as
    that copy drops the rest and pathless rows (an overlay prior's inherited base rows included)."""
    params = {"rid": str(resource_id), "tsid": str(target_snapshot_id),
              "jid": str(current_job_id) if current_job_id else None}
    prior = (await session.execute(text(
        "SELECT p.id, p.status::text AS status, p.item_count, p.bytes_total, "
        f"p.extra_data->>'{GAPS_TRACKED_KEY}' AS tracked FROM snapshots p "
        f"WHERE p.id = {MAIL_PRIOR_SNAPSHOT_SQL}"), params)).first()
    if prior is None or prior.status != "COMPLETED":
        return None
    if prior.tracked != "true":
        # An older build's COMPLETED may hold attachment gaps; the heal cannot write into a pointer.
        if await _gap_messages(session, prior.id, limit=1):
            return None
        await _mark_tracked(session, prior.id)
    if keep_folder_ids is not None and await session.scalar(text(
            "SELECT EXISTS (SELECT 1 FROM snapshot_items_effective(CAST(:prior AS UUID)) x "
            "WHERE x.item_type = 'EMAIL' AND COALESCE(" + nul_safe_metadata("x") + "->'raw'->>'parentFolderId', '') "
            "<> ALL(CAST(:keep AS TEXT[])))"), {"prior": str(prior.id), "keep": list(keep_folder_ids)}):
        return None
    from shared.snapshot_reuse import point_at
    pointed = await point_at(session, target_snapshot_id=target_snapshot_id, prior_snapshot_id=prior.id,
                             marker="mail_reused_prior")
    return prior.id if pointed else None


def mail_attachment_heal_max(env=None) -> int:
    """``MAIL_ATTACHMENT_HEAL_MAX``: messages per mailbox (per shard) whose missed attachments one run
    re-fetches; default 1000. A run that hits it settles PARTIAL so the next run carries on."""
    try:
        return max(1, int((os.environ if env is None else env).get("MAIL_ATTACHMENT_HEAL_MAX") or 1000))
    except ValueError:
        return 1000


# Set on a snapshot written by a build that settles PARTIAL whenever its inventory holds an unresolved
# attachment row (the heal below ran for it): a COMPLETED one so marked needs no gap scan.
GAPS_TRACKED_KEY = "mail_attachment_gaps_tracked"


def _parent(a):
    return f"COALESCE({a}.parent_external_id, split_part({a}.external_id, '::', 1))"


def _retryable_gap(a):
    """A file/item attachment row whose bytes a download or upload failed to capture: a link has no bytes,
    and a download Microsoft refused for good (``permanent``) is not asked for again."""
    m = nul_safe_metadata(a)
    return (f"({m}->>'resolved') = 'false' AND COALESCE({m}->>'permanent', '') <> 'true' "
            f"AND COALESCE({m}->>'attachment_kind', '') NOT LIKE '%referenceAttachment'")


async def _gap_messages(session, prior_id, *, folder_ids=None, limit=1000):
    p = {"prior": str(prior_id), "lim": int(limit), "whitelist": folder_ids is not None,
         "fids": [str(f) for f in (folder_ids or []) if f]}
    m = nul_safe_metadata("e")
    rows = await session.scalars(text(
        f"SELECT {m}->'raw' FROM snapshot_items_effective(CAST(:prior AS uuid)) e "
        f"WHERE e.item_type = 'EMAIL' AND ({m}->>'attachments_skipped') IS NULL "
        f"AND (NOT :whitelist OR ({m}->'raw'->>'parentFolderId') = ANY(CAST(:fids AS TEXT[]))) "
        f"AND (((({m}->'raw'->>'hasAttachments') = 'true' OR {m}->'raw'->>'_tmvAttachmentHint' IS NOT NULL) AND e.external_id NOT IN (SELECT {_parent('a')} "
        "    FROM snapshot_items_effective(CAST(:prior AS uuid)) a WHERE a.item_type = 'EMAIL_ATTACHMENT' "
        f"    AND {_parent('a')} IS NOT NULL)) "
        f"  OR e.external_id IN (SELECT {_parent('u')} FROM snapshot_items_effective(CAST(:prior AS uuid)) u "
        f"    WHERE u.item_type = 'EMAIL_ATTACHMENT' AND {_retryable_gap('u')})) "
        "LIMIT :lim"), p)
    return [r for r in rows if isinstance(r, dict)]


async def _mark_tracked(session, snapshot_id):
    await session.execute(text(
        "UPDATE snapshots SET extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) "
        f"|| jsonb_build_object('{GAPS_TRACKED_KEY}', true))::json WHERE id = CAST(:s AS uuid)"),
        {"s": str(snapshot_id)})


async def mail_attachments_to_heal(session, *, resource_id, target_snapshot_id, current_job_id,
                                   folder_ids=None, limit=1000):
    """Raw messages of the prior inventory whose attachments are missing: declared but owning no
    attachment row (an attachment phase that died part-way), or owning a row whose download failed
    (resolved=false: a Microsoft 429 that outlasted the retries). Later incrementals fetch only changed
    mail, so without this those attachments were never retried while every newer backup said COMPLETED.
    Scanned only when that inventory rests on a PARTIAL snapshot or on one an older build settled
    (unmarked); the target is marked, so a COMPLETED history costs no scan. ``folder_ids`` keeps a mail
    shard to its own folders. The caller commits."""
    p = {"rid": str(resource_id), "tsid": str(target_snapshot_id),
         "jid": str(current_job_id) if current_job_id else None}
    prior = (await session.execute(text(
        "SELECT p.id FROM snapshots p LEFT JOIN snapshots b ON b.id = p.overlay_base_id "
        f"WHERE p.id = {MAIL_PRIOR_SNAPSHOT_SQL} AND ('PARTIAL' IN (p.status::text, b.status::text) "
        f"     OR COALESCE(p.extra_data->>'{GAPS_TRACKED_KEY}', '') <> 'true')"), p)).first()
    rows = [] if prior is None else await _gap_messages(session, prior.id, folder_ids=folder_ids, limit=limit)
    await _mark_tracked(session, target_snapshot_id)
    return rows


async def drop_unresolved_mail_attachments(session, snapshot_id, message_ids) -> int:
    """Before these messages' attachments are fetched: the carry (or an overlay) already copied the prior's
    rows into ``snapshot_id``, and a carried failed row would win over the refetched one (inserts skip
    conflicts). A message holding one loses all its own attachment rows, so it is fetched whole."""
    ids = sorted({str(i) for i in message_ids or () if i})
    if not ids:
        return 0
    result = await session.execute(text(
        "DELETE FROM snapshot_items a WHERE a.snapshot_id = CAST(:sid AS uuid) AND a.item_type = 'EMAIL_ATTACHMENT' "
        f"AND {_parent('a')} IN (SELECT {_parent('u')} FROM snapshot_items u "
        "    WHERE u.snapshot_id = CAST(:sid AS uuid) AND u.item_type = 'EMAIL_ATTACHMENT' "
        f"    AND {_retryable_gap('u')} AND {_parent('u')} = ANY(CAST(:ids AS TEXT[])))"),
        {"sid": str(snapshot_id), "ids": ids})
    return result.rowcount or 0


def mail_unchanged_reuse_enabled(env=None) -> bool:
    """Kill switch: ``MAIL_UNCHANGED_REUSE_ENABLED`` = 0/false/no/off copies unchanged mailboxes forward
    as before. Default on."""
    import os
    flag = str((os.environ if env is None else env).get("MAIL_UNCHANGED_REUSE_ENABLED", "") or "").strip().lower()
    return flag not in ("0", "false", "no", "off")


async def reuse_if_unchanged(session_factory, *, unchanged, resource_id, target_snapshot_id, current_job_id,
                             keep_folder_ids=None):
    """The worker's entry point: the prior id when this unchanged run now points at it, else None and the
    caller carries forward as before (a failure here never fails the backup)."""
    if not unchanged or not mail_unchanged_reuse_enabled():
        return None
    import logging
    try:
        async with session_factory() as session:
            prior = await reuse_unchanged_mail_snapshot(session, resource_id=resource_id,
                target_snapshot_id=target_snapshot_id, current_job_id=current_job_id, keep_folder_ids=keep_folder_ids)
            await session.commit()
    except Exception as exc:
        logging.getLogger(__name__).warning("mail_unchanged_reuse_failed snapshot=%s error=%s: %s",
                                            target_snapshot_id, type(exc).__name__, exc)
        return None
    return prior
