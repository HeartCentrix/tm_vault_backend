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
        "SELECT p.id, p.status::text AS status, p.item_count, p.bytes_total FROM snapshots p "
        f"WHERE p.id = {MAIL_PRIOR_SNAPSHOT_SQL}"), params)).first()
    if prior is None or prior.status != "COMPLETED":
        return None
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


async def mail_attachments_to_heal(session, *, resource_id, target_snapshot_id, current_job_id,
                                   folder_ids=None, limit=1000):
    """Raw messages of the prior inventory that declare attachments but own no attachment row at all,
    when that inventory rests on a PARTIAL snapshot: its attachment phase can die part-way, and later
    incrementals fetch only changed mail, so those attachments were never retried while every newer
    backup said COMPLETED. A row with resolved=false is a recorded failure, not a gap. ``folder_ids``
    keeps a mail shard to its own folders. A history with no PARTIAL snapshot costs no scan."""
    p = {"rid": str(resource_id), "tsid": str(target_snapshot_id),
         "jid": str(current_job_id) if current_job_id else None}
    prior = (await session.execute(text(
        "SELECT p.id FROM snapshots p LEFT JOIN snapshots b ON b.id = p.overlay_base_id "
        f"WHERE p.id = {MAIL_PRIOR_SNAPSHOT_SQL} AND 'PARTIAL' IN (p.status::text, b.status::text)"), p)).first()
    if prior is None:
        return []
    p.update(prior=str(prior.id), lim=int(limit), whitelist=folder_ids is not None,
             fids=[str(f) for f in (folder_ids or []) if f])
    m = nul_safe_metadata("e")
    rows = await session.scalars(text(
        f"SELECT {m}->'raw' FROM snapshot_items_effective(CAST(:prior AS uuid)) e "
        f"WHERE e.item_type = 'EMAIL' AND ({m}->'raw'->>'hasAttachments') = 'true' "
        f"AND (NOT :whitelist OR ({m}->'raw'->>'parentFolderId') = ANY(CAST(:fids AS TEXT[]))) "
        "AND e.external_id NOT IN (SELECT COALESCE(a.parent_external_id, split_part(a.external_id, '::', 1)) "
        "    FROM snapshot_items_effective(CAST(:prior AS uuid)) a WHERE a.item_type = 'EMAIL_ATTACHMENT' "
        "    AND COALESCE(a.parent_external_id, split_part(a.external_id, '::', 1)) IS NOT NULL) "
        "LIMIT :lim"), p)
    return [r for r in rows if isinstance(r, dict)]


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
