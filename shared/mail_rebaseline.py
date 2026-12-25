"""Re-baseline legacy mailboxes so Recovery can read them through an anchor (P4 Phase 2b).

A mailbox backed up before inventory stamps existed has no stamped restore point, so Recovery keeps
unioning its whole history. One complete re-enumeration gives it an origin stamp (shared.snapshot_reuse
.stamp_origin) and every later carry inherits it. The backup scheduler calls ``queue_rebaseline`` once
a night in a quiet-hours window for at most ``MAIL_REBASELINE_PER_NIGHT`` mailboxes (default 20; 0 = off):

  * USER_MAIL: every saved folder cursor is parked in ``resources.metadata.mail_pending_evictions``,
    which the next run evicts before it loads its cursors, so every folder bootstraps;
  * MAILBOX / SHARED_MAILBOX / ROOM_MAILBOX (tier-1): the run is dispatched with forceFullBackup, which
    ignores and evicts the saved cursors.

First come the mailboxes that lost mail to a failed run, stamped or not (_LOST_MAIL): one full listing brings it back.

Only mailboxes the scheduler would back up anyway are picked (active resource on an enabled SLA policy
that covers its type, active tenant, licensed). Idempotent and rate limited: a legacy mailbox is picked again
only if its newest restore point is still unstamped ``MAIL_REBASELINE_RETRY_DAYS`` (default 7) after the
last attempt, and at most ``MAIL_REBASELINE_MAX_ATTEMPTS`` (default 2) times. Older points stay on the
union; nothing is deleted. Graph cost of one re-baseline is about one initial backup of that mailbox.
"""
from __future__ import annotations

import os

from sqlalchemy import select, text

MAIL_TYPES = ("USER_MAIL", "MAILBOX", "SHARED_MAILBOX", "ROOM_MAILBOX")

# Builds up to 2026-12-24 moved the folder cursors before they fetched the attachments. A run that failed there is in no
# restore point, and the runs after it asked from its cursors on: COMPLETED, without what it had read. Such a run had
# carried its mailbox over (the cursors moved next), or a cursor still has a date from while it was open. It counts until
# the mailbox is queued here or a run lists it from the start. A run whose cursors were found in order has the mark, and
# a mailbox in parts gives its cursors back when it is closed. But those builds called one in parts COMPLETED before its
# unchanged mail was in. Cut off there, no later run copies from it, though its cursors moved. A run more than five hours
# later gives them back (_reconcile_stale_mail_carry_state). It looks back a week: past that, what it had read is only in it.
_LOST_MAIL = """EXISTS (
    SELECT 1 FROM snapshots f WHERE f.resource_id = r.id AND f.status = 'FAILED'
       AND to_char(f.created_at, 'YYYY-MM-DD"T"HH24:MI:SS') > COALESCE(r.metadata::jsonb->>'mail_rebaseline_at', '')
       AND NOT (COALESCE(f.extra_data::jsonb, '{}'::jsonb) ? 'mail_cursors_checked')
       AND NOT EXISTS (SELECT 1 FROM snapshot_partitions p WHERE p.snapshot_id = f.id)
       AND EXISTS (SELECT 1 FROM snapshots u WHERE u.resource_id = r.id AND u.created_at > f.created_at
            AND u.status IN ('COMPLETED', 'PARTIAL') AND COALESCE(u.extra_data->>'skipped_concurrent', '') <> 'true')
       AND NOT EXISTS (SELECT 1 FROM snapshots u WHERE u.resource_id = r.id AND u.created_at > f.created_at
            AND u.status IN ('COMPLETED', 'PARTIAL') AND u.extra_data->'mail_bootstrap_origin'->>'cursor_free' = 'true')
       AND ((r.type::text = 'USER_MAIL' AND (f.overlay_base_id IS NOT NULL OR f.inventory_stamp IS NOT NULL))
            OR EXISTS (SELECT 1 FROM mail_folder_delta d WHERE d.resource_id = r.id
                       AND d.updated_at BETWEEN f.created_at AND f.completed_at)))
  OR EXISTS (
    SELECT 1 FROM snapshots f WHERE f.resource_id = r.id AND r.type::text = 'USER_MAIL' AND f.status IN ('COMPLETED', 'PARTIAL')
       AND f.extra_data->>'mail_carry_forward_pending' = 'true' AND COALESCE(f.extra_data->>'mail_carry_forward_failed', '') <> 'true'
       AND to_char(f.created_at, 'YYYY-MM-DD"T"HH24:MI:SS') > COALESCE(r.metadata::jsonb->>'mail_rebaseline_at', '')
       AND COALESCE(f.completed_at, f.created_at) < NOW() - INTERVAL '7 days'
       AND EXISTS (SELECT 1 FROM snapshot_partitions p WHERE p.snapshot_id = f.id)
       AND EXISTS (SELECT 1 FROM snapshots u WHERE u.resource_id = r.id AND u.created_at > f.created_at
            AND u.status IN ('COMPLETED', 'PARTIAL') AND COALESCE(u.extra_data->>'skipped_concurrent', '') <> 'true')
       AND NOT EXISTS (SELECT 1 FROM snapshots u WHERE u.resource_id = r.id AND u.created_at > f.created_at
            AND u.status IN ('COMPLETED', 'PARTIAL') AND u.extra_data->'mail_bootstrap_origin'->>'cursor_free' = 'true'))"""

# Mailboxes the scheduler would back up anyway (active resource on an enabled SLA policy, active tenant,
# licensed) with saved cursors (they carry, so they never re-enumerate on their own), no run in flight and no
# eviction already parked, that lost mail; or whose newest restore point is unstamped, with fewer than
# :max_attempts tries and not tried within the retry window. The policy's per-type flag is checked in Python (sla_workloads).
_CANDIDATES = f"""
SELECT r.id, r.type::text AS type, r.sla_policy_id FROM resources r
  CROSS JOIN LATERAL (SELECT {_LOST_MAIL} AS mail) lost
  JOIN sla_policies p ON p.id = r.sla_policy_id AND p.enabled
  JOIN tenants t ON t.id = r.tenant_id AND t.status::text = 'ACTIVE'
 WHERE r.type::text IN ('USER_MAIL', 'MAILBOX', 'SHARED_MAILBOX', 'ROOM_MAILBOX')
   AND r.status::text IN ('DISCOVERED', 'ACTIVE')
   AND COALESCE(r.metadata::jsonb->>'license_missing', 'false') <> 'true'
   AND NOT (COALESCE(r.metadata::jsonb, '{{}}'::jsonb) ? 'mail_pending_evictions')
   AND (EXISTS (SELECT 1 FROM mail_folder_delta d WHERE d.resource_id = r.id)
        OR COALESCE(r.metadata::jsonb->'mail_delta_tokens_by_folder', '{{}}'::jsonb) <> '{{}}'::jsonb)
   AND NOT EXISTS (SELECT 1 FROM snapshots s WHERE s.resource_id = r.id AND s.status = 'IN_PROGRESS')
   AND (lost.mail OR (
       COALESCE((r.metadata::jsonb->>'mail_rebaseline_attempts')::int, 0) < :max_attempts
       AND COALESCE(r.metadata::jsonb->>'mail_rebaseline_at', '') < to_char(
             (now() AT TIME ZONE 'UTC') - make_interval(days => :retry_days), 'YYYY-MM-DD"T"HH24:MI:SS')
       AND (SELECT s.inventory_stamp FROM snapshots s
             WHERE s.resource_id = r.id AND s.status IN ('COMPLETED', 'PARTIAL')
             ORDER BY s.created_at DESC LIMIT 1) IS NULL
       AND EXISTS (SELECT 1 FROM snapshots s WHERE s.resource_id = r.id AND s.status IN ('COMPLETED', 'PARTIAL'))))
 ORDER BY lost.mail DESC, r.id
 LIMIT :n
"""

# Marks the attempt; for USER_MAIL also parks every cursor key (table + legacy mirror) for eviction. The
# WHERE re-checks the parked list under the row lock, so a worker parking keys meanwhile is never lost.
_QUEUE = """
UPDATE resources r SET metadata = (COALESCE(r.metadata::jsonb, '{}'::jsonb)
    || jsonb_build_object('mail_rebaseline_at', to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS'),
                          'mail_rebaseline_attempts',
                          COALESCE((r.metadata::jsonb->>'mail_rebaseline_attempts')::int, 0) + 1)
    || CASE WHEN r.type::text = 'USER_MAIL' THEN jsonb_build_object('mail_pending_evictions', (
           SELECT COALESCE(jsonb_agg(DISTINCT k), '[]'::jsonb) FROM (
               SELECT d.folder_id AS k FROM mail_folder_delta d WHERE d.resource_id = r.id
               UNION SELECT jsonb_object_keys(COALESCE(r.metadata::jsonb->'mail_delta_tokens_by_folder', '{}'::jsonb))
           ) keys))
       ELSE '{}'::jsonb END)::json
 WHERE r.id = CAST(:rid AS uuid) AND NOT (COALESCE(r.metadata::jsonb, '{}'::jsonb) ? 'mail_pending_evictions')
RETURNING r.id
"""


def rebaseline_per_night(env=None) -> int:
    try:
        return max(0, int((os.environ if env is None else env).get("MAIL_REBASELINE_PER_NIGHT", "20") or 0))
    except ValueError:
        return 0


def rebaseline_hour_utc(env=None) -> int:
    """``MAIL_REBASELINE_HOUR_UTC`` (0-23, default 2); a bad value warns and uses 2, never stops the
    scheduler from starting."""
    raw = (os.environ if env is None else env).get("MAIL_REBASELINE_HOUR_UTC", "2")
    try:
        hour = int(raw)
        if 0 <= hour <= 23:
            return hour
    except (TypeError, ValueError):
        pass
    import logging
    logging.getLogger(__name__).warning("MAIL_REBASELINE_HOUR_UTC=%r is not an hour 0-23; using 2", raw)
    print(f"[MAIL_REBASELINE] MAIL_REBASELINE_HOUR_UTC={raw!r} is not an hour 0-23; using 2")
    return 2


async def queue_rebaseline(session, *, limit: int, retry_days: int = 7, max_attempts: int = 2) -> list:
    """Queue up to ``limit`` legacy mailboxes; returns their ids (the caller dispatches a forced backup
    for each after committing). A mailbox that is still unstamped after ``max_attempts`` re-baselines
    (it never completes a full read) is left on the union for good."""
    if limit <= 0:
        return []
    from shared.models import SlaPolicy
    from shared.sla_workloads import resource_type_enabled
    # ponytail: over-fetch 4x for the per-type policy flag filtered in Python; a tenant whose policies
    # disable mail for most mailboxes may queue fewer than ``limit`` some nights.
    rows = (await session.execute(text(_CANDIDATES), {"n": int(limit) * 4, "retry_days": int(retry_days),
                                                      "max_attempts": int(max_attempts)})).all()
    policies = {p.id: p for p in (await session.execute(
        select(SlaPolicy).where(SlaPolicy.id.in_({r.sla_policy_id for r in rows})))).scalars()} if rows else {}
    queued = []
    for row in rows:
        if len(queued) >= limit or not resource_type_enabled(row.type, policies.get(row.sla_policy_id)):
            continue
        if (await session.execute(text(_QUEUE), {"rid": str(row.id)})).first() is not None:
            queued.append(row.id)
    return queued
