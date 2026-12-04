"""Re-baseline legacy mailboxes so Recovery can read them through an anchor (P4 Phase 2b).

A mailbox backed up before inventory stamps existed has no stamped restore point, so Recovery keeps
unioning its whole history. One complete re-enumeration gives it an origin stamp (shared.snapshot_reuse
.stamp_origin) and every later carry inherits it. The backup scheduler calls ``queue_rebaseline`` once
a night in a quiet-hours window for at most ``MAIL_REBASELINE_PER_NIGHT`` mailboxes (default 20; 0 = off):

  * USER_MAIL: every saved folder cursor is parked in ``resources.metadata.mail_pending_evictions``,
    which the next run evicts before it loads its cursors, so every folder bootstraps;
  * MAILBOX / SHARED_MAILBOX / ROOM_MAILBOX (tier-1): the run is dispatched with forceFullBackup, which
    ignores and evicts the saved cursors.

Only mailboxes the scheduler would back up anyway are picked (active resource on an enabled SLA policy
that covers its type, active tenant, licensed). Idempotent and rate limited: a mailbox is picked again
only if its newest restore point is still unstamped ``MAIL_REBASELINE_RETRY_DAYS`` (default 7) after the
last attempt, and at most ``MAIL_REBASELINE_MAX_ATTEMPTS`` (default 2) times. Older points stay on the
union; nothing is deleted. Graph cost of one re-baseline is about one initial backup of that mailbox.
"""
from __future__ import annotations

import os

from sqlalchemy import select, text

MAIL_TYPES = ("USER_MAIL", "MAILBOX", "SHARED_MAILBOX", "ROOM_MAILBOX")

# Mailboxes the scheduler would back up anyway (active resource on an enabled SLA policy, active tenant,
# licensed) with saved cursors (they carry, so they never re-enumerate on their own) whose newest restore
# point is unstamped, no run in flight, no eviction already parked, fewer than :max_attempts tries, and
# not tried within the retry window. The policy's per-type flag is checked in Python (sla_workloads).
_CANDIDATES = """
SELECT r.id, r.type::text AS type, r.sla_policy_id FROM resources r
  JOIN sla_policies p ON p.id = r.sla_policy_id AND p.enabled
  JOIN tenants t ON t.id = r.tenant_id AND t.status::text = 'ACTIVE'
 WHERE r.type::text IN ('USER_MAIL', 'MAILBOX', 'SHARED_MAILBOX', 'ROOM_MAILBOX')
   AND r.status::text IN ('DISCOVERED', 'ACTIVE')
   AND COALESCE(r.metadata::jsonb->>'license_missing', 'false') <> 'true'
   AND COALESCE((r.metadata::jsonb->>'mail_rebaseline_attempts')::int, 0) < :max_attempts
   AND NOT (COALESCE(r.metadata::jsonb, '{}'::jsonb) ? 'mail_pending_evictions')
   AND COALESCE(r.metadata::jsonb->>'mail_rebaseline_at', '') < to_char(
         (now() AT TIME ZONE 'UTC') - make_interval(days => :retry_days), 'YYYY-MM-DD"T"HH24:MI:SS')
   AND (EXISTS (SELECT 1 FROM mail_folder_delta d WHERE d.resource_id = r.id)
        OR COALESCE(r.metadata::jsonb->'mail_delta_tokens_by_folder', '{}'::jsonb) <> '{}'::jsonb)
   AND NOT EXISTS (SELECT 1 FROM snapshots s WHERE s.resource_id = r.id AND s.status = 'IN_PROGRESS')
   AND (SELECT s.inventory_stamp FROM snapshots s
         WHERE s.resource_id = r.id AND s.status IN ('COMPLETED', 'PARTIAL')
         ORDER BY s.created_at DESC LIMIT 1) IS NULL
   AND EXISTS (SELECT 1 FROM snapshots s WHERE s.resource_id = r.id AND s.status IN ('COMPLETED', 'PARTIAL'))
 ORDER BY r.id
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
