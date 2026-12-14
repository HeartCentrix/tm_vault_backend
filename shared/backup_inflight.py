"""Which BACKUP members are genuinely in flight — the one definition shared by
the scheduler's overlap/drain holds (services/backup-scheduler/dispatch_policy.py)
and job-service's manual-trigger dedup (services/job-service/main.py)."""
from __future__ import annotations

from typing import Any

from sqlalchemy import and_, exists, func, literal_column, or_, select, text

from shared.models import Job, JobStatus, JobType, Snapshot, SnapshotStatus


# ─── in-flight accounting (resource-granular) ──────────────────────────
#
# "In flight" is decided per RESOURCE, not per job (2026-10-14). A Gold
# USER_CHATS wave is ONE 8-member bulk job: while one member's chat walk
# ran 12-38 h the other 7 — already COMPLETED — stayed "in flight" for
# every later tick: held by the cron overlap hold and the drain hold,
# charged against the cap budget, and classified in_progress by
# check_sla_violations. Measured: 72 of 164 held resource-ticks in 7 days
# were resources whose snapshot had already finished.
#
#   QUEUED job   → every member (nothing has started; all of it is owed).
#   RUNNING job  → only members whose own snapshot FOR THAT JOB is not
#                  terminal: no snapshot row yet, or a live IN_PROGRESS one.
#
# Both builders below derive from the same member rows and the same
# predicate so the id set and the count can never disagree.

# Snapshot statuses that mean a member's capture under a job is over.
# IN_PROGRESS is the only live state. PENDING_DELETION is reached via
# retention / the cancelled-sweep, never while the owning job is still
# RUNNING, so it is left out on purpose (spec: COMPLETED/PARTIAL/FAILED).
# SKIPPED is the concurrency placeholder: settled for its member.
SNAPSHOT_TERMINAL_STATUSES = (
    SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL, SnapshotStatus.FAILED,
    SnapshotStatus.SKIPPED,
)


def snapshot_is_placeholder():
    """SQL predicate: this snapshot row is backup-worker's cross-job
    concurrency placeholder (``extra_data.skipped_concurrent = true``).

    It captured nothing and holds no worker, so it is never evidence of
    work in flight — and for the member it belongs to it counts as
    settled. Same NULL-safe text comparison as
    main.py::_not_skipped_concurrent: json_extract_path_text works on the
    plain-json column, COALESCE keeps rows that predate the flag, and a
    text compare can't raise the way an ``->>::boolean`` cast would.
    """
    return func.coalesce(
        func.json_extract_path_text(Snapshot.extra_data, "skipped_concurrent"),
        "false",
    ).in_(("true", "t", "1"))


def inflight_members(policy_id: Any = None, created_after: Any = None):
    """``(job_id, job_status, resource_id)`` — one row per member of every
    QUEUED/RUNNING BACKUP job, optionally only jobs stamped
    ``spec.sla_policy_id = policy_id``.

    Both job shapes must be covered or the in-flight suppression misses
    half the fleet: bulk/scheduled jobs carry ``batch_resource_ids``
    (unnested here), per-resource jobs (manual "Backup now", AUTO_RETRY,
    PREEMPTIVE) carry ``resource_id``. UNION ALL on purpose: a resource
    carried by two jobs keeps both rows so each is judged against its own
    job's snapshot; the callers collapse duplicates with DISTINCT.
    """
    conds = [
        Job.type == JobType.BACKUP,
        Job.status.in_([JobStatus.QUEUED, JobStatus.RUNNING]),
    ]
    if policy_id is not None:
        conds.append(Job.spec["sla_policy_id"].as_string() == str(policy_id))
    if created_after is not None:
        conds.append(Job.created_at >= created_after)
    batch_shape = select(
        Job.id.label("job_id"),
        Job.status.label("job_status"),
        func.unnest(Job.batch_resource_ids).label("resource_id"),
    ).where(and_(*conds, Job.batch_resource_ids.isnot(None)))
    single_shape = select(
        Job.id.label("job_id"),
        Job.status.label("job_status"),
        Job.resource_id.label("resource_id"),
    ).where(and_(*conds, Job.resource_id.isnot(None)))
    return batch_shape.union_all(single_shape).subquery("inflight_members")


def member_in_flight(members):
    """SQL predicate over one ``inflight_members`` row: is this member's
    backup still in flight?

    * QUEUED job — always.
    * RUNNING job — while the member's own snapshot for THAT job is not
      terminal: no snapshot row yet, or a live IN_PROGRESS one. A member
      retried inside the same job carries FAILED + IN_PROGRESS (20 such
      pairs in prod), so a live IN_PROGRESS row wins over an older
      terminal sibling. ``skipped_concurrent`` placeholders are never in
      flight and count as settled for their member.

    EXISTS / NOT EXISTS, never NOT IN: one NULL inside a NOT IN subquery
    makes PostgreSQL return zero rows and would silently release every
    hold.
    """
    this_member = and_(
        Snapshot.job_id == members.c.job_id,
        Snapshot.resource_id == members.c.resource_id,
    )
    live_snapshot = exists(
        select(literal_column("1")).where(and_(
            this_member,
            Snapshot.status == SnapshotStatus.IN_PROGRESS,
            ~snapshot_is_placeholder(),
        ))
    )
    settled_snapshot = exists(
        select(literal_column("1")).where(and_(
            this_member,
            or_(
                Snapshot.status.in_(list(SNAPSHOT_TERMINAL_STATUSES)),
                snapshot_is_placeholder(),
            ),
        ))
    )
    return or_(
        members.c.job_status == JobStatus.QUEUED,
        live_snapshot,
        ~settled_snapshot,
    )


async def lock_backup_trigger_tenants(session, tenant_ids) -> None:
    """Transaction-scoped per-tenant lock taken by job-service's trigger dedup and the
    scheduler's dispatch around their in-flight check + Job commit, so neither can
    pass the check while the other's job is still uncommitted. Sorted: a fixed order
    so multi-tenant callers never deadlock."""
    for tid in sorted({str(t) for t in tenant_ids}):
        await session.execute(text("SELECT pg_advisory_xact_lock(hashtext(:k))")
                              .bindparams(k=f"backup-trigger:{tid}"))
