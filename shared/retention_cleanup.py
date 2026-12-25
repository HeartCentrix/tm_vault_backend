"""Retention cleanup — delete Snapshots that fall outside their SLA policy's
retention window.

Called daily from backup-scheduler. Safe to run multiple times (idempotent:
already-deleted snapshots are gone from the DB and won't be re-processed).

Retention modes (SlaPolicy.retention_mode):
  FLAT        — keep snapshots newer than retention_days
                (fallback: retention_hot_days + retention_cool_days + retention_archive_days)
  GFS         — keep N most recent daily + N weekly + N monthly + N yearly
  ITEM_LEVEL, HYBRID, unknown — not supported here: every snapshot is kept, and the
                run says so (unsupported_resources)

Legal hold + immutability:
  - legal_hold_enabled + (legal_hold_until is NULL or in the future) → skip pruning
  - immutability_mode == "Locked" → skip pruning (honor WORM)
  - immutability_mode == "Unlocked" → prune normally (user-managed)

Data-safety guarantees (the durable model behind the RETENTION_DELETE_ENABLED
freeze — see shared/config.py):
  - P3  every selector keeps the newest RESTORABLE (COMPLETED) snapshot via
        _latest_restorable_id — a failed latest run can never leave a resource
        with nothing to restore.
  - P4a build_retention_audit writes one forensic AuditEvent per deleted
        snapshot, in the SAME transaction as the delete.
  - P4b/P1 _delete_snapshots rehydrates any reuse chain-root into its heir BEFORE
        deleting it (promote heir → then repoint siblings, so the immediate reuse
        trigger never aborts on multi-descendant chains), and carries the doomed
        snapshot's delta cursor forward to the heir.

Keep-set safety rules (all modes):
  - only a snapshot that actually holds recoverable data may WIN a
    retention bucket, and a fully-restorable row outranks a FAILED partial
    inside the same bucket (see _holds_recoverable_data / _restore_rank)
  - "holds recoverable data" is never decided from the item_count /
    bytes_total counters alone. They are running totals nothing restates
    when the owning process dies (25 prod rows read 0 over 270,885 real
    snapshot_items on 2026-08-11), so the sweep restates them from
    snapshot_items first and the delete transaction re-asserts it
    (see _restate_lying_counters / _delete_snapshots)
  - the delta chain's anchor baseline is kept regardless of age, in EVERY
    mode including the ARCHIVED branch. The anchor is a UNION of plausible
    anchors, not one heuristic — no single rule identified the real
    baseline for all production resources (see _baseline_keep_ids)
  - a row promoted out of a reuse chain owns that chain's whole inventory,
    so rehydration restates its counters and the keep set treats it as
    data-bearing (see _rehydrate_reuse_heir step 3 / _is_rehydrated_heir)
  - a snapshot a worker may still be writing to is never deleted, and the
    guard is re-asserted inside the delete transaction
    (see _is_protected_in_flight / _delete_snapshots)

LATENT (not live today, do not "fix" here): blob expiry is not derived from
this keep set. shared/azure_storage.apply_lifecycle_policy installs a
`{container}_expire` rule that deletes blobs `hot+cool+archive` days after
LAST MODIFICATION, with no knowledge of which snapshots the keep set
protects — so an age-immune baseline anchor or a GFS yearly row would keep
its DB row while its blobs were deleted underneath it (a phantom restore
point). This cannot fire in the current deployment: both callers
(reconcile_lifecycle_policies and sweep_dirty_lifecycle_policies in
services/backup-scheduler) early-return unless the router's ACTIVE backend
kind is `azure_blob`, and the active backend is seaweedfs (Wasabi S3) while
the azure_blob backend is disabled with a placeholder endpoint. Anyone
enabling the azure_blob backend must reconcile that expire rule with this
module's keep set FIRST. The mirror-image gap on the live backend is that
nothing reaps blobs for pruned snapshots at all — leaked storage, which is
the safe direction, but still unowned.
"""

from __future__ import annotations
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional, Set, Tuple
import logging
import uuid

from shared.copy_workflow import copy_source_pinned_sql

from sqlalchemy import select, delete, text
from sqlalchemy.ext.asyncio import AsyncSession

from shared.models import (
    AuditEvent, SlaPolicy, Snapshot, Resource, ResourceStatus, SnapshotItem,
    SnapshotStatus, SnapshotType, Tenant,
)
from shared.config import settings


RETENTION_COMMIT_EVERY = 100


class _ScheduledRun:
    """The audit of one tenant's sweep that may delete. With deletion off there is none: that sweep only reads.
    Only advance the failure summary after a successful batch commit."""

    def __init__(self, tenant):
        self.id = str(uuid.uuid4())
        self.tenant_id = tenant.id
        self.org_id = getattr(tenant, "org_id", None)
        self.started = datetime.utcnow().isoformat()
        self.committed = {}

    def event(self, stats=None):
        failed = stats is None
        counts = self.committed if failed else stats
        warning = any(counts.get(key) for key in ("unsupported_resources", "deferred_snapshots", "no_policies"))
        return AuditEvent(
            action="RETENTION_RUN", actor_type="SYSTEM", tenant_id=self.tenant_id, org_id=self.org_id,
            resource_type="TENANT", resource_name=str(self.tenant_id),
            outcome="FAILURE" if failed or counts.get("failed_resources") else "WARNING" if warning else "SUCCESS",
            details={"run_id": self.id, "started_at": self.started, "dry_run": False,
                     "checked_resources": 0, "deleted_snapshots": 0, **counts,
                     "committed_batches_only": failed},
        )


def _rule(policy):
    """Freeze selection inputs before the live policy can be edited or removed."""
    return {key: value for key in (
        "retention_days", "retention_hot_days", "retention_cool_days", "retention_archive_days",
        "archived_retention_mode", "archived_retention_days", "gfs_daily_count", "gfs_weekly_count",
        "gfs_monthly_count", "gfs_yearly_count",
    ) if (value := getattr(policy, key, None)) is not None}


def build_retention_audit(snapshot, resource, policy, *, reason: str) -> AuditEvent:
    """P4a: one forensic AuditEvent per snapshot retention deletes, so a delete is
    always reconstructable — WHICH snapshot of WHICH resource, when it was created,
    its size, and under which rule. AuditEvent.snapshot_id/resource_id are plain
    UUID columns (not FKs), so the audit row survives the snapshot row it records."""
    started = getattr(snapshot, "started_at", None)
    created = getattr(snapshot, "created_at", None)
    return AuditEvent(
        action="RETENTION_SNAPSHOT_DELETED",
        actor_type="SYSTEM",
        outcome="SUCCESS",
        org_id=getattr(resource, "org_id", None),
        tenant_id=getattr(resource, "tenant_id", None),
        snapshot_id=snapshot.id,
        resource_id=getattr(resource, "id", None),
        resource_type=_enum_val(getattr(resource, "type", None)),
        resource_name=getattr(resource, "display_name", None) or getattr(resource, "external_id", None),
        details={
            "reason": reason,
            "rule": _rule(policy),
            "retention_mode": _enum_val(getattr(policy, "retention_mode", None)),
            "policy_id": str(getattr(policy, "id", "")) or None,
            "policy_name": getattr(policy, "name", None),
            "snapshot_type": _enum_val(getattr(snapshot, "type", None)),
            "snapshot_status": _enum_val(getattr(snapshot, "status", None)),
            "item_count": getattr(snapshot, "item_count", None),
            "bytes_total": getattr(snapshot, "bytes_total", None),
            "started_at": started.isoformat() if started else None,
            "created_at": created.isoformat() if created else None,
            "reuse_of_snapshot_id": str(snapshot.reuse_of_snapshot_id) if getattr(snapshot, "reuse_of_snapshot_id", None) else None,
            "reuse_chain_root_id": str(snapshot.reuse_chain_root_id) if getattr(snapshot, "reuse_chain_root_id", None) else None,
        },
    )


logger = logging.getLogger(__name__)

# A snapshot in one of these statuses is finished — no worker will write to
# it again, so retention may delete it. PENDING_DELETION is included: that
# status *asks* for the row to go away. SKIPPED is the 0-item concurrency
# placeholder.
_TERMINAL_STATUSES = frozenset({
    SnapshotStatus.COMPLETED.value,
    SnapshotStatus.FAILED.value,
    SnapshotStatus.PARTIAL.value,
    SnapshotStatus.PENDING_DELETION.value,
    SnapshotStatus.SKIPPED.value,
})

# ...and in one of these its snapshot_items are restorable content. PARTIAL
# counts: it still holds everything it managed to ingest before giving up.
_RESTORABLE_STATUSES = frozenset({
    SnapshotStatus.COMPLETED.value,
    SnapshotStatus.PARTIAL.value,
})


def _snap_status(s) -> Optional[str]:
    st = getattr(s, "status", None)
    return st.value if hasattr(st, "value") else (str(st) if st is not None else None)


def _latest_restorable_id(snapshots: List[Snapshot]):
    """P3 safety net: the id of the newest RESTORABLE (COMPLETED) snapshot —
    the one retention must NEVER prune so a resource always has something to
    restore. Falls back to newest-by-time only when nothing is COMPLETED at all
    (nothing is restorable anyway; keep the newest so the resource is not
    silently emptied). Returns None for an empty list."""
    if not snapshots:
        return None
    completed = [s for s in snapshots if _snap_status(s) == SnapshotStatus.COMPLETED.value]
    pool = completed or list(snapshots)
    return max(pool, key=_snapshot_order).id


def _audit_events_for_deletion(snaps, to_delete, resource, policy) -> List[AuditEvent]:
    """P4a: one RETENTION_SNAPSHOT_DELETED AuditEvent per snapshot in ``snaps``
    whose id is in ``to_delete`` — kept snapshots get none. The caller adds these
    to the session in the SAME transaction as the delete, so the audit trail can
    never disagree with what actually vanished."""
    mode = (getattr(policy, "retention_mode", None) or "FLAT").upper()
    reason = (f"archived-resource retention ({policy.archived_retention_mode})"
              if _is_archived(resource) and policy.archived_retention_mode != "SAME"
              else f"outside {mode} retention window")
    return [build_retention_audit(s, resource, policy, reason=reason)
            for s in snaps if s.id in to_delete]


def _retention_deletes_permitted(delete_enabled: bool, snap_ids) -> bool:
    """Retention kill-switch gate.

    Destructive deletes are permitted ONLY when the global
    RETENTION_DELETE_ENABLED flag is on AND there is something to delete. When
    the flag is off (the safe default), retention runs as a DRY-RUN: it still
    computes what it WOULD delete (for audit/observability) but performs no
    destructive delete. Durable safety default so a mis-tuned selector or an
    un-migrated (sparse) resource can never silently destroy a base full again
    — the bug that deleted a 136 GB base full and orphaned its blobs.
    """
    return bool(delete_enabled and snap_ids)


def _is_archived(resource: Resource) -> bool:
    """A resource is 'archived' once its source (mailbox/user/drive) has been
    removed from M365. Discovery flips Resource.status to ARCHIVED — the
    backups stick around so the operator can still restore them, but the
    SLA policy's archived-resource branch (KEEP_LAST / KEEP_ALL / CUSTOM /
    SAME) decides how aggressively we prune them going forward."""
    s = resource.status
    val = s.value if hasattr(s, "value") else str(s)
    return val == ResourceStatus.ARCHIVED.value


def _snap_ts(s: Snapshot) -> datetime:
    return s.started_at or s.created_at or datetime.min


def _snapshot_order(s: Snapshot):
    """Identical start times must select the same winner on every sweep."""
    return _snap_ts(s), str(s.id)


def _enum_val(v) -> Optional[str]:
    if v is None:
        return None
    return v.value if hasattr(v, "value") else str(v)


def _int(v) -> int:
    """Counter columns are nullable — read them as 0 when unset."""
    try:
        return int(v or 0)
    except (TypeError, ValueError):
        return 0


def _holds_persisted_content(s: Snapshot) -> bool:
    """Positive evidence that this row owns real persisted snapshot_items,
    independent of its status.

    The stream-persist handlers write item_count / bytes_total MID-walk
    (workers/backup-worker/main.py ~4374 for mail, ~6929 for chats). If the
    walk then dies, EnumerationFailed flips the row to FAILED (~7826) but
    does NOT delete the items already committed. Such a row is a genuine
    (partial) restore point, so retention must treat these counters as
    proof of content even when the status says the run failed.

    A counter reading zero is NOT evidence of "no content" — it is the
    absence of evidence, because those same mid-walk writes are a running
    total that nothing restates when the owning process dies. Measured on
    prod 2026-08-11: 25 snapshots read item_count=0 while holding 270,885
    real snapshot_items rows. So every caller reaches this function only
    AFTER _restate_lying_counters has replaced a zero counter with a real
    COUNT(*), and _delete_snapshots re-asserts the same truth against the
    database inside the delete transaction. Do not make this function the
    single source of that decision again.
    """
    return _int(getattr(s, "item_count", None)) > 0 or \
        _int(getattr(s, "bytes_total", None)) > 0


# extra_data key _rehydrate_reuse_heir stamps on the row it promotes.
_REHYDRATED_MARKER = "reuse_rehydrated_from"


def _is_rehydrated_heir(s: Snapshot) -> bool:
    """True when this row was promoted out of a reuse chain by
    _rehydrate_reuse_heir — retention deleted the chain root and moved its
    snapshot_items onto this row.

    A promoted heir owns the chain's ENTIRE inventory while its reuse
    pointers are NULL, so the "a reuse row legitimately owns zero items"
    test below cannot see it. Step 4 of the rehydrate now restates
    item_count/bytes_total from snapshot_items, which is the primary
    evidence; this marker covers the rows promoted BEFORE it did. That
    rehydrate has been live since 118f25b and never wrote the counters, so
    production can already hold promoted heirs reading COMPLETED / 0 items
    / NULL reuse pointers — the exact shape this function would otherwise
    call worthless, which would make them the first thing the hardened
    selector prunes.
    """
    return bool((getattr(s, "extra_data", None) or {}).get(_REHYDRATED_MARKER))


def _holds_recoverable_data(s: Snapshot) -> bool:
    """True when a snapshot is a real restore point — i.e. it is allowed to
    WIN a retention bucket.

    Bucket winners used to be "whatever row is newest in the calendar
    period", status-blind. Gold dispatches 3x/day and routinely produces
    rows that hold nothing: FAILED attempts, and SKIP_CONCURRENT
    placeholders (backup-worker writes those COMPLETED with item_count=0 and
    extra_data.skipped_concurrent=true so the FANOUT/FINALIZE counters
    balance). A newer worthless row claimed the day's bucket, pushed the
    day's REAL backup outside the keep set, and it was hard-deleted with its
    snapshot_items.

    Unknown/absent attributes count as data-bearing: for a backup product
    the fail-safe direction is to protect the row, never to prune it.

    Positive evidence of persisted content (item_count/bytes_total > 0) wins
    over a non-restorable status — see _holds_persisted_content. Checking
    status FIRST was a net-new deletion path: a FAILED-mid-walk row that
    holds thousands of real snapshot_items forfeited its GFS bucket, and
    under GFS the buckets ARE the keep set (no age cutoff), so forfeiting a
    bucket means hard deletion. The 0-item placeholders that motivated this
    function are unaffected — they have nothing to show for themselves.
    Data-bearing is only bucket ELIGIBILITY; _restore_rank still ranks a
    fully-restorable row above a FAILED partial inside the same bucket.

    A row promoted out of a reuse chain by _rehydrate_reuse_heir is
    data-bearing too, even when its counters read zero: it owns the whole
    chain's snapshot_items and its reuse pointers are gone. See
    _is_rehydrated_heir.
    """
    if (getattr(s, "extra_data", None) or {}).get("skipped_concurrent"):
        return False
    status = _enum_val(getattr(s, "status", None))
    if status == SnapshotStatus.PENDING_DELETION.value:
        # An explicit deletion request outranks any evidence of content —
        # otherwise the largest-by-item_count anchor resurrects a row an
        # operator asked us to drop, forever.
        return False
    if _holds_persisted_content(s):
        return True
    if _is_rehydrated_heir(s):
        # Rehydration moved a whole chain's snapshot_items onto this row;
        # counters may predate the step-4 restatement. See
        # _is_rehydrated_heir.
        return True
    if status is not None and status not in _RESTORABLE_STATUSES:
        return False
    count = getattr(s, "item_count", None)
    if count is not None and count <= 0:
        # A reuse row legitimately owns zero snapshot_items — its inventory
        # resolves through reuse_chain_root_id — so it IS a restore point; so is
        # an overlay, whose inventory is mostly its base's rows.
        return (getattr(s, "reuse_chain_root_id", None) is not None
                or getattr(s, "overlay_base_id", None) is not None)
    return True


def _is_restorable(s: Snapshot) -> bool:
    """Status says this row's items are a complete, restorable set."""
    status = _enum_val(getattr(s, "status", None))
    return status is None or status in _RESTORABLE_STATUSES


def _restore_rank(s: Snapshot) -> int:
    """Preference order *within* one retention bucket. Higher wins.

    Every tier here is data-bearing and all of them are kept when they win
    different buckets — this only decides who owns a bucket when several rows
    fall in the same calendar period:
      3 — COMPLETED: the run finished and captured everything it set out to.
      2 — PARTIAL: restorable, but the run was degraded (a shard failed, a
          fan-out was truncated, an enumeration error was recorded).
      1 — holds persisted items but the run did not finish (FAILED mid-walk).
          A real restore point, but the least of the three.

    COMPLETED must strictly outrank PARTIAL, not tie with it. The worker
    honesty gates now settle a degraded run as PARTIAL instead of dishonestly
    COMPLETED, and under Gold (3 dispatches/day) a late PARTIAL would
    otherwise seat itself as the day's bucket winner on recency alone and
    push that day's earlier COMPLETED runs out of the keep set entirely —
    under GFS the buckets ARE the keep set, so forfeiting one means hard
    deletion. Ranking COMPLETED above PARTIAL keeps the best restore point
    for the period, which is the whole purpose of the keep set.
    """
    if not _is_restorable(s):
        return 1
    # PARTIAL for the archive's Recoverable Items only (archive_recoverable.publish): all of the archive itself is in it.
    return 3 if (_enum_val(getattr(s, "status", None)) == SnapshotStatus.COMPLETED.value
                 or (getattr(s, "extra_data", None) or {}).get("archive_recoverable_open")) else 2


def _bucket_candidates(snapshots: List[Snapshot]) -> List[Snapshot]:
    """The snapshots eligible to win a bucket.

    Falls back to the full list when none are data-bearing — a genuinely
    empty mailbox/drive produces real COMPLETED 0-item snapshots and that is
    the true state of the resource, so its keep set must not collapse to
    nothing just because there is no data to point at.
    """
    real = [s for s in snapshots if _holds_recoverable_data(s)]
    return real or list(snapshots)


def _latest_ids(snapshots: List[Snapshot]) -> Set[uuid.UUID]:
    """The "never let a resource go empty" safety net: the newest row, the
    newest row that holds recoverable data, the newest restorable row,
    and the newest COMPLETED row. These normally coincide; retaining the
    last COMPLETED row also preserves the local safety guarantee when a
    newer PARTIAL row exists."""
    candidates = _bucket_candidates(snapshots)
    restorable = [s for s in candidates if _is_restorable(s)] or candidates
    return {
        max(snapshots, key=_snapshot_order).id,
        max(candidates, key=_snapshot_order).id,
        max(restorable, key=_snapshot_order).id,
        _latest_restorable_id(snapshots),
    }


def _pick_bucket_winners(sorted_snaps: List[Snapshot], key_of, limit: int) -> Set[uuid.UUID]:
    """Claim up to `limit` calendar buckets from `sorted_snaps` (newest
    first) and return the winning ids.

    One bucket per distinct `key_of(snapshot)`. Within a bucket the newest
    row wins, EXCEPT that a fully-restorable row outranks a FAILED partial
    (see _restore_rank) — the whole point of the keep set is to hold the
    best restore point for each period, not merely the last row written in
    it. Rows are date-sorted so all members of a bucket are contiguous:
    once `limit` buckets are open, the first row of a new bucket ends the
    scan.
    """
    if limit <= 0:
        return set()
    winners: Dict[str, Snapshot] = {}
    for s in sorted_snaps:
        key = key_of(s)
        current = winners.get(key)
        if current is None:
            if len(winners) >= limit:
                break
            winners[key] = s
        elif _restore_rank(s) > _restore_rank(current):
            winners[key] = s
    return {s.id for s in winners.values()}


def _baseline_keep_ids(snapshots: List[Snapshot]) -> Set[uuid.UUID]:
    """The anchor baseline every later delta resolves against — kept
    regardless of age.

    THE RULE: protect the UNION of the plausible anchors, never a single
    guess. For a data-bearing row set that is
      - the newest snapshot typed FULL, when any exists,
      - the LARGEST snapshot by item_count,
      - the LARGEST snapshot by bytes_total,
      - the OLDEST snapshot.
    Ties break to the older row (the chain root, not a later clone).

    Why a union and not one heuristic:
      - `type` cannot be trusted alone: production has zero rows typed FULL
        (create_snapshot defaults INCREMENTAL and no caller overrides it),
        so a type==FULL test on its own is a no-op and left four OneDrive
        baselines to age out of the daily window.
      - "oldest data-bearing" is wrong for a resource whose history starts
        with a tiny probe/partial run. Verified against production
        2026-07-31: it identifies the real baseline for 4 of 6 SLA'd
        OneDrive resources but picks a 5-item/17 MB stub over an
        8,239-item/124 GB baseline for one user, and a 2-item/31 MB stub
        over a 198,992-item/199 GB baseline for another.
      - "largest by item_count" identified all six correctly — a full walk
        inventories every item, an incremental only the changed ones — but
        it degrades when item_count was never written, hence the bytes_total
        companion, and it is still a heuristic, hence the union.

    Cost of the union is at most three extra rows per resource kept
    indefinitely; the cost of guessing wrong is a hard-deleted 124 GB
    baseline that strands every incremental resolving against it. For a
    backup product that trade is not close.

    The data-bearing filter on every branch stops a FAILED-empty row or a
    SKIP_CONCURRENT placeholder from being mistaken for the baseline and
    shadowing the real one out of protection.
    """
    # Oldest-first so max() — which returns the FIRST maximal element —
    # breaks every tie toward the older row.
    real = sorted(
        (s for s in snapshots if _holds_recoverable_data(s)),
        key=_snapshot_order,
    )
    if not real:
        return set()
    keep = {
        real[0].id,                                              # oldest
        max(real, key=lambda s: _int(getattr(s, "item_count", None))).id,
        max(real, key=lambda s: _int(getattr(s, "bytes_total", None))).id,
    }
    # The declared FULL anchor is one member of the union — single source of
    # truth with the narrow contract _with_baseline applies.
    return keep | _full_anchor_ids(snapshots)


def _is_protected_in_flight(s: Snapshot) -> bool:
    """True when a worker may still be writing to this snapshot, in which
    case retention must never hard-delete it.

    Three independent guards:
      - non-terminal status — a multi-hour walk is still inserting
        snapshot_items; deleting the parent FK-fails those inserts and
        orphans blobs already uploaded (observed 2026-07-29). Rows abandoned
        by a dead worker are the reconciler's job to flip terminal, not
        retention's to delete.
      - live lease — lease_expires_at in the future means some worker
        (backup walk, finalizer, reconciler) still holds the row even if its
        status already reads terminal.
      - hc_drain_status == PENDING — with
        USER_CHATS_HC_BARRIER_DETACHED=true (prod default) the chats handler
        returns as soon as message bodies are persisted and the
        hostedContent drain keeps inserting items in the background. That
        row's status is already COMPLETED and its lease may already be
        released, so neither guard above covers it; restore paths gate on
        the same column (shared/models.snapshot_is_restore_ready).

    A live shard set (snapshot_partitions in QUEUED/CLAIMED/IN_PROGRESS) is
    the fourth signal the stale-sweeper uses, but it needs a query rather
    than a column on this row — it is enforced in _delete_snapshots, where
    it is both cheap and atomic with the delete.
    """
    status = _enum_val(getattr(s, "status", None))
    if status is not None and status not in _TERMINAL_STATUSES:
        return True
    if (getattr(s, "hc_drain_status", None) or "NOT_APPLICABLE") == "PENDING":
        return True
    expires = getattr(s, "lease_expires_at", None)
    if expires is not None:
        # lease_expires_at is DateTime(timezone=True) while started_at is
        # naive — compare against the matching flavour of "now" so a naive
        # value can't raise offset-naive vs offset-aware TypeError.
        now = datetime.now(timezone.utc) if expires.tzinfo else datetime.utcnow()
        if expires > now:
            return True
    return False


def _full_anchor_ids(snapshots: List[Snapshot]) -> Set[uuid.UUID]:
    """The newest data-bearing snapshot typed FULL, if any.

    This is the narrow 2026-07-30 contract: it is unioned into EVERY
    keep-selector (via _with_baseline for FLAT/GFS, and as one member of
    _baseline_keep_ids for the active and ARCHIVED paths) so no retention
    mode can delete a declared baseline. On its own it is a no-op in
    production — nothing there is typed FULL — which is why every path also
    carries the broadened anchors; see _baseline_keep_ids.
    """
    real = [s for s in snapshots if _holds_recoverable_data(s)]
    fulls = [
        s for s in real
        if _enum_val(getattr(s, "type", None)) == SnapshotType.FULL.value
    ]
    return {max(fulls, key=_snapshot_order).id} if fulls else set()


def _with_baseline(keep, snapshots: List[Snapshot]):
    """Union the declared (FULL-typed) baseline into a selector's keep set.

    Keep-MORE only: it can add ids, never remove them. `None` is the
    _archived_keep_ids SAME sentinel meaning "fall back to normal retention",
    and must pass through untouched.

    This is the NARROW anchor. Callers of _flat_keep_ids / _gfs_keep_ids get
    the BROADENED anchors (largest / oldest data-bearing) unioned on top by
    enforce_retention_for_tenant; the archived path applies them itself in
    _archived_keep_ids because it returns before reaching that line.
    """
    if keep is None:
        return None
    return keep | _full_anchor_ids(snapshots)


def _archived_keep_ids(snapshots: List[Snapshot], policy: SlaPolicy) -> Set[uuid.UUID]:
    """Archived-resource keep set, plus the anchor its deltas resolve against.

    Re-decided 2026-07-31. This path used to union only the declared
    (FULL-typed) baseline, which is a provable no-op in production: every
    snapshot there is typed INCREMENTAL, so _full_anchor_ids is always
    empty and KEEP_LAST/CUSTOM hard-deleted the de-facto baseline (the
    largest / oldest data-bearing row — jrue 8,239 items/124 GB, jlucas
    198,992 items/199 GB) while retaining incrementals that cannot be
    restored without it.

    The earlier argument was that an operator who picked KEEP_LAST made an
    explicit choice and we should honour it exactly. But the choice was
    "keep the last backup", not "keep an unrestorable delta" — and ARCHIVED
    means the source is GONE from M365, so the vault holds the last
    remaining copy of that data. Losing a chain root is worse here than
    anywhere else, and the cost of being wrong the other way is at most
    three extra rows per resource.

    Still bounded: the anchors are the same data-aware union the active path
    uses, so a 0-item placeholder or an empty FAILED row can never be
    mistaken for the baseline, and KEEP_LAST does not become KEEP_ALL.
    The SAME sentinel (None) still passes through untouched.
    """
    keep = _archived_keep_ids_inner(snapshots, policy)
    if keep is None:
        return None
    return keep | _baseline_keep_ids(snapshots)


def _archived_keep_ids_inner(snapshots: List[Snapshot], policy: SlaPolicy) -> Set[uuid.UUID]:
    """Apply policy.archived_retention_mode for resources flagged ARCHIVED.

    SAME      → fall back to the policy's normal retention (caller handles).
    KEEP_ALL  → never prune; keep every snapshot.
    KEEP_LAST → keep the most recent snapshot. Up to three rows in the edge
                case where the newest row, the newest data-bearing row and
                the newest fully-restorable row differ (see _latest_ids) —
                keeping the newest placeholder alone would hand the operator
                an empty restore point.
    CUSTOM    → keep snapshots within `archived_retention_days` (None =
                unlimited), plus the same _latest_ids safety net.
    """
    if not snapshots:
        return set()
    mode = (policy.archived_retention_mode or "SAME").upper()
    if mode == "KEEP_ALL":
        return {s.id for s in snapshots}
    if mode == "KEEP_LAST":
        return _latest_ids(snapshots)
    if mode == "CUSTOM":
        days = policy.archived_retention_days
        if days is None:
            return {s.id for s in snapshots}  # unlimited
        cutoff = datetime.utcnow() - timedelta(days=int(days))
        kept = {s.id for s in snapshots
                if (s.started_at or s.created_at or datetime.utcnow()) >= cutoff}
        # Always keep the most recent so a resource never goes "empty" silently.
        kept |= _latest_ids(snapshots)
        return kept
    # SAME (default) → caller handles via the normal FLAT/GFS path.
    return None  # type: ignore[return-value]  # sentinel: caller branches


def _is_on_hold(policy: SlaPolicy) -> bool:
    """Legal hold / immutable policy — don't delete anything."""
    if policy.legal_hold_enabled:
        if policy.legal_hold_until is None:
            return True
        until = policy.legal_hold_until
        if until.tzinfo is not None:
            until = until.astimezone(timezone.utc).replace(tzinfo=None)
        if until > datetime.utcnow():
            return True
    if (policy.immutability_mode or "").lower() == "locked":
        return True
    return False


def _flat_keep_ids(snapshots: List[Snapshot], policy: SlaPolicy) -> Set[uuid.UUID]:
    return _with_baseline(_flat_keep_ids_inner(snapshots, policy), snapshots)


def _flat_keep_ids_inner(snapshots: List[Snapshot], policy: SlaPolicy) -> Set[uuid.UUID]:
    """FLAT: keep snapshots within retention_days (or tiered hot+cool+archive sum)."""
    if not snapshots:
        return set()
    keep_days = policy.retention_days
    if not keep_days:
        keep_days = (policy.retention_hot_days or 0) + (policy.retention_cool_days or 0)
        if policy.retention_archive_days is not None:
            keep_days += policy.retention_archive_days
        else:
            # unlimited archive → keep everything
            return {s.id for s in snapshots}
    if keep_days <= 0:
        return {s.id for s in snapshots}
    cutoff = datetime.utcnow() - timedelta(days=keep_days)
    kept = {s.id for s in snapshots if (s.started_at or s.created_at or datetime.utcnow()) >= cutoff}
    # Always keep the most recent snapshot as a safety net
    kept |= _latest_ids(snapshots)
    return kept


def _gfs_keep_ids(snapshots: List[Snapshot], policy: SlaPolicy) -> Set[uuid.UUID]:
    return _with_baseline(_gfs_keep_ids_inner(snapshots, policy), snapshots)


def _gfs_keep_ids_inner(snapshots: List[Snapshot], policy: SlaPolicy) -> Set[uuid.UUID]:
    """GFS: retain the best point per calendar day, ISO week, month and year.
    A snapshot can count toward multiple buckets; it's kept if *any* bucket claims it.

    Only data-bearing snapshots compete for the buckets, so a 0-item FAILED
    row or a SKIP_CONCURRENT placeholder can never claim a calendar period and
    displace the real backup taken in that period. A FAILED row that DOES hold
    persisted items competes (it is a real, if lesser, restore point) but
    still loses its bucket to a fully-restorable row from the same period."""
    if not snapshots:
        return set()
    n_daily = policy.gfs_daily_count or 0
    n_weekly = policy.gfs_weekly_count or 0
    n_monthly = policy.gfs_monthly_count or 0
    n_yearly = policy.gfs_yearly_count or 0

    sorted_snaps = sorted(
        _bucket_candidates(snapshots),
        key=_snapshot_order,
        reverse=True,
    )

    def _ts(s: Snapshot) -> datetime:
        return s.started_at or s.created_at or datetime.min

    def _iso_week(s: Snapshot) -> str:
        iso = _ts(s).isocalendar()
        return f"{iso[0]}-W{iso[1]}"

    keep: Set[uuid.UUID] = set()
    # Always keep the most recent
    keep |= _latest_ids(snapshots)

    # Daily: best snapshot per calendar day, cap at n_daily
    keep |= _pick_bucket_winners(sorted_snaps, lambda s: _ts(s).strftime("%Y-%m-%d"), n_daily)
    # Weekly: best snapshot per ISO week
    keep |= _pick_bucket_winners(sorted_snaps, _iso_week, n_weekly)
    # Monthly: best snapshot per calendar month
    keep |= _pick_bucket_winners(sorted_snaps, lambda s: _ts(s).strftime("%Y-%m"), n_monthly)
    # Yearly: best snapshot per year
    keep |= _pick_bucket_winners(sorted_snaps, lambda s: _ts(s).strftime("%Y"), n_yearly)

    return keep


async def _restate_lying_counters(
    session: AsyncSession,
    snapshots: List[Snapshot],
) -> int:
    """Replace zeroed item_count / bytes_total with the truth from
    snapshot_items, for the rows about to be judged by the keep set.

    THE BUG this closes (measured on prod 2026-08-11): item_count and
    bytes_total are written MID-walk by the stream-persist handlers as a
    per-process running total and are only restated from a real COUNT(*) on
    the success path. 25 snapshots read item_count=0 while holding 270,885
    real snapshot_items rows — 9 FAILED ROOM_MAILBOX runs (189,692 rows)
    and 16 COMPLETED USER_CHATS runs (81,193 rows) — none of them
    partitioned and every one with reuse_chain_root_id NULL, so no
    legitimate "this row owns zero items" explanation applies. Those
    counters are the whole basis of _holds_persisted_content, so a lying 0
    made every one of those rows look worthless: it could win no GFS bucket
    (_bucket_candidates), was invisible to the anchor rule
    (_baseline_keep_ids), and FAILED is not in _RESTORABLE_STATUSES — so it
    forfeited its bucket and _delete_snapshots hard-deleted the snapshot
    together with its items. Silent, irreversible data loss driven by a
    counter, not by data.

    Fail-safe direction: this only ever raises a counter (the query is
    scoped to rows whose counters read zero) so it cannot make a row look
    LESS data-bearing than the handler claimed, and it cannot revive a
    0-item placeholder — a SKIP_CONCURRENT row or a genuinely empty mailbox
    has no snapshot_items rows to find, so it stays exactly as worthless as
    before and the placeholder cleanup this module was written for keeps
    working.

    The correction is written back (these are live ORM rows, so the next
    flush persists them), which is also how the 25 rows already in prod get
    healed: the reconciler's settle statements can only fix rows they are
    settling, and all 25 are long since terminal. Restricted to rows that
    are NOT in flight so retention can never race a worker's own counter
    writes.

    PENDING_DELETION rows ARE restated even though they are about to be
    deleted on purpose. It looks like a write for nothing and is not: the
    _delete_snapshots guard refuses to delete a row whose counters read
    empty while snapshot_items exist, so leaving a purge-requested row's
    counters lying would defer that purge on every pass, forever. Restating
    cannot resurrect it either — _holds_recoverable_data rejects
    PENDING_DELETION before it ever consults the counters (see
    test_pending_deletion_row_is_never_resurrected_by_the_keep_set).

    Cost: ONE grouped query per resource, scoped to the suspect ids
    (``snapshot_id = ANY``), served by the snapshot_id-leading btree
    idx_snapshot_items_snapshot_type — verified present in prod
    2026-08-11. Resources with honest counters issue no query at all.

    Returns the number of rows corrected.
    """
    suspects = [
        s for s in snapshots
        if getattr(s, "id", None) is not None
        and not _holds_persisted_content(s)
        and not _is_protected_in_flight(s)
    ]
    if not suspects:
        return 0
    rows = (await session.execute(text("""
        SELECT si.snapshot_id,
               COUNT(*)                          AS n_items,
               COALESCE(SUM(si.content_size), 0) AS n_bytes
          FROM snapshot_items si
         WHERE si.snapshot_id = ANY(CAST(:ids AS UUID[]))
         GROUP BY si.snapshot_id
    """), {"ids": [str(s.id) for s in suspects]})).fetchall()
    truth = {str(r[0]): (_int(r[1]), _int(r[2])) for r in rows}
    corrected = 0
    for s in suspects:
        real = truth.get(str(s.id))
        if not real or real[0] <= 0:
            continue
        s.item_count, s.bytes_total = real
        corrected += 1
        # Loud: every one of these was a snapshot retention was about to
        # judge as holding nothing while it held real recoverable items.
        logger.warning(
            "[retention] snapshot=%s counters lied (item_count=0) while "
            "holding %d snapshot_items / %d bytes — restated before the "
            "keep set was computed",
            s.id, real[0], real[1],
        )
    return corrected


def _dependent_busy_sql(alias: str) -> str:
    """A terminal row can still have live writers. Never rebase it while in use."""
    return f"""({alias}.lease_expires_at > NOW()
        OR {alias}.hc_drain_status = 'PENDING'
        OR EXISTS (SELECT 1 FROM snapshot_partitions active_part
                    WHERE active_part.snapshot_id = {alias}.id
                      AND active_part.status IN ('QUEUED','CLAIMED','IN_PROGRESS'))
        OR NOT ({copy_source_pinned_sql(alias + '.id')}))"""


async def _lock_prune_policy(session: AsyncSession, resource: Resource, policy: SlaPolicy) -> bool:
    """Serialize pruning with hold edits and reassignment until transaction end.

    Read columns directly to bypass the identity map populated at sweep start.
    Skip busy rows so an operator already editing a hold takes precedence.
    """
    current = (await session.execute(
        select(SlaPolicy.legal_hold_enabled, SlaPolicy.legal_hold_until, SlaPolicy.immutability_mode)
        .select_from(Resource)
        .join(SlaPolicy, SlaPolicy.tenant_id == Resource.tenant_id)
        .where(
            Resource.id == resource.id,
            Resource.tenant_id == resource.tenant_id,
            SlaPolicy.id == policy.id,
            SlaPolicy.updated_at == policy.updated_at,
            (Resource.sla_policy_id == SlaPolicy.id)
            | (Resource.sla_policy_id.is_(None) & SlaPolicy.is_default.is_(True)),
        )
        .with_for_update(read=True, skip_locked=True)
    )).one_or_none()
    return current is not None and not _is_on_hold(current)


async def _delete_snapshots(
    session: AsyncSession,
    snap_ids: Set[uuid.UUID],
    *,
    audit_events: Optional[Dict[uuid.UUID, AuditEvent]] = None,
    policy_context: Optional[Tuple[Resource, SlaPolicy]] = None,
) -> int:
    """Delete snapshot rows and their items.

    Blob cleanup is handled by Azure lifecycle policies / SeaweedFS
    GC (applied separately) — we just drop the DB rows here. NOTE that
    on the SeaweedFS/Wasabi backend that is live today neither of those
    actually reaps: see the LATENT note in this module's docstring.

    In-flight guard, re-asserted here: the caller's guard is read-time
    only, and the resource's snapshots were SELECTed potentially many
    seconds earlier (the sweep commits every 100 resources). A worker
    can claim or re-open one of those rows in between — that is the
    2026-07-29 race. So the doomed set is re-qualified inside this
    transaction, FOR UPDATE, against the same predicates
    _is_protected_in_flight applies plus the live-shard check the
    stale-sweeper uses (services/backup-scheduler/main.py). Rows that
    went live are dropped from the batch and logged; retention will
    revisit them on the next daily pass.

    Reuse-chain safety: if any snapshot in ``snap_ids`` is the chain
    root for live descendants, we must FIRST rehydrate the rows into
    the next surviving descendant; otherwise the descendant snapshots
    would resolve to a dead pointer and lose their inventory. The
    rehydration step is atomic with the delete via the surrounding
    session transaction.

    Returns the count of Snapshot rows actually deleted.
    """
    if not snap_ids:
        return 0
    if policy_context and not await _lock_prune_policy(session, *policy_context):
        logger.info("[retention] deferred pruning due to held, busy or changed policy")
        return 0
    rows = (await session.execute(text(f"""
        SELECT id
          FROM snapshots
         WHERE id = ANY(CAST(:ids AS UUID[]))
           AND {copy_source_pinned_sql('snapshots.id')}
           AND status::text = ANY(CAST(:terminal AS TEXT[]))
           AND (lease_expires_at IS NULL OR lease_expires_at <= NOW())
           AND COALESCE(hc_drain_status, 'NOT_APPLICABLE') <> 'PENDING'
           AND NOT EXISTS (
                 SELECT 1
                   FROM snapshot_partitions sp
                  WHERE sp.snapshot_id = snapshots.id
                    AND sp.status IN ('QUEUED', 'CLAIMED', 'IN_PROGRESS')
               )
           -- Counter-lie backstop (2026-08-11). The keep set decides
           -- "this row holds nothing" from item_count / bytes_total alone
           -- (_holds_persisted_content), and prod proved those counters
           -- lie: 25 snapshots read item_count=0 while holding 270,885
           -- real snapshot_items rows. enforce_retention_for_tenant now
           -- restates them before computing the keep set
           -- (_restate_lying_counters), and this is the assertion that
           -- makes "deleted real data because a counter lied" impossible
           -- rather than merely unlikely — it re-checks the claim against
           -- the actual rows, inside the delete transaction, for any
           -- caller (present or future) that reaches this function.
           --
           -- The predicate mirrors _holds_persisted_content exactly: only
           -- a row that showed NO counter evidence of content is
           -- second-guessed, so a row legitimately aging out with honest
           -- counters is unaffected and the 0-item placeholder cleanup
           -- (nothing in snapshot_items to find) still deletes. Cost is
           -- one index probe per doomed id on the snapshot_id-leading
           -- btree, and only for ids whose counters read zero.
           AND NOT (
                 COALESCE(snapshots.item_count, 0) = 0
                 AND COALESCE(snapshots.bytes_total, 0) = 0
                 AND EXISTS (
                       SELECT 1
                         FROM snapshot_items si
                        WHERE si.snapshot_id = snapshots.id
                     )
               )
           -- A pointer or overlay still being written depends on this row: its
           -- heir cannot be chosen yet (docs/mail-overlay-snapshots.md).
           AND NOT EXISTS (
                 SELECT 1 FROM snapshots d
                  WHERE (d.overlay_base_id = snapshots.id OR d.reuse_chain_root_id = snapshots.id)
                    AND d.id <> snapshots.id
                    AND (d.status::text <> ALL(CAST(:terminal AS TEXT[]))
                         OR {_dependent_busy_sql("d")})
               )
         ORDER BY (overlay_base_id IS NULL), id
         FOR UPDATE
    """), {
        "ids": [str(x) for x in snap_ids],
        "terminal": sorted(_TERMINAL_STATUSES),
    })).fetchall()
    ids = [r[0] for r in rows]
    deferred = len(snap_ids) - len(ids)
    if deferred:
        # Loud: this is a real observed race, not routine noise.
        logger.warning(
            "[retention] delete-time guard deferred %d of %d snapshot(s) — "
            "no longer deletable (claimed/leased/HC-draining/live shards, "
            "counters that read empty while snapshot_items exist, or "
            "already gone) since the keep-set read; re-evaluated next pass",
            deferred, len(snap_ids),
        )
    if not ids:
        return 0
    doomed = set(ids)
    folds = {}
    # Use the same exclusion set throughout. A deferred candidate must
    # never become the next fold destination just because its UUID sorted first.
    candidates = frozenset(ids)
    for sid in ids:
        target = await _sparse_fold_target(session, sid, candidates)
        if target is False:
            doomed.discard(sid)
        elif target is not None:
            folds[sid] = target
    if len(doomed) < len(ids):
        logger.warning("[retention] kept %d sparse snapshot(s): no later kept restore point to fold them into",
                       len(ids) - len(doomed))
        ids = [i for i in ids if i in doomed]
        if not ids:
            return 0
    # Per-id rehydration sweep BEFORE the bulk delete. Most ids will
    # have no descendants (the common case is full snapshots aging
    # out), so the EXISTS probe short-circuits cheaply. Overlays come
    # first (ORDER BY above): a doomed overlay's pointer heir becomes an
    # overlay of the same base, which that base's own pass must then see.
    # So must it see an overlay that stays because no pointer may take its rows.
    shown = {row[0] for row in (await session.execute(text(
        "SELECT DISTINCT reuse_chain_root_id FROM snapshots WHERE reuse_chain_root_id = ANY(CAST(:ids AS uuid[])) "
        "AND id <> ALL(CAST(:ids AS uuid[]))"), {"ids": [str(i) for i in ids]})).fetchall()}
    for sid in ids:
        heir = await _rehydrate_reuse_heir(session, sid, doomed_ids=doomed)
        if heir is None and sid in shown:
            # A PARTIAL pointer never takes over, except one whose Recoverable Items only are open (it carries the mark for
            # older builds): an older build would measure its next run by it. One set of rows is held either way. This one goes
            # when the last backup that shows it does, or when the first that is left may take over.
            logger.warning("[retention] snapshot=%s kept beyond its window: backups that are kept show its rows and "
                           "none may take them over", sid)
            doomed.discard(sid)
            folds.pop(sid, None)
            continue
        await _rehydrate_overlay_dependents(session, sid, pointer_heir=heir, doomed_ids=doomed)
    stayed = len(doomed) < len(ids)
    ids = [i for i in ids if i in doomed]
    if not ids:
        return 0
    # After the heirs took their copies: the doomed sparse rows still current move to the next kept point, which may now
    # be one that stayed for the pointers at it.
    if stayed:
        folds = {sid: await _sparse_fold_target(session, sid, doomed) for sid in folds}
        if False in folds.values():
            raise RuntimeError("no kept restore point for sparse rows that had one")
        folds = {sid: target for sid, target in folds.items() if target}
    for sid, (keeper, types, _, becomes_full) in sorted(folds.items(), key=lambda fold: fold[1][2], reverse=True):
        await _fold_sparse_rows(session, sid, keeper, types, becomes_full)
    # Both deletes are scoped to the SAME re-qualified set: deleting the
    # items of a row we then decline to delete would leave a surviving
    # snapshot with no inventory — worse than either outcome.
    await session.execute(delete(SnapshotItem).where(SnapshotItem.snapshot_id.in_(ids)))
    result = await session.execute(delete(Snapshot).where(Snapshot.id.in_(ids)))
    if audit_events is not None and result.rowcount != len(ids):
        raise RuntimeError("Retention delete count differs from the locked snapshot set")
    # Only rows that passed the locked guard were actually deleted. Recording
    # the original candidate set would falsely audit leased/deferred snapshots.
    for sid in ids:
        if audit_events and sid in audit_events:
            session.add(audit_events[sid])
    return result.rowcount or 0


# How a backup stores each item type. Recovery and restore read a restore point as the union of every earlier backup of the
# resource, the newest row of each (type, id) winning, unless the backup has a complete inventory of its own.
#
# SPARSE: a run stores only what is new or changed, behind a cursor, and never reads the rest again. A deleted backup hands
# these on to the next kept one, or they are gone for good.
SPARSE_ITEM_TYPES = (
    "FILE", "ONEDRIVE_FILE", "FILE_VERSION",                                            # drive delta
    "CALENDAR_EVENT", "EVENT_ATTACHMENT", "USER_CONTACT", "CONTACT",                    # calendar and contacts delta
    "GROUP_MAILBOX_THREAD", "GROUP_MAILBOX_POST", "GROUP_MAILBOX_ATTACHMENT",           # group_mailbox_watermark
    "TEAMS_MESSAGE", "TEAMS_MESSAGE_REPLY",                                             # channel_modified_since
    # Pictures of channel messages too, and what the older chat writer stored. A chat of the catalogue (chat_inventory_format)
    # has its whole inventory in each backup: it hands nothing on and is given nothing.
    "TEAMS_CHAT_MESSAGE", "CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT",
    # Changes since the last FULL backup of the workspace, which a kept one takes the place of (_fold_sparse_rows).
    "POWER_BI_WORKSPACE", "POWER_BI_PERMISSIONS", "POWER_BI_REPORT", "POWER_BI_PAGINATED_REPORT", "POWER_BI_DASHBOARD",
    "POWER_BI_TILE", "POWER_BI_SEMANTIC_MODEL", "POWER_BI_DATASOURCE", "POWER_BI_REFRESH_SCHEDULE", "POWER_BI_DATAFLOW",
    "POWER_BI_LINEAGE",
)
# Whole in every backup, but written as the difference to a base or as a pointer: _rehydrate_* hand these on.
OVERLAY_ITEM_TYPES = (
    "EMAIL", "EMAIL_ATTACHMENT", "ARCHIVE_ITEM", "ARCHIVE_ATTACHMENT",
    "SHAREPOINT_LIST", "SHAREPOINT_LIST_ITEM", "SHAREPOINT_FILE", "SHAREPOINT_FOLDER",
)
# Read whole by every run. A row only the deleted backup has is gone at Microsoft and must not come back.
WHOLE_ITEM_TYPES = (
    "USER_PROFILE", "USER_MANAGER", "USER_DIRECT_REPORT", "USER_GROUP_MEMBERSHIP", "GROUP_PROFILE", "GROUP_MEMBER",
    "GROUP_OWNER", "APP_REGISTRATION", "SERVICE_PRINCIPAL", "DEVICE", "TEAMS_CHANNEL_INFO",
    "ENTRA_DIR_USER", "ENTRA_DIR_GROUP", "ENTRA_DIR_ROLE", "ENTRA_DIR_SECURITY", "ENTRA_DIR_AUDIT",
    "ENTRA_DIR_APPLICATION", "ENTRA_DIR_INTUNE", "ENTRA_DIR_ADMIN_UNIT", "CONDITIONAL_ACCESS_POLICY",
    "BITLOCKER_RECOVERY_KEY",
    "PLANNER_PLAN", "PLANNER_BUCKET", "PLANNER_TASK", "PLANNER_TASK_DETAILS",
    "TODO_LIST", "TODO_TASK", "TODO_TASK_CHECKLIST", "TODO_TASK_LINKED",
    "ONENOTE_NOTEBOOK", "ONENOTE_SECTION", "ONENOTE_PAGE", "ONENOTE_PAGE_CONTENT", "ONENOTE_RESOURCE",
    "POWER_APP_DEFINITION", "POWER_APP_PACKAGE", "POWER_FLOW_DEFINITION", "POWER_FLOW_CONNECTIONS", "POWER_FLOW_PACKAGE",
    "POWER_DLP_POLICY", "COPILOT", "RESOURCE_GROUP", "DYNAMIC_GROUP",
    "AZURE_VM_CONFIG", "AZURE_VM_DISK", "AZURE_VM_VOLUME", "AZURE_VM_NIC", "AZURE_VM_PUBLIC_IP",
    "AZURE_DB_CONFIG", "AZURE_DB_DATABASE", "AZURE_DB_SCHEMA_FILE", "AZURE_DB_TABLE",
)
# A type in none of the three is handed on: an item too many can be seen, a lost one cannot be read again.
_NOT_HANDED_ON = frozenset(OVERLAY_ITEM_TYPES + WHOLE_ITEM_TYPES)
# Statuses the union leaves out (_resolve_sibling_snapshot_ids).
_NOT_IN_UNION = ("FAILED", "PENDING_DELETION")


async def _sparse_fold_target(session: AsyncSession, sid, doomed: Set[uuid.UUID]):
    """Where a doomed snapshot's sparse rows must go: ``(keeper, types, created_at, becomes_full)``, None when no kept
    restore point reads any of its rows, or False when they have no place yet (the snapshot must then be kept).

    keeper = the next surviving snapshot of the resource in the union. ``becomes_full``: the doomed one is the FULL
    backup the later ones of a Power BI workspace count from."""
    from shared.snapshot_reuse import resource_item_types
    types = sorted(await resource_item_types(session, [sid]) - _NOT_HANDED_ON)
    row = types and (await session.execute(text(
        "SELECT d.resource_id, d.created_at, d.type::text AS type FROM snapshots d WHERE d.id = CAST(:d AS uuid) "
        "AND d.status::text <> ALL(CAST(:out AS text[])) AND d.extra_data->>'chat_inventory_format' IS DISTINCT FROM '1'"),
        {"d": str(sid), "out": list(_NOT_IN_UNION)})).first()
    if not row:
        return None
    later = {"r": row.resource_id, "t": row.created_at, "doomed": [str(x) for x in doomed], "out": list(_NOT_IN_UNION)}
    keepers = (await session.execute(text(
        "SELECT DISTINCT ON (catalogue) * FROM ("
        f"SELECT id, created_at, status::text AS status, {_dependent_busy_sql('k')} AS busy, "
        "COALESCE(extra_data->>'chat_inventory_format' = '1', false) AS catalogue "
        "FROM snapshots k WHERE resource_id = :r AND created_at > :t "
        "AND id <> ALL(CAST(:doomed AS uuid[])) AND status::text <> ALL(CAST(:out AS text[]))) k "
        "ORDER BY catalogue, created_at, id"), later)).all()
    if keepers and keepers[0].catalogue:
        return None     # only backups with an inventory of their own come after it
    if not keepers or keepers[0].busy or keepers[0].status not in ("COMPLETED", "PARTIAL"):
        return False
    keeper, becomes_full = keepers[0], False
    if any(t.startswith("POWER_BI_") for t in types):
        full, running = (await session.execute(text(
            "SELECT COALESCE(bool_or(type::text = 'FULL' AND created_at <= :k AND status::text IN ('COMPLETED', 'PARTIAL')), false), "
            "COALESCE(bool_or(status::text <> ALL(CAST(:terminal AS text[]))), false) "
            "FROM snapshots WHERE resource_id = :r AND created_at > :t"),
            {"r": row.resource_id, "t": row.created_at, "k": keeper.created_at, "terminal": sorted(_TERMINAL_STATUSES)})).one()
        if full:
            return None     # the keeper is one, or counts from one: neither reads what was before
        becomes_full = row.type == SnapshotType.FULL.value
        if becomes_full and running:
            return False    # that run names its FULL backup when it ends
    return keeper.id, types, row.created_at, becomes_full


async def _fold_sparse_rows(session: AsyncSession, sid, keeper, types, becomes_full=False) -> None:
    """Move every row of ``sid`` of these ``types`` into ``keeper``, but for those it has a newer version or a deletion of.
    Newest doomed snapshot first, so ``keeper`` holds what those in between had. Moving keeps the row, its capture time
    and its blob reference, so the keeper reads exactly as before and blob GC still sees the path referenced. Tombstones
    move too: a later deletion stays deleted. One statement, one probe of the unique key per row (ids as subselects,
    see shared/mail_overlay.py _OWNED)."""
    moved, size = (await session.execute(text("""
        WITH moved AS (
            UPDATE snapshot_items si SET snapshot_id = (SELECT CAST(:k AS uuid))
             WHERE si.snapshot_id = (SELECT CAST(:d AS uuid)) AND si.item_type = ANY(CAST(:types AS text[]))
               AND NOT EXISTS (SELECT 1 FROM snapshot_items l WHERE l.snapshot_id = (SELECT CAST(:k AS uuid))
                               AND l.external_id = si.external_id AND l.item_type = si.item_type OFFSET 0)
            RETURNING si.content_size)
        SELECT count(*), COALESCE(sum(content_size), 0) FROM moved
    """), {"d": str(sid), "k": str(keeper), "types": types})).one()
    if moved:
        await session.execute(text(
            "UPDATE snapshots SET item_count = COALESCE(item_count, 0) + :n, "
            "bytes_total = COALESCE(bytes_total, 0) + :b WHERE id = CAST(:k AS uuid)"),
            {"n": moved, "b": int(size), "k": str(keeper)})
    if becomes_full:    # the keeper has everything the deleted FULL backup had: the later ones count from it now
        await session.execute(text(
            "UPDATE snapshots SET type = CASE WHEN id = CAST(:k AS uuid) THEN 'FULL' ELSE type END, "
            "extra_data = (COALESCE(extra_data::jsonb, '{}') || jsonb_build_object('base_full_snapshot_id', CAST(:k AS text)))::json "
            "WHERE resource_id = (SELECT resource_id FROM snapshots WHERE id = CAST(:k AS uuid)) "
            "AND (id = CAST(:k AS uuid) OR extra_data->>'base_full_snapshot_id' = :d) AND id <> CAST(:d AS uuid)"),
            {"k": str(keeper), "d": str(sid)})
    logger.info("[retention] folded %d sparse row(s) of doomed snapshot=%s into kept snapshot=%s",
                moved, sid, keeper)


async def _rehydrate_reuse_heir(
    session: AsyncSession,
    doomed_id: uuid.UUID,
    *,
    doomed_ids: Set[uuid.UUID],
) -> Optional[uuid.UUID]:
    """If ``doomed_id`` is the chain root for any descendant that is
    NOT itself doomed, transfer its ``snapshot_items`` rows into the
    earliest surviving descendant ("heir"), repoint every other
    descendant at the heir, and promote the heir to a full snapshot.

    Idempotent and safe under retry: ON CONFLICT DO NOTHING on the
    item copy, and the UPDATE-WHERE-still-points-here pattern means a
    re-run after a partial failure converges.

    The promotion restates the heir's item_count / bytes_total from the
    inventory it just inherited, so the keep set recognises it as
    data-bearing on the next pass (step 3).

    The heir MUST be COMPLETED: step 4 repoints descendants'
    ``reuse_of_snapshot_id`` at it, and validate_snapshot_reuse_target()
    (shared/database.py) rejects a parent that is not COMPLETED, unless the
    descendant says so (step 4), or not older than its child. PARTIAL for an
    archive's Recoverable Items only counts as COMPLETED here: its own
    inventory is whole. When the first surviving descendant is neither this
    returns None: _delete_snapshots then keeps the doomed row, and any other
    caller's DELETE is refused by the reuse self-FK's ON DELETE RESTRICT —
    loud, and the data stays put.

    Returns the heir's id (when rehydration happened) or None
    (doomed_id had no surviving descendants).
    """
    # 1. Lock the heir candidate set. Use FOR UPDATE so a concurrent
    # backup-worker that's mid-settle and trying to point at this
    # chain blocks until we commit; on commit, its validation trigger
    # will see the new state (doomed row gone OR chain re-rooted) and
    # either succeed or fail loudly. Either way no corruption.
    heir_row = (await session.execute(text("""
        SELECT id
          FROM snapshots
         WHERE NOT EXISTS (SELECT 1 FROM snapshots older  -- it could not point at a younger heir
                            WHERE older.reuse_chain_root_id = CAST(:did AS UUID) AND older.id <> snapshots.id
                              AND older.id <> ALL(CAST(:doomed AS UUID[]))
                              AND COALESCE(older.started_at, older.created_at)
                                  <= COALESCE(snapshots.started_at, snapshots.created_at))
           AND reuse_chain_root_id = CAST(:did AS UUID)
           AND id != CAST(:did AS UUID)
           AND id <> ALL(CAST(:doomed AS UUID[]))
           AND (status::text = 'COMPLETED' OR status::text = 'PARTIAL' AND extra_data->>'archive_recoverable_open' = 'true')
         ORDER BY COALESCE(started_at, created_at) ASC
         LIMIT 1
         FOR UPDATE
    """), {
        "did": str(doomed_id),
        "doomed": [str(x) for x in doomed_ids],
    })).first()
    if heir_row is None:
        return None
    heir_id = heir_row.id

    # 2. Copy the doomed row's snapshot_items into the heir. ON
    # CONFLICT keeps the copy idempotent under retry: a partial
    # earlier run that wrote some rows + crashed leaves the heir's
    # already-copied rows alone on the next attempt.
    await session.execute(text("""
        INSERT INTO snapshot_items
            (id, snapshot_id, tenant_id, external_id, parent_external_id,
             item_type, name, folder_path, content_hash, content_checksum,
             content_size, blob_path, encryption_key_id, backup_version,
             metadata, is_deleted, indexed_at, backend_id, chat_version_id, created_at)
        SELECT gen_random_uuid(),
               CAST(:heir AS UUID),
               tenant_id, external_id, parent_external_id,
               item_type, name, folder_path, content_hash, content_checksum,
               content_size, blob_path, encryption_key_id, backup_version,
               -- capture time kept: Recovery's sibling union is newest-wins on
               -- si.created_at, and a NOW() copy would shadow later versions
               metadata, is_deleted, indexed_at, backend_id, chat_version_id, created_at
          FROM snapshot_items
         WHERE snapshot_id = CAST(:did AS UUID)
        ON CONFLICT DO NOTHING
    """), {"heir": str(heir_id), "did": str(doomed_id)})

    # Catalogue rows are exact immutable links; transfer their inventories too.
    await session.execute(text("""
        INSERT INTO snapshot_chat_inventories
            (snapshot_id, chat_id, tenant_id, inventory_id, capture_attempt_id,
             coverage_status, started_at, finished_at, failure_reason, uploaded_bytes)
        SELECT CAST(:heir AS UUID), chat_id, tenant_id, inventory_id, capture_attempt_id,
               coverage_status, started_at, finished_at, failure_reason, 0
          FROM snapshot_chat_inventories WHERE snapshot_id = CAST(:did AS UUID)
        ON CONFLICT DO NOTHING
    """), {"heir": str(heir_id), "did": str(doomed_id)})
    await session.execute(text("""
        UPDATE snapshots AS heir
           SET extra_data = (COALESCE(heir.extra_data::jsonb, '{}'::jsonb)
                             || '{"chat_inventory_format": 1}'::jsonb)::json
          FROM snapshots AS source
         WHERE heir.id = CAST(:heir AS UUID) AND source.id = CAST(:did AS UUID)
           AND source.extra_data::jsonb ->> 'chat_inventory_format' = '1'
    """), {"heir": str(heir_id), "did": str(doomed_id)})

    # 3. Promote the heir to a full snapshot FIRST — BEFORE repointing the
    # siblings. The reuse-validation trigger (BEFORE UPDATE, FOR EACH ROW —
    # immediate, NOT deferred) requires a row's reuse_chain_root_id to point at a
    # FULL snapshot (reuse_of_snapshot_id IS NULL). If we repointed the siblings
    # at the heir while the heir were still a reuse row, that trigger would abort
    # the whole retention transaction — a latent bug that only bites when a doomed
    # chain-root has >=2 surviving descendants (with 0-1 the repoint below matches
    # no rows). Promoting the heir to a full first makes it a valid chain root.
    # Setting both reuse columns to NULL is always allowed by the trigger.
    #
    # P4b (deltaLink handoff): also carry the doomed row's incremental cursor
    # forward to the heir when the heir has none. The delta-token resolver's DB
    # fallback (services/delta-token/main.py) reads the newest snapshot's
    # ``delta_token``; if retention deletes the row holding the active cursor
    # without this, the next incremental would fall back to a staler cursor or
    # re-baseline. COALESCE only fills a gap — a heir with its own (newer) cursor
    # keeps it. The doomed row (``:did``) still exists here (delete happens after
    # this rehydration), so the correlated FROM can read it.
    await session.execute(text("""
        UPDATE snapshots AS h
           SET reuse_of_snapshot_id = NULL,
               reuse_chain_root_id  = NULL,
               item_count = (SELECT COUNT(*)
                               FROM snapshot_items
                              WHERE snapshot_id = CAST(:heir AS UUID)),
               bytes_total = (SELECT COALESCE(SUM(content_size), 0)
                                FROM snapshot_items
                               WHERE snapshot_id = CAST(:heir AS UUID)),
               delta_token = COALESCE(h.delta_token, d.delta_token),
               delta_tokens_json = CASE
                     WHEN COALESCE(h.delta_tokens_json::jsonb, '{}'::jsonb) = '{}'::jsonb
                         THEN d.delta_tokens_json ELSE h.delta_tokens_json END,
               extra_data = COALESCE(h.extra_data::jsonb, '{}'::jsonb)
                          || jsonb_build_object(
                                'reuse_rehydrated_from', CAST(:did AS TEXT),
                                'reuse_rehydrated_at',   to_char(NOW() AT TIME ZONE 'UTC',
                                                                'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
                             )
          FROM snapshots AS d
         WHERE h.id = CAST(:heir AS UUID) AND d.id = CAST(:did AS UUID)
    """), {"did": str(doomed_id), "heir": str(heir_id)})
    # The COUNT(*) above counts every row; a chat catalogue heir counts primary items only.
    await _restate_counts(session, heir_id)

    # 4. Now repoint every OTHER still-live descendant at the (now-full) heir.
    # A descendant that pointed reuse_of_snapshot_id straight at the doomed row
    # gets pointed at the heir; every descendant's reuse_chain_root_id moves to
    # the heir. The heir is excluded (it was promoted in step 3). The heir is now
    # a full snapshot, so the chain-root validation passes. Those deleted with the
    # doomed row stay as they are: they are older than the heir, which the trigger refuses.
    await session.execute(text("""
        UPDATE snapshots
           SET reuse_of_snapshot_id = CASE
                   WHEN reuse_of_snapshot_id = CAST(:did AS UUID) THEN CAST(:heir AS UUID)
                   ELSE reuse_of_snapshot_id
               END,
               reuse_chain_root_id = CAST(:heir AS UUID),
               -- validate_snapshot_reuse_target() lets a pointer at a PARTIAL snapshot pass only with this marker
               extra_data = CASE WHEN (SELECT h.status::text FROM snapshots h WHERE h.id = CAST(:heir AS UUID)) = 'PARTIAL'
                   THEN (COALESCE(extra_data::jsonb, '{}'::jsonb) || jsonb_build_object('archive_reused_partial_prior', CAST(:heir AS TEXT)))::json
                   ELSE extra_data END
         WHERE reuse_chain_root_id = CAST(:did AS UUID)
           AND id != CAST(:heir AS UUID)
           AND id <> ALL(CAST(:doomed AS UUID[]))
    """), {"did": str(doomed_id), "heir": str(heir_id), "doomed": [str(x) for x in doomed_ids]})

    logger.info(
        "[retention] rehydrated reuse heir snapshot=%s ← from doomed=%s",
        heir_id, doomed_id,
    )
    return heir_id


# Columns that make a snapshot_items row the same captured item (id, snapshot_id, created_at aside).
_PAYLOAD = ("item_type, external_id, parent_external_id, name, folder_path, content_hash, content_checksum, "
            "content_size, blob_path, encryption_key_id, backup_version, metadata, is_deleted, indexed_at, "
            "backend_id, chat_version_id, tenant_id")


def _payload_row(alias):
    return "ROW(" + ", ".join(f"{alias}.{c}::text" if c == "metadata" else f"{alias}.{c}"
                              for c in _PAYLOAD.split(", ")) + ")"


async def _inventory_fingerprint(session: AsyncSession, snapshot_id) -> tuple:
    """(rows, digest) of a snapshot's inventory: equal before and after any heir surgery, or the
    retention transaction aborts and nothing is deleted."""
    row = (await session.execute(text(
        f"SELECT count(*), md5(string_agg(md5({_payload_row('e')}::text), ',' ORDER BY e.item_type, e.external_id)) "
        "FROM snapshot_items_effective(CAST(:s AS uuid)) e"), {"s": str(snapshot_id)})).one()
    return int(row[0]), row[1]


async def _assert_inventory_kept(session, snapshot_id, before, what):
    after = await _inventory_fingerprint(session, snapshot_id)
    if after != before:
        raise RuntimeError(f"retention {what} changed snapshot {snapshot_id}'s inventory "
                           f"({before[0]} -> {after[0]} rows); nothing deleted")


async def _copy_base_rows(session, overlay_id, base_id, *, differing_from=None):
    """Make the overlay own the base rows of its inventory (all of them, or only those whose payload
    differs in / is missing from ``differing_from``), keeping their capture time."""
    cols = _PAYLOAD
    keep = "" if differing_from is None else (
        "AND NOT EXISTS (SELECT 1 FROM snapshot_items h WHERE h.snapshot_id = CAST(:h AS uuid) "
        f"AND h.item_type = e.item_type AND h.external_id = e.external_id AND {_payload_row('h')} "
        f"IS NOT DISTINCT FROM {_payload_row('e')})")
    await session.execute(text(
        f"INSERT INTO snapshot_items (id, snapshot_id, {cols}, created_at) "
        f"SELECT gen_random_uuid(), CAST(:o AS uuid), {', '.join('e.' + c for c in cols.split(', '))}, e.created_at "
        f"FROM snapshot_items_effective(CAST(:o AS uuid)) e WHERE e.snapshot_id = CAST(:b AS uuid) {keep} "
        "ON CONFLICT DO NOTHING"),
        {"o": str(overlay_id), "b": str(base_id), "h": str(differing_from) if differing_from else None})


async def _rebase_overlay(session, overlay_id, old_base, new_base):
    """Point an overlay at another full snapshot without changing what it holds: own every base row
    the new base lacks or holds differently, hide every new-base row the overlay did not show."""
    before = await _inventory_fingerprint(session, overlay_id)
    await _copy_base_rows(session, overlay_id, old_base, differing_from=new_base)
    await session.execute(text(
        "INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id) "
        "SELECT CAST(:o AS uuid), h.item_type, h.external_id FROM snapshot_items h "
        "WHERE h.snapshot_id = CAST(:h AS uuid) AND h.item_type IN ('EMAIL', 'EMAIL_ATTACHMENT', "
        "'ARCHIVE_ITEM', 'ARCHIVE_ATTACHMENT', 'TEAMS_CHAT_MESSAGE', 'CHAT_ATTACHMENT', 'CHAT_HOSTED_CONTENT', "
        "'SHAREPOINT_LIST', 'SHAREPOINT_FILE', 'SHAREPOINT_FOLDER', 'SHAREPOINT_LIST_ITEM') "
        "AND NOT EXISTS (SELECT 1 FROM snapshot_items_effective(CAST(:o AS uuid)) e "
        "                 WHERE e.item_type = h.item_type AND e.external_id = h.external_id) "
        "ON CONFLICT DO NOTHING"), {"o": str(overlay_id), "h": str(new_base)})
    await session.execute(text("UPDATE snapshots SET overlay_base_id = CAST(:h AS uuid) WHERE id = CAST(:o AS uuid)"),
                          {"o": str(overlay_id), "h": str(new_base)})
    await _assert_inventory_kept(session, overlay_id, before, "rebase")


async def _restate_counts(session, snapshot_id):
    # Chat catalogue snapshots count primary items only (chat_catalogue_entry.catalogue_snapshot_result).
    await session.execute(text(
        "UPDATE snapshots s SET (item_count, bytes_total) = ("
        "  SELECT count(*) FILTER (WHERE s.extra_data::jsonb ->> 'chat_inventory_format' IS DISTINCT FROM '1'"
        "                          OR e.item_type NOT IN ('CHAT_ATTACHMENT', 'CHAT_HOSTED_CONTENT')),"
        "         COALESCE(sum(e.content_size), 0)"
        "    FROM snapshot_items_effective(s.id) e) WHERE s.id = CAST(:s AS uuid)"),
        {"s": str(snapshot_id)})


async def _rehydrate_overlay_dependents(
    session: AsyncSession,
    doomed_id: uuid.UUID,
    *,
    pointer_heir: Optional[uuid.UUID],
    doomed_ids: Set[uuid.UUID],
) -> None:
    """Overlay half of the heir sequence (docs/mail-overlay-snapshots.md), after
    _rehydrate_reuse_heir handled pointers:

    * doomed overlay whose pointer heir took its own rows: the heir also takes its removals and
      its base, becoming an overlay with the same inventory;
    * doomed full snapshot with a pointer heir (identical rows): its overlays rebase onto the heir;
    * doomed full snapshot with surviving overlays only: the earliest is materialised into a full
      snapshot and the others rebase onto it.

    Every step is verified against the inventory fingerprint taken before it."""
    doomed = (await session.execute(text(
        "SELECT overlay_base_id FROM snapshots WHERE id = CAST(:d AS uuid)"), {"d": str(doomed_id)})).first()
    if doomed is None:
        return
    if doomed.overlay_base_id is not None:
        if pointer_heir is not None:
            before = await _inventory_fingerprint(session, doomed_id)
            await session.execute(text(
                "INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id) "
                "SELECT CAST(:h AS uuid), item_type, external_id FROM snapshot_overlay_removals "
                "WHERE snapshot_id = CAST(:d AS uuid) ON CONFLICT DO NOTHING"), {"h": str(pointer_heir), "d": str(doomed_id)})
            await session.execute(text(
                "UPDATE snapshots SET overlay_base_id = CAST(:b AS uuid) WHERE id = CAST(:h AS uuid)"),
                {"h": str(pointer_heir), "b": str(doomed.overlay_base_id)})
            await _assert_inventory_kept(session, pointer_heir, before, "overlay hand-over")
            await _restate_counts(session, pointer_heir)
        return
    survivors = [r.id for r in (await session.execute(text(
        "SELECT id FROM snapshots WHERE overlay_base_id = CAST(:d AS uuid) AND id <> ALL(CAST(:doomed AS uuid[])) "
        "ORDER BY COALESCE(started_at, created_at), id FOR UPDATE"),
        {"d": str(doomed_id), "doomed": [str(x) for x in doomed_ids]})).all()]
    if not survivors:
        return
    heir = pointer_heir
    if heir is None:
        heir, survivors = survivors[0], survivors[1:]
        before = await _inventory_fingerprint(session, heir)
        await _copy_base_rows(session, heir, doomed_id)
        await session.execute(text("DELETE FROM snapshot_overlay_removals WHERE snapshot_id = CAST(:h AS uuid)"),
                              {"h": str(heir)})
        await session.execute(text(
            "UPDATE snapshots SET overlay_base_id = NULL, extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) "
            "|| jsonb_build_object('overlay_materialised_from', CAST(:d AS text)))::json WHERE id = CAST(:h AS uuid)"),
            {"h": str(heir), "d": str(doomed_id)})
        await _assert_inventory_kept(session, heir, before, "overlay materialisation")
        await _restate_counts(session, heir)
    for overlay in survivors:
        await _rebase_overlay(session, overlay, doomed_id, heir)
    logger.info("[retention] overlay heir snapshot=%s for doomed base=%s, %d overlay(s) rebased",
                heir, doomed_id, len(survivors))


# Resources loaded per keyset page in enforce_retention_for_tenant — the
# same bound the old yield_per=500 server-side cursor gave. Read at call
# time (not bound as a default) so a test can shrink it.
RESOURCE_PAGE_SIZE = 500


async def _iter_tenant_resources(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    page_size: Optional[int] = None,
):
    """Yield every Resource of ``tenant_id`` in primary-key order, one
    keyset page at a time, with NO server-side cursor.

    THE BUG this closes (prod, every daily run): the sweep streamed
    ``select(Resource)`` through ``session.stream(...yield_per=500)`` and
    committed every COMMIT_EVERY resources inside that loop. The pooler
    runs in transaction mode, so the COMMIT ended the transaction that
    owned the asyncpg cursor's portal and the very next fetch raised
    ``portal "__asyncpg_portal_..." does not exist``. The tenant was
    recorded as ``{"error": ...}``, the run ended with errors=1, and
    nothing was ever deleted.

    Each page here is a self-contained statement — ``SELECT id FROM
    resources WHERE tenant_id = :t AND id > :last ORDER BY id LIMIT :n``
    (a resources_pkey index scan, verified by EXPLAIN on prod 2026-10-14)
    followed by one SELECT of that page's rows — so nothing spans a
    commit and peak memory stays at one page of rows, the bound yield_per
    gave. Rows loaded before a commit stay usable after it because
    async_session_factory sets expire_on_commit=False.
    """
    size = page_size or RESOURCE_PAGE_SIZE
    last_id = None
    while True:
        stmt = select(Resource.id).where(Resource.tenant_id == tenant_id)
        if last_id is not None:
            stmt = stmt.where(Resource.id > last_id)
        ids = (await session.execute(
            stmt.order_by(Resource.id).limit(size)
        )).scalars().all()
        if not ids:
            return
        rows = (await session.execute(
            select(Resource).where(Resource.id.in_(ids)).order_by(Resource.id)
        )).scalars().all()
        for res in rows:
            session.expunge(res)    # a rollback would expire those still to come
        for res in rows:
            yield res
        if len(ids) < size:
            return
        last_id = ids[-1]


async def enforce_retention_for_tenant(
    session: AsyncSession, tenant_id: uuid.UUID, *, run: Optional[_ScheduledRun] = None,
) -> Dict[str, int]:
    """Walk all resources for a tenant, apply each resource's SLA policy,
    delete snapshots outside retention. Returns per-mode stats.

    Paged: a 5,000-user M365 tenant has 25,000 resources (5 workloads
    each) and tens of millions of snapshots. Loading the full resource set
    into memory used to balloon Python heap to multi-GB on every cron run
    and stalled the scheduler. Keyset paging over resource ids
    (_iter_tenant_resources) + periodic commit keeps peak memory bounded
    to one page of resources plus one resource's snapshots at a time.
    """
    stats = {"checked_resources": 0, "held": 0, "deleted_snapshots": 0, "kept_snapshots": 0}
    delete_enabled = settings.RETENTION_DELETE_ENABLED

    # Preload all policies for the tenant once — there are O(10) policies
    # per tenant even at scale, so this is cheap and avoids re-querying
    # for every resource.
    pol_rows = (await session.execute(
        select(SlaPolicy).where(SlaPolicy.tenant_id == tenant_id)
    )).scalars().all()
    for p in pol_rows:
        session.expunge(p)      # a rollback for one resource would expire them for the others
    policies_by_id = {p.id: p for p in pol_rows}
    default_policy = next((p for p in pol_rows if p.is_default), None)

    if not policies_by_id and default_policy is None:
        # Tenant has no policies at all — nothing to enforce. Bail before
        # the resource scan to save cursor work.
        if run:
            session.add(run.event({**stats, "no_policies": True}))
            await session.commit()
        return stats

    # Page resources by keyset over the primary key (_iter_tenant_resources)
    # — NOT a server-side cursor: the periodic commit below ends the
    # transaction a cursor's portal lives in, which is what made every
    # daily run die on the first fetch after its first commit.

    # Commit periodically so we don't hold an open transaction across
    # the entire tenant — at 25k resources this would block VACUUM and
    # any concurrent writers for the duration of the sweep.
    since_commit = 0

    async def prune(res) -> bool:
        """One resource. True when its backups were looked at."""
        stats["checked_resources"] += 1
        policy = policies_by_id.get(res.sla_policy_id) or default_policy
        if policy is None:
            stats["without_policy"] = stats.get("without_policy", 0) + 1
            return False
        if _is_on_hold(policy):
            stats["held"] += 1
            return False

        # Snapshots per resource are bounded (a single resource's
        # retention window) — load them in full, but only one resource
        # at a time.
        snaps = (await session.execute(
            select(Snapshot).where(Snapshot.resource_id == res.id)
        )).scalars().all()
        if not snaps:
            return False

        # Counter truth BEFORE any keep-set decision. Every selector below
        # reads item_count / bytes_total as its evidence of content, and
        # those counters are running totals that nothing restates when the
        # owning process dies — prod 2026-08-11 held 25 snapshots reading
        # item_count=0 over 270,885 real snapshot_items rows. Judging the
        # keep set on that is how a FAILED-mid-walk backup loses its bucket
        # and gets hard-deleted with its items. See
        # _restate_lying_counters.
        await _restate_lying_counters(session, snaps)

        # ARCHIVED resources get a separate branch — operators have an
        # explicit dropdown for what to keep once the source is gone.
        # SAME falls through to the normal FLAT/GFS rule.
        keep = None
        if _is_archived(res):
            keep = _archived_keep_ids(snaps, policy)
        if keep is None:
            mode = (policy.retention_mode or "").upper()
            if mode == "GFS":
                keep = _gfs_keep_ids(snaps, policy)
            elif mode == "FLAT":
                keep = _flat_keep_ids(snaps, policy)
            else:
                # An unhandled rule never authorizes whole-snapshot removal.
                logger.warning("[retention] deferring unsupported policy=%s mode=%s", policy.id, mode)
                stats["unsupported_resources"] = stats.get("unsupported_resources", 0) + 1
                keep = {s.id for s in snaps}
            # Each selector already force-keeps a declared FULL baseline
            # (_with_baseline). On the active-resource path also protect the
            # BROADENED anchors — largest/oldest data-bearing — because
            # production has zero rows typed FULL, so the FULL test alone is a
            # no-op and left four OneDrive baselines to age out.
            keep = keep | _baseline_keep_ids(snaps)

        to_delete = {s.id for s in snaps} - keep
        candidates = len(to_delete)
        copy_guard = copy_source_pinned_sql("snapshots.id")
        if to_delete and copy_guard != "TRUE":
            pinned = (await session.execute(text(f"""
                SELECT id FROM snapshots
                 WHERE id = ANY(CAST(:ids AS UUID[])) AND NOT ({copy_guard})
            """), {"ids": [str(sid) for sid in to_delete]})).fetchall()
            keep.update(row[0] for row in pinned)
            to_delete -= keep
        # A snapshot a worker may still be writing to is never deletable,
        # whatever the retention window says.
        in_flight = {s.id for s in snaps if _is_protected_in_flight(s)}
        skipped = to_delete & in_flight
        if skipped:
            logger.info(
                "[retention] resource=%s deferring %d non-terminal/leased snapshot(s)",
                res.id, len(skipped),
            )
            to_delete -= in_flight
        if _retention_deletes_permitted(delete_enabled, to_delete):
            # P4a: write one forensic AuditEvent per doomed snapshot IN THE SAME
            # transaction as the delete — if the delete/rehydration rolls back,
            # so does the audit, so the record never disagrees with reality.
            audit_events = {
                event.snapshot_id: event
                for event in _audit_events_for_deletion(snaps, to_delete, res, policy)
            }
            if run:
                for event in audit_events.values():
                    event.details["run_id"] = run.id
            deleted = await _delete_snapshots(
                session, to_delete, audit_events=audit_events, policy_context=(res, policy),
            )
        else:
            if to_delete:
                logger.warning(
                    "[retention] DRY-RUN (RETENTION_DELETE_ENABLED off): would "
                    "delete %d snapshot(s) for resource %s — skipping (data-loss "
                    "safety freeze until durable model is validated)",
                    len(to_delete), res.id,
                )
                stats["would_delete"] = stats.get("would_delete", 0) + len(to_delete)
            deleted = 0
        deferred = candidates - (deleted if delete_enabled else len(to_delete))
        if deferred:
            stats["deferred_snapshots"] = stats.get("deferred_snapshots", 0) + deferred
        stats["deleted_snapshots"] += deleted
        stats["kept_snapshots"] += len(snaps) - deleted
        return True

    async for res in _iter_tenant_resources(session, tenant_id):
        before = stats.copy()
        try:
            since_commit += await prune(res)
            # What was deleted is committed at once: the failure of a later resource must not bring it back.
            if since_commit >= RETENTION_COMMIT_EVERY or stats["deleted_snapshots"] > before["deleted_snapshots"]:
                await session.commit()
                if run:
                    run.committed = stats.copy()
                since_commit = 0
        except Exception as exc:
            print(f"[RETENTION] ERROR tenant={tenant_id} resource={res.id}: its backups stay, the next pass tries again: "
                  f"{type(exc).__name__}: {exc}")
            await session.rollback()
            await session.execute(text("SELECT 1"))     # no database: that ends the sweep, it is not this resource's fault
            stats.clear()
            stats.update(before, checked_resources=before["checked_resources"] + 1,
                         failed_resources=before.get("failed_resources", 0) + 1)
            since_commit = 0

    if run:
        session.add(run.event(stats))
    await session.commit()
    return stats


async def enforce_retention_all_tenants(session_factory) -> Dict[str, Dict[str, int]]:
    """Entry point for the scheduler. Runs retention for every tenant."""
    results: Dict[str, Dict[str, int]] = {}
    async with session_factory() as session:
        tenants = (await session.execute(select(Tenant))).scalars().all()
    for t in tenants:
        run = _ScheduledRun(t) if settings.RETENTION_DELETE_ENABLED else None
        try:
            async with session_factory() as session:
                results[str(t.id)] = await enforce_retention_for_tenant(session, t.id, run=run)
        except Exception as exc:
            # Loud, on its own line, with the exception TYPE: the
            # scheduler's summary only counts errors, so the daily
            # portal failure read as "errors=1" for weeks with nothing
            # saying what failed. The failed transaction must close before
            # the failure event is written; its text never goes into the audit.
            print(f"[RETENTION] ERROR tenant={t.id}: {type(exc).__name__}: {exc}")
            results[str(t.id)] = {"error": str(exc)}
            if run is None:
                continue
            try:
                async with session_factory() as audit_session:
                    audit_session.add(run.event())
                    await audit_session.commit()
            except Exception:
                logger.exception("Could not audit retention failure tenant=%s run=%s", t.id, run.id)
    return results
