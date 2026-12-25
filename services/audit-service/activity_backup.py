"""Activity-row shaping for BACKUP operations.

Single source of truth for Activity rows backed by `backup_batches`.
The legacy `_group_batch_jobs` reconstruction in audit-service/main.py
is no longer used for BACKUP — it produced a different user count
AND different progress number than `list_backup_batches` for the
same operator click, which surfaced in the 2026-05-15 incident
(card said 100%, detail said 78%; "9 users" displayed instead of
the operator's 54-user click count).

See docs/superpowers/specs/2026-05-15-backup-batch-race-fix-design.md.
"""
from __future__ import annotations

from typing import Any, Dict

from shared.batch_rollup import exclusion_counts, run_summary


_STATUS_LABEL = {
    "IN_PROGRESS": "In Progress",
    "COMPLETED": "Done",
    "PARTIAL": "Partial",
    "FAILED": "Failed",
    "CANCELLED": "Canceled",
}


def _fmt_bytes(n: int) -> str:
    """Minimal SI bytes formatter for the activity row. Matches the
    output style of audit-service's existing _fmt_bytes (binary units,
    two significant digits below 100, one digit at or above)."""
    if n is None:
        return "0 B"
    units = ("B", "KiB", "MiB", "GiB", "TiB", "PiB")
    f = float(n)
    for u in units:
        if abs(f) < 1024.0 or u == units[-1]:
            if f >= 100:
                return f"{f:.1f} {u}".replace(".0 ", " ")
            return f"{f:.2f} {u}"
        f /= 1024.0
    return f"{f:.2f} PiB"


_SCOPE_NOUNS = {
    "ENTRA_USER": ("user", "users"),
    "SHAREPOINT_SITE": ("SharePoint site", "SharePoint sites"),
    "TEAMS_CHANNEL": ("Teams channel", "Teams channels"),
    "M365_GROUP": ("Microsoft 365 group", "Microsoft 365 groups"),
    "ENTRA_GROUP": ("Entra group", "Entra groups"),
    "SHARED_MAILBOX": ("shared mailbox", "shared mailboxes"),
    "ROOM_MAILBOX": ("room mailbox", "room mailboxes"),
    "MAILBOX": ("mailbox", "mailboxes"),
}


def scope_label(count: int, types=None) -> str:
    """'10 users', '1 SharePoint site', '16 Microsoft 365 groups, 6 Teams channels'. Without types
    (older rows) the clicked scope is users, as before."""
    if not types:
        return f"{count} user" if count == 1 else f"{count} users"
    counts: Dict[str, int] = {}
    for t in types:
        counts[t] = counts.get(t, 0) + 1
    parts = []
    for t, n in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])):
        one, many = _SCOPE_NOUNS.get(t, ("resource", "resources"))
        parts.append(f"{n} {one if n == 1 else many}")
    return ", ".join(parts[:3]) + (f" +{len(parts) - 3} more" if len(parts) > 3 else "")


def issue_text(row) -> str:
    """Why a batch or job is PARTIAL/FAILED, from shared.batch_rollup.job_issues_sql columns
    (issue_count, issue_name, issue_reason); "" when none."""
    count = int(getattr(row, "issue_count", 0) or 0)
    if not count:
        return ""
    from shared.job_outcome import shown_reason
    reason = shown_reason(getattr(row, "issue_reason", None)) or "no reason recorded"
    first = f"{getattr(row, 'issue_name', None) or 'a resource'}: {reason}"
    if len(first) > 200:
        first = first[:199] + "…"
    return first if count == 1 else f"{count} resources with issues; first: {first}"


def issue_details(row, bytes_done: int) -> str:
    """Details text of a PARTIAL or FAILED backup batch row, with the reason."""
    if row.status == "FAILED":
        from shared.job_outcome import SHOW_RECORDED_REASON, failure_diagnostic, failure_summary
        if SHOW_RECORDED_REASON and issue_text(row):
            return f"Failed — {issue_text(row)}"
        diagnostic = failure_diagnostic(getattr(row, "issue_reason", None))
        return " — ".join(filter(None, ("Failed", getattr(row, "issue_name", None), failure_summary(diagnostic))))
    return " · ".join((f"Partial — {_fmt_bytes(bytes_done)} backed up", issue_text(row) or "Snapshot reason unavailable"))


def shape_activity_row(row) -> Dict[str, Any]:
    """Build one Activity-feed dict from a backup_batches row.

    `row` exposes (attribute access, like a SQLAlchemy Row):
      - batch_id (str), created_at (datetime), completed_at (datetime|None)
      - status (str — backup_batches.status raw value)
      - source (str), actor_email (str|None)
      - scope_user_ids (list[uuid|str])
      - bytes_expected (int|None), bytes_done (int)
      - job_ids (list[uuid|str])
      - waiting_discovery_count (int)
      - total_scope_count (int)
      - exclusion_count (int — backups of the run that left something out), exclusions (dict — what, added up)
    """
    scope_count = int(row.total_scope_count or 0)
    user_label = scope_label(scope_count, getattr(row, "scope_types", None))

    bytes_done = int(row.bytes_done or 0)
    bytes_expected = int(row.bytes_expected) if row.bytes_expected else None
    progress_pct = None
    if bytes_expected and bytes_expected > 0:
        progress_pct = min(100, int(100 * bytes_done / bytes_expected))

    status_label = _STATUS_LABEL.get(row.status, row.status)

    if row.status == "COMPLETED":
        details = (
            f"{_fmt_bytes(bytes_done)} backed up" if bytes_done else "Completed"
        )
    elif row.status in ("FAILED", "PARTIAL"):
        details = issue_details(row, bytes_done)
    elif row.status == "CANCELLED":
        details = "Cancelled"
    else:
        # IN_PROGRESS — bytes-only progress hint, no percent. The UI
        # already renders the percent in the dedicated progress bar +
        # detail-panel header (driven by progressPct). Carrying a
        # second percent here produced visible mismatches across
        # polls (row text 78 % vs bar 83 % vs detail 84 %); strip it
        # so the dedicated bar is the single source of truth.
        bits = []
        if bytes_done and bytes_expected:
            bits.append(
                f"{_fmt_bytes(bytes_done)} of {_fmt_bytes(bytes_expected)}"
            )
        elif bytes_done:
            bits.append(f"{_fmt_bytes(bytes_done)} so far")
        else:
            bits.append("In progress")
        waiting = int(row.waiting_discovery_count or 0)
        if waiting > 0:
            bits.append(f"— discovering {waiting} of {scope_count}")
        details = " ".join(bits)

    return {
        "id": str(row.batch_id),
        "batchId": str(row.batch_id),
        "start_time": row.created_at.isoformat() if row.created_at else None,
        "finish_time": (
            row.completed_at.isoformat() if row.completed_at else None
        ),
        "status": status_label,
        "operation": "BACKUP",
        "object": user_label,
        "details": details,
        "batchSource": row.source,
        "actorEmail": getattr(row, "actor_email", None),
        "jobIds": [str(j) for j in (row.job_ids or [])],
        "progressPct": progress_pct,
        "bytesDone": bytes_done,
        "bytesExpected": bytes_expected,
        "hasExclusions": bool(getattr(row, "exclusion_count", 0)),
        "exclusionCount": int(getattr(row, "exclusion_count", 0) or 0),
        **run_summary(exclusion_counts(getattr(row, "exclusions", None))),
    }


def merge_backup_batch_rows(
    legacy_items: list[Dict[str, Any]],
    v2_rows: list[Dict[str, Any]],
) -> list[Dict[str, Any]]:
    """Overlay backup_batches rows onto legacy rollup rows.

    ``backup_batches`` owns operator intent (the clicked scope: "11 users",
    one user name, source, etc.). The legacy rollup owns live progress derived
    from Jobs/Snapshots/Partitions. Merge the two by batchId so v2 rows keep
    the correct scope label without losing progress/details while
    ``bytes_expected`` is unknown on first-ever backups.
    """
    legacy_by_batch = {
        str(row.get("batchId")): row
        for row in legacy_items
        if row.get("operation") == "BACKUP" and row.get("batchId")
    }

    merged: list[Dict[str, Any]] = []
    v2_batch_ids: set[str] = set()
    for source in v2_rows:
        row = dict(source)
        batch_id = row.get("batchId")
        if batch_id:
            v2_batch_ids.add(str(batch_id))
        fallback = legacy_by_batch.get(str(batch_id)) if batch_id else None

        if fallback:
            legacy_progress = fallback.get("progress_pct")
            if legacy_progress is None:
                legacy_progress = fallback.get("progressPct")
            if legacy_progress is not None:
                status = str(row.get("status") or "").lower()
                row_progress = row.get("progressPct")
                if row_progress is None:
                    row_progress = row.get("progress_pct")

                if status == "in progress":
                    try:
                        live_progress = int(legacy_progress)
                        current_progress = int(row_progress) if row_progress is not None else -1
                    except (TypeError, ValueError):
                        live_progress = legacy_progress
                        current_progress = None
                    if current_progress is None or int(live_progress) > current_progress:
                        row["progressPct"] = live_progress
                        row["progress_pct"] = live_progress
                    elif row_progress is not None:
                        row["progressPct"] = row_progress
                        row["progress_pct"] = row_progress
                elif row_progress is None:
                    row["progressPct"] = legacy_progress
                    row["progress_pct"] = legacy_progress

            warnings = fallback.get("warnings")
            has_gaps = isinstance(warnings, dict) and (warnings.get("partial") or warnings.get("failed"))
            if (has_gaps and row.get("status") in ("Done", "Partial")
                    and fallback.get("details") and (row.get("status") == "Done"
                    or "Snapshot reason unavailable" in (row.get("details") or ""))):
                row["details"] = fallback["details"]
            if not row.get("details") and fallback.get("details"):
                row["details"] = fallback["details"]
            if not row.get("finish_time") and fallback.get("finish_time"):
                row["finish_time"] = fallback["finish_time"]

            for key in (
                "phase",
                "counts",
                "warnings",
                "hasExclusions",
                "exclusionCount",
                "exclusionSides",
                "exclusionUnits",
                "exclusionSummary",
                "cancellable",
                "data_backed_up",
                "total_data",
            ):
                if row.get(key) is None and fallback.get(key) is not None:
                    row[key] = fallback[key]

        merged.append(row)

    for row in legacy_items:
        if row.get("operation") == "BACKUP" and str(row.get("batchId")) in v2_batch_ids:
            continue
        merged.append(row)

    return merged


_TERMINAL_BATCH_STATUSES = {"COMPLETED", "PARTIAL", "FAILED", "CANCELLED"}


def prune_unrun_terminal_children(
    resources: list[Dict[str, Any]],
    batch_status: str | None,
) -> list[Dict[str, Any]]:
    """Hide child workloads that did not participate in a terminal batch.

    The drilldown endpoint expands an ENTRA_USER to every discovered Tier-2
    child. That is useful while a batch is live because not-yet-created
    snapshots should appear as pending work. Once the batch is terminal,
    no-snapshot children mean "not part of this run" (for example a Mail-only
    SLA), not "still backing up".
    """
    if (batch_status or "").upper() not in _TERMINAL_BATCH_STATUSES:
        return resources

    pruned: list[Dict[str, Any]] = []
    for parent in resources:
        entry = dict(parent)
        children = entry.get("children")
        if isinstance(children, list):
            entry["children"] = [
                dict(child)
                for child in children
                # Keep children that ran (have a snapshot) AND children that
                # were deliberately SKIPPED for lack of an M365 license — the
                # latter are meaningful ("Skipped (no license)"), not
                # not-part-of-this-run noise. Only genuinely unrun/no-status
                # children are hidden on a terminal batch.
                if child.get("snapshotId") or child.get("skippedNoLicense")
            ]
        pruned.append(entry)

    return pruned
