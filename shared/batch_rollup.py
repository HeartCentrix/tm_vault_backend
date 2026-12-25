"""Batch-rollup logic for the Activity Manager.

Pure functions + one SQL builder, isolated from any FastAPI handler so
the state machine is unit-testable without a database. Imported by
``services/audit-service/main.py`` (the only consumer today).

The rollup considers THREE state sources:

1. Jobs       — the 3 fan-out Jobs of a "Backup all" click share
                ``spec.batch_id`` (Tier-1 ENTRA_USER bulk, Tier-2-urgent
                for mail/calendar/contacts, Tier-2-heavy for OneDrive/
                chats).
2. Snapshots  — per-resource state under each Job.
3. snapshot_partitions — per-shard state under partitioned snapshots
                (OneDrive / Chats / Mail / SharePoint).

A batch is "Done" only when ALL three are terminal AND no expected
Tier-2 child Job is still missing from the fan-out (the
``fanout_incomplete`` gate fixes the 3-5 s Tier-1 → Tier-2 handoff
flicker that the operator sees today).

See docs/superpowers/specs/2026-05-15-activity-batch-rollup-design.md.
"""
from __future__ import annotations

import json
import re
from collections import Counter
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
from uuid import UUID

from shared.chat_catalogue_identity import EXCLUSION_EXAMPLES, EXCLUSION_LABEL, exclusion_text
from shared.copy_workflow import pending_copy_sql
from shared.exclusion_side import (BACKUP, MICROSOFT, UNCLASSIFIED, by_side, by_unit, chat_gap_side, chat_gap_text, count_key, exclusion_side,
                                   reason_label, status_in, summary_sentence, with_full_answers)

from sqlalchemy import text

# Operations that may be inlined into the SQL by ``build_batch_rollup_query``.
#
# Deliberately a literal set rather than ``frozenset(m.value for m in JobType)``:
# importing shared.models pulls in shared.config, which validates JWT_SECRET at
# import time and raises without it. This module is a pure SQL builder with no
# other heavy imports, and coupling it to config validation would make it
# unimportable in exactly the lightweight contexts that use it.
#
# Drift against JobType is caught by
# tests/shared/test_batch_rollup.py::test_allowed_operations_matches_jobtype_enum.
_ALLOWED_OPERATIONS = frozenset(
    {"BACKUP", "RESTORE", "EXPORT", "DISCOVERY", "DELETE"}
)


# The storage switch cancelled this job (``j``) and queued it again in the same batch (storage_toggle_worker/drain.py):
# nobody cancelled the run, and the second job says how it ended.
_STARTED_AGAIN = "(j.status::text = 'CANCELLED' AND COALESCE(j.retry_reason, '') LIKE 'aborted_by_toggle_%')"


@dataclass
class RollupCounts:
    """Pre-computed rollup counts for one batch.

    Built by ``build_batch_rollup_query``; consumed by
    ``derive_batch_status`` and ``shape_batch_row``. Fields map 1:1 to
    the CTE output columns so the SQL → Python boundary is mechanical.
    """
    all_jobs_terminal: bool
    any_cancelled: bool
    any_job_failed: bool
    snap_total: int
    snap_done: int
    snap_partial: int
    snap_failed: int
    snap_pending: int
    parts_pending: int
    missing_t2: int
    expected_total: int = 0
    # Concurrency placeholders: COMPLETED rows that captured nothing
    # because another job held the resource's lease. Tracked separately
    # so they neither inflate snap_done nor read as a failure.
    snap_skipped: int = 0
    # Tier-1 vs Tier-2 split for the weighted progress bar. The data
    # volume between the two tiers is wildly skewed: a Tier-1
    # ENTRA_USER snapshot is ~1 KB of metadata, while one Tier-2
    # workload (Mail / OneDrive / Chats / Calendar / Contacts) routinely
    # carries multiple GB of mailbox or drive content. Weighting Tier-1
    # at 10 % and Tier-2 at 90 % of the bar keeps the displayed
    # percentage proportional to actual work done (2026-05-16 user
    # report: "user entra id info is just 1 % data but as soon as that
    # happens it shows 99 % complete which is wrong"). Without this
    # split the bar jumps to 99 % after Tier-1 finishes, then collapses
    # back to ~30 % once Tier-2 discovery spawns its real children —
    # the exact non-monotone behaviour we're fixing.
    #
    # UNITS (2026-08-11): all four counters are DISTINCT RESOURCES, and
    # numerator/denominator of each tier count the SAME population.
    #   tier1_* — ENTRA_USER members of the click-time scope.
    #   tier2_* — every other resource of the batch's expected work
    #             (non-ENTRA_USER scope members ∪ expected Tier-2
    #             children).
    # They used to disagree: tier1_total was the whole click-time SCOPE
    # RESOURCE count while tier1_terminal counted only ENTRA_USER
    # snapshots, and the tier2 denominator was floored at
    # scope_resources × 5. On Gold (50 scope resources, 7 users, ~34
    # real children) that produced 10*(7/50) + 90*(38/250) = 15 — a bar
    # frozen at 15 % while 44 of 50 snapshots were already done.
    tier1_total: int = 0
    tier1_terminal: int = 0
    tier2_total: int = 0
    tier2_terminal: int = 0
    # True when at least one Job in the batch reached COMPLETED. Only
    # consulted by the retention-pruned fallback below -- when every
    # snapshot row has been deleted by retention, job statuses are the
    # only durable record of the outcome.
    any_job_completed: bool = False
    # True while *any* user in this batch is still WAITING_DISCOVERY in
    # ``batch_pending_users``. Without this gate, a batch whose Tier-1
    # jobs finished before Tier-2 gap-fill discovery completes briefly
    # reports "Done 100%" — then flips back to "In Progress" once the
    # newly-discovered Tier-2 resources spawn snapshots. The user-visible
    # Done→InProgress→Done flicker confused operators (2026-05-16
    # incident: 9-user backup briefly showed Done before Tier-2 work
    # had even been published).
    discovery_pending: bool = False
    # Count of Tier-2 child workloads (Mail / OneDrive / Calendar / …) in
    # this batch's scope that were SKIPPED because the user has no M365
    # license for them (``resources.metadata.license_missing``). These are
    # deliberately EXCLUDED from ``missing_t2`` and ``expected_total``
    # upstream in the SQL — an unlicensed workload can never produce a
    # snapshot, so counting it as "missing" pinned the batch at
    # "In Progress" forever and inflated the progress denominator (the
    # Amit-Kumar/Lyly "14% so far, never finishes" report). We keep the
    # count only to render a neutral, informational "N skipped (no
    # license)" chip on an otherwise-Done row. Discovery auto-clears
    # license_missing when a license later appears, so the workload
    # rejoins the expected set on the next fire automatically.
    skipped_no_license: int = 0
    # Did at least one Tier-2 job spawn in this batch? Arbitrates
    # past-horizon missing_t2 (see derive_batch_status): missing
    # children WITH Tier-2 jobs = expectation drift; missing children
    # WITHOUT any Tier-2 job = the fan-out trigger was lost.
    any_tier2_jobs: bool = False
    # False once the batch is older than the missing_t2 freshness
    # horizon (48h). Defaults True (conservative: unknown age behaves
    # like a fresh batch and keeps the anti-flicker wedge).
    batch_recent: bool = True
    # Backups this run was to make: its jobs' resources and the children that never got a job. Only for the text of a
    # cancelled run (shape_batch_row); its unfinished snapshots are deleted, so snap_total forgets them.
    planned: int = 0
    # Durable fallback if retention has removed snapshot-level warning evidence.
    partial_jobs: int = 0
    failed_jobs: int = 0


# DECISION D2 (akshat-integration-be.md). A run whose incomplete backups were deleted by retention. False: "Done", as on
# master. True: keeps its warning (shown as Partial) from the job rows, as on dev-ak.
WARN_FROM_JOBS = False


def derive_batch_status(
    r: RollupCounts,
) -> Tuple[str, Optional[Dict[str, int]]]:
    """Map RollupCounts → (status, warnings).

    Returns ``(status_label, warnings_dict_or_None)``. Status labels
    match the existing frontend enum:

        "In Progress" | "Done" | "Failed" | "Canceled" | "Expired"

    "Expired" = the backup completed but every snapshot has since been
    pruned by the SLA retention policy — a succeeded backup whose restore
    point aged out, NOT a failure.

    ``warnings`` is non-None only when status == "Done" or "Canceled" and
    at least one child snapshot landed in PARTIAL or FAILED. Shape:

        {"partial": N, "failed": M}
    """
    # 1. Anything still moving → In Progress.
    #
    # Four gates must ALL pass before we can declare the batch terminal:
    #   (a) all_jobs_terminal      — every Job row in the batch finalized
    #   (b) snap_pending == 0      — no snapshot row still IN_PROGRESS
    #   (c) parts_pending == 0     — no snapshot_partition still in-flight
    #   (d) missing_t2 == 0        — every expected Tier-2 child resource
    #                                that has been discovered has either
    #                                been snapshotted or has a backup job
    #                                in batch_resource_ids
    #   (e) discovery_pending == False — Tier-2 gap-fill discovery itself
    #                                is complete for every user in the
    #                                batch (no batch_pending_users row
    #                                still in WAITING_DISCOVERY). This
    #                                gate is what prevents the user-
    #                                visible "Done → In Progress → Done"
    #                                flicker: at T+30s after a click,
    #                                Tier-1 backups finish but Tier-2
    #                                discovery is still walking the Graph;
    #                                without (e), missing_t2 would equal
    #                                zero (Tier-2 resources don't exist
    #                                in the DB yet) and the batch would
    #                                falsely report Done.
    # missing_t2 is computed against the CURRENT resources table, so it
    # may only WEDGE a batch while the batch is recent — the gate exists
    # for the minutes-scale post-click flicker, and letting it judge
    # settled history means a later resource-status flip (2026-08-03: a
    # discovery reset revived long-INACCESSIBLE children) retroactively
    # turns every old batch "In Progress". Past the horizon it is
    # arbitrated by any_tier2_jobs below instead: drift is ignored, a
    # genuinely lost fan-out surfaces as a warning — never as a wedge,
    # and never as a silent clean Done.
    #
    # A cancelled batch waits for (a) and (b) only: nobody reads the parts of
    # a stopped snapshot or starts the children that are missing.
    if (
        not r.all_jobs_terminal
        or r.snap_pending > 0
        or (not r.any_cancelled and (
            r.parts_pending > 0
            or (r.missing_t2 > 0 and r.batch_recent)
            or r.discovery_pending))
    ):
        return ("In Progress", None)

    # 1.1 Cancelled, whatever had finished before: those backups are kept, and
    # the row's text says how many and how many resources were not backed up.
    # "Done" would hide that somebody stopped the run. The chip names only
    # backups that are partial, or had failed, on their own.
    if r.any_cancelled:
        gaps = (r.snap_done or r.snap_partial) and (r.snap_partial or r.snap_failed)
        return ("Canceled", {"partial": r.snap_partial, "failed": r.snap_failed} if gaps else None)

    # Past-horizon fan-out audit: expected children exist but NO Tier-2
    # job ever spawned in this batch — the fan-out trigger was lost
    # (e.g. the fire-and-forget trigger-bulk POST failed after
    # batch_pending_users was already committed BACKUP_ENQUEUED). Only
    # Tier-1 metadata was captured; a clean "Done" here would be a
    # false success on a backup product. Surfaced via the warnings chip
    # in the mixed-outcome branch below.
    missing_unspawned = (
        r.missing_t2 if (r.missing_t2 > 0 and not r.any_tier2_jobs) else 0
    )

    # 1.5 Retention-pruned history: every Job settled but not one
    # snapshot row remains -- retention deleted them (their blobs may
    # still be referenced by newer snapshots). Judging success by
    # snap_done would flip aged-out Done batches to "Failed" as
    # retention advances (2026-07-14: every pre-7/13 scheduled
    # dispatch). With zero snapshot rows, the terminal Job statuses
    # are the durable record -- trust them. A batch that genuinely
    # never wrote anything still fails below: its jobs are FAILED /
    # CANCELLED, never COMPLETED.
    # Count snapshot warnings when available. Never add the same work's
    # job and snapshot counts together. With no surviving warnings, use
    # the durable terminal jobs rather than claiming clean completion.
    # A FAILED job counts only when no snapshot is left at all: beside
    # clean snapshots it is an attempt a later job of the run made good.
    partial, failed = r.snap_partial, r.snap_failed + missing_unspawned
    if not partial and not failed:
        partial, failed = (r.partial_jobs, 0 if r.snap_total else r.failed_jobs) if WARN_FROM_JOBS else (0, 0)
    warnings = {"partial": partial, "failed": failed} if partial or failed else {}
    if r.skipped_no_license:
        warnings["skipped_no_license"] = r.skipped_no_license

    if r.snap_total == 0:
        if r.any_job_completed:
            return ("Done", warnings or None)
        if r.skipped_no_license > 0 and not r.any_job_failed and not missing_unspawned:
            return ("Done", {"skipped_no_license": r.skipped_no_license})
        return ("Failed", None) if r.any_job_failed else ("Expired", None)

    # 1.6 Deferred-only: every snapshot in this batch is a
    # `skipped_concurrent` placeholder. Nothing broke and nothing was
    # captured — another run still held the resource's lease. Without
    # this arm the (correct) exclusion of placeholders from snap_done
    # would drop straight through to "no successes -> Failed", which
    # is a worse lie than the one we are fixing: it reports breakage
    # where there is none. Report Done WITH a warning so the operator
    # can see the run captured nothing and why.
    if (
        r.snap_skipped > 0
        and r.snap_done == 0
        and r.snap_partial == 0
        and r.snap_failed == 0
    ):
        return (
            "Done",
            "no data captured — another run held the resource lease "
            "(skipped_concurrent)",
        )

    has_successes = r.snap_done > 0 or r.snap_partial > 0

    # 3. No successes at all. Distinguish a genuine failure from a batch whose
    #    snapshots were later pruned by the SLA retention policy:
    #      * no snapshot rows remain (snap_total == 0) AND no job failed →
    #        the backup COMPLETED and its restore point has since aged out
    #        under retention. That is "Expired", NOT "Failed". Mislabeling a
    #        policy-pruned backup as a failure is what surfaced as "2 of 3
    #        daily backups Failed": GFS keeps only the newest snapshot per
    #        day, so every earlier same-day fire had all its snapshots deleted
    #        and the Activity feed screamed Failed on a backup that succeeded.
    #      * anything else (a job actually FAILED, or snapshots still exist but
    #        every one of them failed) → a real Failed.
    if not has_successes:
        if r.snap_total == 0 and not r.any_job_failed:
            # A fire that stored nothing itself and did not fail. Normally
            # this is an Expired (retention-pruned) restore point. But if
            # the ONLY thing left to do was license-skipped workloads, the
            # backup ran correctly and simply had nothing to capture — that
            # is a successful, fully-skipped run, NOT an expiry/failure.
            if r.skipped_no_license > 0:
                return ("Done", {"skipped_no_license": r.skipped_no_license})
            return ("Expired", None)
        return ("Failed", None)

    # 4. Mixed outcome → Done with warnings chip. Missing fan-out counts
    # as failed; license skips remain a separate informational count.
    return ("Done", warnings or None)


def _bulk_member_evidence_sql(job: str, *, warnings: bool) -> str:
    """Predicate for one unnest(batch_resource_ids) AS rid, using an internal jobs alias.

    Own failures and partial rows are already counted as warnings. A
    concurrency placeholder never proves coverage. A different job can
    supply evidence only through a clean, settled snapshot of this resource.
    """
    warning = (f"(cover.job_id = {job}.id AND cover.status::text IN ('PARTIAL', 'FAILED')) OR "
               if warnings else "")
    return f"""EXISTS (
        SELECT 1 FROM snapshots cover
        WHERE cover.resource_id = rid
          AND ({warning}(cover.status = 'COMPLETED'
               AND (cover.job_id = {job}.id OR
                    (cover.job_id IS NOT NULL AND cover.created_at >= {job}.created_at
                     AND cover.completed_at IS NOT NULL))
               AND COALESCE(cover.extra_data->>'skipped_concurrent', 'false') <> 'true'
               AND COALESCE(cover.extra_data->>'provider_refused', '{{}}') = '{{}}'))
    )"""


def uncovered_bulk_member_sql(job: str) -> str:
    return "NOT " + _bulk_member_evidence_sql(job, warnings=True)


BULK_COVERED_COUNT_SQL = f"""(
    SELECT count(*) FROM unnest(j.batch_resource_ids) AS rid
    WHERE {_bulk_member_evidence_sql('j', warnings=False)}
)"""
BULK_HAS_GAPS_SQL = f"""EXISTS (
    SELECT 1 FROM unnest(j.batch_resource_ids) AS rid WHERE {uncovered_bulk_member_sql('j')}
)"""
BULK_STILL_BUSY_SQL = """(
    EXISTS (SELECT 1 FROM snapshots live WHERE live.job_id = j.id AND live.status = 'IN_PROGRESS')
    OR EXISTS (SELECT 1 FROM snapshot_partitions sp WHERE sp.job_id = j.id
               AND sp.status NOT IN ('COMPLETED', 'FAILED'))
)"""


def job_partial_sql(job_expr: str) -> str:
    """SQL predicate: the job left a PARTIAL or FAILED snapshot.

    The job-level twin of derive_batch_status's "Done with warnings", which
    counts the same rows (snapshots by job_id). A job that would finish
    COMPLETED finishes PARTIAL when this holds; FAILED stays FAILED.
    """
    return (f"EXISTS (SELECT 1 FROM snapshots ps WHERE ps.job_id = {job_expr} "
            "AND ps.status::text IN ('PARTIAL','FAILED'))")


SNAPSHOT_REASON_SQL = "COALESCE(" + ", ".join(
    f"NULLIF(btrim(ps.extra_data->>'{key}'), '')"
    for key in ("failure_reason", "degraded_reason", "partial_reason", "error")
) + ")"

# Keep one bounded example in the existing aggregate, without collecting a
# second array of snapshot metadata or looking up every job separately.
PARTIAL_REASON_SQL = (f"min(left({SNAPSHOT_REASON_SQL.replace('ps.', 's.')}, 300)) "
                      "FILTER (WHERE s.status::text IN ('PARTIAL','FAILED')) AS partial_reason")

# What the Activity drilldown needs of a settled snapshot's extra_data to say WHY it is PARTIAL/FAILED, per folder
# and per chat (TM: "a reason per chat and per folder behind every Partial status"), and what a run of any result
# left out. Only the needed keys leave the database, of another organization's chats the first 50; the document is
# parsed once (OFFSET 0 keeps the subquery from being inlined into every use of x).
SNAPSHOT_ISSUE_SQL = (
    "CASE WHEN ps.status::text IN ('COMPLETED','PARTIAL','FAILED') THEN (SELECT jsonb_build_object('status', ps.status::text, "
    "'archive', CASE WHEN ps.status::text <> 'COMPLETED' THEN x->'archive_failure_breakdown' END, "
    "'source_exclusions', x->'chat_source_exclusions', 'archive_provider_gaps', x->'archive_provider_gaps', "
    "'mail_source_exclusions', x->'mail_source_exclusions', 'archive_items', x->'archive_folder_diagnostics'->'items', "
    "'attachment_links', x->'attachment_links', 'group_post_attachments', x->'group_post_attachments', "
    "'no_mailbox', x->'no_mailbox', 'mail_folder_gaps', x->'mail_folder_gaps', 'capture_gaps', x->'capture_gaps', 'chats', (SELECT jsonb_agg(jsonb_build_object("
    "'incomplete', CASE WHEN ps.status::text <> 'COMPLETED' THEN v->'incomplete_chats' END, "
    "'incomplete_count', CASE WHEN ps.status::text <> 'COMPLETED' THEN v->'incomplete_chat_count' END, "
    "'inaccessible', v->'inaccessible_chats', 'fallback', v->'export_fallback_chats', "
    "'external', jsonb_path_query_array(v, '$.external_tenant_chats[0 to 49]'), "
    "'external_count', jsonb_path_query_first(v, '$.external_tenant_chats.size()'), "
    "'excluded', v->'source_exclusion_chats', 'excluded_count', v->'source_exclusion_chat_count', "
    "'excluded_totals', v->'source_exclusion_totals', 'names', v->'chat_names')) "
    "FROM jsonb_each(CASE WHEN jsonb_typeof(x->'chat_catalogue_scopes') = 'object' "
    "THEN x->'chat_catalogue_scopes' END) AS sc(k, v))) FROM (SELECT ps.extra_data::jsonb AS x OFFSET 0) e) END")


def _issue_of(status: str, extra: Dict[str, Any]) -> Dict[str, Any]:
    """SNAPSHOT_ISSUE_SQL for a document in memory: the worker, settling its snapshot."""
    owed = status != "COMPLETED"
    scopes = extra.get("chat_catalogue_scopes")
    chats = []
    for v in scopes.values() if isinstance(scopes, dict) else ():
        v = v if isinstance(v, dict) else {}
        external = v.get("external_tenant_chats")
        external = external if isinstance(external, list) else [external]   # as jsonpath reads it
        chats.append({
            "incomplete": v.get("incomplete_chats") if owed else None,
            "incomplete_count": v.get("incomplete_chat_count") if owed else None,
            "inaccessible": v.get("inaccessible_chats"), "fallback": v.get("export_fallback_chats"),
            "external": external[:50], "external_count": len(external),
            "excluded": v.get("source_exclusion_chats"), "excluded_count": v.get("source_exclusion_chat_count"),
            "excluded_totals": v.get("source_exclusion_totals"), "names": v.get("chat_names")})
    diagnostics = extra.get("archive_folder_diagnostics")
    return {"status": status, "archive": extra.get("archive_failure_breakdown") if owed else None,
            "source_exclusions": extra.get("chat_source_exclusions"),
            "archive_items": diagnostics.get("items") if isinstance(diagnostics, dict) else None, "chats": chats or None,
            **{key: extra.get(key) for key in ("archive_provider_gaps", "mail_source_exclusions", "attachment_links",
                                               "group_post_attachments", "no_mailbox", "mail_folder_gaps", "capture_gaps")}}


def left_out_sql(doc: str) -> str:
    """SQL predicate on a snapshot's extra_data (jsonb ``doc``): the drilldown lists something that is not in this
    backup (snapshot_issue_details; a kept link and a chat saved from the Teams export are in it). Never an error."""
    return f"""jsonb_path_exists({doc}, '$ ? (@.chat_source_exclusions > 0
        || exists(@.archive_provider_gaps.*) || exists(@.mail_source_exclusions.*)
        || exists(@.mail_attachments_skipped.* ? (@ > 0)) || exists(@.no_mailbox) || exists(@.capture_gaps.*)
        || exists(@.archive_folder_diagnostics.items[*]) || exists(@.group_post_attachments.refused[*])
        || exists(@.attachment_links.keyvalue() ? (@.key <> "stored" && @.key <> "left"))
        || exists(@.chat_catalogue_scopes.*.inaccessible_chats[*])
        || exists(@.chat_catalogue_scopes.*.external_tenant_chats[*]))', '{{}}', true)"""


def added_up_sql(source: str, note: str) -> str:
    """SQL: the {"side|unit|reason": how many} objects ``note`` of ``source`` rows added up into one (left_out_counts)."""
    return f"""(SELECT jsonb_object_agg(why, n) FROM (SELECT why, SUM(many::bigint) FILTER (WHERE many ~ '^[0-9]{{1,15}}$') AS n
            FROM {source}, jsonb_each_text({note}) AS e(why, many) GROUP BY why) added WHERE n > 0)"""


ISSUE_LIST_CAP = 50
_EXTERNAL_CHAT = "Hosted by another organization; Microsoft lets only that organization's apps read it"


def _append_chat_scope(scope, lists, counts):
    names = scope.get("names") if isinstance(scope.get("names"), dict) else {}
    entries = {
        "incomplete": scope.get("incomplete") or [],
        "inaccessible": scope.get("inaccessible") or [],
        # Plain chat ids: these chats were captured from the Teams export, not refused.
        "exportFallback": [{"chat_id": c} for c in scope.get("fallback") or [] if isinstance(c, str)],
        "externalTenant": [{"chat_id": c, "reason": _EXTERNAL_CHAT} for c in scope.get("external") or [] if isinstance(c, str)],
    }
    reasons = {"inaccessible": "chat_refused", "exportFallback": "chat_export", "externalTenant": "chat_external"}
    sides: Counter = Counter()
    for key, rows in entries.items():
        for r in rows:
            if not isinstance(r, dict):
                continue
            side = exclusion_side(reasons.get(key))
            if key == "incomplete":
                side = chat_gap_side(r.get("reason"), bool(r.get("providerError")))
                sides[side] += 1
            lists[key].append({"chatId": r.get("chat_id"), "name": names.get(r.get("chat_id")), "reason": r.get("reason"), "side": side,
                               **({"text": chat_gap_text(r.get("reason"), bool(r.get("providerError")))} if key == "incomplete" else {}), **_provider_error(r)})
    count, external = scope.get("incomplete_count"), scope.get("external_count")
    count = count if isinstance(count, int) else len(entries["incomplete"])
    external = external if isinstance(external, int) and entries["externalTenant"] else 0
    sides[BACKUP] += max(0, count - sides.total())   # counted, not listed
    for side, n in sides.items():
        counts[count_key(side, "chat_incomplete")] += n
    for key, n in (("inaccessible", len(entries["inaccessible"])), ("externalTenant", external)):
        counts[count_key(exclusion_side(reasons[key]), reasons[key])] += n
    return count, external


def _chat_gaps(issue, out, counts):
    lists: Dict[str, list] = {"incomplete": [], "inaccessible": [], "exportFallback": [], "externalTenant": []}
    incomplete_count = external_count = 0
    for scope in issue.get("chats") or ():
        if not isinstance(scope, dict):
            continue
        incomplete, external = _append_chat_scope(scope, lists, counts)
        incomplete_count, external_count = incomplete_count + incomplete, external_count + external
    if incomplete_count or any(lists.values()):
        chat_gaps: Dict[str, Any] = {"incompleteCount": incomplete_count}
        for key, rows in lists.items():
            chat_gaps[key + "Total"] = external_count if key == "externalTenant" else len(rows)
            chat_gaps[key] = rows[:ISSUE_LIST_CAP]
        out["chatGaps"] = chat_gaps


def _provider_error(entry):
    """The id of Microsoft's full answer, as stored with a failure (with_full_answers puts the record in its place)."""
    return {"providerError": entry["providerError"]} if entry.get("providerError") else {}


_SHOWN_AS = {"first_seen": "firstSeenAt", "last_asked": "lastAskedAt"}


def _cause(info):
    """A stored exclusion as the API shows it: every field it carries, in camelCase. There is no list of reasons
    here: one this build does not know is shown like any other."""
    shown = {_SHOWN_AS.get(k) or re.sub(r"_(\w)", lambda m: m[1].upper(), k): v for k, v in info.items()
             if isinstance(v, (str, int, float)) and v != ""}
    status = str(info.get("http_status") or "")
    status = int(status) if status.isdigit() else None
    return {"reason": None, "code": None, "host": None, **shown, "httpStatus": status,
            "side": exclusion_side(info.get("reason"), status, info.get("code")), **_provider_error(info)}


def _label(info):
    return tuple(str(info.get(field) or "") for field in EXCLUSION_LABEL)


def _excluded_files(issue, counts):
    """Chat files Microsoft would not serve (settled, metadata kept), from the snapshot's chat scopes. Each part of a
    split backup describes the whole backup, so equal entries of two parts are one.

    chats: name, reasons (_cause, count, file names of that reason when they were kept per reason), a few file names;
    chatsTotal: how many there are (chatsTotalAtLeast: an older build stopped counting at 50).
    reasons: the same over the whole backup, most files first, each with its sentence (``text``; a reason this build
    does not know has none) and its first chats as examples."""
    held, totals, known, cut = {}, {}, [], False
    for scope in issue.get("chats") or ():
        if not isinstance(scope, dict) or not isinstance(scope.get("excluded") or [], list):
            continue
        names = scope.get("names") if isinstance(scope.get("names"), dict) else {}
        entries = [e for e in scope.get("excluded") or [] if isinstance(e, dict) and isinstance(e.get("reasons"), dict)]
        held.update({e.get("chat_id"): (names.get(e.get("chat_id")), e) for e in entries})
        if isinstance(scope.get("excluded_count"), int):
            known.append(scope["excluded_count"])
        else:
            cut = cut or len(entries) >= ISSUE_LIST_CAP
        for entry in scope.get("excluded_totals") or ():
            if isinstance(entry, dict) and (entry.get("files") or 0) >= (totals.get(_label(entry), {}).get("files") or 0):
                totals[_label(entry)] = entry
    chats, by_reason = [], {}
    for cid, (name, entry) in held.items():
        files = [n for n in entry.get("names") or () if isinstance(n, str)]
        named = entry.get("examples") if isinstance(entry.get("examples"), dict) else {}
        if len(entry["reasons"]) == 1:
            named = {**dict.fromkeys(entry["reasons"], files), **named}
        reasons = []
        for why, count in sorted(entry["reasons"].items()):
            info = dict(zip(EXCLUSION_LABEL, str(why).split("|")))
            reasons.append({**_cause(info), "count": count, **({"examples": named[why]} if why in named else {})})
            by_reason.setdefault(_label(info), []).append(
                {"chatId": cid, "name": name, "count": count, "files": named.get(why, [])})
        chats.append({"chatId": cid, "name": name, "reasons": reasons, "examples": files})
    count, unknown = max([len(chats), *known]), cut and not known
    if not totals and count == len(chats) and not unknown:   # an older backup, every chat of it listed
        totals = {label: {**dict(zip(EXCLUSION_LABEL, label)), "files": sum(c["count"] for c in rows), "chats": len(rows)}
                  for label, rows in by_reason.items()}
    explained = [(_cause(entry), entry.get("files") or 0) for entry in totals.values()] or [
        (cause, cause["count"]) for chat in chats for cause in chat["reasons"]]
    for cause, files in explained:
        counts[count_key(cause["side"], cause["reason"] or "unlisted", "file" if cause["side"] == UNCLASSIFIED else None)] += files
    counts[count_key(UNCLASSIFIED, "unlisted")] += max(0, issue["source_exclusions"] - sum(files for _, files in explained))
    causes = [{**({"text": exclusion_text(entry)} if exclusion_text(entry) else {}), **_cause(entry),
               "examples": by_reason.get(label, [])[:EXCLUSION_EXAMPLES]}
              for label, entry in sorted(totals.items(), key=lambda t: -(t[1].get("files") or 0))]
    return {**({"reasons": causes[:ISSUE_LIST_CAP], "reasonsTotal": len(causes)} if causes else {}),
            **({"chats": chats[:ISSUE_LIST_CAP], "chatsTotal": count} if chats else {}),
            **({"chatsTotalAtLeast": True} if unknown else {})}


def _noted(kind, reason, count, *, missing=None, status=None, code=None, paths=(), examples=(), owed=False, **more):
    """One row of what a run recorded as not in the backup: how many, whose side it is on, Microsoft's answer, how
    many are missing."""
    status = status or status_in(kind)
    return {"kind": kind, "side": exclusion_side(kind, status, code, owed=owed), "reason": reason, "count": count,
            "httpStatus": status, "code": code, "missing": missing, "paths": list(paths), "examples": list(examples), **more}


def _link_rows(links):
    """shared/attachment_links: what Microsoft answered for the addresses this run asked for."""
    known = {"stored": ("link_kept", "The attachment is a link to a file in OneDrive or SharePoint, not a file; the link is kept"),
             "left": ("link_left", "Microsoft was not asked for the address of these link attachments yet; the next run asks")}
    rows = []
    for why, count in links.items() if isinstance(links, dict) else ():
        if type(count) is not int or count <= 0:
            continue
        kind, reason = known.get(why) or ("link_" + re.sub(r"\W+", "_", why),
            "Microsoft gave no address for these link attachments; their names are kept")
        rows.append(_noted(kind, reason, count, missing=0 if why == "stored" else count))
    return sorted(rows, key=lambda r: r["kind"])


def _group_post_rows(note):
    """shared/group_post_attachments.note(): the first 50 refused names, "name (HTTP 403)" (older builds: the name)."""
    if not isinstance(note, dict):
        return []
    names, left = [n for n in note.get("refused") or () if isinstance(n, str)], note.get("left")
    by_status: Dict[Optional[int], list] = {}
    for name in names:
        answer = re.fullmatch(r"(.*) \(HTTP (\d{3})\)", name, re.S)
        by_status.setdefault(int(answer[2]) if answer else None, []).append(answer[1] if answer else name)
    known = {status: len(found) for status, found in by_status.items()}
    total = note.get("refused_count")
    if isinstance(total, int) and total > len(names):   # beyond the list: of the one answer there is, else of none
        status = next(iter(known)) if len(known) == 1 else None
        known[status] = known.get(status, 0) + total - len(names)
    return [_noted("group_attachment_refused" + (f"_{status}" if status else ""), "Microsoft refused these parts of group posts, or "
                   "no longer has them; their names are kept", count, missing=count,
                   examples=by_status.get(status, [])[:EXCLUSION_EXAMPLES])
            for status, count in sorted(known.items(), key=lambda k: k[0] or 0)] + (
        [_noted("group_attachments_left", "Older conversations whose attachments are not read yet; the next runs carry on", left)]
        if type(left) is int and left > 0 else [])


def _no_mailbox_rows(reason):
    if not isinstance(reason, str) or not reason:
        return []
    answer = re.search(r"\(Microsoft (\d{3}) (\w+)\)", reason)
    return [_noted("no_mailbox", reason, 1, status=int(answer[1]) if answer else None, code=answer[2] if answer else None)]


def _archive_item_rows(items, breakdown):
    """Items exportItems answered with an error of their own, per code (the same kinds as archiveGaps.items, which
    has their folders). Every run asks for them again."""
    folders = {g.get("kind"): [p.get("path") for p in g.get("top_paths") or ()]
               for g in (breakdown.get("items") if isinstance(breakdown, dict) else None) or ()}
    return [_noted(i.get("kind"), "Microsoft answered these archive items with an error of their own; every run asks for them again",
                   i.get("items"), missing=i.get("items"), code=i.get("code"), innerCode=i.get("inner_code"),
                   paths=folders.get(i.get("kind"), ()), **_provider_error(i)) for i in items or () if isinstance(i, dict)]


_PART_REASON = {BACKUP: "Not read or not stored by this run; the next backup asks for these parts again",
                MICROSOFT: "Microsoft refuses these parts, or no longer has them; later backups ask for them again"}


# Reasons that say more than their side. A drive file is asked for when Microsoft lists it as changed, not by every backup.
_PART_SAYS = {
    "malware": "Microsoft flagged these files as malware and does not let them be downloaded; asked for again when they change",
    "permissions_unreadable": "The files are stored. Microsoft answered for their sharing permissions with the same server error on several "
                              "backups over at least two days; asked for again when they change",
    "too_large": "Larger than the limit of this backup (CHAT_HOSTED_CONTENT_MAX_BYTES); not stored",
    "not_supported": "This backup does not store this kind of content",
    "permission_missing": "The backup app has no permission for these parts. An administrator can grant it; later backups then read them",
    "power_bi_admin_setting": "Microsoft gives permissions and lineage only through its admin API, which is closed to the backup app. A Power BI "
                              "administrator can open it with the tenant setting \"Service principals can access read-only admin APIs\"",
    "no_download": "Microsoft lists these files but offers no download for them; asked for again when they change",
}


def _part_rows(gaps):
    """shared/capture_gaps: parts of a workload, by name."""
    rows = [_noted(kind, None, g.get("count"), missing=g.get("count"), examples=(g.get("names") or ())[:EXCLUSION_EXAMPLES],
                   **_provider_error(g)) for kind, g in sorted(gaps.items()) if isinstance(g, dict)] if isinstance(gaps, dict) else []
    return [{**row, "reason": _PART_SAYS.get(row["kind"]) or _PART_REASON.get(row["side"], "Microsoft's answer for these parts does not prove a cause; later backups ask for them again")}
            for row in rows]


def _archive_gaps(breakdown, counts):
    """ArchiveCapture.failure_breakdown as stored, each entry with its side: ours unless Microsoft refused the read."""
    def sided(entry, unit, status=None):
        side = exclusion_side(entry.get("kind"), status, owed=True, answered=bool(entry.get("providerError")))
        counts[count_key(side, entry.get("kind"), unit)] += entry.get("count") or 0
        return {**entry, "side": side}
    status = lambda f: int(f["status"]) if str(f.get("status") or "").isdigit() else None
    return {**breakdown, "items": [sided(g, "item") for g in breakdown.get("items") or () if isinstance(g, dict)],
            "folders": [sided(g, "folder", status(g)) for g in breakdown.get("folders") or () if isinstance(g, dict)]}


def snapshot_issue_details(issue: Any, attachments_skipped: Any, provider_errors: Any = None) -> Dict[str, Any]:
    """Drilldown fields from SNAPSHOT_ISSUE_SQL, including completed runs with exclusions.

    archiveGaps: ArchiveCapture.failure_breakdown as stored (already bounded: top paths per gap kind,
    10 folder groups). archiveProviderGaps: archive folders recorded as Microsoft's, any status.
    mailSourceExclusions: mailbox folders left out on purpose (Teams' copies of chats), same row form, any status.
    archiveItemErrors, attachmentLinks, groupPostAttachments, noMailbox: rows of _noted, any status. archiveItemErrors also
    has what capture_gaps names, of any workload: the screen shows that field for any workload.
    chatGaps: exact counts, chat lists capped at ISSUE_LIST_CAP with names when the run recorded them; refused chats and
    chats of another organization on any status. chatSourceExclusions counts published metadata without file bytes
    (_excluded_files). attachmentsSkipped counts missing mail attachments by reason for any status;
    attachmentsSkippedReasons is the same as rows of _noted.

    providerErrors: Microsoft's full answers of the run (``provider_errors``, extra_data's list of shared/provider_error), as
    stored, any status.

    Every entry says whose side it is on (``side``, shared/exclusion_side) and hands on Microsoft's full answer where the
    run kept one for it (providerError, stored as the record's id). exclusionSides / exclusionUnits count them, exclusionSummary is the sentence.
    """
    counts: Counter = Counter()
    out = _issue_details(issue if isinstance(issue, dict) else {}, attachments_skipped, counts)
    return {**with_full_answers(out, provider_errors), **run_summary(+counts),
            **({"providerErrors": provider_errors} if provider_errors else {})}


def exclusion_counts(stored) -> Dict[str, int]:
    """extra_data.exclusions as read back (jsonb: a dict, or its text on a raw connection)."""
    stored = json.loads(stored) if isinstance(stored, str) else stored
    return {k: int(v) for k, v in stored.items()} if isinstance(stored, dict) else {}


def run_summary(counts) -> Dict[str, Any]:
    """The run-level keys of {count_key: how many}: entries per side, the same per unit, and the sentence."""
    return {"exclusionSides": by_side(counts), "exclusionUnits": by_unit(counts),
            "exclusionSummary": summary_sentence(counts)} if counts else {}


def left_out_counts(status: str, extra: Dict[str, Any]) -> Dict[str, int]:
    """{"side|unit|reason": how many} of a settling snapshot, most first: stored as extra_data.exclusions, so that the
    Activity list can add it up without reading anything else."""
    counts: Counter = Counter()
    _issue_details(_issue_of(status, extra), extra.get("mail_attachments_skipped"), counts)
    return dict((+counts).most_common(ISSUE_LIST_CAP))


def _issue_details(issue, attachments_skipped, counts):
    out: Dict[str, Any] = {}
    excluded = issue.get("source_exclusions")
    if type(excluded) is int and excluded > 0:
        out["chatSourceExclusions"] = {"metadataOnlyItems": excluded, "fileBytesCaptured": False, **_excluded_files(issue, counts)}
    archive = issue.get("archive")
    if isinstance(archive, dict) and (archive.get("items") or archive.get("folders")):
        out["archiveGaps"] = _archive_gaps(archive, counts)
    # Archive folders Microsoft lists as gone or counts but never lists, the same on every read:
    # recorded (the run is not PARTIAL for them), read again next run (ArchiveCapture.provider_gaps).
    for key, shown in (("archive_provider_gaps", "archiveProviderGaps"), ("mail_source_exclusions", "mailSourceExclusions")):
        noted = issue.get(key)
        if isinstance(noted, dict) and noted:
            out[shown] = [{"kind": kind, "side": exclusion_side(kind, g.get("status"), g.get("code")), "reason": g.get("reason"),
                           "folders": g.get("count"), "httpStatus": g.get("status"), "code": g.get("code"),
                           "missing": g.get("missing"), "paths": g.get("paths") or [], **_provider_error(g)}
                          for kind, g in sorted(noted.items()) if isinstance(g, dict)]
            for row in out[shown]:
                counts[count_key(row["side"], row["kind"], "folder")] += row["folders"] or 0
    skipped = {k: v for k, v in attachments_skipped.items() if isinstance(v, int) and v > 0} \
        if isinstance(attachments_skipped, dict) else {}
    lost = issue.get("mail_folder_gaps")
    noted_rows = {shown: rows for shown, rows in (
        ("archiveItemErrors", _archive_item_rows(issue.get("archive_items"), archive) + _part_rows(issue.get("capture_gaps"))),
        ("mailFolderGaps", [_noted(kind, g.get("reason"), g.get("count"), paths=g.get("paths") or (), **_provider_error(g))
                            for kind, g in lost.items() if isinstance(g, dict)] if isinstance(lost, dict) else []),
        ("attachmentsSkippedReasons", [_noted(why, reason_label(why), n, missing=n) for why, n in sorted(skipped.items())]),
        ("attachmentLinks", _link_rows(issue.get("attachment_links"))),
        ("groupPostAttachments", _group_post_rows(issue.get("group_post_attachments"))),
        ("noMailbox", _no_mailbox_rows(issue.get("no_mailbox")))) if rows}
    out.update(noted_rows)
    in_gaps = {g.get("kind") for g in (out.get("archiveGaps") or {}).get("items", ())}
    for row in [row for rows in noted_rows.values() for row in rows]:
        if row["kind"] not in in_gaps:   # the same items, counted above
            counts[count_key(row["side"], row["kind"])] += row["count"] or 0
    _chat_gaps(issue, out, counts)
    if skipped:
        out["attachmentsSkipped"] = skipped
    if issue.get("status") in ("PARTIAL", "FAILED") and not any(
            key in out for key in ("archiveGaps", "mailFolderGaps")) and not (out.get("chatGaps") or {}).get("incompleteCount"):
        counts[count_key(BACKUP, "run_incomplete")] += 1   # its reason is all there is
    return out


def job_issues_sql(job_match: str) -> str:
    """One row: how many resources of the matching jobs (``job_match`` filters ``j``) left a PARTIAL or
    FAILED snapshot, and the first such resource's name and reason (failure_reason, else
    degraded_reason, else error). TM #35: a PARTIAL backup must say why."""
    order = f"({SNAPSHOT_REASON_SQL}) IS NULL, ps.created_at, ps.id"
    return ("SELECT count(DISTINCT ps.resource_id) AS issue_count, "
            f"(array_agg(r.display_name ORDER BY {order}))[1] AS issue_name, "
            f"(array_agg({SNAPSHOT_REASON_SQL} ORDER BY {order}))[1] AS issue_reason "
            "FROM snapshots ps JOIN jobs j ON j.id = ps.job_id JOIN resources r ON r.id = ps.resource_id "
            f"WHERE ps.status::text IN ('PARTIAL','FAILED') AND {job_match}")


def archive_backup_enabled() -> bool:
    """Whether Online Archive backup is on (default ON — mirrors
    archive_graph). Gates USER_ARCHIVE in both the batch DISPLAY rollup and the
    FINALIZER leaf set so the flag is safely reversible: off → archive is
    dropped from what a batch waits on, so no batch pins to In Progress on
    archive snapshots that were never dispatched."""
    import os as _os
    return _os.getenv("ARCHIVE_BACKUP_ENABLED", "true").strip().lower() in (
        "1", "true", "yes", "on",
    )


def _withheld_children_cte(cte_name: str, spec_key: str, comment: str) -> str:
    """SQL for one "the dispatcher DECLARED these resources withheld" CTE.

    The rollup has to tell two indistinguishable things apart:

      * a Tier-2 child whose fan-out was LOST — real data was never
        captured, the operator must see it; and
      * a child the dispatcher deliberately held back this cycle — the
        next tick picks it up, nothing is missing.

    The only safe discriminator is a RECORDED FACT written by the
    dispatcher at dispatch time. Inferring the hold from job coverage +
    timing was tried and rejected on 2026-08-11: measured over full prod
    history, 597 (batch, resource) pairs matched a "some other job
    covered this resource around then" heuristic, but 452 of them (76 %)
    had NO snapshot from the covering job and 331 of those covering jobs
    had FAILED. Erasing those children from missing_t2 would have turned
    batches that never captured the data into a clean "Done" — strictly
    worse than the cosmetic phantom it set out to fix.

    Two defences so a bad row can never take down the rollup for EVERY
    other batch (same posture as the stale-snapshot sweep's
    failure_state handling):
      * jsonb_typeof — j.spec is plain JSON; a scalar or object value
        makes jsonb_array_elements raise.
      * UUID shape filter before the cast — a non-UUID string would
        raise on ::uuid.

    Absent key ⇒ zero rows ⇒ ``fanout`` still counts the child as
    missing, i.e. EXACTLY today's behaviour for every batch dispatched
    before the writer shipped. Never "expect nothing".

    The scheduler stamps the SAME list on every job of a batch, so the
    lists are collapsed to one per (batch, list) BEFORE unnesting. TM's
    30 days: 2,289 jobs x ~86 ids = 197,868 elements, 5.4 s when every
    element also re-read the job's spec (catalogue #20).
    """
    ids = f"COALESCE((j.spec->'{spec_key}')::jsonb, '[]'::jsonb)"
    return f"""
    {cte_name} AS (
{comment}
        SELECT DISTINCT
            w.batch_id,
            (d.value #>> '{{}}')::uuid AS child_resource_id
        FROM (
            SELECT DISTINCT
                j.batch_key AS batch_id,
                CASE WHEN jsonb_typeof({ids}) = 'array' THEN {ids}
                     ELSE '[]'::jsonb END AS ids
            FROM filtered_jobs j
        ) w
        CROSS JOIN LATERAL jsonb_array_elements(w.ids) AS d(value)
        WHERE (d.value #>> '{{}}') ~*
              '^[0-9a-f]{{8}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{4}}-[0-9a-f]{{12}}$'
    )"""


# The withhold REASONS are stamped under separate spec keys and read
# by separate CTEs on purpose. Conflating them into one list would lose
# the information an operator needs to answer "why did this resource not
# run this cycle?" — a concurrency-cap deferral is a capacity signal
# (raise max_concurrent_backups), an overlap hold is a duration signal
# (the previous cycle is still walking that resource).
_DEFERRED_COMMENT = """\
        -- Children the backup-scheduler's max_concurrent_backups cap
        -- DELIBERATELY held back this cycle (spec.deferred_resource_ids,
        -- stamped on every job in the batch).
        --
        -- Without this, a deferral is indistinguishable from a LOST
        -- fan-out: the child exists and is dispatchable, so expected_t2
        -- wants it, but no job ever carried it — missing_t2 > 0 wedges
        -- the row at "In Progress" for the whole 48h batch_recent
        -- horizon even though every job and snapshot already settled.
        -- That produced the ghost "previous run still going" row the
        -- operator hit on 2026-08-05 (Gold, Aug 4 02:07 UTC: the cap
        -- trimmed exactly one resource — John Lucas USER_MAIL — because
        -- Gold has 50 resources and a cap of 50, and one in-flight job
        -- dropped the budget to 49)."""

_OVERLAP_HELD_COMMENT = """\
        -- Children the backup-scheduler's run-overlap guard DELIBERATELY
        -- withheld this cycle (spec.overlap_held_resource_ids, stamped on
        -- every job in the batch by dispatch_backups_for_policy).
        --
        -- Same failure mode as the concurrency cap above, different
        -- cause: partition_overlap_holds drops any resource that still
        -- has a backup in flight from the PREVIOUS cycle. Measured on
        -- prod 2026-08-11, batch 667734c3 (Gold, 10:07 UTC): all 8 jobs
        -- COMPLETED, 0 pending snapshots, 0 pending partitions — and
        -- missing_t2 = 7. The 7 were the scope users' USER_CHATS
        -- children, withheld because the 02:07 cycle still held them
        -- ("held 10 busy resource(s) and dispatched 40"). Those chats
        -- were dispatched under a DIFFERENT batch_id at the 18:07 tick
        -- (batch 2123e84f, 8 USER_CHATS snapshots), so batch 667734c3
        -- could never go terminal and its Activity row read
        -- "BACKUP · In Progress · 15 %" forever."""


_SLA_SKIPPED_COMMENT = """\
        -- Children whose workload the batch's SLA policy DISABLES
        -- (spec.sla_skipped_resource_ids: the scheduler's / job-service's
        -- policy-flag filter, audited as BACKUP_SKIPPED_SLA_SCOPE). They
        -- are never dispatched, so expecting them wedged the row at
        -- "In Progress 95 %" for the whole 48h horizon (Railway 2026-11:
        -- Silver, no Online archives, user with a USER_ARCHIVE child).
        -- Driven off the recorded list, not type names, so any custom SLA
        -- with any workload flag off is covered."""


_JOB_WINDOW_SQL = """(CAST(:tid AS UUID) IS NULL OR j.tenant_id = CAST(:tid AS UUID))
          AND (CAST(:start_date AS TIMESTAMP) IS NULL OR j.created_at >= CAST(:start_date AS TIMESTAMP))
          AND (CAST(:end_date   AS TIMESTAMP) IS NULL OR j.created_at <= CAST(:end_date AS TIMESTAMP))"""


def build_batch_keys_query(*, tenant_id: Optional[str], start_date: Optional[str], end_date: Optional[str],
                           limit: int) -> Any:
    """The newest ``limit`` batches (batch_id, started_at) of build_batch_rollup_query without any of their
    details: enough to count and order the feed, so that details are read for the shown page only."""
    return text(f"""
        SELECT COALESCE(j.spec->>'batch_id', j.id::text) AS batch_id, MIN(j.created_at) AS started_at
          FROM jobs j
         WHERE {_JOB_WINDOW_SQL} AND j.type = 'BACKUP'
         GROUP BY 1, j.tenant_id
         ORDER BY 2 DESC NULLS LAST
         LIMIT :limit
    """).bindparams(tid=tenant_id, start_date=start_date, end_date=end_date, limit=limit)


def is_uuid(value: str) -> bool:
    try:
        UUID(value)
        return True
    except ValueError:
        return False


def _batches_filter_sql(batch_ids) -> str:
    """Only the jobs of ``batch_ids``, found through ix_jobs_spec_batch_id or, for a job that is its own batch, its id."""
    if batch_ids is None:
        return ""
    return """AND (COALESCE(j.spec::jsonb->>'batch_id', '') = ANY(CAST(:batch_ids AS text[]))
               OR j.id = ANY(CAST(:batch_uuids AS uuid[])))
          AND COALESCE(j.spec->>'batch_id', j.id::text) = ANY(CAST(:batch_ids AS text[]))"""


def build_batch_rollup_query(
    *,
    tenant_id: Optional[str],
    start_date: Optional[str],
    end_date: Optional[str],
    operation: Optional[str],
    size: int,
    offset: int,
    batch_ids: Optional[List[str]] = None,
) -> Any:
    """Build the single CTE-driven query that returns one row per batch,
    of all batches or of ``batch_ids`` only.

    Returns a SQLAlchemy ``text()`` clause with named bind params:
        :tid, :start_date, :end_date, :op, :size, :off

    Output columns (one row per batch):
        batch_id, tenant_id, started_at, jobs_max_completed_at,
        snaps_max_completed_at, parts_max_completed_at,
        job_ids (uuid[]), entra_user_count, total_resource_count,
        bytes_added, items_added, all_jobs_terminal, any_cancelled,
        any_job_failed, snap_total, snap_done, snap_partial,
        snap_failed, snap_pending, parts_pending, missing_t2

    Performance: relies on existing indexes ``ix_jobs_tenant_started``,
    ``ix_snapshots_job_id``, ``ix_snapshot_partitions_snapshot``.
    Measured at ~80 ms on a 10 k-job tenant in similar audit-service
    aggregate queries.
    """
    # Online Archive (USER_ARCHIVE) counts toward batch completion only WHILE
    # archive backup is enabled. Gating the EXPECTED / terminal type-list on the
    # flag at query-BUILD time is what makes the flag safely reversible: turn it
    # off and archive silently drops out of "expected", so an in-flight batch
    # never pins to In Progress waiting on archive snapshots that will never come
    # (archive resources persist once discovered, so an unconditional add would
    # hang the batch forever). Default ON — matches archive_graph's default and
    # the operator's intent to always back up archives.
    _t2_types = ["USER_MAIL", "USER_ONEDRIVE", "USER_CHATS", "USER_CALENDAR", "USER_CONTACTS"]
    if archive_backup_enabled():
        _t2_types.append("USER_ARCHIVE")
    t2_types_sql = ", ".join(f"'{t}'" for t in _t2_types)

    # Compare the enum column directly against an enum literal.
    #
    # This used to be ``AND j.type::text = :op``. Casting the COLUMN to text
    # is non-sargable against idx_jobs_tenant_type_status, and it also throws
    # away the planner's selectivity estimate for filtered_jobs — the ~10
    # materialized CTEs below then plan on rows=1 and nest-loop, which is
    # exactly the O(N^2) rescan the page-cap comment further down describes.
    # Measured on prod 2026-08-13, same query, only this predicate differing:
    #   operation=None   cap=200 -> 0.25s
    #   operation=BACKUP cap=20  -> 2.68s
    #   operation=BACKUP cap=200 -> >60s (statement timeout)
    # /api/v1/activity held a connection per request for 70+ min until the
    # 40+40 pool exhausted and every audit endpoint 500'd.
    #
    # The value is inlined rather than bound because a bound parameter would
    # need an explicit ``CAST(:op AS jobtype)``, hardcoding the Postgres enum
    # type name into shared SQL. Inlining is safe ONLY because the value is
    # allow-listed against JobType first — never relax that check.
    op_filter = ""
    if operation:
        op = str(operation).strip().upper()
        if op not in _ALLOWED_OPERATIONS:
            raise ValueError(
                f"unknown operation {operation!r}; "
                f"expected one of {sorted(_ALLOWED_OPERATIONS)}"
            )
        op_filter = f"AND j.type = '{op}'"
    # One generator for every withhold reason: the CTEs are structurally
    # identical and a hand-copied second one is exactly how the jsonb_typeof
    # guard would silently go missing from the newer of the two.
    withheld_ctes = ",".join((
        _withheld_children_cte(
            "deferred_t2", "deferred_resource_ids", _DEFERRED_COMMENT,
        ),
        _withheld_children_cte(
            "overlap_held_t2", "overlap_held_resource_ids",
            _OVERLAP_HELD_COMMENT,
        ),
        _withheld_children_cte(
            "sla_skipped_t2", "sla_skipped_resource_ids",
            _SLA_SKIPPED_COMMENT,
        ),
    ))
    sql = f"""
    WITH filtered_jobs AS (
        -- batch_key is computed HERE, once per job. Every CTE that unnests
        -- an array per job used to recompute it per element, re-detoasting
        -- and re-parsing the whole json spec each time (catalogue #20).
        SELECT j.*, COALESCE(j.spec->>'batch_id', j.id::text) AS batch_key
        FROM jobs j
        WHERE {_JOB_WINDOW_SQL}
          {op_filter} {_batches_filter_sql(batch_ids)}
          AND j.type = 'BACKUP'
    ),
    batches_all AS (
        SELECT
            j.batch_key                                            AS batch_id,
            j.tenant_id                                            AS tenant_id,
            MIN(j.created_at)                                      AS started_at,
            MAX(j.completed_at)                                    AS jobs_max_completed_at,
            ARRAY_AGG(j.id ORDER BY j.created_at)                  AS job_ids,
            BOOL_OR(j.status::text = 'CANCELLED' AND NOT {_STARTED_AGAIN}) AS any_cancelled,
            COUNT(*) FILTER (WHERE j.status::text = 'PARTIAL') AS partial_jobs,
            COUNT(*) FILTER (WHERE j.status::text = 'FAILED') AS failed_jobs,
            BOOL_OR(j.status::text = 'FAILED')                     AS any_job_failed,
            BOOL_OR(j.status::text IN ('COMPLETED','PARTIAL'))     AS any_job_completed,
            BOOL_AND(j.status::text IN ('COMPLETED','PARTIAL','FAILED','CANCELLED'))
                                                                    AS all_jobs_terminal,
            -- For non-bulk single-Job batches (no batch_resource_ids),
            -- carry through job.resource_id so we can resolve a real
            -- display name instead of falling back to "Bulk Operation".
            -- COUNT()=1 + MIN()=MAX() guarantees single Job.
            COUNT(*)                                               AS job_count,
            -- PG has no MIN/MAX for uuid; array_agg + [1] pulls the
            -- single resource_id when job_count=1.
            (ARRAY_AGG(j.resource_id))[1]                          AS single_resource_id,
            -- Any Job in this batch fired by the anomaly-detector
            -- "preemptive" sweep? Used to relabel the Activity row so
            -- the operator sees "Preemptive — <resource>" instead of
            -- a generic "1 resource Done" that looks like a phantom
            -- duplicate of their manual click.
            BOOL_OR(j.spec->>'triggered_by' = 'PREEMPTIVE')        AS any_preemptive,
            -- Did Tier-2 fan-out actually spawn for this batch? Feeds
            -- the derive's past-horizon missing_t2 arbitration: absent
            -- Tier-2 jobs + expected children = the fan-out trigger was
            -- lost (visible warning), whereas present Tier-2 jobs +
            -- missing children = expectation drift from later resource
            -- status changes (ignore).
            BOOL_OR(COALESCE(j.spec->>'tier2', 'false') = 'true')  AS any_tier2_jobs
        FROM filtered_jobs j
        GROUP BY 1, 2
    ),
    batches AS (
        -- Page-scoped cap (2026-07-13 perf fix). The final SELECT joins
        -- ~10 materialized CTEs on batch_id; CTE stats are opaque to the
        -- planner (rows=1 estimates) so it nests loops — O(N^2) CTE
        -- rescans across ALL history: 79s at 475 batches, growing with
        -- every scheduled job. Downstream CTEs only ever contribute to
        -- rows the final LIMIT/OFFSET keeps, so restricting to the
        -- newest size+offset batches here is semantics-preserving and
        -- makes the whole rollup O(page).
        SELECT * FROM batches_all
        ORDER BY started_at DESC NULLS LAST
        LIMIT :batch_cap
    ),
    batch_res AS (
        -- Flatten batch_resource_ids per batch via lateral unnest.
        -- Avoids ARRAY_AGG(uuid[]) which fails on jagged arrays and
        -- the unnest(uuid[][]) → scalar gotcha. NULLs coalesced to
        -- empty array so the LATERAL stays safe.
        SELECT
            j.batch_key AS batch_id,
            COALESCE(
                ARRAY_AGG(DISTINCT bid) FILTER (WHERE bid IS NOT NULL),
                ARRAY[]::uuid[]
            ) AS all_res_ids
        FROM filtered_jobs j
        LEFT JOIN LATERAL unnest(COALESCE(j.batch_resource_ids, ARRAY[]::uuid[])) AS bid ON TRUE
        GROUP BY 1
    ),
    single_res AS (
        -- A batch is "single-resource" if either (a) the only Job in
        -- it carries a non-NULL j.resource_id, OR (b) the only Job is
        -- a BATCH-shape row whose batch_resource_ids has exactly one
        -- entry (the preemptive / per-resource trigger-bulk shape).
        -- Without the (b) branch, single-element batch rows displayed
        -- "1 resource" instead of the real resource name (the 2026-
        -- 05-15 PREEMPTIVE phantom-duplicate symptom).
        SELECT
            b.batch_id,
            r.display_name AS single_resource_name,
            r.type::text   AS single_resource_type
        FROM batches b
        LEFT JOIN batch_res br ON br.batch_id = b.batch_id
        LEFT JOIN resources r ON r.id = COALESCE(
            b.single_resource_id,
            CASE
                WHEN b.job_count = 1
                 AND COALESCE(array_length(br.all_res_ids, 1), 0) = 1
                THEN br.all_res_ids[1]
            END
        )
        WHERE b.job_count = 1
    ),
    snap_roll AS (
        -- `skipped_concurrent` placeholders are NOT successes.
        --
        -- backup-worker's cross-job concurrency guard writes a 0-item
        -- snapshot with status=COMPLETED when another job already holds
        -- a live lease on the resource. Counting those as done makes a
        -- resource that captured NOTHING read green — and the failure
        -- mode that produces them is exactly the one where you most need
        -- the truth: a partition stranded IN_PROGRESS renews its lease
        -- forever, so every subsequent cycle for that resource is a
        -- placeholder (2026-08-17, `Chats — Corp_Esplanade`).
        --
        -- retention_cleanup.py:202, dr-replication-worker/main.py:300,
        -- the restore-point filter and the scheduler all already reject
        -- them; this rollup was the last consumer that did not.
        --
        -- Deliberately counted as a THIRD category rather than folded
        -- into failed: nothing is broken, the work was legitimately
        -- deferred. But it is not progress, so it must not inflate
        -- snap_done. NB `extra_data` is json, not jsonb: it is parsed
        -- once per snapshot (e.doc; OFFSET 0 keeps the subquery from
        -- being inlined into every use), which pays for left_out_sql.
        SELECT
            b.batch_id,
            COUNT(s.id) FILTER (WHERE NOT g.made_good)              AS snap_total,
            COUNT(*) FILTER (
                WHERE s.status::text = 'COMPLETED'
                  AND {pending_copy_sql(snapshot_expr='s.id')}
                  AND COALESCE(e.doc->>'skipped_concurrent', 'false') <> 'true'
            )                                                       AS snap_done,
            COUNT(*) FILTER (
                WHERE COALESCE(e.doc->>'skipped_concurrent', 'false') = 'true'
            )                                                       AS snap_skipped,
            {PARTIAL_REASON_SQL.replace('s.extra_data', 'e.doc').replace('(WHERE ', '(WHERE NOT g.made_good AND ')},
            COUNT(*) FILTER (WHERE s.status::text = 'PARTIAL' AND NOT g.made_good) AS snap_partial,
            -- Stopped by a cancel is not failed; what it had stored is deleted.
            COUNT(*) FILTER (WHERE s.status::text = 'FAILED' AND NOT g.made_good
                               AND e.doc->>'cancelled_at' IS NULL)  AS snap_failed,
            COUNT(*) FILTER (WHERE s.status::text IN ('QUEUED','IN_PROGRESS')
                                  OR NOT ({pending_copy_sql(snapshot_expr='s.id')}))
                                                                    AS snap_pending,
            MAX(s.completed_at)                                     AS snaps_max_completed_at,
            COALESCE(SUM(s.bytes_added)
                FILTER (WHERE e.doc->>'cancelled_at' IS NULL), 0)   AS bytes_added,
            COALESCE(SUM(s.item_count), 0)                          AS items_added,
            COUNT(DISTINCT s.resource_id) FILTER (
                WHERE s.status::text IN ('COMPLETED','PARTIAL','FAILED') AND NOT g.made_good
                  AND {left_out_sql('e.doc')}
            )                                                       AS exclusion_count,
            ARRAY_AGG(e.doc->'exclusions') FILTER (
                WHERE s.status::text IN ('COMPLETED','PARTIAL','FAILED') AND NOT g.made_good
                  AND jsonb_typeof(e.doc->'exclusions') = 'object'
            )                                                       AS exclusion_notes
        FROM batches b
        LEFT JOIN snapshots s ON s.job_id = ANY(b.job_ids)
        LEFT JOIN LATERAL (SELECT s.extra_data::jsonb AS doc OFFSET 0) e ON TRUE
        -- An incomplete attempt whose resource a later job or retry of this same run backed up completely is no
        -- incomplete backup: the drilldown shows the later one. CASE: only incomplete rows pay for the lookup.
        LEFT JOIN LATERAL (SELECT CASE WHEN s.status::text IN ('PARTIAL','FAILED') THEN EXISTS (
            SELECT 1 FROM snapshots good
             WHERE good.resource_id = s.resource_id AND good.created_at > s.created_at
               AND good.job_id = ANY(b.job_ids) AND good.status::text = 'COMPLETED'
               AND COALESCE(good.extra_data->>'skipped_concurrent', 'false') <> 'true'
            ) ELSE false END AS made_good OFFSET 0) g ON TRUE
        GROUP BY 1
    ),
    parts_roll AS (
        SELECT
            b.batch_id,
            COUNT(*) FILTER (WHERE sp.status::text NOT IN ('COMPLETED','FAILED'))
                                                                    AS parts_pending,
            MAX(sp.completed_at)                                    AS parts_max_completed_at,
            BOOL_AND(sp.partition_type = 'ONEDRIVE_FILES')            AS capture_is_onedrive,
            BOOL_OR(sp.payload->'onedrive_capture_progress'->>'version' = '1')
                                                                    AS capture_progress_known,
            COALESCE(SUM(sp.total_bytes_est), 0)                     AS capture_expected_bytes,
            COALESCE(SUM(sp.total_files), 0)                         AS capture_expected_files,
            COALESCE(SUM(COALESCE(
                (sp.payload->'onedrive_capture_progress'->>'bytes')::bigint,
                sp.bytes_uploaded, 0)), 0)                          AS capture_bytes,
            COALESCE(SUM(COALESCE(
                (sp.payload->'onedrive_capture_progress'->>'files')::bigint,
                sp.files_uploaded, 0)), 0)                          AS capture_files
        FROM batches b
        LEFT JOIN snapshot_partitions sp ON sp.job_id = ANY(b.job_ids)
        GROUP BY 1
    ),
    tier1_scope AS (
        -- The CLICK-TIME scope: batch_resource_ids of the Tier-1 jobs
        -- in this batch (spec.tier2 missing or 'false'). Stable across
        -- polls because Tier-1 jobs aren't recreated and their
        -- batch_resource_ids never mutate after insert. This is what
        -- ``progress denominator`` must be derived from — using the
        -- growing union of all jobs' resource_ids gives a denominator
        -- that drops when Tier-2 jobs land, producing the visible
        -- progress-bar bounce (2026-05-15 incident: "16 % → 90 % →
        -- 30 % → 99 %"). For a Tier-2-only batch (no Tier-1 job —
        -- e.g. PREEMPTIVE single-resource), scope_ids is empty; the
        -- ``total_expected`` CTE below falls back to all_res_ids.
        SELECT
            j.batch_key AS batch_id,
            COALESCE(
                ARRAY_AGG(DISTINCT bid) FILTER (WHERE bid IS NOT NULL),
                ARRAY[]::uuid[]
            ) AS scope_ids
        FROM filtered_jobs j
        LEFT JOIN LATERAL unnest(COALESCE(j.batch_resource_ids, ARRAY[]::uuid[])) AS bid ON TRUE
        WHERE COALESCE(j.spec->>'tier2', 'false') = 'false'
        GROUP BY 1
    ),
    expected_t2 AS (
        -- Per batch, the Cartesian product of (ENTRA_USERs in the
        -- Tier-1 scope) × (their Tier-2 child resources from
        -- ``resources.parent_resource_id``). One row per (batch,
        -- child) tells us which Tier-2 children we EXPECT to see
        -- regardless of whether the Tier-2 Jobs have spawned yet.
        -- Joining against ``tier1_scope`` (not ``batch_res``) keeps
        -- this count stable as Tier-2 jobs land — those add USER_*
        -- ids to ``batch_res.all_res_ids`` but never to the Tier-1
        -- scope, so the expected-child set doesn't drift.
        SELECT
            ts.batch_id,
            r2.id AS child_resource_id
        FROM tier1_scope ts
        JOIN batches b ON b.batch_id = ts.batch_id
        CROSS JOIN LATERAL unnest(ts.scope_ids) AS bid
        JOIN resources r1 ON r1.id = bid AND r1.type::text = 'ENTRA_USER'
        JOIN resources r2 ON r2.parent_resource_id = r1.id
                         AND r2.type::text IN ({t2_types_sql})
                         AND COALESCE(
                             (r2.metadata->>'license_missing')::boolean,
                             false
                         ) = false
                         -- Only children the scheduler will actually
                         -- dispatch (mirrors backup-scheduler's
                         -- ResourceStatus.in_([DISCOVERED, ACTIVE]) and
                         -- its INACCESSIBLE/SUSPENDED/PENDING_DELETION
                         -- refusal). Unlicensed identity accounts get
                         -- INACCESSIBLE USER_CHATS/USER_ONEDRIVE children
                         -- from discovery; expecting those wedges every
                         -- batch containing the parent at "In Progress"
                         -- forever — including retroactively, because
                         -- expectations are computed against the current
                         -- resources table.
                         AND r2.status::text IN ('DISCOVERED', 'ACTIVE')
                         -- ...and only children that EXISTED when the
                         -- batch was dispatched. Expectations are
                         -- evaluated against the current resources
                         -- table, so a later discovery run that adds
                         -- children under a user retroactively wedges
                         -- every finished batch containing that user
                         -- (2026-07-14 18:07 batch vs children created
                         -- 23:38). Children discovered mid-run by
                         -- Tier-2 gap-fill get Jobs immediately (they
                         -- land in the observed set below) and the
                         -- discovery_pending gate covers the insert→job
                         -- window, so excluding them here is safe.
                         AND r2.created_at <= b.started_at + INTERVAL '5 minutes'
    ),
    license_skip AS (
        SELECT ts.batch_id, COUNT(*) AS skipped_no_license
        FROM tier1_scope ts
        JOIN batches b ON b.batch_id = ts.batch_id
        CROSS JOIN LATERAL unnest(ts.scope_ids) AS bid
        JOIN resources r1 ON r1.id = bid AND r1.type::text = 'ENTRA_USER'
        JOIN resources r2 ON r2.parent_resource_id = r1.id
                         AND r2.type::text IN (
                             'USER_MAIL', 'USER_ONEDRIVE', 'USER_CHATS',
                             'USER_CALENDAR', 'USER_CONTACTS')
                         AND COALESCE(
                             (r2.metadata->>'license_missing')::boolean,
                             false
                         ) = true
                         AND r2.created_at <= b.started_at + INTERVAL '5 minutes'
        GROUP BY 1
    ),
    {withheld_ctes},
    observed_t2 AS (
        SELECT DISTINCT
            br.batch_id,
            bid AS child_resource_id
        FROM batch_res br
        CROSS JOIN LATERAL unnest(br.all_res_ids) AS bid
    ),
    fanout AS (
        -- A child counts as MISSING only when no job carried it AND no
        -- dispatcher recorded withholding it. All withhold reasons are
        -- recorded facts (see _withheld_children_cte); neither is
        -- inferred from coverage or timing.
        --
        -- EXCEPT, not three LEFT JOINs: the planner estimates expected_t2 at
        -- 1 row and nest-looped the joins, comparing every expected child
        -- with every observed one (66M comparisons, 5.5 s on TM's 30 days,
        -- quadratic in history). Set difference is hashed. Same count:
        -- expected_t2 holds each (batch, child) once, and a batch with no
        -- missing child has no row here, which the final SELECT reads as 0.
        SELECT batch_id, COUNT(*) AS missing_t2
        FROM (
            SELECT batch_id, child_resource_id FROM expected_t2
            EXCEPT SELECT batch_id, child_resource_id FROM observed_t2
            EXCEPT SELECT batch_id, child_resource_id FROM deferred_t2
            EXCEPT SELECT batch_id, child_resource_id FROM overlap_held_t2
            EXCEPT SELECT batch_id, child_resource_id FROM sla_skipped_t2
        ) missing
        GROUP BY 1
    ),
    entra_count AS (
        SELECT
            br.batch_id,
            COUNT(*) FILTER (WHERE r.type::text = 'ENTRA_USER') AS entra_user_count,
            COUNT(*)                                            AS total_resource_count
        FROM batch_res br
        CROSS JOIN LATERAL unnest(br.all_res_ids) AS bid
        LEFT JOIN resources r ON r.id = bid
        GROUP BY 1
    ),
    -- When a batch targets exactly one ENTRA_USER, pull that user's
    -- display_name so the Activity row shows "Hemant Singh" instead of
    -- "1 user". Multi-user batches fall through to the "N users" label.
    entra_one AS (
        SELECT
            br.batch_id,
            (ARRAY_AGG(r.display_name))[1] AS entra_user_name
        FROM batch_res br
        CROSS JOIN LATERAL unnest(br.all_res_ids) AS bid
        JOIN resources r ON r.id = bid AND r.type::text = 'ENTRA_USER'
        GROUP BY 1
        HAVING COUNT(*) = 1
    ),
    tier1_users AS (
        -- The ENTRA_USER members of the click-time scope — i.e. the
        -- Tier-1 progress DENOMINATOR, in the same unit as the
        -- numerator.
        --
        -- 2026-08-11: tier1_total used to be
        -- ``COALESCE(array_length(ts.scope_ids,1),0)`` — the click-time
        -- SCOPE RESOURCE count — while tier1_terminal counted only
        -- ENTRA_USER snapshots. Different units. On the scheduled path
        -- the scope is the whole policy (Gold: 50 resources = 7
        -- ENTRA_USER + 8 USER_MAIL + 8 USER_CALENDAR + 8 USER_CONTACTS
        -- + 8 USER_CHATS + 6 USER_ONEDRIVE + 2 SHAREPOINT_SITE + 1
        -- USER_ARCHIVE + 1 ROOM_MAILBOX + 1 ENTRA_GROUP), so the
        -- fraction was 7/50 forever — it could not reach 1.0 even with
        -- every user done.
        SELECT ts.batch_id, COUNT(*) AS users_total
        FROM tier1_scope ts
        JOIN batches b ON b.batch_id = ts.batch_id
        CROSS JOIN LATERAL unnest(ts.scope_ids) AS bid
        JOIN resources r ON r.id = bid AND r.type::text = 'ENTRA_USER'
        GROUP BY 1
    ),
    tier2_content AS (
        -- The CONTENT expectation: every NON-ENTRA_USER resource in the
        -- click-time scope, UNIONed with every expected Tier-2 child.
        --
        -- UNION, not "+": the two overlap. On the UI click path the
        -- scope is users only and the children are disjoint from it; on
        -- the SCHEDULED path the children are policy-assigned resources
        -- and are dispatched IN the scope, so adding the two double-
        -- counts (that is why ``total_expected`` reads 84 for a Gold
        -- batch that really has 50 distinct resources).
        --
        -- Non-user scope members (SHAREPOINT_SITE, ROOM_MAILBOX,
        -- ENTRA_GROUP, POWER_BI …) belong here too: they are real
        -- content work, and the old USER_*-only type list left them out
        -- of BOTH tiers, so a SharePoint-heavy batch could never move
        -- the bar at all.
        SELECT batch_id, COUNT(*) AS content_total
        FROM (
            SELECT ts.batch_id, bid AS rid
              FROM tier1_scope ts
              JOIN batches b ON b.batch_id = ts.batch_id
              CROSS JOIN LATERAL unnest(ts.scope_ids) AS bid
              JOIN resources r ON r.id = bid
                              AND r.type::text <> 'ENTRA_USER'
            UNION
            SELECT e.batch_id, e.child_resource_id FROM expected_t2 e
        ) u
        GROUP BY 1
    ),
    tier_split AS (
        -- Split per-batch progress by tier so ``shape_batch_row`` can
        -- weight the bar (Tier-1 = 10 %, Tier-2 = 90 %). Tier-1 =
        -- ENTRA_USER identity metadata (~1 KB); Tier-2 = the heavy
        -- content workloads.
        --
        -- Both tiers are counted in DISTINCT RESOURCES, matching their
        -- denominators. Counting snapshot ROWS overcounts a resource the
        -- worker retried, which is how the numerator used to be able to
        -- outrun the denominator (2026-05-16: denom 45, terminal 68).
        --
        -- Monotonicity (the 2026-05-15 "16 % → 90 % → 30 % → 99 %"
        -- incident) holds because every input only grows during a
        -- healthy run: scope_ids never mutates after insert, expected_t2
        -- is pinned to children that existed at dispatch, and a resource
        -- that has a terminal snapshot keeps it.
        SELECT
            b.batch_id,
            COALESCE(u.users_total, 0)                     AS tier1_total,
            COUNT(DISTINCT s.resource_id) FILTER (
                WHERE r.type::text = 'ENTRA_USER'
                  AND s.status::text IN ('COMPLETED','PARTIAL','FAILED','SKIPPED')
            )                                              AS tier1_terminal,
            -- Tier-2 denominator: must always be ≥ the numerator so the
            -- fraction can't exceed 1.0.
            --   * content_total        — the real expectation.
            --   * users_total * 5      — pre-discovery floor. Between
            --     Tier-1 completion and Tier-2 discovery the real
            --     expectation is 0; without the floor tier2_total would
            --     be 0, shape_batch_row would take the Tier-1-only
            --     branch, the bar would read 100 % and then collapse
            --     when the children land. 5 = the canonical per-user
            --     workload count (mail/onedrive/chats/calendar/
            --     contacts). NOTE the multiplier is per USER now — it
            --     used to be per SCOPE RESOURCE, which on Gold made the
            --     floor 50×5 = 250 against ~39 real children and pinned
            --     the bar at 15 % (2026-08-11 RCA).
            --   * observed distinct non-ENTRA_USER resources — the
            --     worker can spawn more Tier-2 work than expected
            --     (extra OneDrives, shared mailboxes, mid-run gap-fill
            --     children). Counting resources that have ANY snapshot
            --     (not just terminal ones) keeps the bar from reading
            --     100 % while such a resource is still in flight.
            GREATEST(
                COALESCE(c.content_total, 0),
                GREATEST(
                    COALESCE(u.users_total, 0) * 5
                    - COALESCE(ls.skipped_no_license, 0),
                    0
                ),
                COUNT(DISTINCT s.resource_id) FILTER (
                    WHERE r.type IS NOT NULL
                      AND r.type::text <> 'ENTRA_USER'
                )
            )                                              AS tier2_total,
            -- Every non-ENTRA_USER resource with a terminal snapshot in
            -- this batch. Type-list-free on purpose: the old explicit
            -- list had to be edited every time a workload was added
            -- (USER_ARCHIVE was bolted on exactly that way) and silently
            -- under-counted anything not on it.
            COUNT(DISTINCT s.resource_id) FILTER (
                WHERE r.type IS NOT NULL
                  AND r.type::text <> 'ENTRA_USER'
                  AND s.status::text IN ('COMPLETED','PARTIAL','FAILED','SKIPPED')
            )                                              AS tier2_terminal
        FROM batches b
        LEFT JOIN tier1_users   u ON u.batch_id = b.batch_id
        LEFT JOIN tier2_content c ON c.batch_id = b.batch_id
        LEFT JOIN license_skip ls ON ls.batch_id = b.batch_id
        LEFT JOIN snapshots s    ON s.job_id = ANY(b.job_ids)
        LEFT JOIN resources r    ON r.id = s.resource_id
        GROUP BY b.batch_id, u.users_total, c.content_total, ls.skipped_no_license
    ),
    total_expected AS (
        -- Stable progress denominator. Computed from click-time scope
        -- so it doesn't drift as Tier-2 jobs land:
        --   |tier1_scope.scope_ids|  (the Tier-1 ENTRA_USER snapshots
        --                             we expect to produce)
        -- + COUNT(expected_t2)      (the Tier-2 child snapshots we
        --                             expect per ENTRA_USER × workload)
        -- For Tier-2-only batches (no Tier-1 job — e.g. PREEMPTIVE
        -- single-resource), tier1_scope is empty and the fallback in
        -- ``shape_batch_row`` uses snap_total instead. See
        -- docs/superpowers/specs/2026-05-15-activity-batch-rollup-design.md.
        SELECT
            b.batch_id,
            COALESCE(array_length(ts.scope_ids, 1), 0)
            + COALESCE((SELECT COUNT(*) FROM expected_t2 e WHERE e.batch_id = b.batch_id), 0)
              AS expected_count
        FROM batches b
        LEFT JOIN tier1_scope ts ON ts.batch_id = b.batch_id
    ),
    discovery_pending_cte AS (
        -- Tier-2 gap-fill discovery state. ``batch_pending_users`` is
        -- populated at click time by job_service for every ENTRA_USER
        -- in the batch; each row's ``state`` tracks the per-user
        -- progress through Tier-2 discovery:
        --   WAITING_DISCOVERY → discovery still running
        --   NO_CONTENT         → user has no Tier-2 children
        --   DISCOVERY_FAILED   → discovery errored (treated terminal)
        --   BACKUP_ENQUEUED    → discovery complete, Tier-2 jobs spawned
        -- If *any* user is still WAITING_DISCOVERY, the batch cannot
        -- yet declare its child-set "known" — so the rollup must say
        -- "In Progress" regardless of whatever current children show
        -- up in the resources table. This is the fix for the 2026-05-16
        -- "Done → In Progress → Done" flicker.
        --
        -- Legacy/single-resource batches (no batch_pending_users rows)
        -- correctly evaluate to FALSE because EXISTS returns false on
        -- an empty set — they keep the pre-existing missing_t2-only
        -- behaviour.
        --
        -- Cast b.batch_id (text) → uuid for the JOIN. Wrapped in a
        -- subquery so a malformed batch_id (single-Job legacy job id
        -- that didn't actually originate from a backup_batches row)
        -- doesn't crash the rollup — invalid uuids resolve to FALSE.
        SELECT
            b.batch_id,
            CASE
                WHEN b.batch_id IS NULL OR length(b.batch_id) < 32 THEN FALSE
                ELSE COALESCE(
                    (SELECT EXISTS (
                        SELECT 1
                          FROM batch_pending_users bpu
                         WHERE bpu.batch_id = cast(b.batch_id AS uuid)
                           AND bpu.state = 'WAITING_DISCOVERY'
                    )),
                    FALSE
                )
            END AS pending
        FROM batches b
    )
    , rollup_rows AS MATERIALIZED (
    -- Keep the final page limit from selecting quadratic nested-loop rescans.
    SELECT
        b.batch_id,
        b.tenant_id,
        bb.actor_email,
        b.started_at,
        b.jobs_max_completed_at,
        sr.snaps_max_completed_at,
        pr.parts_max_completed_at,
        b.job_ids,
        COALESCE(ec.entra_user_count, 0)    AS entra_user_count,
        COALESCE(ec.total_resource_count, 0) AS total_resource_count,
        COALESCE(sr.bytes_added, 0)         AS bytes_added,
        COALESCE(sr.items_added, 0)         AS items_added,
        b.all_jobs_terminal,
        b.any_cancelled,
        b.any_job_failed,
        b.any_job_completed,
        b.partial_jobs, b.failed_jobs,
        b.any_tier2_jobs,
        -- Freshness horizon for the missing_t2 gate (see
        -- derive_batch_status): expectations are computed against the
        -- CURRENT resources table, so they may only WEDGE a batch at
        -- "In Progress" while it is recent — a later resource-status
        -- flip must not rewrite settled history (2026-08-03: a per-user
        -- discovery reset flipped long-INACCESSIBLE children back to
        -- DISCOVERED and every Gold batch since 7/27 turned
        -- "In Progress" retroactively).
        (b.started_at > NOW() - INTERVAL '48 hours') AS batch_recent,
        COALESCE(sr.snap_total, 0)          AS snap_total,
        COALESCE(sr.snap_done, 0)           AS snap_done,
        COALESCE(sr.snap_skipped, 0)        AS snap_skipped,
        sr.partial_reason,
        COALESCE(sr.snap_partial, 0)        AS snap_partial,
        COALESCE(sr.snap_failed, 0)         AS snap_failed,
        COALESCE(sr.snap_pending, 0)        AS snap_pending,
        COALESCE(sr.exclusion_count, 0)     AS exclusion_count,
        {added_up_sql('unnest(sr.exclusion_notes) AS noted(note)', 'note')} AS exclusions,
        COALESCE(pr.parts_pending, 0)       AS parts_pending,
        COALESCE(pr.capture_is_onedrive, FALSE) AS capture_is_onedrive,
        COALESCE(pr.capture_progress_known, FALSE) AS capture_progress_known,
        COALESCE(pr.capture_expected_bytes, 0) AS capture_expected_bytes,
        COALESCE(pr.capture_expected_files, 0) AS capture_expected_files,
        COALESCE(pr.capture_bytes, 0)        AS capture_bytes,
        COALESCE(pr.capture_files, 0)        AS capture_files,
        COALESCE(f.missing_t2, 0)           AS missing_t2,
        COALESCE(ls.skipped_no_license, 0)  AS skipped_no_license,
        COALESCE(te.expected_count, 0)      AS expected_count,
        COALESCE(dp.pending, FALSE)         AS discovery_pending,
        COALESCE(tsp.tier1_total, 0)        AS tier1_total,
        COALESCE(tsp.tier1_terminal, 0)     AS tier1_terminal,
        COALESCE(tsp.tier2_total, 0)        AS tier2_total,
        COALESCE(tsp.tier2_terminal, 0)     AS tier2_terminal,
        sres.single_resource_name           AS single_resource_name,
        sres.single_resource_type           AS single_resource_type,
        eo.entra_user_name                  AS entra_user_name,
        COALESCE(b.any_preemptive, false)   AS any_preemptive
    FROM batches b
    LEFT JOIN backup_batches bb ON bb.id = CASE
        WHEN b.batch_id ~* '^[0-9a-f]{{8}}(-[0-9a-f]{{4}}){{3}}-[0-9a-f]{{12}}$'
        THEN cast(b.batch_id AS uuid) END AND bb.tenant_id = b.tenant_id
    LEFT JOIN snap_roll   sr ON sr.batch_id = b.batch_id
    LEFT JOIN parts_roll  pr ON pr.batch_id = b.batch_id
    LEFT JOIN fanout       f ON f.batch_id  = b.batch_id
    LEFT JOIN license_skip ls ON ls.batch_id = b.batch_id
    LEFT JOIN entra_count ec ON ec.batch_id = b.batch_id
    LEFT JOIN single_res  sres ON sres.batch_id = b.batch_id
    LEFT JOIN entra_one   eo ON eo.batch_id = b.batch_id
    LEFT JOIN total_expected te ON te.batch_id = b.batch_id
    LEFT JOIN discovery_pending_cte dp ON dp.batch_id = b.batch_id
    LEFT JOIN tier_split tsp ON tsp.batch_id = b.batch_id
    )
    SELECT * FROM rollup_rows
    ORDER BY started_at DESC NULLS LAST
    LIMIT :size OFFSET :off
    """
    binds: Dict[str, Any] = dict(
        tid=tenant_id,
        start_date=start_date,
        end_date=end_date,
        size=size,
        off=offset,
        batch_cap=size + offset,
    )
    if batch_ids is not None:
        binds.update(batch_ids=list(batch_ids), batch_uuids=[b for b in batch_ids if is_uuid(b)])
    # No :op bind — the operation is allow-listed and inlined as an enum
    # literal above, so binding it here would raise ArgumentError on an
    # unused parameter.
    return text(sql).bindparams(**binds)


def shape_batch_row(row: Any) -> Dict[str, Any]:
    """Convert one CTE row → the ActivityItem JSON the frontend renders.

    Maps the SQL columns into the shape documented in §6.1 of the spec.
    The state-machine call lives here so callers don't have to re-derive.
    """
    counts = RollupCounts(
        all_jobs_terminal=bool(row.all_jobs_terminal),
        any_cancelled=bool(row.any_cancelled),
        any_job_failed=bool(row.any_job_failed),
        partial_jobs=int(getattr(row, "partial_jobs", 0) or 0),
        failed_jobs=int(getattr(row, "failed_jobs", 0) or 0),
        any_job_completed=bool(getattr(row, "any_job_completed", False)),
        snap_total=int(row.snap_total or 0),
        snap_done=int(row.snap_done or 0),
        snap_skipped=int(getattr(row, "snap_skipped", 0) or 0),
        snap_partial=int(row.snap_partial or 0),
        snap_failed=int(row.snap_failed or 0),
        snap_pending=int(row.snap_pending or 0),
        parts_pending=int(row.parts_pending or 0),
        missing_t2=int(row.missing_t2 or 0),
        expected_total=int(getattr(row, "expected_count", 0) or 0),
        discovery_pending=bool(getattr(row, "discovery_pending", False)),
        any_tier2_jobs=bool(getattr(row, "any_tier2_jobs", False)),
        batch_recent=bool(getattr(row, "batch_recent", True)),
        tier1_total=int(getattr(row, "tier1_total", 0) or 0),
        tier1_terminal=int(getattr(row, "tier1_terminal", 0) or 0),
        tier2_total=int(getattr(row, "tier2_total", 0) or 0),
        tier2_terminal=int(getattr(row, "tier2_terminal", 0) or 0),
        skipped_no_license=int(getattr(row, "skipped_no_license", 0) or 0),
        planned=int(row.total_resource_count or 0) + int(row.missing_t2 or 0),
    )
    status, warnings = derive_batch_status(counts)

    # finish_time is set only when truly terminal (invariant I3). Max
    # across Jobs / Snapshots / Partitions terminal timestamps — the
    # LAST thing that finished. For a Failed batch with no work
    # produced, falls back to jobs_max_completed_at.
    finish_iso = ""
    if status in ("Done", "Failed", "Canceled", "Expired"):
        # "Expired" is terminal too (backup completed, snapshots later pruned by
        # retention). Its snapshot timestamps are gone, so this falls back to
        # jobs_max_completed_at — the fire's actual completion time.
        candidates = [
            row.parts_max_completed_at,
            row.snaps_max_completed_at,
            row.jobs_max_completed_at,
        ]
        ts = max([c for c in candidates if c is not None], default=None)
        finish_iso = ts.isoformat() if ts else ""

    # Resource-count display: "9 users" if the batch targets
    # ENTRA_USERs (the M365 click scope), else the total. Never the
    # post-fan-out leaf count — that's noise from the user's POV.
    # For non-bulk single-Job backups (per-resource "Backup now"),
    # prefer the resource display name to match legacy UX.
    #
    # PREEMPTIVE (anomaly-driven) Jobs get a "Preemptive — <name>"
    # label so the operator can tell them apart from manual clicks at
    # a glance. Before this, a preemptive backup of e.g. Hemant's mail
    # rendered as "BACKUP · 1 resource · Done" which looked like a
    # phantom duplicate of the parent bulk row.
    entra = int(row.entra_user_count or 0)
    total = int(row.total_resource_count or 0)
    single_name = getattr(row, "single_resource_name", None)
    single_type = getattr(row, "single_resource_type", None)
    entra_name = getattr(row, "entra_user_name", None)
    any_preemptive = bool(getattr(row, "any_preemptive", False))
    if any_preemptive:
        # Preemptive sweeps are always per-resource (one Job, one
        # batch_resource_id). Fall back gracefully if name resolution
        # failed (e.g. resource hard-deleted).
        if single_name and single_type:
            obj_label = f"Preemptive — {single_type} · {single_name}"
        elif single_name:
            obj_label = f"Preemptive — {single_name}"
        else:
            obj_label = "Preemptive backup"
    elif entra == 1 and entra_name:
        obj_label = entra_name
    elif entra > 1:
        obj_label = f"{entra} users"
    elif total > 0:
        obj_label = single_name or (f"{total} resource" if total == 1 else f"{total} resources")
    elif single_name:
        obj_label = single_name
    else:
        obj_label = "Bulk Operation"

    # progress_pct: terminal / expected. The denominator is the
    # CLICK-TIME scope (``expected_total`` — Tier-1 ENTRA_USER count
    # + their Tier-2 child resource count) so it does NOT drift as
    # Tier-2 Jobs spawn and snapshots land. This keeps the percentage
    # monotonically non-decreasing during a healthy run — the
    # 2026-05-15 incident "16% → 90% → 30% → 99%" was caused by the
    # old denominator ``snap_total + missing_t2`` shrinking each time
    # a Tier-2 Job moved a child from "missing" to "observed".
    #
    # Fallback: for Tier-2-only batches (e.g. PREEMPTIVE single-resource
    # — no Tier-1 job, so ``tier1_scope`` is empty) ``expected_total``
    # is 0; we fall back to ``snap_total`` so the bar still progresses
    # 0→100 % rather than sticking at 0.
    #
    # No 99 % ceiling needed: with a stable denominator the only way
    # to reach 100 % is via the terminal-status branch below, which
    # also handles the Tier-1→Tier-2 handoff (``missing_t2`` keeps
    # status="In Progress" until Tier-2 Jobs spawn).
    bytes_added = int(row.bytes_added or 0)
    # Weighted progress: Tier-1 = 10 % of bar, Tier-2 = 90 %. See the
    # RollupCounts comment for rationale (data volume between the two
    # tiers is ~1 : 100, so a per-snapshot count overweights Tier-1).
    #
    # Three batch shapes to handle:
    #   (1) Tier-1 + Tier-2 (the M365 user click) — both terms apply.
    #   (2) Tier-1-only (e.g. ENTRA discovery without thenBackup) —
    #       no Tier-2 expected, scale Tier-1 to 100 %.
    #   (3) Tier-2-only (PREEMPTIVE per-resource trigger) — no Tier-1,
    #       scale Tier-2 to 100 %.
    # Fall back to ``expected_total`` / ``snap_total`` only when both
    # tier counters are zero (legacy / edge-case batches).
    if status == "Canceled":
        progress_pct = 100 * _kept(counts) // _planned(counts)
    elif status in ("Done", "Failed"):
        progress_pct = 100
    elif counts.tier1_total > 0 and counts.tier2_total > 0:
        t1_frac = min(1.0, counts.tier1_terminal / counts.tier1_total)
        t2_frac = min(1.0, counts.tier2_terminal / counts.tier2_total)
        progress_pct = int(10 * t1_frac + 90 * t2_frac)
    elif counts.tier1_total > 0:
        t1_frac = min(1.0, counts.tier1_terminal / counts.tier1_total)
        progress_pct = int(100 * t1_frac)
    elif counts.tier2_total > 0:
        t2_frac = min(1.0, counts.tier2_terminal / counts.tier2_total)
        progress_pct = int(100 * t2_frac)
    else:
        # Legacy fallback: pre-tier-split batches OR truly empty
        # batch (no snapshots yet). Mirrors the old denominator so
        # behaviour is unchanged for callers that never populate the
        # tier_split CTE (e.g. unit tests).
        denom = counts.expected_total if counts.expected_total > 0 else counts.snap_total
        if denom > 0:
            terminal = counts.snap_done + counts.snap_partial + counts.snap_failed
            progress_pct = min(100, int(100 * terminal / denom))
        else:
            progress_pct = 0
    # Compact, committed shard receipts provide live capture progress for a
    # single OneDrive. Bulk runs retain resource weighting. Settlement still
    # owns success/failure, and no inventory scan is needed on Activity polls.
    total_data = 0
    if (status == "In Progress" and single_type == "USER_ONEDRIVE"
            and counts.snap_total == 1
            and getattr(row, "capture_is_onedrive", False)
            and getattr(row, "capture_progress_known", False)):
        bytes_added = max(0, int(row.capture_bytes or 0))
        total_data = max(0, int(row.capture_expected_bytes or 0))
        captured_files = max(0, int(row.capture_files or 0))
        expected_files = max(0, int(row.capture_expected_files or 0))
        if total_data > 0:
            progress_pct = min(99, 100 * bytes_added // total_data)
        elif expected_files > 0:
            progress_pct = min(99, 100 * captured_files // expected_files)
    # Clamp below 100 while still "In Progress" so status and percent
    # agree. The Tier-1=10/Tier-2=90 split makes the natural ceiling
    # 99 (e.g. Tier-1 done + 98 / 99 Tier-2 children done = 10 + 89 = 99),
    # but on rounding the int can hit 100 before the terminal status
    # latches.
    if status == "In Progress" and progress_pct >= 100:
        progress_pct = 99

    # Phase chip — v1 collapses to in_progress / done. Refining to
    # discovering / urgent / heavy needs Tier-1 vs Tier-2 Job-type
    # discrimination which we can add as a follow-up; for now the
    # operator gets the binary signal.
    phase = "done" if status in ("Done", "Failed", "Canceled") else "in_progress"

    # Cancel button shows only while at least one Job can still be
    # cancelled.
    cancellable = not (counts.all_jobs_terminal or counts.any_cancelled)

    job_ids = [str(j) for j in (row.job_ids or [])]
    left_out = int(getattr(row, "exclusion_count", 0) or 0)
    details = _format_details(status, bytes_added, counts)
    if status == "Failed":
        from shared.job_outcome import failure_text
        details = failure_text(getattr(row, "partial_reason", None))
    elif isinstance(warnings, str):
        details = warnings
    elif status == "Done" and warnings and (warnings.get("partial") or warnings.get("failed")):
        from shared.job_outcome import MISSING_BACKUP_REASON, shown_reason
        reason = shown_reason(getattr(row, "partial_reason", None))
        if counts.missing_t2 and not counts.any_tier2_jobs:
            reason = " · ".join(filter(None, (reason, f"{counts.missing_t2} expected workloads never started")))
        details = " · ".join(filter(None, (
            "Partial", details if bytes_added else "", reason or MISSING_BACKUP_REASON,
        )))

    return {
        "id":             row.batch_id,
        "batchId":        row.batch_id,
        "actorEmail":     getattr(row, "actor_email", None),
        "jobIds":         job_ids,
        "start_time":     row.started_at.isoformat() if row.started_at else "",
        "operation":      "BACKUP",
        "object":         obj_label,
        "status":         status,
        "finish_time":    finish_iso,
        "details":        details,
        "data_backed_up": bytes_added,
        # Unknown totals remain zero; never manufacture a denominator from
        # bytes already captured. For shard captures this is the planned work.
        "total_data":     total_data,
        "phase":          phase,
        "counts": {
            "total":       _planned(counts) if status == "Canceled" else counts.snap_total,
            "done":        counts.snap_done,
            "partial":     counts.snap_partial,
            "failed":      counts.snap_failed,
            "in_progress": counts.snap_pending,
            "queued":      0,  # combined into snap_pending today
        },
        "warnings":     warnings,
        # Backups (one per user and workload) of this run whose drilldown lists something left out.
        "hasExclusions":  left_out > 0,
        "exclusionCount": left_out,
        **run_summary(exclusion_counts(getattr(row, "exclusions", None))),
        "progress_pct": progress_pct,
        "cancellable":  cancellable,
    }


def _kept(counts: RollupCounts) -> int:
    return counts.snap_done + counts.snap_partial


def _planned(counts: RollupCounts) -> int:
    return max(counts.planned, counts.snap_total, 1)


def _format_details(status: str, bytes_added: int, counts: RollupCounts) -> str:
    """Human-readable summary line.

    Percent is intentionally NOT included for "In Progress" rows: the
    UI already renders the percent in the dedicated progress bar (row)
    and the detail-panel header, both driven by the ``progress_pct``
    field. Carrying a second percent here produced visible
    mismatches across polls (row text said 78 % while the bar showed
    83 % because the client clamps the bar monotonically). Single
    source of truth = no mismatch possible.
    """
    if status == "Done":
        if bytes_added > 0:
            return f"{_fmt_bytes(bytes_added)} backed up"
        return "Completed"
    if status == "Failed":
        return "Failed"
    if status == "Canceled":
        kept = _kept(counts)
        if not kept:
            return "Cancelled"
        missed = _planned(counts) - kept
        return (f"Cancelled: {kept} finished backup{'' if kept == 1 else 's'} kept"
                + (f" ({_fmt_bytes(bytes_added)})" if bytes_added > 0 else "")
                + (f", {missed} not backed up" if missed else ""))
    # In Progress — bytes-only progress hint, no percent.
    if bytes_added > 0:
        return f"{_fmt_bytes(bytes_added)} so far"
    return "In progress"


def _fmt_bytes(n: int) -> str:
    """1024-base formatter; matches the legacy helper in audit-service."""
    if n < 1024:
        return f"{n} B"
    units = ["KiB", "MiB", "GiB", "TiB", "PiB"]
    v = float(n) / 1024.0
    for u in units:
        if v < 1024.0:
            return f"{v:.1f} {u}"
        v /= 1024.0
    return f"{v:.1f} EiB"


async def _dispatched_leaves(session, leaf_ids):
    """Drop leaves job dispatch never backs up because their SLA disables the workload
    (job-service's ``filter_resource_map_by_policy_flags``; e.g. USER_ARCHIVE under a policy
    with backup_exchange_archive=False, the column default). Such a leaf never gets a snapshot,
    so requiring one pinned the batch IN_PROGRESS forever (Railway 2026-11-04). A leaf with no
    policy keeps the old rule: dispatch refuses unassigned resources before batching."""
    from sqlalchemy import select
    from shared.models import SlaPolicy
    from shared.sla_workloads import resource_type_enabled

    rows = (await session.execute(text("""
        SELECT id, type::text AS type, sla_policy_id FROM resources WHERE id = ANY(cast(:ids AS uuid[]))
    """), {"ids": leaf_ids})).all()
    policy_ids = {row.sla_policy_id for row in rows if row.sla_policy_id}
    if not policy_ids:
        return leaf_ids
    policies = {policy.id: policy for policy in (await session.execute(
        select(SlaPolicy).where(SlaPolicy.id.in_(policy_ids)))).scalars().all()}
    disabled = {str(row.id) for row in rows if row.sla_policy_id in policies and
                not resource_type_enabled(row.type, policies[row.sla_policy_id])}
    return [leaf for leaf in leaf_ids if leaf not in disabled]


async def _batch_dispatch(session, batch_id):
    """What this batch's BACKUP jobs actually dispatched, frozen at dispatch time.

    Returns ``(members, skipped)``: ``members`` maps every resource a job of the batch
    carried to whether all of those jobs are terminal; ``skipped`` is what the SLA workload filter
    recorded as not dispatched (spec.sla_skipped_resource_ids). Both empty when no job exists yet
    (click committed the batch row before its jobs) or for rows older builds left - callers then
    keep the current-state rule."""
    rows = (await session.execute(text("""
        WITH bj AS (
            SELECT j.id, j.resource_id, j.batch_resource_ids, j.spec,
                   j.status::text IN ('COMPLETED','PARTIAL','FAILED','CANCELLED') AS done
              FROM jobs j
             WHERE COALESCE(j.spec::jsonb->>'batch_id', '') = :bid
               AND j.type::text = 'BACKUP'
        )
        SELECT m.rid, bool_and(bj.done) AS settled, false AS skipped
          FROM bj
          CROSS JOIN LATERAL unnest(COALESCE(bj.batch_resource_ids, ARRAY[]::uuid[])
                                    || bj.resource_id) AS m(rid)
         WHERE m.rid IS NOT NULL
         GROUP BY m.rid
        UNION ALL
        SELECT DISTINCT cast(sk.rid AS uuid), false, true
          FROM bj
          CROSS JOIN LATERAL jsonb_array_elements_text(
              CASE WHEN jsonb_typeof(bj.spec::jsonb->'sla_skipped_resource_ids') = 'array'
                   THEN bj.spec::jsonb->'sla_skipped_resource_ids' ELSE '[]'::jsonb END) AS sk(rid)
    """), {"bid": str(batch_id)})).all()
    members = {str(r.rid): bool(r.settled) for r in rows if not r.skipped}
    skipped = {str(r.rid) for r in rows if r.skipped}
    return members, skipped


def _batch_idle_sql() -> str:
    """Both strict completion and timeout recovery must leave live work alone."""
    return f"""NOT EXISTS (
        SELECT 1 FROM jobs owner
         WHERE COALESCE(owner.spec::jsonb->>'batch_id','') = backup_batches.id::text
           AND owner.type::text = 'BACKUP'
           AND (owner.status::text NOT IN ('COMPLETED','PARTIAL','FAILED','CANCELLED')
                OR NOT ({pending_copy_sql(job_expr='owner.id')})
                OR EXISTS (SELECT 1 FROM snapshots active
                           WHERE active.job_id = owner.id AND active.status = 'IN_PROGRESS')
                OR EXISTS (SELECT 1 FROM snapshot_partitions part
                           WHERE part.job_id = owner.id AND part.status NOT IN ('COMPLETED','FAILED')))
    )"""


async def sweep_batch(session, batch_id, timeout_hours):
    """First reconcile the batch, even after a multi-day run. Expire only an idle orphan."""
    result = await _finalize_batch_if_complete(batch_id, session)
    if result is not None:
        return result
    row = (await session.execute(text(f"""
        UPDATE backup_batches
           SET status = CASE WHEN EXISTS (
                   SELECT 1 FROM snapshots s JOIN jobs j ON j.id = s.job_id
                    WHERE j.spec::jsonb->>'batch_id' = backup_batches.id::text
                      AND j.type::text = 'BACKUP' AND s.created_at > backup_batches.created_at
               ) THEN 'PARTIAL' ELSE 'FAILED' END, completed_at = NOW() AT TIME ZONE 'UTC'
         WHERE id = cast(:bid AS uuid) AND status = 'IN_PROGRESS'
           AND created_at < (NOW() AT TIME ZONE 'UTC') - make_interval(hours => :hours)
           AND {_batch_idle_sql()}
           AND NOT EXISTS (
               SELECT 1 FROM batch_pending_users p WHERE p.batch_id = backup_batches.id
                 AND p.state = 'WAITING_DISCOVERY' AND p.deadline_at > (NOW() AT TIME ZONE 'UTC')
           )
         RETURNING status
    """), {"bid": str(batch_id), "hours": timeout_hours})).first()
    if row is not None:
        await session.commit()
        return row.status
    return None


async def _finalize_batch_if_complete(batch_id, session) -> Optional[str]:
    """Strict 4-condition completion gate for a backup_batches row.

    Returns the new terminal status ('COMPLETED' / 'PARTIAL' / 'CANCELLED')
    when the gate passed AND the row was actually flipped from
    IN_PROGRESS. Returns None when the gate did not pass OR another
    worker already flipped the row (idempotent via ``WHERE status =
    'IN_PROGRESS'``).

    Gate conditions (all must pass; see design spec
    ``docs/superpowers/specs/2026-05-15-backup-batch-row-redesign-design.md``):

      1. Every ENTRA_USER in ``scope_user_ids`` has at least one Tier-2
         child in ``resources`` (parent_resource_id = user.id,
         archived_at IS NULL). Non-ENTRA_USER scope entries skip this
         check (treated as direct leaves).
      2. Every Tier-2 child has a snapshot with ``created_at >
         batch.created_at`` AND ``status::text IN
         ('COMPLETED','PARTIAL','FAILED','SKIPPED')``.
      3. Every ENTRA_USER itself has a snapshot with ``created_at >
         batch.created_at`` AND ``status::text IN
         ('COMPLETED','PARTIAL','FAILED','SKIPPED')``. Non-ENTRA scope entries
         use this rule directly.
      4. No ``snapshot_partitions`` row for any of those snapshots has
         ``status::text IN ('QUEUED','IN_PROGRESS')``.

    SQL safety: ``cast(:x AS uuid)`` (not ``:x::uuid``);
    ``COALESCE(spec::jsonb, ...)`` (spec column is JSON, not JSONB);
    enums compared with ``::text``; writes wrapped in
    ``SELECT FOR UPDATE`` for race protection.
    """
    locked = (await session.execute(text(f"""
        SELECT id, created_at, scope_user_ids
          FROM backup_batches
         WHERE id = cast(:bid AS uuid)
           AND status = 'IN_PROGRESS'
           AND {_batch_idle_sql()}
         FOR UPDATE
    """), {"bid": str(batch_id)})).first()
    if not locked:
        return None

    batch_created_at = locked.created_at
    scope = list(locked.scope_user_ids or [])
    if not scope:
        await session.execute(text("""
            UPDATE backup_batches
               SET status = 'COMPLETED', completed_at = NOW()
             WHERE id = cast(:bid AS uuid) AND status = 'IN_PROGRESS'
        """), {"bid": str(batch_id)})
        await session.commit()
        return "COMPLETED"

    scope_str = [str(u) for u in scope]

    # Classify scope: ENTRA_USER rows expand to (user + tier-2 children);
    # non-ENTRA scope rows are treated as direct leaves.
    entra_rows = (await session.execute(text("""
        SELECT id FROM resources
         WHERE id = ANY(cast(:ids AS uuid[]))
           AND type = 'ENTRA_USER'
           AND archived_at IS NULL
    """), {"ids": scope_str})).all()
    entra_ids = [str(r.id) for r in entra_rows]
    entra_set = set(entra_ids)
    non_entra = [s for s in scope_str if s not in entra_set]

    # Gate 0: Tier-2 discovery commits a user's mail/OneDrive/... children
    # before its (slow, paged) chat listing ends, so "has children" no longer
    # means "discovery done". Any WAITING_DISCOVERY user may still add a chat
    # child — wait (the watchdog flips stuck rows at deadline_at). Only
    # ENTRA_USERs get pending rows.
    pending_states = {row.state for row in (await session.execute(text("""
        SELECT DISTINCT state FROM batch_pending_users WHERE batch_id = cast(:bid AS uuid)
    """), {"bid": str(batch_id)})).all()} if entra_ids else set()
    if "WAITING_DISCOVERY" in pending_states:
        return None

    # Gate 1: every ENTRA_USER in scope must be reachable from EITHER
    #   (a) at least one non-archived Tier-2 child resource, OR
    #   (b) a batch_pending_users row in a terminal state
    #       (NO_CONTENT / DISCOVERY_FAILED / BACKUP_ENQUEUED).
    # BACKUP_ENQUEUED still requires the resulting backup snapshots
    # to terminalize, which gate 2 (snapshots present) handles
    # downstream — so flipping a row to BACKUP_ENQUEUED simultaneously
    # creates new Tier-2 children, and (a) becomes true on the next
    # finalizer tick. NO_CONTENT / DISCOVERY_FAILED users contribute
    # no work and (b) is what lets the batch finalize as PARTIAL.
    #
    # Backward-compat: batches predating the pending-rows fix have
    # no batch_pending_users entries; the LEFT JOIN returns NULL and
    # we fall back to the original "must have Tier-2 children" rule —
    # zero regression for in-flight pre-deploy batches.
    # See docs/superpowers/specs/2026-05-15-backup-batch-race-fix-design.md.
    if entra_ids:
        missing_t2 = (await session.execute(text("""
            SELECT s.user_id
              FROM unnest(cast(:ids AS uuid[])) s(user_id)
              LEFT JOIN resources r
                ON r.parent_resource_id = s.user_id
               AND r.archived_at IS NULL
              LEFT JOIN batch_pending_users bpu
                ON bpu.user_id  = s.user_id
               AND bpu.batch_id = cast(:bid AS uuid)
             GROUP BY s.user_id, bpu.state
            HAVING COUNT(r.id) = 0
               AND (bpu.state IS NULL OR bpu.state = 'WAITING_DISCOVERY')
        """), {"ids": entra_ids, "bid": str(batch_id)})).all()
        if missing_t2:
            return None

    # Resolve full leaf set: entra-users + their tier-2 children + non-entra scope.
    if entra_ids:
        leaves_rows = (await session.execute(text("""
            WITH scope AS (
                SELECT cast(unnest(cast(:ids AS uuid[])) AS uuid) AS user_id
            ),
            targets AS (
                SELECT user_id AS resource_id FROM scope
                UNION ALL
                SELECT r.id AS resource_id
                  FROM resources r
                  JOIN scope s ON r.parent_resource_id = s.user_id
                 WHERE r.archived_at IS NULL
                   -- Exclude workloads the user has NO M365 license for.
                   -- They can never produce a snapshot, so requiring one in
                   -- gates 2/3 below would pin the batch at IN_PROGRESS
                   -- forever (the Amit-Kumar / Lyly "never completes" bug).
                   -- Discovery clears metadata.license_missing when a license
                   -- appears, so the workload rejoins the leaf set on the
                   -- next fire automatically.
                   AND COALESCE(
                       (r.metadata->>'license_missing')::boolean, false
                   ) = false
                   -- Same safety valve for Online Archive: when archive backup
                   -- is disabled no archive snapshot is dispatched, so keeping
                   -- USER_ARCHIVE in the leaf set would pin the batch forever.
                   -- Gated to match the DISPLAY rollup (archive_backup_enabled).
                   AND (:archive_on OR r.type::text <> 'USER_ARCHIVE')
                   -- Only children dispatch backs up (it refuses INACCESSIBLE /
                   -- SUSPENDED / PENDING_DELETION), as the display rollup does: a
                   -- shared / room mailbox account's covered_by_mailbox USER_MAIL is
                   -- INACCESSIBLE and never gets a snapshot.
                   AND r.status::text IN ('DISCOVERED', 'ACTIVE')
            )
            SELECT DISTINCT resource_id FROM targets
        """), {"ids": entra_ids, "archive_on": archive_backup_enabled()})).all()
        leaf_ids = [str(r.resource_id) for r in leaves_rows]
    else:
        leaf_ids = []
    leaf_ids.extend(non_entra)
    leaf_ids = list(dict.fromkeys(leaf_ids))  # dedupe, preserve order
    leaf_ids = await _dispatched_leaves(session, leaf_ids)
    # The leaf set above reads the CURRENT policy flags / licence / status / archived_at. Once the batch
    # has jobs, what they dispatched is the truth: a workload the SLA filter skipped stays out even if its
    # flag is turned on mid-batch, and a member they carried stays
    # in even if it is turned off / archived / unlicensed / INACCESSIBLE meanwhile (else COMPLETED while
    # its backup still runs).
    dispatched, skipped = await _batch_dispatch(session, batch_id)
    leaf_ids = [lid for lid in leaf_ids if lid in dispatched or lid not in skipped]
    known = set(leaf_ids)   # built once: a tenant-wide batch has tens of thousands of leaves
    leaf_ids += [rid for rid in dispatched if rid not in known]

    if not leaf_ids:
        return None

    if not all(dispatched.values()):
        return None
    # A newer snapshot of the same resource can belong to a competing backup.
    # Require the dispatching batch for known members. Batches written before
    # dispatch tracking keep the legacy scope rule for their unlinked rows.
    owned = """AND (NOT (s.resource_id = ANY(cast(:dispatched AS uuid[]))) OR s.job_id IN (
        SELECT j.id FROM jobs j WHERE j.spec::jsonb->>'batch_id' = :bid AND j.type::text = 'BACKUP'
    ))"""
    binds = {"lids": leaf_ids, "created": batch_created_at, "dispatched": list(dispatched), "bid": str(batch_id)}

    # Gates 2 + 3: every leaf must have a terminal snapshot newer than batch.created_at.
    pending = (await session.execute(text(f"""
        WITH leaves AS (
            SELECT cast(unnest(cast(:lids AS uuid[])) AS uuid) AS rid
        ),
        latest AS (
            SELECT DISTINCT ON (s.resource_id)
                   s.resource_id, s.status::text AS status,
                   {pending_copy_sql(snapshot_expr='s.id')} AS copy_ready
              FROM snapshots s
              JOIN leaves l ON s.resource_id = l.rid
             WHERE s.created_at > cast(:created AS timestamp) {owned}
             ORDER BY s.resource_id, s.created_at DESC
        )
        SELECT l.rid, la.resource_id IS NULL AS no_snapshot
          FROM leaves l
          LEFT JOIN latest la ON la.resource_id = l.rid
         WHERE la.resource_id IS NULL
            OR la.status NOT IN ('COMPLETED','PARTIAL','FAILED','SKIPPED')
            OR NOT la.copy_ready
    """), binds)).all()
    # A dispatched member whose jobs all settled without it ever getting a snapshot (archived / lost
    # before intake; the job layer counts it missing) will never get one: it ends the batch PARTIAL.
    never_snapshotted = any(p.no_snapshot and dispatched.get(str(p.rid)) for p in pending)
    if any(not (p.no_snapshot and dispatched.get(str(p.rid))) for p in pending):
        return None

    # Gate 4: every snapshot_partition for those snapshots must be terminal.
    inflight = (await session.execute(text(f"""
        SELECT 1
          FROM snapshot_partitions sp
          JOIN snapshots s ON s.id = sp.snapshot_id
         WHERE s.resource_id = ANY(cast(:lids AS uuid[]))
           AND s.created_at > cast(:created AS timestamp) {owned}
           AND sp.status::text IN ('QUEUED','IN_PROGRESS')
         LIMIT 1
    """), binds)).first()
    if inflight:
        return None

    # Resolve target status — PARTIAL if any leaf snapshot is PARTIAL/FAILED.
    any_partial = (await session.execute(text(f"""
        SELECT 1
          FROM snapshots s
         WHERE s.resource_id = ANY(cast(:lids AS uuid[]))
           AND s.created_at > cast(:created AS timestamp) {owned}
           AND s.status::text IN ('PARTIAL','FAILED')
         LIMIT 1
    """), binds)).first()
    failed_job = (await session.execute(text(f"""
        SELECT max(CASE j.status::text WHEN 'CANCELLED' THEN 2 ELSE 1 END) FROM jobs j
         WHERE j.spec::jsonb->>'batch_id' = :bid AND j.type::text = 'BACKUP'
           AND j.status::text IN ('PARTIAL','FAILED','CANCELLED') AND NOT {_STARTED_AGAIN}
    """), {"bid": str(batch_id)})).scalar()
    incomplete = any_partial or never_snapshotted or failed_job or "DISCOVERY_FAILED" in pending_states
    new_status = "CANCELLED" if failed_job == 2 else "PARTIAL" if incomplete else "COMPLETED"

    await session.execute(text("""
        UPDATE backup_batches
           SET status = :ns, completed_at = NOW()
         WHERE id = cast(:bid AS uuid)
           AND status = 'IN_PROGRESS'
    """), {"ns": new_status, "bid": str(batch_id)})
    await session.commit()
    return new_status
