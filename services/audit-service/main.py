"""
Audit Log Service - Tracks all backup/restore/admin actions
Port: 8012

Responsibilities:
- Record all backup events (started, completed, failed, preemptive)
- Record restore, export, SLA changes, resource actions
- Support Microsoft Graph audit log ingestion
- Paginated listing with multi-filter search
- CSV export for compliance
- Consume audit events from RabbitMQ message bus
- SIEM webhook integration for external log forwarding
"""
import csv
from shared.csv_safe import SafeCsvWriter  # Check 17: CSV formula-injection
import io
import logging
import os
import json
import secrets
import uuid
import json as json_lib
from datetime import datetime, timedelta, timezone
from typing import Any, NamedTuple, Optional, List, Dict, Set, Tuple
from fastapi import FastAPI, Depends, Header, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse
from sqlalchemy import select, literal_column, func, asc, desc, and_, or_, text, any_, bindparam
from sqlalchemy.dialects.postgresql import ARRAY, UUID as PGUUID
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
import asyncio
import httpx

from shared.database import async_session_factory, Base
from shared.db_retry import first_db_sqlstate
from shared.models import AuditEvent, Resource, Tenant, Organization, Job, JobStatus, SlaPolicy, ResourceType
from shared.config import settings
from shared.batch_rollup import (SNAPSHOT_ISSUE_SQL, SNAPSHOT_REASON_SQL, added_up_sql, is_uuid, job_issues_sql, left_out_sql,
                                 snapshot_issue_details)
from shared.job_outcome import job_outcome
from shared.graph_client import GraphClient
from shared.multi_app_manager import multi_app_manager
from shared.message_bus import message_bus
from shared.storage_rollup import exclude_tier2_storage_dupes_clause
from shared.copy_observability import copy_work_summaries
from shared.activity_diagnostics import activity_phase, activity_span, trace_activity
from shared.copy_workflow import copy_work_guards_enabled, initialize_copy_guards

# Sibling-file load: audit-service has a hyphen so a plain
# `from .activity_backup import` won't resolve. Load via importlib
# the same way tests/workers/test_exclusion_matcher.py loads
# backup-worker/main.py.
import importlib.util as _ilu_ab
import pathlib as _pl_ab
import sys as _sys_ab
_ab_path = _pl_ab.Path(__file__).resolve().parent / "activity_backup.py"
_ab_spec = _ilu_ab.spec_from_file_location(
    "audit_service_activity_backup", _ab_path,
)
_ab_mod = _ilu_ab.module_from_spec(_ab_spec)
_sys_ab.modules["audit_service_activity_backup"] = _ab_mod
_ab_spec.loader.exec_module(_ab_mod)
shape_activity_row = _ab_mod.shape_activity_row
merge_backup_batch_rows = _ab_mod.merge_backup_batch_rows
prune_unrun_terminal_children = _ab_mod.prune_unrun_terminal_children

from shared.auth_enforcement import require_principal, require_admin_principal  # Ops/Data Check 17
from shared.audit_middleware import AuditMiddleware  # Ops/Data Check 3: mutation-audit backstop
app = FastAPI(title="Audit Log Service", version="1.0.0")
app.add_middleware(AuditMiddleware, service_name="audit-service")

# Action codes

# In-memory cache for running job progress (refreshed every second)
_running_job_cache: Dict[str, dict] = {}


def _fmt_bytes(b: int) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if b < 1024:
            return f"{b:.1f} {unit}"
        b /= 1024
    return f"{b:.1f} PB"


async def _job_issue_texts(db, jobs) -> Dict[str, str]:
    """Use snapshot evidence for backups and stored results for recovery and export."""
    from shared.job_outcome import SHOW_RECORDED_REASON, backup_outcome, failure_outcome
    affected = [j for j in jobs if j.status in (JobStatus.PARTIAL, JobStatus.FAILED)]
    texts = {str(j.id): (job_outcome(j) or {}).get("summary") for j in affected if j.type != "BACKUP"}
    texts = {k: v for k, v in texts.items() if v}
    ids = [str(j.id) for j in affected if str(j.id) not in texts]
    if not ids:
        return texts
    rows = (await db.execute(text(
        "SELECT x.id::text AS job_id, i.* FROM unnest(CAST(:ids AS uuid[])) AS x(id) "
        "CROSS JOIN LATERAL (" + job_issues_sql("j.id = x.id") + ") i"), {"ids": ids})).all()
    by_id = {str(j.id): j for j in affected}
    for row in rows:
        job = by_id[row.job_id]
        if job.status == JobStatus.FAILED:
            texts[row.job_id] = (SHOW_RECORDED_REASON and _ab_mod.issue_text(row)) or failure_outcome(job, row.issue_reason)["summary"]
            continue
        texts[row.job_id] = _ab_mod.issue_text(row) or (backup_outcome(job) or {}).get("summary", "")
    return texts


def _compute_details(job: Job, issue: str = "") -> str:
    """Compute the per-row details string.

    Branches on terminal status first so a completed job never shows a
    stale 'Progress: 95%' fallback: that fallback was firing when the
    final progress bump (→100) lost a race with the status flip, or
    when bytes counters were never populated for that workload.
    """
    if job.status == JobStatus.CANCELLING:
        return "Cancellation requested"
    if job.status == JobStatus.CANCELLED and (job.result or {}).get("m365_provider_state") == "unconfirmed":
        return "Cancelled in TM Vault. Check Microsoft 365 for changes already in progress."
    if job.status == JobStatus.PARTIAL:
        from shared.job_outcome import reason_text
        saved = job.bytes_processed if getattr(job, "type", None) == "BACKUP" else None
        return " · ".join(filter(None, (
            "Partial", f"{_fmt_bytes(saved)} backed up" if saved else "",
            issue or reason_text(job.error_message) or "Reason unavailable",
        )))
    if job.status == JobStatus.FAILED:
        from shared.job_outcome import SHOW_RECORDED_REASON, failure_outcome
        if SHOW_RECORDED_REASON and job.error_message:
            return job.error_message
        return issue or failure_outcome(job)["summary"]
    if job.error_message:
        return job.error_message

    cached = _running_job_cache.get(str(job.id), {})
    data_backed_up = cached.get("data_backed_up", job.bytes_processed or 0)
    total_data = cached.get("total_data") or (
        job.result.get("total_bytes", 0) if job.result else 0
    )

    # Terminal states: never show "Progress: X%" — the job is finished.
    if job.status == JobStatus.COMPLETED:
        if total_data > 0:
            done = f"{_fmt_bytes(data_backed_up or total_data)} backed up"
        elif data_backed_up > 0:
            done = f"{_fmt_bytes(data_backed_up)} backed up"
        else:
            done = "Completed"
        return f"{done} · {issue}" if issue else done
    if job.status == JobStatus.CANCELLED:
        provider = (job.result or {}).get("azure_provider_state")
        if provider:
            return {
                "skipped": "Cancelled before the Azure operation started.",
                "success": "Cancelled in TM Vault. Azure reported success.",
                "failure": "Cancelled in TM Vault. Azure reported failure.",
            }.get(provider, "Cancelled in TM Vault. Azure may still be running.")
        return "Cancelled"

    # RUNNING / PENDING — lead with percentage so the operator sees
    # "how far along" at a glance; bytes are supplementary context.
    # Prior shape was bytes-first (e.g. "5.0 GB backed up"), which is
    # less actionable mid-flight.
    if total_data > 0:
        pct = min(100, int((data_backed_up / total_data) * 100))
        return f"Progress: {pct}% ({_fmt_bytes(data_backed_up)} of {_fmt_bytes(total_data)})"
    pct = job.progress_pct or 0
    if data_backed_up > 0:
        return f"Progress: {pct}% ({_fmt_bytes(data_backed_up)} so far)"
    return f"Progress: {pct}%"


def _render_object_label(
    *,
    is_preemptive: bool,
    preemptive_name: Optional[str],
    total_resources: int,
) -> str:
    """Pure helper for the Activity-row 'object' field.

    Rules (pinned by tests in tests/services/test_group_batch_jobs_labels.py):
      - PREEMPTIVE + name → "Preemptive — <name>"
      - PREEMPTIVE + no name → "Preemptive backup"
      - 1 resource → "1 resource"   (singular)
      - N resources → "N resources" (plural)
      - 0 resources → "Bulk Operation"
    """
    if is_preemptive:
        return (
            f"Preemptive — {preemptive_name}"
            if preemptive_name
            else "Preemptive backup"
        )
    if total_resources:
        suffix = "" if total_resources == 1 else "s"
        return f"{total_resources} resource{suffix}"
    return "Bulk Operation"


def _group_batch_jobs(
    groups: Dict[Tuple[Any, str, str], List[Job]],
    status_reverse_map: Dict[Any, str],
    group_storage: Optional[Dict[Tuple[Any, str, str], Tuple[int, int]]] = None,
    preemptive_names: Optional[Dict[Tuple[Any, str, str], str]] = None,
    issues: Optional[Dict[str, str]] = None,
) -> List[Dict[str, Any]]:
    """Collapse partitioned batch Jobs into one Activity row per click.

    Sibling Jobs from one _create_batch_backup_jobs call share a natural
    key (tenant_id, triggered_by, created_at). Aggregating on read keeps
    backend queue partitioning intact while presenting one row per
    operator action.

    `group_storage` (optional) maps each group key to
    (deduped_resource_count, deduped_storage_bytes) — computed by the
    caller from the union of every child's `batch_resource_ids` with the
    Tier-1 / Tier-2 storage_bytes dedup applied. When present, those values
    replace the in-job `spec.resource_count` + `bytes_processed` rollup so
    the Activity row shows the same total as the Overview / User-list.
    """
    rows: List[Dict[str, Any]] = []
    if group_storage is None:
        group_storage = {}
    if preemptive_names is None:
        preemptive_names = {}
    for group_key, children in groups.items():
        if not children:
            continue
        _tenant, _trigger, _created = group_key
        # PREEMPTIVE jobs are auto-fired by the anomaly detector
        # (BACKUP_ANOMALY alert → trigger_preemptive_backup_for_resource).
        # They target exactly one resource and the operator never
        # initiated them — surfacing as a generic "N resources" row in
        # the tasks tab gave operators no signal that this was an
        # automated response. Detect by spec.triggered_by and override
        # the object label below.
        is_preemptive_group = any(
            (c.spec or {}).get("triggered_by") == "PREEMPTIVE"
            for c in children
        )

        statuses = [c.status for c in children]
        any_active = any(
            s in (JobStatus.RUNNING, JobStatus.QUEUED, JobStatus.RETRYING)
            for s in statuses
        )
        any_failed = any(s == JobStatus.FAILED for s in statuses)
        all_cancelled = all(s == JobStatus.CANCELLED for s in statuses)
        all_completed = all(s in (JobStatus.COMPLETED, JobStatus.PARTIAL) for s in statuses)

        if any_active:
            group_status = "In Progress"
        elif any_failed:
            group_status = "Failed"
        elif all_cancelled:
            group_status = "Canceled"
        elif all_completed:
            group_status = "Partial" if JobStatus.PARTIAL in statuses else "Done"
        else:
            group_status = status_reverse_map.get(statuses[0], "In Progress")

        # When `group_storage` is provided (settled COMPLETED rows), prefer
        # the dedup'd storage_bytes total over the per-job bytes_processed
        # sum: both Tier-1 (ONEDRIVE/MAILBOX) and Tier-2 (USER_ONEDRIVE/
        # USER_MAIL) walk the same content, so summing every child Job's
        # bytes_processed double-counts user drive + mail. The resource
        # count likewise reflects the union of every child Job's
        # `batch_resource_ids` so the Activity headline matches what the
        # Overview tile + the per-user resource list show.
        #
        # In-flight rows fall back to the legacy spec.resource_count + live
        # bytes_processed rollup so the running progress chip keeps moving
        # before storage_bytes settles.
        dedup_count, dedup_bytes = group_storage.get(group_key, (0, 0))
        if dedup_count or dedup_bytes:
            total_resources = dedup_count
        else:
            total_resources = sum(
                int((c.spec or {}).get("resource_count") or 0)
                for c in children
            )

        data_backed_up = 0
        total_data = 0
        for c in children:
            cached = _running_job_cache.get(str(c.id), {})
            data_backed_up += int(cached.get("data_backed_up", c.bytes_processed or 0) or 0)
            total_data += int(
                cached.get("total_data")
                or (c.result.get("total_bytes", 0) if c.result else 0)
                or 0
            )
        # For terminal groups, swap in the dedup'd total. The bytes_processed
        # sum stays in `data_backed_up` for the in-progress branch below.
        if dedup_bytes and not any_active:
            data_backed_up = dedup_bytes
            total_data = max(total_data, dedup_bytes)

        completed_at = [c.completed_at for c in children if c.completed_at]
        finish_iso = max(completed_at).isoformat() if completed_at and not any_active else ""

        if group_status == "Partial":
            reason = next((issues[str(c.id)] for c in children if (issues or {}).get(str(c.id))), "")
            details = f"Partial · {reason or 'Snapshot reason unavailable'}"
        elif group_status == "Done":
            if total_data > 0:
                details = f"{_fmt_bytes(data_backed_up or total_data)} backed up"
            elif data_backed_up > 0:
                details = f"{_fmt_bytes(data_backed_up)} backed up"
            elif is_preemptive_group:
                # Preemptive backup that finished with zero bytes is
                # the common "anomaly detector false positive" shape —
                # detector saw the delta-snapshot's item_count=0 and
                # compared it to full-snapshot averages. Surface that
                # to the operator so they don't chase a phantom event.
                details = "No new data (anomaly response)"
            else:
                details = "Completed"
        elif group_status == "Failed":
            failed = next(c for c in children if c.status == JobStatus.FAILED)
            details = _compute_details(failed, (issues or {}).get(str(failed.id), ""))
        elif group_status == "Canceled":
            details = "Cancelled"
        else:
            # In Progress — lead with percentage; bytes supplement it.
            # Average sibling progress_pct is the fallback when bytes
            # totals aren't populated yet (e.g. discovery-only siblings).
            #
            # Monotonic-pct fix: skip children with progress_pct=0.
            # When a fresh Tier-2 sibling Job joins the batch group its
            # progress_pct starts at 0; averaging that in would drag
            # the displayed pct DOWN (the user saw 83% → 69% as new
            # children spawned). Excluding pct=0 keeps the displayed
            # pct monotonically non-decreasing across the run. As soon
            # as a sibling starts making progress (pct > 0) it joins
            # the average. If every child is at pct=0 (very rare —
            # only at the very first moment), fall back to 0.
            active_pcts = [
                int(c.progress_pct) for c in children
                if c.progress_pct and int(c.progress_pct) > 0
            ]
            avg_pct = (sum(active_pcts) // len(active_pcts)) if active_pcts else 0
            if total_data > 0:
                pct = min(100, int((data_backed_up / total_data) * 100))
                details = f"Progress: {pct}% ({_fmt_bytes(data_backed_up)} of {_fmt_bytes(total_data)})"
            elif data_backed_up > 0:
                details = f"Progress: {avg_pct}% ({_fmt_bytes(data_backed_up)} so far)"
            else:
                details = f"Progress: {avg_pct}%"

        # Use the EARLIEST sibling's created_at as the row's start_time so
        # the Activity row keeps the click-time the operator remembers —
        # never the later Tier-2 fan-out spawn time. Two simultaneous
        # polls (Home widget + Audit page) then agree on the same
        # timestamp instead of one showing the parent click and the other
        # showing the fan-out moment.
        created_times = [c.created_at for c in children if c.created_at]
        start_iso = min(created_times).isoformat() if created_times else ""
        job_ids_sorted = sorted(str(c.id) for c in children)
        first = children[0]
        rows.append({
            "id": job_ids_sorted[0],
            "jobIds": job_ids_sorted,
            "start_time": start_iso,
            "operation": first.type.value if hasattr(first.type, "value") else str(first.type),
            "object": _render_object_label(
                is_preemptive=is_preemptive_group,
                preemptive_name=preemptive_names.get(group_key),
                total_resources=total_resources,
            ),
            "status": group_status,
            "finish_time": finish_iso,
            "details": details,
            "data_backed_up": data_backed_up,
            "total_data": total_data,
        })
    return rows


async def _refresh_running_jobs():
    """Background task: refresh data_backed_up/total_data for RUNNING jobs every second."""
    while True:
        try:
            async with async_session_factory() as db:
                result = await db.execute(select(Job).where(Job.status == JobStatus.RUNNING))
                running_jobs = result.scalars().all()
                new_cache = {
                    str(job.id): {
                        "data_backed_up": job.bytes_processed or 0,
                        "total_data": (job.result.get("total_bytes", 0) if job.result else 0),
                    }
                    for job in running_jobs
                }
                _running_job_cache.clear()
                _running_job_cache.update(new_cache)
        except Exception:
            pass
        await asyncio.sleep(1)


# ============================================================================
# Plan P4 — Nightly chat integrity verifier.
#
# Compares the row count in chat_thread_messages against the Graph
# ?$count=true ground truth for every chat that was recently drained.
# On mismatch beyond a small tolerance, flips
# chat_threads.drain_failure_state.integrity_gap=true — which the
# backup worker reads on the NEXT pass to override skip-claim and force
# a fresh full re-drain. This is the self-healing path that catches
# silent drops from pagination races, F6 in the plan.
#
# Cost — measured, NOT "1 call per chat" (2026-07-31): Graph does not
# support $count on chat messages, so count_chat_messages WALKS the whole
# message list, and `$top` is hard-capped at 50 on chatMessage collections
# (999 is a 400). Pages for a chat of m messages = ceil(m/50), so a sweep
# costs ~total_messages/50 + n_chats requests. This tenant's two
# chats-bearing accounts hold ~713k and ~285k distinct messages:
#
#   $top=999 (in theory)   998k/999 + n_chats  ~=  1.0k-5.2k calls/night
#   $top=999 (in fact)     n_chats calls, every one a 400 -> the verifier
#                          silently verified NOTHING
#   $top=50, unbounded     998k/50  + n_chats  ~= 20.0k-24.2k calls/night
#   $top=50 + this budget  <= CHAT_INTEGRITY_MAX_GRAPH_CALLS_PER_RUN (1500)
#
# 20k+ sequential requests overnight against a SIX-app registration pool
# (graph_client.py's "currently 20" comment is stale) can throttle straight
# into the 02:07 Gold run, so the sweep is bounded per run and switchable
# from the ConfigMap:
#
#   CHAT_INTEGRITY_ENABLED                  kill switch (default true)
#   CHAT_INTEGRITY_MAX_GRAPH_CALLS_PER_RUN  hard per-run request ceiling
#   CHAT_INTEGRITY_MAX_CHATS_PER_RUN        LIMIT on the candidate set
#   CHAT_INTEGRITY_MAX_PAGES_PER_CHAT       one chat cannot eat the budget
#
# Bounding costs coverage, so the candidate set is a per-night rotating
# sample (ORDER BY md5(date || chat_id)) rather than always the same first N
# chats, and every run prints checked / gaps / unverified / budget so a
# truncated sweep is never silent.
#
# Bounded by tests/services/test_chat_integrity_budget.py.
# ============================================================================

_CHAT_INTEGRITY_INTERVAL_S = int(
    os.getenv("CHAT_INTEGRITY_INTERVAL_S", str(24 * 3600)),
)
_CHAT_INTEGRITY_TOLERANCE_PCT = float(
    os.getenv("CHAT_INTEGRITY_TOLERANCE_PCT", "1.0"),
)

# Graph's hard $top cap for chatMessage collections. Keep in lockstep with
# shared/graph_client.py's chatMessage readers.
CHAT_MESSAGE_PAGE_SIZE = 50

CHAT_INTEGRITY_CANDIDATE_SQL = (
    "SELECT id, tenant_id, chat_id "
    "  FROM chat_threads "
    " WHERE last_drained_at > NOW() - INTERVAL '24 hours' "
    "   AND (drain_failure_state IS NULL "
    "        OR (drain_failure_state->>'class') IS NULL "
    "        OR (drain_failure_state->>'class') NOT IN "
    "             ('PERMISSION','GONE')) "
    " ORDER BY md5(:salt || chat_id) "
    " LIMIT :max_chats"
)


class ChatIntegrityLimits(NamedTuple):
    enabled: bool
    max_chats: int
    max_graph_calls: int
    max_pages_per_chat: int
    page_size: int


def _chat_integrity_int(env, key: str, default: int) -> int:
    """Env int with a floor of 1; garbage falls back to the default rather
    than crashing a nightly sweep on a typo in the ConfigMap."""
    try:
        return max(1, int(str(env.get(key, default)).strip()))
    except (TypeError, ValueError):
        return default


def chat_integrity_limits(env=None) -> ChatIntegrityLimits:
    """Per-run limits for the chat-integrity sweep, from the environment.

    Read per run (not at import) so a ConfigMap edit + rollout restart is
    enough to disable or throttle the sweep — no image rebuild.
    """
    env = os.environ if env is None else env
    return ChatIntegrityLimits(
        enabled=str(
            env.get("CHAT_INTEGRITY_ENABLED", "true"),
        ).strip().lower() in ("1", "true", "yes", "on"),
        max_chats=_chat_integrity_int(env, "CHAT_INTEGRITY_MAX_CHATS_PER_RUN", 500),
        max_graph_calls=_chat_integrity_int(
            env, "CHAT_INTEGRITY_MAX_GRAPH_CALLS_PER_RUN", 1500,
        ),
        max_pages_per_chat=_chat_integrity_int(
            env, "CHAT_INTEGRITY_MAX_PAGES_PER_CHAT", 40,
        ),
        page_size=CHAT_MESSAGE_PAGE_SIZE,
    )


def plan_chat_integrity_check(
    *,
    db_count: int,
    calls_used: int,
    limits: ChatIntegrityLimits,
) -> Tuple[str, int]:
    """Return ``(decision, pages_allowed)`` for one candidate chat.

    ``STOP_BUDGET`` ends the sweep (the run's request ceiling is spent);
    ``CHECK`` walks at most ``pages_allowed`` pages. The allowance is the
    smallest of the per-chat cap, what is left in the run budget, and what a
    healthy chat would actually need (``ceil(db_count/50) + 1`` — the +1 is
    the page that would reveal Graph holding MORE than the DB), so a small
    chat can never be charged the per-chat maximum.

    Pure function.
    """
    remaining = int(limits.max_graph_calls) - max(0, int(calls_used or 0))
    if remaining <= 0:
        return "STOP_BUDGET", 0
    n = max(0, int(db_count or 0))
    needed = (n + limits.page_size - 1) // limits.page_size + 1
    return "CHECK", max(1, min(limits.max_pages_per_chat, remaining, needed))


def chat_integrity_verdict(
    *,
    db_count: int,
    graph_total: Optional[int],
    partial_total: int,
    capped: bool,
    tolerance_pct: float,
) -> Tuple[str, Optional[int], Optional[float]]:
    """Return ``(verdict, graph_count_used, miss_pct)``.

    ``OK`` / ``GAP`` come from an exact Graph total. A walk truncated by the
    page cap yields only a LOWER BOUND, which can prove a gap
    (``GAP_LOWER_BOUND`` — we saw more messages than the DB stored) but can
    never disprove one: a truncated walk on a healthy 100k-message chat also
    "sees" fewer than the DB holds, and flagging that would force a nightly
    full re-drain of the largest mailbox in the tenant. Anything unproven is
    ``UNVERIFIED`` — explicitly not a clean bill of health.

    Pure function.
    """
    n = max(0, int(db_count or 0))
    if graph_total is not None:
        g = int(graph_total)
        if g <= 0:
            return "UNVERIFIED", None, None
        miss = abs(g - n) / float(g) * 100.0
        return ("OK" if miss <= tolerance_pct else "GAP"), g, miss
    lower = max(0, int(partial_total or 0))
    if capped and lower > 0 and n < lower:
        miss = (lower - n) / float(lower) * 100.0
        if miss > tolerance_pct:
            return "GAP_LOWER_BOUND", lower, miss
    return "UNVERIFIED", None, None


async def _verify_chat_integrity_once():
    """One BOUNDED sweep over a rotating sample of the chats that drained in
    the last 24h. For each, walk Graph's message list (page-capped) and
    compare to chat_thread_messages COUNT(*). Mark gaps.

    Bounded by CHAT_INTEGRITY_* — see the cost note above."""
    limits = chat_integrity_limits()
    if not limits.enabled:
        # Kill switch: checked before any DB session or Graph client so
        # flipping it off in the ConfigMap really does stop the sweep.
        print(
            "[CHAT-INTEGRITY] sweep DISABLED via CHAT_INTEGRITY_ENABLED "
            "— chat drop detection is off",
        )
        return
    try:
        from shared.graph_client import GraphClient as _GraphClient
    except Exception:
        # If GraphClient import fails (dev env without secrets), skip.
        return
    try:
        # Rotating sample: the LIMIT means one run cannot cover every chat,
        # so shuffle by (UTC date, chat_id) instead of leaving the same
        # first N chats as the only ones ever verified.
        _salt = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        async with async_session_factory() as db:
            chats = (await db.execute(
                text(CHAT_INTEGRITY_CANDIDATE_SQL),
                {"salt": _salt, "max_chats": limits.max_chats},
            )).all()
        if not chats:
            return
        # GraphClient(client_id, client_secret, tenant_id) — needs per-tenant
        # creds. Build a small (tenant_id -> GraphClient) cache so we only
        # instantiate once per tenant in this sweep. Skip a tenant entirely
        # if we can't resolve usable creds (dev envs without secrets, or a
        # tenant whose secret ref isn't fetchable) — better to no-op the
        # integrity check than crash the whole sweep with a TypeError.
        _gc_cache: Dict[str, Optional[Any]] = {}

        async def _gc_for_tenant(tid: str):
            if tid in _gc_cache:
                return _gc_cache[tid]
            try:
                async with async_session_factory() as ds:
                    t = await ds.get(Tenant, uuid.UUID(tid))
                if not t or not (t.client_id and t.external_tenant_id):
                    _gc_cache[tid] = None
                    return None
                client = _GraphClient(
                    client_id=t.client_id,
                    client_secret="",
                    tenant_id=t.external_tenant_id,
                )
                _gc_cache[tid] = client
                return client
            except Exception:
                _gc_cache[tid] = None
                return None

        gaps_found = 0
        checked = 0
        unverified = 0
        calls_used = 0
        truncated = False
        for c in chats:
            try:
                # Local DB count.
                async with async_session_factory() as db2:
                    n = (await db2.execute(text(
                        "SELECT COUNT(*) AS n FROM chat_thread_messages "
                        " WHERE chat_thread_id = :tid"
                    ), {"tid": str(c.id)})).scalar()
                if n is None:
                    continue
                # Graph ground-truth count.
                gc = await _gc_for_tenant(str(c.tenant_id))
                if gc is None:
                    continue
            except Exception:
                # Per-chat failure: skip and continue. Don't let one chat
                # tank the whole nightly sweep.
                continue
            # Budget gate is OUTSIDE the per-chat try so an exhausted run
            # ends the sweep instead of walking the rest of the sample.
            decision, pages_allowed = plan_chat_integrity_check(
                db_count=int(n), calls_used=calls_used, limits=limits,
            )
            if decision == "STOP_BUDGET":
                truncated = True
                break
            try:
                _st: Dict[str, Any] = {}
                graph_total = await gc.count_chat_messages(
                    c.chat_id, max_pages=pages_allowed, stats=_st,
                )
                calls_used += int(_st.get("pages") or 1)
                checked += 1
                verdict, graph_count, miss_pct = chat_integrity_verdict(
                    db_count=int(n),
                    graph_total=graph_total,
                    partial_total=int(_st.get("partial_total") or 0),
                    capped=bool(_st.get("capped")),
                    tolerance_pct=_CHAT_INTEGRITY_TOLERANCE_PCT,
                )
                if verdict == "UNVERIFIED":
                    # Not a clean bill of health — Graph refused, or the walk
                    # was page-capped without proving anything. Counted and
                    # reported, never silently treated as OK.
                    unverified += 1
                    if _st.get("capped"):
                        print(
                            f"[CHAT-INTEGRITY] chat={str(c.chat_id)[:12]} "
                            f"unverified: walk capped at {pages_allowed} page(s)"
                            f" (~{int(_st.get('partial_total') or 0)} msgs seen,"
                            f" db={int(n)}); raise "
                            f"CHAT_INTEGRITY_MAX_PAGES_PER_CHAT to verify it",
                        )
                    continue
                if verdict == "OK":
                    continue
                _lower_bound = verdict == "GAP_LOWER_BOUND"
                # Flag gap.
                async with async_session_factory() as db3:
                    await db3.execute(text(
                        "UPDATE chat_threads "
                        "   SET drain_failure_state = "
                        "       COALESCE(drain_failure_state, '{}'::jsonb) "
                        "       || CAST(:fs AS JSONB), "
                        "       updated_at = NOW() "
                        " WHERE id = :tid"
                    ), {
                        "tid": str(c.id),
                        "fs": json.dumps({
                            "integrity_gap": True,
                            "db_count": int(n),
                            "graph_count": int(graph_count),
                            "graph_count_is_lower_bound": _lower_bound,
                            "detected_at": datetime.now(timezone.utc).isoformat(),
                        }),
                    })
                    await db3.commit()
                gaps_found += 1
                # Emit an audit event so ops sees the gap immediately.
                try:
                    await create_audit_event({
                        "event_type": "INTEGRITY_GAP",
                        "severity": "HIGH",
                        "tenant_id": str(c.tenant_id),
                        "resource_type": "CHAT_THREAD",
                        "resource_id": str(c.id),
                        "details": {
                            "chat_id": c.chat_id,
                            "db_count": int(n),
                            "graph_count": int(graph_count),
                            "graph_count_is_lower_bound": _lower_bound,
                            "miss_pct": round(miss_pct or 0.0, 2),
                        },
                    })
                except Exception:
                    pass
            except Exception:
                # Per-chat failure: skip and continue. Don't let one chat
                # tank the whole nightly sweep.
                continue
        # Always summarise: a bounded sweep that covered 40 of 900 chats must
        # not read like a clean bill of health for the other 860.
        print(
            f"[CHAT-INTEGRITY] sweep done: checked={checked}/{len(chats)} "
            f"gaps={gaps_found} unverified={unverified} "
            f"graph_calls={calls_used}/{limits.max_graph_calls}"
            + (
                " — BUDGET EXHAUSTED, sample truncated (raise "
                "CHAT_INTEGRITY_MAX_GRAPH_CALLS_PER_RUN or lower "
                "CHAT_INTEGRITY_INTERVAL_S)" if truncated else ""
            )
            + (" — backups will re-drain" if gaps_found else "")
        )
    except Exception as e:
        print(f"[CHAT-INTEGRITY] sweep failed: {type(e).__name__}: {e}")


async def _chat_integrity_loop():
    # Initial delay so the worker starts up cleanly before the first sweep.
    await asyncio.sleep(60)
    while True:
        try:
            await _verify_chat_integrity_once()
        except Exception:
            pass
        await asyncio.sleep(_CHAT_INTEGRITY_INTERVAL_S)


# ============================================================================
# P2 — soft-delete purge sweep
#
# Rows soft-deleted via `archived_at` stay physically present for a 30-day
# grace period so an accidental tenant or chat archive can be reversed.
# After the grace window the purge worker hard-deletes them. Sweep runs
# hourly; the grace window is tunable via env.
# ============================================================================
_PURGE_GRACE_DAYS = int(os.getenv("ARCHIVED_PURGE_GRACE_DAYS", "30"))
_PURGE_INTERVAL_S = int(os.getenv("ARCHIVED_PURGE_INTERVAL_S", str(3600)))


async def _purge_archived_once():
    """Hard-delete soft-archived rows older than the grace window.
    Order matters: messages first, then threads, then tenants — RESTRICT
    FKs would otherwise reject the parent delete."""
    try:
        async with async_session_factory() as db:
            res1 = await db.execute(text(
                "DELETE FROM chat_thread_messages "
                " WHERE archived_at IS NOT NULL "
                "   AND archived_at < NOW() - make_interval(days => :d)"
            ), {"d": _PURGE_GRACE_DAYS})
            res2 = await db.execute(text(
                "DELETE FROM chat_threads "
                " WHERE archived_at IS NOT NULL "
                "   AND archived_at < NOW() - make_interval(days => :d)"
            ), {"d": _PURGE_GRACE_DAYS})
            res3 = await db.execute(text(
                "DELETE FROM tenants "
                " WHERE archived_at IS NOT NULL "
                "   AND archived_at < NOW() - make_interval(days => :d)"
            ), {"d": _PURGE_GRACE_DAYS})
            await db.commit()
            n1 = res1.rowcount or 0
            n2 = res2.rowcount or 0
            n3 = res3.rowcount or 0
            if n1 or n2 or n3:
                print(
                    f"[ARCHIVED-PURGE] removed "
                    f"{n1} messages, {n2} threads, {n3} tenants "
                    f"older than {_PURGE_GRACE_DAYS}d"
                )
    except Exception as e:
        print(f"[ARCHIVED-PURGE] sweep failed: {type(e).__name__}: {e}")


async def _archived_purge_loop():
    await asyncio.sleep(120)
    while True:
        try:
            await _purge_archived_once()
        except Exception:
            pass
        await asyncio.sleep(_PURGE_INTERVAL_S)


@app.on_event("startup")
async def startup():
    """Initialize message bus and start consumer on startup"""
    from shared import core_metrics
    from shared.graph_rate_limiter import graph_rate_limiter
    core_metrics.init()
    # Audit-log pulls call Graph: a refused Redis must stop the pod here, like the workers.
    await graph_rate_limiter.maybe_init_redis()
    await initialize_copy_guards(async_session_factory)
    await message_bus.connect()
    asyncio.create_task(consume_audit_events())
    asyncio.create_task(_refresh_running_jobs())
    asyncio.create_task(_chat_integrity_loop())
    asyncio.create_task(_archived_purge_loop())


@app.on_event("shutdown")
async def shutdown():
    """Disconnect message bus on shutdown"""
    await message_bus.disconnect()


RETENTION_ACTIONS = ("RETENTION_RUN", "RETENTION_SNAPSHOT_DELETED")

ACTIONS = {
    "RETENTION_RUN": "Scheduled retention run",
    "RETENTION_SNAPSHOT_DELETED": "Snapshot deleted by retention",
    "BACKUP_TRIGGERED": "Manual or scheduled backup triggered",
    "BACKUP_STARTED": "Backup job started executing",
    "BACKUP_COMPLETED": "Backup completed successfully",
    "BACKUP_FAILED": "Backup failed permanently",
    "BACKUP_CANCELLED": "Backup cancelled by user",
    "BACKUP_PREEMPTIVE": "Preemptive backup triggered (AI detection)",
    "BACKUP_SKIPPED_SLA_SCOPE": "Scheduled backup skipped because the assigned SLA does not cover the resource workload",
    "BACKUP_CYCLE_SKIPPED_OVERLAP": "Scheduled backup cycle skipped because the previous cycle for this SLA policy was still running",
    "BACKUP_CYCLE_OVERLAP_OVERRIDE": "Previous backup cycle exceeded the overlap horizon — a new cycle was dispatched anyway (investigate the stuck cycle)",
    "BACKUP_CYCLE_PARTIAL_OVERLAP": "Previous backup cycle was still draining — the resources actually running were held and the rest of the policy dispatched",
    "BACKUP_DEFERRED_CONCURRENCY_CAP": "Resources held back from this backup cycle by the SLA policy's max_concurrent_backups cap",
    "BACKUP_CYCLE_WAVE_DISPATCHED": "Backup cycle wave dispatched — resources the concurrency cap had deferred were released as in-flight work finished",
    "BACKUP_CYCLE_INCOMPLETE": "Backup cycle closed with eligible resources never dispatched — the concurrency cap was never free long enough (raise max_concurrent_backups or shorten the cadence)",
    "RESTORE_TRIGGERED": "Restore job triggered",
    "RESTORE_RUNNING": "Restore job picked up by worker",
    "RESTORE_COMPLETED": "Restore completed",
    "RESTORE_FAILED": "Restore failed",
    "RESTORE_CANCELLED": "Restore cancelled by user",
    "RESTORE_PROVIDER_FINISHED": "Azure operation finished after recovery cancellation",
    "EXPORT_TRIGGERED": "Export job triggered",
    "EXPORT_RUNNING": "Export preparation started",
    "EXPORT_FAILED": "Export preparation failed",
    "CHAT_EXPORT_START": "Chat export requested",
    "CHAT_EXPORT_RUNNING": "Chat export preparation started",
    "CHAT_EXPORT_FAILED": "Chat export preparation failed",
    "CHAT_EXPORT_COMPLETED": "Chat export prepared",
    "CHAT_EXPORT_FORCE_DELETED": "Chat export deleted by administrator",
    "EXPORT_COMPLETED": "Export completed",
    "EXPORT_CANCELLED": "Export cancelled by user",
    "CHAT_EXPORT_CANCELLED": "Chat export cancelled",
    "EXPORT_DOWNLOADED": "Export file downloaded",
    "EXPORT_DOWNLOAD_FAILED": "Export file download failed",
    "EXPORT_DOWNLOAD_STARTED": "Export file download started",
    "EXPORT_DOWNLOAD_CANCELLED": "Export file download cancelled",
    "FILE_DOWNLOAD_STARTED": "Snapshot file download started",
    "FILE_DOWNLOAD_FAILED": "Snapshot file download failed",
    "FILE_DOWNLOAD_CANCELLED": "Snapshot file download cancelled",
    "FILE_DOWNLOADED": "Single file downloaded from a snapshot",
    "AZURE_DB_DOWNLOAD": "Azure DB download (SQL / PostgreSQL)",
    "AZURE_VM_DOWNLOAD": "Azure VM download (configuration / volume files)",
    "DISCOVERY_RUN": "Resource discovery executed",
    "TIER2_RESOURCES_DISCOVERED": "Per-user content (Mail/OneDrive/Contacts/Calendar/Chats) discovered",
    "BULK_BACKUP_PENDING_DISCOVERY": "Bulk backup deferred Tier-2 discovery for users without per-content rows",
    "SLA_CREATED": "SLA policy created",
    "SLA_UPDATED": "SLA policy updated",
    "SLA_DELETED": "SLA policy deleted",
    "SLA_ASSIGNED": "SLA policy assigned to resource(s)",
    "SLA_UNASSIGNED": "SLA policy removed from resource(s)",
    "RESOURCE_ARCHIVED": "Resource archived",
    "RESOURCE_UNARCHIVED": "Resource unarchived",
    "RESOURCE_DELETED": "Resource deleted",
    "SNAPSHOT_DELETED": "Snapshot deleted",
    "CONTENT_VIEWED": "Backup content browsed/viewed",
    "LOGIN_SUCCESS": "User login successful",
    "LOGIN_FAILED": "User login failed",
    "RANSOMWARE_SIGNAL": "AI ransomware signal detected",
}

# Built-in audit filter presets surfaced to the UI via /audit/presets
AUDIT_PRESETS = [
    {"key": "retention", "label": "Retention", "actions": list(RETENTION_ACTIONS)},
    {"key": "chat_exports", "label": "Chat exports",
     "actions": ["CHAT_EXPORT_START", "CHAT_EXPORT_RUNNING", "CHAT_EXPORT_FAILED", "CHAT_EXPORT_COMPLETED", "CHAT_EXPORT_CANCELLED",
                 "CHAT_EXPORT_DOWNLOADED", "CHAT_EXPORT_FORCE_DELETED"]},
]

WARNING_ACTIVITY_ACTIONS = {
    "BACKUP_SKIPPED_SLA_SCOPE",
    # Cycle-level dispatch decisions (2026-08-05). These MUST be visible:
    # a skipped cycle or a silently-trimmed resource is a coverage gap,
    # and the original trim had no log line and no event at all — which
    # is how Gold missed its 8h SLA with no trace. Emitted once per tick
    # (not per resource) so a 33-resource deferral doesn't flood the feed;
    # per-resource detail lives in details.resource_ids.
    "BACKUP_CYCLE_SKIPPED_OVERLAP",
    "BACKUP_CYCLE_OVERLAP_OVERRIDE",
    # A partial dispatch is still a coverage gap for the held resources, so it
    # must surface as a warning too — silently holding a resource is how the
    # 2026-08-06 02:07Z loss went unnoticed.
    "BACKUP_CYCLE_PARTIAL_OVERLAP",
    "BACKUP_DEFERRED_CONCURRENCY_CAP",
    # 2026-09-03: deferral is routine now that the drain re-dispatches it
    # in waves; the real coverage gap is a cycle that CLOSES with work
    # never dispatched. Waves themselves are progress, not warnings.
    "BACKUP_CYCLE_INCOMPLETE",
}
# RANSOMWARE_SIGNAL deliberately excluded — it belongs in the Audit + Risk
# tabs, not the Tasks/Activity feed (it isn't a job outcome).

# Discovery events (run start + completion, per-tenant) are surfaced in the
# activity feed so users can see auto- and manual-triggered discoveries.
DISCOVERY_ACTIVITY_ACTIONS = {"DISCOVERY_STARTED", "DISCOVERY_RUN"}

# Two DISCOVERY_STARTED events for the same (tenant, resource_type) within
# this window and with no DISCOVERY_RUN between them are one logical start
# (historically: manual trigger double-emit, ~1s apart). Used by both
# discovery-pairing sites below.
_DUP_STARTED_WINDOW_S = 120

# How many candidate rows per source the Activity feed scans before it stops
# counting. Must NOT depend on page/size — that dependency is what made
# `total` vary with the request (2026-08-12). Sized well above the live feed
# (~1.6k batches + ~125 discovery events) so `total` is exact in practice;
# raise it if a tenant ever legitimately exceeds it, and watch `total_capped`.
ACTIVITY_SCAN_CAP = int(os.environ.get("ACTIVITY_SCAN_CAP", "5000"))

# Statement timeout for the batch Activity feed's queries, under api-gateway's 60 s read timeout.
# Without it a slow rollup kept running after the gateway had answered 504, and TM's ~15 s polls
# stacked up behind it (catalogue #20). The rollup takes 0.5-0.8 s on TM's 30 days and ~9 s at 10x.
ACTIVITY_ROLLUP_TIMEOUT_MS = int(os.environ.get("ACTIVITY_ROLLUP_TIMEOUT_MS", "20000"))


def _rollup_limits():
    """For the transaction that reads the rollup. No jit: compiling it takes 2-4 s, more than running it. A plan of its
    own each time: from the 6th use of a kept statement on Postgres may plan it without looking at the ids, and reads
    all runs again (a page of 500: 0.2 s, then 11 s)."""
    return text("SELECT set_config('statement_timeout', '%d', true), set_config('jit', 'off', true), "
                "set_config('plan_cache_mode', 'force_custom_plan', true)" % int(ACTIVITY_ROLLUP_TIMEOUT_MS))


M365_RESOURCE_TYPES = {
    ResourceType.MAILBOX,
    ResourceType.SHARED_MAILBOX,
    ResourceType.ROOM_MAILBOX,
    ResourceType.ONEDRIVE,
    ResourceType.SHAREPOINT_SITE,
    ResourceType.TEAMS_CHANNEL,
    ResourceType.TEAMS_CHAT,
    ResourceType.ENTRA_USER,
    ResourceType.ENTRA_GROUP,
    ResourceType.M365_GROUP,
    ResourceType.ENTRA_DIRECTORY,
    ResourceType.ENTRA_APP,
    ResourceType.ENTRA_DEVICE,
    ResourceType.ENTRA_SERVICE_PRINCIPAL,
    ResourceType.POWER_BI,
    ResourceType.POWER_APPS,
    ResourceType.POWER_AUTOMATE,
    ResourceType.POWER_DLP,
    ResourceType.COPILOT,
    ResourceType.PLANNER,
    ResourceType.TODO,
    ResourceType.ONENOTE,
    ResourceType.DYNAMIC_GROUP,
    # Tier-2 per-user content types — Tier-1 ENTRA_USER discovers the user,
    # Tier-2 fans out into USER_* rows that carry the actual backup work.
    # Omitting them here made the M365 Activity filter drop every Tier-2
    # fan-out job, so the homepage "Recent Activity" tile showed only the
    # 9-resource ENTRA_USER metadata bulk (~130 KB) and flipped to "Done"
    # while USER_ONEDRIVE / USER_MAIL / USER_CHATS were still running on
    # MANUAL_BATCH-triggered child jobs — same bug class as the one already
    # fixed in dashboard-service M365_RESOURCE_TYPES.
    ResourceType.USER_MAIL,
    ResourceType.USER_ONEDRIVE,
    ResourceType.USER_CONTACTS,
    ResourceType.USER_CALENDAR,
    ResourceType.USER_CHATS,
    ResourceType.TEAMS_CHAT_EXPORT,
}

AZURE_RESOURCE_TYPES = {
    ResourceType.AZURE_VM,
    ResourceType.AZURE_SQL_DB,
    ResourceType.AZURE_POSTGRESQL,
    ResourceType.AZURE_POSTGRESQL_SINGLE,
    ResourceType.RESOURCE_GROUP,
}


def _parse_service_type(service_type: Optional[str]) -> Optional[str]:
    if not service_type:
        return None
    normalized = service_type.lower()
    if normalized not in ("m365", "azure"):
        raise HTTPException(status_code=400, detail="Unsupported serviceType. Expected 'm365' or 'azure'.")
    return normalized


def _resource_types_for_service(service_type: Optional[str]):
    if service_type == "m365":
        return M365_RESOURCE_TYPES
    if service_type == "azure":
        return AZURE_RESOURCE_TYPES
    return None


@app.get("/health")
async def health():
    return {"status": "healthy", "service": "audit-log"}


# Job types the batch feed lists one row per Job (no backup rollup exists for them).
_PER_JOB_ACTIVITY_TYPES = ("RESTORE", "EXPORT")

_JOB_STATUS_LABELS = {
    JobStatus.COMPLETED: "Done",
    JobStatus.RUNNING: "In Progress",
    JobStatus.FAILED: "Failed",
    JobStatus.CANCELLED: "Canceled",
    JobStatus.PARTIAL: "Partial",
    JobStatus.PENDING: "In Progress",
    JobStatus.CANCELLING: "In Progress",
    JobStatus.QUEUED: "In Progress",
    JobStatus.RETRYING: "In Progress",
}


def _job_filters(operation, status):
    """Filter on the same operation and status that the Activity row displays."""
    from shared.export_jobs import EXPORT_RESTORE_TYPES
    filters = []
    op = operation.upper() if operation else None
    if op in ("RESTORE", "EXPORT"):
        mode = func.coalesce(func.json_extract_path_text(Job.spec, "restore_type"),
                             func.json_extract_path_text(Job.spec, "restoreType"), "")
        via_restore = mode.in_(sorted(EXPORT_RESTORE_TYPES))
        if op == "EXPORT":
            filters.append(or_(Job.type == "EXPORT", and_(Job.type == "RESTORE", via_restore)))
        else:
            filters.append(and_(Job.type == "RESTORE", ~via_restore))
    elif op:
        filters.append(Job.type == op)
    if status:
        filters.append(Job.status.in_([state for state, label in _JOB_STATUS_LABELS.items() if label == status]))
    return filters


def _batch_activity_sources(operation, status):
    op_upper = operation.upper() if operation else None
    include_backup = op_upper is None or op_upper == "BACKUP"
    include_discovery = op_upper is None or op_upper == "DISCOVERY"
    include_jobs = op_upper is None or op_upper in _PER_JOB_ACTIVITY_TYPES
    include_warnings = include_backup
    if status == "Warning":
        include_backup = False
        include_discovery = False
        include_jobs = False
    elif status in ("Done", "Partial", "In Progress", "Failed", "Canceled"):
        include_warnings = False
    return include_backup, include_discovery, include_warnings, include_jobs


async def _job_requesters(db, jobs):
    """Only successful submissions identify the requester. Ignore later operators
    (cancel, download), worker events and historical caller-supplied job specs."""
    ids = [j.id for j in jobs]
    if not ids:
        return {}
    rows = (await db.execute(
        select(AuditEvent.job_id, AuditEvent.tenant_id, AuditEvent.actor_email)
        .where(AuditEvent.job_id == any_(bindparam(None, ids, type_=ARRAY(PGUUID(as_uuid=True)))),
               AuditEvent.action.in_(("RESTORE_TRIGGERED", "EXPORT_TRIGGERED", "CHAT_EXPORT_START", "BACKUP_TRIGGERED")),
               AuditEvent.outcome.in_(("IN_PROGRESS", "SUCCESS")), AuditEvent.actor_type == "USER",
               AuditEvent.actor_email.isnot(None))
        .order_by(AuditEvent.occurred_at, AuditEvent.id)
    )).all()
    tenants = {j.id: j.tenant_id for j in jobs}
    emails = {}
    for job_id, tenant_id, email in rows:
        if tenant_id and tenant_id == tenants.get(job_id):
            emails.setdefault(job_id, email)
    return emails


def _job_activity_row(job, resource_name, issue="", requester=None):
    from shared.export_jobs import activity_operation, export_availability
    cached = _running_job_cache.get(str(job.id), {})
    return {
        **export_availability(job),
        "id": str(job.id),
        "start_time": job.created_at.isoformat() if job.created_at else "",
        "operation": activity_operation(job),
        "actorEmail": requester,
        "object": resource_name,
        "status": _JOB_STATUS_LABELS.get(job.status, "In Progress"),
        "finish_time": job.completed_at.isoformat() if job.completed_at else "",
        "details": _compute_details(job, issue),
        "data_backed_up": cached.get("data_backed_up", job.bytes_processed or 0),
        "total_data": cached.get("total_data") or (job.result.get("total_bytes", 0) if job.result else 0),
        "unavailable_attachment_count": (job.result or {}).get("unavailable_attachment_count", 0),
    }


def _inclusive_end(value: Optional[str]) -> Optional[str]:
    """Expand the date picker’s YYYY-MM-DD, preserving explicit timestamp boundaries."""
    if isinstance(value, str) and len(value) == 10 and value[4] == value[7] == "-":
        return value + "T23:59:59.999999"
    return value


async def _batch_job_activity_rows(db, *, tenant_id, start_date, end_date, operation, limit, status, resource_types=None):
    """RESTORE/EXPORT rows for the batch feed: one row per Job, as group=job shows them."""
    filters = [Job.type.in_(_PER_JOB_ACTIVITY_TYPES), *_job_filters(operation, status)]
    if resource_types:
        filters.append(Job.resource_id.in_(select(Resource.id).where(Resource.type.in_(resource_types))))
    if tenant_id:
        filters.append(Job.tenant_id == uuid.UUID(tenant_id))
    if start_date:
        filters.append(Job.created_at >= datetime.fromisoformat(start_date))
    if end_date:
        filters.append(Job.created_at <= datetime.fromisoformat(end_date))
    jobs = (await db.execute(
        select(Job).where(and_(*filters)).order_by(desc(Job.created_at)).limit(limit)
    )).scalars().all()
    names: Dict[Any, str] = {}
    resource_ids = list({j.resource_id for j in jobs if j.resource_id is not None})
    if resource_ids:
        names = dict((await db.execute(select(Resource.id, Resource.display_name).where(
            Resource.id == any_(bindparam(None, resource_ids, type_=ARRAY(PGUUID(as_uuid=True)))),
        ))).all())
    issues = await _job_issue_texts(db, jobs)
    requesters = await _job_requesters(db, jobs)
    rows = [
        _job_activity_row(j, names.get(j.resource_id) or "Bulk Operation", issues.get(str(j.id), ""), requesters.get(j.id))
        for j in jobs
    ]
    return [r for r in rows if not status or r["status"] == status]


async def _discovery_rows(db, tenant_id, service, start_date, end_date, operation, status):
    if (operation and operation.upper() != "DISCOVERY") or status == "Warning":
        return [], False
    stmt = _activity_event_query(
        DISCOVERY_ACTIVITY_ACTIONS, tenant_id=tenant_id, start_date=start_date, end_date=end_date,
        limit=ACTIVITY_SCAN_CAP, resource_type=service.upper() if service else None,
    )
    events = (await db.execute(stmt)).scalars().all()
    return _discovery_activity_rows(events, status), len(events) >= ACTIVITY_SCAN_CAP


def _activity_event_query(actions, *, tenant_id, start_date, end_date, limit,
                          resource_types=None, resource_type=None):
    filters = [AuditEvent.action.in_(actions)]
    if tenant_id:
        filters.append(AuditEvent.tenant_id == uuid.UUID(tenant_id))
    if start_date:
        filters.append(AuditEvent.occurred_at >= datetime.fromisoformat(start_date))
    if end_date:
        filters.append(AuditEvent.occurred_at <= datetime.fromisoformat(end_date))
    if resource_types:
        filters.append(AuditEvent.resource_type.in_(resource_types))
    if resource_type:
        filters.append(AuditEvent.resource_type == resource_type)
    return (
        select(AuditEvent).where(and_(*filters))
        .order_by(desc(AuditEvent.occurred_at)).limit(limit)
    )


def _bare_batch_row(batch_id, started_at):
    """A backup of the feed before its details are read: enough to count and order it."""
    return {"id": batch_id, "batchId": batch_id, "operation": "BACKUP", "bare": True,
            "start_time": started_at.isoformat() if started_at else ""}


AZURE_DOWNLOAD_ACTIONS = ("AZURE_DB_DOWNLOAD", "AZURE_VM_DOWNLOAD")
M365_DOWNLOAD_ACTIONS = (
    "FILE_DOWNLOAD_STARTED", "FILE_DOWNLOADED", "FILE_DOWNLOAD_FAILED", "FILE_DOWNLOAD_CANCELLED",
    "EXPORT_DOWNLOAD_STARTED", "EXPORT_DOWNLOADED", "EXPORT_DOWNLOAD_FAILED", "EXPORT_DOWNLOAD_CANCELLED",
)


async def _download_rows(db, *, tenant_id, service, start_date, end_date, operation, status):
    """Pair authenticated download events before applying status and pagination."""
    if (operation and operation.upper() != "DOWNLOAD") or status == "Warning":
        return [], False
    actions = {"m365": M365_DOWNLOAD_ACTIONS, "azure": AZURE_DOWNLOAD_ACTIONS}.get(
        service, AZURE_DOWNLOAD_ACTIONS + M365_DOWNLOAD_ACTIONS)
    query = _activity_event_query(
        actions, tenant_id=tenant_id,
        start_date=start_date, end_date=end_date, limit=2 * ACTIVITY_SCAN_CAP,
    )
    events = (await db.execute(query)).scalars().all()
    grouped = {}
    for event in events:
        details = event.details or {}
        key = (event.tenant_id, event.resource_id, event.snapshot_id, event.actor_id,
               event.action.split("_DOWNLOAD")[0], details.get("item_id"), details.get("download_id") or str(event.id))
        grouped.setdefault(key, []).append(event)
    labels = {"IN_PROGRESS": "In Progress", "SUCCESS": "Done", "FAILURE": "Failed",
              "CANCELLED": "Canceled", "PARTIAL": "Partial"}
    rows = []
    for pair in grouped.values():
        event = next((e for e in pair if e.outcome != "IN_PROGRESS"), pair[0])
        label = labels.get(event.outcome, "Failed")
        if status and status != label:
            continue
        details = event.details or {}
        kind = details.get("kind") or details.get("itemType") or details.get("mode") or event.resource_type or "File"
        description = f"{str(kind).replace('_', ' ')} download"
        if details.get("reason") == "EXPORT_EXPIRED":
            description += " · export expired"
        if details.get("mode") == "browser_json" and event.outcome == "PARTIAL":
            description += " · saved backup metadata because live details were unavailable"
        if details.get("failed_count"):
            description += f" · {details['failed_count']} unavailable"
        rows.append({
            "id": str(pair[-1].id), "operation": "DOWNLOAD",
            "actorEmail": getattr(event, "actor_email", None),
            "object": details.get("filename") or event.resource_name or event.resource_type or "File",
            "status": label, "details": description,
            "start_time": pair[-1].occurred_at.isoformat(),
            "finish_time": event.occurred_at.isoformat() if label != "In Progress" else "",
        })
    return rows, len(events) >= 2 * ACTIVITY_SCAN_CAP


async def _batch_backup_activity_rows(db, *, tenant_id, start_date, end_date, limit, status, bare=False, batch_ids=None,
                                      scan=None):
    from shared.batch_rollup import build_batch_keys_query, build_batch_rollup_query, shape_batch_row

    items = []
    if bare:
        stmt = build_batch_keys_query(tenant_id=tenant_id, start_date=start_date, end_date=end_date, limit=limit)
        rows = (await activity_phase("batch_db_including_pool", db.execute(stmt))).all()
        if scan is not None:
            scan["backup_capped"] = len(rows) >= limit
        return [_bare_batch_row(r.batch_id, r.started_at) for r in rows]
    stmt = build_batch_rollup_query(
        tenant_id=tenant_id,
        start_date=start_date,
        end_date=end_date,
        operation="BACKUP",
        size=limit,
        offset=0,
        **({"batch_ids": batch_ids} if batch_ids else {}),
    )
    rows = (await activity_phase("batch_db_including_pool", db.execute(stmt))).all()
    if scan is not None:
        scan["backup_capped"] = len(rows) >= limit
    for r in rows:
        row = shape_batch_row(r)
        if status and status != "Warning":
            w = row.get("warnings")
            # "Partial" = Done with partial/failed warnings, the feed's view of a PARTIAL job.
            partial = (row.get("status") == "Done" and isinstance(w, dict)
                       and (w.get("partial") or 0) + (w.get("failed") or 0) > 0)
            if ("Partial" if partial else row.get("status")) != status:
                continue
        items.append(row)
    return items


def _ransomware_warning_message(details):
    anomaly = details.get("anomaly_type") or "Anomaly"
    avg_prior = details.get("avg_prior_item_count")
    current = details.get("current_item_count")
    drop_pct = details.get("drop_pct")
    deleted_items = details.get("deleted_item_count")
    if anomaly == "ITEM_MASS_DELETION" and deleted_items is not None and avg_prior is not None:
        pct = f" ({drop_pct}% of live inventory)" if drop_pct is not None else ""
        return f"Ransomware signal: {deleted_items} items deleted{pct}."
    if anomaly == "ITEM_COUNT_DROP" and avg_prior is not None and current is not None:
        pct = f" ({drop_pct}% drop)" if drop_pct is not None else ""
        return f"Ransomware signal: item count dropped from avg {avg_prior} to {current}{pct}."
    return f"Ransomware signal detected ({anomaly})."


def _warning_activity_row(event):
    details = event.details or {}
    message = details.get("message")
    if not message:
        if event.action == "RANSOMWARE_SIGNAL":
            message = _ransomware_warning_message(details)
        elif event.action == "BACKUP_SKIPPED_SLA_SCOPE":
            message = "Backup skipped because the assigned SLA does not cover this resource type."
        else:
            message = ACTIONS.get(event.action, event.action)
    occurred_at = event.occurred_at.isoformat() if event.occurred_at else ""
    return {
        "id": f"audit-{event.id}",
        "start_time": occurred_at,
        "operation": "BACKUP",
        "object": event.resource_name or event.resource_type or "Unknown resource",
        "status": "Warning",
        "finish_time": occurred_at,
        "details": message,
    }


def _deduplicate_discovery_starts(started_sorted, run_sorted):
    # Collapse duplicate STARTEDs (same key, ≤120s apart, no RUN
    # between) so an orphan start cannot claim the next run’s terminal event.
    _dedup_started: List[AuditEvent] = []
    _last_started_at: Dict[Any, datetime] = {}
    for s in started_sorted:
        key = (s.tenant_id, s.resource_type)
        s_at = s.occurred_at or datetime.min
        prev_at = _last_started_at.get(key)
        if prev_at is not None and (s_at - prev_at).total_seconds() <= _DUP_STARTED_WINDOW_S:
            run_between = any(
                (r.tenant_id, r.resource_type) == key
                and prev_at <= (r.occurred_at or datetime.min) <= s_at
                for r in run_sorted
            )
            if not run_between:
                _last_started_at[key] = s_at
                continue
        _last_started_at[key] = s_at
        _dedup_started.append(s)
    return _dedup_started


def _pair_discovery_events(events):
    started_sorted = sorted(
        (e for e in events if e.action == "DISCOVERY_STARTED"),
        key=lambda e: e.occurred_at or datetime.min,
    )
    run_sorted = sorted(
        (e for e in events if e.action == "DISCOVERY_RUN"),
        key=lambda e: e.occurred_at or datetime.min,
    )
    started_sorted = _deduplicate_discovery_starts(started_sorted, run_sorted)
    run_buckets: Dict[Any, List[AuditEvent]] = {}
    for r in run_sorted:
        run_buckets.setdefault((r.tenant_id, r.resource_type), []).append(r)
    paired_run_ids: Set[Any] = set()
    paired: List[Tuple[AuditEvent, Optional[AuditEvent]]] = []
    for s in started_sorted:
        bucket = run_buckets.get((s.tenant_id, s.resource_type), [])
        match: Optional[AuditEvent] = None
        while bucket:
            candidate = bucket[0]
            if (candidate.occurred_at or datetime.min) >= (s.occurred_at or datetime.min) \
                    and candidate.id not in paired_run_ids:
                match = candidate
                paired_run_ids.add(candidate.id)
                bucket.pop(0)
                break
            bucket.pop(0)
        paired.append((s, match))
    orphan_runs = [r for r in run_sorted if r.id not in paired_run_ids]

    return paired, orphan_runs


def _discovery_outcome(run, disco_type):
    if run is None:
        return "In Progress", f"{disco_type} discovery in progress", ""
    outcome = (run.outcome or "").upper()
    if outcome == "SUCCESS":
        disco_status = "Done"
        found = (run.details or {}).get("resourcesFound")
        detail_text = f"{disco_type} discovery completed"
        if found is not None:
            detail_text += f" — {found} resources"
    elif outcome == "FAILURE":
        disco_status = "Failed"
        err = (run.details or {}).get("error") or "unknown error"
        detail_text = f"{disco_type} discovery failed: {err}"
    else:
        disco_status = "In Progress"
        detail_text = f"{disco_type} discovery"
    finish_time = run.occurred_at.isoformat() if run.occurred_at else ""
    return disco_status, detail_text, finish_time


def _discovery_activity_row(started, run, status):
    anchor = started or run
    if anchor is None:
        return None
    details_src = (run.details if run else started.details) or {}
    disco_type = details_src.get("type") or anchor.resource_type or "Discovery"
    disco_status, detail_text, finish_time = _discovery_outcome(run, disco_type)
    if status and status != disco_status:
        return None
    anchor_for_id = run or started
    start_time = anchor.occurred_at
    object_name = (started.resource_name if started else None) \
        or (run.resource_name if run else None) or disco_type
    return {
        "id": f"discovery-{anchor_for_id.id}",
        "start_time": start_time.isoformat() if start_time else "",
        "operation": "DISCOVERY",
        "object": object_name,
        "status": disco_status,
        "finish_time": finish_time,
        "details": detail_text,
    }


def _discovery_activity_rows(events, status):
    paired, orphan_runs = _pair_discovery_events(events)
    items = []
    for started, run in paired:
        row = _discovery_activity_row(started, run, status)
        if row:
            items.append(row)
    for run in orphan_runs:
        row = _discovery_activity_row(None, run, status)
        if row:
            items.append(row)
    return items


@activity_span("batch_with_shape")
async def _list_activities_batch(
    *,
    tenantId: Optional[str],
    serviceType: Optional[str],
    start_date: Optional[str],
    end_date: Optional[str],
    operation: Optional[str],
    status: Optional[str],
    page: int,
    size: int,
    bare: bool = False,
) -> Dict[str, Any]:
    """Batch-aggregated Activity feed. ``bare``: its backups as _bare_batch_row.

    Delegates SQL + row shaping to ``shared.batch_rollup``. One row per
    ``spec.batch_id`` (or per job_id for legacy single-Job rows that
    predate batch_id propagation). Status is rolled up across Jobs +
    Snapshots + snapshot_partitions — see the design at
    ``docs/superpowers/specs/2026-05-15-activity-batch-rollup-design.md``.

    ``serviceType`` is intentionally NOT applied as a post-filter in
    v1: the rollup CTE doesn't carry resource-type discrimination per
    row, and a per-batch resource-type lookup would balloon to one
    extra round-trip per page. The Activity page is already scoped by
    tenantId, which covers the common case. Cross-service filtering
    stays accurate on the legacy per-Job path (``?group=job``).
    """
    service_key = _parse_service_type(serviceType)
    service_resource_types = _resource_types_for_service(service_key)
    service_type_values = (
        {rt.value if hasattr(rt, "value") else str(rt) for rt in service_resource_types}
        if service_resource_types else None
    )
    include_backup, include_discovery, include_warnings, include_jobs = _batch_activity_sources(operation, status)

    # Scan window is a FIXED cap, deliberately not derived from page/size.
    #
    # It used to be ``max(size, page * size)``, which made ``total`` below —
    # computed as ``len(items)`` — report "rows I happened to fetch" rather
    # than "rows that match". Measured 2026-08-12 on prod, same filter set:
    #   size=10 -> total=25    size=50  -> total=93    size=200 -> total=280
    #   page=2  -> total=168   page=4   -> total=280
    # The UI trusts total for its page count, so Next died at page 2 of ~6
    # and roughly two thirds of the activity history was unreachable.
    #
    # A single COUNT(*) is not available here: `items` is a UNION of three
    # sources (batch rollup, discovery audit events, warnings) that are then
    # de-duplicated and status-filtered in Python, so a SQL count would drift
    # from the list it claims to describe. Scanning a fixed window and
    # counting the merged result keeps total EXACT up to the cap and, above
    # all, STABLE across page and size. `total_capped` tells the caller when
    # the number is a floor rather than a count.
    fetch_limit = ACTIVITY_SCAN_CAP
    items: List[Dict[str, Any]] = []
    backup_timed_out = False
    discovery_capped = False
    scan = {}

    async with async_session_factory() as db:
        await db.execute(_rollup_limits())
        if include_backup:
            # A timed-out rollup costs only the backup rows: the savepoint keeps the
            # transaction usable for the warning and discovery sources.
            try:
                async with db.begin_nested():
                    rows = await _batch_backup_activity_rows(
                        db, tenant_id=tenantId, start_date=start_date,
                        end_date=end_date, limit=fetch_limit, status=status, bare=bare, scan=scan,
                    )
                items.extend(rows)
            except DBAPIError as exc:
                if first_db_sqlstate(exc) != "57014":  # query_canceled (statement timeout)
                    raise
                backup_timed_out = True
                logging.getLogger(__name__).warning(
                    "activity backup rollup hit its %d ms statement timeout", ACTIVITY_ROLLUP_TIMEOUT_MS)
        if include_warnings:
            stmt = _activity_event_query(
                WARNING_ACTIVITY_ACTIONS, tenant_id=tenantId,
                start_date=start_date, end_date=end_date, limit=fetch_limit,
                resource_types=service_type_values,
            )
            events = (await activity_phase("warnings_db_including_pool", db.execute(stmt))).scalars().all()
            items.extend(_warning_activity_row(event) for event in events)
        if include_discovery:
            stmt = _activity_event_query(
                DISCOVERY_ACTIVITY_ACTIONS, tenant_id=tenantId,
                start_date=start_date, end_date=end_date, limit=fetch_limit,
                resource_type=service_key.upper() if service_key else None,
            )
            events = (await activity_phase("discovery_db_including_pool", db.execute(stmt))).scalars().all()
            discovery_capped = len(events) >= fetch_limit
            items.extend(_discovery_activity_rows(events, status))
        if include_jobs:
            items.extend(await _batch_job_activity_rows(
                db, tenant_id=tenantId, start_date=start_date, end_date=end_date,
                operation=operation, limit=fetch_limit, status=status, resource_types=service_resource_types,
            ))

        downloads, downloads_capped = await _download_rows(
            db, tenant_id=tenantId, service=service_key, start_date=start_date, end_date=end_date,
            operation=operation, status=status,
        )
        items.extend(downloads)
    # Merge + sort + paginate.
    items.sort(key=lambda it: it.get("start_time") or "", reverse=True)
    total = len(items)
    # Any source hitting the scan cap means `total` is a floor, not a count.
    capped = total >= ACTIVITY_SCAN_CAP or discovery_capped or downloads_capped or scan.get("backup_capped", False)
    start_idx = (page - 1) * size
    page_items = items[start_idx:start_idx + size]
    return {
        "items": page_items,
        "total": total,
        "total_capped": capped,
        "page":  page,
        "size":  size,
        "has_more": (page * size) < total,
        "backup_rollup_timed_out": backup_timed_out,
    }


@activity_span("batch_v2_with_shape")
async def _list_activities_batch_v2(
    *,
    tenantId: Optional[str],
    start_date: Optional[str],
    end_date: Optional[str],
    operation: Optional[str],
    status: Optional[str],
    limit: int,
    bare: bool = False,
    batch_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """BACKUP rows read directly from backup_batches: all, those of ``batch_ids``, or ``bare`` (_bare_batch_row).

    Active when settings.BATCH_ROW_REDESIGN_ENABLED. Returns the same
    row shape as the legacy CTE rollup so the caller can union them.
    """
    if operation and operation.upper() != "BACKUP":
        return []
    async with async_session_factory() as session:
        await session.execute(text("SET LOCAL lock_timeout = '2s'"))
        await session.execute(text("SET LOCAL statement_timeout = '15s'"))
        await session.execute(text("SET LOCAL TRANSACTION READ ONLY"))

        params: Dict[str, Any] = {"size": limit}
        where_clauses = ["1=1"]
        if tenantId:
            where_clauses.append("b.tenant_id = cast(:tid AS uuid)")
            params["tid"] = tenantId
        if start_date:
            where_clauses.append("b.created_at >= cast(cast(:sd AS text) AS timestamp)")   # bound as it came: text
            params["sd"] = start_date
        if end_date:
            where_clauses.append("b.created_at <= cast(cast(:ed AS text) AS timestamp)")
            params["ed"] = end_date
        if batch_ids is not None:
            where_clauses.append("b.id = ANY(CAST(:batch_ids AS uuid[]))")
            params["batch_ids"] = [i for i in batch_ids if is_uuid(i)]   # a job without a batch is its own: not here
        if bare:
            return [_bare_batch_row(r.id, r.created_at) for r in (await session.execute(text(
                f"SELECT b.id::text AS id, b.created_at FROM backup_batches b WHERE {' AND '.join(where_clauses)} "
                "ORDER BY b.created_at DESC LIMIT :size"), params)).all()]
        rows = (await session.execute(text(f"""
            SELECT
              b.id::text                AS batch_id,
              b.created_at,
              b.completed_at,
              b.status,
              b.source,
              b.actor_email,
              cardinality(b.scope_user_ids) AS scope_count,
              CASE cardinality(b.scope_user_ids)
                WHEN 0 THEN NULL
                WHEN 1 THEN ARRAY[COALESCE((SELECT NULLIF(r.display_name, '') FROM resources r WHERE r.id = b.scope_user_ids[1]),
                                           b.scope_user_ids[1]::text)]
                ELSE (SELECT array_agg(r.type::text) FROM resources r WHERE r.id = ANY(b.scope_user_ids)) END AS scope,
              b.bytes_expected,
              (SELECT COALESCE(SUM(s.bytes_added), 0)
                 FROM snapshots s
                 JOIN jobs j ON j.id = s.job_id
                WHERE COALESCE(j.spec::jsonb->>'batch_id','') = b.id::text
                  AND s.status::text IN ('COMPLETED','PARTIAL','IN_PROGRESS')
                  AND s.created_at > b.created_at)                AS bytes_done,
              (SELECT array_agg(DISTINCT j.id)
                 FROM jobs j
                WHERE COALESCE(j.spec::jsonb->>'batch_id','') = b.id::text) AS job_ids,
              iss.issue_count, iss.issue_name, iss.issue_reason
              FROM backup_batches b
              LEFT JOIN LATERAL ({job_issues_sql(
                  "b.status IN ('PARTIAL','FAILED') AND COALESCE(j.spec::jsonb->>'batch_id','') = b.id::text")}) iss ON true
             WHERE {' AND '.join(where_clauses)}
             ORDER BY b.created_at DESC
             LIMIT :size
        """), params)).all()

        # Status filter map matches the legacy labels.
        status_label_map = {
            "IN_PROGRESS": "In Progress",
            "COMPLETED": "Done",
            "PARTIAL": "Partial",
            "FAILED": "Failed",
            "CANCELLED": "Canceled",
        }

        out: List[Dict[str, Any]] = []
        for r in rows:
            bytes_done = int(r.bytes_done or 0)
            bytes_expected = int(r.bytes_expected) if r.bytes_expected else None
            progress_pct = None
            if bytes_expected and bytes_expected > 0 and r.status != "CANCELLED":   # that one: kept of planned (rollup)
                progress_pct = min(100, int(100 * bytes_done / bytes_expected))
            status_label = status_label_map.get(r.status, r.status)
            if status and status_label != status:
                continue

            # Friendly object label: one user name for single-user, "N users" else.
            if not r.scope_count:
                object_label = "No scope"
            elif r.scope_count == 1:
                object_label = r.scope[0]
            else:
                object_label = _ab_mod.scope_label(r.scope_count, r.scope)

            out.append({
                "id": r.batch_id,
                "batchId": r.batch_id,
                "start_time": r.created_at.isoformat() if r.created_at else None,
                "finish_time": r.completed_at.isoformat() if r.completed_at else None,
                "status": status_label,
                "operation": "BACKUP",
                "object": object_label,
                # PARTIAL/FAILED say why (TM #35); others take the live rollup's text in the merge.
                "details": _ab_mod.issue_details(r, bytes_done) if r.status in ("PARTIAL", "FAILED") else "",
                "batchSource": r.source,
                "actorEmail": r.actor_email,
                "jobIds": [str(j) for j in (r.job_ids or [])],
                "progressPct": progress_pct,
                "bytesDone": bytes_done,
                "bytesExpected": bytes_expected,
            })
        return out


@activity_span("final_copy_summary")
async def _attach_activity_copy_work(payload, *, session=None):
    """One content-free copy aggregate for the final authorized Activity page."""
    if not copy_work_guards_enabled():
        return payload
    rows = []
    for item in payload.get('items', []):
        if item.get('operation') != 'BACKUP':
            continue
        candidates = item.get('jobIds') or ([] if item.get('batchId') else [item.get('id')])
        ids = []
        for value in candidates:
            try:
                ids.append(str(uuid.UUID(str(value))))
            except (ValueError, TypeError):
                continue
        if ids:
            rows.append((item, list(dict.fromkeys(ids))))
    job_ids = list(dict.fromkeys(job_id for _, ids in rows for job_id in ids))
    if not job_ids:
        return payload
    from shared.provider_work import guards_enabled as provider_guards
    from shared.provider_observability import provider_work_summaries
    async def collect(db):
        copies = await copy_work_summaries(db, job_ids=job_ids)
        providers = await provider_work_summaries(db, job_ids=job_ids) if provider_guards() else {}
        return copies, providers
    if session is None:
        async with async_session_factory() as db:
            summaries, provider_summaries = await collect(db)
    else:
        summaries, provider_summaries = await collect(session)
    for item, ids in rows:
        provider_parts = [provider_summaries[job_id] for job_id in ids if job_id in provider_summaries]
        if provider_parts:
            states = {part['state'] for part in provider_parts}
            summary = {name: sum(part.get(name) or 0 for part in provider_parts) for name in (
                'pending_leaves', 'pending_units', 'completed_units', 'failed_units',
                'reserved_provider_attempts', 'retry_wait_s')}
            summary['state'] = next((state for state in ('RUNNING','WAITING','SETTLING','INCOMPLETE') if state in states), 'COMPLETE')
            due = [part['next_eligible_at'] for part in provider_parts if part.get('next_eligible_at')]
            summary['next_eligible_at'] = min(due) if due else None
            summary['oldest_queue_age_s'] = max(part['oldest_queue_age_s'] for part in provider_parts)
            item['provider_work'] = summary
        parts = [summaries[job_id] for job_id in ids if job_id in summaries]
        if not parts:
            continue
        states = {part['state'] for part in parts}
        summary = {'state': next((state for state in (
            'RUNNING', 'QUEUED', 'WAITING_RESUME', 'FAILED',
        ) if state in states), 'COMPLETE')}
        for name in ('pending_tasks', 'queued_tasks', 'running_tasks', 'failed_tasks',
                     'committed_rows', 'committed_bytes', 'admission_wait_s', 'sql_runtime_s'):
            summary[name] = sum(part.get(name) or 0 for part in parts)
        summary['oldest_queue_age_s'] = max(part.get('oldest_queue_age_s') or 0 for part in parts)
        for name in ('gap_counts', 'wait_reasons'):
            counts = {}
            for part in parts:
                for code, count in (part.get(name) or {}).items():
                    counts[code] = counts.get(code, 0) + count
            summary[name] = counts
        item['copy_work'] = summary
    return payload


async def _with_batch_details(rows, tenant_id, start_date, end_date):
    """(the rows of one page, its backups with everything the feed shows of them; whether their rollup timed out)"""
    ids, legacy, timed_out = [row["batchId"] for row in rows if row.get("bare")], [], False
    if not ids:
        return rows, False
    window = dict(start_date=start_date, end_date=end_date, status=None, limit=len(ids), batch_ids=ids)
    async with async_session_factory() as db:
        await db.execute(_rollup_limits())
        try:
            legacy = await _batch_backup_activity_rows(db, tenant_id=tenant_id, **window)
        except DBAPIError as exc:   # as in _list_activities_batch: only the backups without a click row are missing
            if first_db_sqlstate(exc) != "57014":
                raise
            timed_out = True
    clicks = await _list_activities_batch_v2(tenantId=tenant_id, operation=None, **window)
    details = {row["batchId"]: row for row in merge_backup_batch_rows(legacy, clicks)}
    return [details[row["batchId"]] if row.get("bare") else row
            for row in rows if not row.get("bare") or row["batchId"] in details], timed_out


@app.get("/api/v1/activity", dependencies=[Depends(require_principal)])
@trace_activity
async def list_activities(
    tenantId: Optional[str] = Query(None),
    serviceType: Optional[str] = Query(None),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    operation: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    size: int = Query(50, ge=1, le=500),
    group: Optional[str] = Query(None),
):
    """List backup/restore activities.

    ``group=batch`` (DEFAULT): one row per click, rolled up across all
    Jobs sharing ``spec.batch_id``. Includes Snapshot +
    snapshot_partition state in the terminal-flip decision so the row
    never shows Done before every shard has settled.

    ``group=job`` (debug, kept for backwards compat with audit-export
    consumers): the per-Job rows the endpoint produced before this
    change. Falls through to the legacy code path below.

    Default toggle via ``ACTIVITY_GROUP_DEFAULT`` env var on the
    audit-service container. Set to ``job`` for a 30-second rollback
    without redeploying anything else.
    """
    end_date = _inclusive_end(end_date)
    if group is None:
        group = os.environ.get("ACTIVITY_GROUP_DEFAULT", "batch")
    if group == "batch":
        # A status is known only once a run's details are read. Without that filter
        # they are read for the shown page alone, not for the whole history.
        page_only = settings.BATCH_ROW_REDESIGN_ENABLED and not status
        legacy = await _list_activities_batch(
            tenantId=tenantId, serviceType=serviceType,
            start_date=start_date, end_date=end_date,
            operation=operation, status=status,
            # Merge the fixed candidate set before slicing the final page.
            # Slicing legacy first loses rows and makes total request-dependent.
            page=1 if settings.BATCH_ROW_REDESIGN_ENABLED else page,
            size=ACTIVITY_SCAN_CAP if settings.BATCH_ROW_REDESIGN_ENABLED else size,
            bare=page_only,
        )
        if not settings.BATCH_ROW_REDESIGN_ENABLED:
            return await _attach_activity_copy_work(legacy)
        # Flag on: union backup_batches rows over the legacy slice.
        # v2 rows replace any legacy BACKUP row sharing the same batchId
        # (the click had a backup_batches row inserted — that's authoritative).
        v2_rows = await _list_activities_batch_v2(
            tenantId=tenantId,
            start_date=start_date, end_date=end_date,
            operation=operation, status=status,
            # Same fixed cap as the legacy slice — deriving this from
            # page/size is what made `total` grow with the request.
            limit=ACTIVITY_SCAN_CAP,
            bare=page_only,
        )
        legacy_items = legacy.get("items", []) if isinstance(legacy, dict) else []
        merged: List[Dict[str, Any]] = merge_backup_batch_rows(legacy_items, v2_rows)
        merged.sort(key=lambda r: r.get("start_time") or "", reverse=True)
        total = len(merged)
        start_idx = (page - 1) * size
        shown, timed_out = merged[start_idx:start_idx + size], bool(legacy.get("backup_rollup_timed_out"))
        if page_only:
            shown, late = await _with_batch_details(shown, tenantId, start_date, end_date)
            timed_out = timed_out or late
        return await _attach_activity_copy_work({
            "items": shown,
            "total": total,
            "total_capped": bool(legacy.get("total_capped")) or total >= ACTIVITY_SCAN_CAP,
            "page": page,
            "size": size,
            "has_more": (page * size) < total,
            "backup_rollup_timed_out": timed_out,
        })
    # Fall through to the legacy per-Job rollup below.
    async with async_session_factory() as db:
        service_key = _parse_service_type(serviceType)
        service_resource_types = _resource_types_for_service(service_key)
        service_type_values = {rt.value if hasattr(rt, "value") else str(rt) for rt in service_resource_types} if service_resource_types else None

        include_job_items = status != "Warning" and (operation or "").upper() != "DOWNLOAD"
        include_warning_items = (not operation or operation.upper() == "BACKUP") and (not status or status == "Warning")

        stmt = select(Job).select_from(Job).outerjoin(Resource, Job.resource_id == Resource.id).order_by(desc(Job.created_at))
        count_stmt = select(func.count()).select_from(Job).outerjoin(Resource, Job.resource_id == Resource.id)

        filters = []
        if tenantId:
            filters.append(Job.tenant_id == uuid.UUID(tenantId))
        if start_date:
            filters.append(Job.created_at >= datetime.fromisoformat(start_date))
        if end_date:
            filters.append(Job.created_at <= datetime.fromisoformat(end_date))
        filters.extend(_job_filters(operation, status))
        if service_key and service_resource_types:
            # A job shows under the service panel when ANY of:
            #  - Its single resource_id points at a resource of this service.
            #  - triggered_by == MANUAL_DATASOURCE_{M365|AZURE}.
            #  - It's a bulk backup (resource_id IS NULL) whose
            #    batch_resource_ids contain at least one resource of this
            #    service. Without this, MANUAL_BATCH bulks Protection
            #    triggers disappear from the service's Recent Activity.
            svc_types = list(service_type_values or [])
            batch_match = text(
                "jobs.batch_resource_ids IS NOT NULL AND EXISTS ("
                " SELECT 1 FROM resources r"
                " WHERE r.id = ANY(jobs.batch_resource_ids)"
                " AND r.type::text = ANY(:svc_types)"
                ")"
            ).bindparams(svc_types=svc_types)
            filters.append(
                or_(
                    and_(Job.resource_id.is_not(None), Resource.type.in_(service_resource_types)),
                    and_(
                        Job.resource_id.is_(None),
                        or_(
                            func.json_extract_path_text(Job.spec, "triggered_by") == f"MANUAL_DATASOURCE_{service_key.upper()}",
                            batch_match,
                        ),
                    ),
                )
            )

        jobs: List[Job] = []
        job_total = 0
        if include_job_items:
            if filters:
                stmt = stmt.where(and_(*filters))
                count_stmt = count_stmt.where(and_(*filters))

            # Fetch enough rows so warning items can be merged into the same paginated feed.
            fetch_limit = max(size, page * size)
            stmt = stmt.limit(fetch_limit)
            total_result = await db.execute(count_stmt)
            job_total = total_result.scalar() or 0
            result = await db.execute(stmt)
            jobs = result.scalars().all()

        warning_filters = [AuditEvent.action.in_(WARNING_ACTIVITY_ACTIONS)]
        if tenantId:
            warning_filters.append(AuditEvent.tenant_id == uuid.UUID(tenantId))
        if start_date:
            warning_filters.append(AuditEvent.occurred_at >= datetime.fromisoformat(start_date))
        if end_date:
            warning_filters.append(AuditEvent.occurred_at <= datetime.fromisoformat(end_date))
        if service_type_values:
            warning_filters.append(AuditEvent.resource_type.in_(service_type_values))

        warning_events: List[AuditEvent] = []
        warning_total = 0
        if include_warning_items:
            warning_stmt = (
                select(AuditEvent)
                .where(and_(*warning_filters))
                .order_by(desc(AuditEvent.occurred_at))
                .limit(max(size, page * size))
            )
            warning_count_stmt = select(func.count()).select_from(AuditEvent).where(and_(*warning_filters))
            warning_total = (await db.execute(warning_count_stmt)).scalar() or 0
            warning_result = await db.execute(warning_stmt)
            warning_events = warning_result.scalars().all()

        discovery, discovery_capped = await _discovery_rows(db, tenantId, service_key, start_date, end_date, operation, status)
        discovery_total = len(discovery)

        items = []
        single_jobs = [j for j in jobs if j.resource_id is not None or j.type in _PER_JOB_ACTIVITY_TYPES]
        batch_jobs = [j for j in jobs if j.resource_id is None and j.type not in _PER_JOB_ACTIVITY_TYPES]

        issues = await _job_issue_texts(db, jobs)
        requesters = await _job_requesters(db, single_jobs)
        for job in single_jobs:
            resource_name = "Bulk Operation"
            resource = await db.get(Resource, job.resource_id) if job.resource_id else None
            if resource:
                resource_name = resource.display_name
            items.append(_job_activity_row(job, resource_name, issues.get(str(job.id), ""), requesters.get(job.id)))

        # Batch Jobs: a single "Backup all" click partitions resources by
        # (tenant, routing_key) and creates one Job row per partition. The
        # operator sees one click — so collapse children sharing
        # (tenant_id, triggered_by, created_at) into one Activity row.
        # Queue lane labels (urgent/heavy/low) are an internal scheduling
        # detail and never surface to the UI.
        # Grouping key:
        #   * Preferred: spec.batch_id — set explicitly by job-service when
        #     a single operator click might fan out across stages (parent
        #     bulk → Tier-2 child fan-out via the discovery worker). One
        #     batch_id ⇒ one Activity row regardless of timestamp drift.
        #   * Fallback: (triggered_by, second-precision created_at) for
        #     legacy Jobs predating batch_id (and for paths that genuinely
        #     don't share a batch — e.g. scheduled / SLA-driven backups).
        groups: Dict[Tuple[Any, str, str], List[Job]] = {}
        for job in batch_jobs:
            spec = job.spec or {}
            batch_id = spec.get("batch_id")
            if batch_id:
                # str() in case some legacy row stored it as UUID-typed.
                groups.setdefault((job.tenant_id, "BATCH", str(batch_id)), []).append(job)
                continue
            trigger = str(spec.get("triggered_by") or "")
            if job.created_at:
                created_key = job.created_at.replace(microsecond=0).isoformat()
            else:
                created_key = ""
            groups.setdefault((job.tenant_id, trigger, created_key), []).append(job)

        # Per group, compute (deduped_resource_count, deduped_storage_bytes)
        # from the union of every child's batch_resource_ids. This is the
        # same dedup the Overview + User-list endpoints use, so the Activity
        # row headline stays in sync with both.
        # A whole-tenant click's batch_resource_ids holds every resource
        # (~36.7k at TM); one query pair per legacy (no batch_id) group, bounded by the page size.
        # Tier-1→Tier-2 handoff flicker fix. A "Backup all" click
        # creates a Tier-1 Job with batch_resource_ids = [9 ENTRA_USERs].
        # Tier-2 fanout Jobs (USER_MAIL / USER_ONEDRIVE / USER_CHATS /
        # USER_CALENDAR / USER_CONTACTS for each user) are inserted
        # ~3-5s after Tier-1 completes — during that window the
        # Activity row would show just "9 resources" and then jump to
        # "54". Expand the resource set at read-time: any ENTRA_USER
        # in res_ids implies its Tier-2 children belong to the same
        # operator click, so include them whether or not the
        # corresponding Tier-2 Jobs have spawned yet. The expansion is
        # idempotent: once Tier-2 Jobs exist and contribute their own
        # batch_resource_ids, the union is identical.
        TIER2_TYPES = (
            ResourceType.USER_MAIL,
            ResourceType.USER_ONEDRIVE,
            ResourceType.USER_CHATS,
            ResourceType.USER_CALENDAR,
            ResourceType.USER_CONTACTS,
        )
        group_storage: Dict[Tuple[Any, str, str], Tuple[int, int]] = {}
        for group_key, children in groups.items():
            if group_key[1] == "BATCH":
                continue  # row comes from backup_batches; only legacy groups read group_storage
            res_ids: Set[Any] = set()
            for c in children:
                for rid in (c.batch_resource_ids or []):
                    res_ids.add(rid)
            if not res_ids:
                continue
            # Eager Tier-2 expansion: pull children of any ENTRA_USER
            # in res_ids. One query per group, scoped by parent_id.
            # res_ids binds as ONE uuid[]: a whole-tenant click holds
            # ~36.7k ids at TM, past asyncpg's 32,767-parameter cap for IN.
            tier2_rows = await db.execute(
                select(Resource.id).where(
                    Resource.parent_resource_id == any_(bindparam(None, list(res_ids), type_=ARRAY(PGUUID(as_uuid=True)))),
                    Resource.type.in_(TIER2_TYPES),
                )
            )
            for (child_id,) in tier2_rows:
                res_ids.add(child_id)
            rs = await db.execute(
                select(
                    func.count(Resource.id),
                    func.coalesce(func.sum(Resource.storage_bytes), 0),
                ).where(
                    Resource.id == any_(bindparam(None, list(res_ids), type_=ARRAY(PGUUID(as_uuid=True)))),
                    exclude_tier2_storage_dupes_clause(),
                )
            )
            row = rs.one()
            group_storage[group_key] = (int(row[0] or 0), int(row[1] or 0))

        # Split groups: any group whose key is keyed by an explicit
        # batch_id (third tuple element is the batch_id string) reads
        # directly from backup_batches — the single source of truth
        # for one operator click. Legacy groups (no batch_id, keyed
        # by triggered_by + created_at) keep the _group_batch_jobs
        # reconstruction path for backward compat with scheduled /
        # SLA-driven runs that predate batch_id propagation.
        #
        # Why split: pre-fix both paths produced different progress
        # numbers and different user counts for the same click
        # because they aggregated different children. Reading
        # backup_batches.scope_user_ids gives the click-time scope
        # exactly; bytes_done from snapshots tied via spec.batch_id
        # gives a single progress number. See
        # docs/superpowers/specs/2026-05-15-backup-batch-race-fix-design.md.
        batched_group_keys = []
        legacy_groups = {}
        for gk, jobs_in_group in groups.items():
            _tenant, _kind, _bid = gk
            if _kind == "BATCH":
                batched_group_keys.append(_bid)
            else:
                legacy_groups[gk] = jobs_in_group

        if batched_group_keys:
            bb_rows = (await db.execute(text("""
                SELECT
                  b.id::text                AS batch_id,
                  b.created_at,
                  b.completed_at,
                  b.status,
                  b.source,
                  b.actor_email,
                  b.scope_user_ids,
                  b.bytes_expected,
                  COALESCE(array_length(b.scope_user_ids, 1), 0) AS total_scope_count,
                  (SELECT array_agg(r.type::text) FROM resources r
                    WHERE r.id = ANY(b.scope_user_ids))             AS scope_types,
                  (SELECT COALESCE(SUM(s.bytes_added), 0)
                     FROM snapshots s
                     JOIN jobs j ON j.id = s.job_id
                    WHERE COALESCE(j.spec::jsonb->>'batch_id','') = b.id::text
                      AND s.status::text IN ('COMPLETED','PARTIAL','IN_PROGRESS')
                      AND s.created_at > b.created_at)              AS bytes_done,
                  (SELECT array_agg(DISTINCT j.id)
                     FROM jobs j
                    WHERE COALESCE(j.spec::jsonb->>'batch_id','') = b.id::text) AS job_ids,
                  (SELECT COUNT(*)
                     FROM batch_pending_users bpu
                    WHERE bpu.batch_id = b.id
                      AND bpu.state = 'WAITING_DISCOVERY')          AS waiting_discovery_count,
                  (SELECT COUNT(DISTINCT s.resource_id)
                     FROM snapshots s
                     JOIN jobs j ON j.id = s.job_id
                    WHERE COALESCE(j.spec::jsonb->>'batch_id','') = b.id::text
                      AND s.status::text IN ('COMPLETED','PARTIAL','FAILED')
                      AND """ + left_out_sql("s.extra_data::jsonb") + """) AS exclusion_count,
                  """ + added_up_sql("""(
                     SELECT s.extra_data::jsonb->'exclusions' AS note FROM snapshots s JOIN jobs j ON j.id = s.job_id
                      WHERE COALESCE(j.spec::jsonb->>'batch_id','') = b.id::text
                        AND s.status::text IN ('COMPLETED','PARTIAL','FAILED')
                        AND jsonb_typeof(s.extra_data::jsonb->'exclusions') = 'object') noted""", "note") + """ AS exclusions,
                  iss.issue_count, iss.issue_name, iss.issue_reason
                FROM backup_batches b
                LEFT JOIN LATERAL (""" + job_issues_sql(
                    "b.status IN ('PARTIAL','FAILED') AND COALESCE(j.spec::jsonb->>'batch_id','') = b.id::text") + """) iss ON true
                WHERE b.id::text = ANY(:bids)
            """), {"bids": batched_group_keys})).all()
            items.extend(shape_activity_row(r) for r in bb_rows)
            # Some historical jobs have a batch ID but no backup_batches row.
            # Keep their partial result and the surviving snapshot evidence.
            found = {str(r.batch_id) for r in bb_rows}
            for key, children in groups.items():
                if key[1] == "BATCH" and key[2] not in found:
                    legacy_groups[key] = children

        if legacy_groups:
            # Pre-fetch resource display_name for PREEMPTIVE groups so the
            # Activity row can show "Preemptive — Mail — Hemant Singh"
            # instead of "1 resource". Preemptive jobs target exactly one
            # resource: spec.triggered_by == "PREEMPTIVE" + a single ID
            # in Job.batch_resource_ids. Collect the (group_key →
            # resource_id) map first, then bulk-resolve display_name in
            # one IN(...) query — bounded by the legacy_groups page
            # size, no N+1.
            preemptive_ids_by_group: Dict[Tuple[Any, str, str], Any] = {}
            for gk, jobs_in_group in legacy_groups.items():
                if any(
                    (c.spec or {}).get("triggered_by") == "PREEMPTIVE"
                    for c in jobs_in_group
                ):
                    for c in jobs_in_group:
                        bri = list(c.batch_resource_ids or [])
                        if bri:
                            preemptive_ids_by_group[gk] = bri[0]
                            break
            preemptive_names: Dict[Tuple[Any, str, str], str] = {}
            if preemptive_ids_by_group:
                wanted_ids = list({rid for rid in preemptive_ids_by_group.values()})
                name_rows = (await db.execute(
                    select(Resource.id, Resource.display_name).where(
                        Resource.id.in_(wanted_ids),
                    )
                )).all()
                name_map = {rid: dn or str(rid) for (rid, dn) in name_rows}
                for gk, rid in preemptive_ids_by_group.items():
                    if rid in name_map:
                        preemptive_names[gk] = name_map[rid]
            items.extend(_group_batch_jobs(
                legacy_groups, _JOB_STATUS_LABELS, group_storage,
                preemptive_names=preemptive_names, issues=issues,
            ))
        # Per-group collapse reduces the post-pagination total.
        job_total -= max(0, len(batch_jobs) - len(groups))

        items.extend(_warning_activity_row(event) for event in warning_events)
        items.extend(discovery)

        downloads, downloads_capped = await _download_rows(
            db, tenant_id=tenantId, service=service_key, start_date=start_date, end_date=end_date,
            operation=operation, status=status,
        )
        items.extend(downloads)
        items.sort(key=lambda item: item["start_time"] or "", reverse=True)
        total = job_total + warning_total + discovery_total + len(downloads)
        start_index = (page - 1) * size
        paginated_items = items[start_index:start_index + size]

        return await _attach_activity_copy_work({
            "items": paginated_items,
            "total_capped": discovery_capped or downloads_capped,
            "total": total,
            "page": page,
            "size": size,
            "has_more": (page * size) < total,
        }, session=db)


@app.get("/api/v1/activity/export", dependencies=[Depends(require_admin_principal)])
async def export_activity_csv(
    tenantId: Optional[str] = Query(None),
    serviceType: Optional[str] = Query(None),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    operation: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    group: Optional[str] = Query(None),
):
    """Export activity as CSV for the Tasks tab.

    Same ``group`` semantics as ``/api/v1/activity``: ``batch`` (default,
    one row per click) or ``job`` (legacy per-Job rows, kept for the
    auditor-facing report). Default driven by ``ACTIVITY_GROUP_DEFAULT``
    env var so the rollback flip is single-knob.
    """
    end_date = _inclusive_end(end_date)
    if group is None:
        group = os.environ.get("ACTIVITY_GROUP_DEFAULT", "batch")
    if group == "batch":
        data = await list_activities(
            tenantId=tenantId, serviceType=serviceType, group="batch",
            start_date=start_date, end_date=end_date,
            operation=operation, status=status,
            page=1, size=ACTIVITY_SCAN_CAP,
        )
        if data["backup_rollup_timed_out"]:
            # An export without its backup rows would read as a complete record.
            raise HTTPException(status_code=503, detail="Activity backup rows timed out; retry the export.")
        if data.get("total_capped") or data.get("has_more"):
            raise HTTPException(422, "Activity scan limit reached. Narrow the date range and retry.")
        output = io.StringIO()
        writer = SafeCsvWriter(csv.writer(output))
        writer.writerow([
            "Batch ID", "Start Time", "Operation", "Object",
            "Status", "Finish Time", "Details",
            "Snapshots Total", "Snapshots Done",
            "Snapshots Partial", "Snapshots Failed",
            "Bytes Backed Up", "Requested By",
        ])
        for it in data["items"]:
            counts = it.get("counts") or {}
            warnings = it.get("warnings")
            label = it.get("status") or ""
            if label == "Done" and isinstance(warnings, dict) and (warnings.get("partial") or warnings.get("failed")):
                label = "Partial"
            writer.writerow([
                it.get("batchId") or it.get("id") or "",
                it.get("start_time") or "",
                it.get("operation") or "",
                it.get("object") or "",
                label,
                it.get("finish_time") or "",
                it.get("details") or "",
                counts.get("total", 0),
                counts.get("done", 0),
                counts.get("partial", 0),
                counts.get("failed", 0),
                it.get("data_backed_up") or 0,
                it.get("actorEmail") or "",
            ])
        output.seek(0)
        return StreamingResponse(
            iter([output.getvalue()]),
            media_type="text/csv",
            headers={"Content-Disposition": "attachment; filename=activities.csv"},
        )
    from shared.export_jobs import activity_operation
    async with async_session_factory() as db:
        service_key = _parse_service_type(serviceType)
        service_resource_types = _resource_types_for_service(service_key)

        stmt = select(Job).select_from(Job).outerjoin(Resource, Job.resource_id == Resource.id).order_by(desc(Job.created_at))
        filters = []
        if tenantId:
            filters.append(Job.tenant_id == uuid.UUID(tenantId))
        if start_date:
            filters.append(Job.created_at >= datetime.fromisoformat(start_date))
        if end_date:
            filters.append(Job.created_at <= datetime.fromisoformat(end_date))
        filters.extend(_job_filters(operation, status))
        if service_key and service_resource_types:
            # Mirror the /activity filter so CSV exports include bulk
            # MANUAL_BATCH jobs whose batched resources belong to this
            # service. See list_activities for the rationale.
            svc_types = [rt.value if hasattr(rt, "value") else str(rt) for rt in service_resource_types]
            batch_match = text(
                "jobs.batch_resource_ids IS NOT NULL AND EXISTS ("
                " SELECT 1 FROM resources r"
                " WHERE r.id = ANY(jobs.batch_resource_ids)"
                " AND r.type::text = ANY(:svc_types)"
                ")"
            ).bindparams(svc_types=svc_types)
            filters.append(
                or_(
                    and_(Job.resource_id.is_not(None), Resource.type.in_(service_resource_types)),
                    and_(
                        Job.resource_id.is_(None),
                        or_(
                            func.json_extract_path_text(Job.spec, "triggered_by") == f"MANUAL_DATASOURCE_{service_key.upper()}",
                            batch_match,
                        ),
                    ),
                )
            )

        if filters:
            stmt = stmt.where(and_(*filters))

        jobs = []
        if (operation or "").upper() != "DOWNLOAD":
            jobs = (await db.execute(stmt)).scalars().all()
        downloads, downloads_capped = await _download_rows(
            db, tenant_id=tenantId, service=service_key, start_date=start_date, end_date=end_date,
            operation=operation, status=status,
        )

        output = io.StringIO()
        writer = SafeCsvWriter(csv.writer(output))
        writer.writerow([
            "ID", "Start Time", "Operation", "Object",
            "Status", "Finish Time", "Details", "Requested By"
        ])
        issues = await _job_issue_texts(db, jobs)
        requesters = await _job_requesters(db, jobs)
        for job in jobs:
            writer.writerow([
                str(job.id),
                job.created_at.isoformat() if job.created_at else "",
                activity_operation(job),
                str(job.resource_id) if job.resource_id else "Bulk",
                job.status.value if hasattr(job.status, 'value') else str(job.status),
                job.completed_at.isoformat() if job.completed_at else "",
                _compute_details(job, issues.get(str(job.id), "")),
                requesters.get(job.id, ""),
            ])

        events, discovery_capped = await _discovery_rows(db, tenantId, service_key, start_date, end_date, operation, status)
        if discovery_capped or downloads_capped:
            raise HTTPException(422, "Activity scan limit reached. Narrow the date range and retry.")
        if (not operation or operation.upper() == "BACKUP") and (not status or status == "Warning"):
            stmt = _activity_event_query(
                WARNING_ACTIVITY_ACTIONS, tenant_id=tenantId, start_date=start_date, end_date=end_date,
                limit=None, resource_types=svc_types if service_key and service_resource_types else None,
            )
            events.extend(_warning_activity_row(event) for event in (await db.execute(stmt)).scalars().all())
        for row in downloads + events:
            writer.writerow([row[key] for key in (
                "id", "start_time", "operation", "object", "status", "finish_time", "details"
            )] + [row.get("actorEmail") or ""])

        output.seek(0)
        return StreamingResponse(
            iter([output.getvalue()]),
            media_type="text/csv",
            headers={"Content-Disposition": "attachment; filename=activities.csv"},
        )


@app.get("/api/v1/activity/batches/{batch_id}/children", dependencies=[Depends(require_principal)])
async def get_batch_children(batch_id: str):
    """Per-resource drilldown for one Activity batch row.

    Returns the Tier-1 resources (ENTRA_USER / MAILBOX / SHAREPOINT_SITE
    / SHARED_MAILBOX / ROOM_MAILBOX) targeted by the batch with their
    Tier-2 children nested. Each leaf carries the latest snapshot status,
    item_count, bytes_added, and partition rollup. Used by the
    Activity-row expand-on-click drilldown.

    ``batch_id`` resolves via ``COALESCE(spec->>'batch_id', id::text)``
    so legacy single-Job rows (no batch_id in spec) are addressable by
    their job_id too.
    """
    TIER1_TYPES = {"ENTRA_USER", "MAILBOX", "SHAREPOINT_SITE",
                   "SHARED_MAILBOX", "ROOM_MAILBOX"}

    async with async_session_factory() as db:
        # Read-only endpoint. Cap lock waits so we never deadlock with the
        # finalize worker holding ExclusiveLock on snapshots/snapshot_partitions.
        # 5s is the sweet spot — long enough to ride out a typical
        # _finalize_partitioned_snapshot transaction (3-4s), short enough
        # to fail fast if something's genuinely stuck. parts_q below catches
        # the timeout and continues without partition rollup.
        await db.execute(text("SET LOCAL lock_timeout = '5s'"))
        await db.execute(text("SET LOCAL statement_timeout = '15s'"))
        await db.execute(text("SET LOCAL TRANSACTION READ ONLY"))

        res_ids: Set[Any] = set()
        batch_status: Optional[str] = None

        # backup_batches first-class scope (flag on). Operator click intent
        # lives here; jobs-reconstruction is fallback for legacy rows.
        if settings.BATCH_ROW_REDESIGN_ENABLED:
            try:
                bb_row = (await db.execute(text("""
                    SELECT scope_user_ids, status
                      FROM backup_batches
                     WHERE id = cast(:bid AS uuid)
                """), {"bid": batch_id})).first()
            except Exception:
                bb_row = None
            if bb_row and bb_row.scope_user_ids:
                batch_status = bb_row.status
                for rid in bb_row.scope_user_ids:
                    res_ids.add(rid)

        if not res_ids:
            # No backup_batches row → addressed by a job_id (scheduled / SLA /
            # legacy fire). A scheduled fire fans out into one Job per resource
            # type, all sharing (tenant, triggered_by, second-precision
            # created_at) — the SAME key _group_batch_jobs collapses into a
            # single Activity row whose id is just ONE of those job_ids.
            # Resolve the clicked job AND its fire-siblings so the drilldown
            # expands to EVERY user/resource in the fire (validated on prod:
            # one type-group job_id -> 6 sibling jobs / 50 resources), not just
            # the one type-group whose job_id happens to be the row id. Batch
            # rows still resolve by their shared spec.batch_id.
            jobs_q = await db.execute(text("""
                WITH seed AS (
                    SELECT tenant_id,
                           COALESCE(spec->>'batch_id', '')     AS bid,
                           COALESCE(spec->>'triggered_by', '') AS trig,
                           date_trunc('second', created_at)    AS sec
                      FROM jobs
                     WHERE COALESCE(spec->>'batch_id', id::text) = :bid
                     LIMIT 1
                )
                SELECT j.id, j.batch_resource_ids, j.status::text AS status, j.resource_id
                  FROM jobs j, seed
                 WHERE (seed.bid <> '' AND COALESCE(j.spec->>'batch_id', '') = seed.bid)
                    OR (seed.bid = ''  AND j.tenant_id = seed.tenant_id
                                      AND COALESCE(j.spec->>'triggered_by', '') = seed.trig
                                      AND date_trunc('second', j.created_at) = seed.sec)
            """), {"bid": batch_id})
            jrows = jobs_q.all()
            if not jrows:
                raise HTTPException(status_code=404, detail="batch not found")
            job_statuses = []
            for _, rids, status, own_rid in jrows:
                job_statuses.append(str(status or "").upper())
                # A single-resource "Backup now" job has no batch_resource_ids: it is its own scope.
                for rid in (rids or ([own_rid] if own_rid else [])):
                    res_ids.add(rid)
            if job_statuses and all(s in {"COMPLETED", "PARTIAL", "FAILED", "CANCELLED"} for s in job_statuses):
                batch_status = "COMPLETED"

        if not res_ids:
            return {"batchId": batch_id, "resources": []}

        resources_q = await db.execute(text("""
            SELECT id, parent_resource_id, type::text, display_name,
                   COALESCE((metadata->>'license_missing')::boolean, false) AS license_missing,
                   metadata->>'license_hint' AS license_hint
            FROM resources
            WHERE id = ANY(CAST(:rids AS UUID[]))
               OR parent_resource_id = ANY(CAST(:rids AS UUID[]))
        """), {"rids": [str(r) for r in res_ids]})
        rs = resources_q.all()

        # Look up by resource_id (not job_id) so sibling routing-split jobs
        # and pre-batch_id-propagation snapshots both resolve correctly.
        # We fetch the latest snapshot per resource across:
        #   - resources directly listed in the batch (Tier-1)
        #   - their Tier-2 children
        all_rid_strs = [str(rid) for rid, *_ in rs]
        # Per-batch scope: return ONLY snapshots tied to this batch's
        # jobs (via spec.batch_id or, for legacy single-Job rows, the
        # job_id itself). The pre-fix query returned the LATEST snapshot
        # per resource regardless of which batch was clicked — so
        # backups 1, 2 and 3 all showed Batch 3's numbers, which
        # misled operators into thinking work happened that didn't
        # (and vice versa). 2026-05-15 incident: user saw the same
        # 1109/43.7 MiB for Amit's mail across three consecutive
        # batches even though batch 2 added 0 bytes.
        #
        # Fields returned:
        #   - itemCount  = items added IN THIS batch
        #                  (new_item_count when set; falls back to
        #                  item_count for full snapshots)
        #   - bytesAdded = bytes added IN THIS batch (bytes_added,
        #                  the real delta — not the cumulative
        #                  bytes_total)
        #   - bytesTotal = cumulative bytes for this resource in vault
        #                  (handy for "how much have we backed up so
        #                  far for this user" context — UI surfaces
        #                  alongside bytesAdded)
        snaps_q = await db.execute(text("""
            SELECT DISTINCT ON (s.resource_id)
                   s.id,
                   s.resource_id,
                   s.status::text                                AS status,
                   -- Delta-first display so the per-resource grid shows
                   -- "what THIS backup added", not the cumulative
                   -- inventory. Previously this used NULLIF(new_item_count, 0)
                   -- which collapsed a real 0-delta back to s.item_count
                   -- (29 k cached chats) — making a clean no-op
                   -- incremental look identical to a full re-fetch and
                   -- driving the "why is dedup not working" reports
                   -- (2026-05-15 incident). Fallback only when
                   -- new_item_count is genuinely NULL (handler never
                   -- ran the settle path).
                   -- An IN_PROGRESS row has no settled delta yet (the chat path
                   -- publishes item_count/bytes_total while running and settles
                   -- new_item_count/bytes_added at the end), so show progress so
                   -- far instead of 0 / "—" (2026-11-04). The chat catalogue
                   -- publishes its running new/changed count, so a chat row
                   -- grows toward the final delta instead of showing the total
                   -- it inherits and then dropping to the delta (2026-11-06).
                   -- Chats: once listing is done, no live counter = nothing new yet (0), never the
                   -- total inherited from the prior backup (a no-change run read "1 backed up so far").
                   CASE WHEN s.status::text = 'IN_PROGRESS'
                        THEN COALESCE((s.extra_data::jsonb->>'chat_live_new_items')::bigint,
                                      CASE WHEN s.extra_data::jsonb ? 'chat_list_done_at' THEN 0 END,
                                      s.item_count, 0)
                        ELSE COALESCE(s.new_item_count, s.item_count) END AS item_count,
                   COALESCE(s.item_count, 0)                     AS item_count_total,
                   -- bytesAdded must reconcile with the Activity row total,
                   -- which SUMs snapshots.bytes_added across the whole batch.
                   -- A resource can have >1 snapshot in a batch (retry, or a
                   -- sparse no-op incremental whose latest row is 0 bytes);
                   -- showing only the DISTINCT-ON latest row's bytes_added
                   -- then made the row total ("~200 KB") un-attributable in
                   -- the detail. Sum per resource so each contributor surfaces
                   -- its bytes and the per-resource grid adds up to the row.
                   CASE WHEN s.status::text = 'IN_PROGRESS' AND s.type::text = 'FULL'
                        THEN COALESCE(s.bytes_total, 0)
                        ELSE SUM(s.bytes_added) OVER (PARTITION BY s.resource_id) END
                                                                 AS bytes_added,
                   s.bytes_total                                 AS bytes_total,
                   -- Full vs Incremental for the UI. snapshots.type and spec.fullBackup
                   -- don't say it (a first mail backup is typed INCREMENTAL); history does:
                   -- no earlier settled backup of this resource = everything was read.
                   -- Literal status list so ix_snapshots_restore_points / _resource_created apply.
                   NOT EXISTS (SELECT 1 FROM snapshots p
                                WHERE p.resource_id = s.resource_id
                                  AND p.created_at < s.created_at
                                  AND p.status IN ('COMPLETED', 'PARTIAL')) AS first_backup,
                   COALESCE(s.extra_data::jsonb ? 'chat_list_done_at', false) AS chat_list_done,
                   """ + SNAPSHOT_REASON_SQL.replace("ps.", "s.") + """ AS reason,
                   """ + SNAPSHOT_ISSUE_SQL.replace("ps.", "s.") + """ AS issue,
                   s.extra_data::jsonb->'mail_attachments_skipped' AS attachments_skipped,
                   s.extra_data::jsonb->'provider_errors' AS provider_errors
              FROM snapshots s
              JOIN jobs j ON j.id = s.job_id
             WHERE s.resource_id = ANY(CAST(:rids AS UUID[]))
               AND COALESCE(j.spec::jsonb->>'batch_id', j.id::text) = :bid
          ORDER BY s.resource_id, s.created_at DESC
        """), {"rids": all_rid_strs, "bid": batch_id})
        snap_by_rid: Dict[Any, Dict[str, Any]] = {}
        for sr in snaps_q.all():
            snap_by_rid[sr.resource_id] = {
                "snapshotId":     str(sr.id),
                "status":         sr.status,
                # itemCount = delta added this run (0 on a clean no-op
                # incremental). itemCountTotal = lifetime retained
                # inventory (for "we hold 29 k chats" context).
                "itemCount":      int(sr.item_count or 0),
                "itemCountTotal": int(getattr(sr, "item_count_total", 0) or 0),
                "bytesAdded":     int(sr.bytes_added or 0),
                "bytesTotal":     int(sr.bytes_total or 0),
                "firstBackup":    bool(sr.first_backup),
                # USER_CHATS: the worker finished listing the user's chats.
                "chatListDone":   bool(sr.chat_list_done),
            }
            if sr.status == "FAILED":
                from shared.job_outcome import failure_text
                snap_by_rid[sr.resource_id]["reason"] = failure_text(sr.reason)
            elif sr.status == "PARTIAL":
                from shared.job_outcome import shown_reason
                snap_by_rid[sr.resource_id]["reason"] = shown_reason(sr.reason) or "no reason recorded"
            # Per-folder / per-chat breakdown behind the reason, and mail attachments skipped.
            snap_by_rid[sr.resource_id].update(snapshot_issue_details(sr.issue, sr.attachments_skipped, sr.provider_errors))

        snap_ids = [v["snapshotId"] for v in snap_by_rid.values()]
        parts_by_sid: Dict[str, Dict[str, int]] = {}
        if snap_ids:
            # snapshot_partitions FOR UPDATE is held by the worker mid-finalize.
            # The drilldown's SET LOCAL lock_timeout='2s' guards the endpoint
            # from blocking the read pool — when it fires here, omit the
            # partition rollup section and keep the rest of the modal usable.
            # Partition counts are nice-to-have; resource list + per-leaf
            # status are the load-bearing data.
            try:
                parts_q = await db.execute(text("""
                    SELECT
                      snapshot_id::text                                   AS sid,
                      COUNT(*)                                            AS total,
                      COUNT(*) FILTER (WHERE status::text = 'COMPLETED')  AS done,
                      COUNT(*) FILTER (WHERE status::text NOT IN ('COMPLETED','FAILED'))
                                                                          AS pending,
                      COUNT(*) FILTER (WHERE status::text = 'FAILED')     AS failed
                    FROM snapshot_partitions
                    WHERE snapshot_id = ANY(CAST(:sids AS UUID[]))
                    GROUP BY 1
                """), {"sids": snap_ids})
                for pr in parts_q.all():
                    parts_by_sid[pr.sid] = {
                        "total":   int(pr.total or 0),
                        "done":    int(pr.done or 0),
                        "pending": int(pr.pending or 0),
                        "failed":  int(pr.failed or 0),
                    }
            except Exception as part_exc:
                # LockNotAvailableError most likely — worker holds FOR UPDATE
                # during finalize. Log and continue without partition data.
                exc_name = type(part_exc).__name__
                print(
                    f"[drilldown] snapshot_partitions read skipped due to "
                    f"{exc_name}: {str(part_exc)[:200]}"
                )
                # Rollback the failed sub-statement so the connection stays
                # usable for the rest of the handler (Postgres aborts the
                # transaction on lock_timeout, so we open a clean session).
                try:
                    await db.rollback()
                except Exception:
                    pass

        tier1: List[Dict[str, Any]] = []
        children_by_parent: Dict[Any, List[Dict[str, Any]]] = {}
        batch_rids = {row[0] for row in rs}
        for rid, parent, rtype, name, license_missing, license_hint in rs:
            entry: Dict[str, Any] = {
                "resourceId":  str(rid),
                "displayName": name or "",
                "type":        rtype,
                "tier":        1 if rtype in TIER1_TYPES else 2,
            }
            snap = snap_by_rid.get(rid)
            if snap:
                entry.update(snap)
                parts = parts_by_sid.get(snap["snapshotId"])
                if parts:
                    entry["partitions"] = parts
            elif license_missing:
                # No snapshot AND no M365 license for this workload → it was
                # deliberately SKIPPED, not left pending. Give it an explicit
                # terminal status so the drilldown shows "Skipped (no license)"
                # instead of a perpetual "⋯ pending", and so the per-user
                # rollup can settle to done instead of ◐ In Progress.
                entry["status"] = "SKIPPED_NO_LICENSE"
                entry["skippedNoLicense"] = True
                entry["licenseHint"] = license_hint
                entry["side"] = "tenant"
            # Parentless resources of any type (Teams channels, Microsoft 365 / Entra groups, ...)
            # and children whose parent is not in this batch are rows of their own.
            if rtype in TIER1_TYPES or parent is None or parent not in batch_rids:
                entry["children"] = []
                tier1.append(entry)
            else:
                children_by_parent.setdefault(parent, []).append(entry)

        for t in tier1:
            t["children"] = children_by_parent.get(
                uuid.UUID(t["resourceId"]), []
            )
        tier1 = prune_unrun_terminal_children(tier1, batch_status)

    return {"batchId": batch_id, "resources": tier1}


_audit_log = logging.getLogger("audit-service.internal-auth")

# Headers that only a reverse proxy adds: ingress-nginx sets X-Forwarded-*
# on everything it routes, and any additional proxy in front appends to
# them. A pod-to-pod call to audit-service:8080 carries none of them.
# Used ONLY by the unconfigured degraded mode below, to tell "emitter in
# this cluster" from "someone who came in through the front door".
_PROXY_MARKER_HEADERS = (
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
    "x-forwarded-port",
    "x-real-ip",
    "forwarded",
    "via",
)

# Degraded-mode log throttle: loud, but not one line per audit row.
_UNCONFIGURED_ALLOWS = 0
_UNCONFIGURED_LOG_EVERY = 500


def require_internal_api_key(
    request: Request,
    x_internal_api_key: Optional[str] = Header(default=None, alias="X-Internal-Api-Key"),
) -> None:
    """Gate the audit-write route on the internal-services shared secret.

    This route writes the audit trail from an unvalidated request body —
    action, outcome, actor_*, resource_*, details — so an anonymous caller
    could forge or bury compliance records (and the forged `details` also
    drives _detect_risk_signals).

    Two modes, because INTERNAL_API_KEY does not exist in any deploy
    manifest yet (shared/config.py reads it with a "" default and no
    ConfigMap/Secret sets it):

    CONFIGURED (INTERNAL_API_KEY non-empty) — the end state. Every caller
    must present a matching X-Internal-Api-Key or get 401. Same gate, same
    semantics as services/delta-token.

    UNCONFIGURED (INTERNAL_API_KEY empty) — a bounded, self-clearing
    degraded mode so shipping this code before the Secret lands does not
    black-hole the audit trail. delta-token's plain 503 would 100%-drop
    every audit row on today's deploy. Instead:
      * requests carrying reverse-proxy markers are REJECTED (401) — those
        are the anonymous-from-the-ingress writers the finding is about;
      * unproxied pod-to-pod requests are allowed and logged loudly, so
        in-cluster emitters keep writing while operators wire the Secret.
    Setting INTERNAL_API_KEY flips this to CONFIGURED with no code change,
    which is the documented operator action. Note the gateway no longer
    proxies this route at all, so the ingress path is already closed —
    the marker check is defence in depth for any future proxy route.
    """
    expected = settings.INTERNAL_API_KEY
    if expected:
        if not x_internal_api_key or not secrets.compare_digest(
            x_internal_api_key, expected
        ):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing internal API key",
            )
        return

    # Ops/Data Check 17: fail CLOSED. INTERNAL_API_KEY is now provisioned in
    # tmvault-secrets and referenced by audit-service and every emitter, so an
    # empty value here is a misconfiguration — refuse the write rather than
    # accept an unauthenticated (forgeable) audit record. (The prior
    # "degraded mode" allowed unauthenticated in-cluster writes; removed.)
    _audit_log.error(
        "audit-write REFUSED: INTERNAL_API_KEY is empty on audit-service. The "
        "gate fails closed — set INTERNAL_API_KEY (same value) on audit-service "
        "and every emitter."
    )
    raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="audit gate not configured (INTERNAL_API_KEY unset); write refused",
    )


@app.post("/api/v1/audit/log")
async def create_audit_event(
    event: dict,
    _internal: None = Depends(require_internal_api_key),
):
    """
    Internal endpoint for services/workers to log events.
    Enriches events with SLA context, resource metadata, and risk signals.
    Body:
    {
        "action": "BACKUP_COMPLETED",
        "tenant_id": "uuid",
        "org_id": "uuid",
        "actor_type": "SYSTEM|USER|WORKER",
        "actor_id": "uuid-or-null",
        "actor_email": "email-or-null",
        "resource_id": "uuid-or-null",
        "resource_type": "MAILBOX|ONEDRIVE|...",
        "resource_name": "display name",
        "outcome": "SUCCESS|FAILURE|PARTIAL",
        "job_id": "uuid-or-null",
        "snapshot_id": "uuid-or-null",
        "details": { ... }
    }
    """
    async with async_session_factory() as db:
        # Normalize the incoming event
        event = _normalize_event(event)

        # Enrichment: Fetch SLA context if resource_id is provided
        sla_name = None
        sla_violation_alert = None
        last_backup_at = None
        resource_email = None

        if event.get("resource_id"):
            resource = await db.get(Resource, uuid.UUID(event["resource_id"]))
            if resource:
                resource_email = resource.email
                last_backup_at = resource.last_backup_at.isoformat() if resource.last_backup_at else None
                if resource.sla_policy_id:
                    sla = await db.get(SlaPolicy, resource.sla_policy_id)
                    if sla:
                        sla_name = sla.name
                        sla_violation_alert = sla.sla_violation_alert

        # Enrichment: Detect ransomware signals (mass deletions, rapid failures)
        risk_signals = _detect_risk_signals(event)

        # Merge enrichment into details
        enriched_details = event.get("details", {})
        enriched_details["enrichment"] = {
            "sla_policy": sla_name,
            "sla_violation_alert": sla_violation_alert,
            "last_backup_at": last_backup_at,
            "resource_email": resource_email,
        }
        if risk_signals:
            enriched_details["risk_signals"] = risk_signals

        audit = AuditEvent(
            id=uuid.uuid4(),
            org_id=uuid.UUID(event["org_id"]) if event.get("org_id") else None,
            tenant_id=uuid.UUID(event["tenant_id"]) if event.get("tenant_id") else None,
            actor_id=uuid.UUID(event["actor_id"]) if event.get("actor_id") else None,
            actor_email=event.get("actor_email"),
            actor_type=event.get("actor_type", "SYSTEM"),
            action=event["action"],
            resource_id=uuid.UUID(event["resource_id"]) if event.get("resource_id") else None,
            resource_type=event.get("resource_type"),
            resource_name=event.get("resource_name"),
            outcome=event.get("outcome", "SUCCESS"),
            job_id=uuid.UUID(event["job_id"]) if event.get("job_id") else None,
            snapshot_id=uuid.UUID(event["snapshot_id"]) if event.get("snapshot_id") else None,
            details=enriched_details,
            occurred_at=datetime.utcnow(),
        )
        db.add(audit)
        await db.commit()
        return {"id": str(audit.id), "action": audit.action, "occurred_at": audit.occurred_at.isoformat()}


def _detect_risk_signals(event: dict) -> Optional[dict]:
    """
    Detect potential ransomware or data loss patterns from event context.
    Uses heuristic analysis based on:
    - Backup failure patterns
    - Mass deletion events
    - Unusual data volume changes
    - Suspicious login patterns
    - Anomalous activity timing

    Returns risk signal dict if detected, None otherwise.
    """
    signals = {}
    risk_score = 0  # 0-100 scale

    action = event.get("action", "")
    outcome = event.get("outcome", "")
    details = event.get("details", {})
    tenant_id = event.get("tenant_id")

    # Signal 1: Backup failure pattern (potential ransomware blocking backup)
    if outcome == "FAILURE" and "BACKUP" in action:
        signals["backup_failure"] = {
            "action": action,
            "timestamp": datetime.utcnow().isoformat(),
        }
        risk_score += 20

    # Signal 2: Mass deletion events (from M365 audit logs)
    if "GRAPH" in action:
        resource_name = event.get("resource_name", "").lower()
        deletion_keywords = ["delete", "remove", "purge", "harddelete", "emptyrecyclebin"]
        if any(kw in resource_name for kw in deletion_keywords):
            signals["mass_deletion"] = {
                "resource": event.get("resource_name"),
                "timestamp": datetime.utcnow().isoformat(),
            }
            risk_score += 30

        # Signal 3: Permission changes (potential privilege escalation)
        permission_keywords = ["add member to role", "add owner", "grant", "permission"]
        if any(kw in resource_name for kw in permission_keywords):
            signals["privilege_change"] = {
                "resource": event.get("resource_name"),
                "timestamp": datetime.utcnow().isoformat(),
            }
            risk_score += 15

    # Signal 4: Unusual item counts (potential ransomware encryption)
    # Ransomware often encrypts many files rapidly, causing large backup deltas
    item_count = details.get("item_count", 0)
    bytes_added = details.get("bytes_added", 0)
    if item_count > 10000 and bytes_added > 10_000_000_000:  # >10K items, >10GB
        signals["high_volume_change"] = {
            "item_count": item_count,
            "bytes_added": bytes_added,
            "threshold_exceeded": True,
        }
        risk_score += 25

    # Signal 5: Failed login attempts (potential brute force)
    if "SIGNIN" in action:
        status = details.get("status", {})
        error_code = status.get("errorCode", 0) if isinstance(status, dict) else 0
        if error_code != 0:
            signals["failed_login"] = {
                "error_code": error_code,
                "ip_address": details.get("ipAddress"),
                "location": details.get("location", {}),
            }
            # High-risk error codes
            if error_code in (50053, 50055, 50140):  # Account locked, password expired, sign-in blocked
                risk_score += 35
            else:
                risk_score += 10

        # Signal 6: Sign-in from risky location (if location data available)
        location = details.get("location", {})
        if isinstance(location, dict):
            country = location.get("countryOrRegion", "")
            city = location.get("city", "")
            # Check against known risky regions (configurable)
            if details.get("risk_level") == "high":
                signals["risky_location"] = {
                    "country": country,
                    "city": city,
                    "risk_level": "high",
                }
                risk_score += 20

    # Signal 7: Multiple resource deletions in short time window
    # (Would require cross-event analysis - flag for further investigation)
    if details.get("deletion_count", 0) > 100:
        signals["bulk_deletion"] = {
            "deletion_count": details.get("deletion_count"),
            "investigation_recommended": True,
        }
        risk_score += 40

    # Calculate overall risk level
    if risk_score >= 60:
        signals["risk_level"] = "CRITICAL"
        signals["risk_score"] = min(risk_score, 100)
        signals["investigation_urgency"] = "immediate"
    elif risk_score >= 40:
        signals["risk_level"] = "HIGH"
        signals["risk_score"] = min(risk_score, 100)
        signals["investigation_urgency"] = "urgent"
    elif risk_score >= 20:
        signals["risk_level"] = "MEDIUM"
        signals["risk_score"] = min(risk_score, 100)
        signals["investigation_urgency"] = "standard"
    else:
        signals["risk_level"] = "LOW"
        signals["risk_score"] = risk_score
        signals["investigation_urgency"] = "none"

    return signals if risk_score > 0 else None


def _actor_uuid(value):
    try:
        parsed = uuid.UUID(str(value))
        return str(parsed) if parsed.int else None
    except ValueError:
        return None


def _normalize_event(event: dict) -> dict:
    """
    Normalize incoming events to ensure consistent schema.
    Handles events from:
    - Internal services (backup/restore workers, job service)
    - Microsoft Graph audit logs
    - External sources
    """
    action = event.get("action", "UNKNOWN")
    details = event.get("details", {})

    # Normalize actor_type. UNKNOWN is a first-class value (not coerced to
    # SYSTEM) so an unauthenticated / unverifiable-token mutation attempt —
    # e.g. a LOGIN_FAILED or an anonymous write caught by the audit
    # middleware — is stored truthfully rather than mislabelled as the system
    # having acted.
    actor_type = event.get("actor_type")
    event["actor_id"] = _actor_uuid(event.get("actor_id"))
    if actor_type not in ("USER", "SYSTEM", "WORKER", "APPLICATION"):
        actor_type = "UNKNOWN"
    if actor_type == "USER" and not (event["actor_id"] or event.get("actor_email")):
        actor_type = "UNKNOWN"

    # Normalize outcome based on action context. IN_PROGRESS covers the
    # STARTED bookend emitted by backup/discovery workers (Activity page
    # keys off this to show a live spinner); CANCELLED covers job-service
    # cancel emissions. Anything unrecognised still falls through to
    # SUCCESS so genuinely unknown values don't poison the row.
    outcome = event.get("outcome", "SUCCESS")
    if outcome not in ("SUCCESS", "FAILURE", "PARTIAL", "IN_PROGRESS", "CANCELLED", "WARNING"):
        outcome = "SUCCESS"

    # Normalize resource_type to uppercase
    resource_type = event.get("resource_type")
    if resource_type:
        resource_type = resource_type.upper()

    # Add workload context for Graph events
    if action.startswith("GRAPH_"):
        log_type = action.replace("GRAPH_", "").lower()
        workload_map = {
            "directory": "entra",
            "signin": "entra",
        }
        details["workload"] = workload_map.get(log_type, "entra")
        details["source"] = "microsoft_graph"

    # Normalize timestamp if provided in details (for Graph logs)
    if "activityDateTime" in details:
        try:
            occurred_at = datetime.fromisoformat(details["activityDateTime"].replace("Z", "+00:00"))
            event["occurred_at"] = occurred_at.replace(tzinfo=None)
        except (ValueError, AttributeError):
            pass

    # Ensure consistent detail structure
    normalized_details = {
        "source_event_type": action,
        **details,
    }

    return {
        **event,
        "actor_type": actor_type,
        "outcome": outcome,
        "resource_type": resource_type,
        "details": normalized_details,
    }


def _retention_run_filter(run_id):
    return and_(AuditEvent.action.in_(RETENTION_ACTIONS),
                AuditEvent.details["run_id"].as_string() == str(run_id))


def _action_filter(action):
    # Group new admin records while retaining exact HTTP actions for SIEM clients.
    if action == "RETENTION":
        return AuditEvent.action.in_(RETENTION_ACTIONS)
    if action == "ADMIN_CHANGES":
        return AuditEvent.details["admin_change"]["operation"].as_string().is_not(None)
    return AuditEvent.action == action


@app.get("/api/v1/audit/events", dependencies=[Depends(require_principal)])
async def list_audit_events(
    tenantId: Optional[str] = Query(None),
    action: Optional[str] = Query(None),
    outcome: Optional[str] = Query(None),
    resourceId: Optional[str] = Query(None),
    actorType: Optional[str] = Query(None),
    from_date: Optional[str] = Query(None),
    to_date: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    size: int = Query(50, ge=1, le=500),
    retentionRunId: Optional[uuid.UUID] = None,
):
    """
    List audit events with filtering and pagination.
    Query params: tenantId, action, outcome, resourceId, actorType, from_date, to_date, page, size
    """
    to_date = _inclusive_end(to_date)
    async with async_session_factory() as db:
        stmt = select(AuditEvent).order_by(desc(AuditEvent.occurred_at), desc(AuditEvent.id))
        count_stmt = select(func.count()).select_from(AuditEvent)

        filters = []
        if tenantId:
            filters.append(AuditEvent.tenant_id == uuid.UUID(tenantId))
        if action:
            filters.append(_action_filter(action))
        if retentionRunId:
            filters.append(_retention_run_filter(retentionRunId))
        if outcome:
            filters.append(AuditEvent.outcome == outcome)
        if resourceId:
            filters.append(AuditEvent.resource_id == uuid.UUID(resourceId))
        if actorType:
            filters.append(AuditEvent.actor_type == actorType)
        if from_date:
            filters.append(AuditEvent.occurred_at >= datetime.fromisoformat(from_date))
        if to_date:
            filters.append(AuditEvent.occurred_at <= datetime.fromisoformat(to_date))

        if filters:
            stmt = stmt.where(and_(*filters))
            count_stmt = count_stmt.where(and_(*filters))

        # Total count
        total_result = await db.execute(count_stmt)
        total = total_result.scalar() or 0

        # Paginated results
        stmt = stmt.offset((page - 1) * size).limit(size)
        result = await db.execute(stmt)
        events = result.scalars().all()

        return {
            "items": [_format_event(e) for e in events],
            "total": total,
            "page": page,
            "size": size,
            "pages": max(1, (total + size - 1) // size),
        }


@app.get("/api/v1/audit/resource/{resource_id}", dependencies=[Depends(require_principal)])
async def get_resource_audit_log(
    resource_id: str,
    page: int = Query(1, ge=1),
    size: int = Query(20, ge=1, le=100),
):
    """Get all audit events for a specific resource"""
    async with async_session_factory() as db:
        stmt = (
            select(AuditEvent)
            .where(AuditEvent.resource_id == uuid.UUID(resource_id))
            .order_by(desc(AuditEvent.occurred_at))
            .offset((page - 1) * size)
            .limit(size)
        )
        result = await db.execute(stmt)
        events = result.scalars().all()

        count_stmt = select(func.count()).select_from(AuditEvent).where(
            AuditEvent.resource_id == uuid.UUID(resource_id)
        )
        total_result = await db.execute(count_stmt)
        total = total_result.scalar() or 0

        return {
            "items": [_format_event(e) for e in events],
            "total": total,
            "page": page,
            "size": size,
        }


@app.get("/api/v1/audit/events/{event_id}", dependencies=[Depends(require_principal)])
async def get_audit_event(event_id: str):
    """Get a single audit event by ID"""
    async with async_session_factory() as db:
        event = await db.get(AuditEvent, uuid.UUID(event_id))
        if not event:
            raise HTTPException(status_code=404, detail="Audit event not found")
        return _format_event(event)


@app.get("/api/v1/audit/risk-signals", dependencies=[Depends(require_principal)])
async def get_high_risk_events(
    tenantId: Optional[str] = Query(None),
    from_date: Optional[str] = Query(None),
    to_date: Optional[str] = Query(None),
    min_risk_score: int = Query(20, ge=0, le=100),
    risk_level: Optional[str] = Query(None),  # CRITICAL, HIGH, MEDIUM
    page: int = Query(1, ge=1),
    size: int = Query(50, ge=1, le=500),
    sort: str = Query("date", pattern="^(date|risk_score)$"),
    order: str = Query("desc", pattern="^(asc|desc)$"),
):
    """
    Query high-risk audit events based on risk signal analysis.
    Useful for security investigations and compliance audits.
    """
    if not from_date:
        from_date = (datetime.utcnow() - timedelta(days=7)).isoformat()
    if not to_date:
        to_date = datetime.utcnow().isoformat()

    to_date = _inclusive_end(to_date)
    async with async_session_factory() as db:
        # A row qualifies as a risk signal if it carries an explicit
        # `risk_signals` payload (legacy scorer output) OR is a
        # RANSOMWARE_SIGNAL action emitted by the anomaly detector.
        filters = [
            AuditEvent.occurred_at >= datetime.fromisoformat(from_date),
            AuditEvent.occurred_at <= datetime.fromisoformat(to_date),
            or_(
                text("CAST(details AS jsonb) @> '{\"risk_signals\":{}}'"),
                AuditEvent.action == "RANSOMWARE_SIGNAL",
            ),
        ]
        if tenantId:
            filters.append(AuditEvent.tenant_id == uuid.UUID(tenantId))
        if risk_level:
            # Bound parameter, never an f-string. This was interpolating a raw
            # query-string value straight into SQL — `risk_level` is attacker
            # controlled, so `' OR '1'='1` and worse went to the planner
            # verbatim. Found 2026-08-12 while fixing the sort below.
            filters.append(
                text(
                    "COALESCE(details->'risk_signals'->>'risk_level', "
                    "CASE WHEN action = 'RANSOMWARE_SIGNAL' THEN "
                    "CASE WHEN (details->>'drop_pct')::float >= 90 THEN 'CRITICAL' "
                    "WHEN (details->>'drop_pct')::float >= 70 THEN 'HIGH' "
                    "WHEN (details->>'drop_pct')::float >= 50 THEN 'MEDIUM' "
                    "ELSE 'LOW' END END) = :risk_level"
                )
                .bindparams(risk_level=risk_level)
            )

        # Ordering happens in SQL so it agrees with pagination. It used to be
        # applied in Python AFTER the page was fetched, which sorted only the
        # 50 rows already on screen: the grid showed risk-score order while
        # the pages were cut by date, so "highest risk" really meant "highest
        # risk among the 50 most recent" and the DATE header's indicator
        # described an order the table wasn't in (BUG-009).
        #
        # RANSOMWARE_SIGNAL rows carry no risk_signals payload — their score
        # is synthesised from drop_pct below — so the same derivation is
        # mirrored here to keep one ordering across every page.
        score_sql = literal_column(
            "COALESCE("
            "  NULLIF(details->'risk_signals'->>'risk_score','')::int,"
            "  CASE WHEN action = 'RANSOMWARE_SIGNAL' THEN"
            "    CASE WHEN COALESCE((details->>'drop_pct')::float, 0) >= 90 THEN 90"
            "         WHEN COALESCE((details->>'drop_pct')::float, 0) >= 70 THEN 70"
            "         WHEN COALESCE((details->>'drop_pct')::float, 0) >= 50 THEN 50"
            "         ELSE 30 END"
            "  END,"
            "  0)"
        )
        filters.append(score_sql >= min_risk_score)
        sort_expr = score_sql if sort == "risk_score" else AuditEvent.occurred_at
        primary = desc(sort_expr) if order == "desc" else asc(sort_expr)
        # occurred_at is the tiebreaker so equal scores have a stable,
        # meaningful order instead of whatever the heap returns.
        order_by = [primary] if sort == "date" else [primary, desc(AuditEvent.occurred_at)]

        order_by.append(desc(AuditEvent.id))
        stmt = select(AuditEvent).where(and_(*filters)).order_by(*order_by)
        count_stmt = select(func.count()).select_from(AuditEvent).where(and_(*filters))

        total_result = await db.execute(count_stmt)
        total = total_result.scalar() or 0

        stmt = stmt.offset((page - 1) * size).limit(size)
        result = await db.execute(stmt)
        events = result.scalars().all()

        # Extract risk signals from details for easier consumption
        enriched_items = []
        for e in events:
            item = _format_event(e)
            details = e.details or {}
            risk_signals = details.get("risk_signals", {})
            # RANSOMWARE_SIGNAL events don't carry a `risk_signals` payload —
            # synthesize one from the anomaly fields so the Risk tab can
            # surface them with a score and level.
            if not risk_signals and e.action == "RANSOMWARE_SIGNAL":
                drop_pct = details.get("drop_pct") or 0
                anomaly = details.get("anomaly_type") or "ANOMALY"
                if drop_pct >= 90:
                    level = "CRITICAL"
                    score = 90
                elif drop_pct >= 70:
                    level = "HIGH"
                    score = 70
                elif drop_pct >= 50:
                    level = "MEDIUM"
                    score = 50
                else:
                    level = "LOW"
                    score = 30
                risk_signals = {
                    "risk_level": level,
                    "risk_score": score,
                    "anomaly_type": anomaly,
                    "drop_pct": drop_pct,
                    "current_item_count": details.get("current_item_count"),
                    "avg_prior_item_count": details.get("avg_prior_item_count"),
                }
            item["risk_signals"] = risk_signals
            item["risk_score"] = risk_signals.get("risk_score", 0)
            item["risk_level"] = risk_signals.get("risk_level", "UNKNOWN")
            enriched_items.append(item)

        # NO re-sort here. The page was cut in SQL in the requested order;
        # re-ordering it in Python is what made the visible order disagree
        # with the pagination (BUG-009).
        return {
            "items": enriched_items,
            "total": total,
            "page": page,
            "size": size,
            "sort": sort,
            "order": order,
            "has_more": (page * size) < total,
        }


@app.get("/api/v1/audit/export", dependencies=[Depends(require_admin_principal)])
async def export_audit_csv(
    tenantId: Optional[str] = Query(None),
    action: Optional[str] = Query(None),
    from_date: Optional[str] = Query(None),
    to_date: Optional[str] = Query(None),
    actorType: Optional[str] = None,
    resourceId: Optional[str] = None,
    retentionRunId: Optional[uuid.UUID] = None,
):
    """Export audit log as CSV (defaults to last 30 days if no dates provided)"""
    if not from_date and not retentionRunId:
        from_date = (datetime.utcnow() - timedelta(days=30)).isoformat()
    if not to_date:
        to_date = datetime.utcnow().isoformat()

    to_date = _inclusive_end(to_date)
    async with async_session_factory() as db:
        filters = [AuditEvent.occurred_at <= datetime.fromisoformat(to_date)]
        if from_date:
            filters.append(AuditEvent.occurred_at >= datetime.fromisoformat(from_date))
        if tenantId:
            filters.append(AuditEvent.tenant_id == uuid.UUID(tenantId))
        if actorType:
            filters.append(AuditEvent.actor_type == actorType)
        if resourceId:
            filters.append(AuditEvent.resource_id == uuid.UUID(resourceId))
        if action:
            filters.append(_action_filter(action))
        if retentionRunId:
            filters.append(_retention_run_filter(retentionRunId))

        stmt = select(AuditEvent).where(and_(*filters)).order_by(desc(AuditEvent.occurred_at))
        result = await db.execute(stmt)
        events = result.scalars().all()

        output = io.StringIO()
        writer = SafeCsvWriter(csv.writer(output))
        writer.writerow([
            "Timestamp", "Action", "Outcome", "Resource Type",
            "Resource Name", "Actor Type", "Actor Email",
            "Job ID", "Snapshot ID", "Details", "Actor ID"
        ])
        for e in events:
            writer.writerow([
                e.occurred_at.isoformat() if e.occurred_at else "",
                e.action,
                e.outcome,
                e.resource_type or "",
                e.resource_name or "",
                e.actor_type or "",
                e.actor_email or "",
                str(e.job_id) if e.job_id else "",
                str(e.snapshot_id) if e.snapshot_id else "",
                str(e.details) if e.details else "",
                str(e.actor_id) if e.actor_id else "",
            ])

        output.seek(0)
        return StreamingResponse(
            iter([output.getvalue()]),
            media_type="text/csv",
            headers={"Content-Disposition": "attachment; filename=audit-log.csv"},
        )


@app.get("/api/v1/audit/presets", dependencies=[Depends(require_principal)])
async def list_presets():
    """List built-in audit filter presets for the UI (e.g. 'Chat exports')."""
    return {"presets": AUDIT_PRESETS}


@app.get("/api/v1/audit/actions", dependencies=[Depends(require_principal)])
async def list_actions():
    """List all available audit action codes"""
    # Get distinct actions from DB
    async with async_session_factory() as db:
        result = await db.execute(
            select(AuditEvent.action).distinct().order_by(AuditEvent.action)
        )
        db_actions = [row[0] for row in result.all()]

    return {
        "actions": db_actions,
        "descriptions": ACTIONS,
    }


@app.get("/api/v1/audit/stats", dependencies=[Depends(require_principal)])
async def get_audit_stats(
    tenantId: Optional[str] = Query(None),
    days: int = Query(7),
):
    """Get audit statistics: counts by action and outcome"""
    from_dt = datetime.utcnow() - timedelta(days=days)

    async with async_session_factory() as db:
        filters = [AuditEvent.occurred_at >= from_dt]
        if tenantId:
            filters.append(AuditEvent.tenant_id == uuid.UUID(tenantId))

        # Count by outcome
        outcome_stmt = select(AuditEvent.outcome, func.count()).where(and_(*filters)).group_by(AuditEvent.outcome)
        outcome_result = await db.execute(outcome_stmt)
        by_outcome = {row[0]: row[1] for row in outcome_result.all()}

        # Count by action
        action_stmt = select(AuditEvent.action, func.count()).where(and_(*filters)).group_by(AuditEvent.action)
        action_result = await db.execute(action_stmt)
        by_action = {row[0]: row[1] for row in action_result.all()}

        # Total events
        total_stmt = select(func.count()).select_from(AuditEvent).where(and_(*filters))
        total_result = await db.execute(total_stmt)
        total = total_result.scalar() or 0

        return {
            "total": total,
            "by_outcome": by_outcome,
            "by_action": by_action,
            "period_days": days,
            "graph_apps": multi_app_manager.get_stats(),
            "app_count": multi_app_manager.app_count,
        }


# ==================== SIEM Webhook Integration ====================

def _cef_header_value(value: Any) -> str:
    """Escape a value for a CEF header (prefix) field.

    CEF escapes backslash and the pipe separator inside header fields. CR/LF
    cannot be represented there at all — they'd end the record — so they
    collapse to a space.
    """
    s = "" if value is None else str(value)
    s = s.replace("\\", "\\\\").replace("|", "\\|")
    return s.replace("\r", " ").replace("\n", " ")


def _cef_extension_value(value: Any) -> str:
    """Escape a value for a CEF extension (key=value) field.

    CEF escapes backslash and `=` in extension values, and CR/LF must become
    the literal \\r / \\n sequences so one event can never split into two SIEM
    records. Pipe is escaped too because this stream separates extensions with
    ' | ' — an unescaped pipe in a value would otherwise forge a whole field.
    """
    s = "" if value is None else str(value)
    s = s.replace("\\", "\\\\").replace("=", "\\=").replace("|", "\\|")
    return s.replace("\r", "\\r").replace("\n", "\\n")


@app.get("/api/v1/audit/siem/stream", dependencies=[Depends(require_admin_principal)])
async def stream_audit_events_for_siem(
    tenantId: Optional[str] = Query(None),
    from_date: Optional[str] = Query(None),
    to_date: Optional[str] = Query(None),
    format: str = Query("json"),  # json | cef
):
    """
    Stream audit events in SIEM-friendly format.
    Supports JSON and CEF (Common Event Format) for integration with Splunk, Sentinel, etc.
    """
    if not from_date:
        from_date = (datetime.utcnow() - timedelta(hours=24)).isoformat()
    if not to_date:
        to_date = datetime.utcnow().isoformat()

    async with async_session_factory() as db:
        filters = [
            AuditEvent.occurred_at >= datetime.fromisoformat(from_date),
            AuditEvent.occurred_at <= datetime.fromisoformat(to_date),
        ]
        if tenantId:
            filters.append(AuditEvent.tenant_id == uuid.UUID(tenantId))

        stmt = select(AuditEvent).where(and_(*filters)).order_by(desc(AuditEvent.occurred_at))
        result = await db.execute(stmt)
        events = result.scalars().all()

    if format == "cef":
        # CEF format for Splunk/ArcSight
        def to_cef(event: AuditEvent) -> str:
            severity = 3
            if event.outcome == "FAILURE":
                severity = 7
            elif event.outcome == "PARTIAL":
                severity = 5

            # Every value below is event data (attacker-influenced in the
            # general case) — escape each one so it can't introduce a
            # separator, a new key, or a record break.
            action = event.action or ""
            cef_fields = [
                "CEF:0",
                "TMVault",  # Device Vendor
                "BackupPlatform",  # Device Product
                "1.0",  # Device Version
                _cef_header_value(action),  # Signature ID
                _cef_header_value(action.replace("_", " ").title()),  # Name
                str(severity),
                f"rt={_cef_extension_value(event.occurred_at.isoformat() if event.occurred_at else '')}",
                f"act={_cef_extension_value(action)}",
                f"outcome={_cef_extension_value(event.outcome or '')}",
                f"destination={_cef_extension_value(event.resource_name or '')}",
                f"deviceExternalId={_cef_extension_value(event.resource_id or '')}",
                f"requester={_cef_extension_value(event.actor_email or '')}",
                f"suid={_cef_extension_value(getattr(event, 'actor_id', None) or '')}",
                f"externalId={_cef_extension_value(event.job_id or '')}",
                f"flexString1={_cef_extension_value(event.tenant_id or '')}",
            ]
            return " | ".join(cef_fields)

        output = io.StringIO()
        for e in events:
            output.write(to_cef(e) + "\n")
        output.seek(0)
        return StreamingResponse(
            iter([output.getvalue()]),
            media_type="text/plain",
            headers={"Content-Disposition": "attachment; filename=audit-events.cef"},
        )
    else:
        # JSON Lines format for ELK/Sumo Logic
        output = io.StringIO()
        for e in events:
            formatted = _format_event(e)
            formatted["@timestamp"] = formatted["occurred_at"]
            formatted["event_module"] = "tm_vault_audit"
            output.write(json_lib.dumps(formatted) + "\n")
        output.seek(0)
        return StreamingResponse(
            iter([output.getvalue()]),
            media_type="application/x-ndjson",
            headers={"Content-Disposition": "attachment; filename=audit-events.ndjson"},
        )


@app.post("/api/v1/audit/siem/webhook", dependencies=[Depends(require_admin_principal)])
async def register_siem_webhook(webhook: dict):
    """
    Register a SIEM webhook URL for real-time event forwarding.
    Body:
    {
        "url": "https://siem.example.com/api/events",
        "tenant_id": "uuid-or-null",  # null = all tenants
        "format": "json|cef",
        "auth_header": "Bearer <token>",  # optional
        "actions": ["BACKUP_FAILED", "RANSOMWARE_SIGNAL"]  # optional filter
    }
    """
    # Store webhook config in a simple table or settings
    # For now, store in a JSON file or env var (production: add a DB table)
    webhook_id = str(uuid.uuid4())
    webhook["id"] = webhook_id
    webhook["created_at"] = datetime.utcnow().isoformat()
    webhook["enabled"] = True

    # In production: store in database
    # For now, return the config
    return {
        "id": webhook_id,
        "status": "registered",
        "webhook": {k: v for k, v in webhook.items() if k != "auth_header"},
    }


@app.post("/api/v1/audit/siem/webhook/{webhook_id}/test", dependencies=[Depends(require_admin_principal)])
async def test_siem_webhook(webhook_id: str):
    """Test a registered SIEM webhook by sending a sample event"""
    # In production: fetch webhook config from DB
    # For now, return a mock response
    sample_event = {
        "action": "BACKUP_COMPLETED",
        "tenant_id": "test-tenant",
        "resource_type": "MAILBOX",
        "resource_name": "test@contoso.com",
        "outcome": "SUCCESS",
        "occurred_at": datetime.utcnow().isoformat(),
    }
    return {
        "status": "test_sent",
        "webhook_id": webhook_id,
        "sample_event": sample_event,
    }


@app.get("/api/v1/audit/graph-apps", dependencies=[Depends(require_principal)])
async def get_graph_apps():
    """Get multi-app registration status and usage stats"""
    return {
        "app_count": multi_app_manager.app_count,
        "apps": multi_app_manager.get_stats(),
    }


def _graph_actor(entry, signin):
    # A client app or target resource on a user sign-in is not the initiator.
    initiator = entry.get("initiatedBy") or {}
    user = entry if signin else initiator.get("user") or {}
    app = entry if signin else initiator.get("app") or {}
    email = user.get("userPrincipalName") or None
    user_id = _actor_uuid(user.get("userId" if signin else "id"))
    if user_id or email:
        return "USER", user_id, email
    app_id = _actor_uuid(app.get("servicePrincipalId"))
    if not signin:
        app_id = app_id or _actor_uuid(app.get("appId"))
    if app_id or (not signin and app.get("displayName")):
        return "APPLICATION", app_id, None
    return "UNKNOWN", None, None


@app.post("/api/v1/audit/ingest/graph/{tenant_id}", dependencies=[Depends(require_admin_principal)])
async def ingest_graph_audit_logs(
    tenant_id: str,
    days: int = Query(7),
    log_type: str = Query("directory"),  # directory | signin
):
    """
    Pull Microsoft Graph audit logs and store them as audit events.
    Requires Graph API permissions: AuditLog.Read.All

    log_type:
    - directory: Entra ID directory audit logs
    - signin: Sign-in logs
    """
    async with async_session_factory() as db:
        tenant = await db.get(Tenant, uuid.UUID(tenant_id))
        if not tenant:
            raise HTTPException(status_code=404, detail="Tenant not found")

    if log_type not in ("directory", "signin"):
        raise HTTPException(400, detail="Expected directory or signin")
    signin = log_type == "signin"
    time_field = "createdDateTime" if signin else "activityDateTime"
    from_dt = datetime.utcnow() - timedelta(days=days)
    filter_expr = f"{time_field} ge {from_dt.strftime('%Y-%m-%dT%H:%M:%SZ')}"
    from shared.security import decrypt_secret
    graph = GraphClient(
        client_id=tenant.graph_client_id or tenant.client_id or "",
        client_secret=decrypt_secret(tenant.graph_client_secret_encrypted) if tenant.graph_client_secret_encrypted else "",
        tenant_id=tenant.external_tenant_id or "",
    )
    try:
        fetch = graph.get_sign_in_logs if signin else graph.get_directory_audit_logs
        logs = await fetch(filter_expr=filter_expr, top=500)
    finally:
        await graph.aclose()

    ingested = 0
    async with async_session_factory() as db:
        for log_entry in logs:
            log_id = log_entry.get("id")
            if not log_id:
                continue

            # Skip if already ingested (check by Graph log ID in details)
            existing = await db.execute(
                select(AuditEvent).where(
                    AuditEvent.tenant_id == uuid.UUID(tenant_id),
                    AuditEvent.action == f"GRAPH_{log_type.upper()}",
                    AuditEvent.details["id"].as_string() == log_id,
                ).limit(1)
            )
            if existing.scalars().first():
                continue

            actor_type, actor_id, email = _graph_actor(log_entry, signin)
            stamp = log_entry.get(time_field)
            occurred = datetime.fromisoformat(stamp.replace("Z", "+00:00")) if stamp else datetime.utcnow()
            if occurred.tzinfo:
                occurred = occurred.astimezone(timezone.utc).replace(tzinfo=None)
            success = ((log_entry.get("status") or {}).get("errorCode") == 0 if signin
                       else log_entry.get("result") == "success")
            audit = AuditEvent(
                id=uuid.uuid4(),
                tenant_id=uuid.UUID(tenant_id),
                org_id=tenant.org_id,
                actor_type=actor_type,
                actor_id=uuid.UUID(actor_id) if actor_id else None,
                actor_email=email,
                action=f"GRAPH_{log_type.upper()}",
                resource_name=log_entry.get("displayName") or log_entry.get("resultReason"),
                outcome="SUCCESS" if success else "FAILURE",
                details=log_entry,
                occurred_at=occurred,
            )
            db.add(audit)
            ingested += 1

        await db.commit()

    return {"ingested": ingested, "log_type": log_type, "days": days}


def _format_event(event: AuditEvent) -> dict:
    return {
        "id": str(event.id),
        "org_id": str(event.org_id) if event.org_id else None,
        "tenant_id": str(event.tenant_id) if event.tenant_id else None,
        "actor_id": str(event.actor_id) if event.actor_id else None,
        "actor_email": event.actor_email,
        "actor_type": event.actor_type,
        "action": event.action,
        "resource_id": str(event.resource_id) if event.resource_id else None,
        "resource_type": event.resource_type,
        "resource_name": event.resource_name,
        "outcome": event.outcome,
        "job_id": str(event.job_id) if event.job_id else None,
        "snapshot_id": str(event.snapshot_id) if event.snapshot_id else None,
        "details": event.details,
        "occurred_at": event.occurred_at.isoformat() if event.occurred_at else None,
    }


async def consume_audit_events():
    """
    Consume audit events from RabbitMQ and store them in the database.
    This provides an async event bus alternative to direct HTTP POST.
    Workers can publish to the audit.events queue for reliable delivery.
    """
    async def callback(body: dict):
        """Process a single audit event message from the queue"""
        try:
            # Transform message format to internal event format
            event = {
                "action": body.get("action"),
                "tenant_id": body.get("tenantId"),
                "org_id": body.get("orgId"),
                "actor_type": body.get("actorType"),
                "actor_id": body.get("actorId"),
                "actor_email": body.get("actorEmail"),
                "resource_id": body.get("resourceId"),
                "resource_type": body.get("resourceType"),
                "resource_name": body.get("resourceName"),
                "outcome": body.get("outcome", "SUCCESS"),
                "job_id": body.get("jobId"),
                "snapshot_id": body.get("snapshotId"),
                "details": body.get("details", {}),
            }

            # Normalize and enrich
            event = _normalize_event(event)

            async with async_session_factory() as db:
                # Fetch SLA context if resource_id is provided
                if event.get("resource_id"):
                    resource = await db.get(Resource, uuid.UUID(event["resource_id"]))
                    if resource:
                        sla_name = None
                        if resource.sla_policy_id:
                            sla = await db.get(SlaPolicy, resource.sla_policy_id)
                            if sla:
                                sla_name = sla.name
                        event.setdefault("details", {})
                        event["details"].setdefault("enrichment", {})
                        event["details"]["enrichment"]["sla_policy"] = sla_name

                # Detect risk signals
                risk_signals = _detect_risk_signals(event)
                if risk_signals:
                    event.setdefault("details", {})
                    event["details"]["risk_signals"] = risk_signals

                audit = AuditEvent(
                    id=uuid.uuid4(),
                    org_id=uuid.UUID(event["org_id"]) if event.get("org_id") else None,
                    tenant_id=uuid.UUID(event["tenant_id"]) if event.get("tenant_id") else None,
                    actor_id=uuid.UUID(event["actor_id"]) if event.get("actor_id") else None,
                    actor_email=event.get("actor_email"),
                    actor_type=event.get("actor_type", "SYSTEM"),
                    action=event["action"],
                    resource_id=uuid.UUID(event["resource_id"]) if event.get("resource_id") else None,
                    resource_type=event.get("resource_type"),
                    resource_name=event.get("resource_name"),
                    outcome=event.get("outcome", "SUCCESS"),
                    job_id=uuid.UUID(event["job_id"]) if event.get("job_id") else None,
                    snapshot_id=uuid.UUID(event["snapshot_id"]) if event.get("snapshot_id") else None,
                    details=event.get("details", {}),
                    occurred_at=datetime.utcnow(),
                )
                db.add(audit)
                await db.commit()
        except Exception as e:
            print(f"[AUDIT_CONSUMER] Error processing message: {e}")
            # Re-raise: swallowing here made the message bus treat the
            # message as handled and ACK it, so the audit event was gone.
            # shared.message_bus.consume requeues once and then routes to
            # audit.events.dlq, which is recoverable; a silent ACK is not.
            raise

    await message_bus.consume("audit.events", callback)
