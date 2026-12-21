"""Bounded operator explanations shared by Activity and job status endpoints."""
from __future__ import annotations

import re
from typing import Optional

_SUMMARY_MAX = 300
MISSING_BACKUP_REASON = "Snapshot reason unavailable"
_ITEM_CAUSES = (
    (r"\b403\b|access.?denied|forbidden|permission", "Access denied"),
    (r"\b401\b|unauthori[sz]ed|invalidtoken", "Authentication failed"),
    (r"\b429\b|throttl|too many requests", "Throttled"),
    (r"\b404\b|not.?found|missing blob", "Content not found"),
    (r"timeout|timed out|\b504\b", "Request timed out"),
    (r"checksum|integrity|hash mismatch", "Content integrity check failed"),
    (r"\b400\b|bad request", "Request rejected"),
    (r"\b5\d\d\b", "Provider service error"),
    (r"attachment", "Attachment processing failed"),
    (r"contact photo", "Contact photo processing failed"),
    (r"\b409\b|conflict", "Destination conflict"),
)


def _count(value):
    try:
        return max(0, int(value or 0))
    except (ValueError, TypeError, OverflowError):
        return 0


def _cause(value):
    for pattern, label in _ITEM_CAUSES:
        if re.search(pattern, value, re.IGNORECASE):
            return label
    return None


def reason_text(value):
    """Keep URLs, credentials and serialized provider payloads out of summaries."""
    if not isinstance(value, str):
        return ""
    value = " ".join(value.split())
    if value.startswith(("{", "[")) or re.search(
            r"https?://|bearer\s|(?:token|secret|password|sig|accountkey|authorization)\s*[:=]", value, re.I):
        return _cause(value) or "Provider error"
    return value


def backup_outcome(job, roll=None):
    """Live counts belong to the rollup. Job.result can outlive the snapshots."""
    if getattr(job.type, "value", job.type) != "BACKUP":
        return None
    if getattr(job.status, "value", job.status) == "FAILED":
        return failure_outcome(job, (roll or {}).get("partial_reason"))
    if getattr(job.status, "value", job.status) != "PARTIAL":
        return None
    result = job.result if isinstance(job.result, dict) else {}
    roll = roll or {}
    missing = _count(result.get("snapshots_missing"))
    partial = _count(roll.get("snapshots_partial")) or _count(result.get("snapshots_partial"))
    failed = _count(roll.get("snapshots_failed")) or max(0, _count(result.get("snapshots_failed")) - missing)
    parts = []
    if partial:
        parts.append(f"{partial} partial")
    if failed:
        parts.append(f"{failed} failed")
    if missing:
        parts.append(f"{missing} missing")
    reason = next((text for source in (roll, result)
                   for key in ("partial_reason", "failure_reason", "degraded_reason", "error")
                   if (text := reason_text(source.get(key)))), "")
    reason = reason or reason_text(getattr(job, "error_message", None))
    unit = "snapshot" if partial + failed + missing == 1 else "snapshots"
    summary = f"{', '.join(parts)} {unit}" if parts else ""
    return {"summary": " · ".join(filter(None, (summary, reason or MISSING_BACKUP_REASON)))[:_SUMMARY_MAX]}


def job_outcome(job) -> Optional[dict]:
    """Describe a recovery or export. Sampled failed items never determine total counts."""
    jtype = getattr(job.type, "value", job.type)
    failure = getattr(job.status, "value", job.status) == "FAILED"
    if jtype not in ("RESTORE", "EXPORT"):
        return failure_outcome(job) if failure else None
    result = job.result if isinstance(job.result, dict) else {}
    partial = getattr(job.status, "value", job.status) == "PARTIAL"
    if not result and not partial and not failure:
        return None
    exported = "exported_count" in result or (jtype == "EXPORT" and "restored_count" not in result)
    completed_key = "exported_count" if exported else "restored_count"
    done = _count(result.get(completed_key))
    failed = _count(result.get("failed_count"))
    skipped = _count(result.get("skipped_count"))
    actions = [] if failure else result.get("manual_actions") or []
    if isinstance(actions, str):
        actions = [actions]
    actions = [text for a in actions if (text := reason_text(a))] if isinstance(actions, list) else []
    parts = []
    counts = []
    if failed:
        if result.get(completed_key) is None:
            counts.append(f"{failed} item{'s' if failed != 1 else ''} failed")
        else:
            counts.append(f"{failed} of {done + failed} items failed")
    if skipped:
        counts.append(f"{skipped} skipped")
    if counts:
        parts.append(", ".join(counts))
    if failure:
        outcome = failure_outcome(job)
        parts.append(outcome["summary"])
        return {**outcome, ("exportedCount" if exported else "restoredCount"): done,
                "failedCount": failed, "skippedCount": skipped, "manualActions": [],
                "summary": " · ".join(parts)[:_SUMMARY_MAX]}
    error = result.get("error")
    if isinstance(error, dict):
        error = error.get("message") or error.get("code")
    message = reason_text(error)
    if partial and not message:
        message = reason_text(result.get("failure_reason")) or reason_text(result.get("partial_reason"))
        message = message or reason_text(getattr(job, "error_message", None))
    if message:
        parts.append(message)
    causes = []
    samples = result.get("failed_items")
    if partial and isinstance(samples, list):
        for item in samples:
            if not isinstance(item, dict):
                continue
            cause = _cause(str(item.get("reason") or item.get("error") or ""))
            if cause and cause not in causes:
                causes.append(cause)
            if len(causes) == 3:
                break
    if causes:
        parts.append(", ".join(causes))
    if actions:
        parts.append(actions[0])
    if partial and not (message or actions or causes or skipped):
        parts.append("Item failure reason unavailable")
    more = f" (+{len(actions) - 1} more)" if len(actions) > 1 else ""
    summary = " · ".join(parts)
    if len(summary) + len(more) > _SUMMARY_MAX:
        summary = summary[:_SUMMARY_MAX - len(more) - 1] + "…"
    return {("exportedCount" if exported else "restoredCount"): done, "failedCount": failed,
            "skippedCount": skipped, "manualActions": actions, "summary": (summary + more) or None}


# Only fixed text crosses the API, CSV and worker notification boundaries.
_FAILURES = (
    ("INTEGRITY", r"checksum|integrity|hash mismatch", "Content integrity check failed", "Verify the source snapshot before using this data."),
    ("ENCRYPTION_UNAVAILABLE", r"encryption runtime is unavailable", "Encryption unavailable", "Check key service configuration."),
    ("QUEUE_FAILED", r"could not be queued|enqueue failed", "Job could not be queued", "Check queue availability and confirm the job did not start."),
    ("SCOPE_EMPTY", r"scope_empty|empty selection", "No matching items", "Check the selected items and recovery point."),
    ("AUTHENTICATION_FAILED", r"401|unauthori[sz]ed|invalid(authentication)?token|token expired", "Authentication failed", "Check the tenant connection and renew expired credentials."),
    ("ACCESS_DENIED", r"403|access.?denied|forbidden|permission", "Access denied", "Check application permissions and access to the resource."),
    ("THROTTLED", r"429|throttl|too many requests", "Throttled", "Wait for the provider limit to reset and check Activity before retrying."),
    ("NOT_FOUND", r"404|not.?found|missing blob", "Content not found", "Check the selected resource and recovery point."),
    ("SIZE_LIMIT", r"413|size limit|too large", "Size limit exceeded", "Check the item size and reduce the selection where possible."),
    ("CONFLICT", r"409|conflict", "Destination conflict", "Check for existing items at the destination."),
    ("TIMEOUT", r"timeout|timed out|504", "Request timed out", "Check provider availability and any changes already applied."),
    ("SERVICE_ERROR", r"5\d\d", "Provider service error", "Check provider health and Activity before retrying."),
)


def failure_diagnostic(*evidence):
    for value in evidence:
        if not isinstance(value, str):
            continue
        # Only standalone status numbers, never fragments of identifiers.
        value = re.sub(r"\d{4,}|(?<=[^\s\d])\d+|\d+(?=[^\s\d:,.)])", " ", value[:4096])
        for code, pattern, message, step in _FAILURES:
            if code == value or re.search(pattern, value, re.I):
                return {"code": code, "message": message, "nextStep": step}
    return {"code": "UNKNOWN", "message": "Failure cause unavailable",
            "nextStep": "Use the job or batch ID to check service logs."}


def failure_summary(diagnostic):
    return f"{diagnostic['message']}. {diagnostic['nextStep']}"


def failure_outcome(job, snapshot_reason=None):
    result = getattr(job, "result", None)
    result = result if isinstance(result, dict) else {}
    error = result.get("error")
    error = error if isinstance(error, dict) else {"message": error}
    items = result.get("failed_items")
    samples = [item.get("reason") or item.get("error") for item in items[:20]
               if isinstance(item, dict)] if isinstance(items, list) else []
    diagnostic = failure_diagnostic(snapshot_reason, error.get("code"), error.get("message"),
                                    result.get("failure_reason"), getattr(job, "error_message", None), *samples)
    return {"diagnostic": diagnostic, "summary": failure_summary(diagnostic)}
