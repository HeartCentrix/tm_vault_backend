"""What a RESTORE/EXPORT job's stored result (Job.result, written by restore-worker) says about its
outcome, for the job/status APIs and Activity details. A PARTIAL restore/export used to show no reason:
failed_count, manual_actions and error lived only in Job.result."""
from __future__ import annotations

from typing import Optional

_SUMMARY_MAX = 300
_FAILED_ITEMS_SHOWN = 50   # the restore worker names at most as many (restore_passes.FAILED_ITEMS_CAP)


def job_outcome(job) -> Optional[dict]:
    """Counts, manual actions and a short "why" summary of a RESTORE/EXPORT job; None for other jobs
    or a job without a result. summary is None when nothing failed, was skipped or needs action.
    failedItems (only when the worker named some): the first items that failed, each with its reason and, for a
    link attachment, its address; failedItemsTotal is how many failed."""
    jtype = str(getattr(job.type, "value", job.type))
    result = job.result if isinstance(job.result, dict) else None
    if jtype not in ("RESTORE", "EXPORT") or not result:
        return None
    exported = "exported_count" in result
    done = int(result.get("exported_count" if exported else "restored_count") or 0)
    failed = int(result.get("failed_count") or 0)
    skipped = int(result.get("skipped_count") or 0)
    actions = [str(a) for a in result.get("manual_actions") or []]
    parts = []
    if failed or skipped:
        parts.append(f"{failed} of {done + failed} items failed" + (f", {skipped} skipped" if skipped else ""))
    if result.get("error"):
        parts.append(str(result["error"]))
    if actions:
        more = f" (+{len(actions) - 1} more)" if len(actions) > 1 else ""
        first = " · ".join(parts + [actions[0]])
        if len(first) + len(more) > _SUMMARY_MAX:
            first = first[:_SUMMARY_MAX - len(more) - 1] + "…"
        summary = first + more
    else:
        summary = " · ".join(parts)[:_SUMMARY_MAX] or None
    named = [i for i in result.get("failed_items") or [] if isinstance(i, dict)]
    return {("exportedCount" if exported else "restoredCount"): done, "failedCount": failed,
            "skippedCount": skipped, "manualActions": actions, "summary": summary,
            **({"failedItems": [{"itemId": i.get("item_id"), "name": i.get("name"), "reason": i.get("reason"),
                                 **({"link": i["link"]} if i.get("link") else {})} for i in named[:_FAILED_ITEMS_SHOWN]],
                "failedItemsTotal": max(failed, len(named))} if named else {})}
