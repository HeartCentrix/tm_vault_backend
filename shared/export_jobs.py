"""Export jobs can enter through either the export or the restore API."""
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

from shared.models import Job, JobStatus, JobType

EXPORT_RESTORE_TYPES = frozenset({"EXPORT_ZIP", "EXPORT_PST", "DOWNLOAD"})


def is_export_job(job):
    kind = getattr(job, "type", None)
    spec = getattr(job, "spec", None) or {}
    return kind == JobType.EXPORT or (
        kind == JobType.RESTORE and spec.get("restore_type") in EXPORT_RESTORE_TYPES
    )


def activity_operation(job):
    """Older restore endpoints store downloads as RESTORE jobs."""
    kind = getattr(job.type, "value", job.type)
    spec = getattr(job, "spec", None) or {}
    if kind == "RESTORE" and (spec.get("restore_type") or spec.get("restoreType")) in EXPORT_RESTORE_TYPES:
        return "EXPORT"
    return kind


@asynccontextmanager
async def export_dispatch(db, job, resource, bus):
    """Record the request before publishing. A lost confirm may follow pickup."""
    from fastapi import HTTPException
    from shared.config import settings
    from shared.m365_recovery import recovery_scope, audit_recovery

    scope = recovery_scope(job, resource)
    spec = job.spec or {}
    snapshots = spec.get("snapshot_ids") or spec.get("snapshotIds") or []
    items = spec.get("item_ids") or spec.get("itemIds") or []
    chat = spec.get("kind") == "chat_export_thread"
    await audit_recovery(scope, "CHAT_EXPORT_START" if chat else "EXPORT_TRIGGERED", "IN_PROGRESS",
                         restoreType=scope["details"]["restore_type"],
                         snapshotIds=snapshots, itemIds=items,
                         snapshotCount=len(snapshots), itemCount=len(items))
    job_id = job.id
    try:
        if not settings.RABBITMQ_ENABLED or not bus.exchange:
            raise RuntimeError("Export queue unavailable")
        yield
    except Exception:
        await db.rollback()
        current = await db.get(Job, job_id, populate_existing=True, with_for_update=True)
        if current.status in (JobStatus.PENDING, JobStatus.QUEUED):
            current.status = JobStatus.FAILED
            current.completed_at = datetime.utcnow()
            current.error_message = "Export could not be queued"
            await db.commit()
            await audit_recovery(scope, "CHAT_EXPORT_FAILED" if chat else "EXPORT_FAILED", "FAILURE", stage="dispatch")
            raise HTTPException(503, "Export could not be queued") from None
        await db.commit()


def export_availability(job, *, now=None):
    """Describe download access independently of job history and physical GC.

    A finished export can be downloaded for settings.EXPORT_DOWNLOAD_EXPIRY_HOURS
    after it finished; 0, the default: always, as long as the file exists. The
    same limit applies to direct file links, without ever expiring the backup.
    On Azure the file itself goes after a day (ops/azure-lifecycle-exports.json).
    """
    from shared.config import settings
    hours = settings.EXPORT_DOWNLOAD_EXPIRY_HOURS
    if hours <= 0:
        return {}
    # Older restore jobs persisted camelCase specs. Recognize them here
    # without changing how current workers claim or cancel jobs.
    legacy = (getattr(job, "type", None) == JobType.RESTORE
              and (getattr(job, "spec", None) or {}).get("restoreType") in EXPORT_RESTORE_TYPES)
    if job.status not in (JobStatus.COMPLETED, JobStatus.PARTIAL) or not (is_export_job(job) or legacy):
        return {}
    result = getattr(job, "result", None) or {}
    if not (result.get("blob_path") or result.get("blobPath") or result.get("signed_url")
            or result.get("output_mode") == "raw_single"):
        return {}
    anchor = (getattr(job, "completed_at", None) or getattr(job, "updated_at", None)
              or getattr(job, "created_at", None))
    if anchor is None:
        # A corrupt legacy row must not grant perpetual access.
        return {"exportExpired": True}
    if anchor.tzinfo is None:
        anchor = anchor.replace(tzinfo=timezone.utc)
    if (job.spec or {}).get("kind") == "chat_export_thread":
        hours = min(hours, settings.chat_export_blob_ttl_hours, settings.chat_export_sas_ttl_hours)
    deadline = anchor.astimezone(timezone.utc) + timedelta(hours=max(0, hours))
    return {"exportExpiresAt": deadline.isoformat(),
            "exportExpired": (now or datetime.now(timezone.utc)) >= deadline}


async def run_export(operation, cancelled, *, interval=2.0):
    """Return False on user cancellation after joining the interrupted export.

    Broker shutdown still propagates CancelledError to the caller. Don't
    discard a worker exception if the operation finished during the poll.
    """
    import asyncio
    work = asyncio.create_task(operation)
    try:
        while not work.done():
            done, _ = await asyncio.wait({work}, timeout=interval)
            if not done and await cancelled() and not work.done():
                return False
        await work
        return True
    finally:
        if not work.done():
            work.cancel()
        await asyncio.gather(work, return_exceptions=True)
