"""Export jobs can enter through either the export or the restore API."""
from shared.models import JobType

EXPORT_RESTORE_TYPES = frozenset({"EXPORT_ZIP", "EXPORT_PST", "DOWNLOAD"})


def is_export_job(job):
    kind = getattr(job, "type", None)
    spec = getattr(job, "spec", None) or {}
    return kind == JobType.EXPORT or (
        kind == JobType.RESTORE and spec.get("restore_type") in EXPORT_RESTORE_TYPES
    )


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
