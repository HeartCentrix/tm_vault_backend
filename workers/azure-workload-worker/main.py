"""Azure Workload Backup Worker — handles Azure VM, SQL, and PostgreSQL backups.

This worker is SEPARATE from the M365 backup-worker because:
- M365 backups operate at millisecond scale with thousands of concurrent Graph API calls
- Azure LROs (Long-Running Operations) are minute-to-hour scale
- Combining them would cause M365 throttle starvation when an Azure BACPAC export
  holds a slot for 2 hours

Queues consumed:
- azure.vm (Azure VM backups via Restore Points)
- azure.sql (Azure SQL Database backups via PITR/BACPAC)
- azure.postgres (Azure PostgreSQL backups via native API/pg_dump)
"""
import asyncio
import json
import logging
import uuid
from datetime import datetime
from typing import Dict, Any, Optional

import aio_pika
from sqlalchemy import select

from shared.config import settings
from shared.database import async_session_factory, init_db
from shared.models import Resource, Tenant, Job, Snapshot, SnapshotStatus, JobStatus, JobType
from shared.message_bus import message_bus, AZURE_RESTORE_QUEUE_BY_TYPE
from shared.azure_recovery import audit_restore
from shared.azure_storage import azure_storage_manager
from shared.storage.router import router

from handlers.vm_handler import VmBackupHandler
from handlers.sql_handler import SqlBackupHandler
from handlers.restore_validation import restore_mode
from handlers.sql_restore_handler import SqlRestoreHandler
from handlers.vm_restore_handler import VmRestoreHandler
from handlers.postgres_handler import PostgresBackupHandler
from handlers.postgres_restore_handler import PostgresRestoreHandler

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("azure-workload-worker")

# Queue configuration. Restore queues are separate so a stuck BACPAC import
# can't stall new VM backups, and so restore and backup share an LRO budget
# cleanly without fighting restore-worker for generic restore.* slots.
BACKUP_QUEUES = [
    ("azure.vm", 5),       # Lower concurrency — VM backups are heavy LROs
    ("azure.sql", 3),      # Even lower — BACPAC exports can take hours
    ("azure.postgres", 3), # Similar to SQL
]
RESTORE_QUEUES = [
    ("azure.restore.vm", 3),
    ("azure.restore.sql", 2),
    ("azure.restore.postgres", 2),
]
QUEUES = BACKUP_QUEUES + RESTORE_QUEUES


class AzureWorkloadWorker:
    """Processes Azure workload backup messages from RabbitMQ queues."""

    def __init__(self, worker_id: str = "azure-worker"):
        self.worker_id = worker_id
        self.vm_handler = VmBackupHandler(worker_id)
        self.sql_handler = SqlBackupHandler(worker_id)
        self.pg_handler = PostgresBackupHandler(worker_id)
        self.vm_restore_handler = VmRestoreHandler(worker_id)
        self.sql_restore_handler = SqlRestoreHandler(worker_id)
        self.pg_restore_handler = PostgresRestoreHandler(worker_id)

    async def start(self):
        """Connect to RabbitMQ and start consuming from all queues."""
        logger.info("=== Azure Workload Worker Starting ===")
        logger.info("DB: %s@%s:%s/%s", settings.DB_USERNAME, settings.DB_HOST, settings.DB_PORT, settings.DB_NAME)
        logger.info("RabbitMQ: %s", settings.RABBITMQ_ENABLED)
        logger.info("ARM Client ID: %s", settings.EFFECTIVE_ARM_CLIENT_ID or "NOT SET (will fallback)")
        logger.info("Backup RG: %s", settings.AZURE_BACKUP_RESOURCE_GROUP)

        # Ensure DB tables exist
        await init_db()

        # Connect to RabbitMQ
        max_retries = 30
        for attempt in range(max_retries):
            try:
                await message_bus.connect()
                if message_bus.channel:
                    break
                raise RuntimeError("Channel is None after connect")
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.warning("RabbitMQ not ready (attempt %d/%d): %s", attempt + 1, max_retries, e)
                    await asyncio.sleep(5)
                else:
                    logger.error("Failed to connect to RabbitMQ after %d attempts", max_retries)
                    raise

        # Start consumers for all queues
        tasks = []
        for queue_name, prefetch in QUEUES:
            task = asyncio.create_task(self.consume_queue(queue_name, prefetch))
            tasks.append(task)
            logger.info("Started consumer for %s (prefetch=%d)", queue_name, prefetch)

        logger.info("Azure Workload Worker ready, consuming from %d queues", len(QUEUES))
        await asyncio.gather(*tasks)

    async def consume_queue(self, queue_name: str, prefetch_count: int):
        """Consume messages from a specific queue."""
        if not message_bus.channel:
            return

        queue = await message_bus.channel.get_queue(queue_name)
        logger.info("[%s] Listening on %s...", self.worker_id, queue_name)

        is_restore_queue = queue_name.startswith("azure.restore.")

        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                try:
                    body = json.loads(message.body.decode())
                    if is_restore_queue:
                        await self.process_restore_message(
                            queue_name, body,
                            redelivery=bool(message.redelivered or (message.headers or {}).get("x-retry-count")),
                        )
                    else:
                        await self.process_backup_message(body)
                    await message.ack()
                except Exception as e:
                    logger.exception("[%s] Error processing message from %s: %s", self.worker_id, queue_name, e)
                    try:
                        headers = dict(message.headers or {})
                        retry_count = int(headers.get("x-retry-count", 0))
                        if retry_count >= 5:
                            logger.error("[%s] Message exceeded max retries (5), routing to DLQ", self.worker_id)
                            await message.reject(requeue=False)
                        else:
                            # RabbitMQ does NOT increment custom headers on
                            # nack/requeue and no publisher sets x-retry-count,
                            # so a plain nack left the counter at 0 forever: a
                            # poison message hot-looped at the head of the
                            # queue and starved everything behind it.
                            # Republish a copy with the counter bumped (lands
                            # at the tail) and ack the original so the 5-retry
                            # DLQ cap is actually reachable.
                            headers["x-retry-count"] = retry_count + 1
                            await message_bus.exchange.publish(
                                aio_pika.Message(
                                    message.body,
                                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                                    priority=message.priority,
                                    headers=headers,
                                ),
                                routing_key=queue_name,
                            )
                            await message.ack()
                    except Exception:
                        # Broker hiccup mid-recovery — leave the message
                        # unacked so RabbitMQ redelivers it with the original
                        # retry count intact.
                        logger.exception("[%s] Failed to requeue/reject message from %s",
                                         self.worker_id, queue_name)

    async def process_restore_message(self, queue_name: str, message: Dict[str, Any], *, redelivery=False):
        """Dispatch an Azure restore message to the matching handler.

        Expected shape (produced by job-service.create_restore_message):
            jobId, snapshotIds[], resourceId, tenantId, resourceType, restoreType,
            spec.azureRestoreMode ("FULL_VM" | "DISK" | "FULL" | "PITR" | ...),
            spec.azureRestoreParams (pass-through to handler)
        """
        job_id = uuid.UUID(message["jobId"])
        async with async_session_factory() as session:
            job = await session.get(Job, job_id, with_for_update=True)
            if not job or job.type != JobType.RESTORE:
                return
            if redelivery and job.status == JobStatus.RUNNING:
                # The previous delivery was lost after pickup. Replaying a
                # cloud write with an unknown outcome could apply it twice.
                resource = await session.get(Resource, job.resource_id) if job.resource_id else None
                job.status = JobStatus.FAILED
                job.completed_at = datetime.utcnow()
                job.error_message = "Worker interrupted. Verify the Azure operation before retrying."
                await session.commit()
                await self._audit_restore_event(job=job, resource=resource, action="RESTORE_FAILED",
                                                outcome="FAILURE", stage="interrupted", provider_may_continue=True)
                return
            if job.status not in (JobStatus.PENDING, JobStatus.QUEUED, JobStatus.RETRYING):
                return

            # Only the persisted authorization scope and parameters may drive
            # provider calls. A stale delivery must not select another point.
            spec = job.spec or {}
            ids = spec.get("snapshot_ids") or []
            resource = await session.get(Resource, job.resource_id) if job.resource_id else None
            try:
                snapshot_id = uuid.UUID(str(ids[0]))
                if snapshot_id != uuid.UUID(str(message["snapshotIds"][0])):
                    raise ValueError("Snapshot mismatch")
            except (KeyError, TypeError, IndexError, ValueError):
                snapshot_id = None
            snapshot = await session.get(Snapshot, snapshot_id) if snapshot_id else None
            tenant = await session.get(Tenant, job.tenant_id) if job.tenant_id else None
            if (not snapshot or not resource or not tenant or snapshot.resource_id != job.resource_id
                    or resource.tenant_id != job.tenant_id
                    or AZURE_RESTORE_QUEUE_BY_TYPE.get(resource.type) != queue_name):
                job.status = JobStatus.FAILED
                job.completed_at = datetime.utcnow()
                job.error_message = "Azure recovery source or queue is missing or inconsistent"
                await session.commit()
                await self._audit_restore_event(job=job, resource=resource, action="RESTORE_FAILED",
                                                outcome="FAILURE", stage="intake")
                return

            job.status = JobStatus.RUNNING
            job.progress_pct = 5
            await session.commit()
            await self._audit_restore_event(job=job, resource=resource, action="RESTORE_RUNNING",
                                            outcome="IN_PROGRESS")
            # The audit request can take seconds. A cancellation accepted
            # during that wait must prevent the provider call.
            state = await session.scalar(select(Job.status).where(Job.id == job_id))
            await session.commit()
            if state != JobStatus.RUNNING:
                if state == JobStatus.CANCELLED:
                    await self._record_skipped_provider(session, job_id, resource)
                return
            try:
                restore_params = spec.get("azureRestoreParams") or {}
                mode = (spec.get("azureRestoreMode") or "").upper()
                mode = restore_mode(queue_name, mode, restore_params)
                restore_params = {**restore_params, "job_id": str(job_id), "mode": mode}

                if queue_name == "azure.restore.vm":
                    if mode == "DISK":
                        disk_name = restore_params.get("disk_name") or restore_params.get("target_disk_name")
                        if not disk_name:
                            raise ValueError("disk_name required for DISK restore mode")
                        result = await self.vm_restore_handler.restore_disk(
                            tenant, snapshot, disk_name, restore_params)
                    else:
                        result = await self.vm_restore_handler.restore_vm(
                            tenant, snapshot, restore_params)
                elif queue_name == "azure.restore.sql":
                    if mode == "PITR":
                        result = await self.sql_restore_handler.restore_pitr(
                            tenant, snapshot, restore_params)
                    elif mode == "SCHEMA_ONLY":
                        result = await self.sql_restore_handler.restore_schema_only(
                            tenant, snapshot, restore_params)
                    else:
                        result = await self.sql_restore_handler.restore_full(
                            tenant, snapshot, restore_params)
                elif queue_name == "azure.restore.postgres":
                    result = await self.pg_restore_handler.restore(
                        tenant, snapshot, restore_params)
                else:
                    result = {"success": False, "error": f"Unknown restore queue {queue_name}"}

                if not isinstance(result, dict):
                    raise ValueError("Invalid provider response")
            except Exception as exc:
                logger.error("[%s] Azure recovery %s raised %s", self.worker_id, job_id, type(exc).__name__)
                result = {"success": False, "error": "Azure recovery handler failed"}

            # A long-running Azure operation may finish after cancellation.
            # Preserve the cancellation and separately record the cloud result.
            job = await session.get(Job, job_id, with_for_update=True, populate_existing=True)
            if not job:
                return
            success = bool(result.get("success"))
            outcome = "SUCCESS" if success else "FAILURE"
            if job.status == JobStatus.CANCELLED:
                job.result = {**(job.result or {}), "azure_provider_state": outcome.lower()}
                await session.commit()
                await self._audit_restore_event(job=job, resource=resource, action="RESTORE_PROVIDER_FINISHED",
                                                outcome=outcome, after_cancellation=True)
                return
            if job.status != JobStatus.RUNNING:
                return
            job.status = JobStatus.COMPLETED if success else JobStatus.FAILED
            job.completed_at = datetime.utcnow()
            job.error_message = None if success else str(result.get("error") or "restore failed")[:1000]
            job.result = result
            job.progress_pct = 100
            await session.commit()
            await self._audit_restore_event(
                job=job, resource=resource, action="RESTORE_COMPLETED" if success else "RESTORE_FAILED",
                outcome=outcome, stage="handler", tables_restored=result.get("tables_restored"),
                rows_restored=result.get("rows_restored"),
            )

    async def _record_skipped_provider(self, session, job_id, resource):
        job = await session.get(Job, job_id, with_for_update=True, populate_existing=True)
        if job and job.status == JobStatus.CANCELLED:
            job.result = {**(job.result or {}), "azure_provider_state": "skipped"}
            await session.commit()
            await self._audit_restore_event(job=job, resource=resource, action="RESTORE_PROVIDER_FINISHED",
                                            outcome="CANCELLED", provider_started=False)

    _audit_restore_event = staticmethod(audit_restore)

    async def process_backup_message(self, message: Dict[str, Any]):
        """Process a single Azure workload backup message."""
        job_id = uuid.UUID(message["jobId"])
        resource_id = message.get("resourceId")

        if not resource_id:
            logger.error("[%s] No resourceId in message, skipping", self.worker_id)
            return

        async with async_session_factory() as session:
            # Verify job exists
            job = await session.get(Job, job_id)
            if not job:
                logger.warning("[%s] Job %s not found, skipping stale message for %s",
                               self.worker_id, job_id, resource_id)
                return

            # Drop CANCELLED messages at intake — cancel_job leaves the
            # RMQ message in the queue, and without this guard the
            # `status = RUNNING` assignment below would silently reverse
            # the user's cancel and re-run the backup.
            _status_name = job.status.name if hasattr(job.status, "name") else str(job.status)
            if _status_name == "CANCELLED":
                logger.info("[%s] Skipping CANCELLED Azure backup job %s for resource %s",
                            self.worker_id, job_id, resource_id)
                return

            # Fetch resource
            resource = await session.get(Resource, uuid.UUID(resource_id))
            if not resource:
                logger.warning("[%s] Resource %s not found, skipping", self.worker_id, resource_id)
                return

            # Fetch tenant
            result = await session.execute(select(Tenant).where(Tenant.id == resource.tenant_id))
            tenant = result.scalar_one_or_none()
            if not tenant:
                logger.warning("[%s] Tenant not found for resource %s, skipping", self.worker_id, resource_id)
                return

            resource_type = resource.type.value if hasattr(resource.type, 'value') else str(resource.type)
            logger.info("[%s] Processing %s backup for %s (%s, tenant=%s)",
                        self.worker_id, resource_type, resource.display_name, resource_id, tenant.id)

            # Flip job to RUNNING so the Protection page + Activity feed
            # can show "In Progress" while the backup is actually running.
            # Without this the job stayed QUEUED → COMPLETED/FAILED and
            # the UI never showed a running state (the server-side
            # last_backup_status read from jobs.status never hit RUNNING).
            # Denormalized resource.last_backup_status is updated too so
            # queries that read straight off the resource agree.
            job.status = JobStatus.RUNNING
            job.progress_pct = 5  # worker picked the message up
            resource.last_backup_status = "RUNNING"

            # Create snapshot
            backend_id = router.active_backend_id()
            snapshot = Snapshot(
                id=uuid.uuid4(),
                resource_id=resource.id,
                job_id=job_id,
                backend_id=uuid.UUID(str(backend_id)) if backend_id else None,
                type=job.spec.get("fullBackup", False) and "FULL" or "INCREMENTAL",
                status=SnapshotStatus.IN_PROGRESS,
                started_at=datetime.utcnow(),
                snapshot_label=job.spec.get("note", "azure-workload-backup"),
            )
            session.add(snapshot)
            await session.commit()

            # Route to appropriate handler
            try:
                if resource_type == "AZURE_VM":
                    result = await self.vm_handler.backup(resource, tenant, snapshot, message)
                elif resource_type in ("AZURE_SQL_DB", "AZURE_SQL"):
                    result = await self.sql_handler.backup(resource, tenant, snapshot, message)
                elif resource_type in ("AZURE_POSTGRESQL", "AZURE_POSTGRESQL_SINGLE", "AZURE_PG"):
                    result = await self.pg_handler.backup(resource, tenant, snapshot, message)
                else:
                    logger.warning("[%s] Unknown Azure resource type: %s for %s",
                                   self.worker_id, resource_type, resource_id)
                    result = {"success": False, "error": f"Unsupported type: {resource_type}"}

                # A cancel that came meanwhile stands: its snapshot is deleted,
                # so last_backup_at below (from where the next database export
                # reads) must not move. The lock keeps a cancel out until this
                # outcome is committed. The job first, as the cancel does: what
                # the handler changed on the snapshot is not sent before that.
                with session.no_autoflush:
                    await session.refresh(job, with_for_update=True)
                if job.status == JobStatus.CANCELLED:
                    logger.info("[%s] Azure backup job %s was cancelled; outcome dropped", self.worker_id, job_id)
                    return

                # Update snapshot. VM/SQL/PG handlers report the captured
                # blob size as `total_size_bytes`; VM also reports per-disk
                # `size_bytes`. Fall back gracefully so no backend change
                # is needed when a handler renames one but not the other.
                size_bytes = int(
                    result.get("total_size_bytes")
                    or result.get("size_bytes")
                    or 0
                )
                partial = bool(result.get("partial"))
                if result.get("success") or partial:
                    snapshot.status = SnapshotStatus.PARTIAL if partial else SnapshotStatus.COMPLETED
                    snapshot.completed_at = datetime.utcnow()
                    snapshot.item_count = (
                        result.get("disks_copied")
                        or result.get("tables_exported")
                        or 1
                    )
                    # bytes_added and bytes_total both get the captured
                    # size — the Recovery sparkline reads bytes_total and
                    # the per-day delta bars read bytes_added. Without
                    # this, both were 0 and the chart rendered flat.
                    snapshot.bytes_added = size_bytes
                    snapshot.bytes_total = size_bytes
                else:
                    snapshot.status = SnapshotStatus.FAILED

                # Update job
                job.status = (JobStatus.PARTIAL if partial else
                              JobStatus.COMPLETED if result.get("success") else JobStatus.FAILED)
                job.result = result
                job.progress_pct = 100
                job.completed_at = datetime.utcnow()

                # Update resource last backup info
                resource.last_backup_job_id = job_id
                if job.status == JobStatus.COMPLETED:
                    resource.last_backup_at = datetime.utcnow()
                resource.last_backup_status = job.status.value
                
                # Update storage_bytes from backup result
                bytes_added = result.get("size_bytes", 0) or result.get("total_size_bytes", 0) or 0
                bytes_removed = result.get("bytes_removed", 0) or 0
                net_change = bytes_added - bytes_removed
                current_storage = resource.storage_bytes or 0
                resource.storage_bytes = max(0, current_storage + net_change)
                
                logger.info("[%s] Updated storage_bytes for %s: %s -> %s bytes (added %s, removed %s)",
                            self.worker_id, resource.id, current_storage, resource.storage_bytes,
                            bytes_added, bytes_removed)

                await session.commit()
                logger.info("[%s] Backup %s for %s (%s)",
                            self.worker_id,
                            job.status.value,
                            resource.display_name, resource_id)

            except Exception as e:
                error_str = str(e).lower()
                # Only flag INACCESSIBLE on ARM error codes that prove the
                # RESOURCE ITSELF is gone. The flag is permanent (nothing
                # re-probes it), so matching transient conditions — an
                # AuthorizationFailed during SP secret rotation, or a
                # mid-pipeline blob/restore-point "not found" — silently
                # excluded healthy resources from all future backups after
                # one bad night.
                is_inaccessible = any(kw in error_str for kw in [
                    "resourcenotfound", "parentresourcenotfound",
                    "resourcegroupnotfound",
                ])

                if is_inaccessible:
                    logger.warning("[%s] Resource %s is INACCESSIBLE (deleted in Azure) — marking to skip future backups",
                                   self.worker_id, resource_id)
                    resource.status = "INACCESSIBLE"

                snapshot.status = SnapshotStatus.FAILED
                job.status = JobStatus.FAILED
                job.error_message = str(e)
                # RUNNING was committed at pickup; without this reset the
                # Protection page showed the resource "RUNNING" forever
                # after a failed backup. (last_backup_at intentionally NOT
                # set here — it is the incremental watermark and advancing
                # it on failure would skip unexported rows.)
                resource.last_backup_status = "FAILED"
                await session.commit()


async def main():
    from shared.storage.startup import startup_router, shutdown_router
    from shared import core_metrics
    from shared.graph_rate_limiter import graph_rate_limiter
    core_metrics.init()
    await graph_rate_limiter.maybe_init_redis()
    await startup_router(required=True)
    try:
        worker = AzureWorkloadWorker()
        await worker.start()
    finally:
        await shutdown_router()


if __name__ == "__main__":
    asyncio.run(main())
