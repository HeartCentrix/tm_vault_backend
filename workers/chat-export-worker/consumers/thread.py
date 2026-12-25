"""v1 full flow: resolve -> normalize -> package -> upload -> sign -> complete.

Uses Job.type (not job_type), Job.spec (not input_params),
Job.result (not output_params). JobType.EXPORT + spec["kind"]="chat_export_thread"
is the discriminator.
"""
import json
import logging
import os
import tempfile
from uuid import UUID
from datetime import datetime
import aio_pika
from sqlalchemy import select, update

from shared.database import async_session_factory
from shared.models import Job, JobStatus, Resource
from shared.azure_storage import (
    azure_storage_manager,
    upload_blob_with_retry_from_file,
)
from shared.config import settings
from shared.export_jobs import run_export
from shared.audit import emit_audit_event
from shared.m365_recovery import recovery_scope

from workers.chat_export_worker.progress import publish
from workers.chat_export_worker.scope import resolve
from workers.chat_export_worker.render.normalizer import normalize_messages
from workers.chat_export_worker.packager.thread_packager import (
    ThreadPackager, AttachmentSource, _safe_name, _hosted_archive_key,
)

log = logging.getLogger("chat-export.thread")
_ACTIVE_EXPORT_STATUSES = (JobStatus.PENDING, JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.RETRYING)


class BlobAttachmentSource(AttachmentSource):
    """Stream bytes from the shared tenant blob store.

    True streaming via `download_blob_stream` — yields ~4 MiB chunks
    from the Azure SDK so the worker's RAM footprint stays bounded
    regardless of the attachment size. Pre-fix this method buffered
    the entire blob into memory before returning, which on a 310 MB
    chat attachment would spike RAM by exactly that much. With the
    streaming path the peak is one chunk (~4 MiB) plus the ZIP
    entry's compression buffer (~16 KiB).
    """

    def __init__(self, *, read_lease=None):
        self.read_lease = read_lease

    async def unreadable(self, captured: dict):
        from shared.chat_capture_storage import suspect_content
        await suspect_content(async_session_factory, captured.get("object_id"))

    async def open(self, blob_path: str | dict):
        from shared.azure_storage import azure_storage_manager

        if isinstance(blob_path, dict):
            import base64
            import hashlib
            from shared.chat_catalogue import ChatCatalogueIntegrityError
            from shared.storage.router import router
            captured = blob_path
            if self.read_lease is not None:
                self.read_lease.assert_valid()
            if not captured.get("catalogue"):
                raise ChatCatalogueIntegrityError("unknown captured attachment descriptor")
            if captured.get("inline_b64") is not None:
                data = base64.b64decode(captured["inline_b64"], validate=True)
                if (len(data) != captured["size"] or
                        hashlib.sha256(data).hexdigest() != captured.get("sha256")):
                    raise ChatCatalogueIntegrityError("captured inline attachment checksum differs")
                async def inline():
                    yield data
                return inline(), captured.get("content_type") or "application/octet-stream", len(data)
            if not all(captured.get(key) for key in ("backend_id", "container", "blob_path", "sha256")):
                raise ChatCatalogueIntegrityError("captured attachment storage route is incomplete")
            from shared.chat_capture_storage import open_chat_blob_store
            store = open_chat_blob_store(router, captured["backend_id"], tenant_id=captured.get("tenant_id"),
                                         source_resource_id=captured.get("source_resource_id"))
            stream = store.download_stream(captured["container"], captured["blob_path"])
            if self.read_lease is not None:
                stream = self.read_lease.guard(stream)
            return (stream,
                captured.get("content_type") or "application/octet-stream", captured["size"])

        # Prefer the project's open_stream helper if it ever lands.
        # Today it doesn't exist, so we fall through to the
        # download_blob_stream path on the default shard.
        if hasattr(azure_storage_manager, "open_stream"):
            return await azure_storage_manager.open_stream(blob_path)

        shard = azure_storage_manager.get_default_shard()
        # blob_path in DB is of the form "<container>/<path>" or just "<path>".
        # backup-worker writes chat blobs under "tenant-data" by default;
        # exports / chat-blobs are alternate prefixes seen in old data.
        container = "tenant-data"
        path = blob_path
        if "/" in blob_path:
            head, tail = blob_path.split("/", 1)
            if head in {"tenant-data", "exports", "chat-blobs"}:
                container, path = head, tail

        # Probe size up-front: the packager leaves out a file whose
        # content has another length. 0: not known.
        size = 0
        try:
            props = await shard.get_blob_properties(container, path)
            # A sealed object is larger than its content, and its own seal proves the content.
            sealed = getattr(shard, "head_is_encrypted", None)
            if props and not (sealed and await sealed(container, path)):
                size = int(props.get("size") or 0)
        except Exception:
            pass

        async def _stream():
            async for chunk in shard.download_blob_stream(container, path):
                if chunk:
                    yield chunk

        return _stream(), "application/octet-stream", size


def settled_result(summary: dict, messages: int):
    """(status, outcome fields of jobs.result): PARTIAL, naming them, when attachments the backup has were left out."""
    left_out = summary.get("left_out") or []
    return (JobStatus.PARTIAL if left_out else JobStatus.COMPLETED), {
        "exported_count": messages, **({"failed_count": len(left_out), "done_with_errors": True, "failed_items": [
            {"item_id": None, "external_id": None, **x, "cause": "stored_file_damaged"} for x in left_out[:50]]} if left_out else {})}


async def _update_job(sess, job_id, **values):
    stmt = update(Job).where(Job.id == job_id)
    if values.get("status") == JobStatus.CANCELLED:
        stmt = stmt.where(Job.status == JobStatus.CANCELLING)
    result = await sess.execute(stmt.values(**values))
    await sess.commit()
    return bool(result.rowcount)


async def _check_cancelled(sess, job_id) -> bool:
    from sqlalchemy import select
    from shared.models import Job, JobStatus
    st = (await sess.execute(select(Job.status).where(Job.id == job_id))).scalar_one()
    return st in (JobStatus.CANCELLING, JobStatus.CANCELLED)


async def _settle_cancellation(sess, job_id):
    """A cancellation request may settle; another owner's terminal result may not."""
    changed = await _update_job(sess, job_id, status=JobStatus.CANCELLED, completed_at=datetime.utcnow())
    if changed:
        job = await sess.get(Job, UUID(str(job_id)), populate_existing=True)
        actor = (job.spec or {}).get("cancelled_by") or {}
        await emit_audit_event(action="CHAT_EXPORT_CANCELLED", outcome="CANCELLED",
                               actor_type="USER" if actor else "SYSTEM", **recovery_scope(job, None, actor))
    if changed or await _check_cancelled(sess, job_id):
        await publish(job_id, "cancelled", {})


async def consume_thread(message: aio_pika.IncomingMessage) -> None:
    async with message.process(requeue=False):
        body = json.loads(message.body)
        job_id = body["jobId"]
        log.info("job_started id=%s", job_id)

        async with async_session_factory() as sess:
            job = (await sess.execute(select(Job).where(Job.id == job_id))).scalar_one()
            if job.status == JobStatus.CANCELLING:
                await _settle_cancellation(sess, job_id)
                return
            if job.status not in _ACTIVE_EXPORT_STATUSES:
                # Terminal already — e.g. a broker redelivery after a crash
                # that landed between the COMPLETED commit and the ack, or a
                # job an operator/reclaim already failed. Re-running would
                # resurrect it (FAILED -> COMPLETED flip-flop) and duplicate
                # the export.
                log.info("job_skipped_terminal id=%s status=%s", job_id, job.status)
                return

            async def cancelled():
                try:
                    async with async_session_factory() as check:
                        return await _check_cancelled(check, job_id)
                except Exception:
                    log.warning("export cancellation check failed job=%s", job_id)
                    return False

            if not await run_export(_execute_export_job(sess, job_id, job.spec or {}, job), cancelled):
                await sess.rollback()
                await _settle_cancellation(sess, job_id)


async def _execute_export_job(sess, job_id, spec, job):
    from shared.chat_catalogue_gc import catalogue_read_pin
    from shared.chat_catalogue import ChatCatalogueIntegrityError
    from shared.models import SnapshotItem
    fields = recovery_scope(job, None)
    fields["details"]["restore_type"] = "CHAT_THREAD"
    try:
        claimed = await sess.execute(update(Job).where(Job.id == job_id, Job.status.in_(_ACTIVE_EXPORT_STATUSES))
                                     .values(status=JobStatus.RUNNING))
        await sess.commit()
        if not claimed.rowcount:
            await _settle_cancellation(sess, job_id)
            return
        await emit_audit_event(action="CHAT_EXPORT_RUNNING", outcome="IN_PROGRESS", actor_type="WORKER", **fields)
        await publish(job_id, "progress", {"stage": "resolving", "percent": 5})
        snapshot_ids = [UUID(str(value)) for value in spec.get("snapshotIds", [])]
        if not snapshot_ids and spec.get("itemIds"):
            snapshot_ids = list((await sess.scalars(select(SnapshotItem.snapshot_id).where(
                SnapshotItem.id.in_([UUID(str(value)) for value in spec["itemIds"]])).distinct())).all())
        if not snapshot_ids:
            raise ValueError("SCOPE_EMPTY")
        async with catalogue_read_pin(async_session_factory, snapshot_ids=snapshot_ids,
                owner_kind="export", owner_id=UUID(str(job_id))) as read_lease:
            scope = await resolve(sess, resource_id=spec["resourceId"],
                snapshot_ids=spec.get("snapshotIds") or [], thread_path=spec.get("threadPath"),
                item_ids=spec.get("itemIds") or [], chat_id=spec.get("chatId"))
            await _run_pipeline(sess, job_id, spec, scope, job, read_lease=read_lease, audit_fields=fields)
    except Exception as exc:
        log.exception("job_failed id=%s", job_id)
        await sess.rollback()
        code = str(exc) if isinstance(exc, ValueError) else (
            "capture_integrity_error" if isinstance(exc, ChatCatalogueIntegrityError) else "pipeline_error")
        failed = await sess.execute(update(Job).where(Job.id == job_id)
            .where(Job.status.in_(_ACTIVE_EXPORT_STATUSES))
            .values(status=JobStatus.FAILED, completed_at=datetime.utcnow(), result={"error": {"code": code, "message": str(exc)}}))
        await sess.commit()
        if not failed.rowcount:
            await _settle_cancellation(sess, job_id)
            return
        await emit_audit_event(action="CHAT_EXPORT_FAILED", outcome="FAILURE", actor_type="WORKER", **fields)
        from shared.job_outcome import error_body, failure_diagnostic
        await publish(job_id, "error", error_body(failure_diagnostic(code, str(exc)), {"code": code, "message": str(exc)}))


async def _run_pipeline(sess, job_id, spec, scope, job, *, read_lease=None, audit_fields=None) -> None:
    catalogue_export = bool(getattr(scope, "catalogue_snapshot_ids", ()))
    if catalogue_export and read_lease is None:
        from shared.chat_catalogue import ChatCatalogueIntegrityError
        raise ChatCatalogueIntegrityError("catalogue thread export has no durable read lease")
    artifact_route = {}
    await publish(
        job_id, "progress",
        {"stage": "rendering", "percent": 20,
         "messagesTotal": len(scope.messages)},
    )

    # Inline image src rewriter: the path stored here is the path the
    # rendered HTML's <img src=...> will use. It MUST match the path
    # the packager writes the file at, OTHERWISE every inline image
    # in the export is a broken image link.
    #
    # Two layout-dependent shapes (mirrors packager._add paths exactly):
    #   single_thread (HTML at zip root, /{tsafe}.html):
    #     <img src="./{tsafe}-attachments/inline/{archive_key}{ext}">
    #   per_message (HTML at /per-message/{tsafe}/{ext_id}/{ext_id}.html):
    #     <img src="./attachments/inline/{archive_key}{ext}">
    #
    # tsafe MUST be _safe_name(thread_name) — the same sanitiser the
    # packager applies. Pre-fix code used `thread_path.split('/')[-1]`
    # raw, which left colons / slashes / spaces unsanitised in the
    # src URL while the packager wrote to the sanitised path on disk.
    # Teams chats like "Group: A, B, C" hit this every time.
    thread_name = scope.thread_path.rsplit("/", 1)[-1]
    tsafe = _safe_name(thread_name)
    hosted_by_msg: dict = {}
    for mid, hs in scope.hosted_map.items():
        for h in hs:
            archive_key = _hosted_archive_key(mid, h, thread_path=scope.thread_path)
            if scope.layout == "single_thread":
                local_path = f"./{tsafe}-attachments/inline/{archive_key}{h.get('ext', '.bin')}"
            else:
                # per_message: HTML lives in
                # per-message/{tsafe}/{ext_id}/, attachments dir
                # is one level deeper. Relative-from-HTML.
                local_path = f"./attachments/inline/{archive_key}{h.get('ext', '.bin')}"
            hosted_by_msg.setdefault(mid, []).append({
                "hc_id": h["hc_id"],
                "local_path": local_path,
            })

    render_messages = normalize_messages(
        scope.messages,
        attachments_by_msg={},
        hosted_by_msg=hosted_by_msg,
        layout=scope.layout,
    )

    resource = (await sess.execute(
        select(Resource).where(Resource.id == spec["resourceId"])
    )).scalar_one()
    pkg_ctx = {
        "job_id": str(job_id),
        "user_email": spec.get("userEmail", ""),
        "tenant_name": str(resource.tenant_id),
        "resource_name": resource.display_name,
        "scope": f"{scope.layout} - {scope.thread_path}",
        "snapshot_at": job.created_at,
    }

    if await _check_cancelled(sess, job_id):
        await _settle_cancellation(sess, job_id)
        return

    tmp_fd, tmp_path = tempfile.mkstemp(prefix=f"chat-export-{job_id}-", suffix=".zip")
    os.close(tmp_fd)
    try:
        with open(tmp_path, "wb") as buf:
            pkg = ThreadPackager(
                layout=scope.layout,
                thread_name=scope.thread_path.rsplit("/", 1)[-1],
                thread_path=scope.thread_path,
                format=spec["exportFormat"],
                attachment_source=BlobAttachmentSource(read_lease=read_lease),
            )
            summary = await pkg.write(
                render_messages,
                attachment_map=scope.attachment_map,
                hosted_map=scope.hosted_map,
                out=buf,
                context=pkg_ctx,
            )

        if read_lease is not None:
            read_lease.assert_valid()
        await publish(job_id, "progress", {"stage": "uploading", "percent": 85})
        if await _check_cancelled(sess, job_id):
            await _settle_cancellation(sess, job_id)
            return

        account = settings.AZURE_STORAGE_ACCOUNT_NAME
        container = "exports"
        blob_path = f"{job_id}/export.zip"
        shard = azure_storage_manager.get_default_shard()
        if catalogue_export:
            from shared.chat_capture_storage import upload_catalogue_export_artifact
            # Raw backend keys retain the exports prefix used by lifecycle cleanup.
            blob_path = f"exports/{blob_path}"
            zip_size = os.stat(tmp_path).st_size
            up_result = await upload_catalogue_export_artifact(session_factory=async_session_factory,
                job_id=job_id, shard=shard, container=container, path=blob_path,
                filename=tmp_path, size=zip_size, metadata={"job_id": str(job_id)})
            artifact_route = {"chat_catalogue_format": 1, "backend_id": up_result.get("backend_id"),
                "size_bytes": zip_size, "encryption_key_id": up_result.get("encryption_key_id")}
        else:
            up_result = await upload_blob_with_retry_from_file(
                container, blob_path, tmp_path,
                shard=shard, max_retries=3,
            )
        if not up_result.get("success"):
            raise RuntimeError(f"blob upload failed: {up_result.get('error')}")
    finally:
        if os.path.exists(tmp_path):
            try:
                os.unlink(tmp_path)
            except OSError:
                pass

    # Build the browser-facing download URL through api-gateway →
    # job-service `/api/v1/jobs/export/{job_id}/download`. The endpoint
    # already exists for restore-worker exports; it server-side fetches
    # the blob from internal storage (SeaweedFS / Azure) and streams to
    # the browser with the right Content-Disposition + audit logging.
    #
    # We deliberately drop the raw presigned URL approach:
    #   - SeaweedFS isn't publicly reachable on Railway (the prior
    #     `http://seaweedfs.railway.internal:8333/...` URL the browser
    #     received was unopenable);
    #   - A presigned URL leaks the bytes to anyone who has it — bad
    #     for a backup product carrying customer chat history;
    #   - Going through api-gateway puts the download behind the same
    #     auth + tenant scoping + audit-log path every other download
    #     uses, which is what the existing endpoint at
    #     services/job-service/main.py:2039 already implements.
    #
    # `result.blob_path` + `result.container` mirror the field names the
    # job-service endpoint reads (services/job-service/main.py:2089).
    # Without them the endpoint 404s on the chat-export schema.
    _api_base = (
        os.environ.get("API_GATEWAY_PUBLIC_URL")
        or (
            "https://" + os.environ["RAILWAY_SERVICE_API_GATEWAY_URL"]
            if os.environ.get("RAILWAY_SERVICE_API_GATEWAY_URL")
            else None
        )
        or getattr(settings, "API_GATEWAY_PUBLIC_URL", None)
        or ""
    ).rstrip("/")
    download_url = (
        f"{_api_base}/api/v1/jobs/export/{job_id}/download"
        if _api_base else f"/api/v1/jobs/export/{job_id}/download"
    )

    # Fence the final write against a cancel that landed between the
    # post-upload check and here — an unconditional update would silently
    # overwrite a cancellation or another owner's terminal result.
    if read_lease is not None:
        read_lease.assert_valid()
    status, outcome = settled_result(summary, len(render_messages))
    upd = await sess.execute(
        update(Job)
        .where(Job.id == job_id)
        .where(Job.status.in_(_ACTIVE_EXPORT_STATUSES))
        .values(
            status=status,
            completed_at=datetime.utcnow(),
            result={
                "export_zip_blob_path": f"{account}/{container}/{blob_path}",
                "blob_path": blob_path,
                "container": container,
                "signed_url": download_url,
                "total_msgs": len(render_messages),
                "total_bytes": summary["total_bytes"],
                "sha256": summary["sha256"],
                "unavailable_attachment_count": summary.get("unavailable_attachment_count", 0),
                **outcome,
                **artifact_route,
            },
        )
    )
    await sess.commit()
    if (upd.rowcount or 0) == 0:
        await _settle_cancellation(sess, job_id)
        return
    if audit_fields:
        details = {**audit_fields["details"], "exported_count": len(render_messages),
                   "unavailable_attachment_count": summary.get("unavailable_attachment_count", 0)}
        await emit_audit_event(action="CHAT_EXPORT_COMPLETED", outcome="PARTIAL" if status == JobStatus.PARTIAL else "SUCCESS", actor_type="WORKER",
                               **{**audit_fields, "details": details})
    try:
        await publish(
            job_id, "complete",
            {"url": download_url,
             "sizeBytes": artifact_route.get("size_bytes", summary["total_bytes"]),
             "sha256": summary["sha256"],
             "unavailableAttachmentCount": summary.get("unavailable_attachment_count", 0)},
        )
    except Exception:
        # The job IS completed and the row already says so. Letting a Redis
        # blip propagate from here used to flip the committed COMPLETED row
        # back to FAILED, erasing blob_path/container and orphaning the
        # uploaded ZIP. SSE clients miss one event; polling still sees
        # COMPLETED.
        log.warning("completion publish failed id=%s (job remains COMPLETED)",
                    job_id, exc_info=True)
    log.info("job_completed id=%s bytes=%d", job_id, summary["total_bytes"])
