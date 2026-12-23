"""/api/v1/exports/chat/* endpoints — trigger, estimate, SSE, cancel, delete.

Router is included from main.py. All paths route to the chat-export-worker
via `q.export.chat.thread`; progress streams come back through Redis Pub/Sub.

Auth model (matches shared.security.get_current_user_from_token): user is a
dict with keys {id, email, roles, org_id, tenant_ids}. The rules themselves
live in `export_authz` because the endpoints that serve the finished ZIP
(`main.py`) must enforce exactly the same ones — see that module's docstring
for the model and for the SQL that grants an operator role. Authorization is
enforced in this service, not delegated to the gateway: api-gateway proxies
these routes without validating any token.

Status values:
- New jobs start as PENDING (distinct from worker-owned QUEUED so the
  idempotency check can see both states).
- cancel() sets CANCELLING — worker flips to CANCELLED on its next poll.
- force_delete() sets CANCELLED + result.force_deleted=true so cleanup
  cron reclaims the blob.
"""
import json
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Header, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field
from redis.asyncio import Redis
from sqlalchemy import func, select, update, tuple_
from sqlalchemy.orm import aliased

from shared.config import settings
from shared.database import AsyncSession, get_db
from shared.message_bus import message_bus
from shared.export_jobs import export_dispatch
from shared.m365_recovery import recovery_scope
from shared.audit import emit_audit_event
from shared.models import (
    Job,
    JobStatus,
    JobType,
    Resource,
    Snapshot,
    SnapshotItem,
    SnapshotChatInventory,
    Tenant,
)
from shared.security import get_current_user_from_token
from shared.snapshot_reuse import chat_rows, resolve_snapshot_ids
from shared.chat_presentation import (ChatSelectionError, chat_message_statement,
    captured_chat_path, message_chat_id, child_chat_id)

from export_authz import (
    AUTHORIZED_SCOPE_KEY,
    CHAT_EXPORT_KIND,
    authorize_export_scope as _authorize_scope,
    authorize_restore_destinations as _authorize_destinations,
    authorized_scope_stamp as _authorized_scope_stamp,
    ensure_job_access as _ensure_job_access,
    ensure_resource_access as _ensure_ownership,
    is_admin as _is_admin,
)

router = APIRouter(prefix="/api/v1/exports/chat", tags=["Chat Export"])

Q = "q.export.chat.thread"
CHAT_MSG_TYPES = ("TEAMS_CHAT_MESSAGE", "TEAMS_MESSAGE", "TEAMS_MESSAGE_REPLY")
KIND = CHAT_EXPORT_KIND


class ChatExportRequest(BaseModel):
    resourceId: str
    snapshotIds: list[str]
    threadPath: str | None = None
    chatId: str | None = None
    itemIds: list[str] = Field(default_factory=list)
    exportFormat: str
    includeAttachments: bool = True
    force: bool = False


async def _catalogue_estimate(sess, *, resource_ids, snapshot_ids, thread_path, item_ids, catalogue_ids, chat_id=None):
    # Overlay snapshots: inherited chats' rows are the base's, read labelled with the requested id.
    SI, in_scope = await chat_rows(sess, snapshot_ids) if snapshot_ids else (SnapshotItem, None)
    stmt = select(SI).join(Snapshot, Snapshot.id == SI.snapshot_id).where(
        Snapshot.resource_id.in_(resource_ids), SI.item_type.in_(CHAT_MSG_TYPES)).execution_options(populate_existing=True)
    if in_scope is not None:
        stmt = stmt.where(in_scope)
    if chat_id:
        try:
            stmt = await chat_message_statement(sess, snapshot_ids=snapshot_ids, chat_id=chat_id,
                thread_path=thread_path, resource_ids=resource_ids)
        except ChatSelectionError as exc:
            raise HTTPException(400, detail={"error": str(exc)}) from exc
    else:
        stmt = stmt.where(SI.folder_path == thread_path) if thread_path else stmt.where(SI.id.in_(item_ids))
    messages = list((await sess.scalars(stmt)).all())
    if not messages:
        raise HTTPException(400, detail={"error": "SCOPE_EMPTY"})
    if any(m.snapshot_id not in catalogue_ids or m.chat_version_id is None for m in messages):
        raise HTTPException(400, detail={"error": "AMBIGUOUS_CAPTURE_VERSIONS"})
    paths = {m.folder_path for m in messages}
    if (len(paths) > 1 and not chat_id) or len({(m.extra_data or {}).get("chat_id") for m in messages}) > 1:
        raise HTTPException(400, detail={"error": "MULTI_THREAD_NOT_SUPPORTED_YET"})
    selected_chats = {(m.extra_data or {}).get("chat_id") for m in messages}
    wanted = {(m.snapshot_id, (m.extra_data or {}).get("chat_id")) for m in messages}
    associations = (await sess.execute(select(SnapshotChatInventory.snapshot_id,
        SnapshotChatInventory.chat_id, SnapshotChatInventory.inventory_id)
        .where(SnapshotChatInventory.snapshot_id.in_({m.snapshot_id for m in messages}),
            SnapshotChatInventory.chat_id.in_(selected_chats)))).all()
    if None in selected_chats or {(sid, cid) for sid, cid, _ in associations} != wanted:
        raise HTTPException(409, detail={"error": "CAPTURE_INTEGRITY_GAP"})
    inventories = {}
    for _, chat_id, inventory_id in associations:
        inventories.setdefault(chat_id, set()).add(inventory_id)
    if any(len(ids) > 1 for ids in inventories.values()):
        raise HTTPException(400, detail={"error": "AMBIGUOUS_CAPTURE_VERSIONS"})
    versions = {m.chat_version_id: m.content_size or 0 for m in messages}
    pairs = list({(m.snapshot_id, m.external_id) for m in messages})
    children = {}
    for start in range(0, len(pairs), 500):
        rows = (await sess.execute(select(SI.chat_version_id, SI.content_size).where(
            SI.item_type.in_(["CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"]),
            tuple_(SI.snapshot_id, SI.parent_external_id).in_(pairs[start:start + 500])))).all()
        for version_id, size in rows:
            if version_id is None:
                raise HTTPException(409, detail={"error": "CAPTURE_INTEGRITY_GAP"})
            children[version_id] = size or 0
    return len(versions), sum(versions.values()) + sum(children.values()), (
        "single_thread" if (thread_path or chat_id) else "per_message"), (
            await captured_chat_path(sess, snapshot_ids[0], chat_id) if chat_id else next(iter(paths)))


async def _resolve_counts(
    sess: AsyncSession,
    *,
    resource_id: str,
    snapshot_ids: list[str],
    thread_path: str | None,
    item_ids: list[str],
    chat_id: str | None = None,
):
    import logging as _lg
    _dbg = _lg.getLogger("chat-export.scope")
    _dbg.warning("resolve thread_path=%r item_ids=%r resource_id=%s snapshots=%s",
                 thread_path, item_ids, resource_id, snapshot_ids)
    if (thread_path or chat_id) and item_ids:
        raise HTTPException(400, detail={"error": "INVALID_SELECTION"})
    if not thread_path and not chat_id and not item_ids:
        raise HTTPException(400, detail={"error": "SCOPE_EMPTY"})

    resource_uuid = uuid.UUID(resource_id)
    snapshot_uuids = [uuid.UUID(s) for s in snapshot_ids] if snapshot_ids else []
    item_uuids = [uuid.UUID(i) for i in item_ids] if item_ids else []

    # Frontend may send the parent ENTRA_USER id or the child USER_CHATS id
    # interchangeably — expand to both so the snapshot JOIN matches either.
    child_q = select(Resource.id).where(Resource.parent_resource_id == resource_uuid)
    child_ids = [r[0] for r in (await sess.execute(child_q))]
    resource_uuids = [resource_uuid, *child_ids]

    Sn = aliased(Snapshot)
    SI, in_scope = await chat_rows(sess, snapshot_uuids) if snapshot_uuids else (SnapshotItem, None)
    base = (
        select(func.count(), func.coalesce(func.sum(SI.content_size), 0))
        .select_from(SI)
        .join(Sn, Sn.id == SI.snapshot_id)
        .where(Sn.resource_id.in_(resource_uuids))
    )
    identity_stmt = None
    if chat_id:
        try:
            identity_stmt = await chat_message_statement(sess, snapshot_ids=snapshot_uuids,
                chat_id=chat_id, thread_path=thread_path, resource_ids=resource_uuids)
            effective = await captured_chat_path(sess, snapshot_uuids[0], chat_id)
        except ChatSelectionError as exc:
            raise HTTPException(400, detail={"error": str(exc)}) from exc
        q = base.where(SI.id.in_(select(identity_stmt.subquery().c.id)))
        layout = "single_thread"
    elif thread_path:
        if not snapshot_uuids:
            raise HTTPException(400, detail={"error": "SCOPE_EMPTY"})
        q = (
            base.where(in_scope)
            .where(SI.item_type.in_(CHAT_MSG_TYPES))
            .where(SI.folder_path == thread_path)
        )
        layout = "single_thread"
        effective = thread_path
    else:
        # Multi-item case. Reject when items straddle multiple thread folders —
        # cross-thread merge isn't implemented yet (single-thread for v1).
        paths_q = (
            select(SI.folder_path)
            .join(Sn, Sn.id == SI.snapshot_id)
            .where(Sn.resource_id.in_(resource_uuids))
            .where(SI.id.in_(item_uuids))
            .distinct()
        )
        paths = [r[0] for r in (await sess.execute(paths_q))]
        if not paths:
            raise HTTPException(400, detail={"error": "SCOPE_EMPTY"})
        q = base.where(SI.id.in_(item_uuids))
        effective = paths[0]
        layout = "per_message"

    count, bytes_ = (await sess.execute(q)).one()

    # Attachment bytes — linked by parent_external_id to the matched messages.
    # This number is user-facing AND enforcing: it drives softCapExceeded /
    # hardCapExceeded and the gate in trigger() that refuses the export. It
    # must therefore agree with what workers/chat-export-worker/scope.py
    # actually writes into the ZIP, or a phantom overcount blocks an export
    # that would have been comfortably under cap. Mirror that function:
    # message ids from the SAME snapshot scope, child rows tenant-scoped
    # (with the snapshot -> resource fallback for the NULL tenant_id every
    # CHAT_HOSTED_CONTENT row carries), NOT snapshot-scoped (shared-chat
    # attachments live in the first drainer's snapshot), then de-duplicated
    # per logical child so carry-forward copies count once.
    criteria = [Sn.resource_id.in_(resource_uuids)]
    if identity_stmt is not None:
        criteria.append(SI.id.in_(select(identity_stmt.subquery().c.id)))
    elif thread_path:
        criteria += [in_scope, SI.folder_path == thread_path, SI.item_type.in_(CHAT_MSG_TYPES)]
    else:
        criteria.append(SI.id.in_(item_uuids))
    ext_ids_q = select(SnapshotItem.external_id, SnapshotItem.tenant_id, message_chat_id().label("chat_id"))
    # An overlay alias only selects: its columns are untyped, so read the same physical rows' typed ones.
    ext_ids_q = (ext_ids_q.join(Sn, Sn.id == SnapshotItem.snapshot_id).where(*criteria) if SI is SnapshotItem
        else ext_ids_q.where(SnapshotItem.id.in_(select(SI.id).join(Sn, Sn.id == SI.snapshot_id).where(*criteria))))
    msg_rows = (await sess.execute(ext_ids_q)).all()
    ext_ids = [r[0] for r in msg_rows]
    msg_tenant_ids = {r[1] for r in msg_rows if r[1] is not None}
    selected_chats = {r[2] for r in msg_rows}
    if None in selected_chats:
        raise HTTPException(409, detail={"error": "CHAT_IDENTITY_UNAVAILABLE"})
    if len(selected_chats) > 1:
        raise HTTPException(400, detail={"error": "AMBIGUOUS_CHAT_PATH" if thread_path else "MULTI_THREAD_NOT_SUPPORTED_YET"})

    selected_ids = snapshot_uuids
    if not selected_ids and item_uuids:
        selected_ids = list((await sess.scalars(select(SnapshotItem.snapshot_id).where(
            SnapshotItem.id.in_(item_uuids)).distinct())).all())
    formats = (await sess.execute(select(Snapshot.id, Snapshot.extra_data).where(Snapshot.id.in_(selected_ids)))).all()
    catalogue_ids = {sid for sid, metadata in formats
        if isinstance(metadata, dict) and metadata.get("chat_inventory_format") == 1}
    if catalogue_ids:
        return await _catalogue_estimate(sess, resource_ids=resource_uuids, snapshot_ids=snapshot_uuids,
            thread_path=thread_path, item_ids=item_uuids, catalogue_ids=catalogue_ids, chat_id=chat_id)

    att_size = 0
    if ext_ids:
        att_q = (
            select(
                SnapshotItem.parent_external_id,
                SnapshotItem.external_id,
                SnapshotItem.content_size,
                SnapshotItem.tenant_id,
                SnapshotItem.snapshot_id,
                SnapshotItem.blob_path,
                child_chat_id().label("chat_id"),
            )
            .where(SnapshotItem.item_type.in_(["CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"]))
            .where(SnapshotItem.parent_external_id.in_(ext_ids))
            .order_by(SnapshotItem.created_at.desc())
        )
        child_rows = (await sess.execute(att_q)).all()
        fallback_tenant: dict = {}
        null_snap_ids = {
            r[4] for r in child_rows if r[3] is None and r[4] is not None
        }
        if null_snap_ids and msg_tenant_ids:
            fallback_tenant = {
                sid: tid
                for sid, tid in (await sess.execute(
                    select(Snapshot.id, Resource.tenant_id)
                    .join(Resource, Resource.id == Snapshot.resource_id)
                    .where(Snapshot.id.in_(list(null_snap_ids)))
                )).all()
            }
        best: dict = {}
        for parent_ext, child_ext, size, tid, snap_id, blob, owner_chat in child_rows:
            if msg_tenant_ids:
                owner = tid if tid is not None else fallback_tenant.get(snap_id)
                if owner is None or owner not in msg_tenant_ids:
                    continue
            if not owner_chat:
                raise HTTPException(409, detail={"error": "CHAT_CHILD_IDENTITY_UNAVAILABLE"})
            if owner_chat not in selected_chats:
                continue
            key = (parent_ext, child_ext)
            cur = best.get(key)
            # Same preference as the worker's `_one_per_child`: newest copy
            # (ORDER BY created_at DESC) unless it has no blob.
            if cur is None or (not cur[1] and blob):
                best[key] = (size or 0, blob)
        att_size = sum(size for size, _blob in best.values())

    return int(count or 0), int(bytes_ or 0) + int(att_size or 0), layout, effective


@router.post("/estimate")
async def estimate(
    req: ChatExportRequest,
    user: dict = Depends(get_current_user_from_token),
    sess: AsyncSession = Depends(get_db),
):
    await _ensure_ownership(sess, user, req.resourceId)
    # The ids are authorized too, not just the resource: the counts below
    # describe whatever those ids point at.
    await _authorize_scope(sess, user, snapshot_ids=req.snapshotIds, item_ids=req.itemIds)
    count, est_bytes, layout, _ = await _resolve_counts(
        sess,
        resource_id=req.resourceId,
        snapshot_ids=[str(i) for i in await resolve_snapshot_ids(sess, req.snapshotIds or [])],
        thread_path=req.threadPath,
        item_ids=req.itemIds,
        chat_id=req.chatId,
    )
    return {
        "messages": count,
        "attachmentBytes": int(est_bytes),
        "estimatedZipBytes": int(est_bytes * 1.03),
        "layoutMode": layout,
        "softCapExceeded": est_bytes > settings.chat_export_size_soft_cap_bytes,
        "hardCapExceeded": est_bytes > settings.chat_export_size_hard_cap_bytes,
    }


@router.post("", status_code=202)
async def trigger(
    req: ChatExportRequest,
    request: Request,
    user: dict = Depends(get_current_user_from_token),
    sess: AsyncSession = Depends(get_db),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    res = await _ensure_ownership(sess, user, req.resourceId)
    # Authorize the requested ids as well as the resource: a caller may pass
    # their own resourceId alongside someone else's snapshot/item ids, and the
    # worker exports what the spec's ids point at.
    scope_targets = await _authorize_scope(
        sess, user, snapshot_ids=req.snapshotIds, item_ids=req.itemIds
    )
    # No-op today — `ChatExportRequest` carries no destination field and the
    # chat-export worker only writes a ZIP to blob storage. Called anyway so
    # this door obeys the same rule as the other two: if a destination field is
    # ever added to the request model, it gets authorized (or fails closed)
    # instead of being silently trusted.
    await _authorize_destinations(sess, user, req.model_dump())
    # Stamp the tenant we actually authorized against. `tenant_ids[0]` is not
    # necessarily the resource's tenant once a caller is entitled to more than
    # one, and a mismatch would file the job under the wrong tenant's
    # idempotency/concurrency budget and hide it from its own owner.
    user_tenant = res.tenant_id

    # Feature flag gate — three-state logic so a fresh tenant doesn't
    # default-deny and trip 503 FEATURE_NOT_ENABLED on the first click.
    #
    #   tenant.limits.chat_export_enabled == True   → allow
    #   tenant.limits.chat_export_enabled == False  → deny (explicit opt-out honoured)
    #   tenant.limits.chat_export_enabled missing   → fall back to
    #       settings.CHAT_EXPORT_DEFAULT_ENABLED (True on-prem,
    #       operators running a SaaS canary can flip to False to
    #       restore the old "explicit opt-in per tenant" behaviour).
    tenant = (await sess.execute(select(Tenant).where(Tenant.id == res.tenant_id))).scalar_one_or_none()
    limits = (tenant.extra_data or {}).get("limits", {}) if tenant and hasattr(tenant, "extra_data") else {}
    flag = limits.get("chat_export_enabled")
    if flag is None:
        flag = settings.CHAT_EXPORT_DEFAULT_ENABLED
    if not flag:
        raise HTTPException(503, detail={"error": "FEATURE_NOT_ENABLED",
                                         "hint": "Chat export is in rollout; contact support to enable."})

    # Idempotency: if the same tenant sends the same Idempotency-Key, return
    # the prior job rather than queuing a duplicate export.
    if idempotency_key:
        dup_q = (
            select(Job)
            .where(Job.tenant_id == user_tenant)
            .where(Job.spec.op("->>")("idempotency_key") == idempotency_key)
            .order_by(Job.created_at.desc())
            .limit(1)
        )
        dup = (await sess.execute(dup_q)).scalar_one_or_none()
        if dup:
            status_val = dup.status.value if hasattr(dup.status, "value") else str(dup.status)
            return JSONResponse(
                {
                    "jobId": str(dup.id),
                    "status": status_val,
                    "estimatedMessages": (dup.spec or {}).get("estimatedMessages", 0),
                    "estimatedBytes": (dup.spec or {}).get("estimatedBytes", 0),
                    "softCapWarning": False,
                    "hardCapExceeded": False,
                },
                status_code=202,
            )

    count, est_bytes, layout, _ = await _resolve_counts(
        sess,
        resource_id=req.resourceId,
        snapshot_ids=[str(i) for i in await resolve_snapshot_ids(sess, req.snapshotIds or [])],
        thread_path=req.threadPath,
        item_ids=req.itemIds,
        chat_id=req.chatId,
    )

    # Size caps — hard is hard 409; soft returns 409 unless force=true.
    hard_cap = settings.chat_export_size_hard_cap_bytes
    soft_cap = settings.chat_export_size_soft_cap_bytes
    if est_bytes > hard_cap:
        raise HTTPException(
            409,
            detail={"error": "SIZE_HARD_CAP_EXCEEDED", "bytes": int(est_bytes)},
        )
    if est_bytes > soft_cap and not req.force:
        raise HTTPException(
            409,
            detail={
                "error": "SIZE_SOFT_CAP_EXCEEDED",
                "bytes": int(est_bytes),
                "hint": "retry with force=true to override",
            },
        )

    # Per-tenant concurrency cap.
    running_q = (
        select(func.count())
        .select_from(Job)
        .where(Job.tenant_id == user_tenant)
        .where(Job.type == JobType.EXPORT)
        .where(Job.spec.op("->>")("kind") == KIND)
        .where(Job.status.in_([JobStatus.QUEUED, JobStatus.PENDING, JobStatus.RUNNING]))
    )
    running = (await sess.execute(running_q)).scalar_one() or 0
    cap = limits.get("chat_export_concurrent") or settings.chat_export_tenant_concurrent_min
    if running >= cap:
        return JSONResponse(
            {"error": "RATE_LIMITED", "retry_after_seconds": 60},
            status_code=429,
            headers={"Retry-After": "60"},
        )

    spec = {
        **req.model_dump(),
        "kind": KIND,
        "restore_type": "CHAT_THREAD",
        "idempotency_key": idempotency_key,
        "userEmail": user.get("email", ""),
        "userId": user.get("id", ""),
        "estimatedMessages": count,
        "estimatedBytes": int(est_bytes),
        "layoutMode": layout,
        "triggered_by": "MANUAL",
    }
    # Same stamp the generic export/restore triggers write: the SSE + JSON
    # status route for a chat export is polled for the life of the job, and
    # without this every tick re-walked snapshot_items (see
    # export_authz.AUTHORIZED_SCOPE_KEY).
    spec[AUTHORIZED_SCOPE_KEY] = _authorized_scope_stamp(
        spec,
        # `res.id` is what lands in Job.resource_id below — use the row, not the
        # caller's spelling of it, so the fingerprint matches at serve time.
        resource_id=res.id,
        resource_ids=[res.id, *scope_targets.keys()],
    )
    job = Job(
        id=uuid.uuid4(),
        tenant_id=user_tenant,
        type=JobType.EXPORT,
        resource_id=uuid.UUID(req.resourceId),
        status=JobStatus.PENDING,
        spec=spec,
    )
    sess.add(job)
    await sess.commit()

    async with export_dispatch(sess, job, res, message_bus):
        await message_bus.publish(Q, {"jobId": str(job.id), "tenantId": str(user_tenant)})

    return {
        "jobId": str(job.id),
        "status": job.status.value,
        "estimatedMessages": count,
        "estimatedBytes": int(est_bytes),
        "softCapWarning": est_bytes > soft_cap,
        "hardCapExceeded": False,
    }


def _job_snapshot(job: Job) -> dict:
    from shared.export_jobs import export_availability
    status_val = job.status.value if hasattr(job.status, "value") else str(job.status)
    out = {
        "jobId": str(job.id),
        "status": status_val,
        "createdAt": job.created_at.isoformat() if job.created_at else None,
        "updatedAt": job.updated_at.isoformat() if job.updated_at else None,
    }
    if job.status in (JobStatus.COMPLETED, JobStatus.PARTIAL) and job.result:
        op = job.result or {}
        out["download"] = {
            "url": op.get("signed_url"),
            "sizeBytes": op.get("size_bytes", op.get("total_bytes")),
            "sha256": op.get("sha256"),
            "filename": f"teams-chat-{str(job.id)[:8]}.zip",
            "supportsRange": True,
            "unavailableAttachmentCount": op.get("unavailable_attachment_count", 0),
        }
        out["summary"] = {
            "messages": op.get("total_msgs"),
            "format": (job.spec or {}).get("exportFormat"),
            "layoutMode": (job.spec or {}).get("layoutMode"),
        }
    out.update(export_availability(job))
    if out.get("exportExpired"):
        out.pop("download", None)
    if job.status == JobStatus.FAILED:
        from shared.job_outcome import error_body, failure_outcome
        out["error"] = error_body(failure_outcome(job)["diagnostic"], (job.result or {}).get("error"))
    return out


@router.get("/{job_id}")
async def status_or_sse(
    job_id: str,
    request: Request,
    access_token: str | None = None,
    sess: AsyncSession = Depends(get_db),
):
    # EventSource can't set custom headers, so the frontend passes the JWT
    # via `?access_token=<jwt>` on the SSE URL. Support either transport.
    from shared.security import _get_user_from_token
    auth = request.headers.get("Authorization") or request.headers.get("authorization") or ""
    token = None
    if auth.lower().startswith("bearer "):
        token = auth.split(" ", 1)[1].strip()
    elif access_token:
        token = access_token
    if not token:
        raise HTTPException(401, detail={"error": "AUTH_REQUIRED"})
    user = _get_user_from_token(token)

    try:
        jid = uuid.UUID(job_id)
    except (ValueError, TypeError):
        raise HTTPException(400, detail={"error": "INVALID_JOB_ID"})
    job = (await sess.execute(select(Job).where(Job.id == jid))).scalar_one_or_none()
    if not job:
        raise HTTPException(404, detail={"error": "JOB_NOT_FOUND"})
    await _ensure_job_access(sess, user, job)

    # Accept header switches JSON snapshot vs SSE stream. Frontend polling
    # uses JSON; the live progress bar subscribes over SSE.
    if "text/event-stream" not in (request.headers.get("Accept") or ""):
        return _job_snapshot(job)

    if _job_snapshot(job).get("exportExpired"):
        # An old completion event may no longer exist in Redis.
        return StreamingResponse(iter(['event: error\ndata: {"code":"EXPORT_EXPIRED"}\n\n']),
                                 media_type="text/event-stream", headers={"Cache-Control": "no-store"})

    if job.status == JobStatus.FAILED:
        data = json.dumps(_job_snapshot(job)["error"])
        return StreamingResponse(iter([f"event: error\ndata: {data}\n\n"]),
                                 media_type="text/event-stream", headers={"Cache-Control": "no-store"})

    def frame(data):
        # Older workers and cached events may still include exception text.
        from shared.job_outcome import error_body, failure_diagnostic
        try:
            body = json.loads(data)
        except (ValueError, TypeError):
            return "progress", "{}"
        if not isinstance(body, dict):
            return "progress", "{}"
        event = body.get("event", "progress")
        if event == "error":
            body = error_body(failure_diagnostic(body.get("code"), body.get("message")), body)
        return event, json.dumps(body)

    async def event_stream():
        r = Redis.from_url(settings.REDIS_URL_FULL)
        ps = r.pubsub()
        channel = f"chat_export:progress:{job_id}"
        await ps.subscribe(channel)
        # Replay the most-recent progress snapshot so clients reconnecting
        # mid-export see current state instead of silence until the next tick.
        try:
            last = await r.get(f"chat_export:last:{job_id}")
            if last:
                evt, data = frame(last)
                yield f"event: {evt}\ndata: {data}\n\n"
                if evt in ("complete", "error", "cancelled"):
                    return
            async for msg in ps.listen():
                if msg["type"] != "message":
                    continue
                evt, data = frame(msg["data"])
                yield f"event: {evt}\ndata: {data}\n\n"
                if evt in ("complete", "error", "cancelled"):
                    break
        finally:
            try:
                await ps.unsubscribe(channel)
            except Exception:
                pass
            try:
                await ps.close()
            except Exception:
                pass
            try:
                await r.close()
            except Exception:
                pass

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


async def _job_by_id(sess: AsyncSession, job_id: str) -> Job:
    try:
        jid = uuid.UUID(job_id)
    except (ValueError, TypeError):
        raise HTTPException(400, detail={"error": "INVALID_JOB_ID"})
    job = (await sess.execute(select(Job).where(Job.id == jid))).scalar_one_or_none()
    if not job:
        raise HTTPException(404, detail={"error": "JOB_NOT_FOUND"})
    return job


def _chat_export_scope(job: Job):
    """Guard both writes against stale reads. A backup cannot settle chat export cancellation."""
    if job.type != JobType.EXPORT or (job.spec or {}).get("kind") != KIND:
        raise HTTPException(409, detail={"error": "NOT_A_CHAT_EXPORT"})
    return (Job.id == job.id, Job.tenant_id == job.tenant_id,
            Job.type == JobType.EXPORT, Job.spec.op("->>")("kind") == KIND)


_CONFLICT = {409: {"description": "The job changed or is outside the chat export scope."}}


@router.post("/{job_id}/cancel", status_code=202, responses=_CONFLICT)
async def cancel(
    job_id: str,
    user: dict = Depends(get_current_user_from_token),
    sess: AsyncSession = Depends(get_db),
):
    job = await _job_by_id(sess, job_id)
    await _ensure_job_access(sess, user, job)
    scope = _chat_export_scope(job)
    terminal = (JobStatus.COMPLETED, JobStatus.PARTIAL, JobStatus.FAILED, JobStatus.CANCELLED)
    if job.status in (*terminal, JobStatus.CANCELLING):
        return {"status": job.status.value}
    # The worker can finish between authorization and this update.
    changed = await sess.execute(
        update(Job)
        .where(*scope, Job.status.notin_((*terminal, JobStatus.CANCELLING)))
        .values(status=JobStatus.CANCELLING, updated_at=datetime.now(timezone.utc).replace(tzinfo=None),
                spec={**job.spec, "cancelled_by": {"id": str(user.get("id") or ""), "email": user.get("email")}})
        .execution_options(synchronize_session=False)
    )
    if changed.rowcount == 0:
        current = await sess.scalar(select(Job.status).where(*scope))
        if current in (*terminal, JobStatus.CANCELLING):
            return {"status": current.value}
        raise HTTPException(409, detail={"error": "JOB_CHANGED"})
    await sess.commit()
    return {"status": "CANCELLING"}


@router.delete("/{job_id}", status_code=204, responses=_CONFLICT)
async def force_delete(
    job_id: str,
    user: dict = Depends(get_current_user_from_token),
    sess: AsyncSession = Depends(get_db),
):
    # Admin-only. JobStatus.DELETED doesn't exist — we mark CANCELLED with
    # result.force_deleted=true so the exports_cleanup cron drops the blob
    # on its next sweep.
    if not _is_admin(user):
        raise HTTPException(403, detail={"error": "AUTH_DENIED"})
    job = await _job_by_id(sess, job_id)
    await _ensure_job_access(sess, user, job)
    scope = _chat_export_scope(job)
    new_result = {
        **(job.result or {}),
        "force_deleted": True,
        "admin_user_id": str(user.get("id", "")),
        "force_deleted_at": datetime.now(timezone.utc).isoformat(),
    }
    changed = await sess.execute(
        update(Job).where(*scope).values(status=JobStatus.CANCELLED, result=new_result,
            completed_at=func.coalesce(Job.completed_at, datetime.utcnow()))
        .execution_options(synchronize_session=False)
    )
    if changed.rowcount == 0:
        raise HTTPException(409, detail={"error": "JOB_CHANGED"})
    fields = recovery_scope(job, None, user)
    await sess.commit()
    await emit_audit_event(action="CHAT_EXPORT_FORCE_DELETED", outcome="SUCCESS", actor_type="USER", **fields)
    return None
