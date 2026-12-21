"""Alert Service - Manages alerts, notifications, and access groups"""
import asyncio
import logging
from typing import Literal
from fastapi import BackgroundTasks
from pydantic import Field
from shared.alert_preferences import Hook, Preferences, LEVELS, level, load_config, save_config
from shared.notification_delivery import MailUnavailable, mailbox, post_webhook, send_email
from shared.database import async_session_factory
from shared.config import settings
import ipaddress
import socket
from contextlib import asynccontextmanager
from typing import List, Optional
from urllib.parse import urlparse
from uuid import UUID, uuid4
from datetime import datetime, timezone

from fastapi import FastAPI, Depends, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, HttpUrl, field_validator
from sqlalchemy import select, func

from shared.auth_enforcement import require_admin_principal
from shared.database import get_db, init_db, close_db, AsyncSession
from shared.models import Alert, AccessGroup
from shared.security import get_current_user_from_token
from shared.auth_enforcement import require_principal  # user JWT OR X-Internal-Api-Key


# ============ Webhook URL SSRF guard ============
#
# Registered webhooks are eventually fired by the alert-service from
# inside the cluster. A naive `requests.post(webhook.url, ...)` against
# an attacker-controlled URL grants them an outbound HTTP probe through
# the service's network identity — every internal-only DNS name, the
# cloud-metadata endpoint (169.254.169.254 / fd00:ec2::254), the Docker
# bridge, RFC-1918 ranges, and loopback all become reachable.
#
# We block these at *registration* time. The consumer that actually
# fires the webhook MUST also re-resolve and re-check the host right
# before connecting — DNS rebinding can change the resolved IP after
# this validation passes.

_BLOCKED_WEBHOOK_HOSTNAMES = frozenset({
    "localhost",
    "metadata",
    "metadata.google.internal",
    "instance-data",  # AWS legacy
    "metadata.azure.com",
})
_BLOCKED_WEBHOOK_TLDS = (".local", ".internal", ".cluster.local", ".localdomain")


def _validate_webhook_url(value: str) -> str:
    parsed = urlparse(value)
    if parsed.username is not None or parsed.password is not None or parsed.fragment:
        raise ValueError("Webhook URLs cannot include credentials or fragments")
    if parsed.scheme not in ("http", "https"):
        raise ValueError("Webhook URL must use http or https")
    host = (parsed.hostname or "").strip().lower()
    if not host:
        raise ValueError("Webhook URL must include a host")
    if host in _BLOCKED_WEBHOOK_HOSTNAMES or host.endswith(_BLOCKED_WEBHOOK_TLDS):
        raise ValueError(f"Webhook URL host {host!r} is not allowed")
    try:
        candidates = [ipaddress.ip_address(host)]
    except ValueError:
        try:
            infos = socket.getaddrinfo(host, None)
        except socket.gaierror as exc:
            raise ValueError(f"Webhook URL host {host!r} could not be resolved: {exc}")
        candidates = []
        for info in infos:
            try:
                candidates.append(ipaddress.ip_address(info[4][0]))
            except (TypeError, ValueError):
                continue
        if not candidates:
            raise ValueError(f"Webhook URL host {host!r} resolved to no usable IPs")
    for ip in candidates:
        if (
            not ip.is_global
            or ip.is_loopback
            or ip.is_private
            or ip.is_link_local
            or ip.is_multicast
            or ip.is_reserved
            or ip.is_unspecified
        ):
            raise ValueError(
                f"Webhook URL host resolves to a non-routable address ({ip})"
            )
    return str(candidates[0])


@asynccontextmanager
async def lifespan(app: FastAPI):
    from shared import core_metrics
    core_metrics.init()
    await init_db()
    yield
    await close_db()


from shared.audit_middleware import AuditMiddleware  # Ops/Data Check 3: mutation-audit backstop
app = FastAPI(title="Alert Service", version="1.0.0", lifespan=lifespan)
app.add_middleware(AuditMiddleware, service_name="alert-service")


@app.get("/health")
async def health():
    return {"status": "ok", "service": "alert"}


# ============ Auth / tenant scoping helpers ============
#
# Every /api/v1/* route requires a verified JWT (B-H2). The user dict
# returned by `get_current_user_from_token` carries `tenant_ids` from
# the caller's token claims — we treat that list as the *authoritative*
# scope for what the caller can see, and refuse to honour any query
# parameter that asks for a tenant outside that list.


def _user_tenant_uuids(user: dict) -> List[UUID]:
    """Caller's assigned tenant UUIDs from the verified token."""
    out: List[UUID] = []
    for raw in user.get("tenant_ids", []) or []:
        try:
            out.append(UUID(str(raw)))
        except (TypeError, ValueError):
            # Malformed claim — skip rather than crash the whole request.
            continue
    return out


def _authorize_tenant_filter(user: dict, tenant_id_str: Optional[str]) -> List[UUID]:
    """Resolve a caller-supplied `tenantId` query into the set of tenant UUIDs
    we will actually filter against. Always intersects with the caller's
    assigned tenants — never trusts the query string on its own (B-H2).

    Returns the list of tenant UUIDs to filter rows by. Raises 400/403
    when the request is malformed or out-of-scope.
    """
    user_tenants = _user_tenant_uuids(user)
    if not user_tenants:
        raise HTTPException(status_code=403, detail="No tenant access")
    if not tenant_id_str:
        return user_tenants
    try:
        requested = UUID(tenant_id_str)
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Invalid tenantId")
    if requested not in user_tenants:
        raise HTTPException(status_code=403, detail="Not authorized for tenant")
    return [requested]


# Elevated roles, spelled as they appear in the `roles` claim
# (`UserRoleMapping.role`). "tenant_admin" is a legacy lowercase spelling from
# older token builds. Duplicated rather than shared with job-service because
# the two services deploy independently.
_ADMIN_ROLES = frozenset({"SUPER_ADMIN", "ORG_ADMIN", "TENANT_ADMIN", "tenant_admin"})


def _require_admin(user: dict) -> None:
    """Gate for access-group administration.

    Until 2026-07-31 the `tenantIds` claim was always empty, so
    `_user_tenant_uuids` returned [] and every route in this service 403/404'd
    for every caller — access-group CRUD has never actually been reachable.
    Populating the claim would have opened it, `DELETE /access-groups/{id}`
    (a real `db.delete`) included, to any authenticated employee. Editing who
    may see which backups is an administrative act, so it needs a role.

    No user has an elevated role until an operator grants one; the exact SQL
    is in services/job-service/export_authz.py. Fail closed until then — that
    is the same reachability as today, not a regression.

    Deploy order: this service must ship BEFORE auth-service (the rollout
    order is alert-service, job-service, auth-service — see
    deploy/taylor-morrison/k8s/40-services.yaml). The check is order-safe in
    that direction because it reads only the token's `roles`, which
    auth-service has always minted, and it runs ahead of the tenant checks
    that the empty claim currently blocks on: shipping it early changes
    nothing, shipping it late leaves DELETE /access-groups/{id} open.
    """
    if not any(r in _ADMIN_ROLES for r in (user.get("roles") or [])):
        raise HTTPException(status_code=403, detail="Administrator role required")


def _ensure_tenant_member(user: dict, resource_tenant_id) -> None:
    """After fetching a single resource by id, confirm it belongs to a tenant
    the caller is assigned to. Returns 404 (not 403) so an attacker probing
    for resources outside their scope cannot distinguish "exists but not
    yours" from "does not exist" (B-H2).
    """
    user_tenants = _user_tenant_uuids(user)
    if resource_tenant_id is None or resource_tenant_id not in user_tenants:
        raise HTTPException(status_code=404, detail="Not found")


# ============ Request schemas ============
#
# B-H1: explicit Pydantic models with `extra="forbid"` so the framework
# rejects unknown keys at the boundary. The previous blind setattr loop
# allowed any caller to overwrite `id`, `tenant_id`, `org_id`,
# `created_at`, etc. — full mass-assignment escalation.


class AccessGroupCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str
    description: Optional[str] = None
    memberIds: Optional[List[UUID]] = None


class AccessGroupUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: Optional[str] = None
    description: Optional[str] = None
    memberIds: Optional[List[UUID]] = None


class AddMemberRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    userId: str
    userName: Optional[str] = ""
    userEmail: Optional[str] = ""
    role: Optional[str] = "MEMBER"


class WebhookCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=100, pattern=r"\S")
    channel: Literal["slack", "teams"] = "slack"
    # HttpUrl gives us scheme + structural validation for free; the
    # field_validator below adds the SSRF guard (private/loopback IPs,
    # cloud-metadata hostnames, link-local). See B-H3.
    url: HttpUrl

    @field_validator("url")
    @classmethod
    def _no_ssrf(cls, value: HttpUrl) -> HttpUrl:
        if value.scheme != "https":
            raise ValueError("Use an HTTPS webhook")
        _validate_webhook_url(str(value))
        return value


class AlertCreate(BaseModel):
    """Exactly what backup-scheduler's send_violations_to_alert_service
    POSTs. tenant_id / resource_id arrive as strings and are validated as
    UUIDs here because Alert keeps both in UUID columns."""
    model_config = ConfigDict(extra="forbid")
    type: str
    message: str
    severity: str = "WARNING"
    tenant_id: Optional[UUID] = None
    resource_id: Optional[UUID] = None
    resource_type: Optional[str] = None
    details: Optional[dict] = None


# ============ Alerts ============

@app.get("/api/v1/alerts")
async def list_alerts(
    page: int = Query(1, ge=1),
    size: int = Query(50, ge=1),
    unresolved: Optional[bool] = Query(None),
    tenantId: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user_from_token),
):
    tenant_filter = _authorize_tenant_filter(current_user, tenantId)
    filters = [Alert.tenant_id.in_(tenant_filter)]
    if unresolved:
        filters.append(Alert.resolved == False)  # noqa: E712 — SQLAlchemy expression

    total = (await db.execute(select(func.count(Alert.id)).where(*filters))).scalar() or 0
    stmt = select(Alert).where(*filters).order_by(Alert.created_at.desc()).offset((page-1)*size).limit(size)
    result = await db.execute(stmt)
    alerts = result.scalars().all()

    return {
        "content": [
            {
                "id": str(a.id), "severity": a.severity, "title": a.message[:100] if a.message else "Alert",
                "description": a.message or "", "status": "RESOLVED" if a.resolved else "ACTIVE",
                "createdAt": a.created_at.isoformat() if a.created_at else "",
                "resolved": a.resolved, "tenantId": str(a.tenant_id) if a.tenant_id else None,
                "type": a.type, "message": a.message,
            }
            for a in alerts
        ],
        "totalPages": max(1, (total + size - 1) // size),
        "totalElements": total,
        "size": size,
        "number": page,
    }


def _alert_row(a: Alert) -> dict:
    """One alert in the shape ``list_alerts`` returns, so a POST reply can
    be read by the same client code as a list row."""
    return {
        "id": str(a.id), "severity": a.severity, "title": a.message[:100] if a.message else "Alert",
        "description": a.message or "", "status": "RESOLVED" if a.resolved else "ACTIVE",
        "createdAt": a.created_at.isoformat() if a.created_at else "",
        "resolved": a.resolved, "tenantId": str(a.tenant_id) if a.tenant_id else None,
        "type": a.type, "message": a.message,
    }


@app.post("/api/v1/alerts")
async def create_alert(
    payload: AlertCreate,
    background: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
    principal: dict = Depends(require_admin_principal),
):
    """Store an alert raised by another service (backup-scheduler's SLA
    check is the caller today).

    Auth: the internal-services key (X-Internal-Api-Key) OR an admin user
    token — shared.auth_enforcement.require_admin_principal, the gate the
    other machine-to-machine routes use. backup-scheduler has POSTed here
    since the SLA check shipped, but this route did not exist: every POST
    was answered 405 and 0 SLA_VIOLATION alerts were ever stored.

    Dedupe: an UNRESOLVED alert with the same (tenant_id, type,
    resource_id) is refreshed in place — severity, message, details,
    updated_at — and answered 200, so a resource that stays overdue is
    one row that escalates rather than a new row every scheduler tick.
    Otherwise a row is inserted and answered 201. Both replies are the
    list_alerts row shape.
    """
    if principal.get("_principal") == "user":
        if payload.tenant_id is None:
            raise HTTPException(400, "Specify the tenant")
        _authorize_tenant_filter(principal, str(payload.tenant_id))
    existing = (await db.execute(
        select(Alert)
        .where(
            Alert.tenant_id == payload.tenant_id,
            Alert.type == payload.type,
            Alert.resource_id == payload.resource_id,
            Alert.resolved == False,  # noqa: E712 — SQLAlchemy expression
        )
        .order_by(Alert.created_at.desc())
        .limit(1)
    )).scalars().first()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    details = payload.details if payload.details is not None else {}
    if existing is not None:
        escalating = LEVELS.index(level(payload.severity)) > LEVELS.index(level(existing.severity))
        existing.severity = payload.severity
        existing.message = payload.message
        existing.details = details
        if payload.resource_type:
            existing.resource_type = payload.resource_type
        existing.updated_at = now
        await db.flush()
        if escalating:
            await db.commit()
            background.add_task(deliver_alert, existing.tenant_id, existing.id, existing.severity)
        return JSONResponse(status_code=200, content=_alert_row(existing))
    alert = Alert(
        id=uuid4(),
        tenant_id=payload.tenant_id,
        type=payload.type,
        severity=payload.severity,
        message=payload.message,
        resource_id=payload.resource_id,
        resource_type=payload.resource_type,
        triggered_by=principal.get("email") or "internal-service",
        resolved=False,
        details=details,
        created_at=now,
        updated_at=now,
    )
    db.add(alert)
    await db.flush()
    await db.commit()
    background.add_task(deliver_alert, alert.tenant_id, alert.id, alert.severity)
    return JSONResponse(status_code=201, content=_alert_row(alert))


def notification_tenant(tenantId: Optional[str] = None, user=Depends(get_current_user_from_token)):
    _require_admin(user)
    ids = _authorize_tenant_filter(user, tenantId)
    if len(ids) != 1:
        raise HTTPException(400, "Specify tenantId")
    return ids[0]


async def send_hook(hook, text):
    address = await asyncio.to_thread(_validate_webhook_url, hook.url)
    await post_webhook(hook.url, address, text)


async def deliver_alert(tenant_id, alert_id, severity):
    """Best-effort after commit. Never send raw alert details to third parties."""
    if tenant_id is None:
        return
    log = logging.getLogger(__name__)
    try:
        async with async_session_factory() as db:
            _, config = await load_config(db, tenant_id)
        prefs = config.preferences
        key = level(severity)
        if not prefs.alertThresholds[key]:
            return
        subject = f"TM Vault {key} alert"
        text = f"{subject} ({alert_id}). Sign in to TM Vault for details."
        deliveries = [send_hook(h, text) for h in config.hooks
                      if (prefs.slackEnabled if h.channel == "slack" else prefs.teamsEnabled)]
        if prefs.emailEnabled:
            deliveries.extend(send_email(to=to, subject=subject, body_text=text)
                              for to in prefs.recipients)
        results = await asyncio.gather(*deliveries, return_exceptions=True)
        failed = sum(isinstance(result, Exception) for result in results)
        if failed:
            log.warning("Alert %s failed for %d destinations", alert_id, failed)
    except Exception:
        log.warning("Alert notification unavailable for %s", alert_id)


@app.get("/api/v1/alerts/notifications/settings")
async def get_notification_settings(tid=Depends(notification_tenant), db=Depends(get_db)):
    _, config = await load_config(db, tid)
    return config.preferences


@app.put("/api/v1/alerts/notifications/settings")
async def update_notification_settings(
    preferences: Preferences, tid=Depends(notification_tenant), db=Depends(get_db),
):
    row, config = await load_config(db, tid, write=True)
    config.preferences = preferences
    await save_config(db, row, config)
    return preferences


@app.get("/api/v1/alerts/webhooks")
async def list_webhooks(tid=Depends(notification_tenant), db=Depends(get_db)):
    _, config = await load_config(db, tid)
    return [hook.public() for hook in config.hooks]


@app.post("/api/v1/alerts/webhooks")
async def create_webhook(
    webhook: WebhookCreate, tid=Depends(notification_tenant), db=Depends(get_db),
):
    row, config = await load_config(db, tid, write=True)
    if len(config.hooks) >= 20 or any(h.url == str(webhook.url) for h in config.hooks):
        raise HTTPException(409, "Webhook already registered or limit reached")
    hook = Hook(id=uuid4(), name=webhook.name.strip(), url=str(webhook.url),
                channel=webhook.channel, createdAt=datetime.now(timezone.utc).isoformat())
    config.hooks.append(hook)
    await save_config(db, row, config)
    return hook.public()


@app.delete("/api/v1/alerts/webhooks/{webhook_id}", status_code=204)
async def delete_webhook(
    webhook_id: UUID, tid=Depends(notification_tenant), db=Depends(get_db),
):
    row, config = await load_config(db, tid, write=True)
    config.hooks.remove(config.find(webhook_id))
    await save_config(db, row, config)


@app.post("/api/v1/alerts/webhooks/{webhook_id}/test")
async def test_webhook(
    webhook_id: UUID, tid=Depends(notification_tenant), db=Depends(get_db),
):
    _, config = await load_config(db, tid)
    hook = config.find(webhook_id)
    try:
        await send_hook(hook, "TM Vault notification test")
    except Exception:
        raise HTTPException(502, "Webhook delivery failed") from None
    return {"success": True, "message": "Webhook accepted the test"}


@app.get("/api/v1/alerts/{alert_id}")
async def get_alert(
    alert_id: str,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user_from_token),
):
    try:
        alert_uuid = UUID(alert_id)
    except (TypeError, ValueError):
        raise HTTPException(status_code=404, detail="Alert not found")
    stmt = select(Alert).where(Alert.id == alert_uuid)
    result = await db.execute(stmt)
    alert = result.scalar_one_or_none()
    if not alert:
        raise HTTPException(status_code=404, detail="Alert not found")
    _ensure_tenant_member(current_user, alert.tenant_id)
    return {
        "id": str(alert.id), "severity": alert.severity, "title": alert.message[:100] if alert.message else "Alert",
        "description": alert.message or "", "status": "RESOLVED" if alert.resolved else "ACTIVE",
        "createdAt": alert.created_at.isoformat(),
    }


@app.post("/api/v1/alerts/{alert_id}/resolve", status_code=204)
async def resolve_alert(
    alert_id: str,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user_from_token),
):
    try:
        alert_uuid = UUID(alert_id)
    except (TypeError, ValueError):
        raise HTTPException(status_code=404, detail="Alert not found")
    stmt = select(Alert).where(Alert.id == alert_uuid)
    result = await db.execute(stmt)
    alert = result.scalar_one_or_none()
    if not alert:
        raise HTTPException(status_code=404, detail="Alert not found")
    _ensure_tenant_member(current_user, alert.tenant_id)
    alert.resolved = True
    alert.resolved_at = datetime.now(timezone.utc).replace(tzinfo=None)
    await db.flush()


# ============ Access Groups ============

@app.get("/api/v1/access-groups")
async def list_access_groups(
    page: int = Query(1, ge=1),
    size: int = Query(50, ge=1),
    tenantId: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user_from_token),
):
    tenant_filter = _authorize_tenant_filter(current_user, tenantId)
    filters = [AccessGroup.tenant_id.in_(tenant_filter)]

    total = (await db.execute(select(func.count(AccessGroup.id)).where(*filters))).scalar() or 0
    stmt = select(AccessGroup).where(*filters).offset((page-1)*size).limit(size)
    result = await db.execute(stmt)
    groups = result.scalars().all()

    return {
        "content": [
            {"id": str(g.id), "name": g.name, "description": g.description, "memberCount": len(g.member_ids) if g.member_ids else 0, "createdAt": g.created_at.isoformat() if g.created_at else None}
            for g in groups
        ],
        "totalPages": max(1, (total + size - 1) // size),
        "totalElements": total,
        "size": size,
        "number": page,
    }


@app.post("/api/v1/access-groups")
async def create_access_group(
    request: AccessGroupCreate,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user_from_token),
):
    _require_admin(current_user)
    # New groups land in the caller's *first* assigned tenant — deterministic
    # since shared.tenant_entitlement orders the claim. If a tenant selector is
    # needed in the UI later, accept it as a typed field on AccessGroupCreate
    # and validate it via _authorize_tenant_filter.
    user_tenants = _user_tenant_uuids(current_user)
    if not user_tenants:
        raise HTTPException(status_code=403, detail="No tenant access")
    group = AccessGroup(
        id=uuid4(),
        tenant_id=user_tenants[0],
        name=request.name,
        description=request.description,
        member_ids=[str(m) for m in (request.memberIds or [])],
    )
    db.add(group)
    await db.flush()
    return {"id": str(group.id), "name": group.name, "description": group.description, "createdAt": group.created_at.isoformat() if group.created_at else None}


@app.put("/api/v1/access-groups/{group_id}")
async def update_access_group(
    group_id: str,
    request: AccessGroupUpdate,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user_from_token),
):
    _require_admin(current_user)
    try:
        group_uuid = UUID(group_id)
    except (TypeError, ValueError):
        raise HTTPException(status_code=404, detail="Group not found")
    stmt = select(AccessGroup).where(AccessGroup.id == group_uuid)
    result = await db.execute(stmt)
    group = result.scalar_one_or_none()
    if not group:
        raise HTTPException(status_code=404, detail="Group not found")
    _ensure_tenant_member(current_user, group.tenant_id)

    # B-H1: explicit field updates only. The previous blind setattr loop
    # let any caller overwrite id / tenant_id / org_id / created_at /
    # any other column present on the model. The Pydantic model already
    # rejects unknown keys via extra="forbid"; this block then writes
    # only the fields we intend to be user-mutable.
    update_payload = request.model_dump(exclude_unset=True)
    if "name" in update_payload:
        group.name = update_payload["name"]
    if "description" in update_payload:
        group.description = update_payload["description"]
    if "memberIds" in update_payload:
        group.member_ids = [str(m) for m in (update_payload["memberIds"] or [])]
    await db.flush()
    return {"id": str(group.id), "name": group.name}


@app.delete("/api/v1/access-groups/{group_id}", status_code=204)
async def delete_access_group(
    group_id: str,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user_from_token),
):
    _require_admin(current_user)
    try:
        group_uuid = UUID(group_id)
    except (TypeError, ValueError):
        raise HTTPException(status_code=404, detail="Group not found")
    stmt = select(AccessGroup).where(AccessGroup.id == group_uuid)
    result = await db.execute(stmt)
    group = result.scalar_one_or_none()
    if not group:
        raise HTTPException(status_code=404, detail="Group not found")
    _ensure_tenant_member(current_user, group.tenant_id)
    await db.delete(group)
    await db.flush()


@app.post("/api/v1/access-groups/{group_id}/members")
async def add_member(
    group_id: str,
    request: AddMemberRequest,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user_from_token),
):
    try:
        group_uuid = UUID(group_id)
    except (TypeError, ValueError):
        raise HTTPException(status_code=404, detail="Group not found")
    stmt = select(AccessGroup).where(AccessGroup.id == group_uuid)
    result = await db.execute(stmt)
    group = result.scalar_one_or_none()
    if not group:
        raise HTTPException(status_code=404, detail="Group not found")
    _ensure_tenant_member(current_user, group.tenant_id)
    return {"id": str(uuid4()), "groupId": group_id, "userId": request.userId, "userName": request.userName, "userEmail": request.userEmail, "role": request.role, "addedAt": datetime.now(timezone.utc).isoformat()}


@app.delete("/api/v1/access-groups/{group_id}/members/{member_id}", status_code=204)
async def remove_member(
    group_id: str,
    member_id: str,
    db: AsyncSession = Depends(get_db),
    current_user: dict = Depends(get_current_user_from_token),
):
    try:
        group_uuid = UUID(group_id)
    except (TypeError, ValueError):
        raise HTTPException(status_code=404, detail="Group not found")
    stmt = select(AccessGroup).where(AccessGroup.id == group_uuid)
    result = await db.execute(stmt)
    group = result.scalar_one_or_none()
    if not group:
        raise HTTPException(status_code=404, detail="Group not found")
    _ensure_tenant_member(current_user, group.tenant_id)


@app.get("/api/v1/access-groups/self-service/settings")
async def get_self_service_settings(
    current_user: dict = Depends(get_current_user_from_token),
):
    return {"enabled": True, "allowRestore": True, "allowExport": True, "maxExportItems": 100}


@app.put("/api/v1/access-groups/self-service/settings")
async def update_self_service_settings(
    settings: dict,
    current_user: dict = Depends(get_current_user_from_token),
):
    return settings


@app.get("/api/v1/access-groups/ip-restrictions")
async def get_ip_restrictions(
    current_user: dict = Depends(get_current_user_from_token),
):
    return {"enabled": False, "allowedIPs": [], "blockedIPs": []}


@app.put("/api/v1/access-groups/ip-restrictions")
async def update_ip_restrictions(
    restrictions: dict,
    current_user: dict = Depends(get_current_user_from_token),
):
    return restrictions


# ============ Export Notifications ============

class ExportNotification(BaseModel):
    user_email: str = ""
    user_display_name: str = ""
    job_id: UUID
    status: Literal["COMPLETED", "COMPLETED_WITH_ERRORS", "COMPLETED_WITH_WARNINGS", "PARTIAL", "FAILED"]
    download_url: str
    exported_count: int = 0
    failed_count: int = 0
    duration_seconds: int = 0
    size_bytes: int = 0


@app.post("/api/v1/alerts/notify/export-completed", status_code=202)
async def notify_export_completed(
    payload: ExportNotification,
    current_user: dict = Depends(require_principal),
):
    """Accept worker notifications or send a signed-in user their own email only."""
    try:
        recipient = mailbox(payload.user_email if current_user.get("_principal") == "internal"
                            else current_user.get("email") or "")
    except ValueError:
        raise HTTPException(422, "Missing or invalid recipient") from None
    subject = f"TM Vault export {payload.status.lower().replace('_', ' ')}"
    body = (
        f"{subject} ({payload.job_id}).\n"
        f"{payload.exported_count} exported, {payload.failed_count} skipped.\n"
        f"Check Activity for details: {settings.FRONTEND_URL.rstrip('/')}/activity"
    )
    try:
        await send_email(to=recipient, subject=subject, body_text=body)
    except MailUnavailable:
        raise HTTPException(503, "Email delivery unavailable") from None
    except Exception:
        raise HTTPException(502, "Email delivery failed") from None
    return {"queued": True}
