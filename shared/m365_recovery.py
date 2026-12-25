"""Build recovery audit records from the authorized job before a worker rollback."""
from uuid import UUID

from shared.audit import emit_audit_event


def _uuid(value):
    try:
        return str(UUID(str(value)))
    except ValueError:
        return None


def recovery_scope(job, resource, actor=None):
    spec = job.spec or {}
    snapshots = spec.get("snapshot_ids") or spec.get("snapshotIds") or []
    items = spec.get("item_ids") or spec.get("itemIds") or []
    kind = getattr(resource, "type", None)
    if actor is None:
        actor = {"id": spec.get("userId"), "email": spec.get("userEmail")}
    details = {
        "restore_type": spec.get("restore_type") or spec.get("restoreType") or "IN_PLACE",
        "snapshot_count": len(snapshots), "item_count": len(items),
        "folder_count": len(spec.get("folderPaths") or []),
    }
    destination = _uuid(spec.get("targetUserId") or spec.get("targetResourceId"))
    if destination:
        details["destination_resource_id"] = destination
    return dict(
        job_id=str(job.id), tenant_id=_uuid(job.tenant_id), resource_id=_uuid(job.resource_id),
        resource_type=getattr(kind, "value", kind), resource_name=getattr(resource, "display_name", None) or "",
        snapshot_id=_uuid(snapshots[0]) if snapshots else None,
        actor_id=_uuid(actor.get("id")), actor_email=actor.get("email"), details=details,
    )


async def audit_recovery(scope, action, outcome, **extra):
    # Never attach raw request, exception, message or provider result fields.
    fields = {**scope, "details": {**scope["details"], **extra}}
    actor_type = "USER" if action.endswith(("_TRIGGERED", "_CANCELLED", "_START")) else "WORKER"
    await emit_audit_event(**fields, actor_type=actor_type, action=action, outcome=outcome)
