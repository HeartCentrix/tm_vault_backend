"""Azure recovery events use the durable, authorized job as their source."""
from uuid import UUID

from shared.audit import emit_audit_event


def _uuid(value):
    try:
        return str(UUID(str(value)))
    except (TypeError, ValueError):
        return None


async def audit_restore(*, job, resource, action, outcome, actor=None, **extra):
    """Keep credentials, provider payloads and exception text out of the audit log."""
    spec = job.spec or {}
    params = spec.get("azureRestoreParams")
    params = params if isinstance(params, dict) else {}
    ids = spec.get("snapshot_ids") or []
    actor = actor or {"id": spec.get("userId"), "email": spec.get("userEmail")}
    resource_type = getattr(resource, "type", None)
    details = {
        "restore_type": spec.get("restore_type"),
        "azure_restore_mode": spec.get("azureRestoreMode") or params.get("mode") or "FULL",
        "snapshot_count": len(ids), "item_count": len(spec.get("item_ids") or []),
        "target_server": params.get("target_server_name") or params.get("server"),
        "target_database": params.get("target_database_name") or params.get("targetDatabaseName"),
        "source_database": params.get("source_database_name") or params.get("sourceDatabase"),
        "disk_name": params.get("disk_name") or params.get("target_disk_name"),
        **extra,
    }
    await emit_audit_event(
        action=action, outcome=outcome, job_id=str(job.id),
        tenant_id=_uuid(job.tenant_id), resource_id=_uuid(job.resource_id),
        resource_type=getattr(resource_type, "value", resource_type) or spec.get("azureResourceType"),
        resource_name=getattr(resource, "display_name", None) or "",
        snapshot_id=_uuid(ids[0]) if isinstance(ids, list) and ids else None,
        actor_type="USER" if action in {"RESTORE_TRIGGERED", "RESTORE_CANCELLED"} else "WORKER",
        actor_id=_uuid(actor.get("id")), actor_email=actor.get("email"),
        details={k: v for k, v in details.items() if isinstance(v, (str, int, bool))},
    )
