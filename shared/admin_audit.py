"""Request-local admin evidence. Never serialize a body, ORM value or SQL parameter."""
from contextvars import ContextVar
from itertools import chain
from uuid import UUID

_current = ContextVar("admin_change", default=None)
_LIMIT = 20
_TABLES = {
    "tenants", "tenant_secrets", "resources", "sla_policies", "sla_exclusions",
    "resource_groups", "group_policy_assignments", "access_groups", "report_configs",
    "encryption_config", "platform_users", "user_roles",
}
_COLLECTIONS = {
    "tenants": "tenant", "policies": "policy", "resource-groups": "resource group",
    "access-groups": "access group", "alerts/webhooks": "notification webhook",
    "audit/siem/webhook": "SIEM webhook", "tenants/{id}/secrets": "tenant credential",
    "policies/{id}/exclusions": "policy exclusion", "access-groups/{id}/members": "access group member",
    "resource-groups/{id}/policies": "group policy assignment",
}
_ROUTES = {
    "PUT settings/app": "Update app settings",
    "PUT encryption/config": "Update encryption configuration",
    "POST encryption/rewrap": "Rewrap encryption keys",
    "PATCH tenants/{id}/dr-config": "Update disaster recovery",
    "POST policies/{id}/auto-assign": "Auto-assign policy",
    "POST policies/{id}/force-reconcile": "Reconcile policy",
    "POST resources/{id}/assign-policy": "Assign policy",
    "POST resources/{id}/unassign-policy": "Unassign policy",
    "POST resources/bulk-assign-policy": "Bulk assign policy",
    "POST resources/bulk-unassign-policy": "Bulk unassign policy",
    "POST resources/{id}/archive": "Archive resource",
    "POST resources/{id}/unarchive": "Unarchive resource",
    "DELETE resources/{id}": "Delete resource",
    "PUT access-groups/self-service/settings": "Update self-service settings",
    "PUT access-groups/ip-restrictions": "Update IP restrictions",
    "PUT alerts/notifications/settings": "Update notifications",
    "POST reports/config": "Create report configuration",
    "PUT reports/config": "Update report configuration",
    "POST auth/microsoft/datasource/callback": "Connect Microsoft 365",
    "POST auth/azure/datasource/callback": "Connect Azure",
    "POST auth/power-bi/callback": "Connect Power BI",
    "POST /api/admin/storage/toggle": "Request storage transition",
    "POST /api/admin/storage/toggle/{id}/abort": "Abort storage transition",
}
for name, label in _COLLECTIONS.items():
    _ROUTES[f"POST {name}"] = f"Create {label}"
    _ROUTES[f"PUT {name}/{{id}}"] = f"Update {label}"
    _ROUTES[f"DELETE {name}/{{id}}"] = f"Delete {label}"
_ROUTES["DELETE tenants/{id}"] = "Request tenant deletion"


def operation(method, template):
    return _ROUTES.get(f"{method} {template.removeprefix('/api/v1/')}")


def begin(label):
    info = {"operation": label, "changes": [], "write_count": 0} if label else None
    return info, _current.set(info)


def end(token):
    _current.reset(token)


def record(change, info=None):
    """Record confirmed writes only, including explicitly instrumented SQL."""
    if info is None:
        info = _current.get()
    if info is not None:
        info["write_count"] += 1
        if len(info["changes"]) < _LIMIT:
            info["changes"].append(change)


def watch(session):
    """Attach only to an admin request's own session. Stage until outer commit."""
    info = _current.get()
    if info is None:
        return
    from sqlalchemy import event, inspect

    pending = {}
    sync = session.sync_session

    def transaction():
        return sync.get_nested_transaction() or sync.get_transaction()

    @event.listens_for(sync, "after_flush")
    def flushed(db, context):
        batch = pending.setdefault(transaction(), {"write_count": 0, "changes": []})
        for obj in chain(db.new, db.dirty, db.deleted):
            table = getattr(obj, "__tablename__", None)
            if table not in _TABLES:
                continue
            if len(batch["changes"]) >= _LIMIT:
                if obj not in db.dirty or db.is_modified(obj, include_collections=False):
                    batch["write_count"] += 1
                continue
            state = inspect(obj)
            kind = "create" if obj in db.new else "delete" if obj in db.deleted else "update"
            fields = sorted(col.key for col in state.mapper.column_attrs
                            if col.key not in ("id", "created_at", "updated_at")
                            and state.attrs[col.key].history.has_changes())
            if kind == "update" and not fields:
                continue
            change = {"table": table, "kind": kind, "fields": fields}
            for key in ("id", "tenant_id", "policy_id", "group_id", "resource_id"):
                value = state.dict.get(key)
                if isinstance(value, UUID):
                    change[key] = str(value)
            if table == "tenants" and "id" in change:
                change["tenant_id"] = change["id"]
            record(change, batch)

    @event.listens_for(sync, "after_commit")
    def committed(db):
        tx = transaction()
        batch = pending.pop(tx, None)
        if batch:
            target = pending.setdefault(tx.parent, {"write_count": 0, "changes": []}) if tx and tx.nested else info
            target["write_count"] += batch["write_count"]
            target["changes"].extend(batch["changes"][:_LIMIT - len(target["changes"])])

    @event.listens_for(sync, "after_rollback")
    def rolled_back(db):
        pending.pop(transaction(), None)
