from uuid import uuid4

import pytest
from shared import admin_audit, audit_middleware as mw
from shared.auth_enforcement import AuthMiddleware
from test_audit_middleware import recorder, _drive_sync, _scope, _terminal_app


@pytest.mark.parametrize("method,path,label", [
    ("POST", "/api/v1/auth/microsoft/datasource/callback", "Connect Microsoft 365"),
    ("POST", "/api/v1/auth/azure/datasource/callback", "Connect Azure"),
    ("POST", "/api/v1/auth/power-bi/callback", "Connect Power BI"),
    ("POST", "/api/v1/audit/siem/webhook", "Create SIEM webhook"),
    ("PUT", "/api/v1/settings/app", "Update app settings"),
    ("POST", "/api/v1/encryption/rewrap", "Rewrap encryption keys"),
    ("POST", "/api/v1/policies", "Create policy"),
    ("PUT", "/api/v1/access-groups/ip-restrictions", "Update IP restrictions"),
    ("DELETE", f"/api/v1/tenants/{uuid4()}/secrets/{uuid4()}", "Delete tenant credential"),
])
def test_admin_request_does_not_claim_a_write(recorder, method, path, label):
    app = mw.AuditMiddleware(_terminal_app(), service_name="test")
    _drive_sync(app, _scope(method, path), body_chunks=(b'{"secret":"private"}',))
    event, = recorder.events
    assert event["details"]["admin_change"] == {"operation": label, "write_count": 0, "changes": []}
    assert "private" not in str(event)


def test_admin_denial_is_recorded_without_tenant_fk(recorder):
    app = AuthMiddleware(_terminal_app(), service_name="tenant-service", require_admin_for_mutations=True)
    app = mw.AuditMiddleware(app, service_name="tenant-service")
    tenant = str(uuid4())
    _drive_sync(app, _scope("DELETE", f"/api/v1/tenants/{tenant}"))
    event, = recorder.events
    assert event["outcome"] == "FAILURE" and event["details"]["status"] == 401
    assert event["resource_id"] == tenant and event["tenant_id"] is None
    assert not event["details"]["admin_change"]["changes"]


def test_gateway_only_tracks_direct_storage_actions(recorder):
    async def handler(scope, receive, send):
        scope["tmvault_user"] = {"id": "operator"}
        admin_audit.record({"table": "storage_toggle_events", "kind": "create"})
        await send({"type": "http.response.start", "status": 200})

    app = mw.AuditMiddleware(handler, service_name="api-gateway", only_prefix="/api/admin/storage/")
    _drive_sync(app, _scope("POST", "/api/admin/storage/toggle"))
    _drive_sync(app, _scope("POST", "/api/v1/tenants"))
    event, = recorder.events
    assert event["actor_id"] == "operator"
    assert event["details"]["admin_change"]["write_count"] == 1
    assert admin_audit._current.get() is None


def test_invalid_numeric_target_survives_uuid_only_audit_storage(recorder):
    app = mw.AuditMiddleware(_terminal_app(status=404), service_name="tenant-service")
    _drive_sync(app, _scope("DELETE", "/api/v1/tenants/123456"))
    event, = recorder.events
    assert event["tenant_id"] is None and event["resource_id"] is None
    assert event["details"]["path"].endswith("/123456")
