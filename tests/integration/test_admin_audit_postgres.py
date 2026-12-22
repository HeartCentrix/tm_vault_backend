"""Run real request-scoped commits, then persist through the audit service."""
import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import select

from shared import audit_middleware as mw, database, models
from test_job_status_partial_postgres import store, _as

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("rollback", [True, False])
async def test_admin_change_roundtrip(store, monkeypatch, rollback):
    actor, group_id = uuid4(), uuid4()
    monkeypatch.setattr(database, "async_session_factory", store.factory)
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    monkeypatch.setattr(mw, "_actor_from_token", lambda _: (str(actor), "admin@example.invalid", None, "USER"))
    saved = []

    async def persist(**fields):
        await _as.create_audit_event(fields)
        saved.append(fields)

    monkeypatch.setattr(mw.audit, "emit_audit_event", persist)

    async def handler(scope, receive, send):
        async for db in database.get_db():
            group = models.AccessGroup(id=group_id, tenant_id=store.tenant, name="private name",
                                       description="private text", member_ids=[uuid4()])
            db.add(group)
            await db.flush()
            if rollback:
                await db.rollback()
            else:
                await db.commit()
        await send({"type": "http.response.start", "status": 409 if rollback else 201})

    async def send(message):
        pass

    app = mw.AuditMiddleware(handler, service_name="alert-service")
    await app({"type": "http", "path": "/api/v1/access-groups", "method": "POST"}, None, send)
    await asyncio.gather(*list(mw._BG_TASKS))
    assert len(saved) == 1
    async with store.factory() as db:
        row = (await db.scalars(select(models.AuditEvent).where(models.AuditEvent.actor_id == actor))).one()
        assert row.actor_email == "admin@example.invalid"
        info = row.details["admin_change"]
        assert info["operation"] == "Create access group"
        assert "private" not in str(row.details)
        if rollback:
            assert row.outcome == "FAILURE" and info["changes"] == []
            assert await db.get(models.AccessGroup, group_id) is None
        else:
            assert row.outcome == "SUCCESS" and row.tenant_id == store.tenant
            assert row.resource_id == group_id
            change, = info["changes"]
            assert change["id"] == str(group_id) and change["kind"] == "create"
            assert "member_ids" in change["fields"]
    await _as.create_audit_event({"action": "UNRELATED", "actor_type": "USER"})
    page = await _as.list_audit_events(None, "ADMIN_CHANGES", None, None, "USER", None, None, 1, 10)
    assert page["total"] == 1 and page["items"][0]["action"] == "POST /api/v1/access-groups"
    report = await _as.export_audit_csv(None, "ADMIN_CHANGES", None, None, actorType="USER")
    csv = "".join([part async for part in report.body_iterator])
    assert "Create access group" in csv and "private" not in csv and "UNRELATED" not in csv
    other = await _as.export_audit_csv(None, "ADMIN_CHANGES", None, None, actorType="SYSTEM")
    assert "Create access group" not in "".join([part async for part in other.body_iterator])
    assert (str(group_id) in csv) == (not rollback)
    target = await _as.export_audit_csv(None, "ADMIN_CHANGES", None, None, resourceId=str(group_id))
    assert ("Create access group" in "".join([part async for part in target.body_iterator])) == (not rollback)


async def test_bulk_limit_and_nested_rollback(store):
    from shared import admin_audit

    info, token = admin_audit.begin("Update access group")
    try:
        async with store.factory() as db:
            admin_audit.watch(db)
            groups = [models.AccessGroup(id=uuid4(), tenant_id=store.tenant, name="private") for _ in range(25)]
            db.add_all(groups)
            await db.flush()
            assert not info["changes"]
            await db.commit()
            assert info["write_count"] == 25 and len(info["changes"]) == 20
            info["changes"].clear()
            info["write_count"] = 0
            tx = await db.begin_nested()
            groups[0].description = "private"
            await db.flush()
            await tx.rollback()
            async with db.begin_nested():
                groups[1].name = "renamed"
            assert not info["changes"]
            await db.commit()
            change, = info["changes"]
            assert change["kind"] == "update" and change["fields"] == ["name"]
            assert "private" not in str(info) and "renamed" not in str(info)
    finally:
        admin_audit.end(token)


async def test_settings_differences_and_no_op(store):
    import ast
    from pathlib import Path
    from types import SimpleNamespace
    from shared import admin_audit, app_settings

    path = Path("services/tenant-service/main.py")
    handler = next(node for node in ast.parse(path.read_text()).body
                   if getattr(node, "name", None) == "update_app_settings_endpoint")
    handler.args.defaults = []
    handler.decorator_list = []
    namespace = vars(app_settings).copy()
    exec("from __future__ import annotations\n" + ast.unparse(handler), namespace)
    request = SimpleNamespace(discovery_time="03:45", timezone=None, job_retry_max=None,
                              job_retry_delay_minutes=None)
    info, token = admin_audit.begin("Update app settings")
    try:
        async with store.factory() as db:
            for _ in range(2):
                await namespace[handler.name](request, db)
        assert info["write_count"] == 1
        assert info["changes"][0]["fields"] == ["discovery_time"]
    finally:
        admin_audit.end(token)


async def test_credential_lifecycle_records_field_names_only(store):
    from shared import admin_audit

    info, token = admin_audit.begin("Create tenant credential")
    try:
        async with store.factory() as db:
            admin_audit.watch(db)
            secret = models.TenantSecret(tenant_id=store.tenant, name="private label",
                                         type="fixture", encrypted_payload="private material")
            db.add(secret)
            await db.commit()
            secret.encrypted_payload = "new private material"
            await db.commit()
            await db.delete(secret)
            await db.commit()
        created, rotated, removed = info["changes"]
        assert [c["kind"] for c in info["changes"]] == ["create", "update", "delete"]
        assert created["id"] == rotated["id"] == removed["id"]
        assert rotated["fields"] == ["encrypted_payload"]
        assert "private" not in str(info)
    finally:
        admin_audit.end(token)
