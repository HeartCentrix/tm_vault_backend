"""Simulated Azure reads, real audit ingestion and both PostgreSQL Activity views."""
from uuid import uuid4
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from shared import models
from test_file_download_s3_postgres import drive, _load, fetch

pytestmark = pytest.mark.integration
USER = {"id": str(uuid4()), "email": "operator@example.invalid", "roles": ["ADMIN"]}


async def setup(drive, monkeypatch, kind="AZURE_VM"):
    audit = _load("azure_download_activity", "services/audit-service/main.py")
    monkeypatch.setattr(audit, "async_session_factory", drive.factory)
    async with drive.factory.begin() as db:
        res = await db.get(models.Resource, drive.resource)
        res.type = models.ResourceType(kind)
        res.display_name = "Synthetic Azure"
        res.azure_subscription_id = "synthetic"
        res.azure_resource_group = "example"
        tenant = await db.get(models.Tenant, drive.tenant)
        tenant.external_tenant_id = str(uuid4())
    return audit, await drive.snapshot(1)


async def send_body(response, *, disconnect=False):
    async def send(message):
        if disconnect and message["type"] == "http.response.body":
            raise BrokenPipeError()
    async def receive():
        import asyncio
        await asyncio.Event().wait()
    await response({"type": "http", "asgi": {"spec_version": "2.4"}}, receive, send)


async def check_activity(audit, drive, sid, outcomes, action, status):
    assert [a["outcome"] for a in drive.audits] == outcomes
    assert len({a["details"]["download_id"] for a in drive.audits}) == 1
    for event in drive.audits:
        assert event["action"] == action
        assert event["snapshot_id"] == str(sid)
        assert event["actor_id"] == USER["id"] and event["actor_email"] == USER["email"]
        assert event["resource_id"] == str(drive.resource)
        await audit.create_audit_event(event)
    for group in ("batch", "job"):
        params = dict(tenantId=str(drive.tenant), serviceType="azure", start_date=None, end_date=None,
                      operation="DOWNLOAD", status=None, page=1, size=5, group=group)
        rows = await audit.list_activities(**params)
        assert rows["total"] == 1
        row, = rows["items"]
        assert row["status"] == status and row["object"] == "Synthetic Azure"
        assert row["operation"] == "DOWNLOAD" and row["finish_time"]
        for override in (dict(serviceType="m365"), dict(tenantId=str(uuid4())), dict(status="In Progress")):
            assert (await audit.list_activities(**{**params, **override}))["total"] == 0
        assert (await audit.list_activities(**{**params, "operation": None, "status": status}))["total"] >= 1


@pytest.mark.parametrize("kind,mode", [("AZURE_SQL_DB", "success"), ("AZURE_POSTGRESQL", "missing"),
                                       ("AZURE_POSTGRESQL_SINGLE", "disconnect")])
async def test_database_download(drive, monkeypatch, kind, mode):
    audit, sid = await setup(drive, monkeypatch, kind)
    item = await drive.item(sid, "db", "AZURE_DB_CONFIG", None,
                            {} if mode == "missing" else {"raw": {"example": "test"}})
    async with drive.factory() as db:
        async def export():
            return await drive.api.azure_db_export(str(sid), str(item), None, db, USER)
        if mode == "missing":
            with pytest.raises(HTTPException) as exc:
                await export()
            assert exc.value.status_code == 502
            terminal, status = "FAILURE", "Failed"
        else:
            response = await export()
            assert [a["outcome"] for a in drive.audits] == ["IN_PROGRESS"]
            if mode == "disconnect":
                with pytest.raises(Exception):
                    await send_body(response, disconnect=True)
                terminal, status = "CANCELLED", "Canceled"
            else:
                await send_body(response)
                terminal, status = "SUCCESS", "Done"
    await check_activity(audit, drive, sid, ["IN_PROGRESS", terminal], "AZURE_DB_DOWNLOAD", status)


async def test_vm_browser_handoff(drive, monkeypatch):
    audit, sid = await setup(drive, monkeypatch)
    item = await drive.item(sid, "nic", "AZURE_VM_NIC", None, {})
    key = str(uuid4())
    async with drive.factory() as db:
        for state in ("IN_PROGRESS", "SUCCESS"):
            await drive.api.azure_item_download_audit(str(item), {
                "downloadId": key, "outcome": state, "action": "OTHER", "notes": "private",
            }, db, USER)
    assert "private" not in str(drive.audits)
    await check_activity(audit, drive, sid, ["IN_PROGRESS", "SUCCESS"], "AZURE_VM_DOWNLOAD", "Done")


@pytest.mark.parametrize("mode", ["success", "partial", "failed"])
async def test_volume_download(drive, monkeypatch, mode):
    audit, sid = await setup(drive, monkeypatch)
    item = await drive.item(sid, "volume", "AZURE_VM_VOLUME", None, {"mount_point": "/data"})
    monkeypatch.setattr(drive.api, "_arm_token_for_tenant", AsyncMock(return_value="fixture"))
    monkeypatch.setattr(drive.api, "_run_script", AsyncMock(return_value="F\n4"))
    monkeypatch.setattr(drive.api, "_vm_read_file_bytes", AsyncMock(side_effect=[b"test", None] if mode != "failed" else [None]))
    paths = ["/data/example"] + (["/data/other"] if mode == "partial" else [])
    async with drive.factory() as db:
        async def run():
            return await drive.api.azure_vm_volume_download(str(item), {"paths": paths}, db, USER)
        if mode == "failed":
            with pytest.raises(HTTPException):
                await run()
        else:
            await send_body(await run())
    result, status = {"success": ("SUCCESS", "Done"), "partial": ("PARTIAL", "Partial"),
                      "failed": ("FAILURE", "Failed")}[mode]
    await check_activity(audit, drive, sid, ["IN_PROGRESS", result], "AZURE_VM_DOWNLOAD", status)


@pytest.mark.parametrize("kind", ["AZURE_VM_CONFIG", "AZURE_VM_DISK", "AZURE_VM_NIC", "AZURE_VM_PUBLIC_IP"])
async def test_generic_content_has_one_azure_pair_and_preview_has_none(drive, monkeypatch, kind):
    audit, sid = await setup(drive, monkeypatch)
    item = await drive.item(sid, kind, kind, None, {"raw": {"example": True}})
    async with drive.factory() as db:
        await drive.api.snapshot_item_content(str(sid), str(item), False, db, USER)
        assert not drive.audits
    response = await fetch(drive, sid, item, USER)
    assert response.status_code == 200 and response.json()["content"]["example"] is True
    await check_activity(audit, drive, sid, ["IN_PROGRESS", "SUCCESS"], "AZURE_VM_DOWNLOAD", "Done")


async def test_database_partial_and_activity_csv(drive, monkeypatch):
    audit, sid = await setup(drive, monkeypatch, "AZURE_SQL_DB")
    config = await drive.item(sid, "config", "AZURE_DB_CONFIG", None, {"raw": {"example": 1}})
    missing = await drive.item(sid, "schema", "AZURE_DB_SCHEMA_FILE", None, {})
    async with drive.factory() as db:
        await send_body(await drive.api.azure_db_export(str(sid), f"{config},{missing}", None, db, USER))
    await check_activity(audit, drive, sid, ["IN_PROGRESS", "PARTIAL"], "AZURE_DB_DOWNLOAD", "Partial")
    for group in ("batch", "job"):
        response = await audit.export_activity_csv(tenantId=str(drive.tenant), serviceType="azure",
            start_date=None, end_date=None, operation="DOWNLOAD", status="Partial", group=group)
        csv = "".join([part async for part in response.body_iterator])
        assert csv.count("DOWNLOAD") == 1 and "1 unavailable" in csv


async def test_invalid_browser_outcome_rejected(drive, monkeypatch):
    _, sid = await setup(drive, monkeypatch)
    item = await drive.item(sid, "vm", "AZURE_VM_CONFIG", None, {})
    async with drive.factory() as db:
        with pytest.raises(HTTPException) as exc:
            await drive.api.azure_item_download_audit(str(item), {"outcome": "INVALID"}, db, USER)
        assert exc.value.status_code == 400
    assert drive.audits == []
