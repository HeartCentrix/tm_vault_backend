"""Export preparation audit, tasks and CSV against a disposable database."""
import csv
import io
from types import SimpleNamespace
from uuid import UUID, uuid4
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from shared import models
from test_file_download_s3_postgres import drive, DOCX, _load
from test_job_cancel_busy_archive_postgres import js
from test_chat_catalogue_generic_exports import restore_api

pytestmark = pytest.mark.integration


async def check(drive, monkeypatch, ids, status, operation="EXPORT"):
    audit = _load("export_activity_api", "services/audit-service/main.py")
    monkeypatch.setattr(audit, "async_session_factory", drive.factory)
    for group in ("batch", "job"):
        params = dict(tenantId=str(drive.tenant), serviceType="m365", operation=operation, status=status,
                      start_date=None, end_date=None, group=group)
        data = await audit.list_activities(page=1, size=50, **params)
        assert data["total"] == len(ids)
        assert {row["id"] for row in data["items"]} == ids
        for row in data["items"]:
            assert row["operation"] == operation and row["status"] == status
            assert bool(row["finish_time"]) == (status != "In Progress")
        response = await audit.export_activity_csv(**params)
        rows = list(csv.reader(io.StringIO("".join([part async for part in response.body_iterator]))))[1:]
        assert len(rows) == len(ids) and {row[0] for row in rows if row[2] == operation} == ids
        for other in ({"serviceType": "azure"}, {"operation": "EXPORT" if operation == "RESTORE" else "RESTORE"}, {"tenantId": str(uuid4())}):
            assert (await audit.list_activities(page=1, size=50, **{**params, **other}))["total"] == 0


def caller(drive):
    return {"id": str(uuid4()), "email": "operator@example.invalid", "roles": ["RESTORE_OPERATOR"],
            "tenant_ids": [str(drive.tenant)]}


@pytest.mark.parametrize("route,kind,mode", [
    ("export", "EXPORT_ZIP", "success"), ("restore", "DOWNLOAD", "partial"),
    ("restore", "EXPORT_PST", "error"), ("export", "EXPORT_ZIP", "dispatch"),
    ("restore", "DOWNLOAD", "disabled"), ("export", "EXPORT_PST", "confirm"),
])
async def test_lifecycle(drive, js, restore_api, monkeypatch, route, kind, mode):
    sid = await drive.snapshot(5)
    item = await drive.item(sid, "report", "ONEDRIVE_FILE", DOCX, {})
    user = caller(drive)
    monkeypatch.setattr(restore_api, "async_session_factory", drive.factory)
    worker = restore_api.RestoreWorker()
    worker.count_snapshot_items = AsyncMock(return_value=1)

    async def export(*args):
        if mode == "error":
            raise ValueError("private provider error")
        return {"exported_count": 1, "failed_count": int(mode == "partial"), "blob_path": "private/path"}

    worker.export_as_zip = worker.export_download = worker.export_as_pst = export
    messages = []

    async def publish(queue, message, **kwargs):
        messages.append((message, len(drive.audits)))
        if mode == "confirm":
            await worker.process_restore_message(message)
        if mode in ("dispatch", "confirm"):
            raise TimeoutError("private broker details")

    monkeypatch.setattr(js.settings, "RABBITMQ_ENABLED", mode != "disabled")
    monkeypatch.setattr(js, "message_bus", SimpleNamespace(exchange=True, publish=publish))
    body = {"restoreType": kind, "itemIds": [str(item)], "userId": "private", "userEmail": "private"}
    async with drive.factory() as db:
        submit = js.trigger_export if route == "export" else js.trigger_restore
        if mode in ("dispatch", "disabled"):
            with pytest.raises(HTTPException) as exc:
                await submit(body, db, user)
            assert exc.value.status_code == 503
        else:
            await submit(body, db, user)
    if mode != "disabled":
        (message, before), = messages
        assert before == 1
    jid = drive.audits[0]["job_id"]
    if mode not in ("dispatch", "disabled", "confirm"):
        await check(drive, monkeypatch, {jid}, "In Progress")
        if mode == "error":
            with pytest.raises(ValueError, match="private provider"):
                await worker.process_restore_message(message)
        else:
            await worker.process_restore_message(message)
    if messages:
        await worker.process_restore_message(message)
    failed = mode in ("error", "dispatch", "disabled")
    expected = [("EXPORT_TRIGGERED", "IN_PROGRESS")]
    if mode not in ("dispatch", "disabled"):
        expected.append(("EXPORT_RUNNING", "IN_PROGRESS"))
    expected.append(("EXPORT_FAILED", "FAILURE") if failed else
                    ("EXPORT_COMPLETED", "PARTIAL" if mode == "partial" else "SUCCESS"))
    assert [(e["action"], e["outcome"]) for e in drive.audits] == expected
    audit = _load("export_activity_api", "services/audit-service/main.py")
    monkeypatch.setattr(audit, "async_session_factory", drive.factory)
    for event in drive.audits:
        assert event["job_id"] == jid and event["snapshot_id"] == str(sid)
        assert event["actor_id"] == user["id"] and event["actor_email"] == user["email"]
        assert event["resource_id"] == str(drive.resource) and event["tenant_id"] == str(drive.tenant)
        assert "private" not in str(event)
        await audit.create_audit_event(event)
    if not failed:
        assert drive.audits[-1]["details"]["exported_count"] == 1
    await check(drive, monkeypatch, {jid}, "Failed" if failed else "Partial" if mode == "partial" else "Done")


async def test_all_active_states_and_legacy_export(drive, monkeypatch):
    ids = set()
    async with drive.factory.begin() as db:
        for state in ("PENDING", "QUEUED", "RUNNING", "RETRYING", "CANCELLING"):
            jid = uuid4()
            ids.add(str(jid))
            db.add(models.Job(id=jid, tenant_id=drive.tenant, resource_id=drive.resource,
                type=models.JobType.RESTORE, status=models.JobStatus(state), spec={"restoreType": "EXPORT_ZIP"}))
    await check(drive, monkeypatch, ids, "In Progress")


@pytest.mark.parametrize("action", ["cancel", "delete", "dispatch"])
async def test_chat_request_and_terminal(drive, js, monkeypatch, action):
    import chat_export as chat
    sid = await drive.snapshot(5)
    item = await drive.item(sid, "chat", "CHAT_MESSAGE", None, {})
    user = caller(drive)
    async with drive.factory.begin() as db:
        resource = await db.get(models.Resource, drive.resource)
        resource.type = models.ResourceType.USER_CHATS
    monkeypatch.setattr(chat.settings, "CHAT_EXPORT_DEFAULT_ENABLED", True)
    monkeypatch.setattr(chat.settings, "RABBITMQ_ENABLED", True)
    publish = AsyncMock(side_effect=TimeoutError("private") if action == "dispatch" else None)
    monkeypatch.setattr(chat, "message_bus", SimpleNamespace(exchange=True, publish=publish))
    monkeypatch.setattr(chat, "_resolve_counts", AsyncMock(return_value=(1, 100, "single_thread", None)))
    req = chat.ChatExportRequest(resourceId=str(drive.resource), snapshotIds=[str(sid)],
                                 itemIds=[str(item)], exportFormat="HTML")
    async with drive.factory() as db:
        if action == "dispatch":
            with pytest.raises(HTTPException) as exc:
                await chat.trigger(req, None, user, db, "once")
            assert exc.value.status_code == 503
        else:
            out = await chat.trigger(req, None, user, db, "once")
            await chat.trigger(req, None, user, db, "once")
            assert out["status"] == "PENDING"
    publish.assert_awaited_once()
    assert drive.audits[0]["action"] == "CHAT_EXPORT_START"
    jid = drive.audits[0]["job_id"]
    if action == "dispatch":
        assert drive.audits[-1]["action"] == "CHAT_EXPORT_FAILED"
        await check(drive, monkeypatch, {jid}, "Failed")
        return
    assert len(drive.audits) == 1
    await check(drive, monkeypatch, {jid}, "In Progress")
    admin = {**caller(drive), "roles": ["SUPER_ADMIN"]}
    async with drive.factory() as db:
        if action == "delete":
            await chat.force_delete(jid, admin, db)
            assert drive.audits[-1]["action"] == "CHAT_EXPORT_FORCE_DELETED"
            assert drive.audits[-1]["actor_id"] == admin["id"]
            await check(drive, monkeypatch, {jid}, "Canceled")
        else:
            await chat.cancel(jid, admin, db)
            await chat.cancel(jid, user, db)
            current = await db.get(models.Job, UUID(jid), populate_existing=True)
            assert current.spec["cancelled_by"]["id"] == admin["id"]


@pytest.mark.parametrize("action,operation,status,kind", [
    ("DISCOVERY_RUN", "DISCOVERY", "Done", "M365"),
    ("BACKUP_SKIPPED_SLA_SCOPE", "BACKUP", "Warning", "USER_ONEDRIVE"),
])
async def test_event_only_activity(drive, monkeypatch, action, operation, status, kind):
    audit = _load("export_activity_api", "services/audit-service/main.py")
    monkeypatch.setattr(audit, "async_session_factory", drive.factory)
    event_id = uuid4()
    async with drive.factory.begin() as db:
        db.add(models.AuditEvent(id=event_id, tenant_id=drive.tenant, action=action, outcome="SUCCESS",
                                 resource_type=kind, resource_name="Synthetic", details={}))
    prefix = "discovery-" if operation == "DISCOVERY" else "audit-"
    await check(drive, monkeypatch, {prefix + str(event_id)}, status, operation)


@pytest.mark.parametrize("group", ["batch", "job"])
async def test_scan_truncation_is_visible_even_when_pairs_reduce_count(drive, monkeypatch, group):
    from datetime import datetime, timedelta
    audit = _load("export_activity_api", "services/audit-service/main.py")
    monkeypatch.setattr(audit, "async_session_factory", drive.factory)
    monkeypatch.setattr(audit, "ACTIVITY_SCAN_CAP", 2)
    async with drive.factory.begin() as db:
        for n, action in enumerate(["DISCOVERY_RUN", "DISCOVERY_STARTED", "DISCOVERY_RUN"]):
            db.add(models.AuditEvent(id=uuid4(), tenant_id=drive.tenant, action=action, outcome="SUCCESS",
                occurred_at=datetime.utcnow() + timedelta(seconds=n), resource_type="M365", details={}))
    params = dict(tenantId=str(drive.tenant), serviceType="m365", operation="DISCOVERY", status=None,
                  start_date=None, end_date=None, group=group)
    data = await audit.list_activities(page=1, size=10, **params)
    assert data["total_capped"] and data["total"] == 1
    with pytest.raises(HTTPException) as exc:
        await audit.export_activity_csv(**params)
    assert exc.value.status_code == 422


async def test_write_through_export_endpoint_is_a_recovery(drive, js, monkeypatch):
    sid = await drive.snapshot(5)
    item = await drive.item(sid, "doc", "ONEDRIVE_FILE", DOCX, {})
    monkeypatch.setattr(js.settings, "RABBITMQ_ENABLED", True)
    monkeypatch.setattr(js, "message_bus", SimpleNamespace(exchange=True, publish=AsyncMock()))
    async with drive.factory() as db:
        response = await js.trigger_export({"restoreType": "IN_PLACE", "itemIds": [str(item)]}, db, caller(drive))
    event, = drive.audits
    assert event["action"] == "RESTORE_TRIGGERED"
    assert event["job_id"] == response["jobId"]
    async with drive.factory() as db:
        job = await db.get(models.Job, UUID(response["jobId"]))
        assert job.type == models.JobType.RESTORE
    await check(drive, monkeypatch, {response["jobId"]}, "In Progress", "RESTORE")


async def test_date_only_end_includes_whole_day_in_activity_audit_risk_and_csv(drive, monkeypatch):
    from datetime import datetime

    audit = _load("export_activity_api", "services/audit-service/main.py")
    monkeypatch.setattr(audit, "async_session_factory", drive.factory)
    day = "2026-02-28"
    tenant = str(drive.tenant)
    ids = []
    async with drive.factory.begin() as db:
        for stamp in (day + "T23:59:59.999999", "2026-03-01T00:00:00"):
            at = datetime.fromisoformat(stamp)
            ids.append(str(uuid4()))
            db.add(models.Job(id=UUID(ids[-1]), tenant_id=drive.tenant, resource_id=drive.resource,
                type=models.JobType.RESTORE, status=models.JobStatus.RUNNING, created_at=at,
                spec={"restoreType": "EXPORT_ZIP"}))
            db.add(models.AuditEvent(id=uuid4(), tenant_id=drive.tenant, occurred_at=at,
                action="TEST", outcome="SUCCESS", resource_name=stamp,
                details={"risk_signals": {"risk_level": "HIGH", "risk_score": 85}}))

    async def records(response):
        return list(csv.reader(io.StringIO("".join([part async for part in response.body_iterator]))))[1:]

    for group in ("job", "batch"):
        params = dict(tenantId=tenant, serviceType="m365", operation="EXPORT", status=None,
                      start_date=day, end_date=day, group=group)
        data = await audit.list_activities(page=1, size=50, **params)
        assert [row["id"] for row in data["items"]] == ids[:1]
        assert [row[0] for row in await records(await audit.export_activity_csv(**params))] == ids[:1]
        if group == "batch":
            mixed = await audit.list_activities(page=1, size=50, **{**params, "operation": None})
            assert [row["id"] for row in mixed["items"]] == ids[:1]
        params["end_date"] = day + "T12:00:00"
        assert (await audit.list_activities(page=1, size=50, **params))["total"] == 0

    dates = dict(tenantId=tenant, from_date=day, to_date=day)
    events = await audit.list_audit_events(**dates, action="TEST", outcome=None, actorType=None,
                                          resourceId=None, page=1, size=50)
    assert events["total"] == 1
    risk = await audit.get_high_risk_events(**dates, min_risk_score=20, risk_level="HIGH",
                                           page=1, size=50, sort="date", order="desc")
    assert risk["total"] == 1
    rows = await records(await audit.export_audit_csv(**dates, action="TEST"))
    assert [row[4] for row in rows] == [day + "T23:59:59.999999"]


async def test_risk_filters_precede_count_and_pagination(drive, monkeypatch):
    audit = _load("export_activity_api", "services/audit-service/main.py")
    monkeypatch.setattr(audit, "async_session_factory", drive.factory)
    async with drive.factory.begin() as db:
        for drop in (40, 50, 75, 91):
            db.add(models.AuditEvent(id=uuid4(), tenant_id=drive.tenant, action="RANSOMWARE_SIGNAL",
                                     outcome="SUCCESS", details={"drop_pct": drop}))
    params = dict(tenantId=str(drive.tenant), from_date=None, to_date=None, page=1, size=1,
                  sort="risk_score", order="desc", min_risk_score=70)
    result = await audit.get_high_risk_events(**params, risk_level=None)
    assert result["total"] == 2 and result["has_more"]
    assert result["items"][0]["risk_score"] == 90
    high = await audit.get_high_risk_events(**params, risk_level="HIGH")
    assert high["total"] == 1 and not high["has_more"]
    assert high["items"][0]["risk_score"] == 70
