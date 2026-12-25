"""Real recovery dispatch and worker state transitions with synthetic destinations."""
import asyncio
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException
from shared import models
from test_file_download_s3_postgres import drive, DOCX, _load
from test_job_cancel_busy_archive_postgres import js
from test_chat_catalogue_generic_exports import restore_api

pytestmark = pytest.mark.integration


async def run(drive, js, restore_api, monkeypatch, mode, kind="IN_PLACE"):
    audit = _load("m365_recovery_audit", "services/audit-service/main.py")
    monkeypatch.setattr(audit, "async_session_factory", drive.factory)
    monkeypatch.setattr(restore_api, "async_session_factory", drive.factory)
    sid = await drive.snapshot(5)
    item = await drive.item(sid, "report", "ONEDRIVE_FILE", DOCX, {})
    user = {"id": str(uuid4()), "email": "operator@example.invalid",
            "roles": ["RESTORE_OPERATOR"], "tenant_ids": [str(drive.tenant)]}
    other = {**user, "id": str(uuid4()), "email": "second@example.invalid"}
    worker = restore_api.RestoreWorker()
    messages = []

    async def cancel():
        for _ in range(2):
            async with drive.factory() as db:
                await js.cancel_job(messages[0]["jobId"], db, other)

    async def restore(session, items, message, spec):
        assert [i.id for i in items] == [item]
        if mode.startswith("race"):
            await cancel()
        if mode in ("error", "race_error"):
            raise RuntimeError("private provider details")
        return {"restored_count": int(mode != "empty"), "failed_count": int(mode in ("partial", "empty"))}

    worker.restore_in_place = worker.restore_cross_user = worker.restore_cross_resource = restore

    async def publish(queue, message, **kwargs):
        messages.append(message)
        if mode == "dispatch":
            raise TimeoutError("private broker details")
        if mode == "confirm":
            await worker.process_restore_message(message)
            raise TimeoutError("private lost confirm")

    monkeypatch.setattr(js.settings, "RABBITMQ_ENABLED", mode != "disabled")
    monkeypatch.setattr(js, "message_bus", SimpleNamespace(exchange=True, publish=publish))
    body = {"restoreType": kind, "itemIds": [str(item)], "userId": "private",
            "userEmail": "private", "azureRestoreParams": {"token": "private"}}
    if kind != "IN_PLACE":
        body["targetUserId" if kind == "CROSS_USER" else "targetResourceId"] = str(drive.resource)
    async with drive.factory() as db:
        if mode in ("dispatch", "disabled"):
            with pytest.raises(HTTPException) as exc:
                await js.trigger_restore(body, db, user)
            assert exc.value.status_code == 503
        else:
            reply = await js.trigger_restore(body, db, user)
            if mode == "confirm":
                assert reply["status"] == "COMPLETED"
    if mode not in ("dispatch", "disabled", "confirm"):
        async with drive.factory() as db:
            with pytest.raises(HTTPException) as denied:
                await js.cancel_job(messages[0]["jobId"], db, {**other, "tenant_ids": [str(uuid4())]})
            assert denied.value.status_code == 403
        message, = messages
        message.update(tenantId=str(uuid4()), resourceType="private", userId="private")
        if mode == "cancel":
            await cancel()
        if mode == "error":
            with pytest.raises(RuntimeError, match="private provider"):
                await worker.process_restore_message(message)
        else:
            await worker.process_restore_message(message)
        await worker.process_restore_message(message)  # redelivery must be silent

    status, outcome, label = {
        "partial": ("PARTIAL", "PARTIAL", "Partial"),
        "success": ("COMPLETED", "SUCCESS", "Done"),
        "confirm": ("COMPLETED", "SUCCESS", "Done"),
    }.get(mode, ("CANCELLED", "CANCELLED", "Canceled") if mode.startswith(("race", "cancel"))
          else ("FAILED", "FAILURE", "Failed"))
    expected = [("RESTORE_TRIGGERED", "IN_PROGRESS")]
    if mode not in ("dispatch", "disabled", "cancel"):
        expected.append(("RESTORE_RUNNING", "IN_PROGRESS"))
    expected.append(("RESTORE_" + ("COMPLETED" if status == "PARTIAL" else status), outcome))
    assert [(e["action"], e["outcome"]) for e in drive.audits] == expected
    jid = drive.audits[0]["job_id"]
    for event in drive.audits:
        assert "private" not in str(event)
        assert event["job_id"] == jid and event["snapshot_id"] == str(sid)
        assert event["tenant_id"] == str(drive.tenant) and event["resource_id"] == str(drive.resource)
        assert event["resource_type"] == "USER_ONEDRIVE"
        actor = other if event["action"] == "RESTORE_CANCELLED" else user
        assert event["actor_id"] == actor["id"] and event["actor_email"] == actor["email"]
        details = event["details"]
        assert details["restore_type"] == kind and details["item_count"] == details["snapshot_count"] == 1
        if kind != "IN_PLACE":
            assert details["destination_resource_id"] == str(drive.resource)
        await audit.create_audit_event(event)
    feed = await audit.list_audit_events(tenantId=str(drive.tenant), action=None, outcome=None,
        resourceId=str(drive.resource), actorType=None, from_date=None, to_date=None, page=1, size=10)
    assert [(e["action"], e["outcome"]) for e in reversed(feed["items"])] == expected
    if mode == "partial":
        assert details["restored_count"] == details["failed_count"] == 1
    if mode.startswith("race"):
        assert details["provider_may_continue"]
    async with drive.factory() as db:
        job = await db.get(models.Job, UUID(jid))
        assert job.status.value == status and job.completed_at
    for group in ("batch", "job"):
        params = dict(tenantId=str(drive.tenant), serviceType="m365", operation="RESTORE", status=None,
                      start_date=None, end_date=None, page=1, size=10, group=group)
        row, = (await audit.list_activities(**params))["items"]
        assert row["status"] == label and row["finish_time"] and row["id"] == jid
        if mode.startswith("race"):
            assert "Microsoft 365" in row["details"]
        assert (await audit.list_activities(**{**params, "serviceType": "azure"}))["total"] == 0


@pytest.mark.parametrize("mode", ["success", "partial", "empty", "error", "dispatch", "disabled",
                                  "confirm", "cancel", "race", "race_error"])
async def test_lifecycle(drive, js, restore_api, monkeypatch, mode):
    await run(drive, js, restore_api, monkeypatch, mode)


@pytest.mark.parametrize("kind", ["CROSS_USER", "CROSS_RESOURCE"])
async def test_destination(drive, js, restore_api, monkeypatch, kind):
    await run(drive, js, restore_api, monkeypatch, "success", kind)
