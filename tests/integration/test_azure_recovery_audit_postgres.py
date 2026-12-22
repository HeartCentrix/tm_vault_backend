"""Recovery lifecycle with synthetic Azure handlers and independent database sessions."""
import asyncio
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException
from shared import models
from test_file_download_s3_postgres import drive
from test_job_cancel_busy_archive_postgres import js
from test_azure_download_audit_postgres import setup

pytestmark = pytest.mark.integration
USER = {"id": str(uuid4()), "email": "operator@example.invalid", "roles": ["SUPER_ADMIN"]}
CANCELLER = {**USER, "id": str(uuid4()), "email": "second@example.invalid"}

spec = importlib.util.spec_from_file_location("offline_azure_tests",
    Path(__file__).parents[1] / "workers/test_azure_recovery_integrity.py")
offline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(offline)
azure = offline.azure


async def begin(drive, js, azure, monkeypatch, *, kind="AZURE_SQL_DB", mode="FULL", unavailable=False):
    audit, sid = await setup(drive, monkeypatch, kind)
    monkeypatch.setattr(azure.main, "async_session_factory", drive.factory)
    worker = azure.main.AzureWorkloadWorker()
    published = []

    async def publish(queue, message, **kwargs):
        published.append((queue, message, len(drive.audits)))
        if unavailable:
            raise TimeoutError("private broker details")

    monkeypatch.setattr(js.settings, "RABBITMQ_ENABLED", True)
    monkeypatch.setattr(js, "message_bus", SimpleNamespace(exchange=True, publish=publish))
    async with drive.factory() as db:
        try:
            await js.trigger_restore({
                "restoreType": "OUT_OF_PLACE", "snapshotIds": [str(sid)], "azureRestoreMode": mode,
                "azureRestoreParams": {"target_database_name": "restored", "disk_name": "os",
                                       "password": "private fixture"},
            }, db, USER)
        except HTTPException as exc:
            if not unavailable or exc.status_code != 503:
                raise
        else:
            assert not unavailable
    (queue, message, before_publish), = published
    assert before_publish == 1
    return SimpleNamespace(sid=sid, audit=audit, worker=worker, queue=queue, message=message,
                           jid=UUID(message["jobId"]))


async def check(drive, ctx, expected, status):
    assert [(e["action"], e["outcome"]) for e in drive.audits] == expected
    for event in drive.audits:
        assert event["job_id"] == str(ctx.jid) and event["snapshot_id"] == str(ctx.sid)
        assert event["tenant_id"] == str(drive.tenant) and event["resource_id"] == str(drive.resource)
        actor = CANCELLER if event["action"] == "RESTORE_CANCELLED" else USER
        assert event["actor_id"] == actor["id"] and event["actor_email"] == actor["email"]
        assert "private" not in str(event)
        await ctx.audit.create_audit_event(event)
    feed = await ctx.audit.list_audit_events(tenantId=str(drive.tenant), action=None, outcome=None,
        resourceId=str(drive.resource), actorType=None, from_date=None, to_date=None, page=1, size=10)
    assert [(e["action"], e["outcome"]) for e in reversed(feed["items"])] == expected
    async with drive.factory() as db:
        job = await db.get(models.Job, ctx.jid)
        assert job.completed_at is not None
        assert job.status.value == status
    for group in ("batch", "job"):
        params = dict(tenantId=str(drive.tenant), serviceType="azure", operation="RESTORE", status=None,
                      start_date=None, end_date=None, page=1, size=10, group=group)
        row, = (await ctx.audit.list_activities(**params))["items"]
        assert row["status"] == {"COMPLETED":"Done", "FAILED":"Failed", "CANCELLED":"Canceled"}[status]
        assert row["finish_time"] and row["id"] == str(ctx.jid)
        if expected[-1][0] == "RESTORE_PROVIDER_FINISHED":
            assert "Azure" in row["details"]
        assert (await ctx.audit.list_activities(**{**params, "serviceType": "m365"}))["total"] == 0


TRIGGER = ("RESTORE_TRIGGERED", "IN_PROGRESS")
RUNNING = ("RESTORE_RUNNING", "IN_PROGRESS")
FAILURE = ("RESTORE_FAILED", "FAILURE")
CANCEL = ("RESTORE_CANCELLED", "CANCELLED")


@pytest.mark.parametrize("kind,mode,handler,method", [
    ("AZURE_VM", "FULL_VM", "vm", "restore_vm"),
    ("AZURE_VM", "DISK", "vm", "restore_disk"),
    ("AZURE_SQL_DB", "FULL", "sql", "restore_full"),
    ("AZURE_SQL_DB", "SCHEMA_ONLY", "sql", "restore_schema_only"),
    ("AZURE_SQL_DB", "PITR", "sql", "restore_pitr"),
    ("AZURE_POSTGRESQL", "DATA_ONLY", "pg", "restore"),
    ("AZURE_POSTGRESQL_SINGLE", "FULL", "pg", "restore"),
])
async def test_complete_once(drive, js, azure, monkeypatch, kind, mode, handler, method):
    ctx = await begin(drive, js, azure, monkeypatch, kind=kind, mode=mode)
    run = AsyncMock(return_value={"success": True, "rows_restored": 4})
    monkeypatch.setattr(getattr(ctx.worker, handler + "_restore_handler"), method, run)
    for _ in range(2):
        await ctx.worker.process_restore_message(ctx.queue, ctx.message)
    run.assert_awaited_once()
    await check(drive, ctx, [TRIGGER, RUNNING, ("RESTORE_COMPLETED", "SUCCESS")], "COMPLETED")
    assert all(e["details"]["azure_restore_mode"] == mode for e in drive.audits)


@pytest.mark.parametrize("issue", ["publish", "missing", "handler", "crash"])
async def test_terminal_failure(drive, js, azure, monkeypatch, issue):
    ctx = await begin(drive, js, azure, monkeypatch, unavailable=issue == "publish")
    if issue == "missing":
        ctx.message["snapshotIds"] = []
    run = AsyncMock(return_value={"success": False, "error": "private error"},
                    side_effect=RuntimeError("private crash") if issue == "crash" else None)
    monkeypatch.setattr(ctx.worker.sql_restore_handler, "restore_full", run)
    await ctx.worker.process_restore_message(ctx.queue, ctx.message)
    early = issue in ("publish", "missing")
    assert run.await_count == (0 if early else 1)
    await check(drive, ctx, [TRIGGER, *([] if early else [RUNNING]), FAILURE], "FAILED")


@pytest.mark.parametrize("started", [False, True])
async def test_cancel_fences_late_result(drive, js, azure, monkeypatch, started):
    ctx = await begin(drive, js, azure, monkeypatch)
    entered, release = asyncio.Event(), asyncio.Event()

    async def operation(*args):
        entered.set()
        await release.wait()
        return {"success": True}

    run = AsyncMock(side_effect=operation)
    monkeypatch.setattr(ctx.worker.sql_restore_handler, "restore_full", run)
    if started:
        task = asyncio.create_task(ctx.worker.process_restore_message(ctx.queue, ctx.message))
        await asyncio.wait_for(entered.wait(), 5)
    try:
        for _ in range(2):
            async with drive.factory() as db:
                await js.cancel_job(str(ctx.jid), db, CANCELLER)
    finally:
        release.set()
        if started:
            await task
    await ctx.worker.process_restore_message(ctx.queue, ctx.message)
    assert run.await_count == int(started)
    expected = [TRIGGER, RUNNING, CANCEL, ("RESTORE_PROVIDER_FINISHED", "SUCCESS")] if started else [TRIGGER, CANCEL]
    await check(drive, ctx, expected, "CANCELLED")


async def test_cancellation_during_running_audit_prevents_dispatch(drive, js, azure, monkeypatch):
    ctx = await begin(drive, js, azure, monkeypatch)
    original = ctx.worker._audit_restore_event
    run = AsyncMock()
    monkeypatch.setattr(ctx.worker.sql_restore_handler, "restore_full", run)

    async def cancel_during_emit(**fields):
        await original(**fields)
        if fields["action"] == "RESTORE_RUNNING":
            async with drive.factory() as db:
                await js.cancel_job(str(ctx.jid), db, CANCELLER)

    ctx.worker._audit_restore_event = cancel_during_emit
    await ctx.worker.process_restore_message(ctx.queue, ctx.message)
    run.assert_not_awaited()
    await check(drive, ctx, [TRIGGER, RUNNING, CANCEL, ("RESTORE_PROVIDER_FINISHED", "CANCELLED")], "CANCELLED")


async def test_late_cancel_does_not_overwrite_success(drive, js, azure, monkeypatch):
    ctx = await begin(drive, js, azure, monkeypatch)
    monkeypatch.setattr(ctx.worker.sql_restore_handler, "restore_full", AsyncMock(return_value={"success": True}))
    await ctx.worker.process_restore_message(ctx.queue, ctx.message)
    async with drive.factory() as db:
        with pytest.raises(HTTPException) as exc:
            await js.cancel_job(str(ctx.jid), db, CANCELLER)
        assert exc.value.status_code == 409
    await check(drive, ctx, [TRIGGER, RUNNING, ("RESTORE_COMPLETED", "SUCCESS")], "COMPLETED")


async def test_lost_delivery_records_unconfirmed_recovery_without_reapplying(drive, js, azure, monkeypatch):
    ctx = await begin(drive, js, azure, monkeypatch)
    run = AsyncMock(side_effect=asyncio.CancelledError)
    monkeypatch.setattr(ctx.worker.sql_restore_handler, "restore_full", run)
    with pytest.raises(asyncio.CancelledError):
        await ctx.worker.process_restore_message(ctx.queue, ctx.message)
    for _ in range(2):
        await ctx.worker.process_restore_message(ctx.queue, ctx.message, redelivery=True)
    run.assert_awaited_once()
    await check(drive, ctx, [TRIGGER, RUNNING, FAILURE], "FAILED")
    assert drive.audits[-1]["details"]["provider_may_continue"] is True
