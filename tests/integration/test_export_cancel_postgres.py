"""Exercise job cancellation and the restore worker with independent database sessions."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from fastapi import HTTPException
from sqlalchemy import update

from shared.models import Job, JobType, JobStatus as Status
from test_chat_catalogue_postgres import store  # noqa: F401
from test_chat_catalogue_generic_exports import worker, restore_api  # noqa: F401
from test_job_cancel_busy_archive_postgres import js  # noqa: F401

pytestmark = pytest.mark.integration


async def create(store, state=Status.QUEUED, kind=JobType.EXPORT, mode="EXPORT_ZIP"):
    jid = uuid4()
    async with store.factory.begin() as session:
        session.add(Job(id=jid, tenant_id=store.tenant, resource_id=store.resource, type=kind, status=state,
                        spec={"restore_type": mode}, progress_pct=12))
    return jid


@pytest.fixture
def audits(monkeypatch):
    events = []

    async def record(client, url, **kwargs):
        events.append(kwargs["json"])
        return httpx.Response(200)

    monkeypatch.setattr(httpx.AsyncClient, "post", record)
    return events


async def cancel(js, store, jid):
    async with store.factory.begin() as db:
        await js.cancel_job(str(jid), db, user={"id": str(uuid4()), "roles": ["SUPER_ADMIN"]})


@pytest.mark.parametrize("state", [Status.QUEUED, Status.RUNNING, Status.RETRYING, Status.PENDING])
@pytest.mark.parametrize("kind", [JobType.EXPORT, JobType.RESTORE])
async def test_cancel_is_idempotent_and_redelivery_does_no_work(store, js, worker, audits, state, kind):
    jid = await create(store, state, kind)
    await asyncio.gather(cancel(js, store, jid), cancel(js, store, jid))
    worker.semaphore = asyncio.Semaphore(1)
    worker.fetch_snapshot_items = AsyncMock()
    await worker.process_restore_message({"jobId": str(jid), "restoreType": "EXPORT_ZIP"})
    worker.fetch_snapshot_items.assert_not_awaited()
    async with store.factory() as db:
        job = await db.get(Job, jid)
        assert job.status == Status.CANCELLED and job.completed_at and job.progress_pct == 12
    event, = audits
    assert event["action"] == "EXPORT_CANCELLED" and event["outcome"] == "CANCELLED"
    assert event["job_id"] == str(jid) and event["tenant_id"] == str(store.tenant)


async def test_completed_export_wins_against_late_cancel(store, js, monkeypatch, audits):
    jid = await create(store, Status.RUNNING)

    async def finish(db, user, job):
        async with store.factory.begin() as other:
            await other.execute(update(Job).where(Job.id == jid).values(status=Status.PARTIAL, result={"file": "saved"}))

    monkeypatch.setattr(js, "ensure_job_access", finish)
    with pytest.raises(HTTPException) as error:
        await cancel(js, store, jid)
    assert error.value.status_code == 409 and not audits
    async with store.factory() as db:
        job = await db.get(Job, jid)
        assert job.status == Status.PARTIAL and job.result == {"file": "saved"}


@pytest.mark.parametrize("mode", ["EXPORT_PST", "EXPORT_ZIP", "DOWNLOAD"])
@pytest.mark.parametrize("finish", ["late_success", "late_failure", "blocked"])
async def test_cancel_during_export_stops_work_and_fences_outcome(
        store, js, worker, restore_api, monkeypatch, audits, mode, finish):
    jid = await create(store, mode=mode)
    monkeypatch.setattr(restore_api, "_EXPORT_CANCEL_INTERVAL", 0.02, raising=False)
    worker.semaphore = asyncio.Semaphore(1)
    worker.log_audit_event = AsyncMock()
    worker.fetch_snapshot_items = AsyncMock(return_value=[SimpleNamespace(item_type="EMAIL")])
    worker.count_snapshot_items = AsyncMock(return_value=1)
    started, stopped = asyncio.Event(), asyncio.Event()

    async def export(*args):
        started.set()
        try:
            if finish == "blocked":
                await asyncio.Event().wait()
            else:
                await cancel(js, store, jid)
            if finish == "late_failure":
                raise RuntimeError("source closed after cancellation")
            return {"exported_count": 1, "blob_path": "late.zip"}
        finally:
            stopped.set()

    worker.export_as_zip = worker.export_as_pst = worker.export_download = export
    task = asyncio.create_task(worker.process_restore_message({"jobId": str(jid), "restoreType": mode}))
    try:
        if finish == "blocked":
            await asyncio.wait_for(started.wait(), 3)
            await cancel(js, store, jid)
        await asyncio.wait_for(task, 3)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert stopped.is_set() and not worker.semaphore.locked()
    await worker._job_progress_writer(jid)(99, 10)
    async with store.factory() as db:
        job = await db.get(Job, jid)
        assert job.status == Status.CANCELLED and job.progress_pct < 99
        assert not (job.result or {}).get("blob_path") and not job.error_message
    assert [a["action"] for a in audits] == ["EXPORT_CANCELLED"]
    assert all(c.kwargs["outcome"] == "IN_PROGRESS" for c in worker.log_audit_event.await_args_list)


@pytest.mark.parametrize("action", ["start", "finish", "fail"])
async def test_stale_worker_cannot_revive_or_finish_a_cancelled_export(store, worker, action):
    jid = await create(store, Status.QUEUED if action == "start" else Status.RUNNING)
    async with store.factory() as session:
        cached = await session.get(Job, jid)
        async with store.factory.begin() as other:
            await other.execute(update(Job).where(Job.id == jid).values(status=Status.CANCELLED))
        try:
            if action == "fail":
                await worker.handle_restore_failure(session, jid, RuntimeError("too late"))
            else:
                status = Status.RUNNING if action == "start" else Status.COMPLETED
                await worker.update_job_status(session, jid, status)
            await session.commit()
        except Exception as error:
            assert "active" in str(error)
            await session.rollback()
        assert cached is not None
    async with store.factory() as db:
        assert (await db.get(Job, jid)).status == Status.CANCELLED
