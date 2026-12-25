"""Failure diagnostics should survive shaping, grouping, polling and retention."""
from datetime import datetime
from uuid import uuid4

import pytest
from sqlalchemy import select

from shared import models
from test_job_status_partial_postgres import store, _partial_batch, _as
from test_job_rollup_in_progress_postgres import _js

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def fixed_text(monkeypatch):
    """Decision D1, the dev-ak side: only fixed sentences. The recorded reason (master's side, the default) is
    checked in test_audit_batch_children_in_progress_postgres.py and test_failure_diagnostics.py."""
    from shared import job_outcome
    monkeypatch.setattr(job_outcome, "SHOW_RECORDED_REASON", False)


@pytest.mark.parametrize("kind", ["EXPORT", "RESTORE"])
async def test_failed_items_without_manual_actions(store, monkeypatch, kind):
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    async with store.factory.begin() as db:
        count = "exported_count" if kind == "EXPORT" else "restored_count"
        job = models.Job(id=uuid4(), tenant_id=store.tenant, resource_id=store.resource,
                         type=models.JobType(kind), status=models.JobStatus.FAILED, error_message="private message", completed_at=datetime.utcnow(),
                         result={count: 2, "failed_count": 1, "failed_items": [
                             {"name": "private subject", "reason": "403 Forbidden https://private.invalid/path"}]})
        db.add(job)
        response = _js._build_job_response(job, None)
        assert "Access denied" in response.errorMessage and "private" not in response.errorMessage
        assert response.outcome["diagnostic"]["code"] == "ACCESS_DENIED"
        assert "Access denied" in _js._job_status_body(job)["outcome"]["summary"]
    for group in ("batch", "job"):
        params = dict(tenantId=str(store.tenant), serviceType=None, operation=kind, status="Failed",
                      start_date=None, end_date=None, group=group)
        row, = (await _as.list_activities(**params, page=1, size=10))["items"]
        assert "1 of 3 items failed" in row["details"] and "Access denied" in row["details"]
        assert "private" not in row["details"] and "Completed" not in row["details"]
        report = await _as.export_activity_csv(**params)
        csv_text = "".join([part async for part in report.body_iterator])
        assert "Access denied" in csv_text and "private" not in csv_text


async def test_failed_backup_snapshot(store, monkeypatch):
    await _partial_batch(store)
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    async with store.factory.begin() as db:
        job = await db.scalar(select(models.Job).where(models.Job.status == models.JobStatus.PARTIAL))
        job.status = models.JobStatus.FAILED
        job.error_message = "private message"
        snap = await db.scalar(select(models.Snapshot).where(models.Snapshot.job_id == job.id))
        snap.status = models.SnapshotStatus.FAILED
        snap.extra_data = {"failure_reason": "checksum mismatch private"}
        jid = job.id
    async with store.factory() as db:
        job = await db.get(models.Job, jid)
        roll = (await _js._job_rollup_bulk(db, [jid])).get(str(jid))
        response = _js._build_job_response(job, roll)
        assert "integrity" in response.errorMessage and "private" not in response.errorMessage
    params = dict(tenantId=str(store.tenant), serviceType=None, operation="BACKUP", status="Failed",
                  start_date=None, end_date=None, group="job")
    row, = (await _as.list_activities(**params, page=1, size=10))["items"]
    assert "integrity" in row["details"] and "private" not in row["details"]
