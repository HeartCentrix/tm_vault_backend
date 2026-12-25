"""Partial evidence should survive shaping, grouping, polling and retention."""
from datetime import datetime
from uuid import uuid4

import csv
import io

import pytest
from sqlalchemy import select, delete

from shared import models
from test_job_status_partial_postgres import store, _partial_batch, _as
from test_job_rollup_in_progress_postgres import _js

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("pruned", [False, True])
@pytest.mark.parametrize("bulk", [False, True])
async def test_backup_reason_in_job_activity_and_reports(store, monkeypatch, pruned, bulk):
    from shared import batch_rollup
    monkeypatch.setattr(batch_rollup, "WARN_FROM_JOBS", pruned)   # decision D2: only the dev-ak side warns once pruned
    await _partial_batch(store)
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    async with store.factory.begin() as db:
        job = await db.scalar(select(models.Job).where(models.Job.status == models.JobStatus.PARTIAL))
        job.resource_id = None if bulk else store.resource
        job.result = {"snapshots_partial": 1}
        snap = await db.scalar(select(models.Snapshot).where(models.Snapshot.job_id == job.id))
        snap.extra_data = {"failure_reason": "   ", "degraded_reason": "Chat attachments incomplete"}
        if pruned:
            await db.execute(delete(models.Snapshot).where(models.Snapshot.job_id == job.id))
        jid = job.id
    reason = "reason unavailable" if pruned else "Chat attachments incomplete"
    async with store.factory() as db:
        job = await db.get(models.Job, jid)
        roll = (await _js._job_rollup_bulk(db, [jid])).get(str(jid))
        response = _js._build_job_response(job, roll)
        assert response.snapshotsPartial == (None if pruned else 1)
        assert reason in response.outcome["summary"]
    for group in ("batch", "job"):
        params = dict(tenantId=str(store.tenant), serviceType=None, operation="BACKUP", status="Partial",
                      start_date=None, end_date=None, group=group)
        row, = (await _as.list_activities(**params, page=1, size=10))["items"]
        assert reason in row["details"]
        done = await _as.list_activities(**{**params, "status": "Done"}, page=1, size=10)
        assert not done["items"]
        report = await _as.export_activity_csv(**params)
        _, record = csv.reader(io.StringIO("".join([part async for part in report.body_iterator])))
        assert record[4].upper() == "PARTIAL" and reason in record[6]


@pytest.mark.parametrize("kind", ["EXPORT", "RESTORE"])
async def test_item_evidence_without_manual_actions(store, monkeypatch, kind):
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    async with store.factory.begin() as db:
        count = "exported_count" if kind == "EXPORT" else "restored_count"
        job = models.Job(id=uuid4(), tenant_id=store.tenant, resource_id=store.resource,
                         type=models.JobType(kind), status=models.JobStatus.PARTIAL, completed_at=datetime.utcnow(),
                         result={count: 2, "failed_count": 1, "failed_items": [
                             {"name": "private subject", "reason": "403 Forbidden https://private.invalid/path"}]})
        db.add(job)
        assert "Access denied" in _js._job_status_body(job)["outcome"]["summary"]
    for group in ("batch", "job"):
        params = dict(tenantId=str(store.tenant), serviceType=None, operation=kind, status="Partial",
                      start_date=None, end_date=None, group=group)
        row, = (await _as.list_activities(**params, page=1, size=10))["items"]
        assert "1 of 3 items failed" in row["details"] and "Access denied" in row["details"]
        assert "private" not in row["details"] and "Completed" not in row["details"]
