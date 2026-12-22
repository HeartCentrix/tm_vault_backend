"""Compare dashboard counters with known jobs in an isolated tenant."""
from datetime import datetime, timedelta
from uuid import uuid4

import pytest

from shared import models
from test_file_download_s3_postgres import drive, _load

pytestmark = pytest.mark.integration


async def test_dashboard_counts_distinct_backups_in_scope(drive, monkeypatch):
    dashboard = _load("dashboard_counts", "services/dashboard-service/main.py")
    monkeypatch.setattr(dashboard, "_STALL_AFTER_SECONDS", 86400)
    now = datetime.utcnow()
    other = uuid4()
    async with drive.factory.begin() as db:
        tenant = await db.get(models.Tenant, drive.tenant)
        db.add(models.Tenant(id=other, org_id=tenant.org_id, display_name="Other"))
        db.add(models.Resource(tenant_id=drive.tenant, type=models.ResourceType.ENTRA_USER,
                               external_id="user", display_name="User"))
        await db.flush()

        def add(status, batch=None, hours=0, owner=drive.tenant, kind=models.JobType.BACKUP):
            db.add(models.Job(id=uuid4(), tenant_id=owner, type=kind, status=models.JobStatus(status),
                              spec={"batch_id": batch} if batch else {}, created_at=now - timedelta(hours=hours)))

        add("COMPLETED")
        add("COMPLETED")  # same second, distinct legacy jobs
        add("FAILED", "failed")
        add("FAILED", "failed")
        add("COMPLETED", "warning")
        add("PARTIAL", "warning")
        add("RUNNING", "old", hours=31)
        add("COMPLETED", "old", hours=30)
        add("COMPLETED", "split", hours=27)
        add("QUEUED", "split")
        add("RETRYING")
        add("CANCELLING")
        add("PENDING")
        add("FAILED", owner=other)
        add("RUNNING", owner=other)
        add("RUNNING", kind=models.JobType.RESTORE)
        add("COMPLETED", "previous", hours=27)
        add("COMPLETED", "previous")
        add("COMPLETED", "ancient", hours=220)
        add("COMPLETED", "ancient")

    async with drive.factory() as db:
        scope = dict(tenantId=str(drive.tenant), serviceType="m365", db=db)
        day = await dashboard.get_24hour_status(**scope)
        assert (day["success"], day["warnings"], day["failures"]) == (2, 1, 1)
        assert (day["inProgress"], day["stalled"]) == (5, 2)
        assert day["oldestInProgressStartedAt"] == (now - timedelta(hours=31)).isoformat()
        week = await dashboard.get_7day_status(tz="UTC", **scope)
        assert week["summary"]["totalBackups"] == 5
        assert week["summary"]["successRate"] == 60
        overview = await dashboard.get_overview(tenantId=str(drive.tenant), db=db)
        assert overview["failedBackups"] == 1
        assert overview["pendingBackups"] == 5
        assert overview["totalResources"] == 1  # per-user content is not a second assignment
        azure = await dashboard.get_24hour_status(**{**scope, "serviceType": "azure"})
        assert not any(azure[key] for key in ("success", "warnings", "failures", "inProgress", "stalled"))
