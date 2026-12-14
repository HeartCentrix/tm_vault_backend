"""L9: an in-flight job older than the overlap stale horizon, whatever its origin, no longer
holds its resources, so one wedged manual / AUTO_RETRY job cannot stop scheduled backups forever."""
import importlib.util
import sys
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import update

from shared import models
from test_chat_catalogue_postgres import store  # noqa: F401

pytestmark = pytest.mark.integration

_spec = importlib.util.spec_from_file_location(
    "backup_scheduler_dispatch_policy",
    Path(__file__).resolve().parents[2] / "services" / "backup-scheduler" / "dispatch_policy.py")
dp = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = dp
_spec.loader.exec_module(dp)


async def test_stale_inflight_job_no_longer_holds_its_resources(store):  # noqa: F811
    scope = await store.new_scope()
    fresh, wedged = uuid4(), uuid4()
    day_ago = datetime.utcnow() - timedelta(hours=25)
    async with store.factory.begin() as db:
        # The scope's job is a manual single-resource job whose snapshot is live: wedged 25 h.
        await db.execute(update(models.Job).where(models.Job.id == (
            await db.get(models.Snapshot, scope.snapshot_id)).job_id).values(created_at=day_ago))
        for rid, created in ((fresh, datetime.utcnow()), (wedged, day_ago)):
            db.add(models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=scope.tenant_id,
                              status=models.JobStatus.QUEUED, batch_resource_ids=[rid], created_at=created))

    async def held(*args):
        async with store.factory() as db:
            return {r[0] for r in (await db.execute(dp.build_inflight_resource_ids_query(*args))).all()}

    assert await held() == {fresh, wedged, scope.resource_id}
    assert await held(24.0) == {fresh}
