"""The Activity list with a date filter."""
import importlib.util
from datetime import datetime, timedelta
from pathlib import Path
import sys
from uuid import uuid4

import pytest

from shared import models
from test_activity_rollup_cost_postgres import db  # noqa: F401  (db: fixture)

pytestmark = pytest.mark.integration
ASK = dict(serviceType=None, start_date=None, end_date=None, operation=None, status=None, page=1, size=50, group="batch")


@pytest.fixture
def activity(db, monkeypatch):
    path = Path(__file__).resolve().parents[2] / "services/audit-service/main.py"
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location("audit_service_activity_history", path)
    api = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, api)
    spec.loader.exec_module(api)
    monkeypatch.setattr(api, "async_session_factory", db.factory)
    monkeypatch.setattr(api.settings, "BATCH_ROW_REDESIGN_ENABLED", True)     # the default

    async def ask(**changes):
        return await api.list_activities(**{**ASK, "tenantId": str(db.tenant), **changes})
    ask.api = api
    return ask


async def click(db, ago, status="COMPLETED", users=1, job="COMPLETED", snapshot="COMPLETED"):
    """One "Backup all": a row of its own, one job, one backup per user."""
    batch, scope = uuid4(), [await db.resource("ENTRA_USER") for _ in range(users)]
    at = datetime.utcnow() - ago
    async with db.factory.begin() as session:
        session.add(models.BackupBatch(id=batch, tenant_id=db.tenant, created_at=at, completed_at=at, source="manual_bulk",
                                       scope_user_ids=scope, status=status))
    job = await db.job(str(batch), ago=ago, status=job, resource_ids=scope, spec={"batch_id": str(batch)})
    for user in scope:
        await db.snapshot(job, user, snapshot, extra={"degraded_reason": "a folder was not read"} if snapshot == "PARTIAL" else None)
    return str(batch)


async def test_a_date_filter_answers(db, activity):
    old, new = await click(db, timedelta(days=40)), await click(db, timedelta(days=2))
    month = (datetime.utcnow() - timedelta(days=30)).isoformat()
    assert [row["id"] for row in (await activity(start_date=month))["items"]] == [new]
    assert [row["id"] for row in (await activity(end_date=month[:10]))["items"]] == [old]
