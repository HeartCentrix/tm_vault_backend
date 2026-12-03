"""A whole-tenant "Backup all" must not 500 the per-Job Activity feed.

At Taylor Morrison one click's batch_resource_ids holds ~36.7k ids. The legacy
(group=job) rollup put them in ``IN (...)`` lists, one bind parameter per id;
asyncpg/Postgres cap a statement at 32,767, so the whole page raised.
"""
from datetime import datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import event

from test_activity_rollup_timeout_postgres import _as, db  # noqa: F401  (sets test env first; db is a fixture)
import shared.models as models

pytestmark = pytest.mark.integration


async def test_legacy_feed_rolls_up_a_batch_larger_than_the_bind_limit(db, monkeypatch):
    now = datetime.utcnow()
    user, chats, job = uuid4(), uuid4(), uuid4()
    async with db.factory.begin() as s:
        # Departed user still in the click: its Tier-2 child is not in batch_resource_ids,
        # reaches the row only through the parent expansion, and is not a storage dupe.
        s.add(models.Resource(id=user, tenant_id=db.tenant, type=models.ResourceType.ENTRA_USER,
                              external_id="u", display_name="User", storage_bytes=10, archived_at=now))
        await s.flush()
        s.add(models.Resource(id=chats, tenant_id=db.tenant, type=models.ResourceType.USER_CHATS,
                              external_id="c", display_name="Chats", storage_bytes=4, parent_resource_id=user))
        s.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=db.tenant,
                         status=models.JobStatus.COMPLETED, spec={"triggered_by": "MANUAL_BATCH"},
                         batch_resource_ids=[user] + [uuid4() for _ in range(32_800)],
                         created_at=now - timedelta(minutes=30), completed_at=now))
    monkeypatch.setattr(_as, "async_session_factory", db.factory)

    body = await _as.list_activities(tenantId=str(db.tenant), serviceType=None, start_date=None, end_date=None,
                                     operation="BACKUP", status=None, page=1, size=50, group="job")

    row = next(item for item in body["items"] if item["id"] == str(job))
    assert (row["object"], row["data_backed_up"]) == ("2 resources", 14)


async def test_batch_id_click_does_not_send_its_resource_ids_to_postgres(db, monkeypatch):
    # A batch_id group's row comes from backup_batches; the per-group resource rollup is
    # read only for legacy groups. At 200x a whole-tenant click is ~7.3M ids and that
    # thrown-away rollup took ~58 s, next to the gateway's 60 s limit.
    marker, now = uuid4(), datetime.utcnow()
    async with db.factory.begin() as s:
        s.add(models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=db.tenant,
                         status=models.JobStatus.COMPLETED,
                         spec={"triggered_by": "MANUAL_BATCH", "batch_id": str(uuid4())},
                         batch_resource_ids=[marker], created_at=now, completed_at=now))
    monkeypatch.setattr(_as, "async_session_factory", db.factory)
    sent = []
    engine = db.factory.kw["bind"].sync_engine
    listener = lambda conn, cur, stmt, params, ctx, many: sent.append(repr(params))  # noqa: E731
    event.listen(engine, "before_cursor_execute", listener)
    try:
        await _as.list_activities(tenantId=str(db.tenant), serviceType=None, start_date=None, end_date=None,
                                  operation="BACKUP", status=None, page=1, size=50, group="job")
    finally:
        event.remove(engine, "before_cursor_execute", listener)

    assert sent and not [p for p in sent if str(marker) in p]
