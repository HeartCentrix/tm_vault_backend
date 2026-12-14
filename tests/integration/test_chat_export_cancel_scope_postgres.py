"""A worker committing just after authorization must win over a stale cancellation."""
from uuid import uuid4

import pytest
from sqlalchemy import update

from shared import models
from test_chat_catalogue_postgres import store  # noqa: F401
from tests.integration.test_mail_overlay_postgres import _load

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("finish", [True, False])
async def test_cancel_rechecks_export_state_at_write(store, monkeypatch, finish):
    api = _load("cancel_chat_check", "services/job-service/chat_export.py")
    Job, Status = models.Job, models.JobStatus
    jid = uuid4()
    async with store.factory.begin() as db:
        db.add(Job(id=jid, type=models.JobType.EXPORT, status=Status.RUNNING, tenant_id=store.tenant,
                   spec={"kind": api.KIND}))

    async def access(db, user, job):
        assert job.id == jid and job.status == Status.RUNNING
        if finish:
            async with store.factory.begin() as other:
                await other.execute(update(Job).where(Job.id == jid).values(status=Status.PARTIAL))

    monkeypatch.setattr(api, "_ensure_job_access", access)
    expected = Status.PARTIAL if finish else Status.CANCELLING
    async with store.factory() as db:
        result = await api.cancel(str(jid), user={}, sess=db)
        assert result == {"status": expected.value}
    async with store.factory() as db:
        assert (await db.get(Job, jid)).status == expected
