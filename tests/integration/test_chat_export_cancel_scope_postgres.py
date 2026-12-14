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
        assert job.id == jid
        assert job.status == Status.RUNNING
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


@pytest.mark.parametrize("action", ["force_delete", "cancel"])
@pytest.mark.parametrize("change", ["backup", "other_export", "tenant", "unchanged"])
async def test_recheck_chat_export_scope_at_write(store, monkeypatch, action, change):
    from fastapi import HTTPException

    api = _load("chat_export_scope_check", "services/job-service/chat_export.py")
    job_id, alternate = uuid4(), uuid4()
    async with store.factory.begin() as db:
        db.add(models.Tenant(id=alternate, org_id=store.org.id, display_name="Other tenant"))
        db.add(models.Job(id=job_id, type=models.JobType.EXPORT, status=models.JobStatus.RUNNING,
                          tenant_id=store.tenant, spec={"kind": api.KIND}))

    async def access(db, user, job):
        if change == "unchanged":
            return
        changes = {
            "tenant": {"tenant_id": alternate},
            "backup": {"type": models.JobType.BACKUP},
            "other_export": {"spec": {"kind": "other_export"}},
        }
        async with store.factory.begin() as other:
            await other.execute(update(models.Job).where(models.Job.id == job_id).values(**changes[change]))

    monkeypatch.setattr(api, "_is_admin", lambda user: True)
    monkeypatch.setattr(api, "_ensure_job_access", access)
    async with store.factory() as db:
        request = getattr(api, action)(str(job_id), user={}, sess=db)
        if change == "unchanged":
            await request
        else:
            with pytest.raises(HTTPException) as error:
                await request
            assert error.value.status_code == 409
    async with store.factory() as db:
        stored = await db.get(models.Job, job_id)
        if change != "unchanged":
            assert stored.status == models.JobStatus.RUNNING
            assert not (stored.result or {}).get("force_deleted")
        elif action == "cancel":
            assert stored.status == models.JobStatus.CANCELLING
        else:
            assert stored.status == models.JobStatus.CANCELLED
            assert stored.result["force_deleted"] is True
