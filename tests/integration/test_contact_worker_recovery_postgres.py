"""Drive a failed incremental through message intake, worker and parent settlement."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import select

import test_chat_catalogue_postgres as catalogue
import test_copy_worker_handoff_postgres as handoff
from shared import copy_workflow, database, models
from shared.provider_read import ProviderReadError
from shared.provider_runtime import ProviderWorkRunner
from shared.storage.router import router

store = catalogue.store
bw = handoff.bw
pytestmark = pytest.mark.integration


class Contacts:
    GRAPH_URL = "https://graph.test/v1.0"
    delta = GRAPH_URL + "/users/member/contacts/delta"

    def __init__(self):
        self.requests = []

    async def _get(self, url, params=None):
        if url.startswith(self.delta):
            self.requests.append(url)
            if len(self.requests) == 2:
                raise ProviderReadError("page_cursor_cycle")
            key = "before" if len(self.requests) == 1 else "added"
            return {"value": [{"id": key, "displayName": key, "parentFolderId": "root"}],
                    "@odata.deltaLink": self.delta + "?token=" + key}
        if url.endswith(("/contactFolders", "/contacts", "/mailFolders")):
            return {"value": []}
        raise AssertionError(f"unexpected route {url}")


async def test_incomplete_walk_keeps_the_active_cursor_and_next_job_recovers(store, bw, monkeypatch):
    monkeypatch.setenv("PROVIDER_WORK_ENABLED", "true")
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    # Progress updates import the factory at call time. Keep them on this test loop and schema.
    monkeypatch.setattr(database, "async_session_factory", store.factory)
    monkeypatch.setattr(copy_workflow, "async_session_factory", store.factory)
    monkeypatch.setattr(router, "_active_backend_id", str(store.backend))
    monkeypatch.setattr(bw.settings, "BACKUP_CONTACTS_INCLUDE_DELETED", False)
    monkeypatch.setattr(bw.settings, "BACKUP_CONTACTS_INCLUDE_RECOVERABLE", False)
    async with store.factory.begin() as db:
        resource = await db.get(models.Resource, store.resource)
        resource.type = models.ResourceType.USER_CONTACTS
        resource.extra_data = {"user_id": "member"}
        resource.status = models.ResourceStatus.ACTIVE

    graph = Contacts()
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "contact-recovery"
    worker._heartbeat = None
    worker.audit_logger = SimpleNamespace(log=AsyncMock())
    worker.get_graph_client = AsyncMock(return_value=graph)
    runner = ProviderWorkRunner(store.factory, worker.resume_provider_work, worker._settle_provider_parent)

    async def capture(kind, outcome, expected_ids, token):
        job_id = uuid4()
        async with store.factory.begin() as db:
            db.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=store.tenant,
                              resource_id=store.resource, status=models.JobStatus.RUNNING))
        async with asyncio.timeout(10):
            intake = await worker.process_backup_message({
                "jobId": str(job_id), "tenantId": str(store.tenant),
                "resourceId": str(store.resource), "type": kind,
            })
            assert intake["provider_waiting"]
            await runner.run_once()
            assert await runner.run_once() is None
        async with store.factory() as db:
            job = await db.get(models.Job, job_id)
            snapshot = (await db.scalars(select(models.Snapshot).where(
                models.Snapshot.job_id == job_id))).one()
            work = (await db.scalars(select(models.ProviderWork).where(
                models.ProviderWork.job_id == job_id))).one()
            assert job.status.value == snapshot.status.value == work.state == outcome
            assert not work.parent_settle_pending
            items = await db.scalars(select(models.SnapshotItem).where(
                models.SnapshotItem.snapshot_id == snapshot.id))
            assert [row.extra_data["raw"]["id"] for row in items] == expected_ids
            metadata = (await db.get(models.Resource, store.resource)).extra_data
            assert metadata["contacts_deltas"] == {"__root__": graph.delta + "?token=" + token}
            assert not metadata.get("contacts_deltas_pending")

    await capture("FULL", "COMPLETED", ["before"], "before")
    await capture("INCREMENTAL", "PARTIAL", [], "before")
    await capture("INCREMENTAL", "COMPLETED", ["added"], "added")
    assert graph.requests == [graph.delta, graph.delta + "?token=before", graph.delta + "?token=before"]
