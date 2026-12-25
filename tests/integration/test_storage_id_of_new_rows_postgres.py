"""Every backup and every stored file names the storage it is in (backend_id, required). In production a trigger, put in
place when a service starts, fills it in for the many writers that leave it out. These two set it themselves."""
import importlib.util
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import select, text

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_split_onedrive_interrupted_after_hand_out_postgres import run
from shared import models
from shared.storage.router import router
from shared.storage_bootstrap import _NOTIFY_TRIGGER_STATEMENTS

pytestmark = pytest.mark.integration


@pytest.fixture(params=["with_the_triggers", "without_them"])
async def triggers(store, request):
    if request.param == "with_the_triggers":
        async with store.factory.begin() as db:
            db.add(models.SystemConfig(id=1, active_backend_id=store.backend))
            for ddl in _NOTIFY_TRIGGER_STATEMENTS:
                if "default_snapshot_backend_id" in ddl or "_default_backend ON" in ddl:
                    await db.execute(text(ddl))


async def test_a_big_drive_of_the_older_type_is_split_and_stored(store, triggers, run):
    async with store.factory.begin() as db:
        resource = await db.get(models.Resource, store.resource)
        resource.type, resource.external_id, resource.extra_data = models.ResourceType.ONEDRIVE, "drive-A", {}
    files = list(run.drive.live.values())
    run.drive.get_drive_items_delta = AsyncMock(return_value={"value": files, "@odata.deltaLink": "new"})
    resource, snapshot, tenant = await run.rows()

    result = await run.worker.backup_onedrive(run.drive, resource, snapshot, tenant, {"jobId": str(snapshot.job_id)})
    assert result["partitioned"] and result["item_count"] == len(files)
    await run.read(*await run.parts())

    assert await run.shown() == {f["id"]: f["eTag"] for f in files}
    async with store.factory() as db:
        assert set(await db.scalars(select(models.SnapshotItem.backend_id))) == {store.backend}
        assert (await db.get(models.Snapshot, snapshot.id)).status == models.SnapshotStatus.COMPLETED


@pytest.fixture
def azure(store, monkeypatch):
    """The worker's own code; what talks to Azure needs its SDK, which the tests do not have, and is replaced."""
    handlers = ModuleType("handlers")
    handlers.__path__ = [str(Path(__file__).resolve().parents[2] / "workers/azure-workload-worker/handlers")]     # the rest is real
    monkeypatch.setitem(sys.modules, "handlers", handlers)
    for kind, name in (("vm", "Vm"), ("sql", "Sql"), ("postgres", "Postgres")):
        for file, cls in ((f"{kind}_handler", f"{name}BackupHandler"), (f"{kind}_restore_handler", f"{name}RestoreHandler")):
            module = ModuleType(f"handlers.{file}")
            setattr(module, cls, lambda worker_id: None)
            monkeypatch.setitem(sys.modules, module.__name__, module)
    path = Path(__file__).resolve().parents[2] / "workers/azure-workload-worker/main.py"
    spec = importlib.util.spec_from_file_location("azure_workload_worker_main", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "async_session_factory", store.factory)
    return module


async def test_an_azure_backup_is_recorded(store, triggers, azure, monkeypatch):
    monkeypatch.setattr(router, "active_backend_id", lambda: str(store.backend))
    job = uuid4()
    async with store.factory.begin() as db:
        (await db.get(models.Resource, store.resource)).type = models.ResourceType.AZURE_SQL_DB
        db.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=store.tenant, resource_id=store.resource,
                          status=models.JobStatus.QUEUED, spec={}))
    worker = azure.AzureWorkloadWorker()
    worker.sql_handler = SimpleNamespace(backup=AsyncMock(return_value={"success": True, "size_bytes": 7}))

    await worker.process_backup_message({"jobId": str(job), "resourceId": str(store.resource)})

    async with store.factory() as db:
        made = (await db.scalars(select(models.Snapshot).where(models.Snapshot.job_id == job))).one()
        assert (made.backend_id, made.status, made.bytes_added) == (store.backend, models.SnapshotStatus.COMPLETED, 7)
