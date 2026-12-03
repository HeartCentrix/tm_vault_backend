"""An exception escaping _backup_one must fail that resource's backup.

_backup_user_content_parallel gathers _backup_one with return_exceptions=True.
Only control-flow exceptions were re-raised and only dict results were rolled
up, so any other exception (e.g. the catalogue's EnumerationFailed, raised
outside _capture_one's handler) vanished: the single-resource wrapper saw
clean 0/0 counters and the snapshot, job and audit all settled as success.
Driven through _process_single_backup, the per-resource fan-out entry.
"""
import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import delete, select

from test_chat_catalogue_postgres import store
from shared import models
from shared.storage.router import router

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def worker_module():
    path = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
    spec = importlib.util.spec_from_file_location("backup_one_failure_worker", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("error", ["EnumerationFailed", "RuntimeError"])
async def test_backup_one_exception_fails_snapshot_job_and_audit(store, worker_module, monkeypatch, error):
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, scope.snapshot_id)
        job_id = snapshot.job_id
        await db.execute(delete(models.Snapshot).where(models.Snapshot.id == snapshot.id))
    monkeypatch.setattr(worker_module, "async_session_factory", store.factory)
    monkeypatch.setattr(worker_module.settings, "CHAT_CATALOGUE_WRITER_ENABLED", True)
    monkeypatch.setattr(router, "_active_backend_id", str(store.backend))
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = "backup-one-failure-test"
    worker.get_graph_client = AsyncMock(return_value=object())
    worker.audit_logger = SimpleNamespace(log=AsyncMock())
    exc_type = {"EnumerationFailed": worker_module.EnumerationFailed, "RuntimeError": RuntimeError}[error]
    worker._maybe_backup_chat_catalogue = AsyncMock(side_effect=exc_type("source walk died"))

    raised = None
    try:
        await worker._process_single_backup(job_id, {"jobId": str(job_id)}, str(scope.resource_id))
    except Exception as exc:  # the outer handler re-raises a failed backup
        raised = exc

    async with store.factory() as db:
        snap = (await db.execute(select(models.Snapshot).where(models.Snapshot.job_id == job_id))).scalar_one()
        job = await db.get(models.Job, job_id)
        resource = await db.get(models.Resource, scope.resource_id)
    assert (snap.status, snap.item_count) != (models.SnapshotStatus.COMPLETED, 0)
    assert snap.status == models.SnapshotStatus.FAILED
    assert "source walk died" in (snap.extra_data or {}).get("failure_reason", "")
    assert job.status == models.JobStatus.FAILED
    assert resource.last_backup_status == "FAILED"
    audit = worker.audit_logger.log.await_args.kwargs
    assert (audit["action"], audit["outcome"]) == ("BACKUP_FAILED", "FAILURE")
    assert isinstance(raised, worker_module.EnumerationFailed)
