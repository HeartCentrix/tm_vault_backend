"""The real cancel endpoint and the scheduler's real clean-up of cancelled runs on one test database (fixture ``ops``)."""
from __future__ import annotations

import ast
import asyncio
import importlib.util
import os
from datetime import datetime, timedelta
from pathlib import Path
import sys
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import select, text

from shared import copy_workflow, models

ROOT = Path(__file__).resolve().parents[2]


def scheduler_sweep(factory):
    """``_sweep_cancelled_snapshots`` as the scheduler runs it (importing that module starts its runtime)."""
    tree = ast.parse((ROOT / "services/backup-scheduler/main.py").read_text())
    names = {"_sweep_cancelled_snapshots", "CANCELLED_SWEEP_BLOBS_SQL"}
    body = [n for n in ast.walk(tree) if getattr(n, "name", None) in names
            or isinstance(n, ast.Assign) and getattr(n.targets[0], "id", None) in names]
    scope = {"text": text, "async_session_factory": factory, "copy_source_pinned_sql": copy_workflow.copy_source_pinned_sql}
    exec(compile(ast.Module(body=body, type_ignores=[]), "backup-scheduler", "exec"), scope)
    return scope["_sweep_cancelled_snapshots"]


@pytest.fixture(scope="session")
def job_service():
    os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
    path = ROOT / "services/job-service"
    sys.path.insert(0, str(path))
    spec = importlib.util.spec_from_file_location("js_cancel_keeps_finished", path / "main.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    sys.path.remove(str(path))
    return module


@pytest.fixture
def ops(store, job_service, monkeypatch):
    from shared import azure_storage, database
    from shared.storage.router import router
    deleted = []

    class Storage:
        async def delete(self, container, path):
            deleted.append(path)

        async def delete_blob(self, container, path):
            deleted.append(path)

    monkeypatch.setattr(database, "async_session_factory", store.factory)
    monkeypatch.setattr(router, "get_store_by_id", lambda backend: Storage())
    monkeypatch.setattr(azure_storage.azure_storage_manager, "get_default_shard", lambda: Storage())
    monkeypatch.setattr(job_service, "cancel_session_factory", lambda: store.factory)

    async def resource(kind=models.ResourceType.SHAREPOINT_SITE, **extra):
        rid = uuid4()
        async with store.factory.begin() as db:
            db.add(models.Resource(id=rid, tenant_id=store.tenant, type=kind, external_id=str(rid), display_name=kind.value,
                                   extra_data=extra, last_backup_status="COMPLETED"))
        return rid

    async def job(*resources, batch=None, status=models.JobStatus.RUNNING):
        jid = uuid4()
        async with store.factory.begin() as db:
            db.add(models.Job(id=jid, type=models.JobType.BACKUP, tenant_id=store.tenant, status=status,
                              batch_resource_ids=list(resources), spec={"batch_id": str(batch)} if batch else {}))
        return jid

    async def snapshot(jid, rid, status, *rows, extra=None, ago=timedelta(hours=1), kind="FILE"):
        """A run of ``rid`` started ``ago``; ``rows``: ids of what it stored. A finished run stamped its resource."""
        sid, at = uuid4(), datetime.utcnow() - ago
        async with store.factory.begin() as db:
            db.add(models.Snapshot(id=sid, resource_id=rid, job_id=jid, backend_id=store.backend, status=status,
                                   started_at=at, created_at=at, item_count=len(rows), extra_data=extra or {}))
            await db.flush()
            for key in rows:
                db.add(models.SnapshotItem(snapshot_id=sid, tenant_id=store.tenant, backend_id=store.backend, item_type=kind,
                                           external_id=key, name=key, content_size=1, blob_path=f"{sid}/{key}"))
            if status in (models.SnapshotStatus.COMPLETED, models.SnapshotStatus.PARTIAL):
                res = await db.get(models.Resource, rid)
                res.last_backup_status, res.last_backup_job_id = status.value, jid
        return sid

    async def cancel(jid):
        """The Cancel button, and the clean-up task it leaves behind."""
        before = asyncio.all_tasks()
        async with store.factory() as db:       # as get_db: commit after the handler returns
            answer = await job_service.cancel_job(str(jid), db)
            await db.commit()
        await asyncio.wait_for(asyncio.gather(*(asyncio.all_tasks() - before), return_exceptions=True), 30)
        return answer

    async def sweep():
        """The scheduler's clean-up, once the cancelled workers' leases have run out."""
        async with store.factory.begin() as db:
            await db.execute(text("UPDATE snapshots SET lease_expires_at = NULL"))
        await scheduler_sweep(store.factory)()

    async def row(model, key):
        async with store.factory() as db:
            return await db.get(model, key)

    async def rows(sid):
        async with store.factory() as db:
            return set(await db.scalars(select(models.SnapshotItem.external_id).where(models.SnapshotItem.snapshot_id == sid)))

    return SimpleNamespace(store=store, js=job_service, deleted=deleted, resource=resource, job=job, snapshot=snapshot,
                           cancel=cancel, sweep=sweep, row=row, rows=rows)
