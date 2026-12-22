"""Cancel while an archive statement holds its job (KEY SHARE) and snapshot (NO KEY UPDATE) for up to
ARCHIVE_STATEMENT_TIMEOUT_S: the cancel request waited behind it (HTTP timeout, a cancel that "does nothing").
It must answer within seconds, stop the worker at its next parent check, and still make the cancel final only
once the archive transaction is over (nothing the job writes lands after the cancel)."""
import asyncio
import importlib.util
import os
import pathlib
import sys

import pytest
from sqlalchemy import text

import test_chat_catalogue_postgres as _catalogue
from shared import models
from shared.archive_capture import ArchiveCapture, ArchiveConflict, ArchiveFence

store = _catalogue.store

pytestmark = pytest.mark.integration
_SVC = pathlib.Path(__file__).resolve().parents[2] / 'services' / 'job-service'


@pytest.fixture
def js(monkeypatch):
    os.environ.setdefault('JWT_SECRET', 'unit-test-only-not-a-real-secret')
    monkeypatch.syspath_prepend(str(_SVC))
    spec = importlib.util.spec_from_file_location('js_cancel_busy_archive', _SVC / 'main.py')
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


async def _state(store, scope):
    async with store.factory() as db:
        job = await db.get(models.Job, (await db.get(models.Snapshot, scope.snapshot_id)).job_id,
                           populate_existing=True)
        snap = await db.get(models.Snapshot, scope.snapshot_id, populate_existing=True)
        return job, snap


ACTOR = {"id": "90fcb408-4315-4dda-aab8-8e20c108ce55", "email": "operator@example.invalid"}


@pytest.fixture()
def cancel_events(monkeypatch):
    import httpx
    events = []

    async def post(self, url, **kwargs):
        if kwargs.get("json", {}).get("action") == "BACKUP_CANCELLED":
            events.append(kwargs["json"])
        return httpx.Response(200)

    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    return events


async def _cancel(js, store, job_id):
    async with store.factory() as db:      # as get_db: commit after the handler returns
        response = await js.cancel_job(str(job_id), db, user=ACTOR)
        await db.commit()
        return response


async def test_cancel_answers_while_an_archive_holds_the_job_and_lands_after_it(store, js, monkeypatch, cancel_events):
    monkeypatch.setattr(js, 'CANCEL_LOCK_WAIT_S', 0.5, raising=False)
    monkeypatch.setattr(js, 'cancel_session_factory', lambda: store.factory, raising=False)
    scope = await store.new_scope()
    job, _ = await _state(store, scope)
    fence = ArchiveFence(scope.snapshot_id, job.id, store.resource, store.tenant, 0, job.lease_token or 0)
    archive = ArchiveCapture(store.factory, fence)
    async with store.factory.begin() as held:
        await archive.lock(held)          # the archive's long statement runs here
        started = asyncio.get_running_loop().time()
        response = await asyncio.wait_for(_cancel(js, store, job.id), 8)
        assert asyncio.get_running_loop().time() - started < 5
        assert response.status_code == 202
        job, snap = await _state(store, scope)
        assert job.status == models.JobStatus.CANCELLING          # the worker's next check sees it ...
        assert snap.status == models.SnapshotStatus.IN_PROGRESS   # ... but nothing is final yet
    with pytest.raises(ArchiveConflict):                          # the archive's next transaction stops
        async with store.factory.begin() as db:
            await archive.lock(db)
    for _ in range(100):
        job, snap = await _state(store, scope)
        if job.status == models.JobStatus.CANCELLED:
            break
        await asyncio.sleep(0.1)
    assert job.status == models.JobStatus.CANCELLED
    assert cancel_events[0]["actor_id"] == ACTOR["id"] and cancel_events[0]["actor_email"] == ACTOR["email"]
    assert snap.status == models.SnapshotStatus.FAILED and snap.extra_data.get('cancelled_at')


async def test_cancel_without_a_busy_parent_is_still_immediate(store, js, monkeypatch, cancel_events):
    monkeypatch.setattr(js, 'CANCEL_LOCK_WAIT_S', 0.5, raising=False)
    scope = await store.new_scope()
    job, _ = await _state(store, scope)
    response = await _cancel(js, store, job.id)
    assert response is None or response.status_code == 204
    assert cancel_events[0]["actor_id"] == ACTOR["id"]
    job, snap = await _state(store, scope)
    assert job.status == models.JobStatus.CANCELLED and snap.extra_data.get('cancelled_at')


async def test_a_requested_cancel_whose_finisher_died_is_finished_at_startup(store, js, monkeypatch, cancel_events):
    monkeypatch.setattr(js, 'CANCEL_LOCK_WAIT_S', 0.5)
    monkeypatch.setattr(js, 'cancel_session_factory', lambda: store.factory)
    scope = await store.new_scope()
    job, _ = await _state(store, scope)
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE jobs SET status='CANCELLING', result='{\"cancel_requested_at\": \"x\"}' "
                              "WHERE id=:j"), {'j': job.id})
    await js.resume_requested_cancels()
    for _ in range(50):
        job, snap = await _state(store, scope)
        if job.status == models.JobStatus.CANCELLED:
            break
        await asyncio.sleep(0.1)
    assert job.status == models.JobStatus.CANCELLED and snap.extra_data.get('cancelled_at')
    assert cancel_events[0]["actor_type"] == "UNKNOWN"
