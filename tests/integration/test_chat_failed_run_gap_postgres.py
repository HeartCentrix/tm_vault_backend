"""TM finding G: after a chat run fails once it has captured messages, the next restore
point lacked them (12,183 messages). The legacy writer advances each chat's shared drain
cursor as soon as the chat is read, whatever happens to the snapshot, and the next run's
carry-forward source is the last good snapshot, which never had those messages.

Fix: when any attempt since the last good snapshot is not a usable restore point, the next
run reads every chat from that good snapshot's start, not from the shared cursor."""
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from test_chat_catalogue_postgres import store
from shared import models

pytestmark = pytest.mark.integration

import importlib.util
from pathlib import Path
_spec = importlib.util.spec_from_file_location('gap_worker_fixture', Path(__file__).parents[1] / 'workers/test_durable_copy_worker_handoff.py')
_fixture = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_fixture)
worker_module = _fixture.worker_module


async def snapshot(store, *, day, status, extra=None):
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, scope.snapshot_id)
        snap.status = status
        snap.created_at = snap.started_at = datetime(2026, 11, day, 9, 0)
        snap.extra_data = {**(snap.extra_data or {}), **(extra or {})}
    return scope.snapshot_id


async def gap(store, monkeypatch, worker_module, current):
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'gap-check'
    return await worker._chat_resource_gap_since(store.resource, current)


async def test_clean_history_has_no_gap(store, monkeypatch, worker_module):
    await snapshot(store, day=1, status=models.SnapshotStatus.COMPLETED)
    current = await snapshot(store, day=2, status=models.SnapshotStatus.IN_PROGRESS)
    assert await gap(store, monkeypatch, worker_module, current) == (False, None)


@pytest.mark.parametrize('status,extra', [
    (models.SnapshotStatus.FAILED, None),
    (models.SnapshotStatus.IN_PROGRESS, None),            # TM: the failed run stayed IN_PROGRESS
    (models.SnapshotStatus.PARTIAL, {'copy_required_failed': True}),
    (models.SnapshotStatus.COMPLETED, {'cancelled_at': '2026-11-02T10:00:00Z'})])
async def test_unusable_attempt_after_last_good_snapshot_rewinds_to_its_start(store, monkeypatch, worker_module, status, extra):
    await snapshot(store, day=1, status=models.SnapshotStatus.COMPLETED)
    await snapshot(store, day=2, status=status, extra=extra)
    await snapshot(store, day=3, status=models.SnapshotStatus.SKIPPED, extra={'skipped_concurrent': True})
    current = await snapshot(store, day=4, status=models.SnapshotStatus.IN_PROGRESS)
    assert await gap(store, monkeypatch, worker_module, current) == (True, '2026-11-01T08:55:00.000Z')


async def test_failed_first_backup_reads_everything_again(store, monkeypatch, worker_module):
    await snapshot(store, day=1, status=models.SnapshotStatus.FAILED)
    current = await snapshot(store, day=2, status=models.SnapshotStatus.IN_PROGRESS)
    assert await gap(store, monkeypatch, worker_module, current) == (True, None)


def test_rewound_cursor(worker_module):
    rewind = worker_module._chat_rewound_cursor
    assert rewind('2026-11-03T00:00:00.000Z', False, None) == '2026-11-03T00:00:00.000Z'
    assert rewind('2026-11-03T00:00:00.000Z', True, '2026-11-01T08:55:00.000Z') == '2026-11-01T08:55:00.000Z'
    assert rewind('2026-10-01T00:00:00.000Z', True, '2026-11-01T08:55:00.000Z') == '2026-10-01T00:00:00.000Z'
    assert rewind('2026-11-03T00:00:00.000Z', True, None) is None
    assert rewind('https://graph.microsoft.com/delta', True, '2026-11-01T08:55:00.000Z') is None
    assert rewind(None, True, '2026-11-01T08:55:00.000Z') is None
