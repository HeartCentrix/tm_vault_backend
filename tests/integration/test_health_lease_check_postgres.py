"""/health "orphaned work": an IN_PROGRESS partition whose visible lease expired. A long archive statement
keeps that lease stale while its provider work is live (neither renewal can bump a held row): not orphaned.
A partition with no live work behind it still is."""
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

import test_chat_catalogue_postgres as _catalogue
from shared import database, health, models
from shared import provider_work as work

store = _catalogue.store

pytestmark = pytest.mark.integration


async def test_live_provider_work_is_not_orphaned_work(store, monkeypatch):
    monkeypatch.setenv('PROVIDER_WORK_ENABLED', 'true')
    monkeypatch.setattr(database, 'engine', store.engine)
    scope = await store.new_scope()
    live, orphan = uuid4(), uuid4()
    expired = datetime.now(timezone.utc) - timedelta(hours=1)
    async with store.factory.begin() as db:
        for index, pid in enumerate((live, orphan)):
            db.add(models.SnapshotPartition(id=pid, snapshot_id=scope.snapshot_id, tenant_id=store.tenant,
                resource_id=store.resource, job_id=(await db.get(models.Snapshot, scope.snapshot_id)).job_id,
                drive_id='', file_ids=[], partition_index=index, total_files=1, total_bytes_est=0,
                partition_type='MAIL_FOLDERS', status='IN_PROGRESS', lease_token=1, lease_owner_id=uuid4()))
    async with store.factory.begin() as db:
        await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0,
                               partition_id=live, partition_token=1)
        for pid in (live, orphan):
            (await db.get(models.SnapshotPartition, pid)).lease_expires_at = expired
    report = await health.check_leases()
    assert report['detail'] == '1 partition(s) with expired lease (orphaned work)', report
