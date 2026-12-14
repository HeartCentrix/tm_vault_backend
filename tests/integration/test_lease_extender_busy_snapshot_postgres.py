"""Concurrent `UPDATE snapshots SET lease_expires_at ...` calls from old workers sat open for
hours behind an archive statement that held its snapshot row (ArchiveCapture.lock, FOR UPDATE). The
LeaseExtender bumps every registered snapshot of the worker in one UPDATE with no lock bound, so one busy
archive row parks the bump (until run_bounded abandons it) while it holds the rows it already updated."""
import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import select, update

import test_chat_catalogue_postgres as _catalogue
from shared import lease, models

store = _catalogue.store

pytestmark = pytest.mark.integration


async def test_lease_bump_does_not_wait_behind_an_archive_holding_one_snapshot(store):
    owner = uuid4()
    scopes = [await store.new_scope() for _ in range(2)]
    ids = [scope.snapshot_id for scope in scopes]
    async with store.factory.begin() as db:
        await db.execute(update(models.Snapshot).where(models.Snapshot.id.in_(ids)).values(
            status=models.SnapshotStatus.IN_PROGRESS, lease_owner_id=owner, lease_expires_at=None))
    extender = lease.LeaseExtender(owner_id=owner, session_factory=store.factory)
    for sid in ids:
        lease.register("snapshots", sid)
    try:
        async with store.factory.begin() as archive:
            await archive.execute(select(models.Snapshot.id).where(models.Snapshot.id == max(ids)).with_for_update())
            await asyncio.wait_for(extender._bump_once(), 3)
        async with store.factory() as db:
            leases = dict((await db.execute(select(models.Snapshot.id, models.Snapshot.lease_expires_at)
                                            .where(models.Snapshot.id.in_(ids)))).all())
        assert leases[min(ids)] is not None        # the free snapshot was bumped
        assert leases[max(ids)] is None            # the busy one was skipped, not waited on ...
        assert str(max(ids)) in lease.registered_ids("snapshots")   # ... and is bumped next round
        await extender._bump_once()
        async with store.factory() as db:
            assert (await db.get(models.Snapshot, max(ids))).lease_expires_at is not None
    finally:
        for sid in ids:
            lease.unregister("snapshots", sid)


async def test_a_released_row_is_forgotten_after_one_bump(store):
    """A row whose lease was released (owner NULL) while still IN_PROGRESS is nobody's to keep alive:
    `ours` is NULL there, which neither bumped nor dropped it, so it stayed registered forever."""
    sid = (await store.new_scope()).snapshot_id
    async with store.factory.begin() as db:
        await db.execute(update(models.Snapshot).where(models.Snapshot.id == sid).values(
            status=models.SnapshotStatus.IN_PROGRESS, lease_owner_id=None, lease_expires_at=None))
    lease.register("snapshots", sid)
    try:
        await lease.LeaseExtender(owner_id=uuid4(), session_factory=store.factory)._bump_once()
        assert str(sid) not in lease.registered_ids("snapshots")
    finally:
        lease.unregister("snapshots", sid)
