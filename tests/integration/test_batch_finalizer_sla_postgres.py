"""The batch finalizer must not wait for children that job dispatch never backs up.

Railway 2026-11-04 10-user full: job-service's SLA workload filter skipped Amit's USER_ARCHIVE
(Manual policy, backup_exchange_archive=False - the column default), so it never got a
snapshot and the finalizer kept the batch IN_PROGRESS forever after every job completed."""
from datetime import datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select

import test_chat_catalogue_postgres as _catalogue
from shared import models

store = _catalogue.store

pytestmark = pytest.mark.integration


async def _batch_with_archive(store, *, archive_enabled):
    now = datetime.utcnow()
    async with store.factory.begin() as db:
        policy = models.SlaPolicy(id=uuid4(), tenant_id=store.tenant, name="Manual-test",
                                  backup_exchange=True, backup_exchange_archive=archive_enabled)
        db.add(policy)
        await db.flush()
        user = models.Resource(id=uuid4(), tenant_id=store.tenant, type=models.ResourceType.ENTRA_USER,
                               external_id="user-1", display_name="User One", sla_policy_id=policy.id)
        db.add(user)
        await db.flush()
        mail = models.Resource(id=uuid4(), tenant_id=store.tenant, type=models.ResourceType.USER_MAIL,
                               external_id="user-1:mail", display_name="Mail", parent_resource_id=user.id,
                               sla_policy_id=policy.id)
        archive = models.Resource(id=uuid4(), tenant_id=store.tenant, type=models.ResourceType.USER_ARCHIVE,
                                  external_id="user-1:archive", display_name="Archive", parent_resource_id=user.id,
                                  sla_policy_id=policy.id)
        db.add_all([mail, archive])
        batch = models.BackupBatch(id=uuid4(), tenant_id=store.tenant, scope_user_ids=[user.id], source="manual_bulk",
                                   status="IN_PROGRESS", created_at=now - timedelta(minutes=30))
        db.add(batch)
        await db.flush()
        for resource in (user, mail):
            db.add(models.Snapshot(id=uuid4(), resource_id=resource.id, backend_id=store.backend,
                                   status=models.SnapshotStatus.COMPLETED, created_at=now - timedelta(minutes=10)))
    return batch.id


@pytest.mark.parametrize("archive_enabled, expected", [(False, "COMPLETED"), (True, None)])
async def test_finalizer_ignores_children_their_sla_does_not_back_up(store, archive_enabled, expected):
    from shared.batch_rollup import _finalize_batch_if_complete
    batch_id = await _batch_with_archive(store, archive_enabled=archive_enabled)
    async with store.factory() as session:
        assert await _finalize_batch_if_complete(batch_id, session) == expected
    async with store.factory() as session:
        status = await session.scalar(select(models.BackupBatch.status).where(models.BackupBatch.id == batch_id))
    assert status == (expected or "IN_PROGRESS")


async def test_finalizer_waits_while_a_scope_user_is_still_in_discovery(store):
    """Tier-2 discovery commits mail/OneDrive/... before chat paging ends, so a
    user can own finished children while still WAITING_DISCOVERY. The batch must
    not finalize until discovery hands off the (possibly slow) chat child."""
    from shared.batch_rollup import _finalize_batch_if_complete
    batch_id = await _batch_with_archive(store, archive_enabled=False)
    async with store.factory.begin() as db:
        batch = await db.get(models.BackupBatch, batch_id)
        db.add(models.BatchPendingUser(batch_id=batch_id, user_id=batch.scope_user_ids[0],
                                       state="WAITING_DISCOVERY",
                                       deadline_at=datetime.utcnow() + timedelta(hours=1)))
    async with store.factory() as session:
        assert await _finalize_batch_if_complete(batch_id, session) is None
    async with store.factory.begin() as db:
        row = await db.get(models.BatchPendingUser, (batch_id, batch.scope_user_ids[0]))
        row.state = "BACKUP_ENQUEUED"
    async with store.factory() as session:
        assert await _finalize_batch_if_complete(batch_id, session) == "COMPLETED"


async def test_finalizer_ignores_children_dispatch_refuses(store):
    """A shared or room mailbox's own Entra account keeps its USER_MAIL as
    INACCESSIBLE (covered_by_mailbox - the SHARED_MAILBOX row backs the mail up). Dispatch never
    backs an INACCESSIBLE child up, so waiting for its snapshot kept every batch IN_PROGRESS forever
    (UI stuck at ~90%) after all jobs completed."""
    from shared.batch_rollup import _finalize_batch_if_complete
    batch_id = await _batch_with_archive(store, archive_enabled=False)
    async with store.factory.begin() as db:
        batch = await db.get(models.BackupBatch, batch_id)
        db.add(models.Resource(id=uuid4(), tenant_id=store.tenant, type=models.ResourceType.USER_MAIL,
                               external_id="user-1:mail-covered", display_name="Mail (covered)",
                               parent_resource_id=batch.scope_user_ids[0],
                               status=models.ResourceStatus.INACCESSIBLE,
                               extra_data={"covered_by_mailbox": True}))
    async with store.factory() as session:
        assert await _finalize_batch_if_complete(batch_id, session) == "COMPLETED"


async def _dispatch(store, batch_id, *, members, skipped=(), status=models.JobStatus.COMPLETED):
    """The Job job-service writes for the batch: what it dispatched + what the SLA filter skipped."""
    async with store.factory.begin() as db:
        job_id = uuid4()
        db.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=store.tenant, status=status,
                          batch_resource_ids=list(members),
                          spec={"batch_id": str(batch_id),
                                "sla_skipped_resource_ids": [str(s) for s in skipped]}))
        await db.flush()
        await db.execute(models.Snapshot.__table__.update().where(
            models.Snapshot.resource_id.in_(members)).values(job_id=job_id))
        return job_id


async def _batch_children(store, batch_id):
    async with store.factory() as db:
        batch = await db.get(models.BackupBatch, batch_id)
        user = batch.scope_user_ids[0]
        rows = (await db.execute(select(models.Resource).where(models.Resource.parent_resource_id == user))).scalars()
        return user, {r.type.value: r for r in rows}


async def test_enabling_archive_on_the_policy_mid_batch_does_not_pin_the_batch(store):
    """Enable backup_exchange_archive while a bulk backup runs. Dispatch skipped the
    archive under the old flag (spec.sla_skipped_resource_ids), the finalizer re-read the CURRENT flag,
    required the archive's snapshot that nothing will ever create, and only _sweep_inflight_batches
    (BATCH_STALL_TIMEOUT_HOURS=24) ended it, as PARTIAL."""
    from shared.batch_rollup import _finalize_batch_if_complete
    batch_id = await _batch_with_archive(store, archive_enabled=False)
    user, kids = await _batch_children(store, batch_id)
    await _dispatch(store, batch_id, members=[user, kids["USER_MAIL"].id], skipped=[kids["USER_ARCHIVE"].id])
    async with store.factory.begin() as db:
        policy = await db.scalar(select(models.SlaPolicy).where(models.SlaPolicy.name == "Manual-test"))
        policy.backup_exchange_archive = True
    async with store.factory() as session:
        assert await _finalize_batch_if_complete(batch_id, session) == "COMPLETED"


async def _turn_flag_off(db, archive):
    policy = await db.scalar(select(models.SlaPolicy).where(models.SlaPolicy.name == "Manual-test"))
    policy.backup_exchange_archive = False


async def _archive_row(db, archive):
    archive.archived_at = datetime.utcnow()


async def _lose_licence(db, archive):
    archive.extra_data = {"license_missing": True}


async def _make_inaccessible(db, archive):
    archive.status = models.ResourceStatus.INACCESSIBLE


@pytest.mark.parametrize("change", [_turn_flag_off, _archive_row, _lose_licence, _make_inaccessible])
async def test_a_dispatched_leaf_stays_a_leaf_whatever_changes_mid_batch(store, change):
    """The opposite direction: the archive WAS dispatched and is still running when its flag is turned off /
    the row archived / its licence lost / it turns INACCESSIBLE. Dropping it finalized the batch COMPLETED
    while its backup ran on (and could still fail): a status that lies."""
    from shared.batch_rollup import _finalize_batch_if_complete
    batch_id = await _batch_with_archive(store, archive_enabled=True)
    user, kids = await _batch_children(store, batch_id)
    archive = kids["USER_ARCHIVE"]
    job_id = await _dispatch(store, batch_id, members=[user, kids["USER_MAIL"].id, archive.id],
                             status=models.JobStatus.RUNNING)
    snap = uuid4()
    async with store.factory.begin() as db:
        db.add(models.Snapshot(id=snap, job_id=job_id, resource_id=archive.id, backend_id=store.backend,
                               status=models.SnapshotStatus.IN_PROGRESS, created_at=datetime.utcnow()))
        await change(db, await db.get(models.Resource, archive.id))
    async with store.factory() as session:
        assert await _finalize_batch_if_complete(batch_id, session) is None
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, snap)).status = models.SnapshotStatus.FAILED
        (await db.get(models.Job, job_id)).status = models.JobStatus.PARTIAL
    async with store.factory() as session:
        assert await _finalize_batch_if_complete(batch_id, session) == "PARTIAL"


async def test_a_dispatched_leaf_its_settled_job_never_snapshotted_ends_the_batch_partial(store):
    """A dispatched member whose job settled without ever writing a snapshot (archived before intake, message
    lost; the job layer counts it missing) must not hold the batch for the 24 h sweep; it was not backed up."""
    from shared.batch_rollup import _finalize_batch_if_complete
    batch_id = await _batch_with_archive(store, archive_enabled=True)
    user, kids = await _batch_children(store, batch_id)
    archive = kids["USER_ARCHIVE"]
    await _dispatch(store, batch_id, members=[user, kids["USER_MAIL"].id, archive.id],
                    status=models.JobStatus.RUNNING)
    async with store.factory() as session:
        assert await _finalize_batch_if_complete(batch_id, session) is None
    async with store.factory.begin() as db:
        await db.execute(models.Job.__table__.update().values(status=models.JobStatus.PARTIAL))
        (await db.get(models.Resource, archive.id)).archived_at = datetime.utcnow()
    async with store.factory() as session:
        assert await _finalize_batch_if_complete(batch_id, session) == "PARTIAL"


@pytest.mark.parametrize("state", ["COMPLETED", "IN_PROGRESS", "FAILED"])
async def test_other_job_cannot_supply_or_hold_this_batchs_missing_leaf(store, state):
    from shared.batch_rollup import _finalize_batch_if_complete
    batch_id = await _batch_with_archive(store, archive_enabled=True)
    user, kids = await _batch_children(store, batch_id)
    archive = kids["USER_ARCHIVE"].id
    await _dispatch(store, batch_id, members=[user, kids["USER_MAIL"].id, archive])
    async with store.factory.begin() as db:
        other = models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=store.tenant,
                           status=models.JobStatus.COMPLETED, spec={"batch_id": str(uuid4())})
        db.add(other)
        await db.flush()
        db.add(models.Snapshot(id=uuid4(), job_id=other.id, resource_id=archive, backend_id=store.backend,
                               status=models.SnapshotStatus(state), created_at=datetime.utcnow()))
    async with store.factory() as db:
        assert await _finalize_batch_if_complete(batch_id, db) == "PARTIAL"
        assert await _finalize_batch_if_complete(batch_id, db) is None


async def test_newer_competitor_cannot_reopen_a_completed_batch(store):
    from shared.batch_rollup import _finalize_batch_if_complete
    batch_id = await _batch_with_archive(store, archive_enabled=False)
    user, kids = await _batch_children(store, batch_id)
    await _dispatch(store, batch_id, members=[user, kids["USER_MAIL"].id])
    async with store.factory.begin() as db:
        other = models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=store.tenant,
                           status=models.JobStatus.RUNNING, spec={"batch_id": str(uuid4())})
        db.add(other)
        await db.flush()
        db.add(models.Snapshot(id=uuid4(), job_id=other.id, resource_id=user, backend_id=store.backend,
                               status=models.SnapshotStatus.IN_PROGRESS, created_at=datetime.utcnow()))
    async with store.factory() as db:
        assert await _finalize_batch_if_complete(batch_id, db) == "COMPLETED"


@pytest.mark.parametrize("blocker", ["job", "discovery", "snapshot", "partition"])
async def test_aged_batches_wait_for_real_work_and_close_as_soon_as_it_finishes(store, blocker):
    from shared.batch_rollup import sweep_batch
    batch_id = await _batch_with_archive(store, archive_enabled=False)
    user, kids = await _batch_children(store, batch_id)
    await _dispatch(store, batch_id, members=[user, kids["USER_MAIL"].id])
    async with store.factory.begin() as db:
        batch = await db.get(models.BackupBatch, batch_id)
        batch.created_at = datetime.utcnow() - timedelta(days=3)
        job = await db.scalar(select(models.Job))
        snap = await db.scalar(select(models.Snapshot).where(models.Snapshot.resource_id == user))
        if blocker == "job":
            job.status = models.JobStatus.RUNNING
        if blocker == "discovery":
            db.add(models.BatchPendingUser(batch_id=batch_id, user_id=user, state="WAITING_DISCOVERY",
                                           deadline_at=datetime.utcnow() + timedelta(minutes=5)))
        if blocker == "snapshot":
            snap.status = models.SnapshotStatus.IN_PROGRESS
        if blocker == "partition":
            db.add(models.SnapshotPartition(job_id=job.id, snapshot_id=snap.id, resource_id=user,
                                            tenant_id=store.tenant, partition_index=0, status="QUEUED"))
    async with store.factory() as db:
        assert await sweep_batch(db, batch_id, 24) is None
        await db.rollback()
        assert (await db.get(models.BackupBatch, batch_id)).status == "IN_PROGRESS"
    async with store.factory.begin() as db:
        await db.execute(models.Job.__table__.update().values(status=models.JobStatus.COMPLETED))
        await db.execute(models.Snapshot.__table__.update().values(status=models.SnapshotStatus.COMPLETED))
        await db.execute(models.SnapshotPartition.__table__.update().values(status="COMPLETED"))
        await db.execute(models.BatchPendingUser.__table__.update().values(state="BACKUP_ENQUEUED"))
    async with store.factory() as db:
        assert await sweep_batch(db, batch_id, 24) == "COMPLETED"
        assert await sweep_batch(db, batch_id, 24) is None


@pytest.mark.parametrize("orphan", [True, False])
async def test_expired_incomplete_batch_never_claims_complete(store, orphan):
    from shared.batch_rollup import sweep_batch
    batch_id = await _batch_with_archive(store, archive_enabled=True)
    async with store.factory.begin() as db:
        batch = await db.get(models.BackupBatch, batch_id)
        batch.created_at = datetime.utcnow() - timedelta(days=3)
        if not orphan:
            job = models.Job(id=uuid4(), type=models.JobType.BACKUP, tenant_id=store.tenant,
                             status=models.JobStatus.PARTIAL, spec={"batch_id": str(batch_id)})
            db.add(job)
            await db.flush()
            await db.execute(models.Snapshot.__table__.update().values(job_id=job.id))
    async with store.factory() as db:
        assert await sweep_batch(db, batch_id, 24) == ("FAILED" if orphan else "PARTIAL")
