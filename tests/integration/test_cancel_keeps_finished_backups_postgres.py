"""Cancel stops only what still runs. A backup of the same job that had finished stays a backup.

Rollout rehearsal 2026-12-24, F5: cancelling one bulk job deleted the finished backups of its other resources (rows and
files) 30 s later. Their cursors stayed where those backups had put them, so every later backup read only newer
changes, said COMPLETED and lacked the deleted backup's changes for good (a site was still 38 files short two cycles on)."""
from __future__ import annotations

import asyncio
import importlib.util
from uuid import uuid4

import pytest
from sqlalchemy import select, text

from cancel_fakes import ROOT, job_service, ops  # noqa: F401  (fixtures)
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from shared import models
from shared.models import JobStatus, ResourceType, SnapshotStatus

pytestmark = pytest.mark.integration
DONE, PARTIAL, RUNNING, FAILED = (SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL, SnapshotStatus.IN_PROGRESS,
                                  SnapshotStatus.FAILED)


async def kept(ops, sid, status, *rows):
    snap = await ops.row(models.Snapshot, sid)
    assert snap is not None and snap.status == status
    assert not {"cancelled_at", "cancel_phase"} & set(snap.extra_data or {})
    assert await ops.rows(sid) == set(rows) and snap.item_count == len(rows)
    assert not [path for path in ops.deleted if path.startswith(str(sid))]
    resource = await ops.row(models.Resource, snap.resource_id)
    assert (resource.last_backup_status, resource.last_backup_job_id) == (status.value, snap.job_id)


async def test_a_cancelled_job_keeps_its_finished_backups_and_drops_the_running_one(ops):
    done, partial, running, waiting = [await ops.resource() for _ in range(4)]
    jid = await ops.job(done, partial, running, waiting)
    first = await ops.snapshot(jid, done, DONE, "a", "b")
    second = await ops.snapshot(jid, partial, PARTIAL, "c")
    third = await ops.snapshot(jid, running, RUNNING, "d")
    await ops.cancel(jid)
    assert (await ops.row(models.Job, jid)).status == JobStatus.CANCELLED
    assert (await ops.row(models.Snapshot, third)).status == FAILED
    await ops.sweep()
    await kept(ops, first, DONE, "a", "b")
    await kept(ops, second, PARTIAL, "c")
    assert await ops.row(models.Snapshot, third) is None and ops.deleted == [f"{third}/d"]
    for rid in (running, waiting):
        assert (await ops.row(models.Resource, rid)).last_backup_status == "CANCELLED"


@pytest.mark.parametrize("clicked", [JobStatus.RUNNING, JobStatus.COMPLETED])
async def test_cancelling_a_batch_keeps_the_finished_backups_of_its_other_jobs(ops, clicked):
    batch, one, other, last = uuid4(), *[await ops.resource() for _ in range(3)]
    clicked_job, sibling = await ops.job(one, batch=batch, status=clicked), await ops.job(other, last, batch=batch)
    first = await ops.snapshot(clicked_job, one, DONE, "a")
    second = await ops.snapshot(sibling, other, DONE, "b")
    third = await ops.snapshot(sibling, last, RUNNING, "c")
    await ops.cancel(clicked_job)
    assert (await ops.row(models.Job, sibling)).status == JobStatus.CANCELLED
    await ops.sweep()
    await kept(ops, first, DONE, "a")
    await kept(ops, second, DONE, "b")
    assert await ops.row(models.Snapshot, third) is None


async def test_a_second_cancel_and_the_cancel_of_a_finished_job_change_nothing(ops):
    one, other = await ops.resource(), await ops.resource()
    finished, cancelled = await ops.job(one, status=JobStatus.COMPLETED), await ops.job(other)
    first, second = await ops.snapshot(finished, one, DONE, "a"), await ops.snapshot(cancelled, other, PARTIAL, "b")
    for _ in range(2):
        await ops.cancel(finished)
        await ops.cancel(cancelled)
        await ops.sweep()
    assert (await ops.row(models.Job, finished)).status == JobStatus.COMPLETED
    await kept(ops, first, DONE, "a")
    await kept(ops, second, PARTIAL, "b")


async def test_a_backup_that_finishes_while_the_cancel_waits_for_it_is_kept(ops, monkeypatch):
    """The settlement holds the job and the snapshot; the cancel sees what it committed."""
    monkeypatch.setattr(ops.js, "CANCEL_LOCK_WAIT_S", 10)
    rid = await ops.resource()
    jid = await ops.job(rid)
    sid = await ops.snapshot(jid, rid, RUNNING, "a")
    async with ops.store.factory.begin() as settle:
        await settle.execute(text("SELECT 1 FROM jobs WHERE id = :j FOR KEY SHARE"), {"j": jid})
        await settle.execute(text("UPDATE snapshots SET status = 'COMPLETED' WHERE id = :s"), {"s": sid})
        await settle.execute(text("UPDATE resources SET last_backup_status = 'COMPLETED', last_backup_job_id = :j WHERE id = :r"),
                             {"j": jid, "r": rid})
        cancel = asyncio.create_task(ops.cancel(jid))
        await asyncio.sleep(0.5)
        assert not cancel.done()
    await cancel
    await ops.sweep()
    assert (await ops.row(models.Job, jid)).status == JobStatus.CANCELLED
    await kept(ops, sid, DONE, "a")


async def marked_by_the_old_build(ops, status, *rows):
    rid = await ops.resource()
    jid = await ops.job(rid, status=JobStatus.CANCELLED)
    sid = await ops.snapshot(jid, rid, status, *rows)
    async with ops.store.factory.begin() as db:
        snap, resource = await db.get(models.Snapshot, sid), await db.get(models.Resource, rid)
        snap.extra_data = {"other": 1, "cancelled_at": "2026-12-24T10:00:00+00:00", "cancelled_by_job_id": str(jid),
                           "cancel_phase": "completed_before_cancel"}
        resource.last_backup_status = "CANCELLED"
    return sid


@pytest.mark.parametrize("status", [DONE, PARTIAL])
async def test_a_finished_backup_the_old_build_had_marked_for_deletion_becomes_a_backup_again(ops, status):
    sid = await marked_by_the_old_build(ops, status, "a")
    await ops.sweep()
    await kept(ops, sid, status, "a")
    assert (await ops.row(models.Snapshot, sid)).extra_data["other"] == 1


async def test_a_marked_backup_whose_deletion_had_begun_is_deleted_to_the_end(ops):
    sid = await marked_by_the_old_build(ops, DONE, "a")
    async with ops.store.factory.begin() as db:
        (await db.get(models.Snapshot, sid)).status = SnapshotStatus.PENDING_DELETION
    await ops.sweep()
    assert await ops.row(models.Snapshot, sid) is None


def service(name):
    """services/<name>/main.py, imported without starting it."""
    spec = importlib.util.spec_from_file_location(f"cancel_keeps_{name.replace('-', '_')}", ROOT / "services" / name / "main.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


async def test_a_cancelled_run_an_older_build_had_made_a_backup_is_no_restore_point(ops):
    rid = await ops.resource()
    jid, cancelled = await ops.job(rid), await ops.job(rid, status=JobStatus.CANCELLED)
    kept = await ops.snapshot(jid, rid, DONE, "a")
    await ops.snapshot(cancelled, rid, DONE, "b", extra={"cancelled_at": "2026-12-24T10:00:00+00:00"})
    snapshots, resources = service("snapshot-service"), service("resource-service")
    async with ops.store.factory() as db:
        versions = await snapshots.list_snapshots(str(rid), page=1, size=50, include_children=False, include_failed=False,
                                                  include_empty=False, db=db)
        points = (await db.scalars(select(models.Snapshot.id).where(models.Snapshot.resource_id == rid,
                                                                    snapshots._real_restore_point()))).all()
        counted = await db.scalar(text(f"SELECT count(*) FROM snapshots s WHERE s.resource_id = :r AND {resources._REAL_RESTORE_POINT_SQL}"),
                                  {"r": rid})
    assert ([v.id for v in versions.content], points, counted) == ([str(kept)], [kept], 1)


async def test_a_kept_backup_is_copied_to_the_second_region(ops):
    rid = await ops.resource()
    jid = await ops.job(rid)
    sid = await ops.snapshot(jid, rid, DONE, "a")
    await ops.cancel(jid)
    await ops.sweep()
    dr = service("dr-replication-worker")
    async with ops.store.factory() as db:
        waiting = (await db.scalars(select(models.Snapshot.id).where(dr._dr_replicable_snapshot(), dr._dr_pending_retryable()))).all()
    assert waiting == [sid]
    await kept(ops, sid, DONE, "a")


async def test_the_resource_list_shows_a_kept_backup_as_what_it_is(ops):
    done, partial, running = await ops.resource(), await ops.resource(), await ops.resource()
    jid = await ops.job(done, partial, running)
    await ops.snapshot(jid, done, DONE, "a")
    await ops.snapshot(jid, partial, PARTIAL, "b")
    await ops.snapshot(jid, running, RUNNING, "c")
    await ops.cancel(jid)
    async with ops.store.factory() as db:
        listed = await service("resource-service").list_resources(
            tenantId=str(ops.store.tenant), page=1, size=50, status=None, types="SHAREPOINT_SITE", includeHidden=False,
            query=None, sla=None, db=db)
    shown = {item["id"]: item["last_backup_status"] for item in listed["items"]}
    assert shown == {str(done): "COMPLETED", str(partial): "PARTIAL", str(running): "CANCELLED"}


async def test_activity_shows_the_kept_backups_of_a_cancelled_run(ops, monkeypatch):
    """The run's own row: "Canceled" when nothing was kept, else what was kept, with a warning."""
    async def shown(statuses):
        batch, rids = uuid4(), [await ops.resource() for _ in range(3)]
        jid = await ops.job(*rids, batch=batch)
        for rid, status in zip(rids, statuses):
            await ops.snapshot(jid, rid, status, "a")
        await ops.cancel(jid)
        await ops.sweep()
        audit = service("audit-service")
        monkeypatch.setattr(audit, "async_session_factory", ops.store.factory)
        children = {r["resourceId"]: r.get("status") for r in (await audit.get_batch_children(str(batch)))["resources"]}
        async with ops.store.factory() as db:
            [row] = [r for r in await audit._batch_backup_activity_rows(
                db, tenant_id=str(ops.store.tenant), start_date=None, end_date=None, limit=50, status=None)
                if str(batch) in map(str, r.values())]
        return row["status"], bool(row.get("warnings")), [children.get(str(rid)) for rid in rids]
    assert await shown([DONE, PARTIAL, RUNNING]) == ("Done", True, ["COMPLETED", "PARTIAL", None])
    assert (await shown([RUNNING]))[0] == "Canceled"
