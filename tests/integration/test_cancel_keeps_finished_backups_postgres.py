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


@pytest.mark.parametrize("lock", ["resources", "snapshots"])
@pytest.mark.parametrize("clicked", [JobStatus.RUNNING, JobStatus.COMPLETED])
async def test_a_batch_cancel_that_meets_a_lock_ends_later_not_never(ops, monkeypatch, clicked, lock):
    """Another job of the batch is being written to. The cancel answered 204 and had cancelled nothing; begun in the
    background (the clicked job locked too), it ended without a word and its job stayed CANCELLING."""
    monkeypatch.setattr(ops.js, "CANCEL_LOCK_WAIT_S", 1)
    batch, one, other = uuid4(), await ops.resource(), await ops.resource(delta_token="x")
    job, sibling = await ops.job(one, batch=batch, status=clicked), await ops.job(other, batch=batch)
    own = await ops.snapshot(job, one, DONE if clicked == JobStatus.COMPLETED else RUNNING, "a")
    theirs = await ops.snapshot(sibling, other, RUNNING, "b")
    async with ops.store.factory() as first, ops.store.factory() as second:
        await first.execute(text("SELECT 1 FROM snapshots WHERE id = :s FOR UPDATE"), {"s": own})
        await second.execute(text(f"SELECT 1 FROM {lock} WHERE id = :i FOR UPDATE"), {"i": other if lock == "resources" else theirs})

        async def later():
            await asyncio.sleep(1.5)
            await first.rollback()
            await asyncio.sleep(3)
            await second.rollback()
        _, answer = await asyncio.gather(later(), ops.cancel(job))
    assert answer is not None and answer.status_code == 202
    assert (await ops.row(models.Job, sibling)).status == JobStatus.CANCELLED
    assert (await ops.row(models.Snapshot, theirs)).status == FAILED
    if clicked == JobStatus.RUNNING:
        assert (await ops.row(models.Job, job)).status == JobStatus.CANCELLED
        assert (await ops.row(models.Snapshot, own)).status == FAILED


async def test_a_background_cancel_tries_again_ever_more_slowly_but_soon_after_a_lock(ops, monkeypatch):
    monkeypatch.setattr(ops.js, "CANCEL_LOCK_WAIT_S", 0.1)
    monkeypatch.setattr(ops.js, "RESUME_CANCELS_EVERY_S", 0.8)
    rid, real, calls = await ops.resource(), ops.js._cancel_job, []
    jid = await ops.job(rid)

    class Locked(Exception):
        sqlstate = "55P03"
    errors = [ConnectionError("the database restarted")] * 5 + [Locked()] * 2

    async def cancel(*args, **kwargs):
        calls.append(asyncio.get_running_loop().time())
        if len(calls) <= len(errors):
            raise errors[len(calls) - 1]
        return await real(*args, **kwargs)
    monkeypatch.setattr(ops.js, "_cancel_job", cancel)
    await asyncio.wait_for(ops.js._finish_cancel(jid), 20)
    assert (await ops.row(models.Job, jid)).status == JobStatus.CANCELLED
    waits = [later - before for before, later in zip(calls, calls[1:])]
    assert [w > least for w, least in zip(waits, (0.09, 0.19, 0.39, 0.79, 0.79))] == [True] * 5
    assert max(waits) < 1.5 and max(waits[5:]) < 0.6        # bounded; a lock is looked at again soon
    await asyncio.wait_for(ops.js._finish_cancel(uuid4()), 20)      # a job that is gone: nothing to try again


async def left_cancelling(ops, *resources, batch=None):
    jid = await ops.job(*resources, batch=batch)
    async with ops.store.factory.begin() as db:
        job = await db.get(models.Job, jid)
        job.status, job.result = JobStatus.CANCELLING, {"cancel_requested_at": "2026-12-24T10:00:00+00:00"}
    return jid


async def test_many_background_cancels_leave_connections_free_and_a_locked_batch_holds_up_no_other(ops, monkeypatch):
    monkeypatch.setattr(ops.js, "CANCEL_LOCK_WAIT_S", 1)
    monkeypatch.setattr(ops.js, "_finishers", asyncio.Semaphore(5), raising=False)      # a loop of its own for each test
    batch, stuck, real, now, most = uuid4(), await ops.resource(delta_token="x"), ops.js._cancel_job, [], []

    async def cancel(*args, **kwargs):
        now.append(1)
        most.append(len(now))
        try:
            return await real(*args, **kwargs)
        finally:
            now.pop()
    monkeypatch.setattr(ops.js, "_cancel_job", cancel)
    sibling = await ops.job(stuck, batch=batch)
    await ops.snapshot(sibling, stuck, RUNNING, "a")
    waiting = [await left_cancelling(ops, await ops.resource(), batch=batch) for _ in range(20)]
    free = await left_cancelling(ops, await ops.resource())

    async def ended(*jobs):
        for _ in range(100):
            if {(await ops.row(models.Job, j)).status for j in jobs} == {JobStatus.CANCELLED}:
                return True
            await asyncio.sleep(0.1)
    async with ops.store.factory() as holder:
        await holder.execute(text("SELECT 1 FROM resources WHERE id = :r FOR UPDATE"), {"r": stuck})
        await ops.js.resume_requested_cancels()
        assert await ended(free)
        assert not [j for j in waiting if (await ops.row(models.Job, j)).status == JobStatus.CANCELLED]
        await holder.rollback()
    assert await ended(sibling, *waiting)
    assert max(most) <= 5


async def test_the_background_cancels_may_use_a_tenth_of_the_connections(ops):
    from shared.config import settings
    assert ops.js._finishers._value == max(1, (settings.DB_POOL_SIZE + settings.DB_MAX_OVERFLOW) // 10) == 5


async def test_a_cancel_that_ends_in_a_deadlock_is_finished_later_too(ops, monkeypatch):
    rid, held = await ops.resource(), asyncio.Event()
    jid = await ops.job(rid)
    sid, count_items = await ops.snapshot(jid, rid, RUNNING, "a"), ops.js.cancel_copy_work

    async def first(*args, **kwargs):       # the cancel has the job's row now
        held.set()
        return await count_items(*args, **kwargs)
    monkeypatch.setattr(ops.js, "cancel_copy_work", first)
    async with ops.store.factory() as other:
        await other.execute(text("SET LOCAL deadlock_timeout = '60s'"))      # so it is the cancel that is thrown out
        await other.execute(text("SELECT 1 FROM snapshots WHERE id = :s FOR UPDATE"), {"s": sid})
        cancel = asyncio.create_task(ops.cancel(jid))
        await held.wait()
        await asyncio.wait_for(other.execute(text("SELECT 1 FROM jobs WHERE id = :j FOR UPDATE"), {"j": jid}), 20)
        await other.rollback()
    assert (await cancel).status_code == 202
    assert (await ops.row(models.Job, jid)).status == JobStatus.CANCELLED
    assert (await ops.row(models.Snapshot, sid)).status == FAILED


async def test_a_job_left_cancelling_is_finished_without_a_restart(ops, monkeypatch):
    """Its finisher died with another replica of the service, after this one had started. A look that fails is not the last."""
    monkeypatch.setattr(ops.js, "RESUME_CANCELS_EVERY_S", 0.2)
    connect, down = ops.js.cancel_session_factory, [1]

    def factory():
        if down:
            down.pop()
            raise ConnectionError("the database restarted")
        return connect()
    monkeypatch.setattr(ops.js, "cancel_session_factory", factory)
    look = asyncio.create_task(ops.js.resume_cancels_forever())
    try:
        await asyncio.sleep(0.5)
        assert not down
        rid = await ops.resource()
        jid = await left_cancelling(ops, rid)
        sid = await ops.snapshot(jid, rid, RUNNING, "a")
        for _ in range(50):
            await asyncio.sleep(0.2)
            if (await ops.row(models.Job, jid)).status == JobStatus.CANCELLED:
                break
        assert (await ops.row(models.Job, jid)).status == JobStatus.CANCELLED
        assert (await ops.row(models.Snapshot, sid)).status == FAILED
    finally:
        look.cancel()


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
async def test_a_finished_backup_the_old_build_had_marked_for_deletion_becomes_a_backup_again(ops, status, monkeypatch):
    monkeypatch.setenv("COPY_WORK_ENABLED", "true")         # as shipped
    monkeypatch.setenv("PROVIDER_WORK_ENABLED", "true")
    sid = await marked_by_the_old_build(ops, status, "a")
    await ops.sweep()
    await kept(ops, sid, status, "a")
    assert (await ops.row(models.Snapshot, sid)).extra_data["other"] == 1


async def test_without_copy_and_provider_work_a_marked_backup_is_deleted_to_the_end(ops, monkeypatch):
    """With both switched off the older build deleted files without first claiming the run: such a backup may already lack
    some, and nothing on it says so."""
    from shared import copy_workflow, provider_work
    monkeypatch.setenv("COPY_WORK_ENABLED", "false")
    monkeypatch.setenv("PROVIDER_WORK_ENABLED", "false")
    monkeypatch.setattr(copy_workflow, "_COPY_GUARDS_ACTIVE", False)
    monkeypatch.setattr(provider_work, "_GUARDS", False)
    sid = await marked_by_the_old_build(ops, DONE, "a")
    rid = (await ops.row(models.Snapshot, sid)).resource_id
    async with ops.store.factory.begin() as db:
        db.add(models.SharePointDriveDelta(resource_id=rid, drive_id="drive", delta_token="moved"))
    await ops.sweep()
    assert await ops.row(models.Snapshot, sid) is None
    async with ops.store.factory() as db:
        assert (await db.scalars(select(models.SharePointDriveDelta.drive_id))).all() == []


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


@pytest.mark.parametrize("jobs", [1, 2])
@pytest.mark.parametrize("statuses, text_shown, warnings, percent", [
    ([DONE, PARTIAL, RUNNING, None], "Cancelled: 2 finished backups kept (3.0 KiB), 2 not backed up", {"partial": 1, "failed": 0}, 50),
    ([DONE, FAILED, RUNNING, None], "Cancelled: 1 finished backup kept (2.0 KiB), 3 not backed up", {"partial": 0, "failed": 1}, 25),
    ([DONE, DONE, DONE, DONE], "Cancelled: 4 finished backups kept (8.0 KiB)", None, 100),
    ([RUNNING, None, None, None], "Cancelled", None, 0),
], ids=["two kept", "one kept, one had failed", "all had finished", "nothing kept"])
async def test_activity_says_what_a_cancelled_run_kept_and_what_it_did_not_back_up(ops, monkeypatch, statuses, text_shown,
                                                                                   warnings, percent, jobs):
    """As shipped (BATCH_ROW_REDESIGN_ENABLED on): the row said "2.0 KiB backed up", 100 %, done 2 of 2."""
    batch, rids = uuid4(), [await ops.resource() for _ in range(4)]
    jids = [await ops.job(*rids, batch=batch)] if jobs == 1 else [await ops.job(*rids[:2], batch=batch), await ops.job(*rids[2:], batch=batch)]
    async with ops.store.factory.begin() as db:
        await db.execute(text("INSERT INTO backup_batches (id, tenant_id, source, scope_user_ids, status, created_at) "
                              "VALUES (:b, :t, 'manual', :u, 'IN_PROGRESS', now() - interval '2 hours')"),
                         {"b": batch, "t": ops.store.tenant, "u": rids})
    for n, (rid, status) in enumerate(zip(rids, statuses)):
        if status:
            await ops.snapshot(jids[n // 2 if jobs == 2 else 0], rid, status, "a")
    async with ops.store.factory.begin() as db:
        await db.execute(text("UPDATE snapshots SET bytes_added = CASE status::text WHEN 'COMPLETED' THEN 2048 ELSE 1024 END"))
        await db.execute(text("UPDATE snapshots SET bytes_added = 0 WHERE status = 'FAILED'"))
    await ops.cancel(jids[0])
    audit = service("audit-service")
    monkeypatch.setattr(audit, "async_session_factory", ops.store.factory)
    monkeypatch.setattr(audit.settings, "BATCH_ROW_REDESIGN_ENABLED", True)
    for when in ("at once", "cleaned up"):
        for wanted in (None, "Canceled"):
            feed = await audit.list_activities(tenantId=str(ops.store.tenant), serviceType=None, start_date=None, end_date=None,
                                               operation=None, status=wanted, page=1, size=50, group=None)
            [row] = feed["items"]
            assert (row["status"], row["details"], row.get("warnings"), row["progressPct"]) == ("Canceled", text_shown, warnings, percent), when
            done = sum(s in (DONE, PARTIAL) for s in statuses)
            assert row["counts"]["total"] == 4 and row["counts"]["done"] + row["counts"]["partial"] == done and not row["cancellable"]
        await ops.sweep()
    shown = {r["resourceId"]: r.get("status") for r in (await audit.get_batch_children(str(batch)))["resources"]}
    assert [shown.get(str(rid)) for rid in rids] == [s.value if s in (DONE, PARTIAL, FAILED) else None for s in statuses]


async def test_activity_of_a_users_run_cancelled_before_the_users_mail_and_files_were_started(ops, monkeypatch):
    """The run is over for these too: nobody will start them."""
    batch, user = uuid4(), await ops.resource(ResourceType.ENTRA_USER)
    mail, drive = await ops.resource(ResourceType.USER_MAIL), await ops.resource(ResourceType.USER_ONEDRIVE)
    jid = await ops.job(user, batch=batch)
    async with ops.store.factory.begin() as db:
        await db.execute(text("UPDATE resources SET parent_resource_id = :u, status = 'ACTIVE' WHERE id = ANY(:c)"), {"u": user, "c": [mail, drive]})
        await db.execute(text("INSERT INTO backup_batches (id, tenant_id, source, scope_user_ids, status, created_at) "
                              "VALUES (:b, :t, 'manual', :u, 'IN_PROGRESS', now() - interval '2 hours')"),
                         {"b": batch, "t": ops.store.tenant, "u": [user]})
    await ops.snapshot(jid, user, DONE, "a")
    await ops.cancel(jid)
    audit = service("audit-service")
    monkeypatch.setattr(audit, "async_session_factory", ops.store.factory)
    monkeypatch.setattr(audit.settings, "BATCH_ROW_REDESIGN_ENABLED", True)
    [row] = (await audit.list_activities(tenantId=str(ops.store.tenant), serviceType=None, start_date=None, end_date=None,
                                         operation=None, status=None, page=1, size=50, group=None))["items"]
    assert (row["status"], row["details"]) == ("Canceled", "Cancelled: 1 finished backup kept, 2 not backed up")


@pytest.mark.parametrize("second", ["finished", "cancelled by the user"])
async def test_activity_of_a_run_the_storage_switch_started_again(ops, monkeypatch, second):
    """The switch sets a job that does not end to CANCELLED and queues the same job again in the same batch. Nobody
    cancelled the run: what the second job did counts."""
    from shared.batch_rollup import _finalize_batch_if_complete
    batch, rids = uuid4(), [await ops.resource() for _ in range(3)]
    first = await ops.job(*rids, batch=batch, status=JobStatus.CANCELLED)
    again = await ops.job(*rids, batch=batch, status=JobStatus.COMPLETED if second == "finished" else JobStatus.RUNNING)
    async with ops.store.factory.begin() as db:
        await db.execute(text("UPDATE jobs SET retry_reason = 'aborted_by_toggle_7' WHERE id = :j"), {"j": first})
        await db.execute(text("UPDATE jobs SET retry_reason = 'toggle_retry_from_event_7' WHERE id = :j"), {"j": again})
        await db.execute(text("INSERT INTO backup_batches (id, tenant_id, source, scope_user_ids, status, created_at) "
                              "VALUES (:b, :t, 'manual', :u, 'IN_PROGRESS', now() - interval '2 hours')"),
                         {"b": batch, "t": ops.store.tenant, "u": rids})
    for rid in rids[:3 if second == "finished" else 1]:
        await ops.snapshot(again, rid, DONE, "a")
    if second == "finished":
        async with ops.store.factory() as db:
            assert await _finalize_batch_if_complete(batch, db) == "COMPLETED"
    else:
        await ops.cancel(again)
    audit = service("audit-service")
    monkeypatch.setattr(audit, "async_session_factory", ops.store.factory)
    for shipped in (True, False):
        monkeypatch.setattr(audit.settings, "BATCH_ROW_REDESIGN_ENABLED", shipped)
        [row] = (await audit.list_activities(tenantId=str(ops.store.tenant), serviceType=None, start_date=None, end_date=None,
                                             operation=None, status=None, page=1, size=50, group=None))["items"]
        assert (row["status"], row["details"]) == (("Done", "Completed") if second == "finished" else
                                                   ("Canceled", "Cancelled: 1 finished backup kept, 2 not backed up"))
