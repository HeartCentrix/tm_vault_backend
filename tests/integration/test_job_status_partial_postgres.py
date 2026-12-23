"""A backup job that finished with PARTIAL/FAILED snapshots is PARTIAL, not COMPLETED.

Taylor Morrison log issue #35: 115 jobs read COMPLETED while their result
showed snapshots_partial > 0 (USER_ARCHIVE 81, USER_CHATS 24, ...), because
the jobs table had no PARTIAL status. The rule is the activity feed's "Done
with warnings" (derive_batch_status, which counts every snapshot by job_id):
a job that would finish COMPLETED finishes PARTIAL when any of its snapshots
is PARTIAL or FAILED. PARTIAL is terminal everywhere COMPLETED is.
"""
import importlib.util
import os
import pathlib
import sys
from datetime import datetime
from unittest.mock import AsyncMock
from uuid import uuid4

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

import pytest

import test_chat_catalogue_postgres as _catalogue
from test_copy_worker_handoff_postgres import prepare
import test_copy_worker_handoff_postgres as _handoff
from shared import models

store = _catalogue.store
bw = _handoff.bw

pytestmark = pytest.mark.integration

_SVC_DIR = pathlib.Path(__file__).resolve().parents[2] / "services" / "audit-service"
if str(_SVC_DIR) not in sys.path:
    sys.path.insert(0, str(_SVC_DIR))
_spec = importlib.util.spec_from_file_location("audit_main_partial_under_test", _SVC_DIR / "main.py")
_as = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = _as
_spec.loader.exec_module(_as)


def _worker(bw):
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "partial-job-status"
    return worker


async def _add_snapshot(db, store, job_id, status, resource_id=None):
    db.add(models.Snapshot(id=uuid4(), resource_id=resource_id or store.resource, job_id=job_id,
                           backend_id=store.backend, status=status, completed_at=datetime.utcnow(),
                           extra_data={}))


@pytest.mark.parametrize("statuses,expected", [
    (("COMPLETED",), "COMPLETED"),
    (("PARTIAL",), "PARTIAL"),
    (("COMPLETED", "FAILED"), "PARTIAL"),
])
async def test_single_job_completion_follows_the_activity_feed_warning_rule(
        store, monkeypatch, bw, statuses, expected):
    scope, _ = await prepare(store, monkeypatch, bw)
    async with store.factory.begin() as db:
        head = await db.get(models.Snapshot, scope.snapshot_id)
        head.status = models.SnapshotStatus[statuses[0]]
        for status in statuses[1:]:
            await _add_snapshot(db, store, head.job_id, models.SnapshotStatus[status])
        job_id = head.job_id
    async with store.factory() as db:
        await _worker(bw).update_job_status(db, job_id, models.JobStatus.COMPLETED, {})
    async with store.factory() as db:
        job = await db.get(models.Job, job_id)
    assert job.status.value == expected
    assert job.completed_at is not None and job.progress_pct == 100


async def test_bulk_parent_with_a_partial_child_flips_partial_once(store, monkeypatch, bw):
    scope, _ = await prepare(store, monkeypatch, bw)
    second = uuid4()
    async with store.factory.begin() as db:
        head = await db.get(models.Snapshot, scope.snapshot_id)
        head.status, head.completed_at = models.SnapshotStatus.COMPLETED, datetime.utcnow()
        job = await db.get(models.Job, head.job_id)
        job.batch_resource_ids = [str(store.resource), str(second)]
        db.add(models.Resource(id=second, tenant_id=store.tenant, type=models.ResourceType.USER_CHATS,
                               external_id="second-partial", display_name="Second", extra_data={}))
        await db.flush()
        await _add_snapshot(db, store, job.id, models.SnapshotStatus.PARTIAL, second)
        job_id = job.id
    worker = _worker(bw)
    worker._stamp_unsettled_bulk_job_resources_failed = AsyncMock(return_value=0)
    async with store.factory() as db:
        assert await worker._finalize_bulk_parent_if_complete(db, job_id) == "PARTIAL"
        # PARTIAL is terminal: a late sibling finalizer must not re-flip it.
        assert await worker._finalize_bulk_parent_if_complete(db, job_id) is None
    worker._stamp_unsettled_bulk_job_resources_failed.assert_awaited_once()
    async with store.factory() as db:
        job = await db.get(models.Job, job_id)
    assert job.status == models.JobStatus.PARTIAL and job.result["snapshots_partial"] == 1


async def test_reconciler_orphan_job_with_partial_snapshot_finishes_partial(store):
    from sqlalchemy import text
    from shared.reconciler import sweep_orphans
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        # Raw-SQL table outside the ORM metadata (same DDL as test_copy_guard_wiring_postgres).
        await db.execute(text("CREATE TABLE worker_heartbeats (worker_id uuid, last_seen_at timestamp)"))
        head = await db.get(models.Snapshot, scope.snapshot_id)
        head.status, head.completed_at = models.SnapshotStatus.PARTIAL, datetime.utcnow()
        job_id = head.job_id
    async with store.factory() as db:
        assert (await sweep_orphans(db)).jobs_finalized == 1
    async with store.factory() as db:
        assert (await db.get(models.Job, job_id)).status == models.JobStatus.PARTIAL


async def _partial_batch(store, *, unrun_mail_child=False):
    """One PARTIAL job: ENTRA_USER parent + a chats child that ran PARTIAL."""
    scope = await store.new_scope()
    batch_id, parent = str(uuid4()), uuid4()
    async with store.factory.begin() as db:
        db.add(models.Resource(id=parent, tenant_id=store.tenant, type=models.ResourceType.ENTRA_USER,
                               external_id="aad-partial", display_name="Partial user"))
        await db.flush()
        (await db.get(models.Resource, store.resource)).parent_resource_id = parent
        if unrun_mail_child:
            db.add(models.Resource(id=uuid4(), tenant_id=store.tenant, type=models.ResourceType.USER_MAIL,
                                   external_id="aad-partial", display_name="Mail (not in this run)",
                                   parent_resource_id=parent))
        head = await db.get(models.Snapshot, scope.snapshot_id)
        head.status, head.completed_at = models.SnapshotStatus.PARTIAL, datetime.utcnow()
        job = await db.get(models.Job, head.job_id)
        job.status, job.completed_at = models.JobStatus.PARTIAL, datetime.utcnow()
        job.spec = {"batch_id": batch_id}
        job.batch_resource_ids = [str(parent), str(store.resource)]
    return batch_id


async def test_activity_row_for_a_partial_job_is_done_with_warnings_and_filterable(store, monkeypatch):
    await _partial_batch(store)
    monkeypatch.setattr(_as, "async_session_factory", store.factory)

    async def rows(status):
        async with store.factory() as db:
            return await _as._batch_backup_activity_rows(
                db, tenant_id=str(store.tenant), start_date=None, end_date=None, limit=50, status=status)

    [row] = await rows(None)
    assert row["status"] == "Done"
    assert row["warnings"]["partial"] == 1
    assert [r["id"] for r in await rows("Partial")] == [row["id"]]
    assert await rows("Failed") == []


async def test_batch_drilldown_treats_a_partial_job_as_terminal(store, monkeypatch):
    batch_id = await _partial_batch(store, unrun_mail_child=True)
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    body = await _as.get_batch_children(batch_id)
    children = [c["type"] for r in body["resources"] for c in (r.get("children") or [])]
    # Terminal batch: the never-run Mail child is hidden, the chats child stays.
    assert children == ["USER_CHATS"]


async def test_activity_details_of_a_partial_restore_say_why(store, monkeypatch):
    """A PARTIAL restore has no snapshots: its reason is its own stored result (live check, 29a427b)."""
    restore = uuid4()
    async with store.factory.begin() as db:
        db.add(models.Job(id=restore, type=models.JobType.RESTORE, tenant_id=store.tenant,
                          resource_id=store.resource, status=models.JobStatus.PARTIAL, completed_at=datetime.utcnow(),
                          spec={}, result={"restored_count": 9, "failed_count": 1, "done_with_errors": True,
                                           "manual_actions": ["1 mail attachment(s) could not be restored"]}))
    async with store.factory() as db:
        [row] = await _as._batch_job_activity_rows(db, tenant_id=str(store.tenant), start_date=None, end_date=None,
                                                    operation="RESTORE", limit=50, status=None)
    assert row["id"] == str(restore) and row["status"] == "Partial"
    assert row["details"].endswith("1 of 10 items failed · 1 mail attachment(s) could not be restored")


async def test_reconciler_waits_for_bulk_members_still_being_taken_in(store):
    """Sub-audit: STEP C flipped a bulk job terminal as soon as every EXISTING snapshot was,
    even while intake was still creating its other members' snapshots. A member whose resource
    exists but has no snapshot yet holds the flip while the job's snapshots are fresh; past that
    grace (intake long over) or for deleted resources, the backstop flips as before."""
    from datetime import timedelta
    from sqlalchemy import text, update
    from shared.reconciler import sweep_orphans
    scope = await store.new_scope()
    waiting = uuid4()
    async with store.factory.begin() as db:
        await db.execute(text("CREATE TABLE worker_heartbeats (worker_id uuid, last_seen_at timestamp)"))
        db.add(models.Resource(id=waiting, tenant_id=store.tenant, type=models.ResourceType.ENTRA_USER,
                               external_id="aad-waiting", display_name="Not yet taken in"))
        head = await db.get(models.Snapshot, scope.snapshot_id)
        head.status, head.completed_at = models.SnapshotStatus.COMPLETED, datetime.utcnow()
        job = await db.get(models.Job, head.job_id)
        job.resource_id, job.batch_resource_ids = None, [store.resource, waiting, uuid4()]
        job_id = job.id
    async with store.factory() as db:
        assert (await sweep_orphans(db)).jobs_finalized == 0
    async with store.factory.begin() as db:
        await db.execute(update(models.Snapshot).where(models.Snapshot.job_id == job_id)
                         .values(created_at=datetime.utcnow() - timedelta(minutes=20)))
    async with store.factory() as db:
        assert (await sweep_orphans(db)).jobs_finalized == 1


async def test_bulk_parent_with_a_deleted_member_settles_when_the_rest_do(store, monkeypatch, bw):
    """A member whose resource was deleted after the job was created never gets a snapshot (intake
    skips it), so `terminal < members` held the flip forever; only reconciler STEP C settled the job,
    minutes later. The finalizer counts the members that can still produce a snapshot, settles at
    once, and names the skipped one (all members gone is intake's L8 FAILED)."""
    from sqlalchemy import delete
    scope, _ = await prepare(store, monkeypatch, bw)
    second, gone = uuid4(), uuid4()
    async with store.factory.begin() as db:
        for rid in (second, gone):
            db.add(models.Resource(id=rid, tenant_id=store.tenant, type=models.ResourceType.USER_CHATS,
                                   external_id=f"member-{rid}", display_name="Member", extra_data={}))
        head = await db.get(models.Snapshot, scope.snapshot_id)
        head.status, head.completed_at = models.SnapshotStatus.COMPLETED, datetime.utcnow()
        job = await db.get(models.Job, head.job_id)
        job.batch_resource_ids = [store.resource, second, gone]
        await db.flush()
        await _add_snapshot(db, store, job.id, models.SnapshotStatus.COMPLETED, second)
        job_id = job.id
    async with store.factory.begin() as db:
        await db.execute(delete(models.Resource).where(models.Resource.id == gone))
    worker = _worker(bw)
    worker._stamp_unsettled_bulk_job_resources_failed = AsyncMock(return_value=0)
    async with store.factory() as db:
        assert await worker._finalize_bulk_parent_if_complete(db, job_id) == "PARTIAL"
    async with store.factory() as db:
        job = await db.get(models.Job, job_id)
    assert job.status == models.JobStatus.PARTIAL and job.completed_at is not None
    assert job.result["missing_resource_ids"] == [str(gone)]
    assert str(gone) in job.error_message and "no longer exist" in job.error_message


@pytest.mark.parametrize("second_state, same_job, refused, expected", [
    ("IN_PROGRESS", True, False, None),
    ("FAILED", False, False, "PARTIAL"),
    ("PARTIAL", False, False, "PARTIAL"),
    ("SKIPPED", False, False, "PARTIAL"),
    ("IN_PROGRESS", False, False, "PARTIAL"),
    ("COMPLETED", False, True, "PARTIAL"),
    ("COMPLETED", False, False, "COMPLETED"),
])
async def test_duplicate_terminal_rows_do_not_mask_a_busy_or_unprotected_sibling(
        store, monkeypatch, bw, second_state, same_job, refused, expected):
    scope, _ = await prepare(store, monkeypatch, bw)
    second = uuid4()
    other = await store.new_scope()
    async with store.factory.begin() as db:
        head = await db.get(models.Snapshot, scope.snapshot_id)
        head.status, head.completed_at = models.SnapshotStatus.COMPLETED, datetime.utcnow()
        job = await db.get(models.Job, head.job_id)
        job.batch_resource_ids = [store.resource, second]
        db.add(models.Resource(id=second, tenant_id=store.tenant, type=models.ResourceType.USER_CHATS,
                               external_id="sibling", display_name="Second", extra_data={}))
        await db.flush()
        await _add_snapshot(db, store, job.id, models.SnapshotStatus.COMPLETED)
        sibling = await db.get(models.Snapshot, other.snapshot_id)
        sibling.resource_id = second
        if same_job:
            sibling.job_id = job.id
        sibling.status = models.SnapshotStatus(second_state)
        if second_state == "COMPLETED":
            sibling.completed_at = datetime.utcnow()
        sibling.extra_data = {"provider_refused": {"chat_refused": {"count": 1}}} if refused else {}
        job_id = job.id
    worker = _worker(bw)
    worker._stamp_unsettled_bulk_job_resources_failed = AsyncMock(return_value=0)
    async with store.factory() as db:
        assert await worker._finalize_bulk_parent_if_complete(db, job_id) == expected
    async with store.factory() as db:
        job = await db.get(models.Job, job_id)
        if expected is None:
            assert job.status == models.JobStatus.RUNNING and job.completed_at is None
            assert "snapshots_missing" not in job.result
        elif expected == "PARTIAL":
            assert job.result["missing_resource_ids"] == [str(second)]
            assert job.completed_at is not None


def _scheduler_sql(anchor):
    """Run the scheduler's actual statement without starting its recurring jobs."""
    import ast
    from shared import batch_rollup, copy_workflow
    from sqlalchemy import text

    path = pathlib.Path(__file__).parents[2] / "services/backup-scheduler/main.py"
    tree = ast.parse(path.read_text())
    statement, = [n for n in ast.walk(tree) if isinstance(n, ast.JoinedStr)
                  and any(isinstance(v, ast.Constant) and anchor in v.value for v in n.values)]
    fragments = {
        "BULK_COVERED_COUNT_SQL": batch_rollup.BULK_COVERED_COUNT_SQL,
        "BULK_HAS_GAPS_SQL": batch_rollup.BULK_HAS_GAPS_SQL,
        "BULK_STILL_BUSY_SQL": batch_rollup.BULK_STILL_BUSY_SQL,
        "pending_copy_sql(job_expr='j.id')": copy_workflow.pending_copy_sql(job_expr="j.id"),
        "job_partial_sql('j.id')": batch_rollup.job_partial_sql('j.id'),
    }
    return text("".join(v.value if isinstance(v, ast.Constant) else fragments[ast.unparse(v.value)]
                        for v in statement.values))


@pytest.mark.parametrize("anchor", ["WITH bulk_jobs AS", "WITH terminal_per_job AS"])
async def test_scheduler_waits_for_shards_then_exposes_a_masked_gap(store, bw, monkeypatch, anchor):
    from datetime import timedelta
    from sqlalchemy import update
    statement = _scheduler_sql(anchor)
    scope, _ = await prepare(store, monkeypatch, bw)
    second = uuid4()
    async with store.factory.begin() as db:
        head = await db.get(models.Snapshot, scope.snapshot_id)
        head.status, head.completed_at = models.SnapshotStatus.COMPLETED, datetime.utcnow()
        job = await db.get(models.Job, head.job_id)
        job_id = job.id
        job.resource_id, job.batch_resource_ids = None, [store.resource, second]
        job.updated_at = datetime.utcnow() - timedelta(hours=2)
        db.add(models.Resource(id=second, tenant_id=store.tenant, type=models.ResourceType.USER_CHATS,
                               external_id="no-evidence", display_name="Missing", extra_data={}))
        for _ in range(2):
            await _add_snapshot(db, store, job_id, models.SnapshotStatus.COMPLETED)
        db.add(models.SnapshotPartition(job_id=job_id, snapshot_id=head.id, resource_id=store.resource,
                                        tenant_id=store.tenant, partition_index=0, status="QUEUED"))
    async with store.factory.begin() as db:
        assert (await db.execute(statement)).all() == []
        await db.execute(update(models.SnapshotPartition).where(
            models.SnapshotPartition.job_id == job_id).values(status="COMPLETED"))
        assert (await db.execute(statement)).scalars().all() == [job_id]
        assert (await db.execute(statement)).all() == []
    async with store.factory() as db:
        job = await db.get(models.Job, job_id)
        assert job.status == models.JobStatus.PARTIAL
        if anchor == "WITH terminal_per_job AS":
            assert job.result["completed"] == 1
            assert job.result["failed"] == 1


@pytest.mark.parametrize("keep_success", [False, True])
async def test_retention_cannot_turn_a_partial_job_into_clean_success(store, monkeypatch, keep_success):
    from sqlalchemy import delete, select
    from shared import batch_rollup
    monkeypatch.setattr(batch_rollup, "WARN_FROM_JOBS", True)   # decision D2, the dev-ak side

    await _partial_batch(store)
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    async with store.factory.begin() as db:
        job = await db.scalar(select(models.Job).where(models.Job.status == models.JobStatus.PARTIAL))
        await db.execute(delete(models.Snapshot).where(models.Snapshot.job_id == job.id))
        if keep_success:
            await _add_snapshot(db, store, job.id, models.SnapshotStatus.COMPLETED)
    async with store.factory() as db:
        rows = await _as._batch_backup_activity_rows(
            db, tenant_id=str(store.tenant), start_date=None, end_date=None, limit=50, status="Partial")
    assert len(rows) == 1
    assert rows[0]["warnings"]["partial"] == 1


@pytest.mark.parametrize("first", ["FAILED", "PARTIAL"])
@pytest.mark.parametrize("then,counted", [
    ("good", 0), ("good_in_a_second_job_of_the_run", 0),
    ("good_before", 1), ("good_in_another_run", 1), ("good_for_another_resource", 1), ("skipped_concurrent", 1), ("PARTIAL", 2), (None, 1)])
async def test_an_attempt_the_same_run_made_good_is_not_counted(store, monkeypatch, first, then, counted):
    """The badge of a run reads these counts: an incomplete attempt whose resource the same run backed up later is no
    incomplete backup. What only another run, another resource or a placeholder has does not make it good."""
    from datetime import timedelta
    from sqlalchemy import select
    batch_id = await _partial_batch(store)
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    now = datetime.utcnow()
    async with store.factory.begin() as db:
        head = await db.scalar(select(models.Snapshot).where(models.Snapshot.status == models.SnapshotStatus.PARTIAL))
        job = await db.get(models.Job, head.job_id)
        head.status, head.created_at = models.SnapshotStatus[first], now - timedelta(minutes=9)
        head.extra_data = {"failure_reason": "first attempt broke", "exclusions": {"backup|workload|run_incomplete": 1}}
        job_id, resource_id = job.id, store.resource
        if then in ("good_in_a_second_job_of_the_run", "good_in_another_run"):
            job_id = uuid4()
            db.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=store.tenant, status=models.JobStatus.COMPLETED,
                              completed_at=now, batch_resource_ids=[store.resource],
                              spec={"batch_id": batch_id if then == "good_in_a_second_job_of_the_run" else str(uuid4())}))
        if then == "good_for_another_resource":
            resource_id = await db.scalar(select(models.Resource.id).where(models.Resource.type == models.ResourceType.ENTRA_USER))
        await db.flush()
        if then:
            db.add(models.Snapshot(
                id=uuid4(), resource_id=resource_id, job_id=job_id, backend_id=store.backend, completed_at=now,
                status=models.SnapshotStatus.PARTIAL if then == "PARTIAL" else models.SnapshotStatus.COMPLETED,
                created_at=now - timedelta(minutes=30 if then == "good_before" else 3),
                extra_data={"skipped_concurrent": True} if then == "skipped_concurrent" else {}))
    async with store.factory() as db:
        rows = await _as._batch_backup_activity_rows(
            db, tenant_id=str(store.tenant), start_date=None, end_date=None, limit=50, status=None)
    [row] = [r for r in rows if r["id"] == batch_id]
    warnings = row["warnings"] or {}
    assert row["counts"]["partial"] + row["counts"]["failed"] == counted
    if row["status"] != "Failed":   # nothing else in the run: the label says it, without warnings
        assert row["status"] == "Done" and warnings.get("partial", 0) + warnings.get("failed", 0) == counted
    assert ("first attempt broke" in row["details"]) == bool(counted)
    assert ("exclusionSummary" in row) == bool(counted)   # nor does the row say that something is missing
    assert row["counts"]["total"] == row["counts"]["done"] + counted + (then == "skipped_concurrent")
    assert row["progress_pct"] == 100
