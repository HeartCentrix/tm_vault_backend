"""An orphaned run is never swept into a restore point it did not reach, and no carry picks an incomplete one.

services/backup-scheduler/main.py ``_sweep_stale_snapshots`` set COMPLETED whenever a dead run had
persisted any row. With provider work off, a worker killed mid-drain left a delta-only chat or mail
snapshot with no copy workflow; the sweep promoted it, and carry-forward, overlay and reuse then
built every later restore point on it, without the history before the crash. The sweep also
ignored copy_required_failed / degraded_reason, so a run whose required copy failed read COMPLETED.
"""
from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import importlib.util
from pathlib import Path
import sys
from uuid import uuid4

import pytest
from sqlalchemy import select, text

from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from shared import copy_workflow, models

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
T0 = datetime.utcnow() - timedelta(days=3)
COPY_FAILED = {"copy_required_failed": True, "degraded_reason": "required database copy did not complete"}


def sweep_sql():
    """The sweep's statement exactly as the scheduler runs it (importing that module starts its runtime)."""
    source = (ROOT / "services/backup-scheduler/main.py").read_text()
    start = source.index("WITH counts AS (", source.index("async def _sweep_stale_snapshots"))
    end = source.index("RETURNING s.id, s.status::text", start)
    return eval('f"""' + source[start:end] + 'RETURNING s.id, s.status::text"""',
                {"pending_copy_sql": copy_workflow.pending_copy_sql})


async def sweep(store):
    async with store.factory.begin() as session:
        return dict((await session.execute(text(sweep_sql()))).all())


async def snapshot(store, hour, status=models.SnapshotStatus.IN_PROGRESS, rows=(), extra=None):
    """A run started ``hour`` hours after T0 whose rows all landed then (long past the sweep horizon)."""
    job_id, sid, at = uuid4(), uuid4(), T0 + timedelta(hours=hour)
    async with store.factory.begin() as session:
        session.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=store.tenant,
                               resource_id=store.resource, status=models.JobStatus.RUNNING))
        await session.flush()
        session.add(models.Snapshot(id=sid, resource_id=store.resource, job_id=job_id, backend_id=store.backend,
                                    status=status, created_at=at, started_at=at, extra_data=extra or {}))
        await session.flush()
        for external_id in rows:
            session.add(models.SnapshotItem(snapshot_id=sid, tenant_id=store.tenant, item_type="TEAMS_CHAT_MESSAGE",
                                            external_id=external_id, name=external_id, backend_id=store.backend,
                                            created_at=at))
    return sid


async def chat_carry_source(store, target):
    from shared.copy_executor import _selection
    ctes, _ = _selection("CHAT_CARRY", {})
    async with store.factory() as session:
        return await session.scalar(text(ctes + " SELECT id FROM source_choice"), {
            "rid": store.resource, "tsid": target, "workflow_id": uuid4(), "kind": "CHAT_CARRY", "task_id": uuid4()})


@pytest.fixture
def copy_protocol(store, monkeypatch):
    monkeypatch.setenv("COPY_WORK_ENABLED", "true")   # production default
    monkeypatch.setattr(copy_workflow, "_COPY_GUARDS_ACTIVE", False)
    monkeypatch.setattr(copy_workflow, "async_session_factory", store.factory)


async def die_with_required_copy(store, sid, *, sealed):
    """The run defers a required copy, optionally hands its capture off (seal), then its owner dies and
    the copy runtime abandons the workflow (copy_runtime -> cancel_copy_work FAILED)."""
    with copy_workflow.copy_collection(sid):
        await copy_workflow.defer_current_copy("CHAT_CARRY", {"target_snapshot_id": str(sid)})
        if sealed:
            await copy_workflow.seal_current_copy({"resume_kind": "single", "result": {}})
    async with store.factory.begin() as session:
        await copy_workflow.cancel_copy_work(session, snapshot_id=sid, terminal_state="FAILED")


async def test_a_run_that_died_mid_drain_is_failed_and_never_carried_from(store):
    good = await snapshot(store, 0, models.SnapshotStatus.COMPLETED, rows=["m1", "m2", "m3"])
    crashed = await snapshot(store, 1, rows=["m4"])
    assert await sweep(store) == {crashed: "FAILED"}
    assert await chat_carry_source(store, await snapshot(store, 2)) == good


@pytest.mark.parametrize("sealed,reclaimed,expected", [
    (False, False, "FAILED"),   # died while still capturing: it never reached its handoff
    (True, False, "PARTIAL"),   # capture handed off; the required copy then failed
    (True, True, "FAILED"),     # a later attempt re-claimed the row and died before its own handoff
])
async def test_a_failed_required_copy_is_partial_only_when_the_current_attempt_sealed(
        store, copy_protocol, sealed, reclaimed, expected):
    good = await snapshot(store, 0, models.SnapshotStatus.COMPLETED, rows=["m1"])
    crashed = await snapshot(store, 1, rows=["m2"])
    await die_with_required_copy(store, crashed, sealed=sealed)
    if reclaimed:
        async with store.factory.begin() as session:
            await session.execute(text("UPDATE snapshots SET lease_token = lease_token + 1 WHERE id = :s"),
                                  {"s": crashed})
    assert await sweep(store) == {crashed: expected}
    assert await chat_carry_source(store, await snapshot(store, 2)) == good


@pytest.mark.parametrize("shards,extra,expected", [
    (["COMPLETED"], {}, "COMPLETED"),
    (["COMPLETED"], {"degraded_reason": "shard lost files"}, "PARTIAL"),
    (["COMPLETED"], {"copy_required_failed": True}, "PARTIAL"),
    (["COMPLETED", "FAILED"], {}, "PARTIAL"),
    (["FAILED", "FAILED"], {}, "FAILED"),
])
async def test_a_partitioned_run_whose_shards_all_settled_is_derived_like_the_reconciler(
        store, shards, extra, expected):
    sid = await snapshot(store, 1, rows=["m1"], extra=extra)
    async with store.factory.begin() as session:
        job_id = (await session.get(models.Snapshot, sid)).job_id
        for index, status in enumerate(shards):
            session.add(models.SnapshotPartition(snapshot_id=sid, tenant_id=store.tenant, resource_id=store.resource,
                job_id=job_id, drive_id="", file_ids=[], partition_index=index, total_files=0, total_bytes_est=0,
                partition_type="CHATS", status=status, lease_token=1))
    assert await sweep(store) == {sid: expected}


@pytest.fixture(scope="module")
def bw():
    spec = importlib.util.spec_from_file_location("bw_stale_sweep_priors", ROOT / "workers/backup-worker/main.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


async def test_file_versions_are_never_carried_from_a_prior_whose_required_copy_failed(store, monkeypatch, bw):
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    good = await snapshot(store, 0, models.SnapshotStatus.COMPLETED, rows=["m1"])
    await snapshot(store, 1, models.SnapshotStatus.PARTIAL, rows=["m2"], extra=COPY_FAILED)
    current = await snapshot(store, 2)
    prior, _, _ = await bw._fetch_prior_file_etag_map(
        resource_id=str(store.resource), current_snapshot_id=str(current), file_ids=["file-1"])
    assert prior == str(good)


@pytest.mark.parametrize("flag", ["copy_required_failed", "chat_carry_forward_failed"])
async def test_the_inline_chat_carry_never_copies_from_an_incomplete_prior(store, monkeypatch, bw, flag):
    @asynccontextmanager
    async def slot(*_args, **_kwargs):
        async with store.factory() as session:
            yield session

    monkeypatch.setattr(bw, "carry_forward_slot_session", slot)
    await snapshot(store, 0, models.SnapshotStatus.COMPLETED, rows=["m1", "m2"])
    await snapshot(store, 1, models.SnapshotStatus.PARTIAL, rows=["m3"], extra={flag: True})
    target = await snapshot(store, 2)
    # No copy collection is open (COPY_WORK_ENABLED=false): the carry runs inline.
    await bw._carry_forward_prior_chat_snapshot_items(
        tenant_id=str(store.tenant), resource_id=str(store.resource), target_snapshot_id=str(target))
    async with store.factory() as session:
        carried = set((await session.scalars(select(models.SnapshotItem.external_id)
                                             .where(models.SnapshotItem.snapshot_id == target))).all())
    assert carried == {"m1", "m2"}


async def test_a_run_whose_provider_budget_ran_out_mid_drain_is_never_carried_from(store):
    """Defaults (provider work on): the sweep never sees this run. fail_exhausted_work keeps its rows
    as PARTIAL, but with no copy workflow yet (the legacy chat writer defers CHAT_CARRY only after the
    drain) nothing marked it incomplete, so the G check and every carry built on its delta."""
    from shared import provider_work as work
    good = await snapshot(store, 0, models.SnapshotStatus.COMPLETED, rows=["m1", "m2"])
    exhausted = await snapshot(store, 1, rows=["m3"])
    async with store.factory.begin() as session:
        await work.ensure_work(session, snapshot_id=exhausted, snapshot_token=0, job_token=0)
    async with store.factory.begin() as session:
        owner = await work.claim_due_work(session, owner_id=uuid4())
    with work.work_scope(owner):
        async with store.factory.begin() as session:
            await work.fail_exhausted_work(session, owner)
    async with store.factory() as session:
        assert (await session.get(models.Snapshot, exhausted)).status == models.SnapshotStatus.PARTIAL
    assert await chat_carry_source(store, await snapshot(store, 2)) == good


def stale_sweep_repair():
    [path] = (ROOT / "alembic" / "versions").glob("*_stale_sweep_unsealed_priors.py")
    spec = importlib.util.spec_from_file_location("migration_stale_sweep_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


async def test_rows_the_old_sweep_promoted_are_never_carried_from_after_the_upgrade(store):
    """The old sweep's COMPLETED non-partitioned rows are delta-only; new sweeps never write one,
    but the existing ones stay carry / G / reuse sources until they are flagged. A partitioned row
    the old sweep derived from finished shards is a real restore point and is left alone."""
    swept = {"stale_sweep": True, "reason": "handler orphaned by worker restart"}
    await snapshot(store, 0, models.SnapshotStatus.COMPLETED, rows=["m1", "m2"])
    sharded = await snapshot(store, 1, models.SnapshotStatus.COMPLETED, rows=["m1", "m2", "m3"], extra=swept)
    async with store.factory.begin() as session:
        session.add(models.SnapshotPartition(snapshot_id=sharded, tenant_id=store.tenant, resource_id=store.resource,
            job_id=(await session.get(models.Snapshot, sharded)).job_id, drive_id="", file_ids=[], partition_index=0,
            total_files=0, total_bytes_est=0, partition_type="CHATS", status="COMPLETED", lease_token=1))
    promoted = await snapshot(store, 2, models.SnapshotStatus.COMPLETED, rows=["m4"], extra=swept)
    migration = stale_sweep_repair()
    async with store.factory.begin() as session:
        await session.execute(text(migration.UPGRADE_SQL))
    assert await chat_carry_source(store, await snapshot(store, 3)) == sharded
    async with store.factory() as session:
        row = await session.get(models.Snapshot, promoted)
        assert row.status == models.SnapshotStatus.COMPLETED and row.extra_data["copy_required_failed"] is True
    async with store.factory.begin() as session:
        await session.execute(text(migration.DOWNGRADE_SQL))
    assert await chat_carry_source(store, await snapshot(store, 4)) == promoted
