"""Provider work off: a shard runs while a sibling shard's copy work is pending,
and a shard whose attempt is refused is handed back unless its lease really moved."""
from __future__ import annotations

import asyncio
import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import select, text

import test_chat_catalogue_postgres as _catalogue
from test_chat_presentation import drain_labels
from shared import copy_workflow, lease as lease_mod, models
from shared.chat_catalogue import ChatCatalogueWorkLeaseMoved

store = _catalogue.store

pytestmark = pytest.mark.integration
LABELS = [{"chat_id": "chat-a", "folder_path": "chats/Frozen", "quality": 3, "provenance": "current_topic"}]


@pytest.fixture(scope="module")
def bw():
    path = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
    spec = importlib.util.spec_from_file_location("bw_partition_sibling_copy", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


async def prepare(store, monkeypatch, bw, ptype):
    monkeypatch.setenv("COPY_WORK_ENABLED", "true")
    monkeypatch.setenv("CHAT_PRESENTATION_ENABLED", "true")
    monkeypatch.setenv("PROVIDER_WORK_ENABLED", "false")
    monkeypatch.setattr(copy_workflow, "_COPY_GUARDS_ACTIVE", False)
    monkeypatch.setattr(copy_workflow, "async_session_factory", store.factory)
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    monkeypatch.setattr(bw, "_raise_if_job_cancelled", AsyncMock())
    lease_mod._reset_registry()
    scope = await store.new_scope()
    first, second = uuid4(), uuid4()
    chats = ptype == "CHATS"
    async with store.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, scope.snapshot_id)
        snapshot.extra_data = {"partitioned": True}
        resource = await db.get(models.Resource, store.resource)
        resource.extra_data = {}  # no user_id: the shard captures nothing
        resource.type = models.ResourceType.USER_CHATS if chats else models.ResourceType.USER_MAIL
        for index, (pid, status, unit) in enumerate(((first, "IN_PROGRESS", "chat-a"), (second, "QUEUED", "chat-b"))):
            db.add(models.SnapshotPartition(id=pid, snapshot_id=snapshot.id, tenant_id=store.tenant,
                resource_id=store.resource, job_id=snapshot.job_id, drive_id="", file_ids=[],
                partition_index=index, total_files=1, total_bytes_est=0, partition_type=ptype,
                status=status, lease_token=1,
                payload={"chat_ids": [unit]} if chats else {"folder_ids": [unit], "resource_type": "USER_MAIL"}))
    return scope, first, second


def worker(bw):
    w = bw.BackupWorker.__new__(bw.BackupWorker)
    w.worker_id = "sibling-copy"
    w._heartbeat = SimpleNamespace(worker_uuid=uuid4())
    w._tenant_backup_semaphores, w._tenant_sem_lock = {}, asyncio.Lock()
    w.flush_version_rows = AsyncMock(return_value=0)
    w._stamp_resource_from_snapshot_row = AsyncMock()
    w._check_snapshot_anomaly = AsyncMock()
    w.audit_logger = SimpleNamespace(log=AsyncMock())
    w._emit_partition_audit = AsyncMock()
    w.get_graph_client = AsyncMock(return_value=object())
    w.get_sla_policy = AsyncMock(return_value=None)
    w.update_resource_backup_info = AsyncMock()
    w._maybe_backup_chat_catalogue = AsyncMock(return_value=None)
    w._carry_forward_partitioned_user_mail = AsyncMock(return_value=0)
    return w


async def give_sibling_copy_work(store, scope, sibling, ptype, state):
    """The sibling defers copy work mid-drain (TM: CHAT_LABELS) and may already have sealed it."""
    if ptype == "CHATS":
        with copy_workflow.copy_collection(scope.snapshot_id, sibling, expected_partition_token=1):
            await copy_workflow.defer_current_copy("CHAT_LABELS", {"labels": LABELS}, lane="micro")
            if state == "WAITING":
                await copy_workflow.seal_current_copy({"resume_kind": "partition", "partition_id": str(sibling)})
        return
    async with store.factory.begin() as db:
        snapshot = await db.get(models.Snapshot, scope.snapshot_id)
        db.add(models.CopyWorkflow(id=uuid4(), leaf_key=f"partition:{sibling}", tenant_id=store.tenant,
            resource_id=store.resource, job_id=snapshot.job_id, target_snapshot_id=snapshot.id,
            partition_id=sibling, state=state, generation=0, parent_lease_token=1,
            snapshot_lease_token=snapshot.lease_token or 0, job_lease_token=0, continuation={}))


async def run_shard(w, ptype, pid):
    handler = w._process_chats_partition_message if ptype == "CHATS" else w._process_mail_partition_message
    return await handler({"partitionId": str(pid)})


async def partition(store, pid):
    async with store.factory() as db:
        return await db.get(models.SnapshotPartition, pid)


@pytest.mark.parametrize("sibling_state", ["DRAINING", "WAITING"])
@pytest.mark.parametrize("ptype", ["CHATS", "MAIL_FOLDERS"])
async def test_later_shard_runs_and_settles_while_sibling_copy_is_pending(
        store, monkeypatch, bw, ptype, sibling_state, capsys):
    scope, first, second = await prepare(store, monkeypatch, bw, ptype)
    await give_sibling_copy_work(store, scope, first, ptype, sibling_state)
    sibling_before = await partition(store, first)
    w = worker(bw)

    await run_shard(w, ptype, second)

    assert "[LEASE] stolen" not in capsys.readouterr().out
    async with store.factory() as db:
        own = list((await db.scalars(select(models.CopyWorkflow).where(
            models.CopyWorkflow.partition_id == second))).all())
        tasks = list((await db.scalars(select(models.CopyWorkTask).where(
            models.CopyWorkTask.workflow_id.in_([f.id for f in own])))).all()) if own else []
    for task in tasks:  # the copy lane drains whatever the shard handed off
        await drain_labels(store, task, terminal=False)
    for flow in own:
        assert await w.resume_copy_workflow(flow.id)
    row = await partition(store, second)
    assert row.status == "COMPLETED"
    assert str(second) not in lease_mod.registered_ids("snapshot_partitions")
    sibling = await partition(store, first)  # the sibling's copy leaf is left alone
    assert (sibling.status, sibling.lease_token) == (sibling_before.status, sibling_before.lease_token)


async def test_duplicate_delivery_of_shard_with_pending_copy_is_still_rejected(store, monkeypatch, bw):
    scope, first, _ = await prepare(store, monkeypatch, bw, "CHATS")
    await give_sibling_copy_work(store, scope, first, "CHATS", "WAITING")
    async with store.factory() as db:
        before = await db.get(models.SnapshotPartition, first)
        resource = await db.get(models.Resource, store.resource)
        job_id = (await db.get(models.Snapshot, scope.snapshot_id)).job_id
    w = worker(bw)
    w.create_snapshot = AsyncMock(side_effect=AssertionError("duplicate must not reach the snapshot"))

    assert await run_shard(w, "CHATS", first) is None

    after = await partition(store, first)
    assert (after.status, after.lease_token, after.lease_owner_id) == (before.status, before.lease_token, before.lease_owner_id)
    # The create_snapshot re-entry guard itself still refuses that shard's own pending copy.
    with pytest.raises(ChatCatalogueWorkLeaseMoved):
        await bw.BackupWorker.create_snapshot(w, resource, {"partitionId": str(first)}, job_id)


@pytest.mark.parametrize("moved", [False, True])
async def test_refused_shard_is_requeued_unless_its_lease_moved(store, monkeypatch, bw, moved, capsys):
    scope, _, second = await prepare(store, monkeypatch, bw, "CHATS")
    w = worker(bw)
    other = uuid4()

    async def refused(*args, **kwargs):
        if moved:  # reconciler requeued the shard and another worker claimed it
            async with store.factory.begin() as db:
                await db.execute(text("UPDATE snapshot_partitions SET lease_token = lease_token + 1, "
                                      "lease_owner_id = :o WHERE id = :p"), {"o": str(other), "p": str(second)})
        raise ChatCatalogueWorkLeaseMoved("ownership check refused this attempt")
    w.create_snapshot = refused

    if moved:
        assert await run_shard(w, "CHATS", second) is None  # ack: the new owner runs it
    else:
        with pytest.raises(ChatCatalogueWorkLeaseMoved):  # redelivered, then re-claimed
            await run_shard(w, "CHATS", second)

    row = await partition(store, second)
    assert str(second) not in lease_mod.registered_ids("snapshot_partitions")
    if moved:
        assert "[LEASE] stolen" in capsys.readouterr().out
        assert (row.status, row.lease_owner_id, row.lease_token) == ("IN_PROGRESS", other, 3)
        assert not [c for c in w._emit_partition_audit.await_args_list if c.args[0] == "PARTITION_FAILED"]
    else:
        assert (row.status, row.lease_owner_id, row.retry_count) == ("QUEUED", None, 1)
        assert await w._claim_partition(second, w.worker_id) is not None


async def test_a_refused_shard_under_provider_work_is_retried_not_failed(store, monkeypatch, bw):
    """Under provider work the refusal returned with the shard still running; L7 then failed the shard."""
    from shared import provider_work as work
    from shared.provider_runtime import ProviderWorkRunner
    scope, _, second = await prepare(store, monkeypatch, bw, "CHATS")
    async with store.factory.begin() as db:
        receipt = await work.ensure_work(db, snapshot_id=scope.snapshot_id, snapshot_token=0, job_token=0,
                                         partition_id=second, partition_token=1)
    w = worker(bw)

    async def refused(*args, **kwargs):
        raise ChatCatalogueWorkLeaseMoved("ownership check refused this attempt")
    w.create_snapshot = refused

    async def resume(claim):
        return await run_shard(w, "CHATS", second)

    assert (await ProviderWorkRunner(store.factory, resume, AsyncMock()).run_once())["provider_waiting"]
    row = await partition(store, second)
    async with store.factory() as db:
        provider_row = await db.get(models.ProviderWork, receipt.work_id)
    assert row.status == "IN_PROGRESS", "a refused attempt is not a failed shard"
    assert provider_row.state == "WAITING" and provider_row.last_reason == "ownership_moved"
    assert provider_row.continuation["no_progress_turns"] == 1
