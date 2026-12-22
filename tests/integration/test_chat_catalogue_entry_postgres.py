"""Resource-level cutover fencing against real disposable PostgreSQL."""
from __future__ import annotations

import asyncio
import importlib
import importlib.util
from contextlib import asynccontextmanager
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
from types import SimpleNamespace
from pathlib import Path
import sys
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import select, update

from test_chat_catalogue_postgres import store, message
from shared import models

pytestmark = pytest.mark.integration


def api():
    return importlib.import_module("shared.chat_catalogue_entry")


async def legacy_scope(store):
    scope = await store.new_scope()
    async with store.factory.begin() as session:
        await session.execute(update(models.Resource).where(models.Resource.id == scope.resource_id)
            .values(extra_data={"user_id": scope.principal_id}))
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == scope.snapshot_id).values(extra_data={}))
    return scope


async def prepare(store, scope, enabled):
    async with store.factory.begin() as session:
        return await api().adopt_chat_catalogue(session, resource_id=scope.resource_id,
            snapshot_id=scope.snapshot_id, writer_enabled=enabled)


async def test_disabled_legacy_path_is_not_marked_or_converted(store):
    scope = await legacy_scope(store)
    assert await prepare(store, scope, False) is False
    async with store.factory.begin() as session:
        assert (await session.get(models.Resource, scope.resource_id)).extra_data == {"user_id": scope.principal_id}
        assert (await session.get(models.Snapshot, scope.snapshot_id)).extra_data.get("chat_inventory_format") is None


async def test_legacy_entry_reservation_prevents_same_snapshot_flag_toggle_race(store):
    scope = await legacy_scope(store)
    assert await prepare(store, scope, False) is False
    with pytest.raises(api().ChatCatalogueAdoptionError, match="legacy"):
        await prepare(store, scope, True)
    async with store.factory.begin() as session:
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        assert snapshot.extra_data["chat_legacy_writer_entered"] is True
        assert snapshot.extra_data.get("chat_inventory_format") is None
        snapshot.status = models.SnapshotStatus.COMPLETED
    later = await store.new_scope()
    async with store.factory.begin() as session:
        snapshot = await session.get(models.Snapshot, later.snapshot_id)
        snapshot.extra_data = {}
    assert await prepare(store, later, True) is True


async def test_adoption_marks_resource_and_snapshot_before_capture(store):
    scope = await legacy_scope(store)
    assert await prepare(store, scope, True) is True
    async with store.factory.begin() as session:
        assert (await session.get(models.Resource, scope.resource_id)).extra_data["chat_inventory_format"] == 1
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        assert snapshot.extra_data["chat_inventory_format"] == 1
        assert snapshot.type == models.SnapshotType.FULL
    with pytest.raises(api().ChatCatalogueSuspended):
        await prepare(store, scope, False)


async def test_failed_first_catalogue_attempt_does_not_create_incremental_baseline(store):
    first = await legacy_scope(store)
    assert await prepare(store, first, True)
    async with store.factory.begin() as session:
        (await session.get(models.Snapshot, first.snapshot_id)).status = models.SnapshotStatus.FAILED
    second = await store.new_scope()
    assert await prepare(store, second, True)
    async with store.factory() as session:
        assert (await session.get(models.Snapshot, second.snapshot_id)).type == models.SnapshotType.FULL


@pytest.mark.parametrize("evidence", ["entered", "items", "partitions"])
async def test_other_legacy_run_blocks_cutover_until_terminal(store, evidence):
    scope = await legacy_scope(store)
    other = await store.new_scope()
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == other.snapshot_id).values(
            extra_data={"chat_legacy_writer_entered": True} if evidence == "entered" else {}))
        if evidence == "items":
            session.add(models.SnapshotItem(snapshot_id=other.snapshot_id, tenant_id=other.tenant_id,
                backend_id=other.backend_id, external_id="legacy", item_type="TEAMS_CHAT_MESSAGE", name="legacy"))
        elif evidence == "partitions":
            session.add(models.SnapshotPartition(snapshot_id=other.snapshot_id, tenant_id=other.tenant_id,
                resource_id=other.resource_id, job_id=await session.scalar(select(models.Snapshot.job_id)
                    .where(models.Snapshot.id == other.snapshot_id)), partition_type="CHATS", partition_index=0,
                status="QUEUED", payload={"chat_ids": [other.chat_id]}))
    with pytest.raises(api().ChatCatalogueAdoptionError, match="legacy"):
        await prepare(store, scope, True)
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == other.snapshot_id)
            .values(status=models.SnapshotStatus.FAILED))
    assert await prepare(store, scope, True)


async def test_concurrent_new_run_not_yet_adopted_does_not_fail_the_other(store):
    """Rehearsal 065664a: a scheduled and a manual chat run of one user were created 40 ms apart. The second
    to adopt saw the first still IN_PROGRESS with empty extra_data (not adopted yet, nothing written) and
    FAILED as if it were a legacy run. A run with no legacy evidence is not legacy: both adopt."""
    scope = await legacy_scope(store)
    other = await store.new_scope()
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == other.snapshot_id).values(extra_data={}))
    assert await prepare(store, scope, True)
    assert await prepare(store, other, True)


@pytest.mark.parametrize("kind", ["items", "partitions"])
async def test_existing_current_legacy_work_cannot_be_relabelled(store, kind):
    scope = await legacy_scope(store)
    async with store.factory.begin() as session:
        if kind == "items":
            session.add(models.SnapshotItem(snapshot_id=scope.snapshot_id, tenant_id=scope.tenant_id,
                backend_id=scope.backend_id, external_id="legacy", item_type="TEAMS_CHAT_MESSAGE", name="legacy"))
        else:
            session.add(models.SnapshotPartition(snapshot_id=scope.snapshot_id, tenant_id=scope.tenant_id,
                resource_id=scope.resource_id, job_id=await session.scalar(select(models.Snapshot.job_id)
                    .where(models.Snapshot.id == scope.snapshot_id)), partition_type="CHATS", partition_index=0,
                status="QUEUED", payload={"chat_ids": [scope.chat_id]}))
    with pytest.raises(api().ChatCatalogueAdoptionError, match="legacy"):
        await prepare(store, scope, True)
    async with store.factory.begin() as session:
        assert (await session.get(models.Resource, scope.resource_id)).extra_data.get("chat_inventory_format") is None


async def test_disabled_waiter_observes_committed_adoption_and_cannot_enter_legacy(store):
    scope = await legacy_scope(store)
    first = store.factory()
    await first.begin()
    try:
        assert await api().adopt_chat_catalogue(first, resource_id=scope.resource_id,
            snapshot_id=scope.snapshot_id, writer_enabled=True)
        started = asyncio.Event()
        async def disabled():
            async with store.factory.begin() as session:
                started.set()
                return await api().adopt_chat_catalogue(session, resource_id=scope.resource_id,
                    snapshot_id=scope.snapshot_id, writer_enabled=False)
        task = asyncio.create_task(disabled())
        await started.wait()
        await asyncio.sleep(0.05)
        assert not task.done()
        await first.commit()
        with pytest.raises(api().ChatCatalogueSuspended):
            await task
    finally:
        await first.close()


async def test_terminal_new_snapshot_resume_does_not_require_writer_flag(store):
    scope, _, _ = await store.capture([message()])
    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == scope.snapshot_id)
            .values(status=models.SnapshotStatus.PARTIAL))
    assert await prepare(store, scope, False)


@pytest.fixture
def source_adapter(store, monkeypatch):
    from shared import chat_capture_graph
    class Source(chat_capture_graph.StrictChatGraphSource):
        def __init__(self):
            self.principal_id = "principal-alpha"
            self.permission_scope_hash = "a" * 64
            self.chats = [{"id": "chat-alpha", "topic": "Frozen name"}]
            self.messages = {"chat-alpha": [{"id": "message-alpha", "body": {"content": "body"}, "attachments": []}]}
            self.list_calls, self.message_calls, self.hosted_calls = 0, [], []
        async def iter_chats(self):
            self.list_calls += 1
            for chat in self.chats:
                yield deepcopy(chat)
        async def iter_message_pages(self, chat_id):
            self.message_calls.append(chat_id)
            yield deepcopy(self.messages.get(chat_id, []))
        async def iter_hosted_contents(self, chat_id, message_id):
            self.hosted_calls.append((chat_id, message_id))
            if False:
                yield {}
        topup_calls = ()
        async def messages_modified_after(self, chat_id, after, *, max_pages):
            # Graph: /chats/{id}/messages ordered lastModifiedDateTime desc, stopping at ``after``.
            from shared.chat_catalogue_entry import _graph_time
            self.topup_calls = (*self.topup_calls, chat_id)
            rows = sorted(self.messages.get(chat_id, []), key=lambda m: m.get("lastModifiedDateTime") or "", reverse=True)
            newer = [deepcopy(m) for m in rows if (_graph_time(m.get("lastModifiedDateTime")) or after) > after]
            return newer if len(newer) <= 50 * max_pages else None
        latest_change = None
        async def latest_message_change(self, chat_id):
            # Default: always changed, so these tests exercise the full capture.
            return self.latest_change or datetime.now(timezone.utc)
    source = Source()
    @asynccontextmanager
    async def pinned(_client, *, principal_id):
        assert principal_id == source.principal_id
        yield source
    monkeypatch.setattr(chat_capture_graph, "pinned_chat_source", pinned)
    class Storage:
        def active_backend_id(self):
            return str(store.backend)
        def get_store_by_id(self, _backend):
            raise AssertionError("unexpected binary storage access")
    async def run(scope, **changes):
        return await api().run_chat_catalogue_resource(resource_id=scope.resource_id,
            snapshot_id=scope.snapshot_id, writer_enabled=True, graph_client=object(),
            session_factory=store.factory, storage=Storage(), **changes)
    return SimpleNamespace(source=source, run=run, storage=Storage())


async def test_resource_capture_uses_full_source_and_records_complete_scope(store, source_adapter):
    scope = await legacy_scope(store)
    result = await source_adapter.run(scope)
    assert result["outcome"] == "complete" and result["item_count"] == 1
    assert source_adapter.source.message_calls == ["chat-alpha", "chat-alpha"]
    assert source_adapter.source.list_calls == 2
    async with store.factory.begin() as session:
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        assert snapshot.status == models.SnapshotStatus.IN_PROGRESS  # worker owns terminal settle
        assert snapshot.extra_data["chat_catalogue_scopes"]["resource"]["complete"]
        assert snapshot.type == models.SnapshotType.FULL


async def test_exclusions_filter_messages_and_children_in_both_observations(store, source_adapter):
    scope = await legacy_scope(store)
    source_adapter.source.messages["chat-alpha"] = [
        {"id": "kept", "body": {"content": "kept <img src=\"https://graph.microsoft.com/v1.0/chats/chat-alpha/messages/kept/hostedContents/aWQ9/$value\">"}},
        {"id": "excluded", "body": {"content": "excluded"}, "attachments": [
            {"id": "never-download", "contentType": "reference", "contentUrl": "https://invalid.example/file"}]}]
    filtered = []
    def excluded(raw):
        filtered.append((raw["id"], raw["_chat_folder_path"]))
        return raw["id"] == "excluded"
    result = await source_adapter.run(scope, exclude_message=excluded,
        scope_filter_hash=hashlib.sha256(b"configured filter").hexdigest())
    assert result["outcome"] == "complete" and result["item_count"] == 1
    assert filtered == [("kept", "chats/Frozen name"), ("excluded", "chats/Frozen name")] * 2
    assert source_adapter.source.hosted_calls == [("chat-alpha", "kept")] * 2
    async with store.factory.begin() as session:
        assert list((await session.scalars(select(models.ChatItemVersion.graph_id))).all()) == ["kept"]


async def test_capture_keeps_only_history_visible_to_the_principal(store, source_adapter):
    """A member invited with limited history sees messages from visibleHistoryStartDateTime on;
    their backup must hold exactly that (Divyansh: 11 of 364, 2026-11-04). Full-history
    members ("0001-01-01") keep everything."""
    scope = await legacy_scope(store)
    source_adapter.source.chats = [{"id": "chat-alpha", "topic": "Frozen name", "chatType": "group", "members": [
        {"userId": "principal-alpha", "displayName": "Me", "visibleHistoryStartDateTime": "2026-09-01T16:07:24.118Z"}]}]
    source_adapter.source.messages["chat-alpha"] = [
        {"id": "before", "createdDateTime": "2026-08-31T10:00:00Z", "body": {"content": "old"}, "attachments": []},
        {"id": "after", "createdDateTime": "2026-09-01T16:07:24.118Z", "body": {"content": "new"}, "attachments": []},
        {"id": "undated", "body": {"content": "kept when the source gives no creation time"}, "attachments": []}]
    result = await source_adapter.run(scope)
    assert result["outcome"] == "complete" and result["item_count"] == 2
    async with store.factory.begin() as session:
        assert sorted((await session.scalars(select(models.ChatItemVersion.graph_id))).all()) == ["after", "undated"]


async def test_full_history_member_keeps_every_message(store, source_adapter):
    scope = await legacy_scope(store)
    source_adapter.source.chats = [{"id": "chat-alpha", "topic": None, "chatType": "oneOnOne", "members": [
        {"userId": "principal-alpha", "displayName": "Me", "visibleHistoryStartDateTime": "0001-01-01T00:00:00Z"},
        {"userId": "other", "displayName": "Other", "visibleHistoryStartDateTime": "2030-01-01T00:00:00Z"}]}]
    source_adapter.source.messages["chat-alpha"] = [
        {"id": "ancient", "createdDateTime": "2020-01-01T00:00:00Z", "body": {"content": "old"}, "attachments": []}]
    result = await source_adapter.run(scope)
    assert result["outcome"] == "complete" and result["item_count"] == 1


async def test_resuming_published_chat_does_not_reenumerate_its_messages(store, source_adapter):
    scope = await legacy_scope(store)
    first = await source_adapter.run(scope)
    source_adapter.source.messages["chat-alpha"][0]["body"]["content"] = "later state"
    second = await source_adapter.run(scope)
    assert first["item_count"] == second["item_count"] == 1
    assert source_adapter.source.message_calls == ["chat-alpha", "chat-alpha"]
    async with store.factory.begin() as session:
        versions = list((await session.scalars(select(models.ChatItemVersion))).all())
        assert len(versions) == 1 and versions[0].payload["body"]["content"] == "body"
        await session.execute(update(models.Snapshot).where(models.Snapshot.id == scope.snapshot_id)
            .values(status=models.SnapshotStatus.PARTIAL, extra_data={"chat_inventory_format": 1,
                "failure_reason": "known partial coverage"}))
    resumed = await api().run_chat_catalogue_resource(resource_id=scope.resource_id,
        snapshot_id=scope.snapshot_id, writer_enabled=False, graph_client=object(),
        session_factory=store.factory, storage=source_adapter.storage)
    assert resumed["resumed_terminal"] and resumed["outcome"] == "partial"
    assert resumed["failure_reason"] == "known partial coverage"
    assert source_adapter.source.list_calls == 4


async def _protected_scope(store, values):
    scope = await legacy_scope(store)
    policy_id = uuid4()
    async with store.factory.begin() as session:
        session.add(models.SlaPolicy(id=policy_id, tenant_id=scope.tenant_id, name="Protected", **values))
        await session.flush()
        await session.execute(update(models.Resource).where(models.Resource.id == scope.resource_id)
            .values(sla_policy_id=policy_id))
    return scope


PROTECTIONS = [{}, {"legal_hold_enabled": True}, {"immutability_mode": "Locked"}, {"encryption_mode": "CUSTOMER_KEY"}]


@pytest.mark.parametrize("values", PROTECTIONS)
async def test_policy_protection_adopts_catalogue_like_any_other_resource(store, values):
    """Neither writer gives chats per-policy WORM or CMK storage, and the legacy writer overwrites
    held bodies; a protected resource takes one full catalogue capture, then incrementals."""
    scope = await _protected_scope(store, values)
    assert await prepare(store, scope, True) is True
    async with store.factory.begin() as session:
        assert (await session.get(models.Resource, scope.resource_id)).extra_data["chat_inventory_format"] == 1
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        assert snapshot.extra_data["chat_inventory_format"] == 1 and snapshot.type == models.SnapshotType.FULL
        assert "chat_legacy_writer_entered" not in snapshot.extra_data


async def test_partition_capture_preserves_allowlist_and_original_fence(store, source_adapter):
    scope = await store.new_scope()
    partition_id = uuid4()
    async with store.factory.begin() as session:
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        snapshot.extra_data = {"chat_inventory_format": 1, "partitioned": True}
        session.add(models.SnapshotPartition(id=partition_id, snapshot_id=scope.snapshot_id,
            resource_id=scope.resource_id, tenant_id=scope.tenant_id, job_id=snapshot.job_id,
            partition_type="CHATS", partition_index=0, status="IN_PROGRESS", lease_token=7,
            payload={"chat_ids": ["chat-beta"]}))
    source_adapter.source.chats.append({"id": "chat-beta", "topic": "Beta"})
    source_adapter.source.messages["chat-beta"] = [{"id": "beta-message", "body": {"content": "beta"}}]
    with pytest.raises(api().ChatCatalogueWorkLeaseMoved):
        await source_adapter.run(scope, partition_filter={"chatIds": ["chat-beta"]},
            partition_id=partition_id, partition_lease_token=6)
    assert source_adapter.source.list_calls == 0
    result = await source_adapter.run(scope, partition_filter={"chatIds": ["chat-beta"]},
        partition_id=partition_id, partition_lease_token=7)
    assert result["outcome"] == "complete" and result["partitioned"]
    assert source_adapter.source.message_calls == ["chat-beta", "chat-beta"]


@pytest.fixture
def worker_entry(store, source_adapter, monkeypatch):
    path = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
    spec = importlib.util.spec_from_file_location("catalogue_pg_worker", path)
    bw = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = bw
    spec.loader.exec_module(bw)
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    monkeypatch.setattr(bw, "_is_job_cancelled", AsyncMock(return_value=False))
    monkeypatch.setattr(bw.settings, "CHAT_CATALOGUE_WRITER_ENABLED", True)
    import shared.storage.router as router_module
    monkeypatch.setattr(router_module, "router", source_adapter.storage)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "catalogue-pg-test"
    worker.get_sla_policy = AsyncMock(return_value=None)
    worker.get_policy_exclusions = AsyncMock(return_value=[])
    worker._emit_backup_audit = AsyncMock()
    async def run(scope, **message_fields):
        async with store.factory() as session:
            snapshot = await session.get(models.Snapshot, scope.snapshot_id)
            resource = await session.get(models.Resource, scope.resource_id)
            tenant = await session.get(models.Tenant, scope.tenant_id)
            job_id = snapshot.job_id
        return await worker._maybe_backup_chat_catalogue(resource, snapshot, tenant, object(),
            {"jobId": str(job_id), **message_fields}, job_id)
    return SimpleNamespace(worker=worker, module=bw, run=run)


async def test_worker_publishes_and_settles_full_then_reused_incremental_with_honest_counts(
        store, source_adapter, worker_entry):
    scope = await legacy_scope(store)
    result = await worker_entry.run(scope)
    assert result["status"] == "COMPLETED" and result["item_count"] == result["new_item_count"] == 1
    assert result["bytes_total"] == result["bytes_added"] > 0
    async with store.factory() as session:
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        resource = await session.get(models.Resource, scope.resource_id)
        assert snapshot.type == models.SnapshotType.FULL and snapshot.status == models.SnapshotStatus.COMPLETED
        assert resource.last_backup_status == "COMPLETED" and resource.last_backup_at is not None
    second = await store.new_scope()
    result2 = await worker_entry.run(second)
    assert result2["status"] == "COMPLETED" and result2["item_count"] == 1
    assert result2["new_item_count"] == 0 and result2["bytes_added"] == 0
    assert result2["bytes_total"] == result["bytes_total"]
    async with store.factory() as session:
        second_snapshot = await session.get(models.Snapshot, second.snapshot_id)
        assert second_snapshot.type == models.SnapshotType.INCREMENTAL
        assert second_snapshot.bytes_total == result["bytes_total"] and second_snapshot.bytes_added == 0
    async with store.factory.begin() as session:
        (await session.get(models.Snapshot, scope.snapshot_id)).status = models.SnapshotStatus.PENDING_DELETION
    resumed = await worker_entry.run(second)
    assert resumed["resumed_terminal"] and resumed["new_item_count"] == 0 and resumed["bytes_added"] == 0


@pytest.mark.parametrize("protection", PROTECTIONS[1:])
async def test_adopted_resource_whose_policy_gains_protection_keeps_capturing(
        store, source_adapter, worker_entry, protection):
    """TM 5b00dad: adoption refused a policy that later gained legal hold or a customer key, the
    worker swallowed the refusal, and every later chat backup settled COMPLETED with 0 items."""
    first = await _protected_scope(store, {})
    assert (await worker_entry.run(first))["status"] == "COMPLETED"
    async with store.factory.begin() as session:
        policy_id = (await session.get(models.Resource, first.resource_id)).sla_policy_id
        await session.execute(update(models.SlaPolicy).where(models.SlaPolicy.id == policy_id).values(**protection))
        worker_entry.worker.get_sla_policy.return_value = await session.get(models.SlaPolicy, policy_id)
    source_adapter.source.messages["chat-alpha"].append(
        {"id": "message-beta", "body": {"content": "written after the hold"}, "attachments": []})
    second = await store.new_scope()
    async with store.factory.begin() as session:
        (await session.get(models.Snapshot, second.snapshot_id)).extra_data = {}
    result = await worker_entry.run(second)
    assert result["status"] == "COMPLETED" and result["item_count"] == 2 and result["new_item_count"] == 1
    async with store.factory() as session:
        snapshot = await session.get(models.Snapshot, second.snapshot_id)
        assert snapshot.extra_data["chat_inventory_format"] == 1 and snapshot.type == models.SnapshotType.INCREMENTAL
        assert snapshot.item_count == 2
        assert sorted((await session.scalars(select(models.ChatItemVersion.graph_id))).all()) == [
            "message-alpha", "message-beta"]


async def test_chat_hosted_in_another_tenant_is_listed_not_partial(store, source_adapter):
    """Microsoft refuses app access (403) to chats hosted in another organization's tenant
    (external meeting chats). That is not our app or permission failure: the backup is not
    PARTIAL and the chat is listed as hosted elsewhere. A same-tenant 403 stays PARTIAL."""
    from shared.chat_capture_graph import ChatGraphError
    scope = await legacy_scope(store)
    source = source_adapter.source
    source.home_tenant_id = "home-tenant"
    source.chats.append({"id": "external-meeting", "topic": "Vendor call", "tenantId": "other-tenant"})
    # Railway 2026-11-04: Graph lists some cross-organization chats as chatType
    # unknownFutureValue with no tenantId; they answer 403 InsufficientPrivileges like the rest.
    source.chats.append({"id": "unlabelled-external", "topic": None, "chatType": "unknownFutureValue"})
    original = source.iter_message_pages
    async def denied(chat_id):
        if chat_id in ("external-meeting", "unlabelled-external", "same-tenant-denied"):
            raise ChatGraphError("Graph capture metadata failed with HTTP 403", status_code=403)
        async for page in original(chat_id):
            yield page
    source.iter_message_pages = denied
    result = await source_adapter.run(scope)
    assert result["outcome"] == "complete" and result["item_count"] == 1
    async with store.factory() as session:
        record = (await session.get(models.Snapshot, scope.snapshot_id)).extra_data["chat_catalogue_scopes"]["resource"]
    assert record["complete"] and record["external_tenant_chats"] == ["external-meeting", "unlabelled-external"]

    source.chats.append({"id": "same-tenant-denied", "topic": "Ours", "tenantId": "home-tenant"})
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "partial"
    source.chats[-1] = {"id": "same-tenant-denied", "topic": "Ours", "chatType": "group"}  # no tenant, ordinary type
    third = await store.new_scope()
    assert (await source_adapter.run(third))["outcome"] == "partial"
    # Rehearsal 2026-12-04: the failed attempt is GC'd once the snapshot settles, so the
    # snapshot's own record is the only place left that names the chat it could not read.
    async with store.factory() as session:
        record = (await session.get(models.Snapshot, third.snapshot_id)).extra_data["chat_catalogue_scopes"]["resource"]
    assert [c["chat_id"] for c in record["incomplete_chats"]] == ["same-tenant-denied"] and record["completed_chats"] == record["planned_chats"] - 1


@pytest.mark.parametrize("status, reread", [(403, False), (404, False), (410, False), (401, True), (429, True), (503, True)])
async def test_same_tenant_refused_chat_is_read_once_per_snapshot_run(store, source_adapter, status, reread):
    """Azure rehearsal 2026-12-04: a same-tenant chat Microsoft refuses for good (403 "The chat is no
    longer accessible") was read again in every turn of the same snapshot (one snapshot 5 generations),
    two paced requests plus waits each time (~690 such 403s a run). It is read once per snapshot run,
    still named incomplete (PARTIAL), and read again by the next backup: access may come back.
    401, 429 and 5xx are not permanent and are retried in the next turn."""
    from shared.chat_capture_graph import ChatGraphError
    scope = await legacy_scope(store)
    source = source_adapter.source
    source.home_tenant_id = "home-tenant"
    source.chats.append({"id": "gone", "topic": "Ours", "tenantId": "home-tenant"})
    original = source.iter_message_pages
    async def denied(chat_id):
        if chat_id == "gone":
            source.message_calls.append(chat_id)
            raise ChatGraphError("The chat is no longer accessible", status_code=status)
        async for page in original(chat_id):
            yield page
    source.iter_message_pages = denied
    reads = []
    for _turn in range(3):
        assert (await source_adapter.run(scope))["outcome"] == "partial"
        reads.append(source.message_calls.count("gone"))
        async with store.factory() as session:
            record = (await session.get(models.Snapshot, scope.snapshot_id)).extra_data["chat_catalogue_scopes"]["resource"]
        assert [c["chat_id"] for c in record["incomplete_chats"]] == ["gone"] and not record["complete"]
    assert (reads[0] < reads[1] < reads[2]) if reread else (0 < reads[0] == reads[1] == reads[2])
    nxt = await store.new_scope()
    assert (await source_adapter.run(nxt))["outcome"] == "partial"
    assert source.message_calls.count("gone") > reads[2]


async def test_publish_log_names_the_outcome(store, source_adapter, caplog):
    """Azure rehearsal 2026-12-04: chat_publish_validated items=N was logged before publish decided,
    so a refused chat's FAILED publish read like a save. The line now carries the outcome."""
    import logging
    from shared.chat_capture_graph import ChatGraphError
    scope = await legacy_scope(store)
    source = source_adapter.source
    source.chats.append({"id": "gone", "topic": "Ours"})
    original = source.iter_message_pages
    async def denied(chat_id):
        if chat_id == "gone":
            raise ChatGraphError("The chat is no longer accessible", status_code=403)
        async for page in original(chat_id):
            yield page
    source.iter_message_pages = denied
    with caplog.at_level(logging.INFO, logger="shared.chat_catalogue"):
        await source_adapter.run(scope)
    lines = {chat: m for m in caplog.messages if m.startswith("chat_publish_validated")
             for chat in ("chat-alpha", "gone") if f"chat={chat} " in m}
    assert "outcome=published" in lines["chat-alpha"]
    assert "outcome=failed" in lines["gone"] and "reason=" in lines["gone"]


async def test_worker_preserves_partial_and_failed_source_outcomes(store, source_adapter, worker_entry):
    scope = await legacy_scope(store)
    source_adapter.source.chats.append({"id": "unavailable", "topic": "Unavailable"})
    original = source_adapter.source.iter_message_pages
    async def fail_unavailable(chat_id):
        if chat_id == "unavailable":
            raise RuntimeError("source chat is unavailable")
        async for page in original(chat_id):
            yield page
    source_adapter.source.iter_message_pages = fail_unavailable
    result = await worker_entry.run(scope)
    assert result["status"] == "PARTIAL" and result["item_count"] == 1 and not result["failed"]
    async with store.factory() as session:
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        assert snapshot.status == models.SnapshotStatus.PARTIAL and snapshot.extra_data["degraded_reason"]
        assert (await session.get(models.Resource, scope.resource_id)).last_backup_status == "PARTIAL"
    source_adapter.source.chats = [{"id": "unavailable"}]
    failed = await store.new_scope()
    result2 = await worker_entry.run(failed)
    assert result2["status"] == "FAILED" and result2["failed"]
    async with store.factory() as session:
        assert (await session.get(models.Resource, scope.resource_id)).last_backup_status == "FAILED"


async def test_parent_takeover_after_capture_cannot_settle_snapshot(store, source_adapter):
    scope = await legacy_scope(store)
    original = source_adapter.source.iter_chats
    calls = 0
    async def changed_owner():
        nonlocal calls
        calls += 1
        async for chat in original():
            yield chat
        if calls == 2:
            async with store.factory.begin() as session:
                await session.execute(update(models.Snapshot).where(models.Snapshot.id == scope.snapshot_id)
                    .values(lease_token=42))
    source_adapter.source.iter_chats = changed_owner
    with pytest.raises(api().ChatCatalogueWorkLeaseMoved):
        await source_adapter.run(scope)
    async with store.factory() as session:
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        assert snapshot.status == models.SnapshotStatus.IN_PROGRESS and snapshot.lease_token == 42
        assert "chat_catalogue_scopes" not in snapshot.extra_data


async def test_newformat_partition_finalizer_uses_versions_and_never_carries_legacy_history(
        store, source_adapter, worker_entry):
    first = await legacy_scope(store)
    await worker_entry.run(first)
    second = await store.new_scope()
    partition_id = uuid4()
    async with store.factory.begin() as session:
        snapshot = await session.get(models.Snapshot, second.snapshot_id)
        snapshot.extra_data = {"chat_inventory_format": 1, "partitioned": True}
        session.add(models.SnapshotPartition(id=partition_id, snapshot_id=second.snapshot_id,
            resource_id=second.resource_id, tenant_id=second.tenant_id, job_id=snapshot.job_id,
            partition_type="CHATS", partition_index=0, status="IN_PROGRESS", lease_token=7,
            payload={"chat_ids": ["chat-alpha"]}))
    worker_entry.module._bind_partition_lease(partition_id, {"lease_token": 7, "snapshot_id": second.snapshot_id})
    source_adapter.source.messages["chat-alpha"][0]["body"]["content"] = "changed text"
    result = await worker_entry.run(second, partitionId=str(partition_id), partitionFilter={"chatIds": ["chat-alpha"]})
    assert result["status"] == "IN_PROGRESS" and result["new_item_count"] == 1
    async with store.factory.begin() as session:
        await session.execute(update(models.SnapshotPartition).where(models.SnapshotPartition.id == partition_id)
            .values(status="COMPLETED"))
    worker = worker_entry.worker
    worker._compute_snapshot_delta_from_prior = AsyncMock(side_effect=AssertionError("legacy id delta is unsafe"))
    worker._carry_forward_partitioned_user_mail = AsyncMock(side_effect=AssertionError("legacy carry forbidden"))
    assert await worker._finalize_partitioned_snapshot(second.snapshot_id) == "COMPLETED"
    worker._compute_snapshot_delta_from_prior.assert_not_awaited()
    worker._carry_forward_partitioned_user_mail.assert_not_awaited()
    async with store.factory() as session:
        snapshot = await session.get(models.Snapshot, second.snapshot_id)
        assert snapshot.new_item_count == 1 and snapshot.bytes_added == result["bytes_added"] > 0
        assert snapshot.bytes_total == result["bytes_total"]


async def test_partition_without_original_claim_token_refuses_before_graph(store, source_adapter, worker_entry):
    scope = await store.new_scope()
    partition_id = uuid4()
    async with store.factory.begin() as session:
        snapshot = await session.get(models.Snapshot, scope.snapshot_id)
        snapshot.extra_data = {"chat_inventory_format": 1, "partitioned": True}
        session.add(models.SnapshotPartition(id=partition_id, snapshot_id=scope.snapshot_id,
            resource_id=scope.resource_id, tenant_id=scope.tenant_id, job_id=snapshot.job_id,
            partition_type="CHATS", partition_index=0, status="IN_PROGRESS", lease_token=7,
            payload={"chat_ids": ["chat-alpha"]}))
    worker_entry.module._PARTITION_LEASE_CTX.set(None)
    with pytest.raises(api().ChatCatalogueWorkLeaseMoved):
        await worker_entry.run(scope, partitionId=str(partition_id), partitionFilter={"chatIds": ["chat-alpha"]})
    assert source_adapter.source.list_calls == 0


async def test_requested_full_backup_reads_every_chat_even_when_unchanged(store, source_adapter):
    """Incremental reuse is for incremental runs; a full backup (forceFullBackup / type FULL)
    re-reads every chat from Graph."""
    source = source_adapter.source
    await source_adapter.run(await legacy_scope(store))
    source.latest_change = datetime(2020, 1, 1, tzinfo=timezone.utc)
    reads = len(source.message_calls)
    assert (await source_adapter.run(await store.new_scope(), full_backup=True))["outcome"] == "complete"
    assert len(source.message_calls) > reads
    reads = len(source.message_calls)
    assert (await source_adapter.run(await store.new_scope()))["outcome"] == "complete"
    assert len(source.message_calls) == reads


async def test_chat_hosted_elsewhere_is_settled_by_one_request_without_a_capture_attempt(store, source_adapter):
    """Railway 2026-11-05 incremental: Rohit's 92 chats hosted in other organizations' tenants were
    attempted again on every run, postponed behind other members and failed at the end (~7 of his
    25 minutes). One request now proves Microsoft refuses them: no capture attempt, nothing to wait on.
    A chat listed under another tenant that Microsoft does let us read is still captured."""
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    source.home_tenant_id = "home-tenant"
    source.chats += [{"id": "external-meeting", "topic": "Vendor call", "tenantId": "other-tenant"},
                     {"id": "unlabelled-external", "topic": None, "chatType": "unknownFutureValue"},
                     {"id": "readable-external", "topic": "Shared channel", "tenantId": "other-tenant"}]
    source.messages["readable-external"] = [{"id": "message-ext", "body": {"content": "hi"}, "attachments": []}]
    checks = []

    async def latest(chat_id):
        checks.append(chat_id)
        if chat_id in ("external-meeting", "unlabelled-external"):
            raise ChatGraphError("Graph capture metadata failed with HTTP 403", status_code=403)
        return datetime.now(timezone.utc)
    source.latest_message_change = latest
    scope = await legacy_scope(store)
    result = await source_adapter.run(scope)
    assert result["outcome"] == "complete" and result["item_count"] == 2
    assert checks.count("external-meeting") == checks.count("unlabelled-external") == 1
    assert {"external-meeting", "unlabelled-external"}.isdisjoint(source.message_calls)
    async with store.factory() as session:
        attempted = set((await session.scalars(select(models.ChatCaptureAttempt.chat_id).where(
            models.ChatCaptureAttempt.snapshot_id == scope.snapshot_id))).all())
        record = (await session.get(models.Snapshot, scope.snapshot_id)).extra_data["chat_catalogue_scopes"]["resource"]
    assert attempted == {"chat-alpha", "readable-external"}
    assert record["complete"] and record["external_tenant_chats"] == ["external-meeting", "unlabelled-external"]


async def test_chat_hosted_elsewhere_completes_its_provider_unit(store, source_adapter, monkeypatch):
    """Railway 2026-11-04: Divyansh's chat snapshot was COMPLETED but its provider work PARTIAL:
    the two chats Microsoft refuses (another organization's tenant) marked their units FAILED
    while the snapshot counted them as hosted elsewhere."""
    from shared import provider_runtime
    from shared.chat_capture_graph import ChatGraphError
    units = []

    async def record(**kwargs):
        units.append(kwargs.get("state"))

    monkeypatch.setattr(provider_runtime, "checkpoint_unit", record)
    source = source_adapter.source
    source.home_tenant_id = "home-tenant"
    source.chats.append({"id": "external-meeting", "topic": "Vendor call", "tenantId": "other-tenant"})
    original = source.iter_message_pages
    async def denied(chat_id):
        if chat_id == "external-meeting":
            raise ChatGraphError("Graph capture metadata failed with HTTP 403", status_code=403)
        async for page in original(chat_id):
            yield page
    source.iter_message_pages = denied
    assert (await source_adapter.run(await legacy_scope(store)))["outcome"] == "complete"
    assert units == ["COMPLETED", "COMPLETED"]


def delta_source(source, feed, rounds, checks, *, latest_at=None):
    """Fake per-user delta feed (/users/{id}/chats/getAllMessages/delta) and per-chat check."""
    async def delta(link, *, since=None):
        rounds.append(link)
        changed = feed.pop(0) if link else set()
        if isinstance(changed, Exception):
            raise changed
        return changed, f"link-{len(rounds)}"

    async def latest(chat_id):
        checks.append(chat_id)
        return latest_at or datetime.now(timezone.utc)
    source.message_delta, source.latest_message_change = delta, latest


async def chat_state(store, snapshot_id):
    async with store.factory() as session:
        links = sorted((await session.execute(select(models.SnapshotChatInventory.chat_id, models.SnapshotChatInventory.inventory_id)
            .where(models.SnapshotChatInventory.snapshot_id == snapshot_id))).all())
        rows = sorted((await session.execute(select(models.SnapshotItem.external_id, models.SnapshotItem.chat_version_id)
            .where(models.SnapshotItem.snapshot_id == snapshot_id))).all())
    return links, rows


async def delta_cursor(store, resource_id):
    async with store.factory() as session:
        return ((await session.get(models.Resource, resource_id)).extra_data or {}).get("chat_delta_cursor")


async def test_incremental_links_every_chat_the_delta_feed_shows_unchanged_at_once(store, source_adapter):
    """Codex 2026-11-05: Microsoft's per-user delta feed reports new, edited and deleted messages
    across all of a user's chats, group chats included. An incremental links every chat the feed
    shows unchanged in one step (Railway 2026-11-05: 1,107 chats linked one by one took 6-12 min
    per user); only chats the feed reports changed take the per-chat path."""
    source = source_adapter.source
    source.chats.append({"id": "chat-beta", "topic": "Beta"})
    source.messages["chat-beta"] = [{"id": "message-beta", "body": {"content": "b"}, "attachments": []}]
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    assert rounds == [None] and (await delta_cursor(store, first.resource_id))["link"] == "link-1"
    reads = list(source.message_calls)

    feed.append(set())
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert rounds == [None, "link-1"] and sorted(checks) == ["chat-alpha", "chat-beta"] and source.message_calls == reads
    before, after = await chat_state(store, first.snapshot_id), await chat_state(store, second.snapshot_id)
    assert after == before and len(after[0]) == 2
    async with store.factory() as session:
        attempts = (await session.scalars(select(models.ChatCaptureAttempt).where(
            models.ChatCaptureAttempt.snapshot_id == second.snapshot_id))).all()
    assert {a.state for a in attempts} == {"PUBLISHED"} and all(a.reused_inventory for a in attempts)
    assert all(any("reused_unchanged_from_attempt" in e for e in a.evidence_history) for a in attempts)
    assert (await delta_cursor(store, first.resource_id)) == {"link": "link-2", "snapshot_id": str(second.snapshot_id),
        "principal": first.principal_id, "scope": source.permission_scope_hash}

    async def latest(chat_id):
        checks.append(chat_id)
        return datetime.now(timezone.utc) if chat_id == "chat-beta" else datetime(2020, 1, 1, tzinfo=timezone.utc)
    source.latest_message_change = latest
    feed.append({"chat-beta"})
    third = await store.new_scope()
    assert (await source_adapter.run(third))["outcome"] == "complete"
    assert rounds[-1] == "link-2" and checks[2:] == ["chat-alpha"]
    assert set(source.message_calls[len(reads):]) == {"chat-beta"}
    assert len((await chat_state(store, third.snapshot_id))[0]) == 2


async def test_turn_that_captured_nothing_lists_chats_once(store, source_adapter):
    """Railway 2026-11-06: an unchanged user's turn listed every chat (pages of 50 with members, Microsoft
    allows 1 request/s per user) twice. With no chat read in the turn there is no capture window to
    re-check; a chat that appears later is not in the source backup and is captured next run."""
    source = source_adapter.source
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    await source_adapter.run(await legacy_scope(store))
    lists = source.list_calls
    feed.append(set())
    assert (await source_adapter.run(await store.new_scope()))["outcome"] == "complete"
    assert source.list_calls == lists + 1


async def test_turn_logs_where_its_time_went(store, source_adapter, caplog):
    """Railway logs could not attribute a 30-60 s unchanged turn to a phase (pace waits name no backup)."""
    import logging
    feed, rounds, checks = [], [], []
    delta_source(source_adapter.source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    scope = await legacy_scope(store)
    with caplog.at_level(logging.INFO, logger="shared.chat_catalogue_entry"):
        await source_adapter.run(scope)
    line = [r.getMessage() for r in caplog.records if r.getMessage().startswith("chat_turn_phases")]
    assert len(line) == 1 and f"snapshot={scope.snapshot_id}" in line[0]
    for field in ("chats=1", "list_s=", "delta_s=", "link_s=", "capture_s=", "final_list_s=", "finish_s="):
        assert field in line[0]


async def test_delta_feed_silence_never_links_a_chat_whose_message_was_edited(store, source_adapter):
    """Railway 2026-11-05: a 13-hour-old message in a group chat was edited at 14:38; at 14:42 every
    member's delta feed reported no change and all five linked the old version. Each chat the feed
    shows unchanged is still checked with one request before it is linked."""
    source = source_adapter.source
    source.chats.append({"id": "chat-beta", "topic": "Beta"})
    source.messages["chat-beta"] = [{"id": "message-beta", "body": {"content": "b"}, "attachments": []}]
    old = datetime(2020, 1, 1, tzinfo=timezone.utc)
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=old)
    first = await legacy_scope(store)
    await source_adapter.run(first)
    before, reads = await chat_state(store, first.snapshot_id), len(source.message_calls)

    source.messages["chat-beta"] = [{"id": "message-beta", "body": {"content": "edited"}, "attachments": []}]
    async def latest(chat_id):
        checks.append(chat_id)
        return datetime.now(timezone.utc) if chat_id == "chat-beta" else old
    source.latest_message_change = latest
    feed.append(set())
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert {"chat-alpha", "chat-beta"} <= set(checks)
    assert set(source.message_calls[reads:]) == {"chat-beta"}
    after = await chat_state(store, second.snapshot_id)
    assert len(after[0]) == 2 and after[1] != before[1]
    assert await chat_state(store, first.snapshot_id) == before


async def test_allmessages_hint_cannot_bypass_direct_checks(store, source_adapter, monkeypatch, caplog):
    """Both silent feeds and positive hints require direct evidence before reusing a chat."""
    import logging
    from shared.config import settings
    monkeypatch.setattr(settings, "CHAT_ALLMESSAGES_CHANGE_SWEEP", True, raising=False)
    source = source_adapter.source
    source.chats.append({"id": "chat-beta", "topic": "Beta"})
    source.messages["chat-beta"] = [{"id": "message-beta", "body": {"content": "b"}, "attachments": []}]
    old = datetime(2020, 1, 1, tzinfo=timezone.utc)
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=old)
    sweeps = []

    async def sweep(since, until):
        sweeps.append((since, until))
        return set(swept), 1, len(swept)
    source.changed_chats_since = sweep
    first = await legacy_scope(store)
    await source_adapter.run(first)
    before, reads, checked = await chat_state(store, first.snapshot_id), len(source.message_calls), len(checks)

    swept = set()
    feed.append(set())
    second = await store.new_scope()
    with caplog.at_level(logging.INFO, logger="shared.chat_capture"):
        assert (await source_adapter.run(second))["outcome"] == "complete"
    assert set(checks[checked:]) == {"chat-alpha", "chat-beta"}
    assert source.message_calls[reads:] == [] and len(sweeps) == 1
    assert await chat_state(store, second.snapshot_id) == before
    since, until = sweeps[0]
    assert since < until and until - since < timedelta(hours=1)   # the source backup ran just now, minus margins
    line = [r.getMessage() for r in caplog.records if r.getMessage().startswith("chat_allmessages_sweep")]
    assert len(line) == 1 and "changed_chats=0" in line[0] and "fallback=False" in line[0]

    # An edit the delta feed missed: the sweep names chat-beta, its check confirms, it is re-read.
    source.messages["chat-beta"] = [{"id": "message-beta", "body": {"content": "edited"}, "attachments": []}]
    async def latest(chat_id):
        checks.append(chat_id)
        return datetime.now(timezone.utc) if chat_id == "chat-beta" else old
    source.latest_message_change = latest
    swept, checked = {"chat-beta", "chat-not-listed"}, len(checks)
    feed.append(set())
    third = await store.new_scope()
    assert (await source_adapter.run(third))["outcome"] == "complete"
    assert set(checks[checked:]) == {"chat-alpha", "chat-beta"}
    assert set(source.message_calls[reads:]) == {"chat-beta"}
    assert (await chat_state(store, third.snapshot_id))[1] != before[1]


async def test_allmessages_sweep_failure_falls_back_to_per_chat_checks(store, source_adapter, monkeypatch):
    from shared.chat_capture_graph import ChatGraphError
    from shared.config import settings
    monkeypatch.setattr(settings, "CHAT_ALLMESSAGES_CHANGE_SWEEP", True, raising=False)
    source = source_adapter.source
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))

    async def refused(since, until):
        raise ChatGraphError("Graph capture metadata failed with HTTP 403", status_code=403)
    source.changed_chats_since = refused
    await source_adapter.run(await legacy_scope(store))
    reads = len(source.message_calls)
    feed.append(set())
    assert (await source_adapter.run(await store.new_scope()))["outcome"] == "complete"
    assert checks == ["chat-alpha"] and len(source.message_calls) == reads


async def test_allmessages_sweep_flag_off_keeps_per_chat_checks(store, source_adapter):
    source = source_adapter.source
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))

    async def never(since, until):
        raise AssertionError("sweep used with the flag off")
    source.changed_chats_since = never
    await source_adapter.run(await legacy_scope(store))
    feed.append(set())
    assert (await source_adapter.run(await store.new_scope()))["outcome"] == "complete"
    assert checks == ["chat-alpha"]


async def test_bulk_link_uses_the_check_another_member_shared_for_this_run(store, source_adapter, monkeypatch):
    """A group chat is checked once per run for all its members (Teams: 1 request/s per chat): when
    another member already found it changed in this run, this member does not link it in bulk."""
    from shared import chat_capture
    from shared.graph_rate_limiter import graph_rate_limiter
    data = {}

    class Redis:
        async def mget(self, keys):
            return [data.get(k) for k in keys]
        def pipeline(self, transaction=False):
            class Pipe:
                async def __aenter__(self):
                    return self
                async def __aexit__(self, *exc):
                    return False
                def set(self, key, value, ex=None, nx=False):
                    data.setdefault(key, value)
                async def execute(self):
                    return None
            return Pipe()
    async def shared():
        return Redis()
    monkeypatch.setattr(graph_rate_limiter, "redis", shared)
    source = source_adapter.source
    source.chats.append({"id": "chat-beta", "topic": "Beta"})
    source.messages["chat-beta"] = [{"id": "message-beta", "body": {"content": "b"}, "attachments": []}]
    feed, rounds, checks = [set()], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    first = await legacy_scope(store)
    await source_adapter.run(first)
    second = await store.new_scope()
    async with store.factory() as session:
        job = (await session.get(models.Snapshot, second.snapshot_id)).job_id
    data[chat_capture._probe_key(str(job), str(second.tenant_id), "chat-beta")] = datetime.now(timezone.utc).isoformat()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    async with store.factory() as session:
        attempts = {a.chat_id: a for a in (await session.scalars(select(models.ChatCaptureAttempt).where(
            models.ChatCaptureAttempt.snapshot_id == second.snapshot_id))).all()}
    bulk = {cid for cid, a in attempts.items() if "delta_unchanged_since_snapshot" in str(a.evidence_history)}
    assert bulk == {"chat-alpha"} and attempts["chat-beta"].state == "PUBLISHED"
    assert checks.count("chat-alpha") == 1


async def test_delta_feed_failure_falls_back_to_checking_each_chat(store, source_adapter):
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    feed, rounds, checks = [ChatGraphError("Graph capture metadata failed with HTTP 410", status_code=410)], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    first = await legacy_scope(store)
    await source_adapter.run(first)
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert rounds == [None, "link-1", None] and checks == ["chat-alpha"]
    assert (await delta_cursor(store, first.resource_id))["link"] == "link-3"


async def test_a_partial_run_advances_the_delta_cursor(store, source_adapter):
    """TM 2026-12-21: a chat that never completes froze the per-user cursor, so every run replayed the feed
    from the last complete one. The feed moves; the failed chat owes its own re-read (next test)."""
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks)
    first = await legacy_scope(store)
    await source_adapter.run(first)
    source.chats.append({"id": "same-tenant-denied", "topic": "Ours"})
    original = source.iter_message_pages
    async def denied(chat_id):
        if chat_id == "same-tenant-denied":
            raise ChatGraphError("Graph capture metadata failed with HTTP 403", status_code=403)
        async for page in original(chat_id):
            yield page
    source.iter_message_pages = denied
    feed.append(set())
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "partial"
    assert (await delta_cursor(store, first.resource_id)) == {"link": "link-2", "snapshot_id": str(second.snapshot_id),
        "principal": source.principal_id, "scope": source.permission_scope_hash}


async def test_delta_run_skips_known_hosted_elsewhere_chats_and_already_linked_chats(store, source_adapter, monkeypatch):
    """Railway 2026-11-05 branch incremental: Rohit's 243 chats were linked in 30 s, but his run went on
    for minutes: 92 chats hosted in other tenants were probed again, and a resumed turn walked the
    243 linked chats one by one. A chat hosted elsewhere at the cursor's snapshot that the feed shows
    unchanged is listed hosted elsewhere again without a request; linked chats are not walked again."""
    from shared import chat_catalogue_entry
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    source.home_tenant_id = "home-tenant"
    source.chats.append({"id": "external-meeting", "topic": "Vendor call", "tenantId": "other-tenant"})
    feed, rounds, checks = [set(), set()], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    plain = source.latest_message_change

    async def latest(chat_id):
        if chat_id == "external-meeting":
            checks.append(chat_id)
            raise ChatGraphError("Graph capture metadata failed with HTTP 403", status_code=403)
        return await plain(chat_id)
    source.latest_message_change = latest
    first = await legacy_scope(store)
    await source_adapter.run(first)
    assert checks == ["external-meeting"]
    async with store.factory.begin() as session:   # the worker's settle
        (await session.get(models.Snapshot, first.snapshot_id)).status = models.SnapshotStatus.COMPLETED
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert checks.count("external-meeting") == 1
    async with store.factory() as session:
        record = (await session.get(models.Snapshot, second.snapshot_id)).extra_data["chat_catalogue_scopes"]["resource"]
    assert record["complete"] and record["external_tenant_chats"] == ["external-meeting"]

    walked = []
    published = chat_catalogue_entry._published_chat

    async def counted(session, scope):
        walked.append(scope.chat_id)
        return await published(session, scope)
    monkeypatch.setattr(chat_catalogue_entry, "_published_chat", counted)
    assert (await source_adapter.run(second))["outcome"] == "complete"   # a resumed turn of the same snapshot
    assert walked == [] and checks.count("external-meeting") == 1


async def test_partial_run_is_the_baseline_of_its_complete_chats_and_its_failed_chat_is_read_again(store, source_adapter):
    """A refused chat certifies nothing: it is read again. The chats complete in the partial run link from it."""
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    source.chats.append({"id": "chat-denied", "topic": "Ours"})
    source.messages["chat-denied"] = [{"id": "message-denied", "body": {"content": "d"}, "attachments": []}]
    original = source.iter_message_pages
    async def denied(chat_id):
        if chat_id == "chat-denied":
            raise ChatGraphError("Graph capture metadata failed with HTTP 403", status_code=403)
        async for page in original(chat_id):
            yield page
    source.iter_message_pages = denied
    feed.append(set())
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "partial"
    assert await delta_cursor(store, first.resource_id) == {"link": "link-2", "snapshot_id": str(second.snapshot_id),
        "principal": source.principal_id, "scope": source.permission_scope_hash}

    source.iter_message_pages = original
    feed.append(set())
    third = await store.new_scope()
    assert (await source_adapter.run(third))["outcome"] == "complete"
    assert rounds[-1] == "link-2"
    async with store.factory() as session:
        history = dict((await session.execute(select(models.ChatCaptureAttempt.chat_id, models.ChatCaptureAttempt.evidence_history)
            .where(models.ChatCaptureAttempt.snapshot_id == third.snapshot_id,
                   models.ChatCaptureAttempt.state == "PUBLISHED"))).all())
    assert {h.get("delta_unchanged_since_snapshot") for h in history["chat-alpha"]} >= {str(second.snapshot_id)}
    assert "delta_unchanged_since_snapshot" not in str(history["chat-denied"])
    links, rows = await chat_state(store, third.snapshot_id)
    assert {chat for chat, _ in links} == {"chat-alpha", "chat-denied"} and len(rows) == 2


async def test_failed_run_keeps_the_last_verified_delta_cursor_even_with_promote_on_partial(store, source_adapter, monkeypatch):
    from shared.chat_capture_graph import ChatGraphError
    monkeypatch.setenv("CHAT_DELTA_PROMOTE_ON_PARTIAL", "true")
    source = source_adapter.source
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks)
    first = await legacy_scope(store)
    await source_adapter.run(first)
    async def denied(chat_id):
        raise ChatGraphError("Graph capture metadata failed with HTTP 403", status_code=403)
        yield []
    source.iter_message_pages = denied
    feed.append(set())
    assert (await source_adapter.run(await store.new_scope()))["outcome"] == "failed"
    assert (await delta_cursor(store, first.resource_id))["link"] == "link-1"


async def test_partial_snapshot_summarises_which_chats_are_incomplete_and_why(store, source_adapter):
    """TM finding 06: the snapshot named incomplete chats by id only, with a generic reason. Each now carries
    its reason, and extra_data.failure_reason (read by the UI/API) gets a short summary."""
    scope = await legacy_scope(store)
    source = source_adapter.source
    source.chats.append({"id": "broken", "topic": "Broken"})
    original = source.iter_message_pages
    async def broken(chat_id):
        if chat_id == "broken":
            raise RuntimeError("source chat is unavailable")
        async for page in original(chat_id):
            yield page
    source.iter_message_pages = broken
    result = await source_adapter.run(scope)
    assert result["outcome"] == "partial"
    assert result["failure_reason"] == "1 of 2 chats incomplete: 1 message enumeration incomplete"
    async with store.factory() as session:
        record = (await session.get(models.Snapshot, scope.snapshot_id)).extra_data["chat_catalogue_scopes"]["resource"]
    from shared import provider_error
    [noted] = provider_error.noted(scope.snapshot_id)
    assert record["incomplete_chats"] == [{"chat_id": "broken", "reason": "message enumeration incomplete (RuntimeError)",
                                           "providerError": noted["id"]}]
    assert record["incomplete_chat_count"] == 1 and record["failure_reason"] == result["failure_reason"]
    assert record["chat_names"] == {"broken": "Broken"}  # the Activity drilldown names the chat


async def test_first_partial_bulk_rechecks_healthy_chats_and_retries_unresolved_files(store, source_adapter):
    """A tenant may have no clean baseline. A failed file can never be linked as healthy."""
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    source.chats.append({"id": "retry", "topic": "Retry"})
    source.messages["retry"] = [{"id": "doc", "body": {"content": "Document"}, "attachments": [
        {"id": "ref", "contentType": "reference", "contentUrl": "https://example.sharepoint.com/sites/x/file"}]}]

    async def refused(url):
        raise ChatGraphError("refused", status_code=403)

    source.resolve_file = refused
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "partial"
    assert (await delta_cursor(store, first.resource_id))["snapshot_id"] == str(first.snapshot_id)
    async with store.factory.begin() as session:
        (await session.get(models.Snapshot, first.snapshot_id)).status = models.SnapshotStatus.PARTIAL
    source.message_calls.clear()
    second = await store.new_scope()
    feed.append(set())
    result = await source_adapter.run(second)
    assert result["outcome"] == "partial" and "attachments unresolved" in result["failure_reason"]
    assert set(source.message_calls) == {"retry"} and checks.count("chat-alpha") == 1
    assert (await delta_cursor(store, first.resource_id))["snapshot_id"] == str(second.snapshot_id)
    async with store.factory() as session:
        history = dict((await session.execute(select(models.ChatCaptureAttempt.chat_id,
            models.ChatCaptureAttempt.evidence_history).where(
            models.ChatCaptureAttempt.snapshot_id == second.snapshot_id))).all())
    assert "delta_unchanged_since_snapshot" in str(history["chat-alpha"])
    assert "delta_unchanged_since_snapshot" not in str(history["retry"])


async def test_silent_delta_retries_last_partial_even_if_an_older_clean_version_exists(store, source_adapter):
    """An unchanged timestamp cannot heal a failed file or a missing direct read."""
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    source.chats.append({"id": "other", "topic": "Healthy"})
    source.messages["other"] = [{"id": "x", "body": {"content": "other"}, "attachments": []}]
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, first.snapshot_id)).status = models.SnapshotStatus.COMPLETED
    source.messages["chat-alpha"][0]["attachments"] = [
        {"id": "doc", "contentType": "reference", "contentUrl": "https://example.sharepoint.com/sites/a/file"}]

    async def refused(url):
        raise ChatGraphError("denied", status_code=403)

    source.resolve_file = refused
    for full in (True, False):
        source.message_calls.clear()
        feed.append(set())
        point = await store.new_scope()
        result = await source_adapter.run(point, full_backup=full)
        assert result["outcome"] == "partial"
        assert "chat-alpha" in source.message_calls
        assert (await delta_cursor(store, point.resource_id))["snapshot_id"] == str(point.snapshot_id)
        async with store.factory.begin() as db:
            (await db.get(models.Snapshot, point.snapshot_id)).status = models.SnapshotStatus.PARTIAL


async def test_positive_delta_id_outweighs_an_unchanged_head_after_resume(store, source_adapter):
    source = source_adapter.source
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    second = await store.new_scope()
    async with store.factory.begin() as session:
        resource = await session.get(models.Resource, first.resource_id)
        resource.extra_data = {**resource.extra_data, "chat_delta_pending": {
            "snapshot_id": str(second.snapshot_id), "link": "next", "since_snapshot": str(first.snapshot_id),
            "changed": ["chat-alpha"], "principal": first.principal_id, "scope": source.permission_scope_hash}}
    source.messages["chat-alpha"][0]["body"]["content"] = "older message edited"
    source.message_calls.clear()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert "chat-alpha" in source.message_calls
    assert await chat_state(store, second.snapshot_id) != await chat_state(store, first.snapshot_id)


async def test_pending_round_scope_must_match_on_resume(store, source_adapter):
    source = source_adapter.source
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks)
    scope = await legacy_scope(store)
    async with store.factory.begin() as session:
        resource = await session.get(models.Resource, scope.resource_id)
        resource.extra_data = {**(resource.extra_data or {}), "chat_delta_pending": {
            "snapshot_id": str(scope.snapshot_id), "link": "unverified", "changed": [],
            "principal": scope.principal_id, "scope": "different-scope"}}
    assert (await source_adapter.run(scope))["outcome"] == "complete"
    assert rounds == [None]
    assert (await delta_cursor(store, scope.resource_id))["link"] == "link-1"


async def test_pending_replaced_during_settlement_preserves_new_round(store, source_adapter, monkeypatch):
    from shared import chat_catalogue_entry as entry
    source = source_adapter.source
    delta_source(source, [], [], [])
    scope = await legacy_scope(store)
    replacement = {"snapshot_id": "another-snapshot", "link": "another-link"}
    merge = entry._merge_resource_metadata

    async def replace_on_finish(session, resource_id, add, drop=(), **kwargs):
        if "chat_delta_pending" in drop:
            await merge(session, resource_id, {"chat_delta_pending": replacement})
        await merge(session, resource_id, add, drop=drop, **kwargs)

    monkeypatch.setattr(entry, "_merge_resource_metadata", replace_on_finish)
    assert (await source_adapter.run(scope))["outcome"] == "complete"
    async with store.factory() as session:
        meta = (await session.get(models.Resource, scope.resource_id)).extra_data
        assert meta.get("chat_delta_pending") == replacement and "chat_delta_cursor" not in meta


@pytest.mark.parametrize("status,code,says", [
    (423, "notAllowed", "Microsoft refused this file the same way on every backup for at least two days"),
    (400, "invalidRequest", "Microsoft gave the same answer on every backup for at least two days; the cause is not proven")])
async def test_user_whose_only_leftovers_are_inline_attachments_and_repeated_refusals_completes(store, source_adapter, status, code, says):
    """TM 2026-12-21: every chat run of all 6 pilots ended PARTIAL ("attachments unresolved"): non-file
    attachments without a URL (rotating ids) and the same 423/400 attachments every cycle, so those chats
    were re-read every cycle. Once settled: COMPLETE, and the next cycle does not read those chats again."""
    from sqlalchemy import text
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    reads = iter(range(10_000))
    source.chats += [{"id": "inline", "topic": "Connector"}, {"id": "locked", "topic": "Locked file"}]
    source.messages["locked"] = [{"id": "doc", "body": {"content": "see file"}, "attachments": [
        {"id": "ref", "contentType": "reference", "contentUrl": "https://example.sharepoint.com/sites/x/locked.docx", "name": "locked.docx"}]}]
    original = source.iter_message_pages

    async def pages(chat_id):
        if chat_id == "inline":   # Graph mints a new attachment id on every read
            source.message_calls.append(chat_id)
            n = next(reads)
            yield [{"id": "card-msg", "body": {"contentType": "html", "content": f'<attachment id="r{n}"></attachment>'},
                    "attachments": [{"id": f"r{n}", "contentType": "application/vnd.microsoft.teams.card.o365connector",
                                     "contentUrl": None, "content": '{"title":"Deploy done"}', "name": None}]}]
            return
        async for page in original(chat_id):
            yield page
    source.iter_message_pages = pages

    async def locked(url):
        error = ChatGraphError(f"Graph capture metadata failed with HTTP {status}", status_code=status)
        error.code, error.inner_code, error.request_id, error.retry_after = code, None, None, None
        raise error
    source.resolve_file = locked
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))

    async def cycle(scope=None):
        scope = scope or await store.new_scope()
        if rounds:
            feed.append(set())
        result = await source_adapter.run(scope)
        async with store.factory.begin() as session:
            (await session.get(models.Snapshot, scope.snapshot_id)).status = (
                models.SnapshotStatus.COMPLETED if result["outcome"] == "complete" else models.SnapshotStatus.PARTIAL)
        return scope, result

    first, result = await cycle(await legacy_scope(store))
    assert result["outcome"] == "partial" and "attachments unresolved" in result["failure_reason"]
    for _ in range(2):
        partial, result = await cycle()
        assert result["outcome"] == "partial"   # within 48 h: not yet settled
        assert (await delta_cursor(store, first.resource_id))["snapshot_id"] == str(partial.snapshot_id)
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_capture_attempts SET created_at = created_at - interval '49 hours'"))
    settled, result = await cycle()
    assert result["outcome"] == "complete", result
    # The settled refusal stays visible to the customer: which chat, which file, Microsoft's answer.
    from shared.batch_rollup import SNAPSHOT_ISSUE_SQL, snapshot_issue_details
    async with store.factory() as db:
        issue = await db.scalar(text(f"SELECT {SNAPSHOT_ISSUE_SQL} FROM (SELECT status, extra_data FROM snapshots WHERE id=:s) ps"),
                                {"s": settled.snapshot_id})
    shown = snapshot_issue_details(issue, None)["chatSourceExclusions"]
    cause = {"reason": "repeated_refusal", "httpStatus": status, "code": code, "host": "sharepoint",
             "side": "microsoft" if status == 423 else "unclassified"}
    (whole,) = shown.pop("reasons")
    assert says in whole.pop("text") and whole == {**cause, "files": 1, "chats": 1, "examples": [
        {"chatId": "locked", "name": "Locked file", "count": 1, "files": ["locked.docx"]}]}
    assert shown == {
        "metadataOnlyItems": 1, "fileBytesCaptured": False, "reasonsTotal": 1, "chats": [{"chatId": "locked", "name": "Locked file",
            "reasons": [{**cause, "count": 1, "examples": ["locked.docx"]}], "examples": ["locked.docx"]}], "chatsTotal": 1}
    assert (await delta_cursor(store, first.resource_id))["snapshot_id"] == str(settled.snapshot_id)
    source.message_calls.clear()
    following, result = await cycle()
    assert result["outcome"] == "complete" and source.message_calls == []
    assert (await delta_cursor(store, first.resource_id))["snapshot_id"] == str(following.snapshot_id)
