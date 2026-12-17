"""Two members of one chat: the second derives the first's capture instead of re-reading it."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest
from sqlalchemy import select

from shared import chat_catalogue_entry, chat_capture_graph, models
from test_chat_catalogue_postgres import store

pytestmark = pytest.mark.integration

ALPHA, BETA = "principal-alpha", "principal-beta"


async def test_member_postpones_a_chat_being_captured_and_derives_it_afterwards(store, monkeypatch):
    gates = {(ALPHA, "chat-shared"): asyncio.Event(), (BETA, "chat-beta"): asyncio.Event()}
    started = {key: asyncio.Event() for key in gates}
    reads = []

    class Source(chat_capture_graph.StrictChatGraphSource):
        permission_scope_hash = "a" * 64

        def __init__(self, principal):
            self.principal_id = principal
            self.chat_ids = ["chat-shared", "chat-alpha" if principal == ALPHA else "chat-beta"]

        async def iter_chats(self):
            for cid in self.chat_ids:
                yield {"id": cid, "topic": cid, "chatType": "group",
                       "members": [{"userId": ALPHA}, {"userId": BETA}]}

        async def iter_message_pages(self, chat_id):
            reads.append((self.principal_id, chat_id))
            key = (self.principal_id, chat_id)
            if key in gates:
                started[key].set()
                await gates[key].wait()
            yield [{"id": "message-" + chat_id, "createdDateTime": "2026-06-01T00:00:00Z",
                    "body": {"content": chat_id}, "attachments": []}]

        async def iter_hosted_contents(self, chat_id, message_id):
            if False:
                yield {}

    @asynccontextmanager
    async def pinned(_client, *, principal_id):
        yield Source(principal_id)

    monkeypatch.setattr(chat_capture_graph, "pinned_chat_source", pinned)

    class Storage:
        def active_backend_id(self):
            return str(store.backend)

        def get_store_by_id(self, _backend):
            raise AssertionError("unexpected binary storage access")

    async def member(principal):
        resource, job, snapshot = uuid4(), uuid4(), uuid4()
        async with store.factory.begin() as session:
            session.add(models.Resource(id=resource, tenant_id=store.tenant, type=models.ResourceType.USER_CHATS,
                external_id=principal, display_name=principal,
                extra_data={"user_id": principal, "chat_inventory_format": 1}))
            await session.flush()
            session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=store.tenant,
                resource_id=resource, status=models.JobStatus.RUNNING))
            await session.flush()
            session.add(models.Snapshot(id=snapshot, resource_id=resource, job_id=job,
                backend_id=store.backend, extra_data={"chat_inventory_format": 1}))
        return resource, snapshot

    async def run(resource, snapshot):
        return await chat_catalogue_entry.run_chat_catalogue_resource(
            resource_id=resource, snapshot_id=snapshot, writer_enabled=True, graph_client=object(),
            session_factory=store.factory, storage=Storage(), concurrency=1)

    alpha, beta = await member(ALPHA), await member(BETA)
    alpha_run = asyncio.create_task(run(*alpha))
    beta_run = None
    try:
        await asyncio.wait_for(started[(ALPHA, "chat-shared")].wait(), timeout=10)
        beta_run = asyncio.create_task(run(*beta))
        await asyncio.wait_for(started[(BETA, "chat-beta")].wait(), timeout=10)
        gates[(ALPHA, "chat-shared")].set()       # alpha publishes the shared chat
        alpha_result = await asyncio.wait_for(alpha_run, timeout=30)
        gates[(BETA, "chat-beta")].set()          # beta finishes its own chat, then the postponed one
        beta_result = await asyncio.wait_for(beta_run, timeout=30)
    finally:
        for gate in gates.values():
            gate.set()
        await asyncio.gather(alpha_run, *([beta_run] if beta_run else []), return_exceptions=True)
    assert alpha_result["outcome"] == beta_result["outcome"] == "complete"
    assert (BETA, "chat-shared") not in reads
    assert reads.count((ALPHA, "chat-shared")) >= 1
    async with store.factory() as session:
        attempt = await session.scalar(select(models.ChatCaptureAttempt).where(
            models.ChatCaptureAttempt.snapshot_id == beta[1], models.ChatCaptureAttempt.chat_id == "chat-shared"))
    assert attempt.state == "PUBLISHED"
    assert any(entry.get("derived_from_principal") == ALPHA for entry in attempt.evidence_history)


async def test_waiting_member_finishes_ready_chats_before_handing_back(store, monkeypatch):
    """Railway: 8 of 18 chat units sat in shared_chat_wait for 60 s while chats they could already
    copy waited behind the first still-busy one. The turn now copies every ready chat first and
    hands back once, ~15 s later; the busy chat is still captured once and copied afterwards."""
    from shared import provider_runtime
    order = chat_catalogue_entry._capture_order({"chat-x", "chat-y"}, BETA)
    blocked, ready = order  # beta's final pass meets the still-busy chat first
    own = next(cid for cid in (f"chat-beta-{i}" for i in range(64))
               if chat_catalogue_entry._capture_order({cid, blocked, ready}, BETA)[-1] == cid)
    gates = {(ALPHA, blocked): asyncio.Event(), (ALPHA, ready): asyncio.Event(), (BETA, own): asyncio.Event()}
    started = {key: asyncio.Event() for key in gates}
    reads = []

    class Source(chat_capture_graph.StrictChatGraphSource):
        permission_scope_hash = "a" * 64

        def __init__(self, principal):
            self.principal_id = principal

        async def iter_chats(self):
            for cid in (blocked, ready, "chat-alpha" if self.principal_id == ALPHA else own):
                yield {"id": cid, "topic": cid, "chatType": "group",
                       "members": [{"userId": ALPHA}, {"userId": BETA}]}

        async def iter_message_pages(self, chat_id):
            reads.append((self.principal_id, chat_id))
            key = (self.principal_id, chat_id)
            if key in gates:
                started[key].set()
                await gates[key].wait()
            yield [{"id": "message-" + chat_id, "createdDateTime": "2026-06-01T00:00:00Z",
                    "body": {"content": chat_id}, "attachments": []}]

        async def iter_hosted_contents(self, chat_id, message_id):
            if False:
                yield {}

    @asynccontextmanager
    async def pinned(_client, *, principal_id):
        yield Source(principal_id)

    monkeypatch.setattr(chat_capture_graph, "pinned_chat_source", pinned)

    class Storage:
        def active_backend_id(self):
            return str(store.backend)

        def get_store_by_id(self, _backend):
            raise AssertionError("unexpected binary storage access")

    async def member(principal):
        resource, job, snapshot = uuid4(), uuid4(), uuid4()
        async with store.factory.begin() as session:
            session.add(models.Resource(id=resource, tenant_id=store.tenant, type=models.ResourceType.USER_CHATS,
                external_id=principal, display_name=principal,
                extra_data={"user_id": principal, "chat_inventory_format": 1}))
            await session.flush()
            session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=store.tenant,
                resource_id=resource, status=models.JobStatus.RUNNING))
            await session.flush()
            session.add(models.Snapshot(id=snapshot, resource_id=resource, job_id=job,
                backend_id=store.backend, extra_data={"chat_inventory_format": 1}))
        return resource, snapshot

    async def run(resource, snapshot, concurrency):
        return await chat_catalogue_entry.run_chat_catalogue_resource(
            resource_id=resource, snapshot_id=snapshot, writer_enabled=True, graph_client=object(),
            session_factory=store.factory, storage=Storage(), concurrency=concurrency)

    async def attempt(snapshot, cid):
        async with store.factory() as session:
            return await session.scalar(select(models.ChatCaptureAttempt).where(
                models.ChatCaptureAttempt.snapshot_id == snapshot, models.ChatCaptureAttempt.chat_id == cid,
                models.ChatCaptureAttempt.state == "PUBLISHED"))

    def hand_back(error):
        raise provider_runtime.ProviderTurnDeferred(error)

    # Beta's turn runs as provider work: a still-busy chat hands the turn back.
    in_turn = {"on": True}
    monkeypatch.setattr(provider_runtime, "current_execution", lambda: object() if in_turn["on"] else None)
    monkeypatch.setattr(provider_runtime, "defer_provider", hand_back)

    alpha, beta = await member(ALPHA), await member(BETA)
    alpha_run = asyncio.create_task(run(*alpha, 3))
    beta_run = None
    try:
        await asyncio.wait_for(asyncio.gather(started[(ALPHA, blocked)].wait(), started[(ALPHA, ready)].wait()), 10)
        beta_run = asyncio.create_task(run(*beta, 1))
        await asyncio.wait_for(started[(BETA, own)].wait(), timeout=10)   # both shared chats postponed
        gates[(ALPHA, ready)].set()
        for _ in range(500):
            if await attempt(alpha[1], ready) is not None:
                break
            await asyncio.sleep(.02)
        gates[(BETA, own)].set()
        with pytest.raises(provider_runtime.ProviderTurnDeferred) as handed_back:
            await asyncio.wait_for(beta_run, timeout=30)
        assert handed_back.value.error.stage == "shared_chat_wait"
        assert 12 <= handed_back.value.error.retry_after <= 18
        assert any(entry.get("derived_from_principal") == ALPHA
                   for entry in (await attempt(beta[1], ready)).evidence_history)
        assert await attempt(beta[1], blocked) is None
        gates[(ALPHA, blocked)].set()
        assert (await asyncio.wait_for(alpha_run, timeout=30))["outcome"] == "complete"
        in_turn["on"] = False   # the next turn
        assert (await asyncio.wait_for(run(*beta, 1), timeout=30))["outcome"] == "complete"
    finally:
        for gate in gates.values():
            gate.set()
        await asyncio.gather(alpha_run, *([beta_run] if beta_run else []), return_exceptions=True)
    assert not [read for read in reads if read[0] == BETA and read[1] != own]
    assert any(entry.get("derived_from_principal") == ALPHA
               for entry in (await attempt(beta[1], blocked)).evidence_history)


@pytest.mark.parametrize("owner_parked,member_waited,full,expected_read", [
    (True, False, False, True),    # owner already waiting on another member
    (False, False, False, False),  # give the owner its first chance
    (False, True, False, True),    # owner still checking other chats on our next turn
    (False, True, True, False),    # full backups keep the original ownership rule
])
async def test_member_waiting_for_unstarted_shared_chat(store, monkeypatch, owner_parked, member_waited,
                                                       full, expected_read):
    """A parked owner can be waiting on us. A busy owner can still be probing thousands of
    other chats while a small incremental keeps re-listing its whole user for one chat."""
    from shared import provider_runtime
    members = [{"userId": ALPHA}, {"userId": BETA}]
    hidden = next(cid for cid in (f"chat-hidden-{i}" for i in range(64)) if chat_catalogue_entry._capture_owner(
        {"id": cid, "members": members}, ALPHA, {BETA: None}) == BETA)
    reads = []

    class Source(chat_capture_graph.StrictChatGraphSource):
        permission_scope_hash = "a" * 64

        def __init__(self):
            self.principal_id = ALPHA

        async def iter_chats(self):
            yield {"id": hidden, "topic": hidden, "chatType": "group", "members": members}

        async def iter_message_pages(self, chat_id):
            reads.append(chat_id)
            yield [{"id": "message-" + chat_id, "createdDateTime": "2026-06-01T00:00:00Z",
                    "body": {"content": chat_id}, "attachments": []}]

        async def iter_hosted_contents(self, chat_id, message_id):
            if False:
                yield {}

    @asynccontextmanager
    async def pinned(_client, *, principal_id):
        yield Source()

    class Storage:
        def active_backend_id(self):
            return str(store.backend)

        def get_store_by_id(self, _backend):
            raise AssertionError("unexpected binary storage access")

    def hand_back(error):
        raise provider_runtime.ProviderTurnDeferred(error)

    monkeypatch.setattr(chat_capture_graph, "pinned_chat_source", pinned)
    monkeypatch.setattr(provider_runtime, "current_execution", lambda: object())
    monkeypatch.setattr(provider_runtime, "defer_provider", hand_back)
    job, snaps = uuid4(), {}
    async with store.factory.begin() as session:
        for principal in (ALPHA, BETA):
            resource = uuid4()
            session.add(models.Resource(id=resource, tenant_id=store.tenant, type=models.ResourceType.USER_CHATS,
                external_id=principal, display_name=principal,
                extra_data={"user_id": principal, "chat_inventory_format": 1}))
            await session.flush()
            if principal == ALPHA:
                session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=store.tenant,
                    resource_id=resource, status=models.JobStatus.RUNNING))
                await session.flush()
            snaps[principal] = (resource, uuid4())
            session.add(models.Snapshot(id=snaps[principal][1], resource_id=resource, job_id=job,
                type=models.SnapshotType.FULL if full else models.SnapshotType.INCREMENTAL,
                backend_id=store.backend, status=models.SnapshotStatus.IN_PROGRESS,
                extra_data={"chat_inventory_format": 1}))
        await session.flush()
        queue = f"q-{job}"
        session.add(models.ProviderWorkQueue(key=queue, scope="TENANT", tenant_id=store.tenant))
        await session.flush()
        session.add(models.ProviderWork(leaf_key=f"snapshot:{snaps[BETA][1]}", tenant_id=store.tenant,
            resource_id=snaps[BETA][0], job_id=job, snapshot_id=snaps[BETA][1], weight=1, tenant_queue_key=queue,
            policy_queue_key=queue, resource_queue_key=queue, parent_lease_token=0, snapshot_lease_token=0,
            job_lease_token=0, state="WAITING", last_reason="shared_chat_wait" if owner_parked else "app_pace_wait"))
        if member_waited:
            session.add(models.ProviderWork(leaf_key=f"snapshot:{snaps[ALPHA][1]}", tenant_id=store.tenant,
                resource_id=snaps[ALPHA][0], job_id=job, snapshot_id=snaps[ALPHA][1], weight=1, tenant_queue_key=queue,
                policy_queue_key=queue, resource_queue_key=queue, parent_lease_token=0, snapshot_lease_token=0,
                job_lease_token=0, state="RESUMING", generation=3, last_reason="shared_chat_wait"))

    run = chat_catalogue_entry.run_chat_catalogue_resource(resource_id=snaps[ALPHA][0], snapshot_id=snaps[ALPHA][1],
        writer_enabled=True, graph_client=object(), session_factory=store.factory, storage=Storage(), concurrency=1,
        full_backup=full)
    if expected_read:
        result = await asyncio.wait_for(run, timeout=30)
        assert result["outcome"] == "complete", result.get("failure_reason")
        assert set(reads) == {hidden}
    else:
        with pytest.raises(provider_runtime.ProviderTurnDeferred) as handed_back:
            await asyncio.wait_for(run, timeout=30)
        assert handed_back.value.error.stage == "shared_chat_wait" and reads == []
