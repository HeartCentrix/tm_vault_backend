"""Real catalogue transactions plus synthetic source/storage capture adapters."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import importlib.util
import os
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

import pytest
from sqlalchemy import func, select, text

from shared.models import ChatBlobObject, ChatCaptureAttempt, ChatCataloguePin, ChatInventory, ChatInventoryItem, ChatItemVersion, SnapshotChatInventory, SnapshotItem
from shared.storage.base import BlobInfo, BlobProps


# Reuse the established disposable-schema fixture rather than creating another
# production-like setup path. Its schema and all rows are synthetic per test.
_spec = importlib.util.spec_from_file_location("capture_catalogue_test_fixture", Path(__file__).with_name("test_chat_catalogue_postgres.py"))
_fixture = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_fixture)
store = _fixture.store

from test_graph_admission_redis import redis_client

pytestmark = pytest.mark.integration


# A Teams call recording's hosted id: base64 of a media URL naming /views/video (Microsoft answers 500 every time).
VIDEO = "aWQ9eC0wLHR5cGU9MSx1cmw9aHR0cHM6Ly91cy1hcGkuYXNtLnNreXBlLmNvbS92MS9vYmplY3RzLzAtY3VzLWQxLWFiY2Qvdmlld3MvdmlkZW8"


def message(body="original", *, attached=False, hosted=False, hosted_id="image"):
    value = {"id": "message", "body": {"content": body}, "attachments": []}
    if attached:
        value["attachments"] = [{"id": "attachment", "name": "file.pdf", "contentType": "reference", "contentUrl": "https://tenant.sharepoint.com/file.pdf"}]
    if hosted:
        value["_hosted"] = [{"id": hosted_id, "contentType": "image/png"}]
        value["body"] = {"contentType": "html", "content": body + f'<img src="https://graph.microsoft.com/v1.0/chats/chat/messages/message/hostedContents/{hosted_id}/$value">'}
    return value


def _qxh(data):
    """Stand-in for Graph's quickXorHash: a content hash, so other bytes give another value."""
    import hashlib
    return "qxh-" + hashlib.sha256(data).hexdigest()[:12]


class Source:
    permission_scope_hash = "a" * 64

    def __init__(self, messages):
        self.messages = messages
        self.passes = 0
        self.downloads = 0
        self.data = b"PDF"
        self.etag, self.ctag = "etag-v1", "ctag-v1"
        self.fail_file = self.fail_page = self.cancel_page = False
        self.hosted_lists = 0
        self.cancel_file = False
        self.movement = None
        self.fail_urls = set()
        self.hosted_downloads = 0

    latest_change = None
    change_checks = 0

    async def latest_message_change(self, chat_id):
        self.change_checks += 1
        return self.latest_change

    async def iter_message_pages(self, chat_id):
        self.passes += 1
        values = self.movement(self.passes) if self.movement else self.messages
        for start in range(0, len(values), 50):
            yield [dict(deepcopy(m), chatId=chat_id) for m in values[start:start + 50]]
        if self.cancel_page:
            raise asyncio.CancelledError
        if self.fail_page:
            raise RuntimeError("source page failed")
        if not values:
            yield []

    async def iter_hosted_contents(self, chat_id, message_id):
        self.hosted_lists += 1
        value = next((m for m in self.messages if m["id"] == message_id), {})
        for child in value.get("_hosted", []):
            yield deepcopy(child)

    async def resolve_file(self, url):
        if self.fail_file or url in self.fail_urls:
            raise RuntimeError("source file unavailable")
        return {"id": "file", "parentReference": {"driveId": "drive"}, "eTag": self.etag,
                "cTag": self.ctag, "size": len(self.data), "file": {"hashes": {"quickXorHash": _qxh(self.data)}}}

    async def find_stored_file(self, link, drive_id, etag, error):
        raise error

    async def refresh_file(self, drive_id, item_id):
        return await self.resolve_file("unused")

    @asynccontextmanager
    async def open_file(self, item):
        if self.cancel_file:
            raise asyncio.CancelledError
        self.downloads += 1
        data = bytes(self.data)

        async def chunks():
            yield data[:1]
            yield data[1:]

        yield chunks(), len(data), "application/pdf"

    hosted_error = None

    hosted_delay, hosted_in_flight, hosted_peak = 0, 0, 0
    hosted_drops = 0

    @asynccontextmanager
    async def open_hosted(self, chat_id, message_id, hcid):
        self.hosted_downloads += 1
        self.hosted_in_flight += 1
        self.hosted_peak = max(self.hosted_peak, self.hosted_in_flight)
        try:
            await asyncio.sleep(self.hosted_delay)
        finally:
            self.hosted_in_flight -= 1
        if self.hosted_error is not None:
            raise self.hosted_error
        drop, self.hosted_drops = self.hosted_drops > 0, max(0, self.hosted_drops - 1)
        async def chunks():
            yield b"P"
            if drop:
                from shared.chat_capture_graph import ChatContentInterrupted
                raise ChatContentInterrupted("capture content stream interrupted")
            yield b"NG"
        yield chunks(), 3, "image/png"


class Storage:
    kind = "azure_blob"

    def __init__(self, backend):
        self.backend_id = str(backend)
        self.objects = {}
        self.uploads = []
        self.fail_uploads = 0
        self.containers = set()

    async def ensure_container(self, container):
        self.containers.add(container)

    def get_store_by_id(self, backend):
        assert str(backend) == self.backend_id
        return self

    def shard_for(self, *args):
        pytest.fail("catalogue capture must use the stored backend's default store")

    async def upload_from_file(self, container, path, file_path, size, metadata=None, overwrite=True):
        assert Path(file_path).exists()
        self.uploads.append((container, path, dict(metadata or {})))
        if self.fail_uploads:
            self.fail_uploads -= 1
            raise RuntimeError("synthetic upload failure")
        data = Path(file_path).read_bytes()
        assert len(data) == size
        self.objects[(container, path)] = data
        return BlobInfo(self.backend_id, container, path, size, "etag", "", None, datetime.now(timezone.utc))

    async def get_properties(self, container, path):
        data = self.objects.get((container, path))
        if data is None:
            return None
        return BlobProps(len(data), "application/octet-stream", datetime.now(timezone.utc), {}, None, None, None, False)

    async def download_stream(self, container, path):
        if (container, path) in self.objects:
            yield self.objects[(container, path)]


@pytest.fixture
def adapters(monkeypatch, store):
    import shared.chat_capture as capture
    source = Source([message(attached=True, hosted=True)])
    storage = Storage(store.backend)

    @asynccontextmanager
    async def pinned(base, *, principal_id):
        assert principal_id == "principal-alpha"
        yield source

    monkeypatch.setattr(capture, "pinned_chat_source", pinned)
    return SimpleNamespace(capture=capture, source=source, storage=storage)


async def run_capture(store, adapters, **changes):
    scope = await store.new_scope()
    scope = replace(scope, **changes)
    result = await adapters.capture.capture_chat_inventory(scope=scope, graph_client=object(),
        storage=adapters.storage, session_factory=store.factory, folder_path="chats/Captured topic")
    return scope, result


async def test_only_messages_referencing_hosted_content_are_listed(store, adapters):
    adapters.source.messages = [message(), dict(message(hosted=True), id="with-image")]
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and result.item_count == 3  # two messages + the referenced image
    assert adapters.source.hosted_lists == 2  # the referencing message, once per observation pass


async def test_initial_then_unchanged_reuses_immutable_inventory(store, adapters):
    first_scope, first = await run_capture(store, adapters)
    second_scope, second = await run_capture(store, adapters)
    assert first.outcome == second.outcome == "complete"
    assert second.reused and second.inventory_id == first.inventory_id
    assert first.item_count == second.item_count == 3
    assert first.uploaded_bytes == 6 and second.uploaded_bytes == 0
    assert len(adapters.storage.uploads) == 2
    assert adapters.source.downloads == 1
    async with store.factory() as session:
        assert await session.scalar(select(func.count()).select_from(ChatItemVersion)) == 3
        assert await session.scalar(select(func.count()).select_from(SnapshotItem)) == 6


async def test_home_tenant_enrichment_flip_keeps_one_version(store, adapters):
    """Graph returns the reacting/mentioned user's tenantId as the home tenant on one read and
    omits it on the next, and swaps the reaction's displayName label ("Laugh" vs "Grinning face
    with smiling eyes"). Those flips must not create a new stored message version; another
    tenant's id is real identity and is kept. Exports render reactions from reactionType."""
    adapters.source.home_tenant_id = "home-tenant"

    def with_identities(home_value, label):
        value = message()
        home = {"id": "u1"} if home_value is None else {"id": "u1", "tenantId": home_value}
        value["reactions"] = [
            {"reactionType": "laugh", "displayName": label, "user": {"user": dict(home)}},
            {"reactionType": "heart", "user": {"user": {"id": "u2", "tenantId": "other-tenant"}}},
        ]
        value["mentions"] = [{"id": 0, "mentioned": {"user": dict(home)}}]
        return value

    adapters.source.messages = [with_identities("HOME-TENANT", "Laugh")]
    _, first = await run_capture(store, adapters)
    adapters.source.messages = [with_identities(None, "Grinning face with smiling eyes")]
    _, second = await run_capture(store, adapters)

    assert first.outcome == second.outcome == "complete"
    assert second.reused and second.inventory_id == first.inventory_id
    async with store.factory() as session:
        payloads = (await session.scalars(select(ChatItemVersion.payload)
            .where(ChatItemVersion.item_type == "TEAMS_CHAT_MESSAGE"))).all()
    assert len(payloads) == 1
    reactions = payloads[0]["reactions"]
    assert [r["user"]["user"] for r in reactions] == [{"id": "u1"}, {"id": "u2", "tenantId": "other-tenant"}]
    assert [r["reactionType"] for r in reactions] == ["laugh", "heart"]
    assert all("displayName" not in r for r in reactions)
    assert payloads[0]["mentions"][0]["mentioned"]["user"] == {"id": "u1"}


async def test_unchanged_chat_matching_a_verified_inventory_needs_one_pass(store, adapters):
    """Pass 1 reproducing an inventory that two passes already verified COMPLETE is a
    consistent state; the second listing only doubled incremental Graph cost."""
    _, first = await run_capture(store, adapters)
    assert first.outcome == "complete" and adapters.source.passes == 2
    _, second = await run_capture(store, adapters)
    assert second.outcome == "complete" and second.reused and second.inventory_id == first.inventory_id
    assert adapters.source.passes == 3
    adapters.source.messages[0]["body"]["content"] = "edited"
    _, third = await run_capture(store, adapters)
    assert third.outcome == "complete" and not third.reused and adapters.source.passes == 5


async def test_single_pass_can_be_disabled(store, adapters, monkeypatch):
    monkeypatch.setenv("CHAT_SINGLE_PASS_UNCHANGED", "false")
    await run_capture(store, adapters)
    await run_capture(store, adapters)
    assert adapters.source.passes == 4


async def test_old_body_edit_preserves_previous_snapshot_payload(store, adapters):
    old_scope, old = await run_capture(store, adapters)
    adapters.source.messages[0]["body"]["content"] = "edited old message"
    new_scope, new = await run_capture(store, adapters)
    assert new.outcome == "complete" and old.inventory_id != new.inventory_id
    from shared.chat_catalogue import materialize_chat_items
    async with store.factory() as session:
        rows = list((await session.scalars(select(SnapshotItem).where(
            SnapshotItem.snapshot_id.in_([old_scope.snapshot_id, new_scope.snapshot_id]),
            SnapshotItem.item_type == "TEAMS_CHAT_MESSAGE"))).all())
        rows = await materialize_chat_items(session, rows)
        bodies = {r.snapshot_id: r.extra_data["raw"]["body"]["content"] for r in rows}
    assert bodies[old_scope.snapshot_id] == message(hosted=True)["body"]["content"]
    assert bodies[new_scope.snapshot_id] == "edited old message"


async def test_file_change_without_message_change_creates_new_version(store, adapters):
    _, first = await run_capture(store, adapters)
    adapters.source.data = b"new PDF version"
    adapters.source.etag, adapters.source.ctag = "etag-v2", "ctag-v2"
    _, changed = await run_capture(store, adapters)
    assert changed.outcome == "complete" and changed.inventory_id != first.inventory_id
    assert changed.uploaded_bytes == len(adapters.source.data)


async def test_missing_tags_force_byte_fetch_but_still_reuse_same_content(store, adapters):
    adapters.source.etag = adapters.source.ctag = None
    _, first = await run_capture(store, adapters)
    first_downloads = adapters.source.downloads
    _, repeated = await run_capture(store, adapters)
    assert first.outcome == repeated.outcome == "complete"
    assert repeated.reused and repeated.uploaded_bytes == 0
    # Without tags the bytes are fetched and checksummed on every run; an unchanged run
    # reproducing a verified inventory does so in its single pass.
    assert first_downloads >= 2 and adapters.source.downloads >= first_downloads + 1


async def test_required_file_failure_preserves_readable_partial(store, adapters):
    adapters.source.messages = [message(attached=True)]
    adapters.source.fail_file = True
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "partial" and not result.reused
    assert result.item_count == 1 and result.failure_reason
    async with store.factory() as session:
        assert await session.scalar(select(func.count()).select_from(SnapshotItem).where(SnapshotItem.snapshot_id == scope.snapshot_id)) == 1


async def test_interrupted_pagination_never_publishes_complete(store, adapters):
    adapters.source.messages = [message()]
    adapters.source.fail_page = True
    _, result = await run_capture(store, adapters)
    assert result.outcome == "partial" and not result.reused


async def test_cancelled_capture_propagates_and_cannot_publish_complete(store, adapters):
    adapters.source.messages = [message()]
    adapters.source.cancel_page = True
    with pytest.raises(asyncio.CancelledError):
        await run_capture(store, adapters)
    async with store.factory() as session:
        states = list((await session.scalars(select(ChatCaptureAttempt.state))).all())
    assert states and "PUBLISHED" not in states


async def test_movement_retries_new_generation_and_keeps_older_snapshot(store, adapters):
    adapters.source.messages = [message()]
    old_scope, old = await run_capture(store, adapters)
    adapters.source.passes = 0
    adapters.source.movement = lambda n: [message("first observation" if n == 1 else "stable edited")]
    new_scope, new = await run_capture(store, adapters)
    assert new.outcome == "complete" and adapters.source.passes == 4
    assert new.inventory_id != old.inventory_id
    async with store.factory() as session:
        states = list((await session.scalars(select(ChatCaptureAttempt.state).where(ChatCaptureAttempt.snapshot_id == new_scope.snapshot_id))).all())
        old_rows = list((await session.scalars(select(SnapshotItem).where(SnapshotItem.snapshot_id == old_scope.snapshot_id))).all())
        new_rows = list((await session.scalars(select(SnapshotItem).where(SnapshotItem.snapshot_id == new_scope.snapshot_id))).all())
    assert sorted(states) == ["FAILED", "PUBLISHED"]
    assert len(old_rows) == len(new_rows) == 1


async def test_file_edited_before_its_download_restarts_the_capture(store, adapters):
    """Rehearsal f96e548: a chat file edited between resolve and download (the CDN served the new
    length) stayed an unresolved item and left the chat PARTIAL; an edit seen after the download
    already restarts the capture with the new version."""
    from shared.chat_capture_graph import ChatContentLengthChanged
    adapters.source.messages = [message(attached=True)]
    original = adapters.source.open_file

    @asynccontextmanager
    async def edited_once(item):
        if adapters.source.etag == "etag-v1":
            adapters.source.etag, adapters.source.data = "etag-v2", b"PDF v2"
            raise ChatContentLengthChanged("capture content length changed")
        async with original(item) as opened:
            yield opened

    adapters.source.open_file = edited_once
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and adapters.source.downloads >= 1


async def test_continuing_source_movement_is_bounded_partial(store, adapters):
    adapters.source.messages = [message()]
    adapters.source.movement = lambda n: [message(str(n))]
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "partial" and adapters.source.passes == 6
    async with store.factory() as session:
        histories = list((await session.scalars(select(ChatCaptureAttempt.evidence_history).where(
            ChatCaptureAttempt.snapshot_id == scope.snapshot_id, ChatCaptureAttempt.state == "FAILED"))).all())
    reasons = [entry["observation_mismatch"]["movement_reason"] for history in histories for entry in history
               if "observation_mismatch" in entry]
    assert reasons == ["observation fingerprints differ"] * 2


async def test_in_pass_conflict_records_its_reason(store, adapters):
    """A ChatSourceMovement raised inside pass 1 used to leave only "only_first=N" behind,
    which reads like an empty second pass (Railway + local, 2026-11-04)."""
    adapters.source.messages = [message("one"), {**message("two"), "id": message("one")["id"]}]
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "partial"
    async with store.factory() as session:
        histories = list((await session.scalars(select(ChatCaptureAttempt.evidence_history).where(
            ChatCaptureAttempt.snapshot_id == scope.snapshot_id, ChatCaptureAttempt.state == "FAILED"))).all())
    reasons = {entry["observation_mismatch"]["movement_reason"] for history in histories for entry in history
               if "observation_mismatch" in entry}
    assert reasons == {"conflicting source versions during enumeration"}


async def test_partial_capture_binaries_are_reused_by_the_next_capture(store, adapters):
    """A chat left PARTIAL by one unavailable file re-uploaded every healthy binary on the
    next capture (52 objects / 8.8 MB on a real tenant, 2026-11-04). Published PARTIAL
    inventories hold LIVE, verified objects and are valid reuse candidates."""
    broken = dict(message("broken", attached=True), id="broken")
    broken["attachments"] = [{**broken["attachments"][0], "id": "missing",
                              "contentUrl": "https://tenant.sharepoint.com/missing.pdf"}]
    adapters.source.messages = [message("ok", attached=True), broken]
    adapters.source.fail_urls = {"https://tenant.sharepoint.com/missing.pdf"}
    _, first = await run_capture(store, adapters)
    assert first.outcome == "partial" and len(adapters.storage.uploads) == 1
    _, second = await run_capture(store, adapters)
    assert second.outcome == "partial" and len(adapters.storage.uploads) == 1


async def test_reconciliation_restart_reuses_binaries_from_the_failed_attempt(store, adapters):
    """A restart after a real message change re-uploaded every unchanged binary
    (Bhavya chat: 67 objects / 14.4 MB uploaded twice, 2026-11-04)."""
    adapters.source.messages = [message(attached=True)]
    adapters.source.movement = lambda n: [message("before" if n == 1 else "after", attached=True)]
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and adapters.source.passes == 4
    assert len(adapters.storage.uploads) == 1


async def test_hosted_content_of_an_unchanged_message_is_not_downloaded_again(store, adapters):
    """Hosted images have no source version tag, so every observation pass and every
    incremental re-downloaded them. The parent message version marks them."""
    stamped = dict(message(hosted=True), lastModifiedDateTime="2026-11-01T10:00:00Z", etag="1780000000000")
    adapters.source.messages = [stamped]
    _, first = await run_capture(store, adapters)
    assert first.outcome == "complete" and adapters.source.hosted_downloads == 1
    _, second = await run_capture(store, adapters)
    assert second.outcome == "complete" and adapters.source.hosted_downloads == 1
    edited = dict(stamped, lastModifiedDateTime="2026-11-02T10:00:00Z", etag="1780000000999")
    adapters.source.messages = [edited]
    _, third = await run_capture(store, adapters)
    assert third.outcome == "complete" and adapters.source.hosted_downloads == 2


async def test_upload_retry_uses_new_generation_and_preserves_spool(store, adapters, monkeypatch):
    import shared.chat_capture_storage as storage_module

    async def no_delay(*args):
        pass

    monkeypatch.setattr(storage_module, "_retry_pause", no_delay)
    adapters.source.messages = [message(attached=True)]
    adapters.storage.fail_uploads = 1
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and len(adapters.storage.uploads) == 2
    assert adapters.storage.uploads[0][1] != adapters.storage.uploads[1][1]
    async with store.factory() as session:
        objects = list((await session.scalars(select(ChatBlobObject))).all())
    assert sorted(o.state for o in objects) == ["LIVE", "STAGING"]
    assert all(o.upload_deadline is not None and o.quiescent_after is not None for o in objects)


async def test_mid_page_bad_message_preserves_already_observed_parent_and_content(store, adapters):
    adapters.source.messages = [message(attached=True), {"id": "bad-message", "attachments": {"not": "a list"}}]
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "partial" and result.item_count >= 2
    async with store.factory() as session:
        assert await session.scalar(select(func.count()).select_from(SnapshotItem).where(
            SnapshotItem.snapshot_id == scope.snapshot_id, SnapshotItem.item_type == "TEAMS_CHAT_MESSAGE")) >= 1


async def test_mid_file_cancel_preserves_observed_message_before_abort(store, adapters):
    adapters.source.messages = [message(attached=True)]
    adapters.source.cancel_file = True
    with pytest.raises(asyncio.CancelledError):
        await run_capture(store, adapters)
    async with store.factory() as session:
        assert await session.scalar(select(func.count()).select_from(SnapshotItem)) == 1


async def test_empty_chat_has_complete_explicit_inventory(store, adapters):
    adapters.source.messages = []
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and result.item_count == 0


async def test_capture_prepares_dedicated_storage_container(store, adapters):
    adapters.source.messages = [message(attached=True)]
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete"
    assert adapters.storage.containers == {"chat-catalogue-" + str(store.tenant).replace("-", "")[:8]}


async def test_source_exclusion_applies_to_both_passes_and_scope(store, adapters):
    from shared.chat_capture_graph import effective_capture_scope_hash
    adapters.source.messages = [message(), {**message("exclude"), "id": "excluded"}]
    selected = await store.new_scope()
    selected = replace(selected, permission_scope_hash=effective_capture_scope_hash("a" * 64, "policy-hash"))
    calls = []

    def excluded(raw):
        calls.append((raw["id"], raw["_chat_folder_path"]))
        return raw["id"] == "excluded"

    result = await adapters.capture.capture_chat_inventory(scope=selected, graph_client=object(),
        storage=adapters.storage, session_factory=store.factory, folder_path="chats/Filtered",
        exclude_message=excluded, scope_filter_hash="policy-hash")
    assert result.outcome == "complete" and result.item_count == 1
    assert calls == [("message", "chats/Filtered"), ("excluded", "chats/Filtered")] * 2


async def test_publication_deadlock_retries_fresh_transaction_without_new_upload(store, adapters, monkeypatch):
    adapters.source.messages = [message(attached=True)]
    original = adapters.capture.catalogue.publish_inventory
    injected = 0

    async def deadlock_once(session, *, lease):
        nonlocal injected
        result = await original(session, lease=lease)
        if not injected:
            injected += 1
            await session.execute(text("DO $$ BEGIN RAISE EXCEPTION 'synthetic catalogue deadlock' USING ERRCODE='40P01'; END $$"))
        return result

    monkeypatch.setattr(adapters.capture.catalogue, "publish_inventory", deadlock_once)
    scope, result = await run_capture(store, adapters)
    assert injected == 1 and result.outcome == "complete"
    assert result.item_count == 2 and result.uploaded_bytes == 3
    assert len(adapters.storage.uploads) == 1 and adapters.source.passes == 2
    async with store.factory() as session:
        assert await session.scalar(select(func.count()).select_from(SnapshotItem).where(SnapshotItem.snapshot_id == scope.snapshot_id)) == 2


class EncryptedSeaweedStorage(Storage):
    kind = "seaweedfs"

    def __init__(self, backend):
        super().__init__(backend)
        self.key_id, self.dek = uuid4(), b"s" * 32
        self.header_bodies_closed = 0

    async def upload_from_file(self, container, path, file_path, size, metadata=None, overwrite=True, *, tenant_id=None):
        from shared.crypto import envelope
        assert tenant_id == metadata["tenant_id"]
        assert container in self.containers
        raw = Path(file_path).read_bytes()
        sealed = envelope.encrypt_blob(raw, self.dek, self.key_id.bytes)
        self.objects[(container, path)] = sealed
        self.uploads.append((container, path, metadata))
        return BlobInfo(self.backend_id, container, path, len(sealed), "etag", "", None, datetime.now(timezone.utc))

    def _bucket(self, container):
        return container

    def _key(self, container, path):
        return path

    @asynccontextmanager
    async def _client_ctx(self):
        owner = self

        async def get_object(*, Bucket, Key, Range):
            assert Range == "bytes=0-36"
            data = self.objects[(Bucket, Key)]

            class Body:
                async def read(self, length):
                    return data[:length]

                def close(self):
                    owner.header_bodies_closed += 1

            return {"Body": Body()}

        yield SimpleNamespace(get_object=get_object)

    async def download_stream(self, container, path):
        from shared.crypto import envelope
        yield envelope.decrypt_blob(self.objects[(container, path)], self.dek)


async def test_seaweed_explicit_tenant_encrypts_and_records_actual_envelope_key(store, adapters, monkeypatch):
    from shared.crypto import runtime
    monkeypatch.setattr(runtime, "is_write_enabled", lambda: True)
    adapters.source.messages = [message(attached=True)]
    adapters.storage = EncryptedSeaweedStorage(store.backend)
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and result.uploaded_bytes == 3
    async with store.factory() as session:
        obj = await session.scalar(select(ChatBlobObject))
        link = await session.scalar(select(SnapshotItem).where(SnapshotItem.snapshot_id == scope.snapshot_id, SnapshotItem.item_type == "CHAT_ATTACHMENT"))
        assert obj.encryption_key_id == link.encryption_key_id == str(adapters.storage.key_id)
        assert obj.backup_version == link.backup_version == 1
    assert adapters.storage.header_bodies_closed == 1


async def test_null_graph_hosted_type_records_actual_response_type(store, adapters):
    adapters.source.messages = [message(hosted=True)]
    adapters.source.messages[0]["_hosted"][0]["contentType"] = None
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete"
    async with store.factory() as session:
        version = await session.scalar(select(ChatItemVersion).where(ChatItemVersion.item_type == "CHAT_HOSTED_CONTENT"))
    assert version.payload["contentType"] is None
    assert version.payload["captured_content_type"] == "image/png"


async def test_partial_content_failure_has_redacted_actionable_evidence(store, adapters):
    adapters.source.messages = [message(attached=True)]
    adapters.source.fail_file = True
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "partial"
    async with store.factory() as session:
        attempt = await session.scalar(select(ChatCaptureAttempt).where(ChatCaptureAttempt.snapshot_id == scope.snapshot_id))
    errors = next(event["capture_errors"] for event in attempt.evidence_history if "capture_errors" in event)
    assert errors[0]["phase"] == "CHAT_ATTACHMENT" and errors[0]["graph_id"] == "attachment"
    assert errors[0]["error_type"] == "RuntimeError"
    assert "https://" not in str(errors)


async def test_metadata_only_card_is_complete_without_binary_download(store, adapters):
    adapters.source.messages = [message()]
    adapters.source.messages[0]["attachments"] = [{"id": "card", "contentType": "application/vnd.microsoft.card.adaptive", "content": '{"type":"AdaptiveCard"}'}]
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and result.item_count == 2
    assert result.uploaded_bytes == 0 and adapters.source.downloads == 0
    assert not adapters.storage.uploads


async def test_teams_tab_is_complete_without_download(store, adapters):
    """A Planner/OneNote tab pinned in a chat is a pointer with no file bytes (Railway 2026-11-04:
    "Kanban Task Board" was fetched as a file and kept five users' group chat PARTIAL)."""
    adapters.source.messages = [message()]
    adapters.source.messages[0]["attachments"] = [{"id": "tab", "contentType": "tabReference",
        "name": "Kanban Task Board", "contentUrl": None, "content": None}]
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and result.item_count == 2
    assert result.uploaded_bytes == 0 and adapters.source.downloads == 0


def _reject_missing_url(adapters):
    """The real adapter rejects a reference without a URL before any request (untrustedTarget missing_url)."""
    from shared.chat_capture_graph import ChatGraphError, UNTRUSTED_TARGET
    original = adapters.source.resolve_file

    async def resolve(url):
        if not url:
            error = ChatGraphError("untrusted HTTPS capture target")
            error.code = UNTRUSTED_TARGET
            error.target_diagnostics = {"target_stage": "reference", "rejection_rule": "missing_url"}
            raise error
        return await original(url)
    adapters.source.resolve_file = resolve


def _connector_message(identity):
    return dict(message(), attachments=[{"id": identity, "contentType": "application/vnd.microsoft.teams.card.o365connector",
        "contentUrl": None, "content": '{"title":"Build passed","sections":[]}', "name": None}],
        body={"contentType": "html", "content": f'<attachment id="{identity}"></attachment>'})


async def test_inline_attachment_without_url_is_complete_and_stops_versioning(store, adapters):
    """TM 2026-12-21: non-file attachments with no contentUrl went down the file path, failed
    `untrustedTarget missing_url` every cycle and, with Graph's per-read ids, stored ~2,400 new
    message versions per cycle for one user. Their content is inline: keep it, settle the chat."""
    _reject_missing_url(adapters)
    reads = iter(range(1000))
    adapters.source.movement = lambda passes: [_connector_message(f"rotating-{next(reads)}")]
    first_scope, first = await run_capture(store, adapters)
    assert first.outcome == "complete" and first.item_count == 2 and adapters.source.downloads == 0
    _, second = await run_capture(store, adapters)
    assert second.outcome == "complete"
    async with store.factory() as session:
        versions = (await session.scalars(select(ChatItemVersion).where(ChatItemVersion.item_type == "CHAT_ATTACHMENT"))).all()
        messages = await session.scalar(select(func.count()).select_from(ChatItemVersion).where(
            ChatItemVersion.item_type == "TEAMS_CHAT_MESSAGE"))
    assert messages == 1 and len(versions) == 1
    assert versions[0].graph_id.startswith("card:") and versions[0].payload["content"] == '{"title":"Build passed","sections":[]}'


def _profile_cards_message(n):
    """TM user C (DB, 2026-12-22): application/vnd.microsoft.teams.card.profile (~6 per message, 14,148 on
    2,358 messages) and ...teams.card.list, inline content, no contentUrl, new ids on every read."""
    cards = [{"id": f"p{n}-{i}", "contentType": "application/vnd.microsoft.teams.card.profile", "contentUrl": None,
              "content": f'{{"type":"profile","person":{i}}}', "name": None} for i in range(5)]
    cards.append({"id": f"l{n}", "contentType": "application/vnd.microsoft.teams.card.list", "contentUrl": None,
                  "content": '{"items":[{"type":"person"}]}', "name": None})
    body = "".join(f'<attachment id="{c["id"]}"></attachment>' for c in cards)
    return dict(message(), attachments=cards, body={"contentType": "html", "content": body})


async def test_tm_teams_profile_and_list_cards_are_complete_and_stop_versioning(store, adapters):
    _reject_missing_url(adapters)
    reads = iter(range(1000))
    adapters.source.movement = lambda passes: [_profile_cards_message(next(reads))]
    results = [(await run_capture(store, adapters))[1] for _ in range(2)]
    assert [r.outcome for r in results] == ["complete", "complete"] and adapters.source.downloads == 0
    async with store.factory() as session:
        kinds = dict((await session.execute(select(ChatItemVersion.item_type, func.count()).group_by(ChatItemVersion.item_type))).all())
    assert kinds == {"TEAMS_CHAT_MESSAGE": 1, "CHAT_ATTACHMENT": 6}


async def test_inline_attachment_rows_of_an_older_build_converge(store, adapters, monkeypatch):
    """Upgrade in place: a chat left PARTIAL by the old file-only rule gets one new message version, then none."""
    import shared.chat_catalogue as catalogue_module
    import shared.chat_catalogue_identity as identity
    _reject_missing_url(adapters)
    reads = iter(range(1000))
    adapters.source.movement = lambda passes: [_connector_message(f"rotating-{next(reads)}")]
    old_rule = lambda payload: str(payload.get("contentType", "")).startswith("application/vnd.microsoft.card")
    with monkeypatch.context() as old_build:
        for module in (adapters.capture, catalogue_module, identity):
            old_build.setattr(module, "metadata_only_attachment", old_rule)
        _, old = await run_capture(store, adapters)
    assert old.outcome == "partial"

    async def message_versions():
        async with store.factory() as session:
            return await session.scalar(select(func.count()).select_from(ChatItemVersion).where(
                ChatItemVersion.item_type == "TEAMS_CHAT_MESSAGE"))
    before = await message_versions()
    counts = []
    for _ in range(3):
        _, result = await run_capture(store, adapters)
        assert result.outcome == "complete"
        counts.append(await message_versions())
    assert counts == [before + 1] * 3


async def test_reference_without_url_settles_as_documented_refusal(store, adapters):
    """A file reference Microsoft lists without any link has no bytes to fetch: noted, not PARTIAL forever."""
    from shared.chat_catalogue_identity import SOURCE_UNAVAILABLE_FIELD, SOURCE_EXCLUSION_FIELD, source_unavailable_note
    _reject_missing_url(adapters)
    adapters.source.messages = [dict(message(), attachments=[{"id": "file-ref", "contentType": "reference",
        "contentUrl": None, "name": "plan.pdf"}])]
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete"
    async with store.factory() as session:
        version = await session.scalar(select(ChatItemVersion).where(ChatItemVersion.item_type == "CHAT_ATTACHMENT"))
    assert version.payload[SOURCE_UNAVAILABLE_FIELD] is True
    assert version.payload[SOURCE_EXCLUSION_FIELD]["reason"] == "no_reference_url"
    assert "without a link" in source_unavailable_note(version.payload)


def _refuse_file(adapters, status, code, *, retry_after=None, lookup=None):
    """Every read of the file's link answers this. ``lookup``: (stage, status) where looking for the file itself ended."""
    from shared.chat_capture_graph import ChatGraphError
    original = getattr(adapters.source, "answering", None) or adapters.source.resolve_file
    adapters.source.answering, adapters.source.refusing = original, True

    async def resolve(url):
        if adapters.source.refusing:
            error = ChatGraphError(f"Graph capture metadata failed with HTTP {status}", status_code=status)
            error.code, error.inner_code, error.request_id, error.retry_after = code, None, None, retry_after
            if lookup:
                error.target_diagnostics = dict(zip(("lookup_stage", "lookup_status"), lookup))
            raise error
        return await original(url)
    adapters.source.resolve_file = resolve


async def _age_attempts(store, hours):
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_capture_attempts SET created_at = created_at - make_interval(hours => :h)"),
                              {"h": hours})


@pytest.mark.parametrize("status,code", [(423, "notAllowed"), (400, "invalidRequest"), (403, "accessDenied"), (415, "notSupported")])
async def test_repeated_microsoft_refusal_settles_after_two_days(store, adapters, status, code, caplog):
    """TM 2026-12-21: 8 locked (423 notAllowed) and ~30 other (400 invalidRequest) attachments failed the same way
    every cycle and kept users PARTIAL. The same answer on 3 runs over 48 h settles, whatever it means."""
    from shared.chat_catalogue_identity import SOURCE_UNAVAILABLE_FIELD, SOURCE_EXCLUSION_FIELD, source_unavailable_note
    adapters.source.messages = [message(attached=True)]
    _refuse_file(adapters, status, code)
    outcomes = [(await run_capture(store, adapters))[1].outcome for _ in range(3)]
    assert outcomes == ["partial"] * 3   # 3 runs, but within 48 h
    await _age_attempts(store, 49)
    caplog.set_level("WARNING")
    _, settled = await run_capture(store, adapters)
    assert settled.outcome == "complete"
    async with store.factory() as session:
        version = await session.scalar(select(ChatItemVersion).where(ChatItemVersion.item_type == "CHAT_ATTACHMENT"))
    assert version.payload[SOURCE_UNAVAILABLE_FIELD] is True
    assert version.payload[SOURCE_EXCLUSION_FIELD] == {"reason": "repeated_refusal", "http_status": status, "code": code}
    assert f"HTTP {status} {code}" in source_unavailable_note(version.payload)
    assert f"status={status} code={code} inner_code=None" in caplog.text and "content_type=reference" in caplog.text
    assert "url_shape=sharepoint:/*.pdf" in caplog.text and "tenant.sharepoint.com" not in caplog.text
    # Still read on the next run that re-reads the chat, and still settled.
    adapters.source.messages = [message("edited", attached=True)]
    _, next_run = await run_capture(store, adapters)
    assert next_run.outcome == "complete"


async def _recorded(store):
    """What the newest backup that has the file holds of it: (exclusion, stored bytes?)."""
    from shared.chat_catalogue_identity import SOURCE_EXCLUSION_FIELD
    async with store.factory() as session:
        version = (await session.scalars(select(ChatItemVersion).join(ChatInventoryItem, ChatInventoryItem.version_id == ChatItemVersion.id)
            .join(SnapshotChatInventory, SnapshotChatInventory.inventory_id == ChatInventoryItem.inventory_id)
            .where(ChatItemVersion.item_type == "CHAT_ATTACHMENT").order_by(SnapshotChatInventory.finished_at.desc()).limit(1))).first()
    return version and (version.payload.get(SOURCE_EXCLUSION_FIELD), version.object_id is not None)


async def test_a_lookup_that_ends_in_the_same_answer_settles_too(store, adapters):
    """Dev tenant 2026-12-22: a sharing link we cannot take apart, answered 404 itemNotFound; the error has no status of its own."""
    adapters.source.messages = [message(attached=True)]
    _refuse_file(adapters, None, "itemNotFound", lookup=("sharing_form", 404))
    for _ in range(2):
        assert (await run_capture(store, adapters))[1].outcome == "partial"
    await _age_attempts(store, 49)
    assert (await run_capture(store, adapters))[1].outcome == "complete"
    assert await _recorded(store) == ({"reason": "repeated_refusal", "http_status": 404, "code": "itemNotFound"}, False)


@pytest.mark.parametrize("runs,hours", [(2, 49), (4, 47)])
async def test_two_runs_or_less_than_two_days_settle_nothing(store, adapters, runs, hours):
    adapters.source.messages = [message(attached=True)]
    _refuse_file(adapters, 400, "invalidRequest")
    for _ in range(runs - 1):
        await run_capture(store, adapters)
    await _age_attempts(store, hours)
    assert (await run_capture(store, adapters))[1].outcome == "partial"


@pytest.mark.parametrize("last", [(403, "accessDenied"), (400, "badArgument")])
async def test_another_answer_ends_the_streak(store, adapters, last):
    adapters.source.messages = [message(attached=True)]
    _refuse_file(adapters, 400, "invalidRequest")
    for _ in range(3):
        await run_capture(store, adapters)
    await _age_attempts(store, 49)
    _refuse_file(adapters, *last)
    assert (await run_capture(store, adapters))[1].outcome == "partial"


@pytest.mark.parametrize("answer", [
    dict(status=None, code=None), dict(status=401, code="unauthenticated"), dict(status=408, code=None), dict(status=425, code=None),
    dict(status=429, code="activityLimitReached"), dict(status=500, code="generalException"), dict(status=503, code="serviceNotAvailable"),
    dict(status=423, code="notAllowed", retry_after=60),
    dict(status=403, code="accessDenied", lookup=("library_list", 503)),   # nobody answered where the file is
    # our certificate is missing or not accepted: the file may well exist
    dict(status=None, code="sharePointCertificateNotConfigured", lookup=("sharing_certificate", 404)),
    dict(status=None, code="sharePointTokenUnavailable", lookup=("sharing_auth", 404))])
async def test_what_is_no_answer_of_microsofts_never_settles(store, adapters, answer):
    adapters.source.messages = [message(attached=True)]
    _refuse_file(adapters, **answer)
    for _ in range(3):
        await run_capture(store, adapters)
    await _age_attempts(store, 49)
    assert (await run_capture(store, adapters))[1].outcome == "partial"


async def test_the_runs_of_an_older_build_count(store, adapters):
    """Upgrade: 731bba0e kept every failed file's status and code in the attempt, so the first run settles."""
    adapters.source.messages = [message(attached=True)]
    _refuse_file(adapters, 400, "invalidRequest")
    for _ in range(2):
        await run_capture(store, adapters)
    kept = ("observation", "phase", "error_type", "status_code", "graph_id", "parent_graph_id", "provider_code",
            "provider_inner_code", "provider_request_id")
    async with store.factory.begin() as session:
        for attempt in (await session.scalars(select(ChatCaptureAttempt))).all():
            attempt.evidence_history = [{"capture_errors": [{k: e[k] for k in kept} for e in entry["capture_errors"]]}
                                        for entry in attempt.evidence_history if "capture_errors" in entry]
            assert attempt.evidence_history
    await _age_attempts(store, 49)
    assert (await run_capture(store, adapters))[1].outcome == "complete"


@pytest.mark.parametrize("statuses,outcome,reason", [
    ((400,), "complete", None), ((400, 503), "partial", "attachments unresolved: 1 (503 answer)"),
    ((503,), "partial", "attachments unresolved: 1 (503 answer)")])
async def test_the_reason_counts_open_files_only_and_the_status_is_what_it_was(store, adapters, statuses, outcome, reason):
    from shared.chat_capture_graph import ChatGraphError
    chat = message(attached=True)
    chat["attachments"] = [dict(chat["attachments"][0], id=f"file-{status}",
                                contentUrl=f"https://tenant.sharepoint.com/sites/T/{status}.pdf") for status in statuses]
    adapters.source.messages = [chat]

    async def resolve(url):
        status = next(status for status in statuses if f"/{status}.pdf" in url)
        error = ChatGraphError(f"Graph capture metadata failed with HTTP {status}", status_code=status)
        error.code, error.inner_code, error.request_id, error.retry_after = "answer", None, None, None
        raise error
    adapters.source.resolve_file = resolve
    for _ in range(2):
        assert (await run_capture(store, adapters))[1].outcome == "partial"
    await _age_attempts(store, 49)
    result = (await run_capture(store, adapters))[1]
    assert result.outcome == outcome
    assert (result.failure_reason or None) == reason


async def test_a_settled_answer_gives_way_to_the_file(store, adapters):
    adapters.source.messages = [message(attached=True)]
    _refuse_file(adapters, 400, "invalidRequest")
    for _ in range(2):
        await run_capture(store, adapters)
    await _age_attempts(store, 49)
    assert (await run_capture(store, adapters))[1].outcome == "complete"
    assert await _recorded(store) == ({"reason": "repeated_refusal", "http_status": 400, "code": "invalidRequest"}, False)
    adapters.source.refusing = False
    adapters.source.messages = [message("edited", attached=True)]   # read again: the chat changed
    assert (await run_capture(store, adapters))[1].outcome == "complete"
    assert await _recorded(store) == (None, True)


def _scripted_graph_resolver(asked):
    """The real reference resolution over a scripted Graph: the shares API answers 400 invalidRequest, the
    tenant's site exists and has only "Shared Documents" (the link's "Old Library" was deleted or renamed)."""
    from shared.chat_capture_graph import ChatGraphError, StrictChatGraphSource
    from shared.graph_client import GraphClient

    source = StrictChatGraphSource(GraphClient("app", "secret", "tenant"), principal_id="user")

    async def graph(url, params=None):
        asked.append(url)
        if url.startswith("https://graph.microsoft.com/v1.0/shares/"):
            error = ChatGraphError("Graph capture metadata failed with HTTP 400", status_code=400)
            error.code, error.inner_code, error.request_id, error.retry_after = "invalidRequest", "badArgument", "req-400", None
            raise error
        if url.endswith("/drives"):
            return {"value": [{"id": "d", "webUrl": "https://tenant.sharepoint.com/sites/T/Shared%20Documents"}]}
        assert url.startswith("https://graph.microsoft.com/v1.0/sites/tenant.sharepoint.com")
        return {"id": "site"}

    source._json = graph
    return source.resolve_file


async def test_a_chat_whose_only_leftovers_are_links_outside_any_drive_completes(store, adapters):
    """TM finding 5: links the shares API can never accept (Teams-internal, Forms, other web pages, mail)
    are never sent to it. Each is kept with its link and reason and counts as resolved."""
    links = ["https://teams.microsoft.com/l/message/19:abc@thread.v2/1700000000000", "https://forms.office.com/r/AbC",
             "http://intranet.example.com/a.docx", "mailto:someone@example.com"]
    card = message(attached=True)
    card["attachments"] = [dict(card["attachments"][0], id=f"link-{i}", contentUrl=u) for i, u in enumerate(links)]
    adapters.source.messages = [card]
    asked = []
    adapters.source.resolve_file = _scripted_graph_resolver(asked)
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and asked == [] and adapters.source.downloads == 0
    async with store.factory() as session:
        payloads = (await session.scalars(select(ChatItemVersion.payload).where(
            ChatItemVersion.item_type == "CHAT_ATTACHMENT", ChatItemVersion.chat_id == scope.chat_id))).all()
    assert sorted(p["contentUrl"] for p in payloads) == sorted(links)
    assert all(p["chat_catalogue_source_exclusion"] == {"reason": "external_reference"} for p in payloads)


async def test_a_well_formed_sharepoint_link_answering_400_settles_after_two_days_and_stays_visible(store, adapters):
    """The same chat with one SharePoint link Microsoft answers 400 (its library is gone): PARTIAL for two days,
    then settled; the attempt keeps Microsoft's codes, the link class and the route that ended it."""
    card = message(attached=True)
    card["attachments"] = [dict(card["attachments"][0], id="web", contentUrl="https://forms.office.com/r/AbC"),
                           dict(card["attachments"][0], id="file", name="a.docx",
                                contentUrl="https://tenant.sharepoint.com/sites/T/Old Library/a.docx")]
    adapters.source.messages = [card]
    asked = []
    adapters.source.resolve_file = _scripted_graph_resolver(asked)
    for _ in range(3):
        scope, result = await run_capture(store, adapters)
        assert result.outcome == "partial"
        assert result.failure_reason == "attachments unresolved: 1 (400 invalidRequest)"
    await _age_attempts(store, 49)
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "complete"
    async with store.factory() as session:
        attempt = await session.scalar(select(ChatCaptureAttempt).where(ChatCaptureAttempt.snapshot_id == scope.snapshot_id))
    errors = [e for entry in attempt.evidence_history or [] for e in entry.get("capture_errors") or ()]
    assert errors and all(e["graph_id"] == "file" for e in errors)
    assert {(e["status_code"], e["provider_code"], e["provider_inner_code"], e["provider_request_id"],
             e["lookup_stage"], e["link"]) for e in errors} == {
        (400, "invalidRequest", "badArgument", "req-400", "library_match", "tenant.sharepoint.com|sites|4|s|<100|docx")}
    assert not any("forms.office.com" in url for url in asked)


async def test_repeated_refusal_count_restarts_after_a_success(store, adapters):
    adapters.source.messages = [message(attached=True)]
    _refuse_file(adapters, 423, "notAllowed")
    await run_capture(store, adapters)
    await run_capture(store, adapters)
    adapters.source.refusing = False
    adapters.source.messages = [message("edited", attached=True)]
    assert (await run_capture(store, adapters))[1].outcome == "complete"
    adapters.source.refusing = True
    adapters.source.messages = [message("edited again", attached=True)]
    await _age_attempts(store, 49)
    outcomes = [(await run_capture(store, adapters))[1].outcome for _ in range(2)]
    assert outcomes == ["partial", "partial"]   # 2 runs since the success


async def test_shared_file_reuses_object_after_each_principals_own_byte_verification(store, adapters, monkeypatch):
    from shared.chat_catalogue_identity import ChatCaptureScope
    from shared.models import (ChatInventory, Job, JobStatus, JobType, Resource,
                               ResourceType, Snapshot)

    adapters.source.messages = [message(attached=True)]
    alice_scope, alice = await run_capture(store, adapters)
    bob_resource, bob_job, bob_snapshot = uuid4(), uuid4(), uuid4()
    async with store.factory.begin() as session:
        session.add(Resource(id=bob_resource, tenant_id=store.tenant, type=ResourceType.USER_CHATS,
            external_id="principal-beta", display_name="Other synthetic principal",
            extra_data={"user_id": "principal-beta", "chat_inventory_format": 1}))
        await session.flush()
        session.add(Job(id=bob_job, type=JobType.BACKUP, tenant_id=store.tenant,
            resource_id=bob_resource, status=JobStatus.RUNNING))
        await session.flush()
        session.add(Snapshot(id=bob_snapshot, resource_id=bob_resource, job_id=bob_job,
            backend_id=store.backend, extra_data={"chat_inventory_format": 1}))
    bob_scope = ChatCaptureScope(bob_snapshot, bob_resource, store.tenant, alice_scope.chat_id,
        "principal-beta", "b" * 64, store.backend)
    adapters.source.permission_scope_hash = "b" * 64

    @asynccontextmanager
    async def pinned(base, *, principal_id):
        assert principal_id == "principal-beta"
        yield adapters.source

    monkeypatch.setattr(adapters.capture, "pinned_chat_source", pinned)
    bob = await adapters.capture.capture_chat_inventory(scope=bob_scope, graph_client=object(),
        storage=adapters.storage, session_factory=store.factory)
    assert alice.outcome == bob.outcome == "complete"
    assert alice.inventory_id != bob.inventory_id
    # Each principal actually downloads its accessible source bytes before
    # cross-context storage reuse; tags alone cannot authorize that reuse.
    assert adapters.source.downloads == 2
    assert len(adapters.storage.uploads) == 1
    assert alice.uploaded_bytes == 3 and bob.uploaded_bytes == 0
    async with store.factory() as session:
        assert await session.scalar(select(func.count()).select_from(ChatBlobObject)) == 1
        assert await session.scalar(select(func.count()).select_from(ChatItemVersion).where(
            ChatItemVersion.item_type == "CHAT_ATTACHMENT")) == 1
        inventories = list((await session.scalars(select(ChatInventory).where(ChatInventory.state == "COMPLETE"))).all())
        assert len({inventory.authentication_context_sha256 for inventory in inventories}) == 2
        links = list((await session.scalars(select(SnapshotItem).where(SnapshotItem.item_type == "CHAT_ATTACHMENT"))).all())
        assert len(links) == 2 and links[0].chat_version_id == links[1].chat_version_id


class PlainSeaweedStorage(EncryptedSeaweedStorage):
    async def upload_from_file(self, container, path, file_path, size, metadata=None, overwrite=True, *, tenant_id=None):
        return await Storage.upload_from_file(self, container, path, file_path, size, metadata, overwrite)


@pytest.mark.parametrize("config_row", [True, False])
async def test_required_encryption_does_not_upload_when_bootstrap_left_runtime_off(store, adapters, monkeypatch, config_row):
    from shared.crypto import runtime
    from shared.models import EncryptionConfig
    monkeypatch.setattr(runtime, "is_write_enabled", lambda: False)
    monkeypatch.setenv("BACKUP_ENCRYPTION_ENABLED", "true")
    if config_row:
        async with store.factory.begin() as session:
            session.add(EncryptionConfig(id="singleton", provider="env", enabled=True))
    adapters.source.messages = [message(attached=True)]
    adapters.storage = PlainSeaweedStorage(store.backend)
    _, result = await run_capture(store, adapters)
    assert result.outcome == "partial"
    assert adapters.storage.uploads == []
    async with store.factory() as session:
        assert not list((await session.scalars(select(ChatBlobObject).where(ChatBlobObject.state == "LIVE"))).all())


async def test_required_encryption_intent_is_not_lost_if_runtime_changes_during_upload(store, adapters, monkeypatch):
    from shared.crypto import runtime
    from shared.models import EncryptionConfig
    state = {"write_enabled": True}
    monkeypatch.setattr(runtime, "is_write_enabled", lambda: state["write_enabled"])
    async with store.factory.begin() as session:
        session.add(EncryptionConfig(id="singleton", provider="env", enabled=True))
    adapters.source.messages = [message(attached=True)]
    adapters.storage = PlainSeaweedStorage(store.backend)
    upload = adapters.storage.upload_from_file
    async def changed(*args, **kwargs):
        result = await upload(*args, **kwargs)
        state["write_enabled"] = False
        return result
    monkeypatch.setattr(adapters.storage, "upload_from_file", changed)
    _, result = await run_capture(store, adapters)
    assert result.outcome == "partial"
    async with store.factory() as session:
        assert not list((await session.scalars(select(ChatBlobObject).where(ChatBlobObject.state == "LIVE"))).all())


@pytest.mark.parametrize("version,expected_passes,outcome", [(1, 6, "partial"), (2, 2, "complete")])
async def test_hosted_order_noise_does_not_restart_v2_capture(store, adapters, monkeypatch, version, expected_passes, outcome):
    from shared.config import settings
    monkeypatch.setattr(settings, "CHAT_OBSERVATION_HASH_VERSION", version)
    adapters.source.messages = [message(hosted=True)]

    async def hosted(chat_id, message_id):
        children = [{"id": "a", "contentType": "image/png"}, {"id": "b", "contentType": "image/png"}]
        for child in (reversed(children) if adapters.source.passes % 2 == 0 else children):
            yield child

    monkeypatch.setattr(adapters.source, "iter_hosted_contents", hosted)
    _, result = await run_capture(store, adapters)
    assert result.outcome == outcome
    assert adapters.source.passes == expected_passes

async def test_completed_download_context_closes_before_immutable_upload(store, adapters, monkeypatch):
    active = 0
    original_file, original_hosted = adapters.source.open_file, adapters.source.open_hosted
    def tracked(original):
        @asynccontextmanager
        async def opened(*args,**kwargs):
            nonlocal active
            async with original(*args,**kwargs) as result:
                active += 1
                try: yield result
                finally: active -= 1
        return opened
    monkeypatch.setattr(adapters.source,'open_file',tracked(original_file))
    monkeypatch.setattr(adapters.source,'open_hosted',tracked(original_hosted))
    original_upload = adapters.storage.upload_from_file
    async def upload(*args,**kwargs):
        assert active == 0, 'provider HTTP lease retained through storage upload'
        return await original_upload(*args,**kwargs)
    monkeypatch.setattr(adapters.storage,'upload_from_file',upload)
    _, result = await run_capture(store,adapters)
    assert result.outcome == 'complete' and len(adapters.storage.uploads)==2


async def test_local_slot_wait_preserves_staged_chat_and_same_capture(store, adapters, redis_client, monkeypatch):
    from shared import provider_runtime
    from shared.provider_admission import ScopedProviderAdmission, AdmissionLimits, ProviderRequestContext
    limiter = ScopedProviderAdmission(redis_client, limits=AdmissionLimits(tenant_concurrency=1), namespace=uuid4().hex)
    context = ProviderRequestContext('tenant', 'app', 'teams', 'chat')
    adapters.source.messages = [message()]
    original = adapters.source.iter_message_pages
    waiting, release, occupied = asyncio.Event(), asyncio.Event(), asyncio.Event()
    async def hold():
        async with limiter.admit(context, wait_budget=0):
            occupied.set()
            await release.wait()
    async def pages(chat_id):
        async for page in original(chat_id):
            yield page
        if adapters.source.passes == 1:
            waiting.set()
            async with limiter.admit(context, wait_budget=0):
                pass
    adapters.source.iter_message_pages = pages
    slot_wait, wait_for_slot = asyncio.Event(), provider_runtime.wait_provider_concurrency
    async def watched(error, **kwargs):
        slot_wait.set()   # the capture was refused the held slot and now waits for it
        return await wait_for_slot(error, **kwargs)
    monkeypatch.setattr(provider_runtime, 'wait_provider_concurrency', watched)
    holder = asyncio.create_task(hold())
    await occupied.wait()
    capture = asyncio.create_task(run_capture(store, adapters))
    try:
        await asyncio.wait_for(waiting.wait(), 3)
        await asyncio.wait_for(slot_wait.wait(), 3)
        async def staged():   # the page's row is written beside the page walk, not before it
            while True:
                async with store.factory() as session:
                    if await session.scalar(select(func.count()).select_from(SnapshotItem)):
                        return
                await asyncio.sleep(.01)
        await asyncio.wait_for(staged(), 3)
        assert not capture.done()
        async with store.factory() as session:
            assert await session.scalar(select(func.count()).select_from(ChatCaptureAttempt)) == 1
            assert await session.scalar(select(func.count()).select_from(SnapshotItem)) == 1
        release.set()
        _, result = await asyncio.wait_for(capture, 5)
        assert result.outcome == 'complete'
        assert adapters.source.passes == 2
        async with store.factory() as session:
            assert await session.scalar(select(func.count()).select_from(ChatCaptureAttempt)) == 1
    finally:
        release.set()
        for task in (holder,capture):
            if not task.done(): task.cancel()
        await asyncio.gather(holder,capture,return_exceptions=True)


async def test_same_exact_file_version_across_messages_downloaded_once(store, adapters):
    adapters.source.messages = [dict(message(attached=True),id=f'message-{i}') for i in range(3)]
    _, result = await run_capture(store, adapters)
    assert result.outcome == 'complete' and result.item_count == 6
    assert adapters.source.downloads == 1
    assert len(adapters.storage.uploads) == 1


async def test_file_reuse_never_assumes_untagged_contents_unchanged(store, adapters):
    adapters.source.messages = [dict(message(attached=True),id=f'message-{i}') for i in range(2)]
    adapters.source.etag = adapters.source.ctag = None
    _, result = await run_capture(store, adapters)
    assert result.outcome == 'complete'
    assert adapters.source.downloads == 4


async def test_cached_file_still_checks_missing_stored_content(store, adapters, monkeypatch):
    # The scenario is ordered by call count (the second message runs after the first is
    # stored), so files are captured one at a time here.
    monkeypatch.setenv("CHAT_BINARY_CONCURRENCY", "1")
    adapters.source.messages = [dict(message(attached=True),id=f'message-{i}') for i in range(2)]
    original = adapters.source.resolve_file
    calls = 0
    async def resolve(url):
        nonlocal calls
        calls += 1
        if calls == 3:  # first download refresh is call2; next reference loses its blob
            adapters.storage.objects.clear()
        return await original(url)
    adapters.source.resolve_file = resolve
    _, result = await run_capture(store, adapters)
    assert result.outcome == 'partial'


async def test_card_attachment_with_volatile_graph_id_is_stable_across_passes(store, adapters):
    """Graph returns a fresh attachment id for Adaptive Card attachments on every read (seen on Divyansh's chats)."""
    def card(identity):
        return {"id": identity, "contentType": "application/vnd.microsoft.card.adaptive",
                "content": '{"type":"AdaptiveCard","body":[{"type":"TextBlock","text":"same card"}]}'}
    adapters.source.movement = lambda passes: [dict(message(), attachments=[card(f"volatile-{passes}")],
        body={"contentType": "html", "content": f'<attachment id="volatile-{passes}"></attachment>'})]
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and result.item_count == 2
    assert adapters.source.passes == 2


async def member_scope(store, chat_id, principal="principal-beta", scope_hash="b" * 64):
    from shared.chat_catalogue_identity import ChatCaptureScope
    from shared.models import Job, JobStatus, JobType, Resource, ResourceType, Snapshot
    resource, job, snapshot = uuid4(), uuid4(), uuid4()
    async with store.factory.begin() as session:
        session.add(Resource(id=resource, tenant_id=store.tenant, type=ResourceType.USER_CHATS,
            external_id=principal, display_name="Other synthetic principal",
            extra_data={"user_id": principal, "chat_inventory_format": 1}))
        await session.flush()
        session.add(Job(id=job, type=JobType.BACKUP, tenant_id=store.tenant, resource_id=resource,
            status=JobStatus.RUNNING))
        await session.flush()
        session.add(Snapshot(id=snapshot, resource_id=resource, job_id=job, backend_id=store.backend,
            extra_data={"chat_inventory_format": 1}))
    return ChatCaptureScope(snapshot, resource, store.tenant, chat_id, principal, scope_hash, store.backend)


def alpha_covers(principal, filter_hash):
    return principal == "principal-alpha" and filter_hash is None


async def derive(adapters, store, scope, covers=alpha_covers, **kwargs):
    return await adapters.capture.derive_shared_chat(scope=scope, session_factory=store.factory,
        folder_path="chats/Member view", covers=covers, **kwargs)


async def test_member_derives_fresh_complete_capture_without_source_or_storage_work(store, adapters):
    """Railway 2026-11-04: 628 of 1,259 chat captures repeated a chat another member had
    just captured (same 180 objects uploaded twice). Reads are app-level, so a member's
    copy derives from a fresh complete capture of the same chat."""
    adapters.source.messages = [message(attached=True), dict(message(hosted=True), id="with-image")]
    beta_scope = await member_scope(store, "chat-alpha")
    alpha_scope, alpha = await run_capture(store, adapters)
    reads = (adapters.source.passes, adapters.source.downloads, adapters.source.hosted_downloads)
    uploads = len(adapters.storage.uploads)
    beta = await derive(adapters, store, beta_scope)
    assert alpha.outcome == beta.outcome == "complete"
    assert beta.item_count == alpha.item_count == 4 and beta.uploaded_bytes == 0
    assert (adapters.source.passes, adapters.source.downloads, adapters.source.hosted_downloads) == reads
    assert len(adapters.storage.uploads) == uploads
    async with store.factory() as session:
        attempt = await session.scalar(select(ChatCaptureAttempt).where(
            ChatCaptureAttempt.snapshot_id == beta_scope.snapshot_id))
        links = await session.scalar(select(func.count()).select_from(SnapshotItem).where(
            SnapshotItem.snapshot_id == beta_scope.snapshot_id))
    assert attempt.state == "PUBLISHED" and links == 4
    assert any(entry.get("derived_from_principal") == "principal-alpha" for entry in attempt.evidence_history)


async def test_derived_copy_keeps_only_the_members_visible_history(store, adapters):
    old = dict(message(attached=True), id="old", createdDateTime="2025-01-01T00:00:00Z")
    new = dict(message(), id="new", createdDateTime="2026-06-01T00:00:00Z")
    adapters.source.messages = [old, new]
    beta_scope = await member_scope(store, "chat-alpha")
    alpha_scope, alpha = await run_capture(store, adapters)
    beta = await derive(adapters, store, beta_scope,
        exclude_message=lambda raw: raw.get("createdDateTime", "") < "2026-01-01", scope_filter_hash="f" * 64)
    assert alpha.item_count == 3 and beta.outcome == "complete" and beta.item_count == 1
    async with store.factory() as session:
        kept = set((await session.scalars(select(SnapshotItem.external_id).where(
            SnapshotItem.snapshot_id == beta_scope.snapshot_id))).all())
    assert len(kept) == 1 and all("old" not in key for key in kept)


def _link_rows(session, snapshot_id):
    columns = (SnapshotItem.external_id, SnapshotItem.parent_external_id, SnapshotItem.item_type, SnapshotItem.name,
               SnapshotItem.content_hash, SnapshotItem.content_checksum, SnapshotItem.content_size,
               SnapshotItem.blob_path, SnapshotItem.encryption_key_id, SnapshotItem.backup_version,
               SnapshotItem.backend_id, SnapshotItem.chat_version_id, SnapshotItem.extra_data, SnapshotItem.is_deleted)
    return session.execute(select(*columns).where(SnapshotItem.snapshot_id == snapshot_id)
                           .order_by(SnapshotItem.external_id))


async def test_member_copy_of_a_large_chat_is_one_bulk_copy(store, adapters, monkeypatch):
    """Railway 2026-11-05: copying the edited 3,955-message chat to the other member re-staged it
    200 rows per transaction (~25 transactions, ~1 min). Its rows already exist in the donor's
    publication; they are copied inside the database and the catalogue still checks them."""
    from shared import chat_catalogue as catalogue
    adapters.source.messages = [*_stamped_messages(150), dict(message(attached=True), id="with-file")]
    beta_scope = await member_scope(store, "chat-alpha")
    alpha_scope, alpha = await run_capture(store, adapters)
    calls, stage = [], catalogue.stage_versions

    async def counting(session, **kwargs):
        calls.append(len(kwargs["items"]))
        return await stage(session, **kwargs)

    monkeypatch.setattr(catalogue, "stage_versions", counting)
    beta = await derive(adapters, store, beta_scope)
    assert beta.outcome == "complete" and beta.item_count == alpha.item_count == 302 and calls == []
    async with store.factory() as session:
        assert (await _link_rows(session, beta_scope.snapshot_id)).all() == (await _link_rows(session, alpha_scope.snapshot_id)).all()
        folders = set((await session.scalars(select(SnapshotItem.folder_path).where(
            SnapshotItem.snapshot_id == beta_scope.snapshot_id))).all())
    assert folders == {"chats/Member view"}


async def test_member_copy_validates_the_staged_chat_once(store, adapters, monkeypatch):
    """The copy path validated every staged row, then publish validated them all again (two O(chat)
    passes inside one lease)."""
    from shared import chat_catalogue as catalogue
    adapters.source.messages = [message(attached=True), dict(message(hosted=True), id="with-image")]
    beta_scope = await member_scope(store, "chat-alpha")
    await run_capture(store, adapters)
    calls, staged = [], catalogue._staged

    async def counting(*args, **kwargs):
        calls.append(1)
        return await staged(*args, **kwargs)

    monkeypatch.setattr(catalogue, "_staged", counting)
    beta = await derive(adapters, store, beta_scope)
    assert beta.outcome == "complete" and beta.item_count == 4 and len(calls) == 1


async def test_member_copy_of_a_vanished_capture_is_rejected_not_published_empty(store, adapters):
    """The copy selects the donor's entries inside the database: a donor inventory gone by then (its
    snapshot deleted) must send the member to Graph, never publish an empty COMPLETE chat."""
    adapters.source.messages = [message()]
    beta_scope = await member_scope(store, "chat-alpha")
    alpha_scope, _ = await run_capture(store, adapters)
    for source_snapshot_id in (alpha_scope.snapshot_id, None):   # database copy, then page-by-page staging
        result = await adapters.capture._publish_copy(scope=beta_scope, session_factory=store.factory,
            inventory_id=uuid4(), folder_path="chats/Member view", exclude_message=None, scope_filter_hash=None,
            provenance={}, label="chat_test_copy", source_snapshot_id=source_snapshot_id)
        assert result is None
    async with store.factory() as session:
        assert await session.get(SnapshotChatInventory, (beta_scope.snapshot_id, beta_scope.chat_id)) is None


async def _member_copy_peak(store, adapters, count, donor_rows):
    import gc
    import tracemalloc
    from sqlalchemy import delete
    chat = f"chat-{count}"
    beta_scope = await member_scope(store, chat, principal=f"principal-beta-{count}")
    alpha_scope = replace(await store.new_scope(), chat_id=chat)
    items = [_fixture.message(f"m{i}", graph_id=f"m{i}") for i in range(count)]
    from shared.chat_catalogue_identity import source_inventory_fingerprint
    from shared.config import settings
    version = settings.CHAT_OBSERVATION_HASH_VERSION
    lease = await store.begin(alpha_scope, observation_hash_version=version)
    for start in range(0, count, 200):
        await store.stage(lease, items[start:start + 200])
    fingerprint = source_inventory_fingerprint(scope=alpha_scope, items=items, observation_hash_version=version)
    await store.observe(alpha_scope, lease, items, started_at=datetime.now(timezone.utc), observation_hash_version=version,
                        membership_sha256=fingerprint, reconciliation_sha256=fingerprint)
    assert (await store.publish(lease)).outcome == "complete"
    if donor_rows == "gone":
        async with store.factory.begin() as session:
            await session.execute(delete(SnapshotItem).where(SnapshotItem.snapshot_id == alpha_scope.snapshot_id))
    del items
    gc.collect()
    tracemalloc.start()
    try:
        beta = await derive(adapters, store, beta_scope, exclude_message=lambda raw: raw["id"] == "m7",
                            scope_filter_hash="f" * 64)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert beta.outcome == "complete" and beta.item_count == count - 1
    return peak


@pytest.mark.parametrize("donor_rows", ["kept", "gone"])
async def test_member_copy_memory_does_not_grow_with_the_donor_chat(store, adapters, donor_rows):
    """The copy loaded every donor message payload (~8.8 KB per item; out of memory at ~5x once every
    member's chats are backed up) instead of streaming them through the visibility filter."""
    small = await _member_copy_peak(store, adapters, 1000, donor_rows)
    large = await _member_copy_peak(store, adapters, 4000, donor_rows)
    assert large < 1.5 * small, f"peak {small / 1024:.0f} KiB for 1k items, {large / 1024:.0f} KiB for 4k"
def _wide_messages(count, width):
    return [{"id": f"w{i}", "createdDateTime": f"{2025 + i % 2}-06-01T00:00:00Z",
             "body": {"content": f"{i:06d}" + "x" * width}, "attachments": []} for i in range(count)]


async def _peak(awaitable):
    import tracemalloc
    tracemalloc.start()
    try:
        result = await awaitable
        return result, tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


@pytest.mark.parametrize("bulk", [True, False])
async def test_member_copy_streams_the_donor_inventory(store, adapters, monkeypatch, bulk):
    """A member's copy held the donor's whole inventory, payloads included, in memory (~15-19 KB per
    item: 0.8-1.4 GB for TM's biggest chat, several in parallel). It streams the rows, also when the
    database copy is refused and the rows are staged in batches; the published membership is still
    the fingerprint of exactly the member's visible messages."""
    from shared import chat_catalogue as catalogue
    from shared.chat_catalogue_identity import source_inventory_fingerprint
    from shared.config import settings
    from shared.models import ChatInventoryItem
    count, width = 2000, 16384
    adapters.source.messages = _wide_messages(count, width)
    beta_scope = await member_scope(store, "chat-alpha")
    _, alpha = await run_capture(store, adapters)
    assert alpha.outcome == "complete" and alpha.item_count == count
    if not bulk:
        async def refused(session, **kwargs):
            return None   # refused (copy_versions contract)
        monkeypatch.setattr(catalogue, "copy_versions", refused)
    beta, peak = await _peak(derive(adapters, store, beta_scope,
        exclude_message=lambda raw: raw.get("createdDateTime", "") < "2026-01-01", scope_filter_hash="f" * 64))
    assert beta.outcome == "complete" and beta.item_count == count // 2
    assert peak < count * width / 2, peak
    async with store.factory() as session:
        membership = await session.scalar(select(ChatInventory.membership_sha256).where(ChatInventory.id == beta.inventory_id))
        kept = [catalogue._captured(v) for v in (await session.scalars(select(ChatItemVersion).join(
            ChatInventoryItem, ChatInventoryItem.version_id == ChatItemVersion.id).where(
            ChatInventoryItem.inventory_id == alpha.inventory_id))).all() if v.payload["createdDateTime"] >= "2026"]
    assert membership == source_inventory_fingerprint(scope=beta_scope, items=kept,
                                                      observation_hash_version=settings.CHAT_OBSERVATION_HASH_VERSION)


async def test_member_copy_still_stages_when_the_donor_rows_are_gone(store, adapters):
    from sqlalchemy import delete
    adapters.source.messages = [message(attached=True), dict(message(hosted=True), id="with-image")]
    beta_scope = await member_scope(store, "chat-alpha")
    alpha_scope, _ = await run_capture(store, adapters)
    async with store.factory.begin() as session:
        await session.execute(delete(SnapshotItem).where(SnapshotItem.snapshot_id == alpha_scope.snapshot_id))
    beta = await derive(adapters, store, beta_scope)
    assert beta.outcome == "complete" and beta.item_count == 4


async def test_stale_or_non_covering_capture_is_not_a_donor(store, adapters):
    adapters.source.messages = [message()]
    beta_scope = await member_scope(store, "chat-alpha")
    await run_capture(store, adapters)
    assert await derive(adapters, store, beta_scope, covers=lambda principal, filter_hash: False) is None
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_capture_attempts SET created_at = created_at - interval '3 hours'"))
    assert await derive(adapters, store, beta_scope) is None


async def test_capture_read_before_this_run_started_is_not_a_donor(store, adapters):
    """Railway 2026-11-04: in the 13:52 full run, 55 chat copies came from the 11:56 run's
    captures (read up to 25 min before the run began), so those backups missed messages sent
    in between. Only data read after this member's run started is shared."""
    adapters.source.messages = [message()]
    await run_capture(store, adapters)
    beta_scope = await member_scope(store, "chat-alpha")
    assert await derive(adapters, store, beta_scope) is None


async def test_copy_of_data_read_before_this_run_is_not_a_donor(store, adapters):
    """A copy is made later than the data it holds was read; its read time decides."""
    gamma_scope = await member_scope(store, "chat-alpha", principal="principal-gamma", scope_hash="c" * 64)
    adapters.source.messages = [message()]
    await run_capture(store, adapters)
    beta_scope = await member_scope(store, "chat-alpha")
    assert (await derive(adapters, store, gamma_scope)).outcome == "complete"
    assert await derive(adapters, store, beta_scope,
        covers=lambda principal, filter_hash: principal in ("principal-alpha", "principal-gamma")) is None


async def test_long_run_still_shares_a_capture_made_hours_after_it_started(store, adapters):
    beta_scope = await member_scope(store, "chat-alpha")
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE jobs SET created_at = created_at - interval '3 hours'"))
        await session.execute(text("UPDATE snapshots SET started_at = started_at - interval '3 hours'"))
    adapters.source.messages = [message()]
    await run_capture(store, adapters)
    assert (await derive(adapters, store, beta_scope)).outcome == "complete"


async def test_copy_keeps_every_message_and_file_after_the_capturers_backup_is_deleted(store, adapters):
    """Amit 2026-11-05: members who copied another member's capture must keep all their
    messages and files when that member's backup is later deleted."""
    from sqlalchemy import delete
    from shared.chat_catalogue_gc import collect_chat_catalogue
    from shared.models import Snapshot

    class Deletes:
        def __init__(self):
            self.paths = []

        def get_store_by_id(self, backend):
            return self

        async def delete(self, container, path):
            self.paths.append(path)

    async def delete_backup(scope):
        async with store.factory.begin() as session:
            await session.execute(delete(SnapshotItem).where(SnapshotItem.snapshot_id == scope.snapshot_id))
            await session.execute(delete(Snapshot).where(Snapshot.id == scope.snapshot_id))

    adapters.source.messages = [message(attached=True), dict(message(hosted=True), id="with-image")]
    beta_scope = await member_scope(store, "chat-alpha")
    alpha_scope, _ = await run_capture(store, adapters)
    beta = await derive(adapters, store, beta_scope)
    await delete_backup(alpha_scope)
    storage = Deletes()
    await collect_chat_catalogue(session_factory=store.factory, storage=storage, limit=100)
    async with store.factory() as session:
        kept = (await session.scalars(select(SnapshotItem).where(SnapshotItem.snapshot_id == beta_scope.snapshot_id))).all()
        objects = (await session.scalars(select(ChatBlobObject.state))).all()
    assert storage.paths == [] and len(kept) == beta.item_count == 4
    assert objects and set(objects) == {"LIVE"}
    await delete_backup(beta_scope)                      # the collector does delete them once nobody has them
    await collect_chat_catalogue(session_factory=store.factory, storage=storage, limit=100)
    assert len(storage.paths) == len(objects)


async def test_member_waits_instead_of_duplicating_an_active_capture(store, adapters):
    from shared import chat_catalogue as catalogue
    beta_scope = await member_scope(store, "chat-alpha")
    alpha_scope = await store.new_scope()
    async with store.factory.begin() as session:
        await catalogue.begin_capture(session, scope=alpha_scope)
    assert await derive(adapters, store, beta_scope) is adapters.capture.SHARED_CAPTURE_BUSY


async def test_retired_donor_object_falls_back_to_a_normal_capture(store, adapters, monkeypatch):
    adapters.source.messages = [message(attached=True)]
    beta_scope = await member_scope(store, "chat-alpha")
    await run_capture(store, adapters)
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_blob_objects SET state = 'DELETING'"))
    assert await derive(adapters, store, beta_scope) is None
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_blob_objects SET state = 'LIVE'"))
        assert await session.scalar(select(func.count()).select_from(SnapshotItem).where(
            SnapshotItem.snapshot_id == beta_scope.snapshot_id)) == 0
    adapters.source.permission_scope_hash = "b" * 64

    @asynccontextmanager
    async def pinned(base, *, principal_id):
        yield adapters.source

    monkeypatch.setattr(adapters.capture, "pinned_chat_source", pinned)
    beta = await adapters.capture.capture_chat_inventory(scope=beta_scope, graph_client=object(),
        storage=adapters.storage, session_factory=store.factory)
    assert beta.outcome == "complete"


async def reuse(adapters, store, scope, **kwargs):
    return await adapters.capture.reuse_unchanged_chat(scope=scope, graph_client=object(),
        session_factory=store.factory, folder_path="chats/Captured topic", **kwargs)


async def test_unchanged_chat_reuses_its_last_complete_inventory_without_listing(store, adapters, monkeypatch):
    """Codex 2026-11-04: an incremental re-read every message page of every chat. A chat whose
    newest modification predates the last complete capture reuses that capture (one request)."""
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    adapters.source.messages = [message(attached=True)]
    first_scope, first = await run_capture(store, adapters)
    adapters.source.latest_change = datetime(2020, 1, 1, tzinfo=timezone.utc)
    passes, downloads = adapters.source.passes, adapters.source.downloads
    second_scope = replace(await store.new_scope(), chat_id=first_scope.chat_id)
    second = await reuse(adapters, store, second_scope)
    assert first.outcome == second.outcome == "complete" and second.item_count == first.item_count == 2
    assert (adapters.source.passes, adapters.source.downloads, adapters.source.change_checks) == (passes, downloads, 1)
    async with store.factory() as session:
        attempt = await session.scalar(select(ChatCaptureAttempt).where(
            ChatCaptureAttempt.snapshot_id == second_scope.snapshot_id))
    assert any("reused_unchanged_from_attempt" in entry for entry in attempt.evidence_history)


async def chat_rows(store, snapshot_id):
    async with store.factory() as session:
        return sorted((r.external_id, r.chat_version_id, r.item_type, r.parent_external_id, r.blob_path, r.folder_path)
                      for r in (await session.scalars(select(SnapshotItem).where(SnapshotItem.snapshot_id == snapshot_id))).all())


async def test_unchanged_chat_links_its_complete_inventory_without_restaging(store, adapters, monkeypatch):
    """Railway 2026-11-05 incremental: every unchanged chat re-staged all its items (payloads loaded
    into the worker, re-hashed and written back 200 at a time): median 5.8 s per chat, 1,115 chats,
    most of a 25-minute run. The unchanged inventory is linked and its rows copied in the database."""
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    adapters.source.messages = [message(attached=True)]
    first_scope, first = await run_capture(store, adapters)
    adapters.source.latest_change = datetime(2020, 1, 1, tzinfo=timezone.utc)

    async def no_staging(*args, **kwargs):
        raise AssertionError("an unchanged chat must not be re-staged")
    monkeypatch.setattr(adapters.capture.catalogue, "stage_versions", no_staging)
    renamed = "chats/Renamed topic"
    previous, previous_result = first_scope, first
    for _ in range(2):  # a linked copy can itself be reused by the next incremental
        scope = replace(await store.new_scope(), chat_id=first_scope.chat_id)
        result = await adapters.capture.reuse_unchanged_chat(scope=scope, graph_client=object(),
            session_factory=store.factory, folder_path=renamed)
        assert result.outcome == "complete" and result.inventory_id == first.inventory_id
        assert result.item_count == previous_result.item_count == 2
        before, after = await chat_rows(store, previous.snapshot_id), await chat_rows(store, scope.snapshot_id)
        assert [row[:5] for row in after] == [row[:5] for row in before] and {row[5] for row in after} == {renamed}
        async with store.factory() as session:
            attempt = await session.scalar(select(ChatCaptureAttempt).where(ChatCaptureAttempt.snapshot_id == scope.snapshot_id))
            assert attempt.state == "PUBLISHED" and attempt.reused_inventory and attempt.staged_inventory_id == first.inventory_id
            assert any("reused_unchanged_from_attempt" in entry for entry in attempt.evidence_history)
            assert await session.scalar(select(func.count()).select_from(ChatInventory).where(
                ChatInventory.chat_id == first_scope.chat_id, ChatInventory.id != first.inventory_id)) == 0
        previous, previous_result = scope, result


async def test_unchanged_chat_whose_earlier_rows_are_gone_is_restaged(store, adapters, monkeypatch):
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    adapters.source.messages = [message(attached=True)]
    first_scope, first = await run_capture(store, adapters)
    adapters.source.latest_change = datetime(2020, 1, 1, tzinfo=timezone.utc)
    async with store.factory.begin() as session:
        await session.execute(SnapshotItem.__table__.delete().where(SnapshotItem.snapshot_id == first_scope.snapshot_id))
    scope = replace(await store.new_scope(), chat_id=first_scope.chat_id)
    result = await reuse(adapters, store, scope)
    assert result.outcome == "complete" and result.item_count == 2 and len(await chat_rows(store, scope.snapshot_id)) == 2


async def _captured_with_recent_edit(store, adapters):
    """A chat whose newest change (an edit 4 minutes ago) happened before its capture started."""
    edited = datetime.now(timezone.utc) - timedelta(minutes=4)
    adapters.source.messages = [dict(message("edited"), lastModifiedDateTime=edited.strftime("%Y-%m-%dT%H:%M:%S.") +
                                     f"{edited.microsecond // 1000:03d}Z")]
    first_scope, first = await run_capture(store, adapters)
    return first_scope, first, edited.replace(microsecond=edited.microsecond // 1000 * 1000)


async def test_change_already_in_the_last_read_does_not_reread_the_chat(store, adapters, monkeypatch):
    """Railway 2026-11-05 incremental #8: an edit made 4 minutes before the last read started fell in
    the 15-minute safety margin, so the next, unchanged run re-read the 3,955-message chat (6 min).
    The newest change is a version that read already stored: nothing is newer, so it is reused."""
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    first_scope, first, edited = await _captured_with_recent_edit(store, adapters)
    adapters.source.latest_change = edited
    passes = adapters.source.passes
    scope = replace(await store.new_scope(), chat_id=first_scope.chat_id)
    result = await reuse(adapters, store, scope)
    assert result is not None and result.outcome == "complete" and adapters.source.passes == passes


async def test_newest_change_not_in_the_last_read_still_rereads_the_chat(store, adapters, monkeypatch):
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    first_scope, _, edited = await _captured_with_recent_edit(store, adapters)
    scope = replace(await store.new_scope(), chat_id=first_scope.chat_id)
    adapters.source.latest_change = edited + timedelta(seconds=30)     # another change, before the read, not stored
    assert await reuse(adapters, store, scope) is None
    adapters.source.latest_change = datetime.now(timezone.utc)         # changed after the read began
    assert await reuse(adapters, store, scope) is None


async def test_bulk_link_also_reuses_a_change_already_read(store, adapters, monkeypatch):
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    first_scope, first, edited = await _captured_with_recent_edit(store, adapters)
    scope = replace(await store.new_scope(), chat_id=first_scope.chat_id)

    async def probe(chat_id):
        return edited
    linked = await adapters.capture.link_unchanged_chats(scopes={scope.chat_id: scope}, folders={scope.chat_id: "chats/x"},
        filter_hashes={}, session_factory=store.factory, source_snapshot_id=first_scope.snapshot_id, latest_change=probe)
    assert linked == {scope.chat_id}


# asyncpg/Postgres cap a statement at 32,767 bind parameters; one per chat failed every incremental of a
# user with more unchanged chats than that, before the capture loop (scale check CHATPATH[0]).
OVER_BIND_LIMIT = [f"19:absent-{i}@thread.v2" for i in range(32_800)]


async def test_bulk_link_of_more_chats_than_the_bind_limit(store, adapters, monkeypatch):
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    first_scope, first, edited = await _captured_with_recent_edit(store, adapters)
    scope = replace(await store.new_scope(), chat_id=first_scope.chat_id)
    scopes = {scope.chat_id: scope, **{cid: replace(scope, chat_id=cid) for cid in OVER_BIND_LIMIT}}

    async def probe(chat_id):
        return edited
    linked = await adapters.capture.link_unchanged_chats(scopes=scopes, folders=dict.fromkeys(scopes, "chats/x"),
        filter_hashes={}, session_factory=store.factory, source_snapshot_id=first_scope.snapshot_id, latest_change=probe)
    assert linked == {scope.chat_id}


async def test_bulk_publish_of_more_chats_than_the_bind_limit(store, adapters):
    first_scope, first, _ = await _captured_with_recent_edit(store, adapters)
    scope = replace(await store.new_scope(), chat_id=first_scope.chat_id)
    async with store.factory() as session:
        evidence = (await session.scalar(select(ChatCaptureAttempt).where(
            ChatCaptureAttempt.snapshot_id == first_scope.snapshot_id))).evidence
    scopes = {scope.chat_id: scope, **{cid: replace(scope, chat_id=cid) for cid in OVER_BIND_LIMIT}}
    links = {scope.chat_id: (first.inventory_id, evidence, []), **{cid: (uuid4(), evidence, []) for cid in OVER_BIND_LIMIT}}
    async with store.factory.begin() as session:   # absent chats' inventories do not exist: left for the per-chat path
        linked = await adapters.capture.catalogue.publish_unchanged_inventories(session, scopes=scopes, links=links,
            folders=dict.fromkeys(scopes, "chats/x"), source_snapshot_id=first_scope.snapshot_id)
    assert linked == {scope.chat_id}


async def test_changed_stale_or_disabled_chat_is_captured_normally(store, adapters, monkeypatch):
    adapters.source.messages = [message()]
    first_scope, _ = await run_capture(store, adapters)
    scope = replace(await store.new_scope(), chat_id=first_scope.chat_id)
    adapters.source.latest_change = datetime(2020, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "false")
    assert await reuse(adapters, store, scope) is None                      # kill switch
    monkeypatch.delenv("CHAT_INCREMENTAL_REUSE")                            # production default: on
    adapters.source.latest_change = datetime.now(timezone.utc)
    assert await reuse(adapters, store, scope) is None                      # a message changed
    adapters.source.latest_change = datetime(2020, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "0")
    checks = adapters.source.change_checks
    assert await reuse(adapters, store, scope) is None                      # due for a full reconciliation
    assert adapters.source.change_checks == checks
    monkeypatch.delenv("CHAT_INCREMENTAL_RECONCILE_HOURS")
    assert (await reuse(adapters, store, scope)).outcome == "complete"      # unchanged: reused by default


async def test_reuse_requires_the_same_capture_scope(store, adapters, monkeypatch):
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    adapters.source.messages = [message()]
    first_scope, _ = await run_capture(store, adapters)
    adapters.source.latest_change = datetime(2020, 1, 1, tzinfo=timezone.utc)
    other = replace(await store.new_scope(), chat_id=first_scope.chat_id, permission_scope_hash="c" * 64)
    assert await reuse(adapters, store, other) is None


async def test_second_pass_does_not_retry_content_the_first_pass_found_unavailable(store, adapters):
    """Railway 2026-11-04: a meeting chat with ~100 hosted videos answering 500 spent ~25 s of
    retries per item in BOTH observation passes (55+ min for one chat). The second pass
    re-observes membership; content pass 1 already found unavailable is not fetched again."""
    from shared.chat_capture_graph import ChatGraphError
    from shared.chat_catalogue_identity import SOURCE_UNAVAILABLE_FIELD
    adapters.source.messages = [message(hosted=True, hosted_id=VIDEO)]
    adapters.source.hosted_error = ChatGraphError("Graph capture hosted_content failed with HTTP 500", status_code=500)
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and result.item_count == 2
    assert adapters.source.hosted_downloads == 1


async def test_an_image_still_answering_500_is_a_failure_read_again_next_run(store, adapters):
    """F-P1-3: only a hosted video's 500 is Microsoft's final answer. An image or audio item that still
    answers 5xx after the retries is not memoised unavailable: the chat is PARTIAL and the next read
    fetches it again."""
    from shared.chat_capture_graph import ChatGraphError
    adapters.source.messages = [message(hosted=True)]
    adapters.source.hosted_error = ChatGraphError("Graph capture hosted_content failed with HTTP 500", status_code=500)
    _, result = await run_capture(store, adapters)
    assert result.outcome == "partial"
    fetched = adapters.source.hosted_downloads
    adapters.source.hosted_error = None
    _, again = await run_capture(store, adapters)
    assert again.outcome == "complete" and adapters.source.hosted_downloads > fetched


async def test_daily_schedule_reuses_an_unchanged_chat_and_reconciles_weekly(store, adapters, monkeypatch):
    """A once-a-day SLA finds the last full read ~24 h old; reuse must still apply until the chat's
    own point in the week (a hash of its id spreads a user's chats over the week). A full check is
    due at the latest once the last full read is a week old."""
    monkeypatch.delenv("CHAT_INCREMENTAL_RECONCILE_HOURS", raising=False)
    adapters.source.messages = [message()]
    first_scope, _ = await run_capture(store, adapters)
    adapters.source.latest_change = datetime(2020, 1, 1, tzinfo=timezone.utc)

    async def age(hours):  # every capture of the chat, including reused copies' provenance
        when = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
        async with store.factory.begin() as session:
            for attempt in (await session.scalars(select(ChatCaptureAttempt).where(
                    ChatCaptureAttempt.chat_id == first_scope.chat_id))).all():
                if attempt.evidence:
                    attempt.evidence = {**attempt.evidence, "started_at": when}
                attempt.evidence_history = [
                    {**e, "source_observed_at": when, "full_observed_at": when} if isinstance(e, dict) and "source_observed_at" in e else e
                    for e in attempt.evidence_history or []]

    now = datetime.now(timezone.utc)
    await age(next(h for h in range(48, -1, -1)       # up to two days, before the chat's weekly point
                   if not adapters.capture._reconcile_due(first_scope.chat_id, now - timedelta(hours=h), None, now)))
    daily = replace(await store.new_scope(), chat_id=first_scope.chat_id)
    assert (await reuse(adapters, store, daily)).outcome == "complete"
    await age(8 * 24)
    weekly = replace(await store.new_scope(), chat_id=first_scope.chat_id)
    assert await reuse(adapters, store, weekly) is None


def hosted_message(n):
    value = message(hosted=True)
    value["id"] = f"message-{n}"
    value["_hosted"] = [{"id": f"image-{n}", "contentType": "image/png"}]
    value["body"]["content"] = value["body"]["content"].replace("messages/message/", f"messages/message-{n}/").replace("hostedContents/image/", f"hostedContents/image-{n}/")
    return value


async def test_one_chat_downloads_its_images_in_parallel_up_to_the_limit(store, adapters, monkeypatch):
    """Railway 2026-11-04: a chat's files and images were captured one after another
    (101 binaries took ~1,091 of a 1,374 s capture); a bounded pool keeps memory flat."""
    monkeypatch.setenv("CHAT_BINARY_CONCURRENCY", "4")
    adapters.source.messages = [hosted_message(n) for n in range(10)]
    adapters.source.hosted_delay = 0.05
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and result.item_count == 20
    assert adapters.source.hosted_peak == 4


async def test_parallel_capture_publishes_the_same_inventory_as_one_at_a_time(store, adapters, monkeypatch):
    adapters.source.messages = [hosted_message(n) for n in range(10)] + [dict(message(attached=True), id="with-file")]
    monkeypatch.setenv("CHAT_BINARY_CONCURRENCY", "1")
    _, serial = await run_capture(store, adapters)
    monkeypatch.setenv("CHAT_BINARY_CONCURRENCY", "6")
    _, parallel = await run_capture(store, adapters)
    assert serial.outcome == parallel.outcome == "complete"
    async with store.factory() as session:
        hashes = [
            await session.scalar(select(ChatInventory.membership_sha256).where(ChatInventory.id == r.inventory_id))
            for r in (serial, parallel)]
    assert serial.item_count == parallel.item_count and hashes[0] == hashes[1]


async def test_reused_children_are_staged_in_batches_not_one_transaction_each(store, adapters, monkeypatch):
    """Railway 2026-11-05: re-reading a 1,369-message chat after one edit took 5.8 min. Each reused
    image/file was staged in its own transaction, and every staging locks the capture's inventory
    row, so 8 parallel children queued on it (median 4.8 s per child)."""
    from shared import chat_catalogue
    messages = []
    for i in range(5):
        stamped = dict(message(hosted=True), id=f"message-{i}", lastModifiedDateTime="2026-11-01T10:00:00Z", etag=f"17800000000{i}")
        stamped["_hosted"] = [{"id": f"image-{i}", "contentType": "image/png"}]
        stamped["body"] = {"contentType": "html", "content": f'<img src="https://graph.microsoft.com/v1.0/chats/chat/messages/message-{i}/hostedContents/image-{i}/$value">'}
        messages.append(stamped)
    adapters.source.messages = messages
    _, first = await run_capture(store, adapters)
    assert first.outcome == "complete" and adapters.source.hosted_downloads == 5
    batches = []
    original = chat_catalogue.stage_versions

    async def counted(session, *, lease, items):
        batches.append([item.item_type for item in items])
        return await original(session, lease=lease, items=items)
    monkeypatch.setattr(chat_catalogue, "stage_versions", counted)
    _, second = await run_capture(store, adapters)
    assert second.outcome == "complete" and adapters.source.hosted_downloads == 5
    single_child = [b for b in batches if b == ["CHAT_HOSTED_CONTENT"]]
    assert single_child == [] and sum(b.count("CHAT_HOSTED_CONTENT") for b in batches) == 5


def _file_changes_at_pass_two(source, *, message_too=False):
    def moving(n):
        if n == 2:
            source.data, source.etag, source.ctag = b"new PDF version", "etag-v2", "ctag-v2"
        if message_too and n == 2:
            return [message("edited between passes", attached=True)]
        return [message(attached=True)] if not message_too or n != 2 else source.messages
    source.movement = moving


async def test_file_changed_between_passes_refetches_only_that_file(store, adapters):
    """Railway 2026-11-05: an .xlsx attached in a 3,955-message chat was edited while the chat was
    read; pass 2 saw the new file version and the whole chat (12.5 min) was read again. Only the
    changed file is fetched again, and it must match what pass 2 saw."""
    import hashlib
    adapters.source.messages = [message(attached=True)]
    _file_changes_at_pass_two(adapters.source)
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and adapters.source.passes == 2
    async with store.factory() as session:
        stored = await session.scalar(select(SnapshotItem.content_hash).where(
            SnapshotItem.snapshot_id == scope.snapshot_id, SnapshotItem.item_type == "CHAT_ATTACHMENT"))
    assert stored == hashlib.sha256(b"new PDF version").hexdigest()


async def test_message_and_file_changed_between_passes_still_rereads_the_chat(store, adapters):
    adapters.source.messages = [message(attached=True)]
    _file_changes_at_pass_two(adapters.source, message_too=True)
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and adapters.source.passes == 4


def _stamped_messages(count):
    values = []
    for i in range(count):
        value = dict(message(hosted=True), id=f"m{i}", lastModifiedDateTime="2026-11-01T10:00:00Z", etag=f"e{i}")
        value["_hosted"] = [{"id": f"img{i}", "contentType": "image/png"}]
        value["body"] = {"contentType": "html", "content": f'<img src="https://graph.microsoft.com/v1.0/chats/chat/messages/m{i}/hostedContents/img{i}/$value">'}
        values.append(value)
    return values


async def test_a_reread_stages_each_page_in_one_transaction(store, adapters, monkeypatch):
    """Railway 2026-11-05: pass 1 of a 3,955-message chat ran 7.3 s/page against 2.1 s in pass 2.
    Each page staged its messages and then its reused children in two transactions, each first
    re-validating the whole capture fence (~14 statements at 62 ms). Children now ride along
    with the next page's messages."""
    from shared import chat_catalogue
    adapters.source.messages = _stamped_messages(150)   # 3 pages
    await run_capture(store, adapters)
    calls = []
    original = chat_catalogue.stage_versions

    async def counted(session, *, lease, items):
        calls.append(len(items))
        return await original(session, lease=lease, items=items)
    monkeypatch.setattr(chat_catalogue, "stage_versions", counted)
    adapters.source.messages[75]["etag"] = "edited"          # forces a full two-pass re-read
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and result.item_count == 300
    assert len(calls) <= 3 + 1


async def test_next_page_is_fetched_while_this_page_is_staged(store, adapters, monkeypatch):
    from shared import chat_catalogue
    adapters.source.messages = _stamped_messages(100)   # 2 pages
    events = []
    original_pages = adapters.source.iter_message_pages

    async def pages(chat_id):
        number = 0
        async for page in original_pages(chat_id):
            number += 1
            events.append(f"fetched {number}")
            yield page
    monkeypatch.setattr(adapters.source, "iter_message_pages", pages)
    original = chat_catalogue.stage_versions

    async def staged(session, *, lease, items):
        result = await original(session, lease=lease, items=items)
        events.append("staged")
        return result
    monkeypatch.setattr(chat_catalogue, "stage_versions", staged)
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete"
    assert events.index("fetched 2") < events.index("staged")


async def test_unchanged_messages_do_not_list_their_images_again(store, adapters):
    """Railway 2026-11-05: re-reading a 3,955-message chat asked Microsoft for 77 image lists per
    pass (1 request/s per chat). Hosted images only change with their message, so a message whose
    etag and lastModifiedDateTime match its stored version reuses the stored list."""
    adapters.source.messages = _stamped_messages(100)
    await run_capture(store, adapters)
    before = adapters.source.hosted_lists
    adapters.source.messages[40]["etag"] = "edited"
    adapters.source.messages[40]["lastModifiedDateTime"] = "2026-11-02T10:00:00Z"
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and result.item_count == 200
    assert adapters.source.hosted_lists - before == 2   # only the edited message, once per pass


async def _two_chat_backup(store, adapters):
    """One USER_CHATS backup holding two complete chats, then marked COMPLETED."""
    from shared.models import Snapshot, SnapshotStatus
    adapters.source.messages = [message(attached=True)]
    first = await store.new_scope()
    for chat in ("chat-alpha", "chat-beta"):
        await adapters.capture.capture_chat_inventory(scope=replace(first, chat_id=chat), graph_client=object(),
            storage=adapters.storage, session_factory=store.factory, folder_path=f"chats/{chat}")
    async with store.factory.begin() as session:
        backup = await session.get(Snapshot, first.snapshot_id)
        backup.status = SnapshotStatus.COMPLETED
        backup.extra_data = {**(backup.extra_data or {}),   # as the catalogue finalize records it
                             "chat_catalogue_scopes": {"resource": {"complete": True, "external_tenant_chats": []}}}
    return first


async def _link_all(adapters, store, first, scope, *, folders=None):
    async def probe(chat_id):
        return datetime(2020, 1, 1, tzinfo=timezone.utc)
    chats = ("chat-alpha", "chat-beta")
    return await adapters.capture.link_unchanged_chats(scopes={c: replace(scope, chat_id=c) for c in chats},
        folders=folders or {c: f"chats/{c}" for c in chats}, filter_hashes={}, session_factory=store.factory,
        source_snapshot_id=first.snapshot_id, latest_change=probe, whole_snapshot=True, external_chats=set())


async def test_backup_whose_every_chat_is_unchanged_points_at_the_prior(store, adapters, monkeypatch):
    """Every incremental copied each unchanged chat's rows (203,780 rows for 10 users per run). When
    every chat of the backup is unchanged and identical to the prior backup's (same chats, inventories,
    folders), the backup points at it; chat reads, selection and counts follow the pointer."""
    from shared.models import Snapshot, SnapshotChatInventory
    from shared.chat_catalogue_entry import catalogue_snapshot_result
    from shared.chat_presentation import chat_message_statement
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    first = await _two_chat_backup(store, adapters)
    scope = await store.new_scope()
    assert await _link_all(adapters, store, first, scope) == {"chat-alpha", "chat-beta"}
    async with store.factory() as session:
        pointer = await session.get(Snapshot, scope.snapshot_id)
        assert (pointer.reuse_of_snapshot_id, pointer.reuse_chain_root_id) == (first.snapshot_id, first.snapshot_id)
        assert await session.scalar(select(func.count()).select_from(SnapshotItem).where(SnapshotItem.snapshot_id == scope.snapshot_id)) == 0
        assert await session.scalar(select(func.count()).select_from(SnapshotChatInventory).where(SnapshotChatInventory.snapshot_id == scope.snapshot_id)) == 0
        original = await catalogue_snapshot_result(session, first.snapshot_id, force_recount=True)
        counts = await catalogue_snapshot_result(session, scope.snapshot_id, force_recount=True)
        assert (counts["item_count"], counts["bytes_total"], counts["new_item_count"], counts["bytes_added"]) == (
            original["item_count"], original["bytes_total"], 0, 0)
        statement = await chat_message_statement(session, snapshot_ids=[str(scope.snapshot_id)], chat_id="chat-alpha")
        assert {row.snapshot_id for row in (await session.scalars(statement)).all()} == {first.snapshot_id}


async def test_renamed_chat_folder_copies_rows_instead_of_pointing(store, adapters, monkeypatch):
    from shared.models import Snapshot
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    first = await _two_chat_backup(store, adapters)
    scope = await store.new_scope()
    renamed = {"chat-alpha": "chats/Renamed", "chat-beta": "chats/chat-beta"}
    assert await _link_all(adapters, store, first, scope, folders=renamed) == {"chat-alpha", "chat-beta"}
    async with store.factory() as session:
        assert (await session.get(Snapshot, scope.snapshot_id)).reuse_of_snapshot_id is None
    assert {row[5] for row in await chat_rows(store, scope.snapshot_id)} == {"chats/Renamed", "chats/chat-beta"}


async def test_backup_holding_a_suspended_capture_does_not_point_at_the_prior(store, adapters, monkeypatch):
    """A resumable capture keeps its staged rows in the backup (finding D[6]); a pointer would hide them."""
    from shared.models import ChatCaptureAttempt, Snapshot
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    first = await _two_chat_backup(store, adapters)
    scope = await store.new_scope()
    from test_chat_catalogue_postgres import message as staged_message
    lease = await store.begin(replace(scope, chat_id="chat-gamma"))
    await store.stage(lease, [staged_message()])
    async with store.factory.begin() as session:
        attempt = await session.get(ChatCaptureAttempt, lease.attempt_id)
        attempt.state, attempt.failure_reason = "SUPERSEDED", "resumable"
    assert await _link_all(adapters, store, first, scope) == {"chat-alpha", "chat-beta"}
    async with store.factory() as session:
        assert (await session.get(Snapshot, scope.snapshot_id)).reuse_of_snapshot_id is None


async def test_new_counts_after_a_pointer_backup_count_only_new_versions(store, adapters, monkeypatch):
    """Railway 2026-11-06 change incremental: after a no-change run whose backups pointed at their prior
    (no rows of their own), the next backup compared its rows with the pointer's zero rows, so every
    linked chat counted as new (Bhavya: new_item_count == item_count = 5,375, 143 MiB "added") while
    the run wrote 2 new versions. New counts compare with the rows the prior backup stands for."""
    from shared.models import Snapshot, SnapshotStatus
    from shared.chat_catalogue_entry import catalogue_snapshot_result
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    first = await _two_chat_backup(store, adapters)
    pointer = await store.new_scope()
    assert await _link_all(adapters, store, first, pointer) == {"chat-alpha", "chat-beta"}
    async with store.factory.begin() as session:
        (await session.get(Snapshot, pointer.snapshot_id)).status = SnapshotStatus.COMPLETED
    current = await store.new_scope()
    renamed = {"chat-alpha": "chats/Renamed", "chat-beta": "chats/chat-beta"}   # rows are copied, not pointed
    assert await _link_all(adapters, store, pointer, current, folders=renamed) == {"chat-alpha", "chat-beta"}
    async with store.factory() as session:
        counts = await catalogue_snapshot_result(session, current.snapshot_id, force_recount=True)
        original = await catalogue_snapshot_result(session, first.snapshot_id, force_recount=True)
    assert (counts["item_count"], counts["bytes_total"]) == (original["item_count"], original["bytes_total"])
    assert (counts["new_item_count"], counts["bytes_added"]) == (0, 0)


async def test_hosted_content_dropped_mid_body_is_downloaded_again(store, adapters):
    """Rehearsal 2026-12-06: one connection reset mid-body on a new image's $value left the
    chat PARTIAL (unresolved=1, status=None "stream interrupted"); the next member's capture got
    the same bytes. A dropped download starts again from byte 0 instead of failing the item."""
    adapters.source.messages = [message(hosted=True)]
    adapters.source.hosted_drops = 1
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and result.item_count == 2
    assert adapters.source.hosted_downloads == 3     # pass 1: drop + retry; pass 2: one read


async def test_hosted_content_that_keeps_dropping_stays_unresolved(store, adapters):
    adapters.source.messages = [message(hosted=True)]
    adapters.source.hosted_drops = 99
    _, result = await run_capture(store, adapters)
    assert result.outcome == "partial" and adapters.source.hosted_downloads == 6   # 3 reads in each pass


async def test_unavailable_content_does_not_make_a_chat_changed(store, adapters, monkeypatch):
    """Railway 2026-11-06: a 1:1 chat holding a call recording Microsoft never serves (its hosted video
    answers 404/500) was recorded byte-less and unavailable. That record alone must leave the chat
    reusable by both incremental paths (own unchanged capture and the delta bulk link)."""
    from shared.chat_capture_graph import ChatGraphError
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    adapters.source.messages = [message(hosted=True, hosted_id=VIDEO)]
    adapters.source.hosted_error = ChatGraphError("Graph capture hosted_content failed with HTTP 500", status_code=500)
    first_scope, first = await run_capture(store, adapters)
    assert first.outcome == "complete"
    adapters.source.latest_change = datetime(2020, 1, 1, tzinfo=timezone.utc)
    reused = await reuse(adapters, store, replace(await store.new_scope(), chat_id=first_scope.chat_id))
    assert reused is not None and reused.outcome == "complete" and reused.inventory_id == first.inventory_id
    scope = replace(await store.new_scope(), chat_id=first_scope.chat_id)

    async def probe(chat_id):
        return datetime(2020, 1, 1, tzinfo=timezone.utc)
    assert await adapters.capture.link_unchanged_chats(scopes={scope.chat_id: scope}, folders={scope.chat_id: "chats/x"},
        filter_hashes={}, session_factory=store.factory, source_snapshot_id=first_scope.snapshot_id,
        latest_change=probe) == {scope.chat_id}


async def test_rereading_a_chat_does_not_retry_hosted_content_recorded_unavailable(store, adapters):
    """Railway 2026-11-06: each re-read of that chat (a genuine change elsewhere in it) fetched the
    recording again (chat_capture_failure phase=CHAT_HOSTED_CONTENT status=500). Hosted content
    recorded unavailable stays so; a new hosted item in the chat is still fetched."""
    from shared.chat_capture_graph import ChatGraphError
    from shared.chat_catalogue_identity import SOURCE_UNAVAILABLE_FIELD
    adapters.source.messages = [message(hosted=True, hosted_id=VIDEO), dict(message("other"), id="other")]
    adapters.source.hosted_error = ChatGraphError("Graph capture hosted_content failed with HTTP 500", status_code=500)
    await run_capture(store, adapters)
    assert adapters.source.hosted_downloads == 1
    adapters.source.hosted_error = None
    adapters.source.messages[1]["body"] = {"content": "edited"}            # a genuine change: the chat is re-read
    _, again = await run_capture(store, adapters)
    assert again.outcome == "complete" and again.item_count == 3
    assert adapters.source.hosted_downloads == 1                          # the recorded one is not fetched again
    async with store.factory() as session:
        hosted = (await session.scalars(select(ChatItemVersion).where(ChatItemVersion.item_type == "CHAT_HOSTED_CONTENT"))).all()
    assert len(hosted) == 1 and hosted[0].payload[SOURCE_UNAVAILABLE_FIELD] is True
    adapters.source.messages.append(hosted_message(1))                    # a new image is captured normally
    _, grown = await run_capture(store, adapters)
    assert grown.outcome == "complete" and grown.item_count == 5 and adapters.source.hosted_downloads > 1


async def test_an_image_recorded_unavailable_by_an_older_build_is_fetched_again(store, adapters):
    """Upgrade of F-P1-3: older builds recorded an image's 500 unavailable exactly like a 404, so a
    re-read skips only hosted videos it recorded unavailable; any other recorded item is asked again."""
    from shared.chat_capture_graph import ChatGraphError
    adapters.source.messages = [message(hosted=True), dict(message("other"), id="other")]
    adapters.source.hosted_error = ChatGraphError("Graph capture hosted_content failed with HTTP 404", status_code=404)
    _, first = await run_capture(store, adapters)
    assert first.outcome == "complete" and adapters.source.hosted_downloads == 1
    adapters.source.hosted_error = None
    adapters.source.messages[1]["body"] = {"content": "edited"}            # a genuine change: the chat is re-read
    _, again = await run_capture(store, adapters)
    assert again.outcome == "complete" and adapters.source.hosted_downloads > 1


async def _attachment_links(store, *scopes):
    from shared.chat_catalogue import materialize_chat_items
    async with store.factory() as session:
        links = list((await session.scalars(select(SnapshotItem).where(SnapshotItem.item_type == "CHAT_ATTACHMENT",
            SnapshotItem.snapshot_id.in_([s.snapshot_id for s in scopes])))).all())
        return await materialize_chat_items(session, links)


async def _live_attachment_objects(store):
    async with store.factory() as session:
        return set((await session.scalars(select(ChatItemVersion.object_id).where(
            ChatItemVersion.item_type == "CHAT_ATTACHMENT"))).all())


async def test_same_file_in_two_chats_is_stored_once_and_both_restore(store, adapters):
    """Rehearsal c6d7c6e: one SharePoint file attached in 39 chats was stored 46 times
    (38 GB of 40 GB duplicate chat-attachment bytes came from other chats)."""
    adapters.source.messages = [message(attached=True)]
    alpha, first = await run_capture(store, adapters)
    beta, second = await run_capture(store, adapters, chat_id="chat-beta")
    assert first.outcome == second.outcome == "complete"
    assert len(adapters.storage.uploads) == 1 and second.uploaded_bytes == 0
    assert len(await _live_attachment_objects(store)) == 1
    restored = await _attachment_links(store, alpha, beta)
    assert len(restored) == 2 and len({r.blob_path for r in restored}) == 1
    from shared.chat_capture_storage import catalogue_container
    assert adapters.storage.objects[(catalogue_container(store.tenant), restored[0].blob_path)] == b"PDF"
    assert len({r.content_hash for r in restored}) == 1


async def test_concurrent_captures_of_the_same_bytes_keep_one_object(store, adapters):
    adapters.source.messages = [message(attached=True)]
    upload, started = adapters.storage.upload_from_file, asyncio.Event()
    calls = 0

    async def overlapping(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            started.set()
        await asyncio.wait_for(started.wait(), 10)   # both captures are past their lookup
        return await upload(*args, **kwargs)
    adapters.storage.upload_from_file = overlapping
    (alpha, first), (beta, second) = await asyncio.gather(run_capture(store, adapters),
                                                          run_capture(store, adapters, chat_id="chat-beta"))
    assert first.outcome == second.outcome == "complete"
    assert len(await _live_attachment_objects(store)) == 1
    async with store.factory() as session:
        assert await session.scalar(select(func.count()).select_from(ChatBlobObject).where(ChatBlobObject.state == "LIVE")) == 1
    restored = await _attachment_links(store, alpha, beta)
    assert len({r.blob_path for r in restored}) == 1


async def test_shared_object_survives_gc_until_its_last_reference_goes(store, adapters):
    from sqlalchemy import delete
    from shared.chat_catalogue_gc import collect_chat_catalogue
    from shared.models import Snapshot
    adapters.source.messages = [message(attached=True)]
    alpha, _ = await run_capture(store, adapters)
    beta, _ = await run_capture(store, adapters, chat_id="chat-beta")
    [object_id] = await _live_attachment_objects(store)
    deleted = []

    class GCStorage:
        def get_store_by_id(self, backend_id):
            return self

        async def delete(self, container, path):
            deleted.append(path)

    async def drop(scope):
        async with store.factory.begin() as session:
            await session.execute(delete(SnapshotItem).where(SnapshotItem.snapshot_id == scope.snapshot_id))
            await session.execute(delete(Snapshot).where(Snapshot.id == scope.snapshot_id))
    await drop(alpha)
    await collect_chat_catalogue(session_factory=store.factory, storage=GCStorage())
    assert deleted == []
    async with store.factory() as session:
        assert (await session.get(ChatBlobObject, object_id)).state == "LIVE"
    assert len(await _attachment_links(store, beta)) == 1
    await drop(beta)
    await collect_chat_catalogue(session_factory=store.factory, storage=GCStorage())
    assert len(deleted) == 1


async def test_same_bytes_in_another_tenant_are_not_shared(store, adapters):
    from shared.chat_catalogue_identity import ChatCaptureScope
    from shared.models import Job, JobStatus, JobType, Resource, ResourceType, Snapshot, Tenant
    adapters.source.messages = [message(attached=True)]
    await run_capture(store, adapters)
    tenant, resource, job, snapshot = uuid4(), uuid4(), uuid4(), uuid4()
    async with store.factory.begin() as session:
        org_id = (await session.get(Tenant, store.tenant)).org_id
        session.add(Tenant(id=tenant, org_id=org_id, display_name="Other synthetic"))
        await session.flush()
        session.add(Resource(id=resource, tenant_id=tenant, type=ResourceType.USER_CHATS,
            external_id="principal-alpha", display_name="Other tenant chats",
            extra_data={"user_id": "principal-alpha", "chat_inventory_format": 1}))
        await session.flush()
        session.add(Job(id=job, type=JobType.BACKUP, tenant_id=tenant, resource_id=resource, status=JobStatus.RUNNING))
        await session.flush()
        session.add(Snapshot(id=snapshot, resource_id=resource, job_id=job, backend_id=store.backend,
            extra_data={"chat_inventory_format": 1}))
    scope = ChatCaptureScope(snapshot, resource, tenant, "chat-alpha", "principal-alpha", "a" * 64, store.backend)
    other = await adapters.capture.capture_chat_inventory(scope=scope, graph_client=object(),
        storage=adapters.storage, session_factory=store.factory)
    assert other.outcome == "complete"
    assert len(adapters.storage.uploads) == 2
    async with store.factory() as session:
        owners = (await session.execute(select(ChatBlobObject.tenant_id, ChatBlobObject.container)
            .where(ChatBlobObject.state == "LIVE"))).all()
    assert {o.tenant_id for o in owners} == {store.tenant, tenant} and len({o.container for o in owners}) == 2


class OneDriveSeaweedStorage(EncryptedSeaweedStorage):
    """Seaweed with a OneDrive files container next to the chat catalogue. As real Seaweed
    sharding (tests/shared/test_chat_blob_store_routing.py), a OneDrive file lives only in its
    resource's shard: the default store does not hold it."""
    lifecycle = {"Rules": []}
    parent = None

    def __init__(self, backend):
        super().__init__(backend)
        self.shards, self.deleted = {}, []

    def shard_for(self, tenant_id, resource_id):
        assert self.parent is None, "a shard is not sharded again"
        key = (str(tenant_id), str(resource_id))
        if key not in self.shards:
            shard = self.shards[key] = type(self)(self.backend_id)
            shard.parent, shard.dek, shard.key_id, shard.lifecycle = self, self.dek, self.key_id, self.lifecycle
        return self.shards[key]

    async def delete(self, container, path):
        self.deleted.append((container, path))
        self.objects.pop((container, path), None)

    @asynccontextmanager
    async def _client_ctx(self):
        async with super()._client_ctx() as client:
            async def lifecycle(*, Bucket):
                return self.lifecycle
            client.get_bucket_lifecycle_configuration = lifecycle
            yield client


def _onedrive_storage(store, adapters, monkeypatch, *, version_backed_up):
    import shared.chat_capture_storage as storage_module
    from shared.crypto import runtime
    monkeypatch.setattr(runtime, "is_write_enabled", lambda: True)
    adapters.storage = OneDriveSeaweedStorage(store.backend)
    # The OneDrive backup holds this attachment's exact driveItem version: the capture links it
    # without downloading (CHAT_ATTACHMENT_SKIP_DOWNLOAD_ENABLED). Otherwise only the bytes match.
    adapters.storage.version_backed_up = version_backed_up
    adapters.source.messages = [message(attached=True)]

    async def write_key(tenant_id):
        return str(adapters.storage.key_id)
    monkeypatch.setattr(storage_module, "_catalogue_write_key_id", write_key)
    return adapters.storage


@pytest.fixture(params=["downloaded", "version_backed_up"])
def onedrive(request, store, adapters, monkeypatch):
    return _onedrive_storage(store, adapters, monkeypatch, version_backed_up=request.param == "version_backed_up")


@pytest.fixture
def backed_up(store, adapters, monkeypatch):
    return _onedrive_storage(store, adapters, monkeypatch, version_backed_up=True)


async def _onedrive_file(store, storage, data=b"PDF", *, tenant=None, key_id=None, stored=None, extra=None,
                         download_source=None):
    """A finished OneDrive backup of one file holding ``data``, as the backup worker stores it."""
    import hashlib
    from shared.crypto import envelope
    from shared.models import Job, JobStatus, JobType, Resource, ResourceType, Snapshot, SnapshotStatus, Tenant
    tenant = tenant or store.tenant
    resource, job, snapshot = uuid4(), uuid4(), uuid4()
    container, path = "backup-files-" + str(tenant).replace("-", "")[:8], f"{tenant}/{resource}/{snapshot}/20261204T000000/item-1"
    sha = hashlib.sha256(data).hexdigest()
    # Version-backed-up shape is TM's: a Tier-2 USER_ONEDRIVE resource naming the drive in its
    # metadata, the chat's driveItem as the row, and the proven download source the worker records.
    backed_up = getattr(storage, "version_backed_up", False)
    drive, item = ("drive", "file") if backed_up else (f"drive-{resource}", "item-1")
    if download_source is None and backed_up:
        download_source = {"id": "file", "name": "a.pdf", "size": len(data), "eTag": "etag-v1", "cTag": "ctag-v1",
                           "parentReference": {"driveId": "drive"}, "file": {"hashes": {"quickXorHash": _qxh(data)}}}
    async with store.factory.begin() as session:
        if await session.get(Tenant, tenant) is None:
            org_id = (await session.get(Tenant, store.tenant)).org_id
            session.add(Tenant(id=tenant, org_id=org_id, display_name="Other synthetic"))
            await session.flush()
        session.add(Resource(id=resource, tenant_id=tenant,
            type=ResourceType.USER_ONEDRIVE if backed_up else ResourceType.ONEDRIVE,
            external_id=f"user-{resource}:onedrive" if backed_up else drive, display_name="OneDrive",
            extra_data={"drive_id": drive}))
        await session.flush()
        session.add(Job(id=job, type=JobType.BACKUP, tenant_id=tenant, resource_id=resource, status=JobStatus.COMPLETED))
        await session.flush()
        session.add(Snapshot(id=snapshot, resource_id=resource, job_id=job, backend_id=store.backend,
            status=SnapshotStatus.COMPLETED, extra_data=extra or {}))
        await session.flush()
        session.add(SnapshotItem(snapshot_id=snapshot, tenant_id=tenant, external_id=item, item_type="ONEDRIVE_FILE",
            name="a.pdf", content_hash=sha, content_checksum=sha, content_size=len(data), blob_path=path,
            backend_id=store.backend, extra_data={"onedrive_download_source": download_source} if download_source else {}))
    # Where the backup worker writes it: get_shard_for_resource(resource, tenant).
    target = storage.shard_for(str(tenant), str(resource)) if isinstance(storage, OneDriveSeaweedStorage) else storage
    target.objects[(container, path)] = envelope.encrypt_blob(stored or data, storage.dek, (key_id or storage.key_id).bytes)
    return SimpleNamespace(snapshot=snapshot, container=container, path=path, sha=sha, tenant=tenant,
                           resource=resource, shard=target, job=job)


async def _read(storage, container, path):
    return b"".join([chunk async for chunk in storage.download_stream(container, path)])


async def test_chat_attachment_equal_to_a_onedrive_file_links_its_blob_and_restores(store, adapters, onedrive):
    """Rehearsal: 35.2 GB of chat attachments were bytes already stored as OneDrive files."""
    od = await _onedrive_file(store, onedrive)
    chat, result = await run_capture(store, adapters)
    assert result.outcome == "complete"
    assert onedrive.uploads == []
    [restored] = await _attachment_links(store, chat)
    assert restored.blob_path == od.path and restored.content_hash == od.sha
    async with store.factory() as session:
        [obj] = (await session.scalars(select(ChatBlobObject).where(ChatBlobObject.state == "LIVE"))).all()
    assert (obj.container, obj.path, obj.encryption_key_id) == (od.container, od.path, str(onedrive.key_id))
    assert obj.source_resource_id == od.resource
    assert (od.container, od.path) not in onedrive.objects       # only the OneDrive shard holds it
    assert await _chat_read(onedrive, restored) == b"PDF"
    # A second chat with the same file shares the same linked row, still no upload.
    await run_capture(store, adapters, chat_id="chat-beta")
    assert onedrive.uploads == []
    async with store.factory() as session:
        assert await session.scalar(select(func.count()).select_from(ChatBlobObject)) == 1


@pytest.mark.parametrize("damage", ["other bytes", "does not decrypt", "missing"])
async def test_a_linked_file_proven_lost_is_downloaded_and_stored_not_linked_again(store, adapters, onedrive, damage):
    from sqlalchemy import delete
    from shared.chat_capture_storage import ChatStorageCaptureError, prove_content_lost
    from shared.crypto import envelope
    od = await _onedrive_file(store, onedrive)
    await run_capture(store, adapters)
    obj, place = await _linked_object(store), (od.container, od.path)
    assert not await prove_content_lost(store.factory, onedrive, obj.id)
    sealed = od.shard.objects.pop(place)
    if damage != "missing":
        od.shard.objects[place] = (envelope.encrypt_blob(b"XXX", onedrive.dek, onedrive.key_id.bytes) if damage == "other bytes"
                                   else sealed[:-1] + bytes([sealed[-1] ^ 1]))
    else:   # nothing else is known of this shard: its "no such object" proves nothing (another shard's files do not count)
        for shard in (onedrive, od.shard):
            with pytest.raises(ChatStorageCaptureError):
                await prove_content_lost(store.factory, onedrive, obj.id)
            other = (od.container, od.path + "-2")
            shard.objects[other] = sealed
            async with store.factory.begin() as session:
                await session.execute(delete(ChatBlobObject).where(ChatBlobObject.id != obj.id))
                session.add(ChatBlobObject(tenant_id=od.tenant, backend_id=store.backend, container=other[0], path=other[1], sha256="0" * 64,
                    size=3, state="LIVE", source_resource_id=od.resource if shard is od.shard else None))
    assert await prove_content_lost(store.factory, onedrive, obj.id)
    onedrive.containers.add(od.container)
    chat, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and len(onedrive.uploads) == 1
    [restored] = await _attachment_links(store, chat)
    assert restored.blob_path != od.path and await _chat_read(onedrive, restored) == b"PDF"
    # Those bytes belong to the OneDrive backup: the chat backup never writes there, and its mark stays.
    assert place not in od.shard.objects or od.shard.objects[place] != sealed
    async with store.factory() as session:
        assert (await session.scalars(select(ChatCataloguePin.owner_kind))).all() == ["lost"]


@pytest.mark.parametrize("change", ["nothing", "another write key", "another write key during the write"])
async def test_lost_bytes_go_back_to_their_own_place_even_when_a_onedrive_backup_holds_them(store, adapters, onedrive, change):
    """Linking the OneDrive copy, without a download, would leave the older chat backups without the file for good."""
    from shared.chat_capture_storage import prove_content_lost
    adapters.source.messages = [message(attached=True, hosted=True)]   # the image: another object of the container
    first, _ = await run_capture(store, adapters)
    [old] = await _attachment_links(store, first)
    place, uploads = (old.extra_data["container"], old.blob_path), len(onedrive.uploads)
    await _onedrive_file(store, onedrive)
    del onedrive.objects[place]
    [lost] = await _live_attachment_objects(store)
    assert await prove_content_lost(store.factory, onedrive, lost)
    if change == "another write key":
        onedrive.key_id = uuid4()
    elif change != "nothing":
        upload = onedrive.upload_from_file

        async def rotated(*args, **kwargs):
            onedrive.key_id = other_key
            return await upload(*args, **kwargs)
        onedrive.upload_from_file, other_key = rotated, uuid4()
    second, result = await run_capture(store, adapters)
    assert result.outcome == "complete"
    [new] = await _attachment_links(store, second)
    assert await _chat_read(onedrive, new) == b"PDF"
    async with store.factory() as session:
        marks = (await session.scalars(select(ChatCataloguePin.owner_kind))).all()
    if change == "nothing":
        assert new.blob_path == old.blob_path and marks == [] and len(onedrive.uploads) == uploads + 1
        assert await _chat_read(onedrive, old) == b"PDF"
    else:   # what the older backups say about their object must stay true
        assert new.blob_path != old.blob_path and marks == ["lost"]
        assert (place in onedrive.objects) == (change != "another write key")


async def _chat_read(storage, item):
    """A chat reader's bytes: the materialized item through open_chat_blob_store."""
    from shared.chat_capture_storage import open_chat_blob_store
    store = open_chat_blob_store(storage, item.backend_id, tenant_id=item.tenant_id,
                                 source_resource_id=item.extra_data.get("source_resource_id"))
    return await _read(store, item.extra_data["container"], item.blob_path)


async def _expire_snapshot(store, snapshot_id):
    """Retention/GFS expiry of one restore point: its rows go."""
    from sqlalchemy import delete
    from shared.models import Snapshot
    async with store.factory.begin() as session:
        await session.execute(delete(SnapshotItem).where(SnapshotItem.snapshot_id == snapshot_id))
        await session.execute(delete(Snapshot).where(Snapshot.id == snapshot_id))


async def _onedrive_teardown(store, od):
    """The OneDrive side's expiry: the shared planner (select_deletable_blob_paths, as retention,
    cancel and the scheduler sweep use) then deletes what it allows through the file's shard
    (get_shard_for_resource), and the restore point's rows go."""
    from shared.backup_cleanup import BlobCandidate, select_deletable_blob_paths
    async with store.factory() as session:
        plan = await select_deletable_blob_paths(session, doomed_snapshot_ids=[od.snapshot],
            candidates=[BlobCandidate(od.path, od.snapshot, od.tenant, od.sha, store.backend)])
    for path in plan.deletable:
        await od.shard.delete(od.container, path)
    await _expire_snapshot(store, od.snapshot)
    return plan.deletable


async def _chat_expiry(store, storage, chat):
    """The Teams side's expiry: the chat restore point goes, then chat GC runs (twice: a
    second pass must not delete again)."""
    from shared.chat_catalogue_gc import collect_chat_catalogue
    await _expire_snapshot(store, chat.snapshot_id)
    for _ in range(2):
        await collect_chat_catalogue(session_factory=store.factory, storage=storage)


async def _linked_object(store):
    async with store.factory() as session:
        [obj] = (await session.scalars(select(ChatBlobObject))).all()
        return obj


async def test_onedrive_expires_teams_backup_still_restores_the_file(store, adapters, onedrive):
    """Owner scenario 1: the OneDrive backup expires, the Teams backup still exists."""
    od = await _onedrive_file(store, onedrive)
    chat, _ = await run_capture(store, adapters)
    assert await _onedrive_teardown(store, od) == frozenset()
    assert od.shard.deleted == []
    [restored] = await _attachment_links(store, chat)
    assert await _chat_read(onedrive, restored) == b"PDF"


async def test_teams_expires_onedrive_backup_still_restores_the_file(store, adapters, onedrive):
    """Owner scenario 2: the Teams backup expires, the OneDrive backup still exists. Chat GC
    releases its row and never deletes the OneDrive bytes."""
    od = await _onedrive_file(store, onedrive)
    chat, _ = await run_capture(store, adapters)
    await _chat_expiry(store, onedrive, chat)
    assert (await _linked_object(store)).state == "DELETED"
    assert od.shard.deleted == [] and onedrive.deleted == []
    # OneDrive restore reads the file where it always did (get_shard_for_item).
    assert await _read(onedrive.shard_for(str(od.tenant), str(od.resource)), od.container, od.path) == b"PDF"


@pytest.mark.parametrize("order", ["teams_then_onedrive", "onedrive_then_teams"])
async def test_both_backups_expired_delete_the_file_exactly_once(store, adapters, onedrive, order):
    """Owner scenario 3: both expire and nothing else reads the file: it is deleted once,
    whichever side expires last."""
    od = await _onedrive_file(store, onedrive)
    chat, _ = await run_capture(store, adapters)
    if order == "teams_then_onedrive":
        await _chat_expiry(store, onedrive, chat)
        assert od.shard.deleted == []
        assert await _onedrive_teardown(store, od) == frozenset({od.path})
    else:
        assert await _onedrive_teardown(store, od) == frozenset()
        assert od.shard.deleted == []
        await _chat_expiry(store, onedrive, chat)
    assert od.shard.deleted == [(od.container, od.path)] and onedrive.deleted == []
    assert (await _linked_object(store)).state == "DELETED"
    async with store.factory() as session:
        from shared.blob_gc import chat_referenced_paths
        assert await chat_referenced_paths(session, [od.path]) == set()


@pytest.mark.parametrize("order", ["teams_then_onedrive", "onedrive_then_teams"])
async def test_legal_hold_keeps_the_file_after_both_backups_expire(store, adapters, onedrive, order):
    """Owner scenario 3b: a legal hold on the chat keeps the bytes and the chat restorable."""
    from sqlalchemy import delete
    from shared.models import ChatCataloguePin
    od = await _onedrive_file(store, onedrive)
    chat, _ = await run_capture(store, adapters)
    [restored] = await _attachment_links(store, chat)
    obj = await _linked_object(store)
    async with store.factory.begin() as session:
        session.add(ChatCataloguePin(object_id=obj.id, owner_kind="legal_hold", owner_id=uuid4(), generation=1))
    if order == "teams_then_onedrive":
        await _chat_expiry(store, onedrive, chat)
        assert await _onedrive_teardown(store, od) == frozenset()
    else:
        assert await _onedrive_teardown(store, od) == frozenset()
        await _chat_expiry(store, onedrive, chat)
    assert od.shard.deleted == [] and (await _linked_object(store)).state == "LIVE"
    assert await _chat_read(onedrive, restored) == b"PDF"
    # Hold released: the last side (chat GC; OneDrive already gone) deletes it once.
    async with store.factory.begin() as session:
        await session.execute(delete(ChatCataloguePin))
    await _chat_expiry(store, onedrive, chat)
    assert od.shard.deleted == [(od.container, od.path)]


async def test_linked_row_without_source_resource_is_released_never_deleted(store, adapters, onedrive):
    """A linked row written before 0042 names no shard: chat GC must not guess where to delete."""
    from sqlalchemy import update
    od = await _onedrive_file(store, onedrive)
    chat, _ = await run_capture(store, adapters)
    async with store.factory.begin() as session:
        await session.execute(update(ChatBlobObject).values(source_resource_id=None))
    assert await _onedrive_teardown(store, od) == frozenset()
    await _chat_expiry(store, onedrive, chat)
    assert (await _linked_object(store)).state == "DELETED"
    assert od.shard.deleted == [] and onedrive.deleted == []


async def test_every_chat_reader_reads_linked_bytes_from_the_onedrive_shard(store, adapters, onedrive, monkeypatch):
    """Recovery preview, restore ZIP, chat export and capture verification all open the linked
    row through open_chat_blob_store; the default store does not hold the file."""
    import io
    import sys
    import zipfile
    from shared.storage.router import router
    od = await _onedrive_file(store, onedrive)
    chat, _ = await run_capture(store, adapters)
    monkeypatch.setattr(router, "get_store_by_id", onedrive.get_store_by_id)
    root = Path(__file__).resolve().parents[2]

    def load(name, rel):
        spec = importlib.util.spec_from_file_location(name, root / rel)
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
        return module
    # Recovery content preview.
    snapshot_api = load("linked_snapshot_api", "services/snapshot-service/main.py")
    monkeypatch.setattr(snapshot_api, "async_session_factory", store.factory)
    async with store.factory.begin() as db:
        item = (await db.scalars(select(SnapshotItem).where(SnapshotItem.snapshot_id == chat.snapshot_id,
            SnapshotItem.item_type == "CHAT_ATTACHMENT"))).one()
        response = await snapshot_api.get_item_content(str(chat.snapshot_id), str(item.id), download=False, db=db)
    assert b"".join([part async for part in response.body_iterator]) == b"PDF"
    # Restore (catalogue ZIP export).
    sys.path.insert(0, str(root / "workers/restore-worker"))
    restore_api = load("linked_restore_api", "workers/restore-worker/main.py")
    worker = restore_api.RestoreWorker.__new__(restore_api.RestoreWorker)
    worker.worker_id = "linked-test"

    async def active(*_args):
        return None
    worker._check_catalogue_export_active = active
    lease = SimpleNamespace(guard=lambda stream: stream)
    [restored] = await _attachment_links(store, chat)
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as archive:
        await worker._write_catalogue_zip_item(archive, restored, {}, lease)
    with zipfile.ZipFile(io.BytesIO(out.getvalue())) as archive:
        assert [archive.read(n) for n in archive.namelist()] == [b"PDF"]
    # Chat export worker (thread ZIP) descriptor, as scope.py builds it.
    package = "workers.chat_export_worker"
    if package not in sys.modules:
        from types import ModuleType
        module = ModuleType(package)
        module.__path__ = [str(root / "workers/chat-export-worker")]
        sys.modules[package] = module
    consumer = importlib.import_module(package + ".consumers.thread")
    meta = restored.extra_data
    stream, _, size = await consumer.BlobAttachmentSource().open({"catalogue": True, "name": "a.pdf",
        "blob_path": restored.blob_path, "size": restored.content_size, "inline_b64": None,
        "backend_id": str(restored.backend_id), "container": meta["container"], "sha256": meta["sha256"],
        "tenant_id": str(restored.tenant_id), "source_resource_id": meta.get("source_resource_id")})
    assert b"".join([chunk async for chunk in stream]) == b"PDF" and size == 3
    # Capture verification of the linked row (reuse by the next capture).
    from shared.chat_capture_storage import verify_catalogue_content
    from shared.chat_catalogue import _captured
    async with store.factory() as session:
        version = await session.get(ChatItemVersion, restored.chat_version_id)
    await verify_catalogue_content(onedrive, _captured(version).content, store.factory)


async def test_rows_without_a_source_resource_read_the_default_store(store, adapters):
    """Upgrade: catalogue rows (and every row from before 0042) have no source resource."""
    adapters.source.messages = [message(attached=True)]
    chat, _ = await run_capture(store, adapters)
    [restored] = await _attachment_links(store, chat)
    assert "source_resource_id" not in restored.extra_data
    assert (await _linked_object(store)).source_resource_id is None
    assert await _chat_read(adapters.storage, restored) == adapters.storage.objects[
        (restored.extra_data["container"], restored.blob_path)]


@pytest.mark.parametrize("case", ["other_key", "plaintext_chat", "expiry_rule", "other_bytes", "cancelled",
                                  "other_tenant", "azure"])
async def test_onedrive_bytes_are_not_linked_unless_scope_and_bytes_match(store, adapters, onedrive, monkeypatch, case):
    from shared.chat_capture_storage import catalogue_container
    storage = onedrive
    kwargs = {}
    if case == "other_key":
        kwargs["key_id"] = uuid4()
    if case == "other_bytes":   # the OneDrive row records other bytes (no full readback: its sha256 is trusted)
        kwargs["data"] = b"XYZ"
    if case == "cancelled":
        kwargs["extra"] = {"cancelled_at": "2026-12-04T00:00:00Z"}
    if case == "other_tenant":
        kwargs["tenant"] = uuid4()
    if case == "expiry_rule":
        storage.lifecycle = {"Rules": [{"Status": "Enabled", "Filter": {"Prefix": ""}, "Expiration": {"Days": 30}}]}
    if case == "plaintext_chat":
        import shared.chat_capture_storage as storage_module

        async def no_key(tenant_id):
            return None
        monkeypatch.setattr(storage_module, "_catalogue_write_key_id", no_key)
    if case == "azure":
        storage = adapters.storage = Storage(store.backend)
        storage.dek, storage.key_id = onedrive.dek, onedrive.key_id
    await _onedrive_file(store, storage, **kwargs)
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and len(storage.uploads) == 1
    async with store.factory() as session:
        [obj] = (await session.scalars(select(ChatBlobObject).where(ChatBlobObject.state == "LIVE"))).all()
    assert obj.container == catalogue_container(store.tenant)


async def test_backed_up_onedrive_version_is_linked_without_downloading(store, adapters, backed_up):
    """The attachment's exact driveItem version (eTag, size, quickXorHash) is in the OneDrive
    backup: link that object, no content download and no post-download refresh."""
    od = await _onedrive_file(store, backed_up)
    refreshes = []
    original = adapters.source.refresh_file

    async def refresh(drive_id, item_id):
        refreshes.append(item_id)
        return await original("unused")
    adapters.source.refresh_file = refresh
    chat, result = await run_capture(store, adapters)
    assert result.outcome == "complete"
    assert adapters.source.downloads == 0 and refreshes == [] and backed_up.uploads == []
    [restored] = await _attachment_links(store, chat)
    assert restored.blob_path == od.path and restored.content_hash == od.sha
    assert (await _linked_object(store)).source_resource_id == od.resource
    assert await _chat_read(backed_up, restored) == b"PDF"


async def test_metadata_only_etag_bump_still_links_the_backed_up_version(store, adapters, backed_up):
    """A rename or Microsoft's background eTag bump keeps the cTag, size and quickXorHash: same bytes."""
    source = {"id": "file", "name": "old-name.pdf", "size": 3, "eTag": "etag-v0", "cTag": "ctag-v1",
              "parentReference": {"driveId": "drive"}, "file": {"hashes": {"quickXorHash": _qxh(b"PDF")}}}
    od = await _onedrive_file(store, backed_up, download_source=source)
    chat, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and adapters.source.downloads == 0
    [restored] = await _attachment_links(store, chat)
    assert restored.blob_path == od.path and await _chat_read(backed_up, restored) == b"PDF"


@pytest.mark.parametrize("case", ["ctag", "etag_without_ctag", "size", "no_quickxor", "other_quickxor",
                                  "no_download_source"])
async def test_any_version_doubt_downloads_as_before(store, adapters, backed_up, case):
    source = {"id": "file", "name": "a.pdf", "size": 3, "eTag": "etag-v1", "cTag": "ctag-v1",
              "parentReference": {"driveId": "drive"}, "file": {"hashes": {"quickXorHash": _qxh(b"PDF")}}}
    if case == "ctag":
        source["cTag"] = "ctag-v0"
    if case == "etag_without_ctag":
        source["eTag"] = "etag-v0"
        source.pop("cTag")
    if case == "size":
        source["size"] = 4
    if case == "no_quickxor":
        source["file"] = {}
    if case == "other_quickxor":
        source["file"] = {"hashes": {"quickXorHash": _qxh(b"XYZ")}}
    od = await _onedrive_file(store, backed_up, download_source=source if case != "no_download_source" else {})
    chat, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and adapters.source.downloads == 1
    # The downloaded bytes still link the same OneDrive object (by sha256), as before.
    assert backed_up.uploads == []
    [restored] = await _attachment_links(store, chat)
    assert await _chat_read(backed_up, restored) == b"PDF" and restored.blob_path == od.path


async def test_lookup_error_downloads_as_before(store, adapters, backed_up, monkeypatch):
    import shared.chat_capture_storage as storage_module
    await _onedrive_file(store, backed_up)

    def broken(*args, **kwargs):
        raise RuntimeError("synthetic lookup failure")
    monkeypatch.setattr(storage_module, "_backed_up_onedrive_rows", broken)
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and adapters.source.downloads == 1


async def test_skip_download_can_be_disabled(store, adapters, backed_up, monkeypatch):
    from shared.config import settings
    monkeypatch.setattr(settings, "CHAT_ATTACHMENT_SKIP_DOWNLOAD_ENABLED", False)
    await _onedrive_file(store, backed_up)
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and adapters.source.downloads == 1


async def test_version_older_than_the_newest_three_restore_points_is_downloaded(store, adapters, backed_up):
    """Bounded lookup: only the drive's newest 3 row-owning restore points are checked."""
    from shared.models import Snapshot, SnapshotStatus
    od = await _onedrive_file(store, backed_up)
    async with store.factory.begin() as session:
        for minutes in (1, 2, 3):
            session.add(Snapshot(id=uuid4(), resource_id=od.resource, job_id=od.job, backend_id=store.backend,
                status=SnapshotStatus.COMPLETED, created_at=datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=minutes)))
    _, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and adapters.source.downloads == 1


def _graph_error(status):
    from shared.chat_capture_graph import ChatGraphError
    return ChatGraphError(f"Graph capture metadata failed with HTTP {status}", status_code=status)


@pytest.mark.parametrize("by_id, outcome, same_inventory", [
    (200, "complete", True),     # renamed or moved: its stored drive item still opens
    (404, "complete", False),    # deleted: recorded unavailable, not PARTIAL
    (403, "partial", False)])    # the app cannot read that drive: a real permission gap
async def test_dead_file_link_retries_the_drive_item_an_earlier_capture_stored(store, adapters, by_id, outcome, same_inventory):
    """Dev tenant 2026-12-07: a renamed file's sharing link (and its old path) answer 403/404, while its
    stable driveItem id still opens it. An earlier capture stored that id; it decides the link."""
    first_scope, first = await run_capture(store, adapters)
    assert first.outcome == "complete"
    original, asked = adapters.source.resolve_file, []

    async def gone(url):
        raise _graph_error(404)

    async def refresh(drive_id, item_id):
        asked.append((drive_id, item_id))
        if by_id != 200:
            raise _graph_error(by_id)
        return await original("unused")
    adapters.source.resolve_file, adapters.source.refresh_file = gone, refresh
    _, second = await run_capture(store, adapters, chat_id=first_scope.chat_id)
    assert second.outcome == outcome
    assert (second.inventory_id == first.inventory_id) is same_inventory
    assert asked and asked[0] == ("drive", "file")


async def test_chat_whose_only_gap_is_a_deleted_file_link_settles_and_is_reused(store, adapters, monkeypatch):
    """A deleted file's link (403 accessDenied, settled 404 by the path lookup) is recorded unavailable:
    the chat is COMPLETE, so the next incremental reuses it instead of reading the whole chat again."""
    monkeypatch.setenv("CHAT_INCREMENTAL_REUSE", "true")
    adapters.source.messages = [message(attached=True)]

    async def gone(url):
        raise _graph_error(404)
    adapters.source.resolve_file = gone
    first_scope, first = await run_capture(store, adapters)
    assert first.outcome == "complete"
    adapters.source.latest_change = datetime(2020, 1, 1, tzinfo=timezone.utc)
    reused = await reuse(adapters, store, replace(await store.new_scope(), chat_id=first_scope.chat_id))
    assert reused is not None and reused.outcome == "complete" and reused.inventory_id == first.inventory_id


def _denied_share_resolver():
    from shared.chat_capture_graph import StrictChatGraphSource
    from shared.graph_client import GraphClient

    source = StrictChatGraphSource(GraphClient("app", "secret", "tenant"), principal_id="user")

    async def graph_only(url):
        if url.startswith("https://graph.microsoft.com/v1.0/sites/"):
            return {"id": "root"}
        assert url.startswith("https://graph.microsoft.com/v1.0/shares/")
        denied = _graph_error(403)
        denied.code = "accessDenied"
        raise denied

    source._json = graph_only
    return source.resolve_file


async def test_link_outside_microsoft_storage_is_kept_as_metadata_not_partial(store, adapters):
    """TM finding 08: a file card linking outside OneDrive/SharePoint is never fetched (allowlist). It is
    recorded unavailable with its link kept, and the chat is COMPLETE instead of PARTIAL."""
    link = "https://files.example.com/report.pdf"
    attached = message(attached=True)
    attached["attachments"][0]["contentUrl"] = link
    adapters.source.messages = [attached]

    adapters.source.resolve_file = _denied_share_resolver()
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and adapters.source.downloads == 0
    async with store.factory() as session:
        payload = await session.scalar(select(ChatItemVersion.payload).where(
            ChatItemVersion.item_type == "CHAT_ATTACHMENT", ChatItemVersion.chat_id == scope.chat_id))
    assert payload["contentUrl"] == link and payload["chat_catalogue_source_unavailable"] is True


async def test_second_pass_is_skipped_when_the_first_did_not_finish(store, adapters):
    """TM finding 05: a chat whose listing fails was listed a second time in the same attempt, for nothing."""
    adapters.source.messages = [message()]
    adapters.source.fail_page = True
    _, result = await run_capture(store, adapters)
    assert result.outcome == "partial" and adapters.source.passes == 1


async def _attempt_and_association(store, scope):
    async with store.factory() as session:
        attempt = await session.scalar(select(ChatCaptureAttempt).where(
            ChatCaptureAttempt.snapshot_id == scope.snapshot_id, ChatCaptureAttempt.state.in_(("PARTIAL", "FAILED")))
            .order_by(ChatCaptureAttempt.generation.desc()).limit(1))
        association = await session.get(SnapshotChatInventory, (scope.snapshot_id, scope.chat_id))
    return attempt, association


async def test_partial_chat_names_its_unresolved_attachments_on_attempt_and_inventory(store, adapters):
    """TM finding 06: a PARTIAL chat had attempt.failure_reason null and only the generic "source coverage,
    reconciliation or durable content is incomplete" elsewhere. Its reason now names what is missing."""
    adapters.source.messages = [message(attached=True)]

    async def denied(url):
        error = _graph_error(403)
        error.code = "accessDenied"
        raise error
    adapters.source.resolve_file = denied
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "partial"
    assert result.failure_reason == "attachments unresolved: 1 (403 accessDenied)"
    attempt, association = await _attempt_and_association(store, scope)
    assert attempt.state == "PARTIAL" and attempt.failure_reason == result.failure_reason
    assert association.failure_reason == result.failure_reason


async def test_partial_chat_names_its_interrupted_listing(store, adapters):
    adapters.source.messages = [message()]
    adapters.source.fail_page = True
    _, result = await run_capture(store, adapters)
    assert result.outcome == "partial" and result.failure_reason == "message enumeration incomplete (RuntimeError)"


async def test_partial_chat_names_source_movement(store, adapters):
    adapters.source.messages = [message()]
    adapters.source.movement = lambda n: [message(str(n))]
    _, result = await run_capture(store, adapters)
    assert result.outcome == "partial" and result.failure_reason == "changed during capture (1 conflicts)"


@pytest.mark.parametrize("status", [400, 404])
async def test_dead_references_use_only_the_exact_parent_message_identity(store, adapters, status):
    adapters.source.messages = [message(attached=True)]
    first_scope, first = await run_capture(store, adapters)
    assert first.outcome == "complete"
    original = adapters.source.resolve_file
    asked = []

    async def broken(url):
        raise _graph_error(status)

    async def by_id(drive_id, item_id):
        asked.append((drive_id, item_id))
        return await original("unused")

    adapters.source.resolve_file = broken
    adapters.source.refresh_file = by_id
    _, retry = await run_capture(store, adapters, chat_id=first_scope.chat_id)
    assert retry.outcome == "complete" and asked and set(asked) == {("drive", "file")}
    asked.clear()
    adapters.source.messages[0]["id"] = "different-parent"
    _, other = await run_capture(store, adapters, chat_id=first_scope.chat_id)
    assert not asked and other.inventory_id != first.inventory_id
    assert other.outcome == ("partial" if status == 400 else "complete")


async def test_external_reference_summary_does_not_flood_real_failure_logs(store, adapters, caplog):
    import logging

    card = message(attached=True)
    card["attachments"] = [dict(card["attachments"][0], id=str(i),
                                contentUrl=f"https://files.example.com/private-{i}") for i in range(100)]
    adapters.source.messages = [card]
    adapters.source.resolve_file = _denied_share_resolver()
    with caplog.at_level(logging.INFO, logger="shared.chat_capture"):
        scope, result = await run_capture(store, adapters)
    assert result.outcome == "complete" and not adapters.source.downloads
    async with store.factory() as session:
        payloads = (await session.scalars(select(ChatItemVersion.payload).where(
            ChatItemVersion.item_type == "CHAT_ATTACHMENT", ChatItemVersion.chat_id == scope.chat_id))).all()
    assert len(payloads) == 100 and all(p["chat_catalogue_source_unavailable"] for p in payloads)
    assert "chat_capture_failure" not in caplog.text and "files.example.com" not in caplog.text
    assert caplog.text.count("chat_external_references count=100") == 1
    assert payloads[0]["chat_catalogue_source_exclusion"] == {"reason": "external_reference"}   # Graph never asked
    assert "bytes_saved=false" in caplog.text


@pytest.mark.parametrize("url,rule,expected_link", [
    ("https://Org.SharePoint.com:81/team/plan.pdf?item=2&sig=privateSignature#page=3",
     "port_not_allowed", "https://Org.SharePoint.com:81/team/plan.pdf?item=2#page=3"),
    ("https://user:privatePassword@org.sharepoint.com/plan.pdf?token=privateToken&item=2",
     "embedded_credentials", "https://org.sharepoint.com/plan.pdf?item=2"),
    ("https://[broken/plan.pdf?sig=privateSignature", "malformed_url", None),
    # A non-SharePoint host is a link-only reference, never sent to Graph (test_a_link_the_shares_api_cannot_accept...).
])
async def test_rejected_reference_preserves_safe_metadata_and_diagnostics(store, adapters, caplog, url, rule, expected_link):
    import hashlib

    card = message(attached=True)
    card["attachments"][0]["contentUrl"] = url
    adapters.source.messages = [card]
    adapters.source.resolve_file = _denied_share_resolver()
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "partial"
    assert not adapters.source.downloads
    sent_to_graph = rule in {"port_not_allowed", "host_not_allowed", "embedded_credentials"}
    reason = "403 accessDenied" if sent_to_graph else "untrustedTarget"
    assert reason in result.failure_reason
    async with store.factory() as db:
        parent = await db.scalar(select(ChatItemVersion.payload).where(
            ChatItemVersion.chat_id == scope.chat_id, ChatItemVersion.item_type == "TEAMS_CHAT_MESSAGE"))
        history = await db.scalar(select(ChatCaptureAttempt.evidence_history).where(
            ChatCaptureAttempt.snapshot_id == scope.snapshot_id))
    assert parent["attachments"][0]["contentUrl"] == expected_link
    errors = [err for event in history for err in event.get("capture_errors", [])]
    fingerprint = hashlib.sha256(url.encode()).hexdigest()
    warnings = [r.getMessage() for r in caplog.records if "chat_capture_failure" in r.getMessage()]
    assert len(errors) == len(warnings) == 2
    for error in errors:
        assert error["rejection_rule"] == rule
        assert error["url_fingerprint"] == fingerprint
        assert error["target_stage"] == "reference"
        assert error["graph_id"] == "attachment"
        assert error["parent_graph_id"] == "message"
        assert error["status_code"] == (403 if sent_to_graph else None)
    for line in warnings:
        assert "attachment_id=attachment" in line
        assert f"rejection_rule={rule}" in line
        assert f"url_fingerprint={fingerprint}" in line
        assert "target_stage=reference" in line
        assert f"rejected_hostname={errors[0]['rejected_hostname']}" in line
    for secret in ("privateSignature", "privatePassword", "privateToken"):
        assert secret not in str(parent) + str(history) + caplog.text
    assert "plan.pdf" not in str(history) + caplog.text
    assert "https://" not in caplog.text


async def test_rejected_link_uses_only_same_parent_file_id_and_preserves_metadata(store, adapters):
    from shared.chat_capture_graph import StrictChatGraphSource

    card = message(attached=True)
    adapters.source.messages = [card]
    scope, first = await run_capture(store, adapters)
    assert first.outcome == "complete"
    original = adapters.source.resolve_file
    asked = []

    async def malformed(link):
        return await StrictChatGraphSource.resolve_file(StrictChatGraphSource.__new__(StrictChatGraphSource), link)

    async def by_id(drive_id, item_id):
        asked.append((drive_id, item_id))
        return await original("unused")

    card["attachments"][0]["contentUrl"] = "https://tenant.sharepoint.com:bad/file.pdf?sig=private"
    adapters.source.resolve_file = malformed
    adapters.source.refresh_file = by_id
    adapters.source.data = b"new version"
    adapters.source.etag = "etag-v2"
    adapters.source.ctag = "ctag-v2"
    _, retry = await run_capture(store, adapters, chat_id=scope.chat_id)
    assert retry.outcome == "complete"
    assert retry.uploaded_bytes == len(adapters.source.data)
    assert set(asked) == {("drive", "file")}
    asked.clear()
    card["id"] = "different-parent"
    _, other = await run_capture(store, adapters, chat_id=scope.chat_id)
    assert not asked
    assert other.outcome == "partial"
    assert "untrustedTarget" in other.failure_reason
    async with store.factory() as db:
        rows = (await db.scalars(select(ChatItemVersion.payload).where(
            ChatItemVersion.chat_id == scope.chat_id, ChatItemVersion.graph_id == "different-parent"))).all()
    assert rows[0]["attachments"][0]["contentUrl"] == "https://tenant.sharepoint.com:bad/file.pdf"


@pytest.mark.parametrize("by_id,retry_after", [(200, None), (423, None), (404, None), (200, 900)])
async def test_locked_reference_uses_prior_graph_identity_without_certifying_a_missing_file(
        store, adapters, by_id, retry_after):
    adapters.source.messages = [message(attached=True)]
    scope, first = await run_capture(store, adapters)
    assert first.outcome == "complete"
    original = adapters.source.resolve_file
    asked = []
    links = []

    async def locked(url):
        links.append(url)
        error = _graph_error(423)
        error.code = "notAllowed"
        error.retry_after = retry_after
        raise error

    async def by_identity(drive_id, item_id):
        asked.append((drive_id, item_id))
        if by_id != 200:
            raise _graph_error(by_id)
        return await original("unused")

    adapters.source.resolve_file = locked
    adapters.source.refresh_file = by_identity
    adapters.source.data = b"changed while the link was locked"
    adapters.source.etag = adapters.source.ctag = "v2"
    _, result = await run_capture(store, adapters, chat_id=scope.chat_id)
    assert set(asked) == (set() if retry_after else {("drive", "file")})
    assert len(asked) <= 3
    if retry_after:
        assert len(links) == 1
    if by_id == 200 and retry_after is None:
        assert result.outcome == "complete"
        assert result.uploaded_bytes == len(adapters.source.data)
    else:
        assert result.outcome == "partial"
        assert "423" in result.failure_reason
        assert result.uploaded_bytes == 0


@pytest.mark.parametrize("status", [400, 403])
async def test_source_exclusion_requires_proof_persists_through_resume_and_recovers(store, adapters, status, caplog):
    import httpx
    import json
    from shared import chat_capture, chat_trace
    from shared.chat_capture_graph import GraphContentDenied, GraphFileNotListed
    from shared.chat_catalogue_identity import SOURCE_EXCLUSION_FIELD, source_unavailable_note
    source = adapters.source
    original = source.resolve_file
    card = message(attached=True)
    link = "https://tenant.sharepoint.com/sites/demo/docs/plan.pdf"
    card["attachments"][0].update(contentUrl=link + "?sig=private", chat_catalogue_source_exclusion={"reason": "fake"})
    source.messages = [card]
    failure = _graph_error(status)
    failure.code = "invalidRequest" if status == 400 else "accessDenied"

    async def rejected(url):
        request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/shares/u!private/driveItem")
        chat_trace.response(httpx.Response(status, request=request), "metadata")
        if status == 400:
            raise GraphFileNotListed(failure, failure)
        raise GraphContentDenied(failure)

    source.resolve_file = rejected
    scope, result = await run_capture(store, adapters)
    assert result.outcome == "complete"
    assert result.uploaded_bytes == 0
    rows = [json.loads(r.getMessage()[len(chat_trace.MARKER):]) for r in caplog.records
            if r.getMessage().startswith(chat_trace.MARKER)]
    assert rows and {r["stage"] for r in rows} == {"metadata", "metadata_only"}
    assert all(r["snapshot"] == str(scope.snapshot_id) and r["source_url"] == link for r in rows)
    async with store.factory() as db:
        version = (await db.scalars(select(ChatItemVersion).where(
            ChatItemVersion.item_type == "CHAT_ATTACHMENT", ChatItemVersion.chat_id == scope.chat_id))).one()
        assert version.object_id is None
        payload = version.payload
    evidence = payload[SOURCE_EXCLUSION_FIELD]
    assert evidence["reason"] == ("not_listed" if status == 400 else "app_content_denied")
    assert link in source_unavailable_note(payload)
    assert "private" not in str(payload) + caplog.text
    with chat_capture.ChatObservationLedger(scope) as rebuilt:
        await chat_capture._rebuild_first_pass(store.factory, rebuilt, result.inventory_id)
        assert rebuilt.first_pass_evidence("CHAT_ATTACHMENT", "attachment", "message") == evidence
    with chat_capture.ChatObservationLedger(scope) as resumed:
        await chat_capture._first_pass_unavailable(store.factory, resumed, scope, result.inventory_id,
            [("message", card["attachments"], [], None)])
        assert resumed.first_pass_evidence("CHAT_ATTACHMENT", "attachment", "message") == evidence
    source.resolve_file = original
    _, recovered = await run_capture(store, adapters, chat_id=scope.chat_id)
    assert recovered.outcome == "complete"
    assert recovered.uploaded_bytes == len(source.data)
    assert recovered.inventory_id != result.inventory_id


async def test_source_exclusion_needs_a_recoverable_link(store, adapters):
    from shared.chat_capture_graph import GraphContentDenied

    async def denied(url):
        raise GraphContentDenied(_graph_error(403))

    card = message(attached=True)
    card["attachments"][0].pop("contentUrl")
    adapters.source.messages = [card]
    adapters.source.resolve_file = denied
    _, result = await run_capture(store, adapters)
    assert result.outcome == "partial"
    assert result.uploaded_bytes == 0
