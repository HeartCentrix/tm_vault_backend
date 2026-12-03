"""Read/export pins use real catalogue ownership and database transactions."""
from datetime import datetime, timedelta, timezone
import importlib
from uuid import uuid4

import pytest
from sqlalchemy import delete, func, select, text, update

from test_chat_catalogue_postgres import store, parent_for
from shared.models import ChatBlobObject, ChatCataloguePin, Snapshot

pytestmark = pytest.mark.integration


def api():
    return importlib.import_module("shared.chat_catalogue_gc")


async def captured(store):
    scope = await store.new_scope()
    lease = await store.begin(scope)
    child = await store.binary(lease)
    items = [parent_for(child), child]
    await store.stage(lease, items)
    await store.observe(scope, lease, items)
    result = await store.publish(lease)
    return scope, child.content.object_id, result.inventory_id


async def test_pin_context_persists_owned_inventory_then_releases(store):
    scope, _, inventory_id = await captured(store)
    async with api().catalogue_read_pin(store.factory, snapshot_ids=[scope.snapshot_id]) as lease:
        lease.assert_valid()
        async with store.factory() as session:
            pins = list((await session.scalars(select(ChatCataloguePin))).all())
            assert len(pins) == 1
            assert pins[0].inventory_id == inventory_id
    async with store.factory() as session:
        assert list((await session.scalars(select(ChatCataloguePin))).all()) == []


async def test_exact_object_pin_does_not_pin_unrelated_snapshot_content(store):
    scope, object_id, _ = await captured(store)
    async with api().catalogue_read_pin(store.factory, snapshot_ids=[scope.snapshot_id],
                                       object_ids=[object_id]):
        async with store.factory() as session:
            pin = (await session.scalars(select(ChatCataloguePin))).one()
            assert pin.object_id == object_id
            assert pin.inventory_id is None
    unrelated = await store.new_scope()
    with pytest.raises(RuntimeError, match="referenc|scope|owned"):
        async with api().catalogue_read_pin(store.factory, snapshot_ids=[unrelated.snapshot_id],
                                           object_ids=[object_id]):
            pytest.fail("unrelated content was pinned")


async def test_pin_cannot_resurrect_retiring_object(store):
    scope, object_id, _ = await captured(store)
    async with store.factory.begin() as session:
        await session.execute(update(ChatBlobObject).where(ChatBlobObject.id == object_id).values(state="DELETING"))
    with pytest.raises(RuntimeError, match="LIVE|retir|available"):
        async with api().catalogue_read_pin(store.factory, snapshot_ids=[scope.snapshot_id],
                                           object_ids=[object_id]):
            pytest.fail("retiring object was pinned")


async def test_expired_pin_cannot_be_renewed(store):
    scope, _, _ = await captured(store)
    owner = uuid4()
    async with store.factory.begin() as session:
        ids = await api().acquire_catalogue_read_pins(session, snapshot_ids=[scope.snapshot_id],
                                                     owner_kind="export", owner_id=owner)
    async with store.factory.begin() as session:
        await session.execute(update(ChatCataloguePin).where(ChatCataloguePin.id.in_(ids)).values(
            expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)))
    with pytest.raises(RuntimeError, match="expir|ownership"):
        async with store.factory.begin() as session:
            await api().renew_catalogue_read_pins(session, pin_ids=ids, owner_id=owner)


async def test_different_owner_cannot_release_another_read_pin(store):
    scope, _, _ = await captured(store)
    owner = uuid4()
    async with store.factory.begin() as session:
        ids = await api().acquire_catalogue_read_pins(session, snapshot_ids=[scope.snapshot_id],
                                                     owner_kind="read", owner_id=owner)
    async with store.factory.begin() as session:
        await api().release_catalogue_read_pins(session, pin_ids=ids, owner_id=uuid4())
    async with store.factory() as session:
        assert len(list((await session.scalars(select(ChatCataloguePin))).all())) == 1


async def test_deleted_snapshot_cannot_authorize_a_new_object_pin(store):
    scope, object_id, _ = await captured(store)
    async with store.factory.begin() as session:
        from shared.models import SnapshotItem
        await session.execute(delete(SnapshotItem).where(SnapshotItem.snapshot_id == scope.snapshot_id))
        await session.execute(delete(Snapshot).where(Snapshot.id == scope.snapshot_id))
    with pytest.raises(RuntimeError, match="snapshot|scope|referenc"):
        async with api().catalogue_read_pin(store.factory, snapshot_ids=[scope.snapshot_id],
                                           object_ids=[object_id]):
            pytest.fail("deleted snapshot authorized a new read")


async def test_guard_stops_stream_after_pin_renewal_fails(store, monkeypatch):
    import asyncio
    scope, _, _ = await captured(store)
    failed = asyncio.Event()

    async def renewal_failure(*args, **kwargs):
        failed.set()
        raise RuntimeError("pin database unavailable")

    monkeypatch.setattr(api(), "renew_catalogue_read_pins", renewal_failure)

    async def content():
        yield b"must not be emitted"

    pin = api().catalogue_read_pin(store.factory, snapshot_ids=[scope.snapshot_id],
                                   expires_seconds=1)
    lease = await pin.__aenter__()
    try:
        await asyncio.wait_for(failed.wait(), 2)
        await asyncio.sleep(0)
        guarded_content = lease.guard(content())
        with pytest.raises(RuntimeError, match="pin|lease|renew"):
            await anext(guarded_content)
    finally:
        with pytest.raises(RuntimeError, match="pin|lease|renew"):
            await pin.__aexit__(None, None, None)


async def test_inventory_pin_rejects_a_retiring_member_object(store):
    scope, object_id, _ = await captured(store)
    async with store.factory.begin() as session:
        await session.execute(update(ChatBlobObject).where(ChatBlobObject.id == object_id).values(state="DELETING"))
    with pytest.raises(RuntimeError, match="LIVE|retir|available"):
        async with api().catalogue_read_pin(store.factory, snapshot_ids=[scope.snapshot_id]):
            pytest.fail("retired inventory content authorized")


async def test_pin_acquisition_serializes_against_snapshot_deletion(store):
    import asyncio
    scope, _, _ = await captured(store)
    deleting = None
    try:
        async with store.factory.begin() as session:
            await api().acquire_catalogue_read_pins(session, snapshot_ids=[scope.snapshot_id],
                owner_kind="read", owner_id=uuid4())

            async def remove_snapshot():
                from shared.models import SnapshotItem
                async with store.factory.begin() as other:
                    await other.execute(delete(SnapshotItem).where(SnapshotItem.snapshot_id == scope.snapshot_id))
                    await other.execute(delete(Snapshot).where(Snapshot.id == scope.snapshot_id))

            deleting = asyncio.create_task(remove_snapshot())
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.shield(deleting), 0.15)
        await asyncio.wait_for(deleting, 2)
    finally:
        if deleting is not None and not deleting.done():
            deleting.cancel()
            try:
                await deleting
            except asyncio.CancelledError:
                pass


async def test_overlay_snapshot_pins_an_object_its_base_row_holds(store):
    """A chat overlay inherits unchanged chats' rows from its base: downloading one of their files
    through the overlay pins the object those base rows reference."""
    scope, object_id, _ = await captured(store)
    overlay = await store.new_scope()
    async with store.factory.begin() as session:
        await session.execute(update(Snapshot).where(Snapshot.id == scope.snapshot_id).values(status="COMPLETED"))
        await session.execute(update(Snapshot).where(Snapshot.id == overlay.snapshot_id).values(
            status="COMPLETED", overlay_base_id=scope.snapshot_id))
    async with api().catalogue_read_pin(store.factory, snapshot_ids=[overlay.snapshot_id], object_ids=[object_id]):
        async with store.factory() as session:
            assert (await session.scalars(select(ChatCataloguePin))).one().object_id == object_id


async def test_inventory_pin_of_a_snapshot_with_more_chats_and_objects_than_the_bind_limit(store):
    """asyncpg/Postgres cap a statement at 32,767 bind parameters. Restore, export and DR pin every
    inventory of the snapshot, then its objects; one parameter per inventory, object or pin made a
    recovery point with more chats (or attachments) than that unreadable."""
    n = 32_800
    scope, object_id, inventory_id = await captured(store)
    clone = "FROM clone c, {} t WHERE t.{} = :src"
    async with store.factory.begin() as session:   # n more chats in the snapshot, n more objects in one chat
        await session.execute(text(f"CREATE TEMP TABLE clone ON COMMIT DROP AS SELECT n, gen_random_uuid() a, "
            f"gen_random_uuid() i, gen_random_uuid() v, gen_random_uuid() o FROM generate_series(1, {n}) n"))
        attempt = await session.scalar(text("SELECT capture_attempt_id FROM chat_inventories WHERE id = :i"),
                                       {"i": inventory_id})
        for statement, src in (
            ("INSERT INTO chat_capture_attempts (id, snapshot_id, resource_id, tenant_id, chat_id, folder_path, "
             "principal_id, permission_scope_hash, authentication_context_sha256, backend_id, generation, state, "
             "expires_at, staged_inventory_id, evidence_history, reused_inventory) SELECT c.a, t.snapshot_id, "
             "t.resource_id, t.tenant_id, 'clone-' || c.n, t.folder_path, t.principal_id, t.permission_scope_hash, "
             "t.authentication_context_sha256, t.backend_id, t.generation, t.state, t.expires_at, c.i, "
             "t.evidence_history, false " + clone.format("chat_capture_attempts", "id"), attempt),
            ("INSERT INTO chat_inventories (id, capture_attempt_id, tenant_id, chat_id, authentication_context_sha256, "
             "observation_hash_version, state, membership_sha256, representation_sha256, item_count, logical_bytes, "
             "evidence) SELECT c.i, c.a, t.tenant_id, 'clone-' || c.n, t.authentication_context_sha256, "
             "t.observation_hash_version, t.state, t.membership_sha256, t.representation_sha256, 0, 0, t.evidence "
             + clone.format("chat_inventories", "id"), inventory_id),
            ("INSERT INTO snapshot_chat_inventories (snapshot_id, chat_id, tenant_id, inventory_id, capture_attempt_id, "
             "coverage_status, started_at, finished_at, uploaded_bytes) SELECT t.snapshot_id, 'clone-' || c.n, "
             "t.tenant_id, c.i, c.a, t.coverage_status, t.started_at, t.finished_at, 0 "
             + clone.format("snapshot_chat_inventories", "inventory_id"), inventory_id),
            ("INSERT INTO chat_blob_objects (id, tenant_id, backend_id, container, path, sha256, size, state, "
             "uploaded_bytes, deletion_attempts) SELECT c.o, t.tenant_id, t.backend_id, t.container, "
             "t.path || '-' || c.n, t.sha256, t.size, 'LIVE', 0, 0 " + clone.format("chat_blob_objects", "id"), object_id),
            ("INSERT INTO chat_item_versions (id, tenant_id, chat_id, logical_key, item_type, graph_id, parent_graph_id, "
             "payload_sha256, version_sha256, payload, content, object_id) SELECT c.v, t.tenant_id, t.chat_id, "
             "md5('clone' || c.n), t.item_type, t.graph_id || c.n, t.parent_graph_id, t.payload_sha256, "
             "t.version_sha256, t.payload, t.content, c.o " + clone.format("chat_item_versions", "object_id"), object_id),
            ("INSERT INTO chat_inventory_items (inventory_id, logical_key, version_id) SELECT :src, "
             "md5('clone' || c.n), c.v FROM clone c", inventory_id)):
            await session.execute(text(statement), {"src": src})
    owner = uuid4()
    async with api().catalogue_read_pin(store.factory, snapshot_ids=[scope.snapshot_id], owner_id=owner) as lease:
        async with store.factory.begin() as session:
            await api().renew_catalogue_read_pins(session, pin_ids=lease.pins, owner_id=owner)
        async with store.factory() as session:
            assert await session.scalar(select(func.count()).select_from(ChatCataloguePin)) == n + 1
    async with store.factory() as session:   # release failure is only logged; the pins would linger
        assert await session.scalar(select(func.count()).select_from(ChatCataloguePin)) == 0
