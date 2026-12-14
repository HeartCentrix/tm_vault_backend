"""Restore reads route a SnapshotItem's bytes to the shard the backup wrote them to.

The backup worker writes through get_shard_for_resource / shard_for(tenant, resource). SnapshotItem has no
resource_id, so get_shard_for_item routed every restore read without the resource (and, on that
AttributeError, to the active backend's default shard, ignoring the row's backend): with more than one shard
a restore read the wrong one."""
import importlib.util
import sys
from pathlib import Path
from uuid import uuid4

import pytest

from test_chat_catalogue_postgres import store  # noqa: F401
from shared import models

pytestmark = pytest.mark.integration
_DIR = Path(__file__).parents[2] / "workers" / "restore-worker"


def _worker():
    sys.path.insert(0, str(_DIR))
    spec = importlib.util.spec_from_file_location("restore_worker_item_shard", _DIR / "main.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    worker = module.RestoreWorker.__new__(module.RestoreWorker)
    worker.worker_id = "test"
    return worker


@pytest.mark.parametrize("resource_type,item_type,reader", [
    (models.ResourceType.USER_CALENDAR, "EVENT_ATTACHMENT", "_download_blob_content"),
    (models.ResourceType.USER_ARCHIVE, "ARCHIVE_ITEM", "_download_archive_blob"),
])
async def test_restore_read_uses_the_shard_of_the_items_resource(
    store, monkeypatch, resource_type, item_type, reader,
):
    import shared.database
    from shared.storage.router import router

    first, owner = uuid4(), uuid4()
    async with store.factory.begin() as db:
        for rid, name in ((first, "first"), (owner, "owner")):
            db.add(models.Resource(id=rid, tenant_id=store.tenant, type=resource_type,
                                   external_id=f"{name}:{resource_type.value}", display_name=name))
        await db.flush()
        snap = models.Snapshot(id=uuid4(), resource_id=owner, backend_id=store.backend,
                               status=models.SnapshotStatus.COMPLETED)
        db.add(snap)
        await db.flush()
        item = models.SnapshotItem(id=uuid4(), snapshot_id=snap.id, tenant_id=store.tenant, external_id="e::a",
                                   item_type=item_type, name="a.txt", blob_path="p/a",
                                   backend_id=store.backend)
        db.add(item)

    # Two shards: each resource hashes to its own; the bytes live only in the owner's.
    class Shard:
        def __init__(self, resource):
            self.resource = resource

        async def download(self, container, path):
            if item_type == "ARCHIVE_ITEM":
                assert container == "backup-archive-" + store.tenant.hex[:8]
            return b"owner-bytes" if self.resource == str(owner) else None

    class Store:
        def shard_for(self, tenant, resource):
            return Shard(resource)

    monkeypatch.setattr(router, "get_store_by_id", lambda backend_id: Store())
    monkeypatch.setattr(shared.database, "async_session_factory", store.factory)
    async with store.factory() as db:
        loaded = await db.get(models.SnapshotItem, item.id)
    assert await getattr(_worker(), reader)(loaded) == b"owner-bytes"


async def test_missing_or_cross_tenant_snapshot_cannot_fall_back_to_default(store):
    from shared.azure_storage import with_item_resource
    async with store.factory.begin() as db:
        rid = uuid4()
        db.add(models.Resource(id=rid, tenant_id=store.tenant, type=models.ResourceType.USER_CONTACTS,
                               external_id="owner:contacts", display_name="Contacts"))
        await db.flush()
        sid = uuid4()
        db.add(models.Snapshot(id=sid, resource_id=rid, backend_id=store.backend,
                               status=models.SnapshotStatus.COMPLETED))
    own = models.SnapshotItem(snapshot_id=sid, tenant_id=store.tenant)
    assert (await with_item_resource(own, factory=store.factory)).resource_id == rid
    # Even after the successful lookup is cached, another tenant must not resolve this snapshot.
    with pytest.raises(ValueError, match="source resource"):
        await with_item_resource(models.SnapshotItem(snapshot_id=sid, tenant_id=uuid4()), factory=store.factory)
    with pytest.raises(ValueError, match="source resource"):
        await with_item_resource(models.SnapshotItem(snapshot_id=uuid4(), tenant_id=store.tenant), factory=store.factory)


async def test_retained_origin_wins_and_missing_backend_fails_closed(store, monkeypatch):
    from shared.azure_storage import with_item_resource, azure_storage_manager
    from shared.storage.router import router, BackendNotFoundError
    original = str(uuid4())
    item = models.SnapshotItem(snapshot_id=uuid4(), tenant_id=store.tenant, backend_id=uuid4(),
                               extra_data={"source_resource_id": original})
    assert (await with_item_resource(item, factory=store.factory)).resource_id == original
    monkeypatch.setattr(router, "_backends", {})
    with pytest.raises(BackendNotFoundError):
        azure_storage_manager.get_shard_for_item(item)
