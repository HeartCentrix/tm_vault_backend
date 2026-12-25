"""Chat blob rows are read where their bytes are, on the REAL Seaweed layout: a row linking a
stored OneDrive file through that resource's shard (exactly where the backup worker wrote it),
any other row (catalogue objects, every row from before 0042) through the default store."""
from uuid import uuid4

import pytest

from shared.azure_storage import azure_storage_manager
from shared.chat_capture_storage import ChatStorageCaptureError, open_chat_blob_store
from shared.storage.seaweedfs import SeaweedStore


class Router:
    def __init__(self, store):
        self.store = store

    def get_store_by_id(self, backend_id):
        assert backend_id == self.store.backend_id
        return self.store


def _store(buckets):
    return SeaweedStore(backend_id=str(uuid4()), name="sw", endpoint="http://sw:8333",
                        access_key="a", secret_key="s", buckets=buckets)


def _location(store, container, path):
    return store._bucket(container), store._key(container, path)


@pytest.mark.parametrize("buckets", [["rehearsal-32"], ["b0", "b1", "b2"]])
def test_linked_row_opens_the_object_the_backup_worker_wrote(buckets):
    store, tenant, resource = _store(buckets), uuid4(), uuid4()
    container = azure_storage_manager.get_container_name(str(tenant), "files")
    path = f"{tenant}/{resource}/{uuid4()}/20261204T000000/item-1"
    written = _location(store.shard_for(str(tenant), str(resource)), container, path)
    opened = open_chat_blob_store(Router(store), store.backend_id, tenant_id=tenant, source_resource_id=resource)
    assert _location(opened, container, path) == written
    assert _location(store, container, path) != written       # the default store never held it


def test_rows_without_source_resource_read_the_default_store():
    store, tenant = _store(["b0", "b1", "b2"]), uuid4()
    container = "chat-catalogue-" + str(tenant).replace("-", "")[:8]
    assert open_chat_blob_store(Router(store), store.backend_id, tenant_id=tenant) is store
    assert open_chat_blob_store(Router(store), store.backend_id) is store
    assert _location(store, container, "chat-catalogue/v1/x") == (container, "chat-catalogue/v1/x")


def test_linked_row_without_tenant_refuses_instead_of_guessing_a_shard():
    store = _store(["b0", "b1"])
    with pytest.raises(ChatStorageCaptureError):
        open_chat_blob_store(Router(store), store.backend_id, source_resource_id=uuid4())


class Azure:
    """Azure's own get_properties answers None to any error."""
    backend_id = "azure"

    def __init__(self, head):
        self.head = head

    async def get_properties(self, container, path):
        return None

    def _default_shard(self):
        return self

    async def head_blob(self, container, path):
        if isinstance(self.head, Exception):
            raise self.head
        return self.head

    async def download_stream(self, container, path):
        yield b"abc"


async def test_only_the_storages_own_answer_proves_stored_bytes_lost():
    import hashlib
    from types import SimpleNamespace
    from shared.chat_capture_storage import _is_intact, _is_stored
    obj = SimpleNamespace(backend_id="azure", tenant_id=uuid4(), source_resource_id=None, container="c", path="p", size=3,
                          sha256=hashlib.sha256(b"abc").hexdigest())
    assert await _is_stored(Router(Azure(None)), obj) is False
    there = Router(Azure({"size": 3}))
    assert await _is_stored(there, obj) is True and await _is_intact(there, obj) is True
    obj.sha256 = "0" * 64
    assert await _is_intact(there, obj) is False
    with pytest.raises(OSError):   # throttled, unreachable: nothing is known
        await _is_stored(Router(Azure(OSError("503"))), obj)
