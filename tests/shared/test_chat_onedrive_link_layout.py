"""Chat→OneDrive link against the REAL Seaweed object layout of OneDrive file blobs.

Rehearsal (release deaebab): the probe read (default bucket, blob_path) while the backup
worker wrote the file through get_shard_for_resource → SeaweedStore.shard_for, i.e.
(shard bucket, "backup-files-<t8>/" + blob_path): NoSuchKey + traceback per attachment.
Chat readers open (backend, container, path) on the backend's default store, so a link is
only safe where that default-store location is the very object OneDrive stored."""
import contextlib
import logging
from types import SimpleNamespace
from uuid import uuid4

import pytest

import shared.chat_capture_storage as storage_module
from shared.azure_storage import azure_storage_manager
from shared.storage.seaweedfs import SeaweedStore


class NoSuchKey(Exception):
    pass


class Router:
    def __init__(self, store):
        self.store = store

    def get_store_by_id(self, backend_id):
        return self.store


@pytest.mark.asyncio
@pytest.mark.parametrize("buckets", [["rehearsal-32"], ["b0", "b1", "b2"]])
async def test_link_never_reads_a_key_where_onedrive_did_not_store_the_file(monkeypatch, caplog, buckets):
    backend, tenant, resource = str(uuid4()), uuid4(), uuid4()
    blob_path = f"{tenant}/{resource}/{uuid4()}/20261204T000000/item-1"
    store = SeaweedStore(backend_id=backend, name="sw", endpoint="http://sw:8333",
                         access_key="a", secret_key="s", buckets=buckets)
    # Where the backup worker puts it: get_shard_for_resource(resource, tenant) + "files".
    container = azure_storage_manager.get_container_name(str(tenant), "files")
    shard = store.shard_for(str(tenant), str(resource))
    objects = {(shard._bucket(container), shard._key(container, blob_path)): b"TMVE..."}
    reads = []

    class Client:
        async def get_bucket_lifecycle_configuration(self, *, Bucket):
            reads.append(("lifecycle", Bucket))
            return {"Rules": []}

        async def get_object(self, *, Bucket, Key, **kw):
            reads.append((Bucket, Key))
            if (Bucket, Key) not in objects:
                raise NoSuchKey(f"{Bucket}/{Key}")
            raise AssertionError("test stops at the first read of the stored object")

    @contextlib.asynccontextmanager
    async def client_ctx(self):
        yield Client()
    monkeypatch.setattr(SeaweedStore, "_client_ctx", client_ctx)

    holder = SimpleNamespace(id=1, blob_path=blob_path, resource_id=resource)

    async def txn(factory, fn):
        return holder
    monkeypatch.setattr(storage_module, "run_catalogue_transaction", txn)

    scope = SimpleNamespace(tenant_id=tenant, backend_id=backend)
    spooled = SimpleNamespace(sha256="0" * 64, size=3)
    with caplog.at_level(logging.DEBUG, logger=storage_module.__name__):
        got = await storage_module.link_onedrive_content(scope=scope, lease=None, spooled=spooled,
                                                         storage=Router(store), session_factory=None)
    assert got is None
    # Never a probe of a key OneDrive did not write (the rehearsal's NoSuchKey storm).
    assert all(r[0] == "lifecycle" or r in objects for r in reads), reads
    assert not any(r.exc_info for r in caplog.records)
    assert not any(r.levelno >= logging.WARNING for r in caplog.records)
