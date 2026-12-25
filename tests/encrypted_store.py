"""The real SeaweedFS store and the real at-rest encryption over an S3 kept in memory."""
from __future__ import annotations

from datetime import datetime

from botocore.exceptions import ClientError

from shared.azure_storage import _StoreFacade
from shared.crypto import kek, runtime
from shared.crypto.dek_manager import DekManager, DekStore
from shared.storage.seaweedfs import SeaweedStore


class _Keys(DekStore):
    def __init__(self):
        self.records = []

    async def get_active(self, tenant_id):
        return next((r for r in self.records if r.tenant_id == tenant_id), None)

    async def get_by_key_id(self, key_id):
        return next((r for r in self.records if r.key_id == key_id), None)

    async def insert(self, record):
        self.records.append(record)


class _Body:
    def __init__(self, data):
        self.data = data

    async def read(self):
        return self.data

    async def iter_chunks(self, size):
        for i in range(0, len(self.data), size):
            yield self.data[i:i + size]

    def close(self):
        pass


class MemoryS3:
    def __init__(self):
        self.objects = {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return False

    def _found(self, key):
        if key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "GetObject")
        return self.objects[key]

    async def put_object(self, Bucket, Key, Body, Metadata=None):
        self.objects[Key] = bytes(Body)

    async def head_object(self, Bucket, Key):
        return {"ContentLength": len(self._found(Key)), "ETag": '"e"', "LastModified": datetime(2026, 1, 1)}

    async def get_object(self, Bucket, Key, Range=None):
        data = self._found(Key)
        if Range:
            first, last = Range.removeprefix("bytes=").split("-")
            if int(first) >= len(data):
                raise ClientError({"Error": {"Code": "InvalidRange"}}, "GetObject")
            data = data[int(first):int(last) + 1]
        return {"Body": _Body(data)}


class EncryptedStore:
    """``shard``: what the services get. ``s3.objects``: the stored bytes. The caller ends with ``runtime.configure(None)``."""

    def __init__(self, tenant="t1"):
        self.s3, self.keys = MemoryS3(), DekManager(kek.EnvKek(b"\x71" * 32, kek_id="test"), _Keys())
        store = SeaweedStore(backend_id="b", name="n", endpoint="http://x", access_key="a", secret_key="s", buckets=["bucket"])
        store._forced_bucket, store._tenant_id, store._client_ctx = "bucket", tenant, lambda: self.s3
        self.shard = _StoreFacade(store)
        self.switch(True)

    def switch(self, on):
        """BACKUP_ENCRYPTION_ENABLED for new writes. The keys stay, so what is encrypted can still be read."""
        runtime.configure(self.keys, write_enabled=on, verify_readback=False)

    async def put(self, container, path, data, *, encrypted=True):
        self.switch(encrypted)
        assert (await self.shard.upload_blob(container, path, data))["success"]
        assert (self.s3.objects[f"{container}/{path}"] == data) is not encrypted
