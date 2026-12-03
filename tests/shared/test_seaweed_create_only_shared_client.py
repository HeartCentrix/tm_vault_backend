"""P3 review: the S3 client is now shared by concurrent calls, so the If-None-Match:* hook a
create-only write needs (pinned botocore has no IfNoneMatch parameter) must apply to that call
only. A concurrent overwrite PutObject on the same client must go out without it, or SeaweedFS
answers 412 to an ordinary overwrite. Uses botocore's real event emitter."""
from __future__ import annotations

import asyncio

from botocore.hooks import HierarchicalEmitter

from shared.storage.seaweedfs import _s3_create_only


class _Shape:
    members = {}              # pinned botocore 1.34.131: no IfNoneMatch in the model


class _Model:
    input_shape = _Shape()


class _ServiceModel:
    def operation_model(self, name):
        return _Model()


class _Meta:
    def __init__(self):
        self.events = HierarchicalEmitter()
        self.service_model = _ServiceModel()


class _SharedClient:
    """One client used by both calls; emits before-call the way botocore does."""

    def __init__(self):
        self.meta, self.seen, self.gate = _Meta(), {}, asyncio.Event()

    async def put_object(self, **kw):
        if kw["Key"] == "create-only":
            await self.gate.wait()                       # still in flight while the overwrite goes out
        for attempt in range(2):                         # botocore's retry re-emits before-call
            params = {"headers": {}}
            self.meta.events.emit("before-call.s3.PutObject", params=params, model=None, context={})
            self.seen.setdefault(kw["Key"], []).append(dict(params["headers"]))
        if kw["Key"] == "overwrite":
            self.gate.set()


async def test_a_concurrent_overwrite_on_the_shared_client_carries_no_if_none_match():
    client = _SharedClient()

    async def create_only():
        await _s3_create_only(client, "put_object", overwrite=False, Bucket="b", Key="create-only", Body=b"x")

    async def overwrite():
        await asyncio.sleep(0.01)
        await _s3_create_only(client, "put_object", overwrite=True, Bucket="b", Key="overwrite", Body=b"y")

    await asyncio.gather(create_only(), overwrite())
    assert client.seen["overwrite"] == [{}, {}]
    assert client.seen["create-only"] == [{"If-None-Match": "*"}] * 2
    later = {"headers": {}}
    client.meta.events.emit("before-call.s3.PutObject", params=later, model=None, context={})
    assert later["headers"] == {}
