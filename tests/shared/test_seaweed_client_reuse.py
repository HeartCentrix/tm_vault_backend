"""P3 S1: an S3 call must not pay for a new aioboto3 Session and a new TLS connection every time.
Re-measured locally: 47.9 ms median / 108.5 ms p95 with a new session per call vs 2.2 / 9.1 ms
reused. Shard clones share their parent's session, and the client is opened once per event loop
and endpoint, then reused (its connection pool stays warm)."""
from __future__ import annotations

from shared.storage.seaweedfs import SeaweedStore


class _Body:
    async def read(self):
        return b"payload"


class _Client:
    async def get_object(self, Bucket, Key):
        return {"Body": _Body()}


class _Ctx:
    def __init__(self, counts):
        self.counts = counts

    async def __aenter__(self):
        self.counts["opened"] += 1
        return _Client()

    async def __aexit__(self, *exc):
        self.counts["closed"] += 1


class _Session:
    def __init__(self, counts):
        self.counts = counts

    def client(self, *args, **kwargs):
        return _Ctx(self.counts)


async def test_shard_clones_share_one_session_and_one_open_client(monkeypatch):
    import shared.storage.seaweedfs as seaweed
    counts = {"sessions": 0, "opened": 0, "closed": 0}

    def session_factory():
        counts["sessions"] += 1
        return _Session(counts)

    monkeypatch.setattr(seaweed.aioboto3, "Session", session_factory)
    parent = SeaweedStore("b", "n", "https://reuse-test.invalid", "ak", "sk", ["bucket-a", "bucket-b"])
    for resource in ("r1", "r2", "r3"):
        shard = parent.shard_for("tenant", resource)
        assert await shard.download("backup-email-x", f"{resource}/msg") == b"payload"
        assert await shard.download("backup-email-x", f"{resource}/msg2") == b"payload"
    assert counts == {"sessions": 1, "opened": 1, "closed": 0}
