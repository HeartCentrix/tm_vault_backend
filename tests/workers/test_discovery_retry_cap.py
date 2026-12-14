"""L14: discovery consumers must make the 5-retry DLQ cap reachable.

RabbitMQ never bumps custom headers on nack(requeue=True) and nothing sets
x-retry-count, so a poison discovery message used to loop forever. The
failure path must republish with the counter bumped and ack the original,
and reject (DLQ) once the counter hits 5.
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys
from types import SimpleNamespace

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")
os.environ.setdefault("AUDIT_SERVICE_URL", "http://localhost:8000")

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPO_ROOT))
sys.path.insert(0, str(_REPO_ROOT / "workers" / "discovery-worker"))

_WORKER_PATH = _REPO_ROOT / "workers" / "discovery-worker" / "main.py"
_spec = importlib.util.spec_from_file_location("discovery_worker_main_retry", _WORKER_PATH)
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)


class _Msg:
    def __init__(self, headers=None):
        self.body = b'{"tenantId": "x"}'
        self.headers = headers
        self.priority = 3
        self.calls = []

    async def ack(self):
        self.calls.append("ack")

    async def nack(self, requeue=True):
        self.calls.append(("nack", requeue))

    async def reject(self, requeue=False):
        self.calls.append(("reject", requeue))


class _Exchange:
    def __init__(self):
        self.published = []

    async def publish(self, msg, routing_key):
        self.published.append((msg, routing_key))


def _run(msg):
    ex = _Exchange()
    orig = _mod.message_bus
    _mod.message_bus = SimpleNamespace(exchange=ex)
    try:
        asyncio.run(_mod._retry_or_dlq(msg, "discovery.m365"))
    finally:
        _mod.message_bus = orig
    return ex


def test_first_failure_republishes_with_bumped_counter_and_acks():
    msg = _Msg(headers=None)
    ex = _run(msg)
    assert msg.calls == ["ack"]
    assert len(ex.published) == 1
    pub, rk = ex.published[0]
    assert rk == "discovery.m365"
    assert pub.headers["x-retry-count"] == 1
    assert pub.body == msg.body


def test_counter_keeps_growing_until_dlq():
    msg = _Msg(headers={"x-retry-count": 4})
    ex = _run(msg)
    assert ex.published[0][0].headers["x-retry-count"] == 5
    msg = _Msg(headers={"x-retry-count": 5})
    ex = _run(msg)
    assert msg.calls == [("reject", False)]
    assert ex.published == []


def test_bad_counter_cannot_bypass_cap():
    for counter in (-1, "invalid", None):
        msg = _Msg(headers={"x-retry-count": counter})
        assert not _run(msg).published
        assert msg.calls == [("reject", False)]


def test_unconfirmed_publish_returns_original_without_ack(monkeypatch):
    from unittest.mock import AsyncMock
    monkeypatch.setattr(_Exchange, "publish", AsyncMock(side_effect=TimeoutError()))
    monkeypatch.setattr(_mod.asyncio, "sleep", AsyncMock())
    msg = _Msg(headers={"x-retry-count": 2})
    _run(msg)
    assert msg.calls == [("nack", True)]
    assert msg.headers["x-retry-count"] == 2


def test_each_consumer_stops_after_five_retries(monkeypatch):
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock

    for consumer, route in (
        (_mod.consume_discovery_queue, "discovery.m365"),
        (_mod.consume_azure_discovery_queue, "discovery.azure"),
        (_mod._consume_tier2_discovery, "discovery.tier2"),
    ):
        exchange = _Exchange()
        deliveries = []

        async def redeliver():
            msg = _Msg()
            for _ in range(8):
                deliveries.append(msg)
                yield msg  # Invalid tenant ID fails before any external read.
                if msg.calls == [("reject", False)]:
                    return
                if msg.calls == ["ack"]:
                    pub, key = exchange.published[-1]
                    assert key == route
                    msg = _Msg(dict(pub.headers))
                else:
                    assert msg.calls == [("nack", True)]

        @asynccontextmanager
        async def iterator():
            yield redeliver()

        channel = SimpleNamespace(get_queue=AsyncMock(return_value=SimpleNamespace(iterator=iterator)))
        monkeypatch.setattr(_mod, "message_bus", SimpleNamespace(
            exchange=exchange, channel=channel, connect=AsyncMock()))
        asyncio.run(consumer())
        assert len(deliveries) == 6
        assert [(msg.headers or {}).get("x-retry-count", 0) for msg in deliveries] == list(range(6))
        assert deliveries[-1].calls == [("reject", False)]
        assert len(exchange.published) == 5
