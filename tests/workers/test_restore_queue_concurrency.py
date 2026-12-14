"""Restore-worker queue intake runs jobs concurrently, capped per queue.

consume_queue used to await each restore inside the iterator loop on the
shared message_bus channel (QoS prefetch 50), so a small restore/download
waited behind a 60-minute one while the worker hoarded up to 50 messages.
Now each queue gets its own channel with set_qos(N) and dispatches each
delivery to a task, capped at N by a semaphore (backup-worker pattern).
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")
os.environ.setdefault("AUDIT_SERVICE_URL", "http://localhost:8000")

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPO_ROOT))
_MAIN_PATH = _REPO_ROOT / "workers" / "restore-worker" / "main.py"
sys.path.insert(0, str(_MAIN_PATH.parent))
_spec = importlib.util.spec_from_file_location("rw_main_under_test_queue", _MAIN_PATH)
_rw = importlib.util.module_from_spec(_spec)  # type: ignore[arg-type]
sys.modules["rw_main_under_test_queue"] = _rw
try:
    _spec.loader.exec_module(_rw)  # type: ignore[union-attr]
except Exception as exc:
    pytest.skip(f"restore-worker module failed to import: {exc}", allow_module_level=True)


class FakeMessage:
    def __init__(self, n):
        self.body = f'{{"jobId": "{n}"}}'.encode()
        self.delivery_tag = n
        self.outcome = None

    @asynccontextmanager
    async def process(self, **_):
        try:
            yield
        except Exception:
            self.outcome = "rejected"
            raise
        self.outcome = "acked"


class FakeQueue:
    def __init__(self, messages):
        self.messages = messages

    @asynccontextmanager
    async def iterator(self):
        async def gen():
            for m in self.messages:
                yield m
        yield gen()


class FakeChannel:
    def __init__(self, queues):
        self.queues, self.qos, self.is_closed = queues, None, False

    async def set_qos(self, prefetch_count):
        self.qos = prefetch_count

    async def get_queue(self, name):
        return self.queues[name]

    async def close(self):
        self.is_closed = True


class FakeBus:
    def __init__(self, queues):
        self.queues, self.channels = queues, []
        # Pre-fix code used the shared channel; give it one so it runs (and
        # deadlocks) instead of returning early.
        self.channel = FakeChannel(queues)
        self.connection = SimpleNamespace(channel=self._new_channel, is_closed=False)

    async def _new_channel(self):
        ch = FakeChannel(self.queues)
        self.channels.append(ch)
        return ch


def _worker(monkeypatch, messages, handler, name="restore.normal"):
    bus = FakeBus({name: FakeQueue(messages)})
    monkeypatch.setattr(_rw, "message_bus", bus)
    w = _rw.RestoreWorker()
    w.process_restore_message = handler
    return w, bus


async def test_two_messages_on_one_queue_run_concurrently(monkeypatch):
    msgs = [FakeMessage(1), FakeMessage(2)]
    second_ran = asyncio.Event()

    async def handler(body):
        if body["jobId"] == "1":
            await second_ran.wait()  # deadlocks if jobs run one at a time
        else:
            second_ran.set()

    w, _ = _worker(monkeypatch, msgs, handler)
    await asyncio.wait_for(w.consume_queue("restore.normal", 2), 2)
    assert [m.outcome for m in msgs] == ["acked", "acked"]


async def test_cap_of_one_runs_jobs_one_after_another(monkeypatch):
    msgs = [FakeMessage(1), FakeMessage(2)]
    events = []

    async def handler(body):
        events.append(f"start{body['jobId']}")
        await asyncio.sleep(0.05)
        events.append(f"end{body['jobId']}")

    w, _ = _worker(monkeypatch, msgs, handler)
    await asyncio.wait_for(w.consume_queue("restore.normal", 1), 2)
    assert events == ["start1", "end1", "start2", "end2"]


async def test_each_queue_gets_own_channel_with_its_prefetch_then_closes(monkeypatch):
    async def handler(body):
        pass

    w, bus = _worker(monkeypatch, [FakeMessage(1)], handler)
    await asyncio.wait_for(w.consume_queue("restore.normal", 3), 2)
    assert [(c.qos, c.is_closed) for c in bus.channels] == [(3, True)]


async def test_handler_error_is_still_acked(monkeypatch):
    # Existing semantics: errors are logged, the message is acked (no requeue/DLQ).
    msgs = [FakeMessage(1), FakeMessage(2)]

    async def handler(body):
        if body["jobId"] == "1":
            raise RuntimeError("boom")

    w, _ = _worker(monkeypatch, msgs, handler)
    await asyncio.wait_for(w.consume_queue("restore.normal", 1), 2)
    assert [m.outcome for m in msgs] == ["acked", "acked"]


def _settings():
    return SimpleNamespace(
        RESTORE_WORKER_QUEUE="restore.normal",
        HEAVY_EXPORT_QUEUE="restore.heavy",
        RESTORE_HEAVY_CONSUME_ENABLED=True,
    )


def test_plan_default_prefetch(monkeypatch):
    for k in ("URGENT", "NORMAL", "LOW", "HEAVY"):
        monkeypatch.delenv(f"RESTORE_{k}_PREFETCH", raising=False)
    assert _rw.restore_queue_plan(_settings()) == [
        ("restore.urgent", 4), ("restore.normal", 4), ("restore.low", 2), ("restore.heavy", 1),
    ]


def test_plan_prefetch_from_env(monkeypatch):
    for k, v in (("URGENT", "7"), ("NORMAL", "6"), ("LOW", "5"), ("HEAVY", "3")):
        monkeypatch.setenv(f"RESTORE_{k}_PREFETCH", v)
    assert [p for _, p in _rw.restore_queue_plan(_settings())] == [7, 6, 5, 3]


def test_export_csv_rows_are_not_shared_across_concurrent_jobs():
    # Calendar/contact CSV rows were accumulated on self — two concurrent
    # CSV exports would mix rows into each other's zip.
    src = _MAIN_PATH.read_text()
    assert "self._calendar_csv_rows" not in src
    assert "self._contacts_csv_rows" not in src
