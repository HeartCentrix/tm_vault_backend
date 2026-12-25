"""L17: a restore whose FAILED status could not be persisted must be redelivered.

consume_queue acks every delivery, so when the terminal write itself failed
(DB blip) the job stayed RUNNING forever: nothing redelivers a restore and no
reaper covers RESTORE jobs. Now that case nacks with requeue; the redelivery
takes the existing resume path (RUNNING -> resumed, engines skip what the first
run created) and lands a terminal status.
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys
import uuid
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
_spec = importlib.util.spec_from_file_location("rw_main_under_test_persist", _MAIN_PATH)
_rw = importlib.util.module_from_spec(_spec)
sys.modules["rw_main_under_test_persist"] = _rw
_spec.loader.exec_module(_rw)


class _Session:
    def __init__(self, commit_fails):
        self.commit_fails = commit_fails

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def get(self, model, key):
        if getattr(self, "retried", False):
            return SimpleNamespace(status=_rw.JobStatus.RUNNING)
        self.retried = True
        raise RuntimeError("db blip")

    async def rollback(self):
        pass

    async def commit(self):
        if self.commit_fails:
            raise RuntimeError("db still down")


def _worker(monkeypatch, commit_fails):
    monkeypatch.setattr(_rw, "async_session_factory", lambda: _Session(commit_fails))
    w = _rw.RestoreWorker()

    async def _noop(*a, **k):
        return None
    w.log_audit_event = _noop
    w.handle_restore_failure = _noop
    return w


async def test_unpersisted_failure_raises_requeue_signal(monkeypatch):
    w = _worker(monkeypatch, commit_fails=True)
    from unittest.mock import AsyncMock
    w.log_audit_event = AsyncMock()
    with pytest.raises(_rw.TerminalStatePersistFailed):
        await w.process_restore_message({"jobId": str(uuid.uuid4())})
    w.log_audit_event.assert_not_awaited()


async def test_persisted_failure_keeps_original_error(monkeypatch):
    w = _worker(monkeypatch, commit_fails=False)
    with pytest.raises(RuntimeError, match="db blip"):
        await w.process_restore_message({"jobId": str(uuid.uuid4())})


class _Msg:
    def __init__(self):
        self.body = b'{"jobId": "1"}'
        self.delivery_tag = 1
        self.processed = False
        self.outcome = None

    async def nack(self, requeue=True):
        self.processed = True
        self.outcome = ("nack", requeue)

    @asynccontextmanager
    async def process(self, ignore_processed=False, requeue=False):
        assert requeue
        try:
            yield
        except Exception:
            self.outcome = "rejected"
            raise
        if not (ignore_processed and self.processed):
            assert not self.processed, "double settle"
            self.outcome = "acked"


async def test_consume_queue_nacks_with_requeue_when_terminal_persist_failed(monkeypatch):
    msg = _Msg()

    @asynccontextmanager
    async def _iter():
        async def gen():
            yield msg
        yield gen()

    class _Ch:
        is_closed = False

        async def set_qos(self, prefetch_count):
            pass

        async def get_queue(self, name):
            return SimpleNamespace(iterator=_iter)

        async def close(self):
            self.is_closed = True

    async def _channel():
        return _Ch()
    monkeypatch.setattr(_rw, "message_bus", SimpleNamespace(
        connection=SimpleNamespace(channel=_channel, is_closed=False)))
    monkeypatch.setattr(_rw, "_PERSIST_FAILED_REQUEUE_DELAY_S", 0)
    w = _rw.RestoreWorker()

    async def handler(body):
        raise _rw.TerminalStatePersistFailed("x")
    w.process_restore_message = handler
    await asyncio.wait_for(w.consume_queue("restore.normal", 1), 2)
    assert msg.outcome == ("nack", True)


class _SuccessSession(_Session):
    """The job row reads fine and the RUNNING commit lands; the terminal commit fails."""
    def __init__(self):
        super().__init__(commit_fails=False)
        self.commits = 0

    async def get(self, model, key):
        return None

    async def commit(self):
        self.commits += 1
        if self.commits > 1:
            raise RuntimeError("db blip on the terminal write")


async def test_unpersisted_success_is_redelivered_not_recorded_failed(monkeypatch):
    monkeypatch.setattr(_rw, "async_session_factory", _SuccessSession)
    w = _rw.RestoreWorker()
    statuses, failures = [], []

    async def _noop(*a, **k):
        return None

    async def _status(session, job_id, status, *a, **k):
        statuses.append(status)

    async def _failure(*a, **k):
        failures.append(a)

    async def _items(*a, **k):
        return [SimpleNamespace(item_type="EMAIL")]

    async def _restore(session, items, message, spec):
        return {"restored_count": 1, "failed_count": 0}
    w.log_audit_event = _noop
    w.update_job_status = _status
    w.handle_restore_failure = _failure
    w.fetch_snapshot_items = _items
    w.restore_in_place = _restore
    w._job_progress_writer = lambda job_id: _noop
    with pytest.raises(_rw.TerminalStatePersistFailed):
        await w.process_restore_message({"jobId": str(uuid.uuid4()), "restoreType": "IN_PLACE"})
    assert failures == [] and _rw.JobStatus.FAILED not in statuses
