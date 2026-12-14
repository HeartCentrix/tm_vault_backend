"""L18: the chat-export cancel route may only flip chat-export jobs.

It set CANCELLING on any job id it was handed (BACKUP, restore-pipeline
EXPORT, PARTIAL). Only the chat-export worker moves CANCELLING -> CANCELLED,
so any other job sat CANCELLING forever; a PARTIAL job's final state was
overwritten.
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys
import uuid

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

import pytest
from fastapi import HTTPException

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
_SVC_DIR = _REPO_ROOT / "services" / "job-service"
if str(_SVC_DIR) not in sys.path:
    sys.path.insert(0, str(_SVC_DIR))
_spec = importlib.util.spec_from_file_location("chat_export_cancel_under_test", _SVC_DIR / "chat_export.py")
_ce = importlib.util.module_from_spec(_spec)
sys.modules["chat_export_cancel_under_test"] = _ce
_spec.loader.exec_module(_ce)

from shared.models import Job, JobStatus, JobType  # noqa: E402


class _Res:
    def __init__(self, job):
        self.job = job

    def scalar_one_or_none(self):
        return self.job


class _Sess:
    def __init__(self, job):
        self.job, self.updates = job, 0

    async def execute(self, stmt):
        if stmt.is_select:
            return _Res(self.job)
        self.updates += 1
        from types import SimpleNamespace
        return SimpleNamespace(rowcount=1)

    async def commit(self):
        pass


def _cancel(job, monkeypatch):
    async def _ok(*a, **k):
        return None
    monkeypatch.setattr(_ce, "_ensure_job_access", _ok)
    sess = _Sess(job)
    out = asyncio.run(_ce.cancel(str(job.id), user={}, sess=sess))
    return out, sess


def _job(type_, status, kind=_ce.KIND):
    return Job(id=uuid.uuid4(), type=type_, status=status, spec={"kind": kind} if kind else {})


@pytest.mark.parametrize("job", [
    _job(JobType.BACKUP, JobStatus.RUNNING, kind=None),
    _job(JobType.EXPORT, JobStatus.RUNNING, kind=None),  # restore-pipeline export
])
def test_non_chat_export_job_is_409(job, monkeypatch):
    with pytest.raises(HTTPException) as e:
        _cancel(job, monkeypatch)
    assert e.value.status_code == 409


def test_partial_chat_export_is_terminal(monkeypatch):
    out, sess = _cancel(_job(JobType.EXPORT, JobStatus.PARTIAL), monkeypatch)
    assert out == {"status": "PARTIAL"}
    assert sess.updates == 0


def test_running_chat_export_goes_cancelling(monkeypatch):
    out, sess = _cancel(_job(JobType.EXPORT, JobStatus.RUNNING), monkeypatch)
    assert out == {"status": "CANCELLING"}
    assert sess.updates == 1


def test_cancel_does_not_overwrite_concurrent_completion(monkeypatch):
    from types import SimpleNamespace
    original = _Sess.execute

    async def finish(self, stmt):
        if stmt.is_select:
            return await original(self, stmt)
        assert "jobs.status NOT IN" in str(stmt)
        return SimpleNamespace(rowcount=0)

    async def read_status(self, stmt):
        return JobStatus.COMPLETED

    monkeypatch.setattr(_Sess, "execute", finish)
    monkeypatch.setattr(_Sess, "scalar", read_status, raising=False)
    out, _ = _cancel(_job(JobType.EXPORT, JobStatus.RUNNING), monkeypatch)
    assert out == {"status": "COMPLETED"}


def test_export_delete_cannot_cancel_backup(monkeypatch):
    async def allowed(*args):
        return None

    job = _job(JobType.BACKUP, JobStatus.RUNNING, kind=None)
    sess = _Sess(job)
    monkeypatch.setattr(_ce, "_is_admin", lambda user: True)
    monkeypatch.setattr(_ce, "_ensure_job_access", allowed)
    action = _ce.force_delete(str(job.id), user={}, sess=sess)
    with pytest.raises(HTTPException) as err:
        asyncio.run(action)
    assert err.value.status_code == 409
    assert sess.updates == 0
