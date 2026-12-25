"""Backup-now never turns a failed discovery into a user-only backup that finishes COMPLETE.

TM test 2026-12-08: tenant-service's Tier-2 discovery failed (Redis auth refused), the
orchestrator swallowed it, queued the user record alone and the batch ended COMPLETE with
no mail/OneDrive/calendar. A failed discovery must fail the batch, and queue nothing.
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import sys
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

import pytest

_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def tenant_service():
    sys.path.insert(0, str(_ROOT / "services/tenant-service"))
    try:
        spec = importlib.util.spec_from_file_location("tenant_backup_now", _ROOT / "services/tenant-service/main.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        sys.path.remove(str(_ROOT / "services/tenant-service"))


class _Result:
    def __init__(self, value):
        self.value = value

    def scalar_one_or_none(self):
        return self.value

    def scalar(self):
        return self.value


class _DB:
    def __init__(self, *results):
        self.results = list(results)
        self.sql = []

    async def execute(self, stmt, params=None):
        self.sql.append((str(stmt), params))
        return _Result(self.results.pop(0) if self.results else None)

    async def get(self, _model, _id):
        return self.user

    def add(self, _row):
        self.row = _row

    async def commit(self):
        pass

    async def rollback(self):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _Tasks:
    def __init__(self):
        self.tasks = []

    def add_task(self, fn, *args):
        self.tasks.append((fn, args))


def _run_click(tenant_service, monkeypatch, previous=None, children=None):
    from shared.models import ResourceType
    from shared.provider_read import ProviderReadError

    tenant = SimpleNamespace(id=uuid4(), external_tenant_id="ext")
    user = SimpleNamespace(id=uuid4(), type=ResourceType.ENTRA_USER, sla_policy_id=uuid4(),
                           external_id="u1", display_name="U", email="u@x", extra_data={}, last_backup_at=previous)
    request_db = _DB(tenant, user, 0)
    bg_db = _DB()
    bg_db.user = user
    monkeypatch.setattr(tenant_service, "async_session_factory", lambda: bg_db)
    monkeypatch.setattr(tenant_service, "GraphClient", lambda *a: object())
    monkeypatch.setattr(tenant_service, "settings", SimpleNamespace(
        MICROSOFT_CLIENT_ID="app", MICROSOFT_CLIENT_SECRET="secret", JOB_SERVICE_URL="http://job"))

    async def discover(*_a, **_k):
        if children is not None:
            return children
        raise ProviderReadError("coordinator_unavailable", retry_after=5, attempts=3)

    monkeypatch.setattr(tenant_service, "ensure_tier2_children", discover)
    monkeypatch.setattr(tenant_service, "internal_audit_headers", lambda: {})
    posts = []

    class _Client:
        def __init__(self, *a, **k):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def post(self, url, **kw):
            posts.append((url, kw))
            return SimpleNamespace(status_code=202, text="")

    import httpx
    monkeypatch.setattr(httpx, "AsyncClient", _Client)

    tasks = _Tasks()
    out = asyncio.run(tenant_service.backup_user_with_discovery(
        str(tenant.id), str(user.id), tasks, db=request_db,
        principal={"id": str(uuid4()), "email": "initiator@example.invalid"}))
    assert request_db.row.actor_email == "initiator@example.invalid"
    assert out["accepted"] is True
    asyncio.run(tasks.tasks[0][0]())

    return out, bg_db, posts


def test_discovery_failure_fails_the_batch_and_queues_nothing(tenant_service, monkeypatch):
    out, bg_db, posts = _run_click(tenant_service, monkeypatch)
    assert posts == [], "a failed discovery must not queue a user-only backup"
    failed = [(s, p) for s, p in bg_db.sql if "backup_batches" in s and "FAILED" in s]
    assert failed and failed[0][1]["bid"] == out["batchId"], bg_db.sql


@pytest.mark.parametrize("parent_history, child_history, full", [
    (False, False, True),
    (True, True, False),
    (False, True, False),
    (True, False, False),
])
def test_backup_now_requests_full_only_for_fresh_user_scope(
    tenant_service, monkeypatch, parent_history, child_history, full,
):
    from datetime import datetime
    from shared.models import ResourceStatus

    prior = datetime(2026, 1, 1)
    child = SimpleNamespace(id=uuid4(), status=ResourceStatus.DISCOVERED,
                            last_backup_at=prior if child_history else None)
    excluded = SimpleNamespace(id=uuid4(), status=ResourceStatus.INACCESSIBLE, last_backup_at=prior)
    out, _, posts = _run_click(tenant_service, monkeypatch, prior if parent_history else None,
                                [child, excluded])
    [(url, request)] = posts
    assert url.endswith("/backups/trigger-bulk")
    assert request["json"]["batchId"] == out["batchId"]
    assert request["json"]["resourceIds"] == [out["userResourceId"], str(child.id)]
    assert request["json"]["fullBackup"] is full
