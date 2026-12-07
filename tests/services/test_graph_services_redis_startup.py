"""Services that call Graph connect the admission coordinator at startup, like the workers.

tenant-service ran for weeks with no REDIS_PASSWORD: Redis refused it, nothing failed at boot,
and every per-user Backup-now skipped mail/OneDrive/calendar. A refused coordinator must stop
the pod at startup, where it shows as CrashLoopBackOff, instead of failing each Graph call.
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import sys
from pathlib import Path

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

import pytest

from shared.provider_read import ProviderReadError

_ROOT = Path(__file__).resolve().parents[2]


def _load(service):
    folder = str(_ROOT / "services" / service)
    sys.path.insert(0, folder)
    try:
        spec = importlib.util.spec_from_file_location(f"{service}_redis_startup", f"{folder}/main.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        sys.path.remove(folder)


@pytest.fixture
def refused(monkeypatch):
    from shared.graph_rate_limiter import graph_rate_limiter

    async def refuse():
        raise ProviderReadError("coordinator_unavailable", retry_after=5)

    monkeypatch.setattr(graph_rate_limiter, "maybe_init_redis", refuse)


def test_tenant_service_startup_fails_when_coordinator_refuses(refused):
    mod = _load("tenant-service")

    async def boot():
        async with mod.lifespan(mod.app):
            pass

    with pytest.raises(ProviderReadError):
        asyncio.run(boot())


def test_audit_service_startup_fails_when_coordinator_refuses(refused):
    mod = _load("audit-service")
    with pytest.raises(ProviderReadError):
        asyncio.run(mod.startup())
