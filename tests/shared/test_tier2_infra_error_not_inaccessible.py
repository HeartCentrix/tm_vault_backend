"""Our own Redis/admission being down never marks a user's workload INACCESSIBLE.

TM test 2026-12-08: tenant-service had no REDIS_PASSWORD, so every Graph call failed in
graph_rate_limiter ("coordinator_unavailable") before reaching Microsoft. Discovery stamped
mail/OneDrive/calendar discovery_pending -> INACCESSIBLE, Backup-now skipped them and the batch
finished COMPLETE with only the user record + contacts. A coordinator outage says nothing about
the mailbox: discovery must raise so the caller fails the run loudly.
"""
from __future__ import annotations

import os

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

import pytest

from shared.provider_read import ProviderReadError


def _graph(monkeypatch, error):
    from shared import archive_graph, config
    from shared.graph_client import GraphClient
    monkeypatch.setattr(config.settings, "ARCHIVE_BACKUP_ENABLED", False)
    monkeypatch.setattr(archive_graph, "ARCHIVE_BACKUP_ENABLED", False)
    graph = GraphClient("app", "secret", "tenant")

    async def get(url, params=None):
        raise error

    monkeypatch.setattr(graph, "_get", get)
    return graph


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["coordinator_unavailable", "coordinator_unconfigured"])
async def test_coordinator_outage_raises_instead_of_inaccessible_marker(monkeypatch, stage):
    graph = _graph(monkeypatch, ProviderReadError(stage, retry_after=5, attempts=3))
    with pytest.raises(ProviderReadError) as exc:
        await graph.discover_user_content("u1", workloads=("mail",))
    assert exc.value.stage == stage


@pytest.mark.asyncio
async def test_graph_503_still_degrades_to_pending_marker(monkeypatch):
    """Control: a real Microsoft-side transient keeps the old self-healing marker."""
    graph = _graph(monkeypatch, ProviderReadError("graph_get", status=503, attempts=3))
    rows = await graph.discover_user_content("u1", workloads=("mail",))
    assert rows[0]["metadata"].get("discovery_pending") is True
