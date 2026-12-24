"""A group's mail, channels or site that raised was a line in the worker's log; the group said COMPLETED."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from shared import models

pytestmark = pytest.mark.integration
S = models.SnapshotStatus


def _error(status):
    if status is None:
        return RuntimeError("database gone")
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
    return httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(status, request=request))


@pytest.fixture
async def back_up(store, bw, monkeypatch):
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    monkeypatch.setattr(bw.azure_storage_manager, "get_shard_for_resource", lambda *a: None)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "test"
    worker.flush_version_rows, worker._check_snapshot_anomaly = AsyncMock(return_value=0), AsyncMock()
    worker.update_resource_backup_info = AsyncMock()
    worker.get_sla_policy = AsyncMock(return_value=SimpleNamespace(backup_entra_id=False))
    worker._owned_elsewhere = AsyncMock(return_value=False)

    async def run(kind, part, error, *, no_site=False):
        """One backup of the group (or team) in which ``part`` raises ``error``: (status, named gaps, reason)."""
        for name in ("backup_group_mailbox_content", "_backup_team_channels"):
            setattr(worker, name, AsyncMock(return_value=(1, 1), side_effect=error if part == name else None))
        worker.backup_sharepoint = AsyncMock(return_value={"item_count": 1}, side_effect=error if part == "backup_sharepoint" else None)
        site = AsyncMock(return_value={"id": "h,1,2"}, side_effect=_error(404) if no_site else error if part == "root" else None)
        graph = SimpleNamespace(GRAPH_URL="https://graph.test", _get=site, get_teams_channels=AsyncMock(return_value={"value": []}))
        scope = await store.new_scope()
        async with store.factory.begin() as s:
            resource = await s.get(models.Resource, store.resource)
            resource.type, resource.external_id = kind, "g"
            resource.extra_data = {"group_types": ["Unified"], "mail_enabled": True, "has_team": True}
            (await s.get(models.Snapshot, scope.snapshot_id)).extra_data = {}
        async with store.factory() as s:
            resource, snapshot, tenant = [await s.get(m, i) for m, i in (
                (models.Resource, store.resource), (models.Snapshot, scope.snapshot_id), (models.Tenant, store.tenant))]
        if kind == models.ResourceType.TEAMS_CHANNEL:
            result = await worker._backup_teams_resource(resource, tenant, snapshot, graph, None, message={})
        else:
            result = await worker._backup_entra_resource(resource, tenant, snapshot, graph, None, {})
        async with store.factory() as s:
            await worker.complete_snapshot(s, snapshot, result)
        async with store.factory() as s:
            row = await s.get(models.Snapshot, scope.snapshot_id)
        gaps = {k: g["names"] for k, g in ((row.extra_data or {}).get("capture_gaps") or {}).items()}
        return row.status, gaps, (row.extra_data or {}).get("degraded_reason")
    return run


GROUP = [("backup_group_mailbox_content", "Group mailbox"), ("_backup_team_channels", "Team channels"),
         ("backup_sharepoint", "Team site"), ("root", "Team site")]


@pytest.mark.parametrize("part,name", GROUP)
async def test_a_part_of_a_group_that_raised_is_named(back_up, part, name):
    for status in (503, None):
        found = await back_up(models.ResourceType.M365_GROUP, part, _error(status))
        assert found[:2] == (S.PARTIAL, {f"part_not_read_{status}" if status else "part_unfinished": [name]}) and name in found[2]
    assert await back_up(models.ResourceType.M365_GROUP, part, _error(403)) == (S.COMPLETED, {"part_not_read_403": [name]}, None)


@pytest.mark.parametrize("part,name", [p for p in GROUP if p[1] != "Team channels"])
async def test_a_part_of_a_team_that_raised_is_named(back_up, part, name):
    status, gaps, reason = await back_up(models.ResourceType.TEAMS_CHANNEL, part, _error(503))
    assert (status, gaps) == (S.PARTIAL, {"part_not_read_503": [name]}) and name in reason


@pytest.mark.parametrize("kind", [models.ResourceType.M365_GROUP, models.ResourceType.TEAMS_CHANNEL])
async def test_a_group_without_a_site_has_nothing_missing(back_up, kind):
    assert await back_up(kind, None, None, no_site=True) == (S.COMPLETED, {}, None)
    assert await back_up(kind, None, None) == (S.COMPLETED, {}, None)


async def test_a_mail_listing_noted_by_the_mail_backup_is_not_named_twice(back_up):
    error = _error(403)
    error.gap_noted = True
    assert await back_up(models.ResourceType.M365_GROUP, "backup_group_mailbox_content", error) == (S.COMPLETED, {}, None)


@pytest.mark.parametrize("part", [p[0] for p in GROUP])
async def test_a_stop_inside_a_part_is_no_gap(back_up, bw, part):
    """A cancel or a lost lease ends the turn. Named as a lost part, the group would go on without the lease."""
    for stop in (bw.JobCancelledMidFlight, bw.ChatCatalogueWorkLeaseMoved):
        with pytest.raises(stop):
            await back_up(models.ResourceType.M365_GROUP, part, stop("stop"))


@pytest.mark.parametrize("kind", [models.ResourceType.M365_GROUP, models.ResourceType.TEAMS_CHANNEL])
async def test_a_site_that_was_there_and_then_answers_404_is_named(back_up, kind):
    """Only a group whose site was never found has none."""
    assert await back_up(kind, "backup_sharepoint", _error(404)) == (S.COMPLETED, {"part_not_read_404": ["Team site"]}, None)
