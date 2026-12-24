"""A list Microsoft was too busy for made a group's plans, a user's To Do or every app of an environment look gone: discovery
marked them INACCESSIBLE and their backups stopped without a word."""
import asyncio
import importlib.util
import os
import pathlib
import sys
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_ROOT))
sys.path.insert(0, str(_ROOT / "workers" / "discovery-worker"))
_spec = importlib.util.spec_from_file_location("discovery_unproven", _ROOT / "workers/discovery-worker/main.py")
_dw = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_dw)

from shared import graph_client, power_platform_client  # noqa: E402


def _error(status):
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
    return httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(status, request=request))


def _scan(monkeypatch, scope, graph):
    """The resource types this scan may mark as gone, and the ids it staged."""
    staged = []

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def commit(self):
            pass

    async def stage(db, run_id, tenant_id, rows):
        staged.extend(r["external_id"] for r in rows)
        return len(rows)

    monkeypatch.setattr(_dw, "async_session_factory", Session)
    monkeypatch.setattr(_dw, "_stage_rows", stage)
    _, proven, _ = asyncio.run(_dw._discover_and_stage_scopes(graph, [scope], uuid.uuid4(), uuid.uuid4()))
    return {t.value for t in proven}, staged


@pytest.mark.parametrize("scope,kind,listing,call", [
    ("planner", "PLANNER", "discover_groups", "get_planner_plans_for_group"),
    ("todo", "TODO", "discover_users", "get_user_todo_lists")])
@pytest.mark.parametrize("error,proven", [(None, True), (_error(403), True), (_error(400), True), (_error(503), False), (httpx.ReadTimeout("slow"), False)])
def test_a_probe_that_failed_marks_nobody_as_gone(monkeypatch, scope, kind, listing, call, error, proven):
    graph = graph_client.GraphClient.__new__(graph_client.GraphClient)
    monkeypatch.setattr(graph, listing, AsyncMock(return_value=[
        {"external_id": i, "display_name": i, "metadata": {"mail_enabled": True}} for i in ("a", "b")]), raising=False)

    async def probe(key):
        if key == "b" and error:
            raise error
        return {"value": [{"id": "x"}]}

    monkeypatch.setattr(graph, call, probe, raising=False)
    found, staged = _scan(monkeypatch, scope, graph)
    assert (kind in found) == proven and "a" in staged


def test_an_environment_whose_apps_could_not_be_listed_marks_no_app_as_gone(monkeypatch):
    class Platform:
        def __init__(self, **_):
            self.list_environments = AsyncMock(return_value={"value": [{"name": "e", "properties": {}}]})
            self.list_apps = AsyncMock(side_effect=_error(503))
            self.list_flows = AsyncMock(return_value={"value": [{"name": "f", "properties": {}}]})
            self.list_dlp_policies = AsyncMock(return_value={"value": []})

    monkeypatch.setattr(power_platform_client, "PowerPlatformClient", Platform)
    monkeypatch.setattr(graph_client, "PowerBIClient", lambda **_: SimpleNamespace(
        list_workspaces=AsyncMock(side_effect=_error(403)), refresh_token=None))
    graph = graph_client.GraphClient.__new__(graph_client.GraphClient)
    graph.client_id = graph.client_secret = graph.tenant_id = "x"
    graph.power_bi_refresh_token = None
    found, staged = _scan(monkeypatch, "power_platform", graph)
    assert found == {"POWER_AUTOMATE"} and "flow_f" in staged
