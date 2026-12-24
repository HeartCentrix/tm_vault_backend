"""A list Microsoft was too busy for made a shared mailbox, a group's plans or every app of an environment look gone: discovery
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
    """The resource types this scan may mark as gone, the ids it staged and the resources whose own check got no answer."""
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
    _, proven, answered, unanswered = asyncio.run(_dw._discover_and_stage_scopes(graph, [scope], uuid.uuid4(), uuid.uuid4()))
    assert answered == 1   # the scan of one scope is not "all scopes failed"
    return {t.value for t in proven}, staged, unanswered


@pytest.mark.parametrize("scope,kind,listing,call", [
    ("planner", "PLANNER", "discover_groups", "get_planner_plans_for_group"),
    ("todo", "TODO", "discover_users", "get_user_todo_lists")])
@pytest.mark.parametrize("error,proven", [(None, True), (_error(403), True), (_error(400), True), (_error(503), False), (httpx.ReadTimeout("slow"), False)])
def test_a_probe_that_failed_leaves_only_its_own_resource_open(monkeypatch, scope, kind, listing, call, error, proven):
    graph = graph_client.GraphClient.__new__(graph_client.GraphClient)
    monkeypatch.setattr(graph, listing, AsyncMock(return_value=[
        {"external_id": i, "display_name": i, "metadata": {"mail_enabled": True}} for i in ("a", "b")]), raising=False)

    async def probe(key):
        if key == "b" and error:
            raise error
        return {"value": [{"id": "x"}]}

    monkeypatch.setattr(graph, call, probe, raising=False)
    assert _scan(monkeypatch, scope, graph) == ({kind}, ["a"] + ["b"] * (error is None), set() if proven else {f"{kind}:b"})


@pytest.mark.parametrize("settings,messages,proven", [
    (404, None, True), (403, 200, True), (403, 403, True), (400, None, True), (429, 404, True),
    (429, 200, False), (503, 403, False), (403, 503, False), (408, None, False)])
def test_a_shared_mailbox_microsoft_was_too_busy_for_is_not_marked_as_gone(monkeypatch, settings, messages, proven):
    graph = graph_client.GraphClient.__new__(graph_client.GraphClient)

    async def users(url, params=None):
        yield {"value": [{"id": i, "displayName": i, "mail": f"{i}@x.invalid"} for i in ("a", "b")]}

    async def batch(requests):
        def answer(r):
            if r.id == "a":
                return 200, {"userPurpose": "shared"}
            return (settings, {}) if "mailboxSettings" in r.url else (messages, {"value": [{"id": "m"}]})
        return {r.id: SimpleNamespace(status=answer(r)[0], body=answer(r)[1]) for r in requests}

    monkeypatch.setattr(graph, "_iter_pages", users, raising=False)
    monkeypatch.setattr(graph, "batch", batch, raising=False)
    kinds = {"MAILBOX", "SHARED_MAILBOX", "ROOM_MAILBOX"}
    assert _scan(monkeypatch, "mailboxes", graph) == (kinds, ["a"], set() if proven else {f"{kind}:b" for kind in kinds})


@pytest.mark.parametrize("status,failing,kept", [
    (503, "list_environments", {"POWER_BI"}), (503, "list_apps", {"POWER_BI", "POWER_AUTOMATE"}),
    (503, "list_flows", {"POWER_BI", "POWER_APPS"}), (503, "list_workspaces", {"POWER_APPS", "POWER_AUTOMATE"}),
    (503, "every list", set()),
    (403, "list_apps", {"POWER_BI", "POWER_APPS", "POWER_AUTOMATE"})])
def test_a_platform_list_that_failed_marks_none_of_its_kind_as_gone(monkeypatch, status, failing, kept):
    def client(**_):
        rows = {"list_environments": [{"name": "e", "properties": {}}], "list_apps": [{"name": "a", "properties": {}}],
                "list_flows": [{"name": "f", "properties": {}}], "list_dlp_policies": []}
        calls = {name: AsyncMock(return_value={"value": value}) for name, value in rows.items()}
        calls["list_workspaces"] = AsyncMock(return_value=[{"id": "w"}])
        for name in calls if failing == "every list" else [failing]:
            calls[name].side_effect = _error(status)
        return SimpleNamespace(refresh_token=None, **calls)

    monkeypatch.setattr(power_platform_client, "PowerPlatformClient", client)
    monkeypatch.setattr(graph_client, "PowerBIClient", client)
    graph = graph_client.GraphClient.__new__(graph_client.GraphClient)
    graph.client_id = graph.client_secret = graph.tenant_id = "x"
    graph.power_bi_refresh_token = None
    assert _scan(monkeypatch, "power_platform", graph)[0] == kept
