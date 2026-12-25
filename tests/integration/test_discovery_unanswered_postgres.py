"""One check without an answer, at every scan: the resource it is about stays, everything else is judged as before."""
import importlib.util
import pathlib
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import select, text

from test_chat_catalogue_postgres import store
from shared import graph_client, models

pytestmark = pytest.mark.integration
_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_ROOT / "workers" / "discovery-worker"))
_spec = importlib.util.spec_from_file_location("discovery_unanswered", _ROOT / "workers/discovery-worker/main.py")
_dw = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_dw)


def _error(status):
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
    return httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(status, request=request))


async def _ready(s, store):
    await s.execute(text("CREATE TABLE IF NOT EXISTS resource_discovery_staging (run_id uuid, tenant_id uuid, resource_type text, external_id text, "
                         "display_name text, email text, metadata json, resource_status text, resource_hash text, azure_subscription_id text, "
                         "azure_resource_group text, azure_region text, discovered_at timestamp, UNIQUE (run_id, tenant_id, resource_type, external_id))"))
    tenant = await s.get(models.Tenant, store.tenant)
    tenant.external_tenant_id, tenant.type, tenant.graph_client_id = "x", models.TenantType.M365, "c"


@pytest.mark.parametrize("scope,kind", [("mailboxes", "SHARED_MAILBOX"), ("todo", "TODO")])
@pytest.mark.parametrize("failure", [500, 503])
async def test_a_deleted_one_goes_a_new_one_comes_and_the_unanswered_one_stays(store, monkeypatch, scope, kind, failure):
    kind, status = models.ResourceType(kind), models.ResourceStatus
    async with store.factory.begin() as s:
        await _ready(s, store)
        (deleted,) = await s.scalars(select(models.Resource))
        deleted.type, deleted.external_id, deleted.status = kind, "deleted", status.ACTIVE
        s.add(models.Resource(tenant_id=store.tenant, type=kind, external_id="broken", display_name="broken", status=status.ACTIVE))

    async def pages(self, url, params=None, **_):
        yield {"value": [{"id": i, "displayName": i, "mail": f"{i}@x.invalid", "userPrincipalName": f"{i}@x.invalid", "accountEnabled": True}
                         for i in ("new", "broken")]}

    async def batch(self, requests, **_):
        return {r.id: SimpleNamespace(status=failure if r.id == "broken" else 200, body={"userPurpose": "shared"}, headers={}) for r in requests}

    async def lists(self, user):
        if user == "broken":
            raise _error(failure)
        return {"value": [{"id": "l"}]}

    monkeypatch.setattr(graph_client.GraphClient, "_iter_pages", pages)
    monkeypatch.setattr(graph_client.GraphClient, "batch", batch)
    monkeypatch.setattr(graph_client.GraphClient, "get_user_todo_lists", lists)
    monkeypatch.setattr(_dw, "async_session_factory", store.factory)
    monkeypatch.setattr(_dw, "decrypt_tenant_secret", AsyncMock(return_value="s"))
    monkeypatch.setattr(_dw, "_emit_discovery_audit", AsyncMock())
    await _dw.discover_tenant(store.tenant, [scope])
    async with store.factory() as s:
        found = {r.external_id: r.status for r in await s.scalars(select(models.Resource).where(models.Resource.type == kind))}
        (run,) = await s.scalars(select(models.DiscoveryRun))
    assert found == {"deleted": status.INACCESSIBLE, "new": status.DISCOVERED, "broken": status.ACTIVE}
    assert (run.status, run.stale_marked_count) == ("COMPLETED", 1)


@pytest.mark.parametrize("raised,ended", [(False, "COMPLETED"), (True, "FAILED")])
async def test_a_scan_fails_only_when_no_scope_answered(store, monkeypatch, raised, ended):
    """Every list of the scope was refused for now: nothing is judged as gone, and the scan itself did not fail."""
    async with store.factory.begin() as s:
        await _ready(s, store)
        (app,) = await s.scalars(select(models.Resource))
        app.type, app.external_id, app.status = models.ResourceType.POWER_APPS, "app", models.ResourceStatus.ACTIVE

    async def discover(self):
        if raised:
            raise _error(503)
        found = graph_client.Discovered()
        found.unread(_error(503), "POWER_APPS", "POWER_AUTOMATE", "POWER_BI")
        return found

    monkeypatch.setattr(graph_client.GraphClient, "discover_power_platform", discover)
    monkeypatch.setattr(_dw, "async_session_factory", store.factory)
    monkeypatch.setattr(_dw, "decrypt_tenant_secret", AsyncMock(return_value="s"))
    monkeypatch.setattr(_dw, "_emit_discovery_audit", AsyncMock())
    try:
        await _dw.discover_tenant(store.tenant, ["power_platform"])
    except Exception:
        assert raised
    async with store.factory() as s:
        (run,) = await s.scalars(select(models.DiscoveryRun))
        (app,) = await s.scalars(select(models.Resource).where(models.Resource.type == models.ResourceType.POWER_APPS))
    assert (run.status, app.status) == (ended, models.ResourceStatus.ACTIVE)
