"""Verify Fabric pagination and operation responses without credentials."""
from unittest.mock import AsyncMock

import httpx
import pytest

from shared.power_bi_client import PowerBIClient
from shared.power_bi_snapshot import fabric_definition

pytestmark = pytest.mark.asyncio
OP = PowerBIClient.FABRIC_BASE_URL + "/operations/test"


async def test_inventory_fetches_continuations_and_preserves_filter():
    client = PowerBIClient("test")
    client._request_json = AsyncMock(side_effect=[
        {"value": [{"id": "a"}], "continuationToken": "next"}, {"value": [{"id": "b"}]}])
    assert await client.list_fabric_items("w", "Report") == [{"id": "a"}, {"id": "b"}]
    assert client._request_json.await_args.kwargs["params"] == {"type": "Report", "continuationToken": "next"}


@pytest.mark.parametrize("page", [{}, {"value": [], "continuationUri": "invalid"},
                                  {"value": [], "continuationToken": "repeated"}])
async def test_inventory_never_accepts_truncated_listing(page):
    client = PowerBIClient("test")
    client._request_json = AsyncMock(return_value=page)
    with pytest.raises(ValueError):
        await client.list_fabric_items("w")


@pytest.mark.parametrize("status", ["Failed", "Cancelled", "Unknown", "Succeeded"])
async def test_update_requires_terminal_success_without_result_fetch(status):
    client = PowerBIClient("test")
    client._request = AsyncMock(side_effect=[
        httpx.Response(202, headers={"Location": OP}),
        httpx.Response(200, json={"status": "Running"}, headers={"Retry-After": "0"}),
        httpx.Response(200, json={"status": status})])
    op = client.update_item_definition("w", "model", {"parts": []})
    if status == "Succeeded":
        assert await op == {}
    else:
        with pytest.raises(RuntimeError):
            await op
    assert client._request.await_count == 3


async def test_async_creation_fetches_result_and_rejects_unknown_locations():
    client = PowerBIClient("test")
    client._request = AsyncMock(side_effect=[
        httpx.Response(202, headers={"Location": OP}),
        httpx.Response(200, json={"status": "Succeeded"}),
        httpx.Response(201, json={"id": "new"}),
        httpx.Response(202, headers={"Location": "https://other.invalid/v1/operations/test"})])
    assert await client.create_item("w", display_name="model", item_type="SemanticModel") == {"id": "new"}
    assert client._request.await_args.args == ("GET", OP + "/result")
    with pytest.raises(ValueError):
        await client.get_item_definition("w", "report")
    assert client._request.await_count == 4


async def test_definition_accepts_legacy_envelope_and_rejects_missing_parts():
    body = {"parts": [{"path": "report.json", "payload": "e30="}]}
    assert fabric_definition({"definition": body}) == fabric_definition(body) == body
    for broken in (None, {}, {"parts": []}, {"parts": [{"path": "report.json"}]}):
        with pytest.raises(ValueError):
            fabric_definition(broken)
