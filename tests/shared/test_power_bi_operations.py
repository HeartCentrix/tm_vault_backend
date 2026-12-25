"""Verify Fabric pagination and operation responses without credentials."""
from collections import Counter
from unittest.mock import AsyncMock

import httpx
import pytest

from shared.power_bi_client import PowerBIClient
from shared.power_bi_snapshot import fabric_definition

pytestmark = pytest.mark.asyncio
OP = PowerBIClient.FABRIC_BASE_URL + "/operations/test"
REGIONAL = "https://wabi-us-east2-b-primary-redirect.analysis.windows.net/v1/operations/test"
DEFINITION = {"definition": {"parts": [{"path": "a", "payload": "e30="}]}}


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


async def test_async_creation_fetches_result():
    client = PowerBIClient("test")
    client._request = AsyncMock(side_effect=[
        httpx.Response(202, headers={"Location": OP}),
        httpx.Response(200, json={"status": "Succeeded"}),
        httpx.Response(201, json={"id": "new"})])
    assert await client.create_item("w", display_name="model", item_type="SemanticModel") == {"id": "new"}
    assert client._request.await_args.args == ("GET", OP + "/result")


def _http(monkeypatch, answer):
    """The real client over a fake network: ``answer(request, how many of this url before)``."""
    asked, waits = [], []

    def respond(request):
        asked.append(request)
        return answer(request, Counter(str(r.url) for r in asked)[str(request.url)] - 1)

    async def sleep(seconds):
        waits.append(seconds)

    real = httpx.AsyncClient
    monkeypatch.setattr("shared.power_bi_client.httpx.AsyncClient", lambda **_: real(transport=httpx.MockTransport(respond)))
    monkeypatch.setattr("shared.power_bi_client.asyncio.sleep", sleep)
    client = PowerBIClient("t", "c", "s")
    client.wait_left = 600.0
    tokens = Counter()

    async def token(scope):
        if scope not in client._token_cache:
            tokens["minted"] += 1
            client._token_cache[scope] = (f"token-{tokens['minted']}", None)
        return client._token_cache[scope][0]

    monkeypatch.setattr(client, "_get_token", token)
    return client, asked, waits


@pytest.mark.parametrize("headers", [{"Location": OP}, {"Location": REGIONAL}, {"Location": REGIONAL + "/"},
                                     {"Location": "https://other.invalid/x", "x-ms-operation-id": "test"}])
@pytest.mark.parametrize("call", ["backup", "restore"])
async def test_an_operation_is_asked_for_at_our_own_address_only(monkeypatch, headers, call):
    """Fabric may name a regional host in Location. The token must not go there, and the definition must not be lost."""
    def answer(request, before):
        if request.method == "POST":
            return httpx.Response(202, headers=headers)
        return httpx.Response(200, json=DEFINITION if request.url.path.endswith("/result") else {"status": "Succeeded"})
    client, asked, _ = _http(monkeypatch, answer)
    if call == "backup":
        assert await client.get_item_definition("w", "report") == DEFINITION
    else:
        assert await client.update_item_definition("w", "report", {"parts": []}) == {}
    assert {r.url.host for r in asked} == {"api.fabric.microsoft.com"}
    assert [str(r.url) for r in asked if r.method == "GET"] == [OP] + [OP + "/result"] * (call == "backup")


@pytest.mark.parametrize("headers", [{}, {"Location": "https://api.fabric.microsoft.com/"}, {"x-ms-operation-id": "a/../b"}])
async def test_an_operation_without_a_name_is_an_error(monkeypatch, headers):
    client, asked, _ = _http(monkeypatch, lambda *_: httpx.Response(202, headers=headers))
    with pytest.raises(RuntimeError, match="names no operation"):
        await client.get_item_definition("w", "report")
    assert len(asked) == 1


async def test_an_operation_that_ends_without_a_result_is_an_error(monkeypatch):
    def answer(request, before):
        if request.method == "POST":
            return httpx.Response(202, headers={"Location": OP})
        return httpx.Response(204) if request.url.path.endswith("/result") else httpx.Response(200, json={"status": "Succeeded"})
    client, _, _ = _http(monkeypatch, answer)
    with pytest.raises(RuntimeError, match="no result"):
        await client.get_item_definition("w", "report")


@pytest.mark.parametrize("busy,wait", [(httpx.Response(429, headers={"Retry-After": "40"}), 40), (httpx.Response(503), 2),
                                       (httpx.ReadError("reset"), 2)])
async def test_a_busy_answer_is_repeated(monkeypatch, busy, wait):
    def answer(request, before):
        if before:
            return httpx.Response(200, json=DEFINITION)
        if isinstance(busy, Exception):
            raise busy
        return httpx.Response(busy.status_code, headers=busy.headers)
    client, asked, waits = _http(monkeypatch, answer)
    assert await client.get_item_definition("w", "report") == DEFINITION
    assert len(asked) == 2 and waits == [wait]


@pytest.mark.parametrize("status,retry_after,patience,sent", [(429, "1", 600.0, 4), (500, None, 600.0, 4), (429, "700", 600.0, 1),
                                                              (429, "1", 0.0, 1), (400, None, 600.0, 1), (403, None, 600.0, 1)])
async def test_repeats_end(monkeypatch, status, retry_after, patience, sent):
    client, asked, _ = _http(monkeypatch, lambda *_: httpx.Response(status, headers={"Retry-After": retry_after} if retry_after else {}))
    client.wait_left = patience
    with pytest.raises(httpx.HTTPStatusError) as raised:
        await client.get_item_definition("w", "report")
    assert raised.value.response.status_code == status and len(asked) == sent


@pytest.mark.parametrize("failure,sent", [(500, 1), (None, 1), (429, 2)])
async def test_a_write_is_only_sent_again_when_microsoft_did_not_run_it(monkeypatch, failure, sent):
    def answer(request, before):
        if before:
            return httpx.Response(200, json={"id": "new"})
        if failure is None:
            raise httpx.ReadError("reset")
        return httpx.Response(failure)
    client, asked, _ = _http(monkeypatch, answer)
    if failure == 429:
        assert await client.create_item("w", display_name="m", item_type="Report") == {"id": "new"}
    else:
        with pytest.raises(httpx.HTTPError):
            await client.create_item("w", display_name="m", item_type="Report")
    assert len(asked) == sent


async def test_a_401_is_asked_once_more_with_a_new_token(monkeypatch):
    client, asked, _ = _http(monkeypatch, lambda *_: httpx.Response(401))
    with pytest.raises(httpx.HTTPStatusError):
        await client.list_workspaces()
    assert [r.headers["Authorization"] for r in asked] == ["Bearer token-1", "Bearer token-2"]


async def test_a_cut_off_answer_is_no_answer(monkeypatch):
    """A broken JSON body counted as Microsoft's own answer: named, and never asked for again."""
    client, _, _ = _http(monkeypatch, lambda *_: httpx.Response(200, content=b'{"value": [{"id": '))
    with pytest.raises(httpx.RemoteProtocolError):
        await client.list_workspaces()


async def test_a_token_that_was_refused_keeps_its_answer(monkeypatch):
    real = httpx.AsyncClient
    monkeypatch.setattr("shared.power_bi_client.httpx.AsyncClient",
                        lambda **_: real(transport=httpx.MockTransport(lambda r: httpx.Response(400, json={"error": "invalid_grant"}))))
    monkeypatch.setattr("shared.power_bi_client.asyncio.sleep", AsyncMock())
    with pytest.raises(RuntimeError) as raised:
        await PowerBIClient("t", "c", "s").list_workspaces()
    assert raised.value.__cause__.response.status_code == 400


async def test_definition_accepts_legacy_envelope_and_rejects_missing_parts():
    body = {"parts": [{"path": "report.json", "payload": "e30="}]}
    assert fabric_definition({"definition": body}) == fabric_definition(body) == body
    for broken in (None, {}, {"parts": []}, {"parts": [{"path": "report.json"}]}):
        with pytest.raises(ValueError):
            fabric_definition(broken)
