"""Read-only batch consumers retain proven results and explicitly retry gaps."""
import ast
import asyncio
import os
from pathlib import Path
from typing import Any, Dict, List, Tuple

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

import pytest

from shared.graph_batch import BatchReadError, BatchResponse
from shared.graph_client import GraphClient
from shared.provider_admission import ProviderDeferred
from shared.provider_runtime import ProviderBudgetExhausted, ProviderTurnDeferred


@pytest.fixture
def client():
    return GraphClient("app", "secret", "tenant")


async def test_share_resolution_reuses_partial_reads_without_negative_caching_missing_urls(client):
    healthy, denied, missing = [f"https://tenant.sharepoint.com/{name}" for name in ("healthy", "denied", "missing")]
    item = {"id": "item", "size": 3, "@microsoft.graph.downloadUrl": "https://example.invalid/content"}

    async def batch(requests):
        raise BatchReadError("batch_transport", {
            requests[0].id: BatchResponse(requests[0].id, 200, {}, item),
            requests[1].id: BatchResponse(requests[1].id, 404, {}, {}),
        })

    client.batch = batch
    out = await client.resolve_shares_batch([healthy, denied, missing])

    assert out == {healthy: item, denied: None}
    assert client._is_url_unreachable(denied)
    assert not client._is_url_unreachable(healthy)
    assert not client._is_url_unreachable(missing)


@pytest.mark.parametrize("method", ["resolve_shares_batch", "list_file_versions_batch"])
@pytest.mark.parametrize("kind", ["defer", "deadline", "turn_defer", "cancel"])
async def test_partial_read_consumers_preserve_control_flow(client, method, kind):
    failure = {
        "defer": ProviderDeferred(None, 60),
        "deadline": ProviderBudgetExhausted("original deadline exhausted"),
        "turn_defer": ProviderTurnDeferred(ProviderDeferred(None, 60)),
        "cancel": asyncio.CancelledError(),
    }[kind]

    async def batch(requests):
        raise failure

    client.batch = batch
    args = (["https://tenant.sharepoint.com/a"],) if method == "resolve_shares_batch" else ("drive", ["a"])
    with pytest.raises(type(failure)) as raised:
        await getattr(client, method)(*args)
    assert raised.value is failure
    assert client._unreachable_urls == {}


async def test_version_lists_reuse_partial_results_and_mark_missing_for_fallback(client):
    versions = [{"id": "version-1", "size": 3}]

    async def batch(requests):
        raise BatchReadError("response_byte_limit", {
            "0": BatchResponse("0", 200, {}, {"value": versions}),
            "1": BatchResponse("1", 404, {}, {}),
        })

    client.batch = batch
    assert await client.list_file_versions_batch("drive", ["healthy", "deleted", "missing"]) == {
        "healthy": versions, "deleted": [], "missing": None,
    }


@pytest.mark.parametrize("body", [None, {}, {"value": None}, {"value": "invalid"},
    {"value": [{"id": "first"}], "@odata.nextLink": "next"}])
async def test_unproven_version_collection_requires_fallback(client, body):
    async def batch(requests):
        return {"0": BatchResponse("0", 200, {}, body)}

    client.batch = batch
    assert await client.list_file_versions_batch("drive", ["unproven", "missing"]) == {
        "unproven": None, "missing": None,
    }


async def test_confirmed_empty_version_collection_stays_empty(client):
    async def batch(requests):
        return {"0": BatchResponse("0", 200, {}, {"value": []})}

    client.batch = batch
    assert await client.list_file_versions_batch("drive", ["empty"]) == {"empty": []}


async def test_version_coordinator_refetches_only_unresolved_items(client):
    path = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
    tree = ast.parse(path.read_text())
    coordinator = next(node for node in tree.body if isinstance(node, ast.ClassDef)
                       and node.name == "VersionListCoordinator")
    namespace = dict(asyncio=asyncio, List=List, Dict=Dict, Tuple=Tuple, Any=Any)
    exec(compile(ast.Module(body=[coordinator], type_ignores=[]), str(path), "exec"), namespace)
    healthy_versions, fallback_versions = [{"id": "cached-version"}], [{"id": "fallback-version"}]
    fetched = []

    async def batch(requests):
        raise BatchReadError("batch_transport", {
            "0": BatchResponse("0", 200, {}, {"value": healthy_versions}),
            "2": BatchResponse("2", 404, {}, {}),
        })

    async def list_versions(drive_id, item_id):
        fetched.append(item_id)
        return fallback_versions

    client.batch, client.list_file_versions = batch, list_versions
    coord = namespace["VersionListCoordinator"](client, "drive")
    futures = [asyncio.get_running_loop().create_future() for _ in range(3)]
    await coord._flush(list(zip(["healthy", "missing", "deleted"], futures)))

    assert fetched == ["missing"]
    assert [future.result() for future in futures] == [healthy_versions, fallback_versions, []]


async def test_single_and_batch_preserve_file_endpoints_and_encode_web_links_once(client):
    import base64
    from urllib.parse import unquote
    web = "https://tenant.sharepoint.com/:x:/r/sites/Dept/猫%20%23%25.xlsx?web=1&v=a%2Bb"
    token = base64.b64encode(web.encode()).decode().rstrip("=").replace("+", "-").replace("/", "_")
    item = {"id": "i", "parentReference": {"driveId": "b!drive"}}
    cases = {
        " " + web + "#page=2": f"/shares/u!{token}/driveItem",
        f"{client.GRAPH_URL}/shares/u!{token}/driveItem/content": f"/shares/u!{token}/driveItem",
        f"{client.GRAPH_URL}/drives/b%21drive/items/i?select=id": "/drives/b!drive/items/i",
        f"{client.GRAPH_URL}/users/user/drive/items/i/content": "/users/user/drive/items/i",
    }
    calls = []

    async def batch(requests):
        calls.extend(unquote(r.url) for r in requests)
        return {r.id: BatchResponse(r.id, 200, {}, item) for r in requests}

    async def get(url):
        assert url.startswith(client.GRAPH_URL + "/")
        calls.append(unquote(url[len(client.GRAPH_URL):]))
        return item

    client.batch, client._get = batch, get
    assert await client.resolve_shares_batch(list(cases)) == dict.fromkeys(cases, item)
    for url in cases:
        assert await client.resolve_share_to_drive_item(url) == item
    assert calls == list(cases.values()) * 2


@pytest.mark.parametrize("status", [400, 401, 423])
async def test_repairable_share_errors_do_not_suppress_next_read(client, status):
    url = "https://tenant.sharepoint.com/plan.pdf"

    async def batch(requests):
        return {r.id: BatchResponse(r.id, status, {}, {}) for r in requests}

    async def get(url):
        return {"id": "item"}

    client.batch, client._get = batch, get
    assert await client.resolve_shares_batch([url]) == {url: None}
    assert await client.resolve_share_to_drive_item(url) == {"id": "item"}


def test_share_denial_expires_and_cannot_cross_client_or_app(client, monkeypatch):
    from types import SimpleNamespace
    from shared import graph_client

    url = "https://tenant.sharepoint.com/file"
    clock = [100]
    monkeypatch.setattr(graph_client, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    client._mark_url_unreachable(url, 403)
    assert client._is_url_unreachable(url)
    assert not GraphClient("app", "secret", "other")._is_url_unreachable(url)
    client.client_id = "other-app"
    assert not client._is_url_unreachable(url)
    client.client_id = "app"
    clock[0] += 61
    assert not client._is_url_unreachable(url)


async def test_drive_path_keeps_literal_bang_and_discards_wrong_http_200(client):
    url = client.GRAPH_URL + "/drives/b%21drive/root:/Docs/Plan%23A.pdf:/content"
    parent = {"driveId": "b!drive"}
    wanted = {"id": "i", "name": "Plan#A.pdf", "file": {}, "parentReference": parent}
    replies = [
        {"id": "root", "folder": {}, "root": {}, "parentReference": parent},
        dict(wanted, name="Different.pdf"), wanted,
    ]
    paths = []

    async def batch(requests):
        request, = requests
        paths.append(request.url)
        return {request.id: BatchResponse(request.id, 200, {}, replies.pop(0))}

    client.batch = batch
    assert await client.resolve_shares_batch([url]) == {}
    assert await client.resolve_shares_batch([url]) == {}
    assert await client.resolve_shares_batch([url]) == {url: wanted}
    assert paths == ["/drives/b!drive/root:/Docs/Plan%23A.pdf"] * 3


@pytest.mark.parametrize("matched", [True, False])
async def test_graph_list_item_guid_requires_matching_sharepoint_identity(client, matched):
    guid = "5103502a-b734-42ca-9aaf-012ed908bef6"
    url = client.GRAPH_URL + "/drives/b!drive/items/" + guid + "/content"
    path = "/drives/b!drive/items/" + guid + "?$expand=listItem($select=sharepointIds)"
    result = {"id": "canonical", "file": {}, "parentReference": {"driveId": "b!drive"},
              "listItem": {"sharepointIds": {"listItemUniqueId": guid.upper() if matched else "wrong"}}}
    calls = []

    async def get(link):
        calls.append(link)
        return result

    async def batch(requests):
        req, = requests
        calls.append(req.url)
        return {req.id: BatchResponse(req.id, 200, {}, result)}

    client.batch, client._get = batch, get
    assert await client.resolve_share_to_drive_item(url) == (result if matched else None)
    assert await client.resolve_shares_batch([url]) == ({url: result} if matched else {})
    assert calls == [client.GRAPH_URL + path, path]


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("status", [400, 404])
@pytest.mark.parametrize("wait", [False, True])
async def test_failed_share_uses_library_once_without_negative_caching(client, monkeypatch, batch, status, wait, caplog):
    import json
    from shared import chat_trace
    import httpx
    from shared.chat_capture_graph import StrictChatGraphSource

    url = ("https://tenant.sharepoint.com/sites/Team/Docs/Forms/AllItems.aspx"
           "?id=%2Fsites%2FTeam%2FDocs%2FA%2BB%20%23.txt")
    file = {"id": "key", "name": "A+B #.txt", "file": {}, "parentReference": {"driveId": "b!docs"}}
    headers = {"Retry-After": "60"} if wait else {}
    error = {"error": {"code": "invalidRequest" if status == 400 else "itemNotFound"}}
    requests = []
    paths = []

    async def one(endpoint):
        requests.append(endpoint)
        response = httpx.Response(status, headers=headers, json=error, request=httpx.Request("GET", endpoint))
        response.raise_for_status()

    async def many(items):
        requests.extend(i.url for i in items)
        return {i.id: BatchResponse(i.id, status, headers, error) for i in items}

    async def read(self, endpoint, **kw):
        assert self._client is client
        path = endpoint.removeprefix(client.GRAPH_URL)
        paths.append(path)
        return {
            "/sites/tenant.sharepoint.com": {"id": "host"},
            "/sites/tenant.sharepoint.com:/sites/Team": {"id": "site"},
            "/sites/site/drives": {"value": [{"id": "b!docs", "webUrl": "https://tenant.sharepoint.com/sites/Team/Docs"}]},
            "/drives/b!docs/root:/A%2BB%20%23.txt": file,
        }[path]

    monkeypatch.setattr(StrictChatGraphSource, "_json", read)
    client._get, client.batch = one, many
    context = ("5844620c-68d5-4d26-b1e8-9cb365edf36f", "chat", "parent", "att")
    with chat_trace.batch({url: context}) if batch else chat_trace.reference(*context, url):
        result = (await client.resolve_shares_batch([url, url]))[url] if batch else await client.resolve_share_to_drive_item(url)
    rows = [json.loads(r.getMessage().split(chat_trace.MARKER)[1]) for r in caplog.records
            if r.getMessage().startswith(chat_trace.MARKER)]
    assert rows[0]["path"].endswith("/shares/[redacted]/driveItem")
    assert rows[0]["status"] == status and rows[0]["source_url"] == url
    assert rows[0]["stage"] == ("batch" if batch else "legacy_single")
    assert "u!" not in json.dumps(rows)
    assert len(requests) == 1 and "/shares/u!" in requests[0]
    assert result == (None if wait else file)
    assert len(paths) == (0 if wait else 4)
    assert not client._is_url_unreachable(url)


async def test_a_raw_hash_in_a_file_name_is_read_both_ways(client):
    """Mail reference attachments and the legacy chat path (dev tenant 2026-12-22, B-2): the link was cut at the
    first '#', so ".../plan a#b.docx" asked for ".../plan a" and the file was kept as a link without bytes."""
    from shared.graph_file_reference import share_path
    name = "https://tenant.sharepoint.com/d/plan%20a%23b.docx"
    item, asked = {"id": "item"}, []

    async def batch(requests):
        asked.extend(r.url for r in requests)
        return {r.id: BatchResponse(r.id, 200 if r.url == share_path(name) else 404, {}, item if r.url == share_path(name) else {})
                for r in requests}

    async def get(url):
        asked.append(url.removeprefix(client.GRAPH_URL))
        if asked[-1] != share_path(anchor + "%23b"):
            raise httpx.HTTPStatusError("missing", request=httpx.Request("GET", url), response=httpx.Response(404, json={}))
        return item

    raw = "https://tenant.sharepoint.com/d/plan%20a#b.docx"
    client.batch, client._get = batch, get
    assert await client.resolve_shares_batch([raw]) == {raw: item}
    # The batch asks one reading; a miss is left to the single path, which asks the other.
    anchor = "https://tenant.sharepoint.com/d/readme"
    assert await client.resolve_shares_batch([anchor + "#b"]) == {}
    assert await client.resolve_share_to_drive_item(anchor + "#b") == item
    assert asked == [share_path(name), share_path(anchor), share_path(anchor), share_path(anchor + "%23b")]
