"""fresh-1 2026-12-06: Entra user restore failed every relationship. PUT /users/{id}/manager/$ref got
a dict as raw content ("Unexpected type for 'content'") and the $ref writes answer 204 with no body,
which _post/_put then parsed as JSON."""
import json

import httpx


async def test_ref_writes_send_json_and_accept_an_empty_204(monkeypatch):
    from shared.graph_client import GraphClient
    seen = []

    def handler(request):
        seen.append((request.method, request.headers.get("content-type"), json.loads(request.content)))
        return httpx.Response(204)
    gc = GraphClient("app", "secret", "tenant")

    async def token():
        return "t"
    monkeypatch.setattr(gc, "_get_token", token)
    gc._http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    base = "https://graph.microsoft.com/v1.0"
    body = {"@odata.id": f"{base}/users/m"}
    assert await gc._put(f"{base}/users/u/manager/$ref", body) == {}
    assert await gc._post(f"{base}/groups/g/members/$ref", body) == {}
    assert await gc._patch(f"{base}/users/u", {"displayName": "U"}) == {}   # PATCH /users answers 204 too
    assert seen == [("PUT", "application/json", body), ("POST", "application/json", body),
                    ("PATCH", "application/json", {"displayName": "U"})]
    await gc.aclose()


async def test_patch_sends_extra_headers(monkeypatch):
    """Planner details PATCH answers 412 without If-Match."""
    from shared.graph_client import GraphClient
    seen = []

    def handler(request):
        seen.append(request.headers.get("if-match"))
        return httpx.Response(204)
    gc = GraphClient("app", "secret", "tenant")

    async def token():
        return "t"
    monkeypatch.setattr(gc, "_get_token", token)
    gc._http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    url = "https://graph.microsoft.com/v1.0/planner/tasks/t/details"
    assert await gc._patch(url, {"description": "d"}, headers={"If-Match": 'W/"e"'}) == {}
    assert seen == ['W/"e"']
    await gc.aclose()
