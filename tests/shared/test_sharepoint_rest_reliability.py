"""REST pagination and streaming must fail closed without replaying bytes."""
from contextlib import asynccontextmanager
import os
import json
import secrets

import httpx
import pytest

os.environ.setdefault("JWT_SECRET", secrets.token_hex(32))
from shared.graph_client import GraphClient

HOST = "tenant.sharepoint.com"
WEB = f"https://{HOST}/sites/a/child"


class Interrupted(httpx.AsyncByteStream):
    async def __aiter__(self):
        yield b"abc"
        raise httpx.ReadTimeout("interrupted")


@pytest.fixture
def client_factory(monkeypatch):
    @asynccontextmanager
    async def make(handler):
        client = GraphClient("app", "secret", "tenant")
        state = {"tokens": 0, "calls": 0, "sleeps": []}

        async def token(host):
            assert host == HOST
            state["tokens"] += 1
            return "opaque-token"

        async def route(request):
            state["calls"] += 1
            assert state["calls"] < 100, "unbounded retries"
            return handler(request, state["calls"])

        async def sleep(seconds):
            state["sleeps"].append(seconds)

        async with httpx.AsyncClient(transport=httpx.MockTransport(route)) as http:
            @asynccontextmanager
            async def session():
                yield http
            monkeypatch.setattr(client, "_http_session", session)
            monkeypatch.setattr(client, "_get_sharepoint_token", token)
            monkeypatch.setattr("shared.graph_client.asyncio.sleep", sleep)
            monkeypatch.setattr("shared.graph_client._SHAREPOINT_THROTTLES", {})
            yield client, state
    return make


async def test_denial_after_page_is_not_successful_eof(client_factory):
    def route(req, n):
        if n == 1:
            return httpx.Response(200, json={"value": [{"Id": 1}], "odata.nextLink": WEB + "/_api/web/lists(guid'list')/items?cursor=next"})
        return httpx.Response(403, json={"error": {"code": "accessDenied", "message": "private-url?token=secret"}})
    async with client_factory(route) as (client, state):
        rows = []
        with pytest.raises(Exception, match="403") as exc:
            async for row in client.iter_sharepoint_list_items_via_rest(HOST, WEB, "list"):
                rows.append(row)
        assert rows == [{"Id": 1}]
        assert "secret" not in str(exc.value)
        assert state["tokens"] == 2


@pytest.mark.parametrize("status", [403, 404, 500])
async def test_metadata_failure_is_not_non_file(client_factory, status):
    async with client_factory(lambda r, n: httpx.Response(status)) as (client, _):
        with pytest.raises(Exception, match=str(status)):
            await client.get_sharepoint_file_metadata_via_rest(HOST, WEB, "/sites/a/x")


async def test_malformed_page_is_not_empty_list(client_factory):
    async with client_factory(lambda r, n: httpx.Response(200, json={"error": {}})) as (client, _):
        with pytest.raises(Exception, match="page|payload"):
            _ = [x async for x in client.iter_sharepoint_list_items_via_rest(HOST, WEB, "list")]


async def test_retry_budget_finite_even_retry_after_zero(client_factory):
    async with client_factory(lambda r, n: httpx.Response(429, headers={"Retry-After": "0"})) as (client, state):
        with pytest.raises(Exception, match="429|budget"):
            _ = [x async for x in client.iter_sharepoint_list_items_via_rest(HOST, WEB, "list")]
        assert state["calls"] <= 64 and sum(state["sleeps"]) <= 900


async def test_throttling_past_eight_tries_is_waited_out_not_dropped(client_factory):
    """Railway 19-site run 2026-11-04 (fbf5904): files failed with `status=429 attempts=8` and
    12/19 sites went PARTIAL. Throttling is bounded by time waited, not by a try count."""
    def route(req, n):
        return httpx.Response(429, headers={"Retry-After": "0"}) if n <= 12 else httpx.Response(200, json={"Length": "1"})
    async with client_factory(route) as (client, state):
        assert await client.get_sharepoint_file_metadata_via_rest(HOST, WEB, "/sites/a/x") == {"Length": "1"}
        assert state["calls"] == 13


async def test_server_errors_still_stop_after_eight_tries(client_factory):
    async with client_factory(lambda r, n: httpx.Response(500)) as (client, state):
        with pytest.raises(Exception, match="500"):
            await client.get_sharepoint_file_metadata_via_rest(HOST, WEB, "/sites/a/x")
        assert state["calls"] == 8


async def test_a_throttle_pauses_the_host_for_every_client_in_the_process(client_factory):
    import time
    responses = [httpx.Response(429, headers={"Retry-After": "30"}), httpx.Response(200, json={"Length": "1"})]
    async with client_factory(lambda r, n: responses[n - 1]) as (client, state):
        await client.get_sharepoint_file_metadata_via_rest(HOST, WEB, "/sites/a/x")
        other = GraphClient("app", "secret", "tenant")
        assert other._sharepoint_throttle(HOST) is client._sharepoint_throttle(HOST)
        assert client._sharepoint_throttle(HOST).paused_until > time.time() + 20


async def test_sharepoint_throttling_waits_out_retry_after_instead_of_dropping_items(client_factory):
    """Local 19-site run 2026-11-04: 359 SharePoint 429s; 41 items/lists were dropped because
    the generic budget gives up past 30 s of waiting. Honour Retry-After within a bounded budget."""
    responses = [httpx.Response(429, headers={"Retry-After": "40"}), httpx.Response(429, headers={"Retry-After": "40"}),
                 httpx.Response(200, json={"value": [{"Id": 1}]})]
    async with client_factory(lambda r, n: responses[n - 1]) as (client, state):
        rows = [x async for x in client.iter_sharepoint_list_items_via_rest(HOST, WEB, "list")]
        assert rows == [{"Id": 1}] and state["sleeps"] == pytest.approx([40, 40], abs=0.5)


async def test_long_retry_after_deferred_without_early_retry(client_factory):
    async with client_factory(lambda r, n: httpx.Response(503, headers={"Retry-After": "1000"})) as (client, state):
        with pytest.raises(Exception) as exc:
            _ = [x async for x in client.iter_sharepoint_list_items_via_rest(HOST, WEB, "list")]
        assert getattr(exc.value, "retry_after", None) == 1000
        assert state["calls"] == 1
        assert state["sleeps"] == []


async def test_interrupted_stream_never_replays_prefix(client_factory):
    def route(req, n):
        return httpx.Response(200, stream=Interrupted()) if n == 1 else httpx.Response(200, content=b"abcdef")
    async with client_factory(route) as (client, state):
        received = bytearray()
        with pytest.raises(Exception):
            async for chunk in client.stream_sharepoint_file_via_rest(HOST, WEB, "/sites/a/x", chunk_size=3):
                received.extend(chunk)
        assert received == b"abc"
        assert state["calls"] == 1


async def test_stream_truncation_fails(client_factory):
    async with client_factory(lambda r, n: httpx.Response(200, headers={"Content-Length": "8"}, content=b"abc")) as (client, _):
        with pytest.raises(Exception, match="length|truncated"):
            _ = [x async for x in client.stream_sharepoint_file_via_rest(HOST, WEB, "/sites/a/x")]


async def test_stream_rejects_wrong_etag_and_length(client_factory):
    async with client_factory(lambda r, n: httpx.Response(200, headers={"ETag": '"new"'}, content=b"abc")) as (client, _):
        with pytest.raises(Exception, match="version|ETag"):
            _ = [x async for x in client.stream_sharepoint_file_via_rest(HOST, WEB, "/sites/a/x", expected_size=3, expected_etag='"old"')]


async def test_stream_target_checked_before_credentials(client_factory):
    async with client_factory(lambda r, n: httpx.Response(200, content=b"x")) as (client, state):
        with pytest.raises(ValueError):
            _ = [x async for x in client.stream_sharepoint_file_via_rest(HOST, "https://evil.invalid", "/x")]
        assert state["calls"] == state["tokens"] == 0


from shared.provider_read import ProviderReadError


async def test_list_discovery_preserves_exact_subweb_and_reports_rest_failure(monkeypatch):
    gc = GraphClient('app', 'secret', 'tenant')
    called = []
    async def get(url, params=None, **kwargs):
        if url.endswith('/lists'):
            return {'value': [{'id': 'list', 'webUrl': 'https://tenant.sharepoint.com/sites/main/sub/Lists/L'}]}
        return {'webUrl': 'https://tenant.sharepoint.com/sites/main/sub'}
    async def rest(host, url):
        called.append((host, url))
        raise ProviderReadError('list_collection', status=403)
    monkeypatch.setattr(gc, '_get', get)
    monkeypatch.setattr(gc, '_get_sharepoint_lists_via_rest', rest)
    with pytest.raises(ProviderReadError):
        await gc.get_sharepoint_site_lists('tenant.sharepoint.com,collection,web', strict_rest=True)
    assert called == [('tenant.sharepoint.com', 'https://tenant.sharepoint.com/sites/main/sub')]


async def test_list_discovery_keeps_the_rest_base_type_on_graph_and_rest_only_lists(client_factory, monkeypatch):
    def route(request, _):
        assert "BaseType" in request.url.params["$select"].split(",")
        return httpx.Response(200, json={"value": [
            {"Id": "list", "BaseType": 0, "BaseTemplate": 100},
            {"Id": "library", "BaseType": 1, "BaseTemplate": 109},
        ]})

    async with client_factory(route) as (client, _):
        async def graph(url, **kwargs):
            if url.endswith("/lists"):
                return {"value": [{"id": "list", "list": {"template": "genericList"}}]}
            return {"webUrl": WEB}

        monkeypatch.setattr(client, "_get", graph)
        result = await client.get_sharepoint_site_lists(f"{HOST},collection,web", strict_rest=True)
    assert {row["id"]: row["_rest_base_type"] for row in result["value"]} == {"list": 0, "library": 1}


async def test_rest_collection_follows_all_pages_and_detects_multi_page_cycle(monkeypatch):
    gc = GraphClient('app', 'secret', 'tenant')
    calls = []
    async def unexpected_token(*args):
        pytest.fail('list discovery bypassed bounded REST reader')
    monkeypatch.setattr(gc, '_get_sharepoint_token', unexpected_token)
    first = 'https://tenant.sharepoint.com/sites/sub/_api/web/lists'
    second = first + '?cursor=two'
    async def page(host, url, **kwargs):
        calls.append(url)
        return {'value': [{'Id': '1' if url == first else '2'}], '@odata.nextLink': second if url == first else first}
    monkeypatch.setattr(gc, '_sharepoint_rest_json', page)
    with pytest.raises(ProviderReadError):
        await gc._get_sharepoint_lists_via_rest('tenant.sharepoint.com', 'https://tenant.sharepoint.com/sites/sub')
    assert calls == [first, second]


def test_server_errors_retry_on_a_short_fixed_wait_while_throttling_backs_off():
    from shared.provider_read import ProviderReadBudget, ProviderReadError
    budget = ProviderReadBudget()
    server = []
    for _ in range(3):
        budget.attempts += 1
        server.append(budget.retry_delay(ProviderReadError("file_stream", status=500)))
    throttled = ProviderReadBudget()
    throttled.attempts = 3
    assert server == [2.0, 2.0, 2.0]
    assert throttled.retry_delay(ProviderReadError("file_stream", status=429)) == 8.0


def test_transport_failures_back_off_like_before():
    """A dropped connection is network trouble, not a Microsoft 500: keep the backoff.
    Local real-data run 2026-11-04: fixed 2 s waits gave up on a ~10 s network blip that the
    previous 1+2+4+8 s backoff rode out, leaving a 4,689-message chat PARTIAL."""
    from shared.graph_ratelimit import retry_wait
    assert [retry_wait(None, None, attempt) for attempt in range(4)] == [1, 2, 4, 8]
    assert [retry_wait(500, None, attempt) for attempt in range(4)] == [2, 2, 2, 2]


async def test_sharepoint_token_uses_the_certificate_app_not_the_pooled_graph_app(monkeypatch):
    """Railway 2026-11-04: SharePoint discovery/backup got 401 — the SharePoint certificate is
    registered only on the main app, but tokens were requested as whichever pooled Graph app the
    worker held (AADSTS700027). SharePoint tokens are minted as the certificate's app."""
    import jwt
    from contextlib import asynccontextmanager
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from shared.graph_client import GraphClient
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    monkeypatch.setattr(GraphClient, "_load_sharepoint_cert", classmethod(lambda cls: (key, b"dGh1bWI")))
    monkeypatch.setenv("SHAREPOINT_CLIENT_ID", "sharepoint-cert-app")
    posted = []

    class Session:
        async def post(self, url, data=None):
            posted.append(data)
            return httpx.Response(200, json={"access_token": "t", "expires_in": 3600}, request=httpx.Request("POST", url))

    client = GraphClient("pooled-graph-app", "secret", "tenant-id")

    @asynccontextmanager
    async def session():
        yield Session()

    monkeypatch.setattr(client, "_http_session", session)
    assert await client._get_sharepoint_token("contoso.sharepoint.com") == "t"
    claims = jwt.decode(posted[0]["client_assertion"], options={"verify_signature": False})
    assert posted[0]["client_id"] == claims["iss"] == claims["sub"] == "sharepoint-cert-app"


async def test_list_rows_carry_their_file_identity(client_factory):
    seen = []
    def route(req, n):
        seen.append(req.url.params.get("$expand"))
        return httpx.Response(200, json={"value": [{"Id": 1, "File": {"Length": "3", "ETag": '"{G},1"'}}]})
    async with client_factory(route) as (client, state):
        rows = [x async for x in client.iter_sharepoint_list_items_via_rest(HOST, WEB, "list")]
    assert seen == ["FieldValuesAsText,File"] and rows[0]["File"]["Length"] == "3"


async def test_list_that_rejects_the_file_expand_is_read_without_it(client_factory):
    seen = []
    def route(req, n):
        seen.append(req.url.params.get("$expand"))
        if "File" in req.url.params.get("$expand", ""):
            return httpx.Response(400, json={"error": {"code": "-1", "message": "bad expand"}})
        return httpx.Response(200, json={"value": [{"Id": 1}]})
    async with client_factory(route) as (client, state):
        rows = [x async for x in client.iter_sharepoint_list_items_via_rest(HOST, WEB, "list")]
    assert seen == ["FieldValuesAsText,File", "FieldValuesAsText"] and rows == [{"Id": 1}]


async def test_list_items_can_be_read_from_a_modified_date(client_factory):
    seen = []
    def route(req, n):
        seen.append(req.url.params.get("$filter"))
        return httpx.Response(200, json={"value": [{"Id": 1}]})
    async with client_factory(route) as (client, _):
        rows = [x async for x in client.iter_sharepoint_list_items_via_rest(
            HOST, WEB, "list", modified_since="2026-11-06T08:03:35Z")]
        assert rows == [{"Id": 1}]
        _ = [x async for x in client.iter_sharepoint_list_items_via_rest(HOST, WEB, "list")]
    assert seen == ["Modified ge datetime'2026-11-06T08:03:35Z'", None]


async def test_person_fields_of_a_list_come_from_one_filtered_fields_request(client_factory):
    seen = []
    def route(req, n):
        seen.append((req.method, req.url.path, dict(req.url.params)))
        return httpx.Response(200, json={"value": [{"InternalName": "AssignedTo"}, {"InternalName": "Reviewers"}]})
    async with client_factory(route) as (client, _):
        assert await client.get_sharepoint_person_fields(HOST, WEB, "list") == ["AssignedTo", "Reviewers"]
    assert seen == [("GET", "/sites/a/child/_api/web/lists(guid'list')/fields", {
        "$filter": "(TypeAsString eq 'User' or TypeAsString eq 'UserMulti') and ReadOnlyField eq false and Hidden eq false",
        "$select": "InternalName"})]


async def test_validate_update_list_item_posts_form_values_and_returns_per_field_results(client_factory):
    seen = []
    def route(req, n):
        seen.append((req.method, req.url.path, req.headers.get("content-type"), json.loads(req.content)))
        return httpx.Response(200, json={"value": [
            {"FieldName": "Website", "HasException": False, "ErrorMessage": None},
            {"FieldName": "Owner", "HasException": True, "ErrorMessage": "The user does not exist or is not unique."}]})
    form = [{"FieldName": "Website", "FieldValue": "https://x, X"}, {"FieldName": "Owner", "FieldValue": '[{"Key": "o@x"}]'}]
    async with client_factory(route) as (client, _):
        results = await client.validate_update_sharepoint_list_item(WEB, "list", "7", form)
    assert seen == [("POST", "/sites/a/child/_api/web/lists(guid'list')/items(7)/ValidateUpdateListItem",
                     "application/json;odata=nometadata", {"formValues": form, "bNewDocumentUpdate": False})]
    assert [r["HasException"] for r in results] == [False, True]


async def test_validate_update_list_item_reads_the_verbose_shape_and_fails_loudly(client_factory):
    def route(req, n):
        if n == 1:
            return httpx.Response(200, json={"d": {"ValidateUpdateListItem": {"results": [{"FieldName": "A", "HasException": False}]}}})
        return httpx.Response(403, json={"error": {"code": "-2147024891", "message": "Access denied."}})
    async with client_factory(route) as (client, _):
        assert await client.validate_update_sharepoint_list_item(WEB, "list", 7, []) == [{"FieldName": "A", "HasException": False}]
        with pytest.raises(Exception):
            await client.validate_update_sharepoint_list_item(WEB, "list", 7, [])


PEOPLE_SELECT = ("Id,AssignedTo/EMail,AssignedTo/Name,AssignedTo/Title,"
                 "Reviewers/EMail,Reviewers/Name,Reviewers/Title")
AMIT = {"EMail": "amit@x", "Name": "i:0#.f|membership|amit@x", "Title": "Amit"}
ROWS = [{"Id": 1, "FieldValuesAsText": {"Title": "a"}, "AssignedToId": 10, "ReviewersId": [10]},
        {"Id": 2, "FieldValuesAsText": {"Title": "b"}}]


def _real_sharepoint(seen, person=None):
    """Mirrors SharePoint Online (8wkpkx 2026-12-07): $expand=FieldValuesAsText with a person column expand is
    HTTP 500 'Unknown Error'; a person expand not named in $select is 400; Id + person props page is 200."""
    def route(req, n):
        sel, exp = req.url.params.get("$select"), req.url.params.get("$expand", "")
        seen.append((sel, exp, req.url.params.get("$filter")))
        expanded = [p for p in ("AssignedTo", "Reviewers") if p in exp.split(",")]
        if expanded and "FieldValuesAsText" in exp:
            return httpx.Response(500, json={"odata.error": {"code": "-1, System.Exception", "message": {"value": "Unknown Error"}}})
        if expanded and not all(f"{p}/" in (sel or "") for p in expanded):
            return httpx.Response(400, json={"odata.error": {"code": "-1", "message": {"value": "The query to field is not valid."}}})
        if expanded:
            return person(req, n) if person else httpx.Response(200, json={"value": [
                {"Id": 1, "AssignedTo": AMIT, "Reviewers": [AMIT]}, {"Id": 2}]})
        return httpx.Response(200, json={"value": [dict(r) for r in ROWS]})
    return route


async def test_person_logins_come_from_a_separate_id_page_merged_into_the_proven_rows_page(client_factory):
    seen = []
    async with client_factory(_real_sharepoint(seen)) as (client, _):
        rows = [x async for x in client.iter_sharepoint_list_items_via_rest(
            HOST, WEB, "list", person_fields=["AssignedTo", "Reviewers"])]
    assert seen == [(PEOPLE_SELECT, "AssignedTo,Reviewers", None), (None, "FieldValuesAsText,File", None)]
    assert rows == [{**ROWS[0], "AssignedTo": AMIT, "Reviewers": [AMIT]}, ROWS[1]]


async def test_changed_rows_read_filters_the_person_page_the_same_way(client_factory):
    seen = []
    async with client_factory(_real_sharepoint(seen)) as (client, _):
        rows = [x async for x in client.iter_sharepoint_list_items_via_rest(
            HOST, WEB, "list", modified_since="2026-12-07T00:00:00Z", person_fields=["AssignedTo"])]
    assert [f for _, _, f in seen] == ["Modified ge datetime'2026-12-07T00:00:00Z'"] * 2
    assert rows[0]["AssignedTo"] == AMIT


def _person_failure(kind):
    def person(req, n):
        if kind == "timeout":
            raise httpx.ReadTimeout("slow")
        if kind == "500 on page 2" and "$skiptoken" not in req.url.params:
            return httpx.Response(200, json={"value": [{"Id": 1, "AssignedTo": AMIT}], "odata.nextLink": str(
                req.url.copy_merge_params({"$skiptoken": "Paged=TRUE&p_ID=1"}))})
        return httpx.Response(400 if kind == "400" else 500, json={"error": {"code": "-1", "message": "Unknown Error"}})
    return person


@pytest.mark.parametrize("kind,person_calls", [("500", 2), ("400", 1), ("timeout", 2), ("500 on page 2", 3)])
async def test_a_failing_person_page_backs_the_list_up_promptly_without_logins(client_factory, caplog, kind, person_calls):
    """Never the 900 s server-error give-up: one quick retry, then every row without logins (never a mix)."""
    seen = []
    async with client_factory(_real_sharepoint(seen, _person_failure(kind))) as (client, state):
        rows = [x async for x in client.iter_sharepoint_list_items_via_rest(
            HOST, WEB, "list", person_fields=["AssignedTo", "Reviewers"])]
    assert rows == [{**r, "_person_logins_unavailable": True} for r in ROWS]
    assert [e for _, e, _ in seen].count("AssignedTo,Reviewers") == person_calls
    assert sum(state["sleeps"]) <= 10
    assert "sp_person_logins_unavailable list=list" in caplog.text


async def test_lists_without_person_columns_read_exactly_as_before(client_factory):
    seen = []
    async with client_factory(_real_sharepoint(seen)) as (client, _):
        rows = [x async for x in client.iter_sharepoint_list_items_via_rest(HOST, WEB, "list", person_fields=[])]
    assert seen == [(None, "FieldValuesAsText,File", None)] and rows == ROWS


async def test_rest_list_schema_and_taxonomy_term_are_metadata_only(client_factory):
    term_guid = "dd0b6962-9844-5943-b3e9-d7e7ecc0cbf2"
    seen = []

    def route(req, n):
        seen.append((req.method, req.url.path, dict(req.url.params)))
        if n == 1:
            return httpx.Response(200, json={"value": [
                {"InternalName": "Link", "TypeAsString": "URL"},
                {"InternalName": "Region", "TypeAsString": "TaxonomyFieldType"},
            ]})
        return httpx.Response(200, json={"d": {"results": [
            {"IdForTerm": term_guid, "Term": "Global"},
        ]}})

    async with client_factory(route) as (client, _):
        assert await client.get_sharepoint_rest_field_types(WEB, "list") == {
            "Link": "URL", "Region": "TaxonomyFieldType",
        }
        assert await client.get_sharepoint_taxonomy_label(WEB, term_guid.upper()) == "Global"
        assert await client.get_sharepoint_taxonomy_label(WEB, "7") is None
    assert len(seen) == 2
    assert seen[0][0:2] == ("GET", "/sites/a/child/_api/web/lists(guid'list')/fields")
    assert seen[0][2]["$select"] == "InternalName,TypeAsString"
    assert seen[1] == ("GET", "/sites/a/child/_api/site/rootweb/lists/getbytitle('TaxonomyHiddenList')/items", {
        "$select": "IdForTerm,Term", "$filter": f"IdForTerm eq '{term_guid}'", "$top": "10",
    })


def test_sharepoint_assertion_uses_epoch_time_in_non_utc_workers(monkeypatch):
    import time
    import jwt

    if not hasattr(time, "tzset"):
        pytest.skip("requires process timezone selection")
    client = GraphClient("app", "secret", "tenant")
    monkeypatch.setattr(client, "_load_sharepoint_cert", lambda: (b"key", b"thumb"))
    monkeypatch.setattr(jwt, "encode", lambda payload, *a, **kw: payload)
    try:
        with monkeypatch.context() as local:
            local.setenv("TZ", "IST-5:30")
            time.tzset()
            start = int(time.time())
            claims = client._build_sharepoint_client_assertion("https://login.microsoftonline.com/token")
            assert start <= claims["nbf"] <= int(time.time())
            assert claims["exp"] - claims["nbf"] == 600
    finally:
        time.tzset()


async def test_a_hash_in_a_file_name_reaches_sharepoint_encoded(client_factory):
    """Live 2026-12-22: a raw '#' made the request target invalid (every such library file failed on every run), and
    GetFileByServerRelativeUrl answers 404 for '%23'. GetFileByServerRelativePath(decodedurl=) returned the file."""
    urls = []

    def route(request, _):
        urls.append(str(request.url))
        return httpx.Response(200, json={"Length": "3"}) if "$value" not in urls[-1] else httpx.Response(200, content=b"abc")
    async with client_factory(route) as (client, _):
        assert await client.get_sharepoint_file_metadata_via_rest(HOST, WEB, "/sites/a/it's a#b.docx") == {"Length": "3"}
        assert await client.download_sharepoint_file_via_rest(HOST, WEB, "/sites/a/it's a#b.docx") == b"abc"
        await client.get_sharepoint_file_metadata_via_rest(HOST, WEB, "/sites/a/plain.docx")
    route = WEB + "/_api/web/GetFileByServerRelativePath(decodedurl='/sites/a/it%27%27s%20a%23b.docx')"
    assert urls == [route, route + "/$value", WEB + "/_api/web/GetFileByServerRelativeUrl('/sites/a/plain.docx')"]
