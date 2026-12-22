"""Strict chat capture uses complete pages, fixed credentials and bounded streams."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import importlib
import os
import secrets
from types import SimpleNamespace

import httpx
import pytest

os.environ.setdefault("JWT_SECRET", secrets.token_hex(32))

from shared.graph_client import GraphClient


class Bytes(httpx.AsyncByteStream):
    def __init__(self, chunks):
        self.chunks = chunks
        self.closed = False
        self.consumed = 0

    async def __aiter__(self):
        for chunk in self.chunks:
            self.consumed += 1
            yield chunk

    async def aclose(self):
        self.closed = True


@pytest.fixture
def pacing_clock(monkeypatch):
    """Keep real token buckets, advancing their clock instead of waiting."""
    module = importlib.import_module("shared.graph_ratelimit")
    clock = {"now": 0.0}

    class refill_timeout:
        """The bucket's wait for a token: advance the clock by it and time out at once."""
        def __init__(self, delay):
            self.delay = delay

        async def __aenter__(self):
            clock["now"] += self.delay
            raise TimeoutError

        async def __aexit__(self, *exc):
            return False

    monkeypatch.setattr(module, "time", SimpleNamespace(
        monotonic=lambda: clock["now"], time=module.time.time))
    monkeypatch.setattr(module, "asyncio", SimpleNamespace(
        Condition=asyncio.Condition, timeout=refill_timeout, TimeoutError=asyncio.TimeoutError))
    return clock


@pytest.fixture
def source_factory(monkeypatch, pacing_clock):
    """Real adapter and clients; replace only HTTP transport and pacing."""
    requests, clients = [], []
    original_client = httpx.AsyncClient
    tokens = {"value": "opaque-access-token"}
    state = {}
    from shared.graph_rate_limiter import graph_rate_limiter

    async def no_coordinator(key, rate):
        return False

    # No shared coordinator: chat routes fall back to per-process pacing unless a test says otherwise.
    monkeypatch.setattr(graph_rate_limiter, "acquire_shared", no_coordinator, raising=False)

    @asynccontextmanager
    async def make(handler, *, principal_id="user", tenant_id="tenant", application_id="app"):
        module = importlib.import_module("shared.chat_capture_graph")

        async def transport(request):
            requests.append(request)
            if request.url.host == "login.microsoftonline.com":
                return httpx.Response(200, json={"access_token": tokens["value"], "expires_in": 3600})
            result = handler(request)
            if hasattr(result, "__await__"):
                result = await result
            return result

        def create_client(*args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(transport)
            client = original_client(*args, **kwargs)
            clients.append(client)
            return client

        monkeypatch.setattr(httpx, "AsyncClient", create_client)
        from shared.config import settings
        monkeypatch.setattr(settings, "GRAPH_STREAM_PACE_REQS_PER_SEC", 0)
        monkeypatch.setattr(settings, "GRAPH_APP_PACE_REQS_PER_SEC", 0)
        from shared.graph_rate_limiter import graph_rate_limiter

        async def no_pacing(*args, **kwargs):
            return 0

        monkeypatch.setattr(graph_rate_limiter, "acquire", no_pacing)
        base = GraphClient(application_id, "secret", tenant_id)
        async with module.pinned_chat_source(base, principal_id=principal_id) as source:
            state["source"] = source
            state["base"] = base
            yield source
        assert base._http is None

    return make, requests, clients, tokens, state


async def test_chat_pacing_is_shared_across_sources_and_request_types(source_factory, pacing_clock):
    make, *_ = source_factory
    sent = []
    chat_id = "19:shared/chat@thread.v2"

    def handler(request):
        sent.append(pacing_clock["now"])
        if request.url.path.endswith("/$value"):
            return httpx.Response(200, content=b"hosted")
        return httpx.Response(200, json={"value": []})

    async with make(handler, principal_id="alice") as first:
        async with make(handler, principal_id="bob", application_id="other-app") as second:
            assert [page async for page in first.iter_message_pages(chat_id)] == [[]]
            assert [item async for item in second.iter_hosted_contents(chat_id, "message")] == []
            async with first.open_hosted(chat_id, "message", "hosted") as (stream, _, _):
                assert b"".join([chunk async for chunk in stream]) == b"hosted"
            assert [page async for page in second.iter_message_pages("another-chat")] == [[]]
    assert sent == [0.0, 1.0, 2.0, 2.0]


async def test_pinned_capture_admits_and_accounts_metadata_and_binary(source_factory, monkeypatch):
    from shared.graph_rate_limiter import graph_rate_limiter
    from shared import provider_runtime
    events = []
    monkeypatch.setenv("PROVIDER_SCOPED_ADMISSION_ENABLED", "true")

    @asynccontextmanager
    async def admit(context, **kwargs):
        events.append(("admit", context.workload, context.resource))
        try:
            yield
        finally:
            events.append(("release",))

    async def account(context):
        events.append(("account", context.workload, context.resource))

    monkeypatch.setattr(graph_rate_limiter, "admit", admit)
    monkeypatch.setattr(provider_runtime, "account_provider_attempt", account)

    def handler(request):
        events.append(("send", request.url.path.endswith("/$value")))
        if request.url.path.endswith("/$value"):
            return httpx.Response(200, content=b"hosted")
        return httpx.Response(200, json={"value": []})

    make, *_ = source_factory
    async with make(handler) as source:
        assert [page async for page in source.iter_message_pages("chat")] == [[]]
        async with source.open_hosted("chat", "message", "hosted") as (body, _, _):
            assert b"".join([chunk async for chunk in body]) == b"hosted"
    assert [event[0] for event in events] == ["admit", "account", "send", "release"] * 2
    assert [event[1:] for event in events if event[0] == "account"] == [("teams", "chat:chat")] * 2


async def test_pinned_capture_preserves_long_cooldown_for_durable_handoff(source_factory, monkeypatch):
    from shared.graph_rate_limiter import graph_rate_limiter
    from shared.provider_admission import ProviderDeferred
    from shared.chat_capture_graph import StrictChatGraphSource
    monkeypatch.setenv("PROVIDER_SCOPED_ADMISSION_ENABLED", "true")
    cooldowns = []

    @asynccontextmanager
    async def admit(context, **kwargs):
        yield

    async def cooldown(context, delay):
        cooldowns.append(delay)

    async def pause(*args):
        pytest.fail("long cooldown must leave the capture for durable handoff")

    monkeypatch.setattr(graph_rate_limiter, "admit", admit)
    monkeypatch.setattr(graph_rate_limiter, "cooldown", cooldown)
    monkeypatch.setattr(StrictChatGraphSource, "_pause", pause)
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(429, headers={"Retry-After": "900"})) as source:
        with pytest.raises(ProviderDeferred) as caught:
            _ = [page async for page in source.iter_message_pages("chat")]
    assert caught.value.retry_after == 900
    assert cooldowns == [900]
    assert sum(request.url.host == "graph.microsoft.com" for request in requests) == 1


async def test_hosted_content_requests_eventual_consistency(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(200, content=b'image')) as source:
        async with source.open_hosted('chat', 'edited-message', 'image') as (body, _, _):
            assert b''.join([chunk async for chunk in body]) == b'image'
    content_request = next(request for request in requests if request.url.path.endswith('/$value'))
    assert content_request.headers.get('ConsistencyLevel') == 'eventual'


async def test_scoped_chat_pacing_does_not_double_charge_local_resource(source_factory, pacing_clock, monkeypatch):
    from shared.graph_rate_limiter import graph_rate_limiter
    monkeypatch.setenv('PROVIDER_SCOPED_ADMISSION_ENABLED', 'true')
    contexts = []

    @asynccontextmanager
    async def admit(context, **kwargs):
        contexts.append(context)
        yield

    monkeypatch.setattr(graph_rate_limiter, 'admit', admit)
    make, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json={'value': []})) as source:
        assert [page async for page in source.iter_message_pages('chat')] == [[]]
        assert [item async for item in source.iter_hosted_contents('chat', 'message')] == []
        assert [chat async for chat in source.iter_chats()] == []
    assert [(c.paced_chat, c.resource) for c in contexts] == [
        (True, 'chat:chat'), (True, 'chat:chat'), (True, 'user_chats:user')]
    assert pacing_clock['now'] == 0.0


async def test_user_chat_lists_have_separate_shared_pacing(source_factory, pacing_clock):
    make, *_ = source_factory
    sent = []

    def handler(request):
        sent.append(pacing_clock["now"])
        return httpx.Response(200, json={"value": []})

    async with make(handler) as first:
        async with make(handler, application_id="other-app") as second:
            async with make(handler, principal_id="other-user") as other_user:
                assert [chat async for chat in first.iter_chats()] == []
                assert [page async for page in first.iter_message_pages("chat")] == [[]]
                assert [chat async for chat in second.iter_chats()] == []
                assert [chat async for chat in other_user.iter_chats()] == []
    assert sent == [0.0, 0.0, 1.0, 1.0]


async def test_chat_pacing_is_separate_between_tenants(source_factory, pacing_clock):
    make, *_ = source_factory
    sent = []

    def handler(request):
        sent.append(pacing_clock["now"])
        return httpx.Response(200, json={"value": []})

    async with make(handler) as first:
        async with make(handler, tenant_id="other-tenant") as second:
            assert [page async for page in first.iter_message_pages("chat")] == [[]]
            assert [page async for page in second.iter_message_pages("chat")] == [[]]
            assert [page async for page in first.iter_message_pages("chat")] == [[]]
    assert sent == [0.0, 0.0, 1.0]


@pytest.mark.parametrize("collection", ["messages", "chats"])
async def test_resource_pacing_is_released_after_last_source_closes(source_factory, pacing_clock, collection):
    make, *_ = source_factory
    sent = []

    def handler(request):
        sent.append(pacing_clock["now"])
        return httpx.Response(200, json={"value": []})

    async def read(source):
        if collection == "messages":
            assert [page async for page in source.iter_message_pages("chat")] == [[]]
        else:
            assert [chat async for chat in source.iter_chats()] == []

    async with make(handler) as first:
        async with make(handler) as second:
            await read(first)
            await read(second)
        await read(first)
    # Retaining the closed sources must not retain their limiter ownership.
    assert first._closed and second._closed
    async with make(handler) as third:
        await read(third)
    assert sent == [0.0, 1.0, 2.0, 2.0]


@pytest.mark.parametrize("budget", ["global", "stream", "app"])
async def test_file_requests_use_only_the_global_budget(source_factory, pacing_clock, monkeypatch, budget):
    """Shares, drive items and downloads are SharePoint traffic: they never draw on Teams chat pacing."""
    make, *_ = source_factory
    sent = []

    def handler(request):
        sent.append(pacing_clock["now"])
        if request.url.host.endswith("sharepoint.com"):
            return httpx.Response(200, content=b"file")
        if request.url.path.startswith("/v1.0/drives/"):
            return httpx.Response(200, json={"id": "chat", "parentReference": {"driveId": "chats"}})
        return httpx.Response(200, json={"value": []})

    async with make(handler) as source:
        from shared.graph_ratelimit import AsyncTokenBucket
        bucket = AsyncTokenBucket(2, capacity=1)
        if budget == "global":
            from shared.graph_rate_limiter import graph_rate_limiter

            async def acquire_global(*, reason):
                await bucket.acquire()

            monkeypatch.setattr(graph_rate_limiter, "acquire", acquire_global)
        else:
            setattr(source._pacing_policy, budget + "_bucket", bucket)
        assert [page async for page in source.iter_message_pages("chat")] == [[]]
        await source.refresh_file("chats", "chat")
        item = {"@microsoft.graph.downloadUrl": "https://tenant.sharepoint.com/v1.0/users/user/chats/chat/messages"}
        for _ in range(2):
            async with source.open_file(item) as (stream, _, _):
                assert b"".join([chunk async for chunk in stream]) == b"file"
    # Only the message page draws on the stream and app buckets.
    assert sent == ([0.0, 0.5, 1.0, 1.5] if budget == "global" else [0.0, 0.0, 0.0, 0.0])


async def test_message_paging_uses_direct_chat_route_and_top_50(source_factory):
    """/users/{p}/chats/{c}/messages returned inconsistent subsets (364 vs 11) on a real tenant;
    /chats/{c}/messages was consistent, and is what the pre-catalogue worker used."""
    make, requests, clients, *_ = source_factory
    url = "https://graph.microsoft.com/v1.0/chats/chat/messages"

    def handler(request):
        assert request.url.path == "/v1.0/chats/chat/messages"
        assert "$filter" not in request.url.params and "$expand" not in request.url.params
        if "$skiptoken" not in request.url.params:
            assert request.url.params["$top"] == "50"
            return httpx.Response(200, json={"value": [{"id": "one"}], "@odata.nextLink": url + "?$skiptoken=next"})
        return httpx.Response(200, json={"value": [{"id": "two"}]})

    async with make(handler) as source:
        pages = [page async for page in source.iter_message_pages("chat")]
        assert [[m["id"] for m in page] for page in pages] == [["one"], ["two"]]
        assert len(source.permission_scope_hash) == 64
    assert all(client.is_closed for client in clients)
    assert len([r for r in requests if r.url.host == "graph.microsoft.com"]) == 2


async def test_message_slice_lists_at_most_n_pages_older_than_the_cursor(source_factory):
    """The rolling full check reads one bounded slice per run: newest first, created before the
    cursor (whole seconds; Graph documents createdDateTime lt with $orderby on it)."""
    from datetime import datetime, timezone
    make, requests, *_ = source_factory
    url = "https://graph.microsoft.com/v1.0/chats/chat/messages"

    def handler(request):
        if "$skiptoken" not in request.url.params:
            assert request.url.params["$orderby"] == "createdDateTime desc" and request.url.params["$top"] == "50"
        page = int(request.url.params.get("$skiptoken", "0"))
        return httpx.Response(200, json={"value": [{"id": f"m{page}"}], "@odata.nextLink": f"{url}?$skiptoken={page + 1}"}
                              if page < 3 else {"value": [{"id": "m3"}]})

    async with make(handler) as source:
        listed, ended = await source.message_slice("chat", None, max_pages=2)
        assert [m["id"] for m in listed] == ["m0", "m1"] and ended is False
        listed, ended = await source.message_slice("chat", datetime(2026, 11, 2, 9, 30, 5, 123000, tzinfo=timezone.utc), max_pages=9)
        assert [m["id"] for m in listed] == ["m0", "m1", "m2", "m3"] and ended is True
    first = [r for r in requests if r.url.host == "graph.microsoft.com" and "$skiptoken" not in r.url.params]
    assert "$filter" not in first[0].url.params
    assert first[1].url.params["$filter"] == "createdDateTime lt 2026-11-02T09:30:05.000Z"


async def test_get_message_is_none_only_when_graph_says_it_is_gone(source_factory, no_backoff):
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    answers = {"live": httpx.Response(200, json={"id": "live", "chatId": "chat"}),
               "gone": httpx.Response(404, json={"error": {"code": "NotFound"}}),
               "busy": httpx.Response(403, json={"error": {"code": "Forbidden"}})}
    async with make(lambda request: answers[request.url.path.rsplit("/", 1)[-1]]) as source:
        assert (await source.get_message("chat", "live"))["id"] == "live"
        assert await source.get_message("chat", "gone") is None
        with pytest.raises(ChatGraphError):
            await source.get_message("chat", "busy")


async def test_chat_and_hosted_collections_paginate(source_factory):
    make, *_ = source_factory

    def handler(request):
        if request.url.path.endswith("/hostedContents"):
            assert request.url.path == "/v1.0/chats/chat/messages/message/hostedContents"
            return httpx.Response(200, json={"value": [{"id": "hosted"}]})
        assert request.url.path == "/v1.0/users/user/chats"  # membership stays principal-scoped
        return httpx.Response(200, json={"value": [{"id": "chat"}]})

    async with make(handler) as source:
        assert [c["id"] async for c in source.iter_chats()] == ["chat"]
        assert [c["id"] async for c in source.iter_hosted_contents("chat", "message")] == ["hosted"]


async def test_next_link_equivalent_path_encoding_is_accepted(source_factory):
    make, *_ = source_factory
    chat_id = "19:chat@thread.v2"

    def handler(request):
        if "$skiptoken" not in request.url.params:
            return httpx.Response(200, json={"value": [], "@odata.nextLink": "https://graph.microsoft.com/v1.0/chats/19:chat@thread.v2/messages?$skiptoken=next"})
        return httpx.Response(200, json={"value": [{"id": "message", "chatId": chat_id}]})

    async with make(handler) as source:
        assert [p async for p in source.iter_message_pages(chat_id)] == [[], [{"id": "message", "chatId": chat_id}]]


@pytest.mark.parametrize("payload", [{}, {"value": None}, {"value": {}}, {"value": [None]}, {"value": [{"id": ""}]}, {"value": [], "@odata.nextLink": ""}, {"value": [], "error": {"message": "not complete"}}, {"value": [], "@odata.count": -1}])
async def test_malformed_page_never_looks_complete(source_factory, payload):
    make, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json=payload)) as source:
        with pytest.raises(RuntimeError, match="collection|page|cursor"):
            _ = [page async for page in source.iter_message_pages("chat")]


@pytest.mark.parametrize("collection", ["chats", "messages", "hosted"])
async def test_teams_page_counts_are_not_treated_as_collection_totals(source_factory, collection):
    make, requests, *_ = source_factory
    path = {"chats": "/users/user/chats", "messages": "/chats/chat/messages",
        "hosted": "/chats/chat/messages/message/hostedContents"}[collection]

    def handler(request):
        if "$skiptoken" not in request.url.params:
            return httpx.Response(200, json={"value": [{"id": "one"}, {"id": "two"}],
                "@odata.count": 2, "@odata.nextLink": "https://graph.microsoft.com/v1.0" + path + "?$skiptoken=next"})
        return httpx.Response(200, json={"value": [{"id": "three"}], "@odata.count": 1})

    async with make(handler) as source:
        if collection == "chats":
            ids = [row["id"] async for row in source.iter_chats()]
        elif collection == "hosted":
            ids = [row["id"] async for row in source.iter_hosted_contents("chat", "message")]
        else:
            ids = [row["id"] for page in [page async for page in source.iter_message_pages("chat")] for row in page]
        assert ids == ["one", "two", "three"]
    assert len([r for r in requests if r.url.host == "graph.microsoft.com"]) == 2


async def test_cursor_cycle_is_rejected(source_factory):
    make, *_ = source_factory
    url = "https://graph.microsoft.com/v1.0/chats/chat/messages?$skiptoken=loop"
    async with make(lambda request: httpx.Response(200, json={"value": [], "@odata.nextLink": url})) as source:
        with pytest.raises(RuntimeError, match="cycle"):
            _ = [page async for page in source.iter_message_pages("chat")]


async def test_next_page_failure_propagates_instead_of_terminal_success(source_factory):
    make, *_ = source_factory

    def handler(request):
        if "$skiptoken" in request.url.params:
            return httpx.Response(403)
        return httpx.Response(200, json={"value": [{"id": "one"}], "@odata.nextLink": "https://graph.microsoft.com/v1.0/chats/chat/messages?$skiptoken=next"})

    async with make(handler) as source:
        with pytest.raises(RuntimeError, match="403"):
            _ = [page async for page in source.iter_message_pages("chat")]


async def test_cursor_cannot_change_principal_or_send_bearer_elsewhere(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json={"value": [], "@odata.nextLink": "https://attacker.example/?token=private"})) as source:
        with pytest.raises(RuntimeError):
            _ = [page async for page in source.iter_message_pages("chat")]
    assert not any(r.url.host == "attacker.example" for r in requests)


async def test_same_host_cursor_cannot_change_principal(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json={"value": [], "@odata.nextLink": "https://graph.microsoft.com/v1.0/users/other/chats/chat/messages?$skiptoken=next"})) as source:
        with pytest.raises(RuntimeError, match="scope"):
            _ = [page async for page in source.iter_message_pages("chat")]
    assert not any("/users/other/" in r.url.path for r in requests)


async def test_fixed_app_under_throttling(source_factory, pacing_clock, monkeypatch):
    make, requests, *_ = source_factory
    calls = 0
    sent = []

    async def migration_forbidden(*args):
        raise AssertionError("capture must not rotate applications")

    monkeypatch.setattr(GraphClient, "_try_migrate_app", migration_forbidden)

    def handler(request):
        nonlocal calls
        calls += 1
        sent.append(pacing_clock["now"])
        if calls == 1:
            return httpx.Response(429, headers={"Retry-After": "0"})
        return httpx.Response(200, json={"value": []})

    async with make(handler) as source:
        assert [p async for p in source.iter_message_pages("chat")] == [[]]
    assert calls == 2
    assert sent == [0.0, 1.0]
    bearers = {r.headers["Authorization"] for r in requests if r.url.host == "graph.microsoft.com"}
    assert len(bearers) == 1


@pytest.mark.parametrize("field", ["client_id", "tenant_id"])
async def test_changed_owned_identity_fails_capture(source_factory, field):
    make, _, _, _, state = source_factory

    def handler(request):
        setattr(state["source"]._client, field, "different")
        return httpx.Response(200, json={"value": []})

    async with make(handler) as source:
        with pytest.raises(RuntimeError, match="context"):
            _ = [p async for p in source.iter_message_pages("chat")]


async def test_opaque_token_and_opaque_refresh_are_supported(source_factory):
    make, _, _, tokens, state = source_factory
    tokens["value"] = "opaque-access-token-first"
    hashes = []

    def handler(request):
        hashes.append(state["source"].permission_scope_hash)
        tokens["value"] = "opaque-access-token-refreshed"
        state["source"]._client._access_token = None
        return httpx.Response(200, json={"value": []})

    async with make(handler) as source:
        initial = source.permission_scope_hash
        assert [p async for p in source.iter_message_pages("chat")] == [[]]
        assert source.permission_scope_hash == initial == hashes[0]


async def test_file_resolver_bypasses_negative_cache_and_reports_errors(source_factory, monkeypatch):
    make, requests, *_ = source_factory
    calls = 0

    async def legacy_resolver_forbidden(*args):
        raise AssertionError("legacy negative cache must not be used")

    monkeypatch.setattr(GraphClient, "resolve_share_to_drive_item", legacy_resolver_forbidden)

    def handler(request):
        nonlocal calls
        calls += 1
        assert request.url.path.startswith("/v1.0/shares/u!")
        assert "prefer" not in request.headers
        if calls == 1:
            return httpx.Response(404)
        return httpx.Response(200, json={"id": "item", "parentReference": {"driveId": "drive"}, "eTag": "v1"})

    async with make(handler) as source:
        with pytest.raises(RuntimeError, match="404"):
            await source.resolve_file("https://tenant.sharepoint.com/file.pdf")
        assert (await source.resolve_file("https://tenant.sharepoint.com/file.pdf"))["id"] == "item"
    assert calls == 2


DEAD_LINK = ("https://tenant-my.sharepoint.com/personal/harsh_tenant_com/Documents/"
             "Microsoft%20Teams%20Chat%20Files/Budget%202026%23v2.xlsx")


def _dead_link_handler(*, site_status=200, item_status=200, share_status=403, host_status=200):
    requested = []

    def handler(request):
        path = request.url.path
        requested.append(path)
        if path.startswith("/v1.0/shares/"):
            return httpx.Response(share_status, json={"error": {"code": "accessDenied" if share_status == 403 else "notAllowed"}})
        if path == "/v1.0/sites/tenant-my.sharepoint.com":
            return httpx.Response(host_status, json={"id": "root"} if host_status == 200 else {"error": {"code": "invalidRequest"}})
        if path == "/v1.0/sites/tenant-my.sharepoint.com:/personal/harsh_tenant_com":
            return httpx.Response(site_status, json={"id": "host,site-guid,web-guid"} if site_status == 200 else {})
        if path == "/v1.0/sites/host,site-guid,web-guid/drives":
            return httpx.Response(200, json={"value": [
                {"id": "docs", "webUrl": "https://tenant-my.sharepoint.com/personal/harsh_tenant_com/Documents"}]})
        if path == "/v1.0/drives/docs/root:/Microsoft Teams Chat Files:/children":
            return httpx.Response(200, json={"value": []})
        if path == "/v1.0/drives/docs/root:/Microsoft Teams Chat Files/Budget 2026#v2.xlsx":
            return httpx.Response(item_status, json={"id": "item", "name": "Budget 2026#v2.xlsx", "file": {},
                                                   "parentReference": {"driveId": "docs"}}
                                  if item_status == 200 else {"error": {"code": "itemNotFound"}})
        return httpx.Response(418)
    return handler, requested


async def test_dead_sharing_link_falls_back_to_the_file_path(source_factory):
    """Graph answers a revoked/expired sharing link with 403 even when the file still exists
    in a OneDrive we can read; the file is then found by its path and backed up."""
    make, *_ = source_factory
    handler, requested = _dead_link_handler()
    async with make(handler) as source:
        assert (await source.resolve_file(DEAD_LINK))["id"] == "item"
    assert len(requested) == 5


async def test_dead_sharing_link_to_a_deleted_file_is_404(source_factory):
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    handler, requested = _dead_link_handler(item_status=404)
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as raised:
            await source.resolve_file(DEAD_LINK)
    assert raised.value.status_code == 404
    assert requested[-1] == "/v1.0/drives/docs/root:/Microsoft Teams Chat Files:/children"


LIBRARY_LINK = "https://tenant.sharepoint.com/sites/Team/tmv%20docs/Plans/Plan%20v2.docx"   # SharePoint ignores case


def _library_handler(*, item_status=200, site_status=200, drives_status=200):
    """A link into a site library other than "Shared Documents" (dev tenant 2026-12-07: "TMV Docs")."""
    requested = []

    def handler(request):
        path = request.url.path
        requested.append(path)
        if path.startswith("/v1.0/shares/"):
            return httpx.Response(403, json={"error": {"code": "accessDenied"}})
        if path == "/v1.0/sites/tenant.sharepoint.com":
            return httpx.Response(200, json={"id": "root"})
        if path == "/v1.0/sites/tenant.sharepoint.com:/sites/Team":
            return httpx.Response(site_status, json={"id": "host,site,web"} if site_status == 200 else {})
        if path == "/v1.0/sites/host,site,web/drives":
            return httpx.Response(drives_status, json={"value": [
                {"id": "shared", "webUrl": "https://tenant.sharepoint.com/sites/Team/Shared%20Documents"},
                {"id": "tmv", "webUrl": "https://tenant.sharepoint.com/sites/Team/TMV%20Docs"}]}
                if drives_status == 200 else {"error": {"code": "accessDenied"}})
        if path == "/v1.0/drives/tmv/root:/Plans:/children":
            return httpx.Response(200, json={"value": []})
        if path == "/v1.0/drives/tmv/root:/Plans/Plan v2.docx":
            return httpx.Response(item_status, json={"id": "item", "name": "Plan v2.docx", "file": {},
                                                   "parentReference": {"driveId": "tmv"}}
                                  if item_status == 200 else {"error": {"code": "itemNotFound"}})
        return httpx.Response(418)
    return handler, requested


async def test_dead_link_into_a_named_library_is_found_by_path(source_factory):
    """Graph answers a sharing link to a deleted or renamed file with 403 accessDenied (dev tenant
    2026-12-07, live probe). A file still at its path in any of the site's libraries is backed up;
    the site and its libraries are read once per source, not once per link."""
    make, *_ = source_factory
    handler, requested = _library_handler()
    async with make(handler) as source:
        assert (await source.resolve_file(LIBRARY_LINK))["id"] == "item"
        assert (await source.resolve_file(LIBRARY_LINK))["id"] == "item"
    assert requested.count("/v1.0/sites/host,site,web/drives") == 1
    assert requested.count("/v1.0/sites/tenant.sharepoint.com:/sites/Team") == 1


async def test_deleted_file_in_a_named_library_is_unavailable(source_factory):
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    handler, requested = _library_handler(item_status=404)
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as raised:
            await source.resolve_file(LIBRARY_LINK)
    assert raised.value.status_code == 404 and _source_unavailable(raised.value)
    assert requested[-1] == "/v1.0/drives/tmv/root:/Plans:/children"


@pytest.mark.parametrize("site_status, drives_status", [(403, 200), (200, 403)])
async def test_unreadable_site_or_library_list_keeps_the_403(source_factory, site_status, drives_status):
    """The app cannot read the site (or its libraries) at all: a real permission gap, so it stays
    unresolved (the chat PARTIAL). That verdict is cached too: one probe per site."""
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    handler, requested = _library_handler(site_status=site_status, drives_status=drives_status)
    async with make(handler) as source:
        for _ in range(2):
            with pytest.raises(ChatGraphError) as raised:
                await source.resolve_file(LIBRARY_LINK)
            assert raised.value.status_code == 403 and not _source_unavailable(raised.value)
    assert requested.count("/v1.0/sites/tenant.sharepoint.com:/sites/Team") == 1


async def test_link_outside_every_listed_library_keeps_the_403(source_factory):
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    handler, _ = _library_handler()
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as raised:
            await source.resolve_file("https://tenant.sharepoint.com/sites/Team/Other%20Lib/x.docx")
    assert raised.value.status_code == 403


@pytest.mark.parametrize("site_status, expected", [(403, 403), (404, 404)])
async def test_dead_link_site_lookup_decides_permission_or_gone(source_factory, site_status, expected):
    """A site that refuses us keeps the original 403 (a real permission problem); a site that
    no longer exists (deleted user's OneDrive) means the file is gone: 404."""
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    handler, _ = _dead_link_handler(site_status=site_status)
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as raised:
            await source.resolve_file(DEAD_LINK)
    assert raised.value.status_code == expected


@pytest.mark.parametrize("link", [DEAD_LINK, "https://tenant-my.sharepoint.com/:i:/p/lyly_nguyen/EaBcD"])
async def test_link_to_another_tenants_file_is_external_not_a_permission_gap(source_factory, link):
    """Graph answers /sites/{host} with 400 invalidRequest for any host outside the app's own
    tenancy (probe 2026-11-04: heartcentrix-my.sharepoint.com from the Qfion app). Such a file
    is another tenant's content, like an external-tenant chat: unavailable, not PARTIAL."""
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError, EXTERNAL_TENANT_FILE
    make, *_ = source_factory
    handler, requested = _dead_link_handler(host_status=400)
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as raised:
            await source.resolve_file(link)
    assert raised.value.code == EXTERNAL_TENANT_FILE and _source_unavailable(raised.value)
    assert requested[1] == "/v1.0/sites/tenant-my.sharepoint.com"


@pytest.mark.parametrize("host_status", [403, 429, 503])
async def test_inconclusive_host_check_never_marks_external(source_factory, host_status, monkeypatch):
    """Only Graph's 400 for a foreign host is proof; anything else keeps the path fallback."""
    from shared.chat_capture_graph import StrictChatGraphSource

    async def no_wait(*args):
        pass

    monkeypatch.setattr(StrictChatGraphSource, "_pause", no_wait)  # 429 budget is real backoff
    make, *_ = source_factory
    handler, _ = _dead_link_handler(host_status=host_status)
    async with make(handler) as source:
        assert (await source.resolve_file(DEAD_LINK))["id"] == "item"


async def test_locked_share_can_still_resolve_a_readable_drive_path(source_factory):
    make, *_ = source_factory
    handler, requested = _dead_link_handler(share_status=423)
    async with make(handler) as source:
        assert (await source.resolve_file(DEAD_LINK))["id"] == "item"
    assert len(requested) == 4
    assert requested[-1].startswith("/v1.0/drives/docs/root:/")


@pytest.mark.parametrize("site_status,item_status", [(423, 200), (404, 200), (200, 404), (200, 410)])
async def test_locked_share_is_not_lost_or_reported_deleted(source_factory, site_status, item_status):
    make, *_ = source_factory
    handler, requested = _dead_link_handler(share_status=423, site_status=site_status, item_status=item_status)
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as raised:
            await source.resolve_file(DEAD_LINK)
    assert raised.value.status_code == 423
    assert len(requested) == (4 if site_status == 200 else 2)


async def test_locked_share_respects_retry_after_before_an_alternate_request(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda req: httpx.Response(423, headers={"Retry-After": "600"})) as source:
        with pytest.raises(ChatGraphError) as raised:
            await source.resolve_file(DEAD_LINK)
    assert raised.value.status_code == 423
    assert raised.value.retry_after == 600
    assert sum(r.url.host == "graph.microsoft.com" for r in requests) == 1


async def test_documented_onedrive_short_share_url_is_resolved(source_factory):
    make, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json={"id": "item", "parentReference": {"driveId": "drive"}})) as source:
        assert (await source.resolve_file("https://1drv.ms/u/s!example"))["id"] == "item"


async def test_file_refresh_checks_stable_identity(source_factory):
    make, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json={"id": "other", "parentReference": {"driveId": "drive"}})) as source:
        with pytest.raises(RuntimeError, match="identity"):
            await source.refresh_file("drive", "item")


async def test_file_download_streams_without_bearer_on_redirect(source_factory):
    make, requests, *_ = source_factory
    content = Bytes([b"one", b"two"])

    def handler(request):
        if request.url.path == "/start":
            return httpx.Response(302, headers={"Location": "https://cdn.files.1drv.com/end?signature=secret"})
        return httpx.Response(200, stream=content, headers={"Content-Length": "6", "Content-Type": "application/pdf"})

    async with make(handler) as source:
        item = {"id": "item", "size": 6, "parentReference": {"driveId": "drive"}, "@microsoft.graph.downloadUrl": "https://tenant.sharepoint.com/start?signature=secret"}
        async with source.open_file(item) as (stream, size, content_type):
            assert content.consumed == 0
            assert size == 6 and content_type == "application/pdf"
            assert b"".join([chunk async for chunk in stream]) == b"onetwo"
    assert content.closed
    assert all("authorization" not in r.headers for r in requests if r.url.host != "login.microsoftonline.com")


async def test_untrusted_download_redirect_is_rejected_and_redacted(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(302, headers={"Location": "https://attacker.example/private?signature=secret"})) as source:
        with pytest.raises(RuntimeError) as error:
            async with source.open_file({"size": 1, "@microsoft.graph.downloadUrl": "https://tenant.sharepoint.com/start?signature=secret"}):
                pytest.fail("untrusted redirect was accepted")
        assert "secret" not in str(error.value)
        assert error.value.target_diagnostics["target_stage"] == "redirect"
        assert error.value.target_diagnostics["rejection_rule"] == "host_not_allowed"
        assert error.value.target_diagnostics["rejected_hostname"] == "attacker.example"
        assert "secret" not in str(error.value.target_diagnostics)
    assert not any(r.url.host == "attacker.example" for r in requests)


async def test_hosted_unknown_length_remains_unknown_and_partial_read_closes(source_factory):
    make, requests, *_ = source_factory
    content = Bytes([b"one", b"two"])
    async with make(lambda request: httpx.Response(200, stream=content)) as source:
        async with source.open_hosted("chat", "message", "hosted") as (stream, size, _):
            assert size is None
            assert await anext(stream)
    assert content.closed
    assert next(r for r in requests if r.url.host == "graph.microsoft.com").headers["authorization"].startswith("Bearer ")


async def test_cancelled_stream_closes_response_and_owned_pool(source_factory):
    make, _, clients, *_ = source_factory
    content = Bytes([b"one", b"two"])
    with pytest.raises(asyncio.CancelledError):
        async with make(lambda request: httpx.Response(200, stream=content)) as source:
            async with source.open_hosted("chat", "message", "hosted") as (stream, _, _):
                await anext(stream)
                raise asyncio.CancelledError
    assert content.closed and all(c.is_closed for c in clients)


async def test_truncated_stream_is_not_success(source_factory):
    make, *_ = source_factory
    async with make(lambda request: httpx.Response(200, stream=Bytes([b"one"]), headers={"Content-Length": "6"})) as source:
        with pytest.raises(RuntimeError, match="length"):
            async with source.open_hosted("chat", "message", "hosted") as (stream, _, _):
                _ = [chunk async for chunk in stream]


async def test_exhausted_throttling_is_explicit_failure(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(503, headers={"Retry-After": "0"})) as source:
        with pytest.raises(RuntimeError, match="503"):
            _ = [page async for page in source.iter_message_pages("chat")]
    assert len([r for r in requests if r.url.host == "graph.microsoft.com"]) == 5


@pytest.mark.parametrize("operation", ["messages", "hosted"])
async def test_closed_source_cannot_reopen_owned_pool(source_factory, operation):
    make, _, clients, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json={"value": []})) as source:
        pass
    count = len(clients)
    with pytest.raises(RuntimeError, match="closed"):
        if operation == "messages":
            _ = [page async for page in source.iter_message_pages("chat")]
        else:
            async with source.open_hosted("chat", "message", "hosted"):
                pass
    assert len(clients) == count
    assert all(c.is_closed for c in clients)


async def test_public_configuration_hash_matches_open_source(source_factory):
    make, *_ = source_factory
    module = importlib.import_module("shared.chat_capture_graph")
    async with make(lambda request: httpx.Response(200, json={"value": []})) as source:
        assert source.permission_scope_hash == module.permission_scope_hash_for(
            tenant_id="tenant", principal_id="user")


async def test_pooled_apps_share_one_capture_scope(source_factory):
    """Railway round-robins a pool of app registrations with the same tenant consent. A chat
    read by another pooled app is the same capture scope, so verified content is reused instead
    of re-downloaded; other users and tenants stay separate scopes."""
    make, *_ = source_factory
    ok = lambda request: httpx.Response(200, json={"value": []})
    async with make(ok) as first, make(ok, application_id="other-app") as pooled, \
            make(ok, principal_id="other-user") as other_user, make(ok, tenant_id="other-tenant") as other_tenant:
        assert pooled.permission_scope_hash == first.permission_scope_hash
        assert other_user.permission_scope_hash != first.permission_scope_hash
        assert other_tenant.permission_scope_hash != first.permission_scope_hash


async def test_provider_denial_keeps_safe_code_and_request_id_without_error_message(source_factory):
    make, *_ = source_factory
    request_id = '11111111-2222-3333-4444-555555555555'
    def handler(request):
        return httpx.Response(403, headers={'request-id': request_id}, json={'error': {
            'code': 'Forbidden', 'message': 'https://private.invalid/?token=secret',
            'innerError': {'code': 'InsufficientPrivileges', 'request-id': request_id}}})
    async with make(handler) as source:
        with pytest.raises(Exception) as error:
            _ = [page async for page in source.iter_message_pages('chat')]
    assert getattr(error.value, 'code', None) == 'Forbidden'
    assert getattr(error.value, 'inner_code', None) == 'InsufficientPrivileges'
    assert getattr(error.value, 'request_id', None) == request_id
    assert 'secret' not in str(error.value)


async def test_binary_source_chunks_fit_shared_spool_buffer(source_factory):
    make, *_ = source_factory
    async with make(lambda request: httpx.Response(200,content=b'x'*(1024*1024))) as source:
        async with source.open_hosted('chat','message','hosted') as (stream, size, _):
            sizes = [len(chunk) async for chunk in stream]
    assert sum(sizes)==1024*1024 and max(sizes)<=65536


async def test_direct_chat_routes_share_the_per_chat_pace_bucket(source_factory, monkeypatch):
    from shared import chat_capture_graph
    make, *_ = source_factory
    monkeypatch.setattr(chat_capture_graph, "_RESOURCE_BUCKETS", {})
    async with make(lambda request: httpx.Response(200, json={"value": []})) as source:
        for path in ("/v1.0/chats/abc/messages", "/v1.0/chats/abc/messages/m1/hostedContents",
                     "/v1.0/chats/abc/messages/m1/hostedContents/h1/$value"):
            await source._pace("https://graph.microsoft.com" + path)
        assert list(chat_capture_graph._RESOURCE_BUCKETS) == [(source._initial_tenant, "chat", "abc")]


async def test_chat_list_expands_members_for_folder_names(source_factory):
    """Topic-less chats are named after their other members, so the principal-scoped
    chat list must carry members inline (one request, no per-chat /members fan-out)."""
    make, requests, *_ = source_factory
    page = {"value": [{"id": "chat", "topic": None, "chatType": "oneOnOne",
                       "members": [{"displayName": "Rohit", "userId": "2"}]}]}
    async with make(lambda request: httpx.Response(200, json=page)) as source:
        chats = [c async for c in source.iter_chats()]
    assert chats[0]["members"][0]["displayName"] == "Rohit"
    listing = [r for r in requests if r.url.host == "graph.microsoft.com"][0]
    assert listing.url.path == "/v1.0/users/user/chats" and listing.url.params.get("$expand") == "members"


async def test_latest_message_change_reads_one_newest_modified_message(source_factory):
    """Incremental check: one request for the most recently modified message of the chat."""
    from datetime import datetime, timezone
    make, requests, *_ = source_factory

    def handler(request):
        assert request.url.path == "/v1.0/chats/chat/messages"
        assert request.url.params["$top"] == "1"
        assert request.url.params["$orderby"] == "lastModifiedDateTime desc"
        return httpx.Response(200, json={"value": [{"id": "one", "lastModifiedDateTime": "2026-11-04T01:24:04.9051234Z"}]})

    async with make(handler) as source:
        latest = await source.latest_message_change("chat")
    assert latest == datetime(2026, 11, 4, 1, 24, 4, 905123, tzinfo=timezone.utc)
    assert len([r for r in requests if r.url.host == "graph.microsoft.com"]) == 1


async def test_changed_chats_since_sweeps_every_chat_of_the_user_in_one_window(source_factory):
    """One getAllMessages sweep (lastModifiedDateTime window, nextLink pages) names the changed chats;
    a message with no chat is ignored."""
    from datetime import datetime, timezone
    make, requests, *_ = source_factory
    pages = [{"value": [{"id": "1", "chatId": "a"}, {"id": "2", "chatId": None}],
              "@odata.nextLink": "https://graph.microsoft.com/v1.0/users/user/chats/getAllMessages?$skiptoken=x"},
             {"value": [{"id": "3", "chatId": "b"}, {"id": "4", "chatId": "a"}]}]

    def handler(request):
        assert request.url.path == "/v1.0/users/user/chats/getAllMessages"
        return httpx.Response(200, json=pages.pop(0))

    since, until = datetime(2026, 11, 4, 1, 0, tzinfo=timezone.utc), datetime(2026, 11, 5, 2, 30, tzinfo=timezone.utc)
    async with make(handler) as source:
        changed, page_count, messages = await source.changed_chats_since(since, until)
    assert (changed, page_count, messages) == ({"a", "b"}, 2, 4)
    first = [r for r in requests if r.url.host == "graph.microsoft.com"][0]
    assert first.url.params["$top"] == "250"
    assert first.url.params["$filter"] == ("lastModifiedDateTime gt 2026-11-04T01:00:00.000Z"
                                           " and lastModifiedDateTime lt 2026-11-05T02:30:00.000Z")


async def test_latest_message_change_of_an_empty_chat_is_none_and_bad_rows_fail(source_factory):
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json={"value": []})) as source:
        assert await source.latest_message_change("chat") is None
    async with make(lambda request: httpx.Response(200, json={"value": [{"id": "x"}]})) as source:
        with pytest.raises(ChatGraphError):
            await source.latest_message_change("chat")


async def test_microsoft_server_errors_retry_on_a_short_fixed_wait_and_throttling_backs_off(monkeypatch):
    """Railway 2026-11-04: hosted contents answering 500 waited 1+2+4+8 s each. Backoff is for
    throttling (429); a Microsoft server error retries after a short fixed wait, never above 10 s."""
    from shared import chat_capture_graph
    waits = []

    async def sleep(seconds):
        waits.append(seconds)

    monkeypatch.setattr(chat_capture_graph, "asyncio", SimpleNamespace(sleep=sleep))
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/chats/c/messages/m/hostedContents/h/$value")

    async def pause(status, attempts, headers=None):
        for attempt in range(attempts):
            await chat_capture_graph.StrictChatGraphSource._pause(None, httpx.Response(status, headers=headers, request=request), attempt)

    await pause(500, 4)
    await pause(502, 1, {"Retry-After": "60"})
    await pause(429, 4)
    await pause(503, 1, {"Retry-After": "30"})
    assert waits == [2, 2, 2, 2, 10, 1, 2, 4, 8, 30]


async def test_message_listing_orders_by_creation_so_no_message_is_skipped(source_factory):
    """Real tenant 2026-11-04: Graph's default listing (lastModifiedDateTime) returned 139 of a
    meeting chat's 4,689 messages; createdDateTime desc returned all of them, and across 215 chats
    it returned every message the default listing did."""
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json={'value': []})) as source:
        assert [page async for page in source.iter_message_pages('chat')] == [[]]
    listed = [r for r in requests if r.url.host == 'graph.microsoft.com' and r.url.path.endswith('/messages')]
    assert [r.url.params.get('$orderby') for r in listed] == ['createdDateTime desc']


async def test_throttling_gets_a_longer_backoff_budget_than_server_errors(source_factory, monkeypatch):
    """Railway 2026-11-04: Teams answered hosted-content 429s with Retry-After 0-8 s; four
    retries (one immediate on Retry-After 0) ran out in ~17 s and left two meeting chats PARTIAL."""
    from shared import chat_capture_graph
    from shared.chat_capture_graph import StrictChatGraphSource, ChatGraphError
    from shared.graph_ratelimit import retry_wait
    waits = []

    async def pause(self, response, attempt):
        waits.append(retry_wait(response.status_code, 0.0, attempt))

    monkeypatch.setattr(StrictChatGraphSource, "_pause", pause)
    make, requests, *_ = source_factory
    for status, sent in ((429, 9), (500, 5)):
        requests.clear()
        async with make(lambda request: httpx.Response(status, headers={"Retry-After": "0"})) as source:
            with pytest.raises(ChatGraphError):
                _ = [page async for page in source.iter_message_pages("chat")]
        assert sum(r.url.host == "graph.microsoft.com" for r in requests) == sent
    assert waits[:8] == [1, 2, 4, 8, 16, 32, 32, 32] and waits[8:] == [0, 0, 0, 0]


async def test_hosted_video_bytes_are_tried_once_not_retried(source_factory, monkeypatch):
    """Real tenant 2026-11-04: every hosted item whose id names /views/video (57/57) answered
    $value with 500 on every try, while images and audio downloaded. Retrying a video costs ~17 s
    per item and stretched a meeting chat into the run's tail; it gets one request."""
    import base64
    from shared.chat_capture_graph import StrictChatGraphSource, ChatGraphError

    async def no_wait(*args):
        pass

    monkeypatch.setattr(StrictChatGraphSource, "_pause", no_wait)
    hosted = lambda view: base64.b64encode(
        f"id=x-0-cus-d1-abc,type=1,url=https://us-api.asm.skype.com/v1/objects/0-cus-d1-abc/views/{view}".encode()).decode()
    make, requests, *_ = source_factory
    for view, sent in (("video", 1), ("imgo", 5)):
        requests.clear()
        async with make(lambda request: httpx.Response(500)) as source:
            with pytest.raises(ChatGraphError) as raised:
                async with source.open_hosted("chat", "message", hosted(view)):
                    pass
        assert raised.value.status_code == 500
        assert sum(r.url.path.endswith("/$value") for r in requests) == sent, view


class Dropping(httpx.AsyncByteStream):
    """A download whose connection drops after ``chunks``."""

    def __init__(self, chunks):
        self.chunks = chunks

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk
        raise httpx.ReadError("connection dropped")


HEAD = b"a" * 65536   # one full read chunk: httpx hands out 64 KiB chunks
FILE = {"id": "item", "size": 6, "parentReference": {"driveId": "drive"},
        "@microsoft.graph.downloadUrl": "https://tenant.sharepoint.com/download?signature=secret"}


@pytest.fixture
def no_backoff(monkeypatch):
    from shared.chat_capture_graph import StrictChatGraphSource

    async def no_wait(*args):
        pass
    monkeypatch.setattr(StrictChatGraphSource, "_pause", no_wait)


async def test_file_download_resumes_from_the_spooled_bytes(source_factory, no_backoff):
    """A dropped download continues with a Range request for the same version (If-Range ETag)
    instead of failing the file and restarting it from byte 0 next run."""
    make, requests, *_ = source_factory
    total = len(HEAD) + 3

    def handler(request):
        if "range" not in request.headers:
            return httpx.Response(200, stream=Dropping([HEAD]), headers={"Content-Length": str(total), "ETag": '"v1"'})
        assert request.headers["range"] == f"bytes={len(HEAD)}-" and request.headers["if-range"] == '"v1"'
        return httpx.Response(206, content=b"def", headers={"Content-Range": f"bytes {len(HEAD)}-{total - 1}/{total}"})

    async with make(handler) as source:
        async with source.open_file({**FILE, "size": total}) as (stream, size, _):
            assert b"".join([chunk async for chunk in stream]) == HEAD + b"def" and size == total
    assert sum(r.url.host == "tenant.sharepoint.com" for r in requests) == 2


@pytest.mark.parametrize("status, body, headers", [
    (200, b"x" * 65539, {"ETag": '"v2"'}),                        # the file changed: whole new body
    (206, b"xyz", {"Content-Range": "bytes 0-2/65539"}),          # not the range asked for
    (416, b"", {}),
])
async def test_file_resume_never_mixes_versions(source_factory, no_backoff, status, body, headers):
    make, *_ = source_factory
    total = len(HEAD) + 3

    def handler(request):
        if "range" not in request.headers:
            return httpx.Response(200, stream=Dropping([HEAD]), headers={"Content-Length": str(total), "ETag": '"v1"'})
        return httpx.Response(status, content=body, headers=headers)

    received = []
    async with make(handler) as source:
        with pytest.raises(RuntimeError, match="interrupted|resume"):
            async with source.open_file({**FILE, "size": total}) as (stream, _, _):
                async for chunk in stream:
                    received.append(chunk)
    assert b"".join(received) == HEAD


async def test_download_without_etag_is_not_resumed(source_factory, no_backoff):
    from shared.chat_capture_graph import ChatContentInterrupted
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(200, stream=Dropping([b"abc"]), headers={"Content-Length": "6"})) as source:
        with pytest.raises(ChatContentInterrupted, match="interrupted"):
            async with source.open_file(FILE) as (stream, _, _):
                _ = [chunk async for chunk in stream]
    assert sum(r.url.host == "tenant.sharepoint.com" for r in requests) == 1


async def test_pool_timeout_before_the_body_is_retried(source_factory, no_backoff):
    make, *_ = source_factory
    calls = []

    def handler(request):
        calls.append(request)
        if len(calls) == 1:
            raise httpx.PoolTimeout("no free connection")
        return httpx.Response(200, content=b"abcdef", headers={"Content-Length": "6"})

    async with make(handler) as source:
        async with source.open_file(FILE) as (stream, _, _):
            assert b"".join([chunk async for chunk in stream]) == b"abcdef"
    assert len(calls) == 2


async def test_content_downloads_never_queue_on_the_connection_pool(source_factory):
    """8 chats x 8 binaries share one source: at most 16 content streams run at once, below the
    pool's connection limit, so page and metadata calls always find a connection."""
    make, *_ = source_factory
    release, state = asyncio.Event(), {"now": 0, "peak": 0}

    async def handler(request):
        state["now"] += 1
        state["peak"] = max(state["peak"], state["now"])
        await release.wait()
        state["now"] -= 1
        return httpx.Response(200, content=b"abcdef", headers={"Content-Length": "6"})

    async def download(source):
        async with source.open_file(FILE) as (stream, _, _):
            return b"".join([chunk async for chunk in stream])

    async with make(handler) as source:
        tasks = [asyncio.create_task(download(source)) for _ in range(24)]
        for _ in range(200):
            await asyncio.sleep(0)
        peak = state["peak"]
        release.set()
        assert await asyncio.gather(*tasks) == [b"abcdef"] * 24
    assert peak == 16


async def test_resumed_message_listing_filters_created_before_with_desc_order(source_factory):
    """Finding D[6]: a resumed chat lists only messages older than its cursor; Graph applies
    `createdDateTime lt` only with `$orderby=createdDateTime desc`."""
    from datetime import datetime, timedelta, timezone
    seen = []

    def handler(request):
        seen.append(dict(request.url.params))
        return httpx.Response(200, json={'value': []})

    make, *_ = source_factory
    before = datetime(2026, 1, 1, 7, 31, 1, tzinfo=timezone(timedelta(hours=5)))
    async with make(handler) as source:
        assert [page async for page in source.iter_message_pages('chat', before=before)] == [[]]
        assert [page async for page in source.iter_message_pages('chat')] == [[]]
    assert seen[0]['$filter'] == 'createdDateTime lt 2026-01-01T02:31:01.000Z'
    assert seen[0]['$orderby'] == 'createdDateTime desc'
    assert '$filter' not in seen[1]


@pytest.fixture
def fleet(source_factory, monkeypatch):
    """Record fleet-wide chat bucket draws; ``state["up"]`` says whether the coordinator answers."""
    from shared.graph_rate_limiter import graph_rate_limiter
    draws, state = [], {"up": True}

    async def acquire_shared(key, rate):
        draws.append((key, rate))
        return state["up"]

    monkeypatch.setattr(graph_rate_limiter, "acquire_shared", acquire_shared, raising=False)
    return draws, state


async def test_chat_routes_draw_fleet_buckets_per_app_tenant_and_route(source_factory, fleet, monkeypatch):
    make, *_ = source_factory
    draws, _ = fleet
    monkeypatch.setenv("CHAT_GRAPH_HOSTED_VALUE_RPS", "30")
    async with make(lambda request: httpx.Response(200, json={"value": []}), tenant_id="t", application_id="a") as source:
        for path in ("/v1.0/users/user/chats", "/v1.0/chats/c1/messages", "/v1.0/chats/c2/messages/m",
                     "/v1.0/users/user/chats/c3/messages", "/v1.0/chats/c4/messages/m/hostedContents",
                     "/v1.0/chats/c5/messages/m/hostedContents/h/$value",
                     "/v1.0/users/user/chats/getAllMessages", "/v1.0/users/user/chats/getAllMessages/delta"):
            await source._pace("https://graph.microsoft.com" + path)
    assert draws == [("chat:user_chats:t:a", 16.0), ("chat:messages:t:a", 16.0), ("chat:messages:t:a", 16.0),
                     ("chat:messages:t:a", 16.0), ("chat:hosted_contents:t:a", 40.0), ("chat:hosted_value:t:a", 30.0),
                     ("chat:all_messages:t:a", 160.0), ("chat:all_messages:t:a", 160.0)]


async def test_file_requests_do_not_draw_the_chat_fleet_buckets(source_factory, fleet):
    make, *_ = source_factory
    draws, _ = fleet

    def handler(request):
        if request.url.host.endswith("sharepoint.com"):
            return httpx.Response(200, content=b"file")
        return httpx.Response(200, json={"id": "item", "parentReference": {"driveId": "drive"}})

    async with make(handler) as source:
        await source.refresh_file("drive", "item")
        async with source.open_file({"@microsoft.graph.downloadUrl": "https://tenant.sharepoint.com/file"}) as (stream, _, _):
            assert b"".join([chunk async for chunk in stream]) == b"file"
    assert draws == []


@pytest.mark.parametrize("coordinator_up", [True, False])
async def test_stream_pace_limits_chat_pages_only_without_the_fleet_bucket(source_factory, pacing_clock, fleet, coordinator_up):
    """TM sets GRAPH_STREAM_PACE_REQS_PER_SEC=2: with the fleet bucket it no longer caps chat pages."""
    from shared.graph_ratelimit import AsyncTokenBucket
    make, *_ = source_factory
    _, state = fleet
    state["up"] = coordinator_up
    sent = []

    def handler(request):
        sent.append(pacing_clock["now"])
        return httpx.Response(200, json={"value": []})

    async with make(handler) as source:
        source._pacing_policy.stream_bucket = AsyncTokenBucket(2, capacity=1)
        source._pacing_policy.app_bucket = AsyncTokenBucket(5, capacity=1)
        for chat in ("a", "b", "c", "d"):
            assert [page async for page in source.iter_message_pages(chat)] == [[]]
    assert sent == ([0.0, 0.0, 0.0, 0.0] if coordinator_up else [0.0, 0.5, 1.0, 1.5])


async def test_per_chat_pace_still_applies_with_the_fleet_bucket(source_factory, pacing_clock, fleet):
    make, *_ = source_factory
    sent = []

    def handler(request):
        sent.append(pacing_clock["now"])
        return httpx.Response(200, json={"value": []})

    async with make(handler) as source:
        for _ in range(2):
            assert [page async for page in source.iter_message_pages("chat")] == [[]]
    assert sent == [0.0, 1.0]


async def test_throttled_chat_page_still_backs_off_with_the_fleet_bucket(source_factory, pacing_clock, fleet, monkeypatch):
    make, *_ = source_factory
    pauses, calls = [], 0

    async def pause(response, attempt):
        pauses.append((response.status_code, response.headers.get("Retry-After")))

    def handler(request):
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(429, headers={"Retry-After": "7"})
        return httpx.Response(200, json={"value": []})

    async with make(handler) as source:
        monkeypatch.setattr(source, "_pause", pause)
        assert [page async for page in source.iter_message_pages("chat")] == [[]]
    assert pauses == [(429, "7")] and calls == 2


# Azure rehearsal 2026-12-04: a 401 InvalidAuthenticationToken on users/{id}/chats was retried
# back-to-back; every retry hit the same rejection window, the list failed and the snapshot went
# PARTIAL with 0 planned chats. Hosted content treated the same 401 as permanent.
_EXPIRED = {"error": {"code": "InvalidAuthenticationToken", "message": "Access token has expired or is not yet valid."}}
from shared.chat_capture_graph import ChatGraphError  # noqa: E402


@pytest.fixture
def token_waits(monkeypatch):
    waits = []
    real_sleep = asyncio.sleep

    async def sleep(seconds, *args, **kwargs):
        waits.append(seconds)
        await real_sleep(0)
    monkeypatch.setattr("shared.chat_capture_graph.asyncio.sleep", sleep)
    return waits


def _graph_401(requests):
    return [r for r in requests if r.url.host == "graph.microsoft.com"]


def _mints(requests):
    return sum(r.url.host == "login.microsoftonline.com" for r in requests)


async def test_expired_token_on_chat_list_remints_and_waits_out_the_window(source_factory, token_waits):
    make, requests, *_ = source_factory
    answers = iter([httpx.Response(401, json=_EXPIRED), httpx.Response(401, json=_EXPIRED)])

    def handler(request):
        return next(answers, None) or httpx.Response(200, json={"value": [{"id": "c1"}]})

    async with make(handler) as source:
        assert [chat["id"] async for chat in source.iter_chats()] == ["c1"]
    assert len(_graph_401(requests)) == 3 and _mints(requests) == 3
    assert sum(token_waits) >= 5  # retries leave the rejection window, not hammer it


async def test_expired_token_on_chat_list_is_bounded(source_factory, token_waits):
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(401, json=_EXPIRED)) as source:
        with pytest.raises(ChatGraphError) as caught:
            _ = [chat async for chat in source.iter_chats()]
    assert caught.value.status_code == 401 and len(_graph_401(requests)) == 3


async def test_other_401_on_chat_list_gets_one_remint(source_factory, token_waits):
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(401)) as source:  # empty body
        with pytest.raises(ChatGraphError) as caught:
            _ = [chat async for chat in source.iter_chats()]
    assert caught.value.status_code == 401 and len(_graph_401(requests)) == 2 and token_waits


async def test_expired_token_on_hosted_content_remints_and_retries(source_factory, token_waits):
    make, requests, *_ = source_factory
    answers = iter([httpx.Response(401, json=_EXPIRED)])

    def handler(request):
        return next(answers, None) or httpx.Response(200, content=b"image")

    async with make(handler) as source:
        async with source.open_hosted("chat", "message", "image") as (body, _, _):
            assert b"".join([chunk async for chunk in body]) == b"image"
    assert len(_graph_401(requests)) == 2 and _mints(requests) == 2 and token_waits


async def test_expired_token_on_hosted_content_is_bounded_and_other_401_gets_one_remint(source_factory, token_waits):
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(401, json=_EXPIRED)) as source:
        with pytest.raises(ChatGraphError) as caught:
            async with source.open_hosted("chat", "message", "image"):
                pass
    assert caught.value.status_code == 401 and len(_graph_401(requests)) == 3
    requests.clear()
    async with make(lambda request: httpx.Response(401, json={"error": {"code": "Unauthorized"}})) as source:
        with pytest.raises(ChatGraphError):
            async with source.open_hosted("chat", "message", "image"):
                pass
    assert len(_graph_401(requests)) == 2


@pytest.mark.parametrize("request_type", ["page", "content"])
async def test_held_capture_waits_out_microsoft_throttle_and_continues(source_factory, monkeypatch, request_type):
    """A refused chat's export capture holds its turn (provider_hold_turn_scope): Microsoft's 429 Retry-After
    is slept out in place and the same request sent again, instead of handing the turn back mid-export."""
    from shared.graph_rate_limiter import graph_rate_limiter
    from shared.chat_capture_graph import StrictChatGraphSource
    from shared.provider_runtime import provider_hold_turn_scope
    monkeypatch.setenv("PROVIDER_SCOPED_ADMISSION_ENABLED", "true")
    sleeps, real_sleep, answers = [], asyncio.sleep, iter([429, 429, 200])

    @asynccontextmanager
    async def admit(context, **kwargs):
        yield

    async def cooldown(context, delay):
        pass

    async def fake_sleep(seconds, *args, **kwargs):
        sleeps.append(seconds)
        await real_sleep(0)

    async def pause(*args):
        pytest.fail("a held throttle is waited out once, not retried by the source's own backoff")

    monkeypatch.setattr(graph_rate_limiter, "admit", admit)
    monkeypatch.setattr(graph_rate_limiter, "cooldown", cooldown)
    monkeypatch.setattr(StrictChatGraphSource, "_pause", pause)

    def handler(request):
        status = next(answers)
        if status == 429:
            return httpx.Response(429, headers={"Retry-After": "900"})
        return httpx.Response(200, content=b"hosted") if request_type == "content" else httpx.Response(200, json={"value": []})

    make, requests, *_ = source_factory
    async with make(handler) as source, provider_hold_turn_scope():
        monkeypatch.setattr(asyncio, "sleep", fake_sleep)
        if request_type == "page":
            assert [page async for page in source.iter_message_pages("chat")] == [[]]
        else:
            async with source.open_hosted("chat", "message", "hosted") as (body, _, _):
                assert b"".join([chunk async for chunk in body]) == b"hosted"
        monkeypatch.setattr(asyncio, "sleep", real_sleep)
    assert [round(seconds) for seconds in sleeps if seconds > 1] == [900, 900]
    assert sum(request.url.host == "graph.microsoft.com" for request in requests) == 3


@pytest.mark.parametrize("status", [429, 502, 503, 504])
def test_a_throttled_chat_binary_stays_unresolved_so_the_chat_is_read_again(status):
    """Throttled hosted content / files are never recorded unavailable (that is final: _known_unavailable
    skips them on every later read). They stay unresolved: the chat publishes PARTIAL, is never reused
    (reuse/link need a COMPLETE capture) and the next backup reads it in full."""
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    assert not _source_unavailable(ChatGraphError("Graph capture hosted failed with HTTP %d" % status,
                                                  status_code=status))


def test_malware_flagged_file_is_unavailable_but_access_denied_stays_unresolved():
    """TM finding 08: SharePoint never serves a file it flagged (403 malwareDetected): unavailable,
    not a gap that leaves the chat PARTIAL. A revoked link (403 accessDenied) stays unresolved."""
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    flagged = ChatGraphError("Graph capture content failed with HTTP 403", status_code=403)
    flagged.code = "malwareDetected"
    denied = ChatGraphError("Graph capture content failed with HTTP 403", status_code=403)
    denied.code = "accessDenied"
    assert _source_unavailable(flagged) and not _source_unavailable(denied)


async def test_untrusted_download_redirect_stays_unresolved(source_factory):
    """Only a chat's own link outside Microsoft storage is unavailable; a download redirected off it is not."""
    from shared.chat_capture import _source_unavailable
    make, *_ = source_factory
    async with make(lambda request: httpx.Response(302, headers={"Location": "https://attacker.example/x"})) as source:
        with pytest.raises(RuntimeError) as error:
            async with source.open_file({"size": 1, "@microsoft.graph.downloadUrl": "https://tenant.sharepoint.com/start"}):
                pass
    assert not _source_unavailable(error.value)


async def test_share_lookup_400_falls_back_to_the_file_path(source_factory):
    """TM finding 08: /shares/u!{url}/driveItem answered 400 invalidRequest for links the path lookup
    resolves; the 403 fallback is tried before giving up."""
    make, *_ = source_factory
    handler, requested = _dead_link_handler(share_status=400)
    async with make(handler) as source:
        assert (await source.resolve_file(DEAD_LINK))["id"] == "item"


async def test_share_lookup_400_the_path_cannot_settle_stays_400_unresolved(source_factory):
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    handler, _ = _dead_link_handler(share_status=400, site_status=403)
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as raised:
            await source.resolve_file(DEAD_LINK)
    assert raised.value.status_code == 400 and not _source_unavailable(raised.value)


def _jumping_listing(event_listed_by_modified=True):
    """8wkpkx 2026-12-10: the createdDateTime desc listing returned a short page whose continuation
    jumped past the chat's membersAdded event (created between that page and the next); a
    lastModifiedDateTime window between the two pages returned it."""
    def msg(i, created, kind="message"):
        return {"id": str(i), "chatId": "chat", "messageType": kind, "createdDateTime": created,
                "lastModifiedDateTime": created}
    newest = [msg(i, f"2026-12-06T15:52:{59 - i // 10:02d}.{i:03d}Z") for i in range(50)]
    short = [msg(100 + i, f"2026-12-06T15:52:{33 - i:02d}.758Z") for i in range(3)]
    older = [msg(200 + i, f"2025-03-27T07:02:{10 - i:02d}.355Z") for i in range(5)]
    event = msg(999, "2026-03-04T19:59:32.962Z", "unknownFutureValue")
    seen = []

    def handler(request):
        params = dict(request.url.params)
        seen.append(params)
        if "lastModifiedDateTime" in params.get("$filter", ""):
            return httpx.Response(200, json={"value": [event] if event_listed_by_modified else []})
        page = params.get("$skiptoken")
        if page is None:
            return httpx.Response(200, json={"value": newest, "@odata.nextLink": str(request.url.copy_merge_params({"$skiptoken": "2"}))})
        if page == "2":
            return httpx.Response(200, json={"value": short, "@odata.nextLink": str(request.url.copy_merge_params({"$skiptoken": "3"}))})
        return httpx.Response(200, json={"value": older})
    return handler, seen


async def test_message_listing_recovers_rows_the_created_listing_jumps_over(source_factory):
    make, *_ = source_factory
    handler, seen = _jumping_listing()
    async with make(handler) as source:
        ids = [m["id"] for page in [p async for p in source.iter_message_pages("chat")] for m in page]
    assert "999" in ids and len(ids) == len(set(ids)) == 59
    gap = [p for p in seen if "lastModifiedDateTime" in p.get("$filter", "")]
    assert gap == [{"$top": "50", "$orderby": "lastModifiedDateTime desc",
                    "$filter": "lastModifiedDateTime gt 2025-03-27T07:02:10.355Z and lastModifiedDateTime lt 2026-12-06T15:52:31.758Z"}]


async def test_message_listing_probes_only_after_a_short_page_with_a_next_page(source_factory):
    make, *_ = source_factory
    seen = []

    def handler(request):
        seen.append(dict(request.url.params))
        return httpx.Response(200, json={"value": [{"id": "1", "chatId": "chat", "messageType": "message",
                                                    "createdDateTime": "2026-01-01T00:00:00Z"}]})
    async with make(handler) as source:
        assert len([p async for p in source.iter_message_pages("chat")]) == 1
    assert len(seen) == 1


async def test_reconcile_slice_lists_the_rows_the_created_listing_jumps_over(source_factory):
    make, *_ = source_factory
    handler, _ = _jumping_listing()
    async with make(handler) as source:
        found, ended = await source.message_slice("chat", None, max_pages=100)
    assert ended and "999" in {m["id"] for m in found} and len(found) == 59


async def test_share_target_validation_keeps_a_document_anchor_out_of_the_http_target(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda req: httpx.Response(200, json={"id": "item", "parentReference": {"driveId": "d"}})) as source:
        assert (await source.resolve_file(LIBRARY_LINK + "#page=3"))["id"] == "item"
    requests = [r for r in requests if r.method == "GET"]
    assert len(requests) == 1 and requests[0].url.host == "graph.microsoft.com"
    assert requests[0].url.path.startswith("/v1.0/shares/") and not requests[0].url.fragment


@pytest.mark.parametrize("link", [None, "https:///missing-host", "https://tenant.sharepoint.com:invalid/x",
                                   "https://tenant.sharepoint.com\\@other.invalid/path", "http://tenant.sharepoint.com:bad/x"])
async def test_malformed_reference_is_a_local_gap_without_any_outbound_request(source_factory, link):
    from shared.chat_capture_graph import ChatGraphError, UNTRUSTED_TARGET
    from shared.chat_capture import _source_unavailable
    make, requests, *_ = source_factory
    async with make(lambda req: pytest.fail("invalid link was fetched")) as source:
        with pytest.raises(ChatGraphError) as error:
            await source.resolve_file(link)
    assert all(r.url.host == "login.microsoftonline.com" for r in requests) and error.value.code == UNTRUSTED_TARGET
    assert not _source_unavailable(error.value, "CHAT_ATTACHMENT")
    assert "tenant" not in str(error.value)


@pytest.mark.parametrize("status", [400, 403, 404])
async def test_sharing_route_and_paginated_library_recover_file_via_graph_only(source_factory, status):
    make, requests, *_ = source_factory
    handler, _ = _library_handler()

    def responses(request):
        path = request.url.path
        if path.startswith("/v1.0/shares/"):
            return httpx.Response(status, json={"error": {"code": "notAllowed"}})
        if path.endswith("/drives") and "page" not in request.url.params:
            return httpx.Response(200, json={"value": [], "@odata.nextLink": str(request.url.copy_with(query=b"page=2"))})
        return handler(request)

    async with make(responses) as source:
        item = await source.resolve_file(LIBRARY_LINK.replace("/sites/", "/:w:/r/sites/"))
    assert item["id"] == "item"
    assert all(r.url.host == "graph.microsoft.com" for r in requests if r.method == "GET")
    assert len([r for r in requests if r.url.path.endswith("/drives")]) == 2


def test_transient_file_read_is_not_an_unavailable_file():
    from shared.chat_capture_graph import source_unavailable
    assert not source_unavailable(500, None, "CHAT_ATTACHMENT", "id")
    assert not source_unavailable(423, None, "CHAT_ATTACHMENT", "id")


@pytest.mark.parametrize("site_status", [403, 503])
async def test_inconclusive_file_path_cannot_confirm_missing_share(source_factory, site_status, monkeypatch):
    from shared.chat_capture_graph import ChatGraphError, StrictChatGraphSource, source_unavailable

    async def no_wait(*args):
        pass

    monkeypatch.setattr(StrictChatGraphSource, "_pause", no_wait)
    make, *_ = source_factory
    handler, _ = _dead_link_handler(share_status=404, site_status=site_status)
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as raised:
            await source.resolve_file(DEAD_LINK)
    assert raised.value.status_code == site_status
    assert not source_unavailable(site_status, getattr(raised.value, "code", None), "CHAT_ATTACHMENT")


@pytest.mark.parametrize("link,rule,host", [
    (None, "missing_url", None),
    ("http://Tenant.SharePoint.com/path", "https_required", "tenant.sharepoint.com"),
    ("https:///bad", "missing_host", None),
    ("https://[broken/path", "malformed_url", None),
    ("https://tenant..sharepoint.com/path", "invalid_hostname", None),
    ("https://tenant.sharepoint.com:wrong/path", "invalid_port", "tenant.sharepoint.com"),
    ("https://tenant.sharepoint.com:444/path", "port_not_allowed", "tenant.sharepoint.com"),
    ("https://user:secret@tenant.sharepoint.com/path", "embedded_credentials", "tenant.sharepoint.com"),
    ("https://tenant.sharepoint.com/abc\nxyz", "control_character", None),
    ("https://tenant.sharepoint.com/abc\x7f", "control_character", None),
    ("https://tenant.sharepoint.com\\@other.invalid/file", "backslash", None),
    ("https://tenant.sharepoint.invalid/path", "host_not_allowed", "tenant.sharepoint.invalid"),
])
def test_reference_rejection_rule_and_sanitized_host(link, rule, host):
    import hashlib
    from shared.chat_capture_graph import UNTRUSTED_TARGET, _target

    with pytest.raises(ChatGraphError) as caught:
        _target(link, stage="reference")
    assert caught.value.code == UNTRUSTED_TARGET
    assert caught.value.target_diagnostics == {
        "target_stage": "reference", "rejection_rule": rule, "rejected_hostname": host,
        "url_fingerprint": hashlib.sha256(link.encode()).hexdigest() if link else None}
    assert "secret" not in str(vars(caught.value))


async def test_unsafe_attachment_id_is_correlatable_without_injecting_a_url_into_logs(caplog):
    import hashlib
    from shared.chat_capture import ChatObservationLedger
    from shared.chat_capture_graph import _target

    identifier = "https://files.example.com/privatePath?token=privateToken\ninjected=true"
    digest = hashlib.sha256(identifier.encode()).hexdigest()
    with pytest.raises(ChatGraphError) as caught:
        _target("https://tenant.sharepoint.invalid/a", stage="reference")
    with ChatObservationLedger(SimpleNamespace()) as ledger:
        ledger.failure(0, "CHAT_ATTACHMENT", caught.value, identifier, "message")
        errors = ledger.failure_details()
    assert f"attachment_id=sha256:{digest}" in caplog.text
    assert errors[0]["graph_id"] == f"sha256:{digest}"
    assert not any(value in caplog.text + str(errors) for value in ("privateToken", "privatePath", "injected=true"))


@pytest.mark.parametrize("link,rule", [
    ("https://tenant.sharepoint.com/start#fragment", "fragment"),
    ("https://[broken/path", "malformed_url"),
    ("https://tenant.sharepoint.com:/path", "invalid_port"),
    (" https://tenant.sharepoint.com/path", "leading_space"),
])
async def test_rejection_rule_validates_download_before_any_file_request(source_factory, link, rule):
    make, requests, *_ = source_factory
    async with make(lambda req: pytest.fail("rejected download requested")) as source:
        opening = source.open_file({"size": 1, "@microsoft.graph.downloadUrl": link})
        with pytest.raises(ChatGraphError) as caught:
            async with opening:
                pytest.fail("rejected download opened")
    assert caught.value.target_diagnostics["target_stage"] == "download"
    assert caught.value.target_diagnostics["rejection_rule"] == rule
    assert all(r.url.host == "login.microsoftonline.com" for r in requests)


@pytest.mark.parametrize("link", [
    "https://tenant.sharepoint.com:81/file#page=2",
    "http://tenant.sharepoint.com/file",
])
async def test_nonstandard_reference_goes_only_to_graph(source_factory, link):
    import base64
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json=FILE)) as source:
        assert await source.resolve_file(link) == FILE
    calls = [r for r in requests if r.url.host != "login.microsoftonline.com"]
    encoded = base64.urlsafe_b64encode(link.partition("#")[0].encode()).decode().rstrip("=")
    assert [str(r.url) for r in calls] == [f"https://graph.microsoft.com/v1.0/shares/u!{encoded}/driveItem"]


async def test_nonstandard_share_denial_preserves_graph_and_validation_evidence(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda req: httpx.Response(403, json={"error": {"code": "accessDenied"}})) as source:
        with pytest.raises(ChatGraphError) as caught:
            await source.resolve_file("https://org.sharepoint.com:81/doc?sig=private")
    assert caught.value.status_code == 403
    assert caught.value.code == "accessDenied"
    assert caught.value.target_diagnostics["rejection_rule"] == "port_not_allowed"
    assert "private" not in str(vars(caught.value))
    assert all(r.url.host in {"graph.microsoft.com", "login.microsoftonline.com"} for r in requests)


@pytest.mark.parametrize("problem", ["rejected", "expired", "missing", "redirect"])
async def test_graph_content_recovers_an_unusable_download_without_forwarding_auth(source_factory, problem):
    make, requests, *_ = source_factory
    item = dict(FILE)
    if problem == "missing":
        del item["@microsoft.graph.downloadUrl"]
    if problem == "rejected":
        item["@microsoft.graph.downloadUrl"] = "https://files.example.com/never"

    def serve(request):
        if request.url.path == "/download":
            if problem == "expired":
                return httpx.Response(403)
            return httpx.Response(302, headers={"Location": "https://files.example.com/never"})
        if request.url.host == "graph.microsoft.com":
            assert request.url.path == "/v1.0/drives/drive/items/item/content"
            assert request.headers["Authorization"].startswith("Bearer ")
            return httpx.Response(302, headers={"Location": "https://tenant.sharepoint.com/fresh"})
        assert request.url.path == "/fresh"
        return httpx.Response(200, content=b"abcdef")

    async with make(serve) as source:
        async with source.open_file(item) as (chunks, size, _):
            assert b"".join([chunk async for chunk in chunks]) == b"abcdef"
            assert size == 6
    assert sum(r.url.host == "graph.microsoft.com" for r in requests) == 1
    assert all(r.url.host != "files.example.com" for r in requests)
    assert all("authorization" not in r.headers for r in requests if r.url.host == "tenant.sharepoint.com")


async def test_graph_content_never_follows_a_second_rejected_download(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda req: httpx.Response(302, headers={"Location": "https://files.example.com/x"})) as source:
        opening = source.open_file(FILE)
        with pytest.raises(ChatGraphError) as caught:
            async with opening:
                pytest.fail("unverified download opened")
    assert caught.value.code == "untrustedTarget"
    assert sum(r.url.host == "graph.microsoft.com" for r in requests) == 1
    assert all(r.url.host != "files.example.com" for r in requests)


@pytest.mark.parametrize("scheme", ["http", "https"])
async def test_graph_only_share_strips_credentials_and_signatures(source_factory, scheme):
    import base64
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json=FILE)) as source:
        await source.resolve_file(f"{scheme}://user:secret@tenant.sharepoint.com/a?sig=private&item=2#page=3")
    calls = [r for r in requests if r.url.host != "login.microsoftonline.com"]
    assert len(calls) == 1
    assert calls[0].url.host == "graph.microsoft.com"
    token = calls[0].url.path.split("/shares/u!")[1].split("/")[0]
    assert base64.urlsafe_b64decode(token + "==").decode() == f"{scheme}://tenant.sharepoint.com/a?item=2"


async def test_rejected_download_keeps_denial_and_safe_diagnostics(source_factory):
    make, requests, *_ = source_factory
    item = {**FILE, "@microsoft.graph.downloadUrl": "https://files.example.com/never?sig=private"}
    async with make(lambda req: httpx.Response(403, json={"error": {"code": "accessDenied"}})) as source:
        opening = source.open_file(item)
        with pytest.raises(ChatGraphError) as caught:
            async with opening:
                pytest.fail("denied file opened")
    assert caught.value.status_code == 403
    assert caught.value.code == "accessDenied"
    assert caught.value.target_diagnostics["target_stage"] == "download"
    assert "private" not in str(vars(caught.value))
    assert all(r.url.host in {"graph.microsoft.com", "login.microsoftonline.com"} for r in requests)


async def test_content_fallback_does_not_repeat_consumer_failure(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda req: httpx.Response(200, content=b"abcdef")) as source:
        downstream = ChatGraphError("consumer failed", status_code=403)
        opening = source.open_file(FILE)
        with pytest.raises(ChatGraphError) as caught:
            async with opening:
                raise downstream
    assert caught.value is downstream
    assert all(r.url.host != "graph.microsoft.com" for r in requests)


@pytest.mark.parametrize("route,status", [("hosted", 302), ("drive", 301), ("drive", 307)])
async def test_only_drive_content_can_redirect_on_a_graph_302(source_factory, route, status):
    make, requests, *_ = source_factory
    headers = {"Location": "https://tenant.sharepoint.com/storage"}
    async with make(lambda req: httpx.Response(status, headers=headers)) as source:
        drive_item = {"id": "item", "parentReference": {"driveId": "drive"}}
        opening = source.open_file(drive_item) if route == "drive" else source.open_hosted("c", "m", "h")
        with pytest.raises(ChatGraphError, match="capture content redirect refused"):
            async with opening:
                pytest.fail("unexpected redirect")
    assert [r.url.host for r in requests if r.url.host != "login.microsoftonline.com"] == ["graph.microsoft.com"]


async def test_content_fallback_also_handles_a_direct_graph_body(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda req: httpx.Response(200, content=b"abcdef")) as source:
        item = {"id": "item", "size": 6, "parentReference": {"driveId": "drive"}}
        async with source.open_file(item) as (chunks, size, _):
            assert b"".join([chunk async for chunk in chunks]) == b"abcdef"
            assert size == 6
    assert [r.url.path for r in requests if r.url.host != "login.microsoftonline.com"] == [
        "/v1.0/drives/drive/items/item/content"]


async def test_locked_download_can_still_be_read_through_graph_content(source_factory):
    make, requests, *_ = source_factory

    def respond(request):
        if request.url.host == "graph.microsoft.com":
            assert request.url.path == "/v1.0/drives/drive/items/item/content"
            return httpx.Response(200, content=b"abcdef")
        return httpx.Response(423, json={"error": {"code": "notAllowed"}})

    async with make(respond) as source:
        async with source.open_file(FILE) as (chunks, _, _):
            assert b"".join([chunk async for chunk in chunks]) == b"abcdef"
    assert [r.url.host for r in requests if r.url.host != "login.microsoftonline.com"] == [
        "tenant.sharepoint.com", "graph.microsoft.com"]


@pytest.mark.parametrize("next_status,retry_after", [(423, None), (404, None), (410, None), (200, "600")])
async def test_locked_download_has_one_bounded_fallback_and_keeps_lock(source_factory, next_status, retry_after):
    make, requests, *_ = source_factory

    def respond(request):
        if request.url.host == "graph.microsoft.com":
            return httpx.Response(next_status)
        headers = {"Retry-After": retry_after} if retry_after else {}
        return httpx.Response(423, headers=headers, json={"error": {"code": "notAllowed"}})

    async with make(respond) as source:
        opening = source.open_file(FILE)
        with pytest.raises(ChatGraphError) as raised:
            async with opening:
                pytest.fail("locked file was opened")
    assert raised.value.status_code == 423
    assert sum(r.url.host == "graph.microsoft.com" for r in requests) == (0 if retry_after else 1)


async def test_host_lock_with_retry_after_prevents_immediate_library_request(source_factory):
    make, requests, *_ = source_factory

    def reply(request):
        if request.url.path.startswith("/v1.0/shares/"):
            return httpx.Response(403)
        return httpx.Response(423, headers={"Retry-After": "120"})

    async with make(reply) as source:
        with pytest.raises(ChatGraphError) as failure:
            await source.resolve_file(DEAD_LINK)
    assert failure.value.status_code == 423
    assert failure.value.retry_after == 120
    calls = [r.url.path for r in requests if r.url.host == "graph.microsoft.com"]
    assert len(calls) == 2
    assert calls[1] == "/v1.0/sites/tenant-my.sharepoint.com"


def _parent_listing(status, final):
    first, requested = _library_handler()
    folder = "/v1.0/drives/tmv/root:/Plans:/children"
    denial = {400: "invalidRequest", 403: "accessDenied"}

    def handler(request):
        path = request.url.path
        if path.endswith("/Plan v2.docx") or path.startswith("/v1.0/shares/"):
            return httpx.Response(status, json={"error": {"code": denial[status]}})
        if path == folder:
            requested.append(path)
            if request.url.params.get("cursor"):
                return final
            return httpx.Response(200, json={"value": [{"id": "other", "name": "other.docx"}],
                "@odata.nextLink": f"https://graph.microsoft.com{folder}?cursor=2"})
        return first(request)

    return handler, requested


@pytest.mark.parametrize("status", [400, 403])
async def test_rejected_reference_parent_listing_recovers_exact_file(source_factory, status):
    make, *_ = source_factory
    file = {"id": "recovered", "name": "Plan v2.docx", "file": {}, "parentReference": {"driveId": "tmv"}}
    handler, requested = _parent_listing(status, httpx.Response(200, json={"value": [file]}))
    async with make(handler) as source:
        assert await source.resolve_file(LIBRARY_LINK) == file
    assert len([p for p in requested if p.endswith("/children")]) == 2


@pytest.mark.parametrize("status", [400, 403])
async def test_rejected_reference_requires_complete_parent_evidence(source_factory, status):
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    handler, _ = _parent_listing(status, httpx.Response(200, json={"value": []}))
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as caught:
            await source.resolve_file(LIBRARY_LINK)
    assert _source_unavailable(caught.value, "CHAT_ATTACHMENT")
    assert caught.value.status_code == status
    assert not _source_unavailable(ChatGraphError("unconfirmed", status_code=status), "CHAT_ATTACHMENT")


@pytest.mark.parametrize("last", [
    httpx.Response(403, json={"error": {"code": "accessDenied"}}),
    httpx.Response(404, json={"error": {"code": "itemNotFound"}}),
    httpx.Response(200, json={"value": [{"id": "malformed"}]}),
    httpx.Response(200, json={"value": [{"id": "wrong", "name": "Plan v2.docx", "file": {},
                                         "parentReference": {"driveId": "elsewhere"}}]}),
])
async def test_inconclusive_parent_does_not_settle_file(source_factory, last):
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    handler, _ = _parent_listing(403, last)
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as caught:
            await source.resolve_file(LIBRARY_LINK)
    assert not _source_unavailable(caught.value, "CHAT_ATTACHMENT")


async def test_bad_download_request_tries_verified_graph_content(source_factory):
    make, *_ = source_factory
    calls = []

    def handler(request):
        calls.append(request.url.path)
        if request.url.host == "graph.microsoft.com":
            return httpx.Response(200, content=b"yes")
        return httpx.Response(400, json={"error": {"code": "invalidRequest"}})

    item = {"id": "i", "size": 3, "parentReference": {"driveId": "d"},
            "@microsoft.graph.downloadUrl": "https://tenant.sharepoint.com/bad"}
    async with make(handler) as source:
        async with source.open_file(item) as (chunks, *_):
            assert b"".join([v async for v in chunks]) == b"yes"
    assert calls == ["/bad", "/v1.0/drives/d/items/i/content"]


async def _read_share_bytes(source, item):
    async with source.open_file(item) as (stream, *_):
        return b"".join([v async for v in stream])


def _denied_content_case(last, *, changed=False, drive_status=403):
    item = {"id": "i", "size": 3, "parentReference": {"driveId": "d"}, "eTag": "v1",
            "webUrl": "https://tenant.sharepoint.com/sites/team/docs/report.pdf"}
    requests = []

    def handler(request):
        url = request.url
        requests.append(url.path)
        if url.path == "/v1.0/drives/d/items/i/content":
            code = "itemNotFound" if drive_status == 404 else "accessDenied"
            return httpx.Response(drive_status, json={"error": {"code": code}})
        if url.path.endswith("/driveItem"):
            return httpx.Response(200, json={**item, "eTag": "v2" if changed else "v1"})
        if url.path.endswith("/driveItem/content"):
            return last
        if url.host == "tenant.sharepoint.com" and url.path == "/download":
            assert "authorization" not in request.headers
            return httpx.Response(200, content=b"pdf")
        return httpx.Response(418)
    return item, handler, requests


@pytest.mark.parametrize("drive_status", [403, 404])
async def test_content_denied_retries_share_for_matching_file_version(source_factory, drive_status):
    make, *_ = source_factory
    redirect = httpx.Response(302, headers={"Location": "https://tenant.sharepoint.com/download"})
    item, handler, requests = _denied_content_case(redirect, drive_status=drive_status)
    async with make(handler) as source:
        async with source.open_file(item) as (chunks, *_):
            assert b"".join([v async for v in chunks]) == b"pdf"
    assert len([path for path in requests if path.endswith("/driveItem")]) == 2


@pytest.mark.parametrize("status,code,settled", [(403, "accessDenied", True), (400, "invalidRequest", False),
                                                   (403, "insufficient_claims", False), (404, "itemNotFound", False)])
async def test_content_denied_requires_two_direct_graph_denials(source_factory, status, code, settled):
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    item, handler, requests = _denied_content_case(httpx.Response(status, json={"error": {"code": code}}))
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as caught:
            await _read_share_bytes(source, item)
    assert requests[-1].endswith("/driveItem/content")
    assert _source_unavailable(caught.value, "CHAT_ATTACHMENT") is settled


async def test_content_denied_never_reads_a_different_version(source_factory):
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    item, handler, requests = _denied_content_case(httpx.Response(200, content=b"bad"), changed=True)
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as caught:
            await _read_share_bytes(source, item)
    assert requests[-1].endswith("/driveItem")
    assert not _source_unavailable(caught.value, "CHAT_ATTACHMENT")


@pytest.mark.parametrize("continued", [True, False])
async def test_rejected_reference_page_limit_is_never_proof_of_absence(source_factory, continued):
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    first, _ = _parent_listing(403, None)
    pages = []

    def handler(request):
        if not request.url.path.endswith("/children"):
            return first(request)
        pages.append(request.url)
        data = {"value": [{"name": "other", "id": str(len(pages))}]}
        if continued or len(pages) < 5:
            data["@odata.nextLink"] = f"https://graph.microsoft.com{request.url.path}?cursor={len(pages)}"
        return httpx.Response(200, json=data)

    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as caught:
            await source.resolve_file(LIBRARY_LINK)
    assert len(pages) == 5
    assert _source_unavailable(caught.value, "CHAT_ATTACHMENT") is not continued


@pytest.mark.parametrize("case", ["external", "wait", "redirect", "later_removed"])
async def test_content_denied_cannot_hide_an_unproven_result(source_factory, case):
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    denied = httpx.Response(403, json={"error": {"code": "accessDenied"}}, headers={"Retry-After": "30"})
    redirect = httpx.Response(302, headers={"Location": "https://tenant.sharepoint.com/denied"})
    last = {"wait": denied, "redirect": redirect}.get(case, httpx.Response(200, content=b"pdf"))
    item, first, requests = _denied_content_case(last)
    if case == "external":
        item["webUrl"] = "https://unrelated.example/report.pdf"

    def handler(request):
        if request.url.path == "/denied":
            return httpx.Response(403, json={"error": {"code": "accessDenied"}})
        if request.url.path.endswith("/driveItem") and request.url.path in requests:
            return httpx.Response(404, json={"error": {"code": "itemNotFound"}})
        return first(request)

    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as caught:
            await _read_share_bytes(source, item)
    assert not _source_unavailable(caught.value, "CHAT_ATTACHMENT")


@pytest.mark.parametrize("ref,expected", [
    ("drives/drive/items/item", "drives/drive/items/item"),
    ("drives/drive/items/item/content?download=1#page=4", "drives/drive/items/item"),
    ("users/a%40example.org/drive/items/item/content", "users/a@example.org/drive/items/item"),
    ("sites/site,web/drive/items/item", "sites/site,web/drive/items/item"),
    ("groups/group/drive/items/item", "groups/group/drive/items/item"),
    ("drives/drive/root:/a%20b/Plan%23x%25.docx:/content", "drives/drive/root:/a b/Plan#x%.docx"),
    ("users/user/drive/root:/a%20b/Plan.pdf", "users/user/drive/root:/a b/Plan.pdf"),
    ("shares/u%21YWJj", "shares/u!YWJj/driveItem"),
    ("shares/u!YWJj/driveItem", "shares/u!YWJj/driveItem"),
    ("shares/s!a_Z-9/driveItem/content", "shares/s!a_Z-9/driveItem"),
])
async def test_graph_file_reference_is_metadata_not_a_nested_sharing_url(source_factory, ref, expected):
    make, requests, *_ = source_factory
    item = dict(FILE, name=expected.rsplit("/", 1)[-1], file={})
    async with make(lambda req: httpx.Response(200, json=item)) as source:
        assert await source.resolve_file("https://GRAPH.microsoft.com:443/v1.0/" + ref) == item
    calls = [r for r in requests if r.url.host != "login.microsoftonline.com"]
    assert [(r.url.host, r.url.path, r.url.query) for r in calls] == [
        ("graph.microsoft.com", "/v1.0/" + expected, b"")]


@pytest.mark.parametrize("ref", [
    "https://graph.microsoft.com.other.example/v1.0/drives/drive/items/item",
    "https://graph.microsoft.com:81/v1.0/drives/drive/items/item",
    "https://graph.microsoft.com/v1.0/drives/%2e%2e/items/item",
    "https://graph.microsoft.com/v1.0/drives/drive/items/i%2Fcontent",
    "https://graph.microsoft.com/v1.0/drives/drive/root:/x/%2E%2E/file",
    "https://graph.microsoft.com/v1.0/users/a/messages",
    "https://graph.microsoft.com/v1.0/shares/u!YWJj/driveItem/permissions",
])
async def test_non_file_routes_cannot_select_an_authenticated_graph_operation(source_factory, ref):
    make, requests, *_ = source_factory
    async with make(lambda req: httpx.Response(403, json={"error": {"code": "accessDenied"}})) as source:
        with pytest.raises(ChatGraphError):
            await source.resolve_file(ref)
    for req in requests:
        if req.url.host != "login.microsoftonline.com":
            assert req.url.host == "graph.microsoft.com" and req.url.path.startswith("/v1.0/shares/u!")
            assert req.url.path.endswith("/driveItem") and req.url.path.count("/") == 4


async def test_graph_file_reference_rejects_mismatched_identity(source_factory):
    make, *_ = source_factory
    async with make(lambda req: httpx.Response(200, json=FILE)) as source:
        with pytest.raises(ChatGraphError, match="identity"):
            await source.resolve_file("https://graph.microsoft.com/v1.0/drives/drive/items/other/content")


async def test_share_content_recovers_web_url_anchor_without_relaxing_download_checks(source_factory):
    import base64
    make, *_ = source_factory
    redirect = httpx.Response(302, headers={"Location": "https://tenant.sharepoint.com/download"})
    item, handler, calls = _denied_content_case(redirect)
    link = item["webUrl"] + "?web=1&x=%2B"
    item["webUrl"] = link + "#page=4"
    async with make(handler) as source:
        assert await _read_share_bytes(source, item) == b"pdf"
    token = base64.urlsafe_b64encode(link.encode()).decode().rstrip("=")
    assert calls.count(f"/v1.0/shares/u!{token}/driveItem") == 2


async def test_graph_encoded_share_denial_can_still_use_library_path(source_factory):
    import base64
    make, *_ = source_factory
    handler, requests = _dead_link_handler()
    encoded = base64.urlsafe_b64encode(DEAD_LINK.encode()).decode().rstrip("=")
    async with make(handler) as source:
        assert (await source.resolve_file(f"https://graph.microsoft.com/v1.0/shares/u!{encoded}/driveItem"))["id"] == "item"
    assert requests[0] == f"/v1.0/shares/u!{encoded}/driveItem"
    assert requests[-1].endswith("/Budget 2026#v2.xlsx")


@pytest.mark.parametrize("ref", ["https://tenant.sharepoint.com/file#page=2",
                                 "https://graph.microsoft.com/v1.0/shares/s!abc/driveItem"])
async def test_refused_drive_redirect_tries_version_pinned_share_without_contacting_bad_host(source_factory, ref):
    make, requests, *_ = source_factory
    redirect = httpx.Response(302, headers={"Location": "https://tenant.sharepoint.com/download"})
    item, handler, calls = _denied_content_case(redirect)
    item.update(webUrl=ref, **{"@microsoft.graph.downloadUrl": "https://files.example.com/bad"})

    def serve(request):
        if request.url.path == "/v1.0/drives/d/items/i/content":
            return httpx.Response(302, headers={"Location": "https://files.example.com/still-bad"})
        return handler(request)

    async with make(serve) as source:
        assert await _read_share_bytes(source, item) == b"pdf"
    assert sum(path.endswith("/driveItem") for path in calls) == 2
    assert all(req.url.host != "files.example.com" for req in requests)


@pytest.mark.parametrize("status", [400, 404])
@pytest.mark.parametrize("viewer", [
    "/sites/Team/TMV%20Docs/Forms/AllItems.aspx",
    "/sites/Team/_layouts/15/onedrive.aspx",
    "/sites/Team/_layouts/15/download.aspx",
    "/_layouts/15/onedrive.aspx",
    "/my",
])
async def test_viewer_uses_file_selector_instead_of_looking_up_the_page(source_factory, status, viewer):
    from urllib.parse import quote
    make, *_ = source_factory
    base, _ = _library_handler()
    filename = "A+B #2026 %23 日本語.txt"
    selector = quote("/sites/Team/TMV Docs/Plans/" + filename, safe="")
    key = "SourceUrl" if viewer.endswith("download.aspx") else "id"
    link = "https://tenant.sharepoint.com" + viewer + "?" + key + "=" + selector + "&viewid=ignored"
    wanted = {"id": "i", "name": filename, "file": {}, "parentReference": {"driveId": "tmv"}}

    def serve(request):
        assert request.url.host == "graph.microsoft.com"
        if request.url.path.startswith("/v1.0/shares/"):
            return httpx.Response(status, json={"error": {"code": "invalidRequest" if status == 400 else "itemNotFound"}})
        assert ".aspx" not in request.url.path
        if request.url.path.startswith("/v1.0/drives/"):
            assert request.url.raw_path == ("/v1.0/drives/tmv/root:/Plans/" + quote(filename, safe="")).encode()
            return httpx.Response(200, json=wanted)
        return base(request)

    async with make(serve) as source:
        assert await source.resolve_file(link) == wanted


@pytest.mark.parametrize("selector", [
    "id=https://elsewhere.example/file.txt", "id=//elsewhere.example/file.txt",
    "id=/sites/Other/TMV%20Docs/file.txt", "id=/sites/Team/Other/file.txt",
    "id=/sites/Team/TMV%20Docs/../f", "id=/sites/Team/TMV%20Docs/%00f",
    "id=/sites/Team/TMV%20Docs/f&id=/sites/Team/TMV%20Docs/g", "RootFolder=/sites/Team/TMV%20Docs",
])
async def test_ambiguous_viewer_never_fetches_a_page_or_out_of_scope_path(source_factory, selector):
    make, requests, *_ = source_factory
    url = "https://tenant.sharepoint.com/sites/Team/TMV%20Docs/Forms/AllItems.aspx?" + selector
    async with make(lambda req: httpx.Response(400, json={"error": {"code": "invalidRequest"}})) as source:
        with pytest.raises(ChatGraphError):
            await source.resolve_file(url)
    assert [r.url.host for r in requests if r.method == "GET"] == ["graph.microsoft.com"]
    assert all(r.url.path.startswith("/v1.0/shares/") for r in requests if r.method == "GET")


_DOC_GUID = "f0b1017d-0a72-4b35-9b61-f2fd53615edd"


@pytest.mark.parametrize("status", [400, 404])
@pytest.mark.parametrize("wrong", [False, True])
@pytest.mark.parametrize("other", [403, 404])
@pytest.mark.parametrize("page", ["Doc.aspx?sourcedoc", "download.aspx?UniqueId"])
async def test_office_viewer_recovers_by_verified_document_guid_across_site_libraries(source_factory, status, wrong, other, page):
    make, *_ = source_factory
    handler, _ = _library_handler()
    url = ("https://tenant.sharepoint.com/:w:/r/sites/Team/_layouts/15/" + page + "=%7B"
           + _DOC_GUID.upper() + "%7D&file=stale-name.docx")
    target = {"id": "canonical", "name": "renamed.docx", "file": {}, "parentReference": {"driveId": "tmv"},
              "listItem": {"sharepointIds": {"listItemUniqueId": "wrong" if wrong else _DOC_GUID}}}

    def serve(request):
        path = request.url.path
        if path.startswith("/v1.0/shares/"):
            return httpx.Response(status, json={"error": {"code": "invalidRequest" if status == 400 else "itemNotFound"}})
        if path.startswith("/v1.0/drives/"):
            assert request.url.params["$expand"] == "listItem($select=sharepointIds)"
            assert path.endswith("/items/" + _DOC_GUID)
            if path.startswith("/v1.0/drives/shared/"):
                code = "accessDenied" if other == 403 else "itemNotFound"
                return httpx.Response(other, json={"error": {"code": code}})
            return httpx.Response(200, json=target)
        return handler(request)

    async with make(serve) as source:
        if wrong:
            with pytest.raises(ChatGraphError, match="identity"):
                await source.resolve_file(url)
        else:
            assert await source.resolve_file(url) == target


@pytest.mark.parametrize("status", [400, 404])
async def test_library_path_404_still_checks_a_paginated_parent(source_factory, status):
    make, *_ = source_factory
    file = {"id": "present", "name": "Plan v2.docx", "file": {}, "parentReference": {"driveId": "tmv"}}
    handler, hits = _parent_listing(400, httpx.Response(200, json={"value": [file]}))

    def serve(request):
        path = request.url.path
        if path.endswith("/Plan v2.docx") or (status == 404 and "/shares/" in path):
            return httpx.Response(404, json={"error": {"code": "itemNotFound"}})
        return handler(request)

    async with make(serve) as source:
        assert await source.resolve_file(LIBRARY_LINK) == file
    assert len([p for p in hits if p.endswith("/children")]) == 2


@pytest.mark.parametrize("wrong", [
    {"name": "another.docx"}, {"parentReference": {"driveId": "shared"}}, {"folder": {}}, {"remoteItem": {}},
])
async def test_library_path_must_return_the_expected_file(source_factory, wrong):
    make, *_ = source_factory
    handler, _ = _library_handler()

    def serve(request):
        response = handler(request)
        if request.url.path.endswith("/Plan v2.docx"):
            return httpx.Response(200, json={**response.json(), **wrong})
        return response

    async with make(serve) as source:
        with pytest.raises(ChatGraphError, match="identity"):
            await source.resolve_file(LIBRARY_LINK)


async def test_short_link_denial_is_not_a_foreign_sharepoint_site(source_factory):
    make, requests, *_ = source_factory
    async with make(lambda req: httpx.Response(400, json={"error": {"code": "invalidRequest"}})) as source:
        with pytest.raises(ChatGraphError) as caught:
            await source.resolve_file("https://1drv.ms/u/s!example")
    assert caught.value.code == "invalidRequest"
    assert all(r.url.path.startswith("/v1.0/shares/") for r in requests if r.method == "GET")


async def test_cached_site_404_keeps_graph_code_and_request_id(source_factory):
    make, *_ = source_factory
    handler, _ = _library_handler()
    probes = []

    def serve(request):
        if request.url.path.endswith(":/sites/Team"):
            probes.append(1)
            return httpx.Response(404, headers={"request-id": "safe-123"}, json={"error": {"code": "itemNotFound"}})
        return handler(request)

    async with make(serve) as source:
        for _ in range(2):
            with pytest.raises(ChatGraphError) as error:
                await source.resolve_file(LIBRARY_LINK)
            assert error.value.status_code == 404
            assert error.value.code == "itemNotFound" and error.value.request_id == "safe-123"
    assert len(probes) == 1


@pytest.mark.parametrize("stage", ["library_list", "viewer_selector"])
async def test_inconclusive_404_still_tries_saved_id_and_does_not_settle(source_factory, monkeypatch, stage):
    from shared import chat_capture
    make, *_ = source_factory
    handler, _ = _library_handler()
    link = LIBRARY_LINK if stage == "library_list" else LIBRARY_LINK + "/Forms/AllItems.aspx?id=bad"

    def serve(request):
        if "/shares/" in request.url.path or request.url.path.endswith("/drives"):
            return httpx.Response(404, headers={"request-id": "safe-abc"}, json={"error": {"code": "itemNotFound"}})
        if request.url.path.endswith("/drives/tmv/items/known"):
            return httpx.Response(200, json={"id": "known", "parentReference": {"driveId": "tmv"}})
        return handler(request)

    async def known(*args):
        return "tmv", "known"

    async with make(serve) as source:
        with pytest.raises(ChatGraphError) as caught:
            await source.resolve_file(link)
        assert not chat_capture._source_unavailable(caught.value, "CHAT_ATTACHMENT")
        assert caught.value.target_diagnostics == {"lookup_stage": stage, "lookup_status": 404}
        assert caught.value.request_id == "safe-abc" and caught.value.code == "itemNotFound"
        monkeypatch.setattr(chat_capture, "_known_file", known)
        item = await chat_capture._resolve_attachment(None, None, source, "attachment", "message", {"contentUrl": link})
        assert item["id"] == "known"


@pytest.mark.parametrize("status", [400, 403, 404, 423])
async def test_trace_retains_original_and_actual_recovery_paths_without_share_credentials(
        status, source_factory, caplog):
    from shared import chat_trace
    make, *_ = source_factory
    base, _ = _library_handler()
    selector = "%2Fsites%2FTeam%2FTMV%20Docs%2FPlans%2FPlan%20v2.docx"
    link = "https://tenant.sharepoint.com/sites/Team/TMV%20Docs/Forms/AllItems.aspx?id=" + selector
    original = link + "&sig=HIDDEN&authkey=HIDDEN#HIDDEN"

    def handler(request):
        if request.url.path.startswith("/v1.0/shares/"):
            return httpx.Response(status, headers={"request-id": "12345678-1234-1234-1234-123456789001"},
                                  json={"error": {"code": "invalidRequest", "message": "HIDDEN"}})
        return base(request)

    async with make(handler) as source:
        with chat_trace.reference("12345678-1234-1234-1234-123456789000", "chat", "parent", "att", original):
            assert (await source.resolve_file(original))["id"] == "item"
    events = _trace_rows(caplog)
    assert events[0]["source_url"] == link
    assert events[0]["path"] == "/v1.0/shares/[redacted]/driveItem"
    assert events[0]["status"] == status and events[0]["share_input"] == link
    assert events[0]["request_id"].endswith("9001")
    assert events[-2]["path"] == "/v1.0/drives/tmv/root:/Plans/Plan%20v2.docx"
    assert events[-1]["stage"] == "resolved"
    assert len({r["trace_id"] for r in events}) == 1
    assert all(r["attachment_id"] == "att" for r in events)


def _trace_rows(caplog):
    import json
    rows = [r.getMessage() for r in caplog.records if r.getMessage().startswith("chat_reference_trace ")]
    assert rows and not any("HIDDEN" in r or "/u!" in r for r in rows)
    return [json.loads(r.split(" ", 1)[1]) for r in rows]

@pytest.mark.parametrize("query", [
    "SourceUrl=https://other.sharepoint.com/sites/Team/Docs/f.txt",
    "SourceUrl=https://tenant.sharepoint.com/sites/Other/Docs/f.txt",
    "SourceUrl=https://tenant.sharepoint.com/sites/Team/Docs/a%252Fb.txt",
    "SourceUrl=https://tenant.sharepoint.com/sites/Team/Docs/%252e%252e/f.txt",
    "SourceUrl=https://name@tenant.sharepoint.com/sites/Team/Docs/f.txt",
    "SourceUrl=https://tenant.sharepoint.com:99/sites/Team/Docs/f.txt",
    "SourceUrl=https://tenant.sharepoint.com/sites/Team/Docs/a%3Fsig%3Dsecret",
    "SourceUrl=/sites/Team/Docs/f.txt&UniqueID=" + _DOC_GUID,
    "SourceUrl=/sites/Team/Docs/f.txt&sourceurl=/sites/Team/Docs/g.txt",
    "UniqueId=/sites/Team/Docs/f.txt", "UniqueId=invalid", "token=ignored",
])
def test_download_page_requires_one_unambiguous_same_site_file(query):
    from shared.graph_file_reference import library_target
    from urllib.parse import urlsplit

    with pytest.raises(ValueError):
        library_target(urlsplit("https://tenant.sharepoint.com/sites/Team/_layouts/15/download.aspx?" + query))


def test_download_page_absolute_url_preserves_literal_escapes():
    from shared.graph_file_reference import library_target
    from urllib.parse import quote, urlsplit

    prefix = "https://tenant.sharepoint.com/sites/Team/"
    nested = prefix + "Docs/A%23%20%2B%2523.docx"
    link = prefix + "_layouts/15/download.aspx?SourceUrl=" + quote(nested, safe="")
    assert library_target(urlsplit(link)) == (["sites", "Team", "Docs", "A# +%23.docx"], None)

@pytest.mark.parametrize("link", [
    "https://1drv.ms/u/s!HIDDEN?e=HIDDEN",
    "https://tenant.sharepoint.com/:w:/s/Team/HIDDEN?e=HIDDEN",
    "https://tenant.sharepoint.com/:x:/g/personal/user/HIDDEN?e=HIDDEN",
    "https://tenant.sharepoint.com/sites/T/_layouts/15/guestaccess.aspx?docid=HIDDEN&authkey=HIDDEN",
])
@pytest.mark.parametrize("status", [200, 400, 404])
async def test_share_only_references_round_trip_once_through_graph(source_factory, link, status, caplog):
    from shared import chat_trace
    from shared.graph_file_reference import embedded_share_url
    make, requests, *_ = source_factory

    def serve(request):
        assert request.url.host == "graph.microsoft.com"
        if request.url.path.startswith("/v1.0/sites/"):
            return httpx.Response(200, json={"id": "site"})
        path = request.url.path.removeprefix("/v1.0")
        assert embedded_share_url(path) == link
        if status == 200:
            return httpx.Response(200, json={"id": "item", "parentReference": {"driveId": "drive"}})
        return httpx.Response(status, json={"error": {"code": "itemNotFound" if status == 404 else "invalidRequest"}})

    async with make(serve) as source:
        if status == 200:
            assert (await source.resolve_file(link))["id"] == "item"
        else:
            with pytest.raises(ChatGraphError), chat_trace.reference(
                    "12345678-1234-1234-1234-123456789000", "chat", "parent", "att", link):
                await source.resolve_file(link)
            events = _trace_rows(caplog)
            assert events[0]["status"] == status
            assert events[0]["source_sha256"] == events[0]["share_input_sha256"]
            assert events[-1]["stage"] == "failed"
    assert sum("/shares/" in r.url.path for r in requests) == 1


@pytest.mark.parametrize("link,site", [
    ("https://tenant.sharepoint.com/:w:/s/Team/OPAQUE?e=HIDDEN", "sites/Team"),
    ("https://tenant.sharepoint.com/:x:/g/personal/owner/OPAQUE", "personal/owner"),
    ("https://tenant.sharepoint.com/:x:/p/owner/OPAQUE", "personal/owner"),
    ("https://tenant.sharepoint.com/:w:/g/sites/Team/OPAQUE", "sites/Team"),
    ("https://tenant.sharepoint.com/personal/owner/_layouts/15/guestaccess.aspx?share=OPAQUE", "personal/owner"),
])
@pytest.mark.parametrize("status", [400, 403, 404])
@pytest.mark.parametrize("encoded", [False, True])
async def test_first_share_recovery_uses_provider_file_id(
        source_factory, monkeypatch, link, site, status, encoded, caplog):
    from shared import chat_capture, chat_trace
    from unittest.mock import AsyncMock
    from shared.graph_file_reference import share_path
    message_url = "https://graph.microsoft.com/v1.0" + share_path(link) if encoded else link
    make, requests, *_ = source_factory
    origin = "https://tenant.sharepoint.com/"
    ids = {"siteId": "s", "webId": "w", "tenantId": "tenant", "siteUrl": origin + site}
    name = "readme.docx"
    link_reads = []

    def serve(request):
        path = request.url.path
        if path.startswith("/v1.0/shares/"):
            code = {400: "invalidRequest", 403: "accessDenied", 404: "itemNotFound"}[status]
            return httpx.Response(status, json={"error": {"code": code}})
        if path == "/v1.0/sites/tenant.sharepoint.com":
            return httpx.Response(200, json={"id": "root"})
        if path == "/v1.0/sites/tenant.sharepoint.com:/" + site:
            return httpx.Response(200, json={"id": "site", "webUrl": origin + site, "sharepointIds": ids})
        if path == "/v1.0/sites/site/drives":
            return httpx.Response(200, json={"value": [{"id": "drive", "webUrl": origin + site + "/Docs"}]})
        if request.url.host == "tenant.sharepoint.com":
            assert path == "/" + site + "/_api/web/GetSharingLinkData(@url)"
            assert request.headers["Authorization"] == "Bearer sp-token"
            assert request.url.params["@url"] == "'" + link + "'"
            link_reads.append(1)
            return httpx.Response(200, json={"IsSharingLink": True, "ObjectType": 1, "ObjectUniqueId": _DOC_GUID})
        assert path == "/v1.0/drives/drive/items/" + _DOC_GUID
        assert request.headers["Authorization"] == "Bearer opaque-access-token"
        return httpx.Response(200, json={
            "id": "real", "name": name, "file": {}, "eTag": "v1", "parentReference": {"driveId": "drive"},
            "listItem": {"sharepointIds": dict(ids, listId="l", listItemUniqueId=_DOC_GUID)}})

    monkeypatch.setattr(chat_capture, "_known_file", AsyncMock(return_value=None))
    monkeypatch.setenv("SHAREPOINT_CLIENT_ID", "app")
    async with make(serve) as source:
        monkeypatch.setattr(source._client, "_load_sharepoint_cert", lambda: (b"key", b"thumb"))
        monkeypatch.setattr(source._client, "_get_sharepoint_token", AsyncMock(return_value="sp-token"))
        with chat_trace.reference("test", "chat", "parent", "new-attachment", message_url):
            item = await chat_capture._resolve_attachment(None, None, source, "new-attachment", "parent",
                                                          {"contentUrl": message_url, "name": name})
        assert item["id"] == "real"
        assert link_reads == [1]
        assert "OPAQUE" not in caplog.text and "HIDDEN" not in caplog.text
        assert any(e["stage"] == "sharing_link" and e["status"] == 200 for e in _trace_rows(caplog))
        assert sum("/shares/" in r.url.path for r in requests) == 1


@pytest.mark.parametrize("condition", [
    "wrong_app", "no_cert", "foreign", "wrong_origin", "not_share", "not_file", "invalid_guid",
    "name", "tenant", "site", "web", "link_refused", "throttle", "denied", "lock",
    "retry_after", "unrelated", "duplicate", "unknown_host", "traversal", "file_refused", "policy",
])
async def test_first_share_ambiguity_never_publishes_a_file(
        source_factory, monkeypatch, condition, caplog):
    from shared import chat_trace
    from shared.chat_capture_graph import ChatFileLookupIncomplete
    from unittest.mock import AsyncMock

    make, requests, *_ = source_factory
    root = "https://tenant.sharepoint.com/sites/T"
    link = {
        "duplicate": root + "/_layouts/15/guestaccess.aspx?share=OPAQUE&Share=other",
        "unknown_host": "https://one.tenant.sharepoint.com/:w:/s/T/OPAQUE",
        "traversal": "https://tenant.sharepoint.com/:x:/s/../OPAQUE",
    }.get(condition, "https://tenant.sharepoint.com/:x:/s/T/OPAQUE")
    ids = {"tenantId": "tenant", "siteId": "s", "webId": "w"}
    original = ChatGraphError("initial", status_code={"denied": 403, "lock": 423}.get(condition, 404))
    original.code = {"unrelated": "other", "denied": "accessDenied"}.get(condition, "itemNotFound")
    if condition == "policy":
        original.status_code, original.code, original.inner_code = 403, "accessDenied", "blockedByPolicy"
        original.share_lookup = True
    if condition == "retry_after":
        original.retry_after = 60

    def serve(request):
        if request.url.path == "/v1.0/sites/tenant.sharepoint.com:/sites/T":
            site = root + "/other" if condition == "wrong_origin" else root
            return httpx.Response(200, json={"id": "site", "webUrl": site, "sharepointIds":
                dict(ids, tenantId="foreign") if condition == "foreign" else ids})
        if request.url.host == "tenant.sharepoint.com":
            if condition == "link_refused":
                return httpx.Response(403, json={"error": {"code": "accessDenied"}})
            if condition == "throttle":
                return httpx.Response(429, headers={"Retry-After": "180"})
            return httpx.Response(200, json={
                "IsSharingLink": condition != "not_share", "ObjectType": 2 if condition == "not_file" else 1,
                "ObjectUniqueId": "other" if condition == "invalid_guid" else _DOC_GUID})
        if request.url.path == "/v1.0/sites/site/drives":
            return httpx.Response(200, json={"value": [{"id": "drive", "webUrl": root + "/Docs"}]})
        assert request.url.path == "/v1.0/drives/drive/items/" + _DOC_GUID
        if condition == "file_refused":
            return httpx.Response(403, json={"error": {"code": "accessDenied"}})
        actual = dict(ids, listId="list", listItemUniqueId=_DOC_GUID)
        if condition in ("tenant", "site", "web"):
            actual[condition + "Id"] = "wrong"
        return httpx.Response(200, json={
            "id": "real", "name": "other" if condition == "name" else "file", "file": {}, "eTag": "v1",
            "parentReference": {"driveId": "drive"}, "listItem": {"sharepointIds": actual}})

    monkeypatch.setenv("SHAREPOINT_CLIENT_ID", "different" if condition == "wrong_app" else "app")
    async with make(serve) as source:
        monkeypatch.setattr(source._client, "_load_sharepoint_cert", lambda: None if condition == "no_cert" else (b"a", b"b"))
        sp = AsyncMock(return_value="sp-token")
        monkeypatch.setattr(source._client, "_get_sharepoint_token", sp)
        with pytest.raises(ChatGraphError) as err, chat_trace.reference("snap", "chat", "p", "a", link):
            await source.recover_first_share(link, "file", original)
    if condition == "file_refused":
        assert err.value.status_code == 403 and err.value.code == "accessDenied"
    elif condition in {"denied", "lock", "retry_after", "unrelated", "duplicate", "unknown_host", "traversal", "policy"}:
        assert err.value is original
    else:
        assert isinstance(err.value, ChatFileLookupIncomplete)
    if condition in {"foreign", "wrong_origin", "wrong_app", "no_cert"} or err.value is original:
        sp.assert_not_awaited()
    else:
        sp.assert_awaited_once()
    if condition == "throttle":
        assert err.value.retry_after >= 180
    assert "OPAQUE" not in caplog.text and "sp-token" not in caplog.text
    assert all(not r.url.path.endswith("/content") for r in requests)


async def test_app_roles_of_the_chat_token_are_logged_once_by_name(source_factory, caplog):
    """A refused chat or file is told apart from a permission the app lacks: the token's role names (never
    the token) are logged once per app and role set."""
    import base64, json as _json, logging
    make, _, _, tokens, _ = source_factory
    claims = base64.urlsafe_b64encode(_json.dumps({"roles": ["Files.Read.All", "Chat.Read.All"], "tid": "t"}).encode()).decode().rstrip("=")
    tokens["value"] = f"header.{claims}.signature"
    caplog.set_level(logging.INFO)
    async with make(lambda request: httpx.Response(200, json={"value": []})) as source:
        assert [chat async for chat in source.iter_chats()] == []
        assert [chat async for chat in source.iter_chats()] == []
    lines = [m for m in caplog.messages if m.startswith("chat_app_roles")]
    assert lines == ["chat_app_roles app=app roles=Chat.Read.All,Files.Read.All"]
    assert "signature" not in caplog.text and claims not in caplog.text


# TM 2026-12-21 (finding 5): ~30 chat file links answered /shares/{u!..}/driveItem 400 invalidRequest every
# cycle. The shares API resolves only OneDrive/SharePoint links, so a link on any other host is never sent
# to it: it is a link-only reference (link kept, reason recorded, resolved). SharePoint and OneDrive links
# are always attempted. Consumer OneDrive hosts stay attempted (a documented sharing-URL form).
_NOT_A_DRIVE = [
    "https://files.example.com/report.pdf",                                   # ordinary web page
    "http://files.example.com/report.pdf",                                    # non-https web page
    "https://intranet.contoso.com/sites/T/Shared%20Documents/a.docx",         # vanity host: SPO has none
    "https://files.sharepoint.invalid/report",
    "https://teams.microsoft.com/l/message/19:abc@thread.v2/1700000000000",   # Teams-internal
    "https://teams.microsoft.com/l/meetup-join/19%3ameeting_x%40thread.v2/0",
    "https://loop.cloud.microsoft/p/eyJ1IjoiaHR0cHM6Ly9leGFtcGxlIn0",
    "https://forms.office.com/r/AbCdEf1234",
    "https://whiteboard.office.com/me/whiteboards/p/abc",
    "https://web.microsoftstream.com/video/0000-1111",
    "https://www.office.com/launch/word",
    "https://tenant.sharepoint.de/sites/T/Shared%20Documents/a.docx",         # other clouds than our Graph's
    "https://tenant.sharepoint.cn/sites/T/Shared%20Documents/a.docx",
    "https://tenant.sharepoint-mil.us/sites/T/Shared%20Documents/a.docx",
    "mailto:someone@contoso.com",
    "file://server/share/a.docx",
    "tel:+15550100",
]


@pytest.mark.parametrize("link", _NOT_A_DRIVE)
async def test_a_link_the_shares_api_cannot_accept_is_link_only_without_a_request(source_factory, link):
    from shared.chat_capture import _source_unavailable, _file_exclusion
    from shared.chat_capture_graph import ChatGraphError, EXTERNAL_LINK
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json=FILE)) as source:
        with pytest.raises(ChatGraphError) as caught:
            await source.resolve_file(link)
    assert caught.value.code == EXTERNAL_LINK
    assert _source_unavailable(caught.value, "CHAT_ATTACHMENT")
    assert _file_exclusion(caught.value) == {"reason": "external_reference"}
    assert [r for r in requests if r.url.host != "login.microsoftonline.com"] == []


@pytest.mark.parametrize("link,share_input", [
    ("https://tenant.sharepoint.com/sites/T/Shared Documents/a.docx",) * 2,
    ("https://tenant-my.sharepoint.com/personal/u_t_com/Documents/Microsoft Teams Chat Files/a.xlsx",) * 2,
    ("https://tenant.sharepoint.com/:x:/g/personal/u_t_com/EToken?e=abc",) * 2,
    ("https://tenant.sharepoint.us/sites/T/a.docx",) * 2,
    ("https://1drv.ms/u/s!example",) * 2,
    ("https://onedrive.live.com/redir?resid=1231244193912!12&authKey=1201919!12921!1",) * 2,
    ("http://tenant.sharepoint.com/file",) * 2,
    ("https://tenant.sharepoint.com:81/file",) * 2,
    # Teams' documented file deep link carries the file's SharePoint URL in objectUrl.
    ("https://teams.microsoft.com/l/file/5E0154FC-F2B4-4DA5-8CDA-F096E72C0A80?tenantId=t&fileType=docx"
     "&objectUrl=https%3A%2F%2Ftenant.sharepoint.com%2Fsites%2FT%2FShared%20Documents%2Fa.docx&serviceName=teams",
     "https://tenant.sharepoint.com/sites/T/Shared Documents/a.docx"),
])
async def test_a_drive_link_is_asked_of_the_shares_api_first(source_factory, link, share_input):
    from shared.graph_file_reference import embedded_share_url
    make, requests, *_ = source_factory
    async with make(lambda request: httpx.Response(200, json=FILE)) as source:
        assert await source.resolve_file(link) == FILE
    calls = [r for r in requests if r.url.host != "login.microsoftonline.com"]
    assert len(calls) == 1 and embedded_share_url(calls[0].url.path.removeprefix("/v1.0")) == share_input


_GUID = "f0b1017d-0a72-4b35-9b61-f2fd53615edd"


@pytest.mark.parametrize("path,expected", [
    # Documented SharePoint forms the path lookup must place (library path, or site + document GUID).
    ("/sites/T/Shared%20Documents/General/a.docx", (["sites", "T", "Shared Documents", "General", "a.docx"], None)),
    ("/teams/T/Shared%20Documents/a.docx", (["teams", "T", "Shared Documents", "a.docx"], None)),
    ("/personal/u_t_com/Documents/Microsoft Teams Chat Files/a.xlsx",
     (["personal", "u_t_com", "Documents", "Microsoft Teams Chat Files", "a.xlsx"], None)),
    ("/:x:/r/sites/T/Shared%20Documents/a.xlsx?d=w123&csf=1&web=1&e=abc", (["sites", "T", "Shared Documents", "a.xlsx"], None)),
    ("/sites/T/Freigegebene%20Dokumente/a.docx?web=1", (["sites", "T", "Freigegebene Dokumente", "a.docx"], None)),
    ("/sites/T/Shared%20Documents/a+b%23c%25d.docx", (["sites", "T", "Shared Documents", "a+b#c%d.docx"], None)),
    ("/:w:/r/sites/T/_layouts/15/Doc.aspx?sourcedoc=%7B" + _GUID.upper() + "%7D&file=a.docx", (["sites", "T"], _GUID)),
    ("/:f:/g/personal/u_t_com/EToken", ([], None)),                                  # opaque sharing token
    # Office/Stream viewer pages under _layouts/15 name the file by a selector, never by their own path.
    ("/:w:/r/sites/T/_layouts/15/Doc2.aspx?action=edit&sourcedoc=%7B" + _GUID + "%7D&file=a.docx",
     (["sites", "T"], _GUID)),
    ("/sites/T/_layouts/15/WopiFrame.aspx?sourcedoc=/sites/T/Shared%20Documents/a.docx&action=default",
     (["sites", "T", "Shared Documents", "a.docx"], None)),
    ("/sites/T/_layouts/15/WopiFrame2.aspx?sourcedoc=%7B" + _GUID + "%7D", (["sites", "T"], _GUID)),
    ("/sites/T/_layouts/15/stream.aspx?id=%2Fsites%2FT%2FShared%20Documents%2FRecordings%2Fm.mp4&ga=1",
     (["sites", "T", "Shared Documents", "Recordings", "m.mp4"], None)),
    ("/personal/u_t_com/_layouts/15/stream.aspx?id=%2Fpersonal%2Fu_t_com%2FDocuments%2FRecordings%2Fm.mp4",
     (["personal", "u_t_com", "Documents", "Recordings", "m.mp4"], None)),
    ("/sites/T/_layouts/15/xlviewer.aspx?id=/sites/T/Shared%20Documents/b.xlsx",
     (["sites", "T", "Shared Documents", "b.xlsx"], None)),
])
def test_documented_sharepoint_link_forms_place_the_file(path, expected):
    from urllib.parse import urlsplit
    from shared.graph_file_reference import library_target
    assert library_target(urlsplit("https://tenant.sharepoint.com" + path)) == expected


async def test_stream_viewer_link_answering_400_is_found_by_its_selector(source_factory):
    """A viewer page is not the file: the share answers 400 and the page path matches no library."""
    make, *_ = source_factory
    base, requested = _library_handler()
    link = "https://tenant.sharepoint.com/sites/Team/_layouts/15/stream.aspx?id=%2Fsites%2FTeam%2FTMV%20Docs%2FPlans%2FPlan%20v2.docx&ga=1"

    def serve(request):
        if request.url.path.startswith("/v1.0/shares/"):
            return httpx.Response(400, json={"error": {"code": "invalidRequest"}})
        return base(request)

    async with make(serve) as source:
        assert (await source.resolve_file(link))["id"] == "item"
    assert requested[-1] == "/v1.0/drives/tmv/root:/Plans/Plan v2.docx"


@pytest.mark.parametrize("link,stage,requests_after_share", [
    # A well-formed library link Microsoft answers 400 whose library no longer exists: unresolved, and the
    # attempt keeps which route ended it so the customer's result can be read without the worker logs.
    ("https://tenant.sharepoint.com/sites/Team/Old%20Library/a.docx", "library_match", 3),
    ("https://tenant.sharepoint.com/:x:/g/personal/u/EToken", "no_library_path", 1),
    ("https://1drv.ms/u/s!example", "storage_host", 0),
    ("https://tenant.sharepoint.com/sites/Team/_layouts/15/Doc.aspx?sourcedoc=not-a-guid", "viewer_selector", 0),
])
async def test_a_400_the_routes_cannot_settle_stays_unresolved_and_names_its_last_route(
        source_factory, link, stage, requests_after_share):
    from shared.chat_capture import _source_unavailable
    from shared.chat_capture_graph import ChatGraphError
    make, *_ = source_factory
    base, requested = _library_handler()

    def serve(request):
        if request.url.path.startswith("/v1.0/shares/"):
            return httpx.Response(400, json={"error": {"code": "invalidRequest", "innerError": {"code": "badArgument"}}})
        return base(request)

    async with make(serve) as source:
        with pytest.raises(ChatGraphError) as caught:
            await source.resolve_file(link)
    assert (caught.value.status_code, caught.value.code, caught.value.inner_code) == (400, "invalidRequest", "badArgument")
    assert caught.value.target_diagnostics == {"lookup_stage": stage, "lookup_status": 400}
    assert not _source_unavailable(caught.value, "CHAT_ATTACHMENT")
    graph = [p for p in requested if not p.startswith("/v1.0/shares/")]
    assert len(graph) == requests_after_share


# Dev tenant 2026-12-22 (B-2): the file "tmv-shape-hash a#b.docx" exists, Microsoft returned its contentUrl with the raw
# '#', the link was cut there, Graph was asked for ".../tmv-shape-hash%20a", answered 404, and the file was recorded
# "not found" with no bytes. A '#' can be part of a file or folder name or begin an anchor: both are asked.
_TEAM = "https://tenant.sharepoint.com/sites/Team/TMV%20Docs/Plans/"
_HASH_NAME = _TEAM + "plan%20a%23b.docx"


def _hash_handler(shares, paths=()):
    """Graph by asked link: ``shares`` {decoded link: status or driveItem}, ``paths`` {library path: the same};
    anything else is 404. Folder listings are readable and empty unless ``paths`` says otherwise."""
    import base64
    asked, paths = [], dict(paths)

    def answer(result):
        if isinstance(result, dict):
            return httpx.Response(200, json=result)
        return httpx.Response(result, json={"error": {"code": {400: "invalidRequest", 403: "accessDenied", 423: "resourceLocked"}
                                                          .get(result, "itemNotFound")}})

    def handler(request):
        path = request.url.path
        if path.startswith("/v1.0/shares/u!"):
            token = path.split("/")[3][2:]
            link = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
            asked.append(link)
            return answer(shares.get(link, 404))
        if path == "/v1.0/sites/tenant.sharepoint.com":
            return answer({"id": "root"})
        if path == "/v1.0/sites/tenant.sharepoint.com:/sites/Team":
            return answer({"id": "host,site,web"})
        if path == "/v1.0/sites/host,site,web/drives":
            return answer({"value": [{"id": "tmv", "webUrl": "https://tenant.sharepoint.com/sites/Team/TMV%20Docs"}]})
        assert not request.url.fragment
        route = path.removeprefix("/v1.0/drives/tmv/root:/")
        return answer(paths.get(route, {"value": []} if route.endswith("/children") else 404))
    return handler, asked


def _item(name, **kind):
    return {"id": "item", "name": name, "parentReference": {"driveId": "tmv"}, **(kind or {"file": {}})}


@pytest.mark.parametrize("link", [
    _TEAM + "plan%20a#b.docx",
    _TEAM + "plan a#b.docx",
    _TEAM + "plan%20a#b.docx#page=2",
    "https://teams.microsoft.com/l/file/X?tenantId=t&objectUrl=https%3A%2F%2Ftenant.sharepoint.com%2Fsites%2FTeam%2F"
    "TMV%2520Docs%2FPlans%2Fplan%2520a%23b.docx&fileType=docx",
    "https://teams.microsoft.com/l/file/X?tenantId=t&objectUrl=" + _TEAM.replace("%", "%25") + "plan%2520a#b.docx&fileType=docx",
])
async def test_a_raw_hash_in_a_file_name_reaches_graph_encoded(source_factory, link):
    make, *_ = source_factory
    handler, asked = _hash_handler({_HASH_NAME: _item("plan a#b.docx"), _HASH_NAME.replace("%20a", " a"): _item("plan a#b.docx")})
    async with make(handler) as source:
        assert (await source.resolve_file(link))["name"] == "plan a#b.docx"
    assert "%23b.docx" in asked[-1] and len(asked) <= 2


async def test_a_raw_hash_in_a_folder_name_is_found_by_path_when_the_share_is_dead(source_factory):
    make, *_ = source_factory
    handler, _ = _hash_handler({_TEAM + "Q%231/plan.docx": 403}, {"Plans/Q#1/plan.docx": _item("plan.docx")})
    async with make(handler) as source:
        assert (await source.resolve_file(_TEAM + "Q#1/plan.docx"))["id"] == "item"


async def test_a_raw_hash_in_a_viewer_selector_reaches_graph_encoded(source_factory):
    make, *_ = source_factory
    page = "https://tenant.sharepoint.com/sites/Team/_layouts/15/stream.aspx?id=/sites/Team/TMV%20Docs/Plans/call%20a"
    handler, _ = _hash_handler({}, {"Plans/call a#b.mp4": _item("call a#b.mp4")})
    async with make(handler) as source:
        assert (await source.resolve_file(page + "#b.mp4"))["name"] == "call a#b.mp4"


@pytest.mark.parametrize("anchor", ["#page=3", "#:~:text=x", "#section-2"])
@pytest.mark.parametrize("link", [LIBRARY_LINK, "https://tenant.sharepoint.com/:w:/s/Team/EaBcDe"])
async def test_a_document_anchor_still_asks_for_the_document_alone_and_once(source_factory, link, anchor):
    make, *_ = source_factory
    handler, asked = _hash_handler({link: _item("Plan v2.docx")})
    async with make(handler) as source:
        assert (await source.resolve_file(link + anchor))["id"] == "item"
    assert asked == [link]


@pytest.mark.parametrize("shares,paths,status,settled", [
    ({}, {}, 404, True),                                                    # neither reading exists
    ({}, {"Plans/Q#1:/children": 403}, 403, False),                          # the folder with '#' is not readable: unknown
    ({_TEAM + "Q%231/plan.docx": 400}, {"Plans/Q#1:/children": 403}, 403, False),
    ({_TEAM + "Q": _item("Q", folder={})}, {}, 404, True),                  # the cut link names a folder, never the file
    ({_TEAM + "Q%231/plan.docx": 423}, {"Plans/Q#1/plan.docx": 423}, 423, False),
])
async def test_a_raw_hash_link_is_not_found_only_when_both_readings_say_so(source_factory, shares, paths, status, settled):
    from shared.chat_capture import _source_unavailable
    make, *_ = source_factory
    handler, asked = _hash_handler(shares, paths)
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as caught:
            await source.resolve_file(_TEAM + "Q#1/plan.docx")
    assert caught.value.status_code == status
    assert _source_unavailable(caught.value, "CHAT_ATTACHMENT") is settled
    assert asked == [_TEAM + "Q%231/plan.docx"] + ([_TEAM + "Q"] if status != 423 else [])


async def test_a_400_on_either_reading_of_a_raw_hash_link_is_never_settled(source_factory):
    from shared.chat_capture import _source_unavailable
    make, *_ = source_factory
    gone = "https://tenant.sharepoint.com/sites/Team/Gone"
    handler, _ = _hash_handler({gone + "%20Library/a%23b.docx": 400})
    async with make(handler) as source:
        with pytest.raises(ChatGraphError) as caught:
            await source.resolve_file(gone + "%20Library/a#b.docx")
    assert caught.value.status_code == 400 and not _source_unavailable(caught.value, "CHAT_ATTACHMENT")


async def test_a_web_link_with_an_anchor_right_behind_its_host_stays_link_only(source_factory):
    from shared.chat_capture_graph import EXTERNAL_LINK
    make, *_ = source_factory
    async with make(lambda req: pytest.fail("a link outside Microsoft storage was asked")) as source:
        with pytest.raises(ChatGraphError) as caught:
            await source.resolve_file("https://www.example.com#section")
    assert caught.value.code == EXTERNAL_LINK


@pytest.mark.parametrize("url,readings", [
    ("https://t.sharepoint.com/d/a#b.docx", ["https://t.sharepoint.com/d/a%23b.docx", "https://t.sharepoint.com/d/a"]),
    ("https://t.sharepoint.com/d/a.docx#page=2", ["https://t.sharepoint.com/d/a.docx", "https://t.sharepoint.com/d/a.docx%23page=2"]),
    ("https://t.sharepoint.com/d/a#b.docx#page=2", ["https://t.sharepoint.com/d/a%23b.docx", "https://t.sharepoint.com/d/a",
                                                     "https://t.sharepoint.com/d/a%23b.docx%23page=2"]),
    ("https://t.sharepoint.com/d/###.docx", ["https://t.sharepoint.com/d/%23%23%23.docx", "https://t.sharepoint.com/d/",
                                              "https://t.sharepoint.com/d/%23%23"]),
    ("https://t.sharepoint.com/d/a#b.docx?web=1", ["https://t.sharepoint.com/d/a%23b.docx?web=1", "https://t.sharepoint.com/d/a"]),
    ("https://t.sharepoint.com/d/a.docx?web=1#page=2", ["https://t.sharepoint.com/d/a.docx?web=1",
                                                         "https://t.sharepoint.com/d/a.docx?web=1%23page=2"]),
    ("https://t.sharepoint.com/d/plan.docx#2.docx", ["https://t.sharepoint.com/d/plan.docx%232.docx", "https://t.sharepoint.com/d/plan.docx"]),
    ("https://t.sharepoint.com/_layouts/15/stream.aspx?id=/d/a.mp4#t=9", ["https://t.sharepoint.com/_layouts/15/stream.aspx?id=/d/a.mp4",
                                                                          "https://t.sharepoint.com/_layouts/15/stream.aspx?id=/d/a.mp4%23t=9"]),
    ("https://t.sharepoint.com#x/y.docx", ["https://t.sharepoint.com"]),
    ("https://t.sharepoint.com/d/a%23b.docx", ["https://t.sharepoint.com/d/a%23b.docx"]),
    (None, [None]),
])
def test_hash_readings_put_the_likely_file_first_and_are_at_most_three(url, readings):
    from shared.graph_file_reference import hash_readings
    assert hash_readings(url) == readings


@pytest.mark.parametrize("admission", ["false", "true"])
async def test_every_chat_request_is_counted_once_for_its_resource(source_factory, monkeypatch, admission):
    """Dev tenant 2026-12-22 (D-1): chat_turns[].requests was 0 on every turn (5,206 direct checks in one of them).
    Only our admission client fed the counter, and with PROVIDER_SCOPED_ADMISSION_ENABLED off (the default) the
    chat reader's requests go out without it."""
    from shared import provider_runtime, resource_progress
    from shared.graph_rate_limiter import graph_rate_limiter
    monkeypatch.setenv("PROVIDER_SCOPED_ADMISSION_ENABLED", admission)

    @asynccontextmanager
    async def admit(context, **kwargs):
        yield

    async def account(context):
        pass
    monkeypatch.setattr(graph_rate_limiter, "admit", admit)
    monkeypatch.setattr(provider_runtime, "account_provider_attempt", account)

    def handler(request):
        if request.url.path.endswith("/$value"):
            return httpx.Response(200, content=b"hosted")
        if request.url.path.endswith("/gone"):
            return httpx.Response(404, json={"error": {"code": "NotFound"}})
        return httpx.Response(200, json={"value": []})
    make, requests, *_ = source_factory
    handle = resource_progress.begin_turn(f"d1-{admission}", snapshot="s", type="USER_CHATS")
    try:
        async with make(handler) as source:
            assert [page async for page in source.iter_message_pages("chat")] == [[]]
            assert await source.latest_message_change("chat") is None
            assert await source.get_message("chat", "gone") is None
            async with source.open_hosted("chat", "message", "hosted") as (body, _, _):
                assert b"".join([chunk async for chunk in body]) == b"hosted"
        assert sum(r.url.host == "graph.microsoft.com" for r in requests) == 4
        assert resource_progress.current().requests == 4   # sign-in requests are not Graph requests
    finally:
        resource_progress.end_turn(handle)


async def test_a_broken_request_counter_never_fails_the_request(source_factory, monkeypatch):
    from shared import resource_progress

    class Broken:
        def __getattr__(self, name):
            raise RuntimeError("diagnostics")
    token = resource_progress._CURRENT.set(Broken())
    try:
        make, *_ = source_factory
        async with make(lambda request: httpx.Response(200, json={"value": []})) as source:
            assert await source.latest_message_change("chat") is None
    finally:
        resource_progress._CURRENT.reset(token)
