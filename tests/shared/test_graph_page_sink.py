"""A committed page is a backpressure boundary, never an aggregate."""
import asyncio
import httpx
import pytest

from test_graph_context_and_malformed_body import _bare, _Resp

_run = asyncio.run


@pytest.mark.parametrize('path', ['_get_legacy', '_get_hardened'])
def test_sink_is_awaited_before_next_request_and_does_not_collect(path, monkeypatch):
    first = 'https://graph.microsoft.com/beta/x'
    second = first + '?page=2'
    pages = [{'value': [{'id': 'a'}], '@odata.nextLink': second, '@odata.context': 'one'},
             {'value': [{'id': 'b'}], '@odata.context': 'two'}]
    g, client, _ = _bare([_Resp(p) for p in pages], monkeypatch)
    seen = []

    async def sink(page, url):
        assert len(client.calls) == len(seen) + 1
        seen.append((page, url))

    out = _run(getattr(g, path)(first, on_page=sink))
    assert seen == [(pages[0], first), (pages[1], second)]
    assert out['value'] == []
    assert out['@odata.count'] == 2


@pytest.mark.parametrize('path', ['_get_legacy', '_get_hardened'])
@pytest.mark.parametrize('error', [RuntimeError('db failed'), httpx.ReadError('sink failed')])
def test_sink_error_propagates_without_fetching_or_retrying(path, error, monkeypatch):
    g, client, _ = _bare([_Resp({'value': [], '@odata.nextLink': 'https://graph.microsoft.com/beta/y'})], monkeypatch)

    async def sink(page, url):
        raise error

    with pytest.raises(type(error), match=str(error)):
        _run(getattr(g, path)('https://graph.microsoft.com/beta/x', on_page=sink))
    assert len(client.calls) == 1


@pytest.mark.parametrize('path', ['_get_legacy', '_get_hardened'])
def test_sink_receives_malformed_collection_for_validation(path, monkeypatch):
    g, _, _ = _bare([_Resp({'id': 'not-a-page'})], monkeypatch)

    async def sink(page, url):
        if not isinstance(page.get('value'), list):
            raise ValueError('invalid collection')

    with pytest.raises(ValueError, match='invalid collection'):
        _run(getattr(g, path)('https://graph.microsoft.com/beta/x', on_page=sink))


_PAGERS = ["_get_legacy", "_get_hardened", "_iter_pages_legacy", "_iter_pages_hardened"]


async def _read(path, graph, first, seen):
    if path.startswith("_iter"):
        async for page in getattr(graph, path)(first):
            seen.append(page)
    else:
        async def sink(page, url):
            seen.append(page)
        await getattr(graph, path)(first, on_page=sink)


@pytest.mark.parametrize("path", _PAGERS)
@pytest.mark.parametrize("bad", ["self", "cycle", "empty", "two_cursors"])
def test_invalid_page_link_stops_before_delivery_or_checkpoint(path, bad, monkeypatch):
    from shared.provider_read import ProviderReadError
    first = "https://graph.microsoft.com/v1.0/x"
    second = first + "?skiptoken=secret"
    following = {"self": second, "cycle": first, "empty": "", "two_cursors": first + "?page=3"}[bad]
    page2 = {"value": [], "@odata.nextLink": following}
    if bad == "two_cursors":
        page2["@odata.deltaLink"] = "must-never-promote"
    graph, client, _ = _bare([_Resp({"value": [], "@odata.nextLink": second}), _Resp(page2)], monkeypatch)
    seen = []
    with pytest.raises(ProviderReadError, match="page_cursor") as caught:
        _run(_read(path, graph, first, seen))
    assert "secret" not in str(caught.value)
    assert len(seen) == 1 and client.calls == [first, second]


@pytest.mark.parametrize("path", _PAGERS)
def test_next_link_404_is_not_a_refused_resource(path, monkeypatch):
    first = "https://graph.microsoft.com/v1.0/x"
    second = first + "?page=2"
    response = httpx.Response(404, request=httpx.Request("GET", second), json={"error": {"code": "Gone"}})
    graph, client, _ = _bare([_Resp({"value": [], "@odata.nextLink": second}), response], monkeypatch)
    with pytest.raises(httpx.HTTPStatusError) as caught:
        _run(_read(path, graph, first, []))
    assert caught.value.response.status_code == 404
    assert caught.value.graph_continuation is True
    assert client.calls == [first, second]


@pytest.mark.parametrize("hardened", [True, False])
@pytest.mark.parametrize("fault", ["none", "short", "duplicate", "error", "removed", "changed_parent"])
def test_calendar_attachment_inventory_cannot_hide_a_gap(hardened, fault, monkeypatch):
    from shared.config import settings
    from shared.provider_read import ProviderReadError

    monkeypatch.setattr(settings, "GRAPH_HARDENING_ENABLED", hardened)
    url = "https://graph.microsoft.com/v1.0/users/u/events/e/attachments"
    second = url + "?skip=1"
    if fault == "changed_parent":
        second = second.replace("/e/", "/f/")
    page = {"value": [{"id": "first"}], "@odata.nextLink": second, "@odata.count": 3 if fault == "short" else 2}
    last = {"value": [{"id": "first" if fault == "duplicate" else "second"}]}
    if fault == "error":
        last["error"] = {"code": "partial"}
    if fault == "removed":
        last["value"] = [{"@removed": {}, "id": "second"}]
    graph, client, _ = _bare([_Resp(page), _Resp(last)], monkeypatch)
    read = graph.list_event_attachments("u", "e")
    if fault == "none":
        assert _run(read) == [{"id": "first"}, {"id": "second"}]
    else:
        with pytest.raises(ProviderReadError):
            _run(read)
    assert client.calls == ([url] if fault == "changed_parent" else [url, second])


@pytest.mark.parametrize("status", [403, 404])
def test_calendar_attachment_second_route_only_for_refused_parent(status, monkeypatch):
    base = "https://graph.microsoft.com/v1.0/users/u/events/e/attachments"
    fallback = base.replace("/events/", "/calendars/cal%2Bid/events/")
    err = httpx.Response(status, request=httpx.Request("GET", base), json={"error": {"code": "denied"}})
    graph, client, _ = _bare([err, _Resp({"value": [{"id": "inline"}]})], monkeypatch)
    assert _run(graph.list_event_attachments("u", "e", calendar_id="cal+id")) == [{"id": "inline"}]
    assert client.calls == [base, fallback]
    second = base + "?token=second"
    graph, client, _ = _bare([_Resp({"value": [], "@odata.nextLink": second}), err], monkeypatch)
    with pytest.raises(httpx.HTTPStatusError):
        _run(graph.list_event_attachments("u", "e", calendar_id="cal+id"))
    assert client.calls == [base, second]


@pytest.mark.parametrize("status", [403, 404, 503])
def test_event_file_bytes_retry_only_a_scoped_parent_refusal(status):
    from shared.graph_client import GraphClient
    from unittest.mock import AsyncMock

    base = "https://graph.microsoft.com/v1.0/users/u"
    tail = "/events/e%2B/attachments/a%2B/$value"
    error = httpx.HTTPStatusError("read", request=httpx.Request("GET", base), response=httpx.Response(status))
    client = GraphClient.__new__(GraphClient)
    client._get_bytes_retrying = AsyncMock(side_effect=[error, b"data"])
    get_file = client.get_event_attachment_content("u", "e+", "a+", calendar_id="shared+")
    if status == 503:
        with pytest.raises(httpx.HTTPStatusError):
            _run(get_file)
        assert client._get_bytes_retrying.await_count == 1
    else:
        assert _run(get_file) == b"data"
        assert [c.args[0] for c in client._get_bytes_retrying.await_args_list] == [
            base + tail, base + "/calendars/shared%2B" + tail,
        ]


def _missing(url, status=404):
    return httpx.HTTPStatusError("missing", request=httpx.Request("GET", url), response=httpx.Response(status))


@pytest.mark.parametrize("fault", ["none", "wrong_parent", "page", "removed", "empty", "error", "short"])
def test_double_missing_event_collection_can_recover_only_a_verified_expansion(monkeypatch, fault):
    from unittest.mock import AsyncMock
    from shared.graph_client import GraphClient
    from shared.provider_read import ProviderReadError

    event = {"id": "e+", "attachments": [{"id": "i"}]}
    if fault == "wrong_parent":
        event["id"] = "other"
    if fault == "page":
        event["attachments@odata.nextLink"] = "https://invalid"
    if fault == "removed":
        event["attachments"][0]["@removed"] = {}
    if fault == "empty":
        event["attachments"] = []
    if fault == "error":
        event["error"] = {"code": "unavailable"}
    if fault == "short":
        event["attachments@odata.count"] = 2
    base = "https://graph.microsoft.com/v1.0/users/u"
    client = GraphClient.__new__(GraphClient)
    monkeypatch.setattr("shared.graph_client._read_event_files", AsyncMock(side_effect=_missing(base)))
    client._get = AsyncMock(return_value=event)
    read = client.list_event_attachments("u", "e+", calendar_id="cal+")
    if fault == "none":
        assert _run(read) == [{"id": "i"}]
        assert client._get.await_args.args[0] == base + "/calendars/cal%2B/events/e%2B"
    else:
        with pytest.raises((httpx.HTTPStatusError, ProviderReadError)):
            _run(read)


@pytest.mark.parametrize("fault", ["none", "wrong", "invalid", "embedded"])
def test_scoped_missing_event_value_uses_identical_file_metadata_only(fault):
    from unittest.mock import AsyncMock
    from shared.graph_client import GraphClient
    from shared.provider_read import ProviderReadError

    file = {"id": "i", "@odata.type": "#microsoft.graph.fileAttachment", "contentBytes": "YWJj", "size": 3}
    if fault == "wrong":
        file["id"] = "elsewhere"
    if fault == "invalid":
        file["contentBytes"] = "!!!"
    if fault == "embedded":
        file["@odata.type"] = "#microsoft.graph.itemAttachment"
    client = GraphClient.__new__(GraphClient)
    client._get_bytes_retrying = AsyncMock(side_effect=_missing("https://graph.microsoft.com/"))
    client._get = AsyncMock(return_value=file)
    read = client.get_event_attachment_content("u", "e", "i", calendar_id="cal")
    if fault == "none":
        assert _run(read) == b"abc"
    else:
        with pytest.raises((httpx.HTTPStatusError, ProviderReadError)):
            _run(read)


@pytest.mark.parametrize("status, code", [(403, "ErrorAccessDenied"), (404, "ErrorItemNotFound"), (404, "MailboxNotEnabledForRESTAPI")])
def test_mail_attachment_listing_rechecks_parent_before_skipping(status, code):
    """Only "item not found" means that the message is gone: a mailbox that is away answers 404 to everything."""
    from unittest.mock import AsyncMock
    from shared.graph_client import GraphClient

    client = GraphClient("app", "unused", "tenant")
    missing = _missing("https://graph.microsoft.com/", status)
    missing.response = httpx.Response(status, json={"error": {"code": code}}, request=missing.request)
    client._get = AsyncMock(side_effect=[missing, {"id": "m+", "attachments": [{"id": "kept"}]}])
    assert _run(client.list_message_attachments("u", "m+")) == [{"id": "kept"}]
    assert client._get.await_args.args[0].endswith("/users/u/messages/m%2B")
    client._get = AsyncMock(side_effect=missing)
    if code != "ErrorItemNotFound":
        with pytest.raises(httpx.HTTPStatusError):
            _run(client.list_message_attachments("u", "m+"))
    else:
        assert _run(client.list_message_attachments("u", "m+")) == []


def test_mail_attachments_lost_in_page_two_cannot_look_like_a_deleted_message():
    from unittest.mock import AsyncMock
    from shared.graph_client import GraphClient

    client = GraphClient("app", "unused", "tenant")
    missing = _missing("https://graph.microsoft.com/")
    missing.graph_continuation = True
    client._get = AsyncMock(side_effect=missing)
    with pytest.raises(httpx.HTTPStatusError):
        _run(client.list_message_attachments("u", "m"))
    assert client._get.await_count == 1


@pytest.mark.parametrize("same", [True, False])
def test_exchange_overhead_requires_two_matching_file_routes_when_raw_is_missing(same):
    from unittest.mock import AsyncMock
    from shared.graph_client import GraphClient
    from shared.provider_read import ProviderReadError

    file = {"id": "i", "@odata.type": "#microsoft.graph.fileAttachment", "contentBytes": "YWJj", "size": 30}
    expanded = dict(file, contentBytes="YWJj" if same else "YWJk")
    client = GraphClient.__new__(GraphClient)
    client._get_bytes_retrying = AsyncMock(side_effect=_missing("https://graph.microsoft.com/"))
    client._get = AsyncMock(side_effect=[file, {"id": "e", "attachments": [expanded]}])
    read = client.get_event_attachment_content("u", "e", "i", calendar_id="cal")
    if same:
        assert _run(read) == b"abc"
    else:
        with pytest.raises(ProviderReadError):
            _run(read)


@pytest.mark.parametrize("page", [
    {"value": [{"id": "file"}], "@odata.count": 2},
    {"value": [{"id": "file"}, {"id": "file"}]},
    {"value": [{"id": "file", "@removed": {}}]},
    {"value": [{"id": "file", "error": {}}]},
    {"value": [{}]},
    {"value": [], "@odata.nextLink": "https://graph.microsoft.com/v1.0/other"},
    {"value": [], "@odata.deltaLink": "unexpected"},
    {"value": [], "odata.error": {}},
])
def test_mail_attachment_incomplete_listing_never_becomes_a_skip_receipt(page):
    from unittest.mock import AsyncMock
    from shared.graph_client import GraphClient
    from shared.provider_read import ProviderReadError

    client = GraphClient("app", "unused", "tenant")
    client._get = AsyncMock(side_effect=[page, {"value": []}])
    with pytest.raises(ProviderReadError):
        _run(client.list_message_attachments("u", "m"))
    assert client._get.await_count == 1


@pytest.mark.parametrize('path', ['_get_legacy', '_get_hardened'])
def test_a_page_size_is_asked_for_in_the_header_on_every_page(path, monkeypatch):
    """learn.microsoft.com/graph/api/mailboxfolder-delta takes its page size from Prefer, not from $top; every other read
    is sent as before."""
    from shared.graph_client import prefer_page_size
    url = 'https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:a/folders/delta'
    g, client, _ = _bare([_Resp({'value': [], '@odata.nextLink': url + '?$skiptoken=b'}), _Resp({'value': []}), _Resp({'value': []}), _Resp({'value': []})],
                         monkeypatch)
    plain, sent = client.get, []

    async def get(url, headers=None, params=None):
        sent.append(headers.get('Prefer'))
        return await plain(url, headers=headers, params=params)
    client.get = get

    async def sink(page, url):
        pass
    with prefer_page_size(200):
        _run(getattr(g, path)(url, on_page=sink))
    with prefer_page_size(200, track_changes=True):
        _run(getattr(g, path)(url, on_page=sink))
    _run(getattr(g, path)(url, on_page=sink))
    assert sent == ['odata.maxpagesize=200', 'odata.maxpagesize=200', 'odata.track-changes, odata.maxpagesize=200', None]
