"""A failure nobody could classify keeps everything Microsoft answered (codes, the whole innerError chain, the
headers that explain a refusal) and what we asked, in one bounded record and one log line, without any secret."""
import base64
import json
import logging
from types import SimpleNamespace

import httpx
import pytest

from shared import provider_error as pe
from shared import resource_progress
from shared.graph_batch import BatchResponse
from shared.provider_read import ProviderReadError

ID = "01ABCDEF-1111-2222-3333-444455556666"
URL = f"https://graph.microsoft.com/v1.0/users/{ID}/messages/AAMkAGI2=/attachments?$select=id&$skiptoken=skip-secret"
BODY = {"error": {"code": "invalidRequest", "message": "The request is malformed for Jane Doe.", "innerError": {
    "code": "badArgument", "date": "2026-12-22T10:00:00", "request-id": "rid-1", "client-request-id": "cid-1",
    "innerError": {"code": "resourceLocked", "message": "Site is read only", "innerError": {
        "code": "archivedSite", "stacktrace": "at Microsoft.SharePoint.Site.Open()"}}}}}
HEADERS = {
    "request-id": "rid-1", "client-request-id": "cid-1", "Retry-After": "7", "x-ms-throttle-scope": "Tenant_Application",
    "x-ms-ags-diagnostic": '{"ServerInfo":{"DataCenter":"West US","Slice":"E","Ring":"4","ScaleUnit":"1","RoleInstance":"X"}}',
    "WWW-Authenticate": 'Bearer realm="", client_id="hidden-client", error="insufficient_claims", claims="eyJhY2Nlc3MiOnt9fQ=="',
    "Set-Cookie": "session=cookie-secret"}


def token(appid):
    part = base64.urlsafe_b64encode(json.dumps({"appid": appid}).encode()).decode().rstrip("=")
    return f"eyJhbGciOiJub25l.{part}.signature-secret"


def answer(status=400, body=BODY, url=URL, headers=HEADERS, method="GET", appid="app-2"):
    request = httpx.Request(method, url, headers={"Authorization": f"Bearer {token(appid)}"})
    return httpx.Response(status, json=body, headers=headers, request=request)


def raised(error):
    try:
        raise error
    except type(error) as caught:
        return caught


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    from shared import multi_app_manager as pool
    monkeypatch.setattr(pool.multi_app_manager, "apps", [SimpleNamespace(client_id=f"app-{n}") for n in (1, 2, 3)])
    pe._RUNS.clear()
    resource_progress._ENTRIES.clear()
    yield
    pe._RUNS.clear()
    resource_progress._ENTRIES.clear()


@pytest.fixture
def turn():
    handle = resource_progress.begin_turn("work-1", snapshot="snap-1", type="USER_MAIL", name="Jane Doe")
    yield
    resource_progress.end_turn(handle)


def record_of(source, site, **ids):
    """What note() left in the run's list."""
    noted = pe.note(source, site, **ids)
    return next(r for run in pe._RUNS.values() for r in run["seen"].values() if r["id"] == noted)


def lines(caplog):
    return [json.loads(m.split(" ", 1)[1]) for m in caplog.messages if m.startswith("provider_error_unclassified ")]


def test_every_code_id_and_header_of_the_answer_is_kept(caplog, turn):
    error = raised(ProviderReadError.from_response(answer(), "attachments", attempts=3))
    record = record_of(error, "mail_attachments", item="AAMkAGI2=")
    assert (record["status"], record["code"], record["message"]) == (
        400, "invalidRequest", "The request is malformed for Jane Doe.")
    assert [i["code"] for i in record["inner"]] == ["badArgument", "resourceLocked", "archivedSite"]
    assert record["inner"][0] == {"code": "badArgument", "date": "2026-12-22T10:00:00", "request-id": "rid-1",
                                  "client-request-id": "cid-1"}
    assert record["inner"][1]["message"] == "Site is read only"
    assert record["inner"][2]["stacktrace"] == "at Microsoft.SharePoint.Site.Open()"
    assert record["headers"] == {
        "request-id": "rid-1", "client-request-id": "cid-1", "retry-after": "7", "x-ms-throttle-scope": "Tenant_Application",
        "x-ms-ags-diagnostic": HEADERS["x-ms-ags-diagnostic"],
        "www-authenticate": "error=insufficient_claims claims=eyJhY2Nlc3MiOnt9fQ=="}
    assert record["request"] == {"method": "GET", "host": "graph", "version": "v1.0",
                                 "route": "/users/{id}/messages/{id}/attachments", "app": 2, "stage": "attachments"}
    assert record["attempt"] == 3 and record["site"] == "mail_attachments"
    assert record["error"]["type"] == "ProviderReadError"
    assert any(f.startswith("test_provider_error.py:") and f.endswith(" raised") for f in record["error"]["frames"])
    assert record["resource"] == {"type": "USER_MAIL", "snapshot": "snap-1", "work": "work-1", "item": "AAMkAGI2="}
    assert record["mask"] == ["message", "stacktrace"]
    assert lines(caplog) == [record]


def test_the_exceptions_exchange_nests_in_its_inner_error_are_followed():
    """Shape and types as read live, 2026-12-22 (GET a message with a malformed id)."""
    body = {"error": {"code": "ErrorInvalidIdMalformed", "message": "Id is malformed.", "innererror": {
        "message": "Exchange service returned error", "internalexception": {
            "message": "Id is malformed.", "type": "Microsoft.Exchange.Services.Core.Types.ErrorInvalidIdMalformedException",
            "stacktrace": "", "internalexception": {"message": "Format", "stacktrace": "at Microsoft.M365",
                "type": "Microsoft.M365.Core.IdSerialization.InvalidIdMalformedException"}},
        "type": "Microsoft.Exchange.Services.ExchangeService.ExchangeServiceErrorResponseException"}}}
    inner = pe.describe(answer(body=body), site="x")["inner"]
    assert [i["type"].rpartition(".")[2] for i in inner] == [
        "ExchangeServiceErrorResponseException", "ErrorInvalidIdMalformedException", "InvalidIdMalformedException"]
    assert inner[2]["message"] == "Format" and inner[2]["stacktrace"] == "at Microsoft.M365"


def test_no_token_signed_url_or_query_secret_reaches_the_record_or_the_log(caplog, turn):
    signed = "https://contoso-my.sharepoint.com/personal/jane_doe/_layouts/15/download.aspx?UniqueId=u&tempauth=v1.secret-a"
    body = {"error": {"code": "accessDenied", "message": f"Denied {signed} with Bearer secret-b and access_token=secret-c "
                                                       f"for {token('app-1')}\x00\nforged line"}}
    error = raised(httpx.HTTPStatusError(f"Client error for url '{signed}'", request=answer(url=signed).request,
                                         response=answer(403, body, url=signed)))
    record = record_of(error, "onedrive_file", item=signed)
    text = json.dumps(record) + caplog.text
    for secret in ("tempauth", "secret-a", "secret-b", "secret-c", "signature-secret", "cookie-secret", "hidden-client",
                   "eyJhbGci", "skip-secret", "jane_doe", "contoso", "\x00", "\\u0000", "\nforged"):
        assert secret not in text, secret
    assert record["code"] == "accessDenied" and record["message"].startswith("Denied <url> with ")
    assert record["request"]["host"] == "sharepoint_my"


@pytest.mark.parametrize("url,route", [
    ("https://graph.microsoft.com/beta/groups/g1/threads/t%3D/posts/p%3D", "/groups/{id}/threads/{id}/posts/{id}"),
    ("https://graph.microsoft.com/v1.0/drives/b!x/root:/Secret%20Project/Board%20plan.docx:/content", "/drives/{id}/root/{id}/content"),
    ("https://graph.microsoft.com/v1.0/shares/u!aHR0cHM6/driveItem", "/shares/{id}/driveItem"),
    ("https://graph.microsoft.com/v1.0/users/jane@contoso.com/mailFolders/f/messages/delta", "/users/{id}/mailFolders/{id}/messages/delta"),
    ("https://graph.microsoft.com/v1.0/admin/exchange/mailboxes/MBX/folders('Jane')/items", "/admin/exchange/mailboxes/{id}/folders({id})/items"),
])
def test_a_route_names_no_id_person_or_file(url, route):
    assert pe.describe(answer(url=url), site="x")["request"]["route"] == route


def test_a_record_fits_its_cap_and_cuts_the_message_last():
    inner = None
    for n in range(8):
        inner = {"code": f"inner{n}" + "c" * 80, "request-id": f"rid-{n}", "message": "m" * 900, "stacktrace": "s" * 9000,
                 **({"innerError": inner} if inner else {})}
    body = {"error": {"code": "outer", "message": 'M"' * 9000, "innerError": inner}}
    record = pe.describe(raised(ProviderReadError.from_response(answer(body=body), "x")), site="x")
    assert len(json.dumps(record, ensure_ascii=False).encode()) <= pe.MAX_BYTES
    assert record["code"] == "outer" and len(record["inner"]) == 8
    assert [i["request-id"] for i in record["inner"]] == [f"rid-{n}" for n in range(7, -1, -1)]
    assert all(i["code"].endswith("c" * 80) for i in record["inner"])
    assert not any("stacktrace" in i for i in record["inner"]) and record["message"].startswith('M"M"')


def test_a_batch_sub_answer_is_read_like_a_whole_one(turn):
    sub = BatchResponse(id="1", status=400, headers={"request-id": "sub-rid", "Retry-After": "3"}, body=BODY)
    record = record_of(sub, "mail_link", request=("GET", "/users/u1/messages/m1/attachments?$select=id"))
    assert (record["status"], record["code"], record["headers"]["request-id"]) == (400, "invalidRequest", "sub-rid")
    assert [i["code"] for i in record["inner"]] == ["badArgument", "resourceLocked", "archivedSite"]
    assert record["request"]["route"] == "/users/{id}/messages/{id}/attachments"


def test_a_200_with_item_errors_keeps_each_error():
    body = {"value": [
        {"itemId": "a", "data": "x"}, {"itemId": "b", "error": {"code": "ItemNotFound", "message": "gone"}},
        {"itemId": "c", "error": {"code": "ItemNotFound", "message": "gone"}},
        {"itemId": "d", "Error": {"code": "ErrorCorruptData", "innerError": {"code": "Corrupt"}}}]}
    record = pe.describe(answer(200, body), site="archive_export")
    assert record["items"] == [{"code": "ItemNotFound", "message": "gone", "count": 2},
                               {"code": "ErrorCorruptData", "inner": [{"code": "Corrupt"}], "count": 1}]


def test_an_item_error_alone_is_a_record(turn):
    record = record_of({"code": "System.ArgumentException", "message": "bad id"}, "archive_item",
                     request=("POST", "https://graph.microsoft.com/v1.0/admin/exchange/mailboxes/m/exportItems"))
    assert (record["code"], record["message"]) == ("System.ArgumentException", "bad id")
    assert record["request"]["route"] == "/admin/exchange/mailboxes/{id}/exportItems"


@pytest.mark.parametrize("body,code,message", [
    ({"odata.error": {"code": "-2147024891, System.UnauthorizedAccessException", "message": {"lang": "en-US", "value": "Access denied."}}},
     "-2147024891, System.UnauthorizedAccessException", "Access denied."),
    ({"error": "invalid_client", "error_description": "AADSTS700027: certificate expired", "correlation_id": "c-1"},
     "invalid_client", "AADSTS700027: certificate expired"),
])
def test_sharepoint_and_sign_in_error_shapes(body, code, message):
    record = pe.describe(answer(401, body, url="https://contoso.sharepoint.com/sites/Finance/_api/web/lists"), site="x")
    assert (record["code"], record["message"]) == (code, message)
    assert record["request"]["route"] == "/sites/{id}/_api/web/lists"
    if "correlation_id" in body:
        assert record["headers"]["correlation_id"] == "c-1"


def test_an_answer_that_is_not_json_or_was_never_read():
    page = httpx.Response(502, text="<html>Bad gateway</html>", request=httpx.Request("GET", URL))
    assert pe.describe(page, site="x")["message"] == "<html>Bad gateway</html>"

    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b""
    unread = httpx.Response(403, stream=Stream(), request=httpx.Request("GET", URL))
    assert pe.describe(unread, site="x")["status"] == 403


def test_the_answer_is_found_behind_the_error_that_hides_it(turn):
    try:
        try:
            raise ProviderReadError.from_response(answer(), "attachments")
        except ProviderReadError:
            raise RuntimeError("required mail attachment listing failed") from None
    except RuntimeError as caught:
        record = record_of(caught, "turn")
    assert record["status"] == 400 and record["error"]["chain"] == ["RuntimeError", "ProviderReadError"]


def test_our_own_failure_has_type_and_frames_and_a_database_error_never_its_text():
    assert pe.describe(raised(RuntimeError("blob upload failed")), site="x")["error"]["message"] == "blob upload failed"
    Foreign = type("DBAPIError", (Exception,), {"__module__": "sqlalchemy.exc"})
    record = pe.describe(raised(Foreign("[parameters: ('Dear Jane',)]")), site="x")
    assert record["error"]["type"] == "DBAPIError" and "Jane" not in json.dumps(record)


def test_one_line_per_distinct_error_and_run_and_a_storm_is_bounded(caplog, turn):
    ids = {pe.note(answer(url=URL.replace("AAMkAGI2", f"AAMk{n:04d}")), "mail_attachments", item=f"m{n}")
           for n in range(500)}   # the same refusal of 500 messages: each item can point to the one record
    assert len(lines(caplog)) == 1 and ids == {pe.noted("snap-1")[0]["id"]}
    ids = {pe.note(answer(body={"error": {"code": f"code{n}"}}), "mail_attachments") for n in range(100)}
    assert ids - {None} == {r["id"] for r in pe.noted("snap-1")[1:]}   # nothing points to a record that is not kept
    assert len(lines(caplog)) == pe.MAX_DISTINCT == len(pe.noted("snap-1"))
    pe.note(answer(), "mail_attachments", snapshot="snap-2")   # another run starts its own count
    assert len(pe.noted("snap-2")) == 1


def test_one_answer_met_at_every_level_on_its_way_up_is_one_record(turn):
    error = raised(ProviderReadError.from_response(answer(), "attachments"))
    first = pe.note(error, "mail_folder")
    assert first and pe.note(error, "degraded") == first
    try:
        raise RuntimeError("folder not read") from error
    except RuntimeError as wrapped:
        assert pe.note(wrapped, "turn") == first
    assert [r["site"] for r in pe.noted("snap-1")] == ["mail_folder"]


@pytest.mark.parametrize("source", [None, answer(429), answer(503), ProviderReadError("x", status=429, retry_after=5)])
def test_a_throttle_or_nothing_is_not_a_record(source, caplog, turn):
    """A throttle is classified: it is waited out and asked again."""
    assert pe.note(source, "x") is None and not lines(caplog) and not pe.noted("snap-1")


def test_a_diagnostic_never_breaks_the_backup(caplog, turn):
    class Broken(Exception):
        @property
        def response(self):
            raise ValueError("broken")
    assert pe.note(Broken(), "x") is None
    assert "provider_error_unreadable site=x error=ValueError" in caplog.text


# Wiring: the shared points every workload records its failures at.

@pytest.mark.parametrize("settled_as", [None, "repeated_refusal"])   # the same answer for two days: still no cause
def test_a_chat_file_nobody_could_classify_is_recorded_and_one_with_a_proven_reason_is_not(caplog, settled_as):
    from shared.chat_capture import ChatObservationLedger
    from shared.chat_capture_graph import ChatFileLookupIncomplete, ChatGraphError
    lookup = raised(ChatFileLookupIncomplete("sharing_link", ChatGraphError.from_response(answer(), stage="metadata")))
    scope = SimpleNamespace(snapshot_id="snap-9", chat_id="19:abc@thread.v2")
    with ChatObservationLedger(scope) as ledger:
        ledger.failure(0, "CHAT_ATTACHMENT", lookup, "file-1", "msg-1", settled_as="not_found")
        assert not lines(caplog) and "providerError" not in ledger.failure_details()[0]
        ledger.failure(0, "CHAT_ATTACHMENT", lookup, "file-1", "msg-1", settled_as=settled_as)
        kept = next(row for row in ledger.failure_details() if row.get("settled_as") == settled_as)
    [record] = lines(caplog)
    assert kept["providerError"] == record["id"] and kept["provider_request_id"] == record["headers"]["request-id"]
    assert record == pe.noted("snap-9")[0]
    assert [i["code"] for i in record["inner"]] == ["badArgument", "resourceLocked", "archivedSite"]
    assert record["site"] == "chat_attachment" and record["request"]["stage"] == "sharing_link"
    assert record["resource"] == {"snapshot": "snap-9", "chat": "19:abc@thread.v2", "item": "file-1", "parent": "msg-1"}


async def test_a_group_attachment_refused_without_a_known_reason_is_recorded(caplog, turn):
    from shared.group_post_attachments import PostAttachments
    posts = PostAttachments.__new__(PostAttachments)

    async def read(*job):
        raise ProviderReadError.from_response(answer(), "group_post")

    async def persist(rows):
        assert not rows
    posts._read, posts.persist, posts.stored, posts.bytes = read, persist, 0, 0
    assert set(await posts.save([("thread", "post", "folder", [])])) == {"thread"}
    assert [r["site"] for r in lines(caplog)] == ["group_post_attachments"]


def test_a_restore_records_the_error_it_is_handling_for_the_job(caplog):
    from shared import restore_passes
    restore_passes.bind_job("job-1", None)
    try:
        raise ProviderReadError.from_response(answer(method="POST"), "create")
    except ProviderReadError as exc:
        restore_passes.item_failed("i", "e", "Jane's mail", str(exc))
    restore_passes.item_failed("i2", "e2", "x", "blob_missing")   # our own reason, no error: classified
    [record] = pe.noted("job-1")
    assert record["site"] == "restore_item" and record["request"]["method"] == "POST"
    assert record["resource"] == {"job": "job-1", "item": "i"} and "Jane's" not in json.dumps(record)
    assert [f.get("providerError") for f in restore_passes.failed_items()] == [record["id"], None]
