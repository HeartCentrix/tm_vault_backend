"""Worker-side link diagnostics keep file selectors and suppress credentials."""
import asyncio
import json

import httpx
import pytest

from shared import chat_trace
from shared.graph_file_reference import share_path

SID = "5844620c-68d5-4d26-b1e8-9cb365edf36f"
HOST = "https://tenant.sharepoint.com"


@pytest.mark.parametrize("raw, visible", [
    ("https://1drv.ms/u/HIDDEN?e=HIDDEN", "https://1drv.ms/u/[redacted]"),
    (HOST + "/:x:/g/personal/alice/HIDDEN?e=HIDDEN", HOST + "/:x:/g/[redacted]"),
    (HOST + "/:w:/s/Team/HIDDEN", HOST + "/:w:/s/[redacted]"),
    (HOST + "/sites/Team/Docs/A%23%25%2B.txt?sig=HIDDEN#HIDDEN", HOST + "/sites/Team/Docs/A%23%25%2B.txt"),
    ("https://u:HIDDEN@tenant.sharepoint.com/sites/T/doc.txt?%73ig=HIDDEN", HOST + "/sites/T/doc.txt"),
    (HOST + "/my?id=%2Fsites%2FT%2Fdoc%3Fsig%3DHIDDEN", HOST + "/my"),
    (HOST + "/my?id=%2Fsites%2FT%2Fdoc%253Fauthkey%253DHIDDEN", HOST + "/my"),
    ("https://graph.microsoft.com/v1.0/shares/u!HIDDEN/driveItem", "https://graph.microsoft.com/v1.0/shares/[redacted]/driveItem"),
    ("https://tenant.sharepoint.com.other.invalid/HIDDEN", "https://tenant.sharepoint.com.other.invalid/[redacted]"),
    ("https://tenant.sharepoint.com/A%20B.docx?download=1", HOST + "/A%20B.docx"),
    (HOST + "/sites/T/_layouts/15/download.aspx?UniqueId=" + SID + "&authkey=HIDDEN",
     HOST + "/sites/T/_layouts/15/download.aspx?UniqueId=" + SID),
    (HOST + "/sites/T/_layouts/15/download.aspx?SourceUrl=https%3A%2F%2Ftenant.sharepoint.com%2Fsites%2FT%2FA%2520B.txt",
     HOST + "/sites/T/_layouts/15/download.aspx?SourceUrl=https%3A%2F%2Ftenant.sharepoint.com%2Fsites%2FT%2FA%2520B.txt"),
    (HOST + "/sites/T/_layouts/15/download.aspx?SourceUrl=https%3A%2F%2FHIDDEN%40tenant.sharepoint.com%2Fsites%2FT",
     HOST + "/sites/T/_layouts/15/download.aspx"),
    (HOST + "/sites/T/%2575%2521HIDDEN", HOST + "/[redacted]"),
    ("https://[bad/HIDDEN", None),
])
def test_sanitized_reference(raw, visible):
    assert chat_trace.safe_link(raw) == visible
    assert chat_trace.safe_link(visible) == visible


def events(caplog):
    lines = [r.getMessage() for r in caplog.records if r.name == "shared.chat_trace"]
    assert all("HIDDEN" not in line and "u!" not in line for line in lines)
    return [json.loads(line.removeprefix(chat_trace.MARKER)) for line in lines]


async def test_concurrent_sources_keep_separate_fallback_paths(caplog):
    async def read(n):
        url = f"{HOST}/sites/Team/Docs/{n}%20file.txt?sig=HIDDEN"
        with chat_trace.reference(SID, "chat", "parent", str(n), url):
            await asyncio.sleep(0)
            req = httpx.Request("GET", "https://graph.microsoft.com/v1.0" + share_path(url))
            chat_trace.response(httpx.Response(404, request=req, json={"error": {"code": "itemNotFound"}}), "metadata")
            await asyncio.sleep(0)
            req = httpx.Request("GET", f"https://graph.microsoft.com/v1.0/drives/d/root:/{n}%20file.txt?token=HIDDEN")
            chat_trace.response(httpx.Response(200, request=req), "metadata")
    await asyncio.gather(*(read(n) for n in range(12)))
    rows = events(caplog)
    assert len(rows) == 36 and len({r["trace_id"] for r in rows}) == 12
    for r in rows:
        n = r["attachment_id"]
        assert r["source_url"].endswith(f"/{n}%20file.txt")
        if r["seq"] == 2:
            assert r["path"].endswith(f"/{n}%20file.txt")


def test_normal_success_is_silent_and_context_resets_after_failure(caplog):
    req = httpx.Request("GET", "https://graph.microsoft.com/v1.0/drives/d/items/i")
    with chat_trace.reference(SID, "chat", "parent", "att", HOST):
        chat_trace.response(httpx.Response(200, request=req), "metadata")
    assert not events(caplog)
    with pytest.raises(ValueError), chat_trace.reference(SID, "chat", "parent", "att", HOST):
        chat_trace.response(httpx.Response(400, request=req), "metadata")
        raise ValueError("HIDDEN")
    chat_trace.response(httpx.Response(404, request=req), "metadata")
    assert [r["stage"] for r in events(caplog)] == ["metadata", "failed"]


@pytest.mark.parametrize("target, visible", [
    ("https://storage.live.com/opaque-HIDDEN?sig=HIDDEN", "/[redacted]"),
    (HOST + "/sites/T/_layouts/15/download.aspx?tempauth=HIDDEN", "/sites/T/_layouts/15/download.aspx"),
])
@pytest.mark.parametrize("stage", ["download", "resume", "legacy_download"])
def test_download_diagnostics_hide_signed_destinations(caplog, target, visible, stage):
    req = httpx.Request("GET", target)
    with chat_trace.reference(SID, "chat", "parent", "att", HOST + "/sites/T/A.txt?sig=HIDDEN"):
        chat_trace.response(httpx.Response(404, request=req, headers={"SPRequestGuid": SID}), stage)
    first, last = events(caplog)
    assert first["path"] == visible and first["request_id"] == SID
    assert first["stage"] == stage and first["source_url"] == HOST + "/sites/T/A.txt"
    assert last["trace_id"] == first["trace_id"]


def test_snapshot_only_failure_omits_delta_tokens_and_message_content(caplog):
    req = httpx.Request("GET", "https://graph.microsoft.com/v1.0/users/user/chats/getAllMessages/delta?$deltatoken=HIDDEN")
    chat_trace.response(httpx.Response(400, request=req, json={"error": {"code": "invalidRequest",
                                                                    "message": "HIDDEN"}}), "metadata", snapshot=SID)
    row, = events(caplog)
    assert row["source_url"] is None and row["snapshot"] == SID
    assert row["path"] == "/v1.0/users/user/chats/getAllMessages/delta"
    assert row["code"] == "invalidRequest"


def test_reference_aborts_on_cancellation_and_unsets_scope(caplog):
    req = httpx.Request("GET", HOST + "/sites/T/file.txt?sig=HIDDEN")
    with pytest.raises(asyncio.CancelledError), chat_trace.reference(SID, "c", "m", "a", HOST):
        chat_trace.response(httpx.Response(429, request=req, headers={"Retry-After": "75"}), "download")
        raise asyncio.CancelledError
    chat_trace.response(httpx.Response(404, request=req), "metadata")
    first, last = events(caplog)
    assert first["retry_after"] == "75" and last["stage"] == "failed"


def test_refusal_trace_carries_graph_inner_error_code(caplog):
    """TM 2026-12-21: ~30 attachments answer 400 invalidRequest every cycle; the inner code tells
    Microsoft's verdict from a malformed share id of ours."""
    req = httpx.Request("GET", "https://graph.microsoft.com/v1.0/shares/u!HIDDEN/driveItem")
    body = {"error": {"code": "invalidRequest", "message": "HIDDEN", "innerError": {"code": "invalidShareId", "date": "x"}}}
    chat_trace.response(httpx.Response(400, request=req, json=body), "metadata", snapshot=SID)
    row, = events(caplog)
    assert row["status"] == 400 and row["code"] == "invalidRequest" and row["inner_code"] == "invalidShareId"


def test_share_token_follows_microsofts_documented_encoding():
    """learn.microsoft.com shares-get "Encoding sharing URLs": base64 of the URL's UTF-8 bytes, '=' trimmed,
    '/' -> '_', '+' -> '-', prefixed u!. Spaces, non-ASCII and query strings are encoded as given."""
    import base64
    def documented(url):
        return "u!" + base64.b64encode(url.encode("utf-8")).decode().rstrip("=").replace("/", "_").replace("+", "-")
    for url in ["https://onedrive.live.com/redir?resid=1231244193912!12&authKey=1201919!12921!1",
                "https://tenant.sharepoint.com/sites/T/Shared Documents/Plan ü?.docx",
                "https://tenant-my.sharepoint.com/:x:/r/personal/a_b/Documents/x.xlsx?d=w1&csf=1&web=1",
                "https://tenant.sharepoint.com/sites/T/_layouts/15/Doc.aspx?sourcedoc=%7B00000000-0000-0000-0000-000000000000%7D"]:
        assert share_path(url) == f"/shares/{documented(url)}/driveItem"
    assert share_path("https://onedrive.live.com/redir?resid=1231244193912!12&authKey=1201919!12921!1") == (
        "/shares/u!aHR0cHM6Ly9vbmVkcml2ZS5saXZlLmNvbS9yZWRpcj9yZXNpZD0xMjMxMjQ0MTkzOTEyITEyJmF1dGhLZXk9MTIwMTkxOSExMjkyMSEx/driveItem")


@pytest.mark.parametrize("url, shape", [
    ("https://contoso.sharepoint.com/sites/Team/Shared Documents/a b.docx", "sharepoint:/sites/*/*.docx"),
    ("https://contoso-my.sharepoint.com/personal/a_b/Documents/x.pdf?web=1", "sharepoint_my:/personal/*/*.pdf?web"),
    ("https://contoso.sharepoint.com/:x:/r/sites/T/Doc/x.xlsx?d=w1&csf=1", "sharepoint:/:x:/r/sites/*/*.xlsx?csf,d"),
    ("https://contoso.sharepoint.com/:w:/g/personal/a/EaBc?e=x", "sharepoint:/:w:/g/personal/*"),
    ("https://contoso.sharepoint.com/sites/T/_layouts/15/Doc.aspx?sourcedoc=%7Bx%7D&file=a.docx",
     "sharepoint:/sites/*/_layouts/15/*.aspx?file,sourcedoc"),
    ("https://1drv.ms/u/s!abc", "1drv.ms:/u/*"),
    ("https://teams.microsoft.com/l/file/abc?tenantId=x", "teams.microsoft.com:/l/file/*?tenantId"),
    ("https://loop.cloud.microsoft/p/abc", "other:/p/*"),
    ("https://evil.example/a.docx", "other:/*.docx"),
    (None, None), ("not a url", "unparsable"),
])
def test_url_shape_names_host_class_and_path_pattern_never_the_url(url, shape):
    assert chat_trace.url_shape(url) == shape
