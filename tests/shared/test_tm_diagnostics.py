"""TM diagnostics: what a capture records durably is bounded, complete for HTTP failures, and never holds
a link, file name, message text or tenant data beyond the documented classes."""
import importlib
import os
from types import SimpleNamespace
from uuid import uuid4

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

import pytest

from shared import chat_trace
from shared.chat_catalogue_identity import ChatCaptureScope

HOST = "https://contoso.sharepoint.com"


def scope():
    return ChatCaptureScope(uuid4(), uuid4(), uuid4(), "chat", "user", "a" * 64, uuid4())


def ledger_module():
    return importlib.import_module("shared.chat_capture")


@pytest.mark.parametrize("url, expected", [
    (HOST + "/:x:/r/sites/Team/Shared%20Documents/Plan.xlsx?d=w1&csf=1",
     "contoso.sharepoint.com|share-link|6|qpx|<100|xlsx"),
    (HOST + "/sites/Team/Docs/a b.docx", "contoso.sharepoint.com|sites|4|s|<100|docx"),
    ("https://contoso-my.sharepoint.com/personal/a_b/Documents/x.pdf#p", "contoso-my.sharepoint.com|personal|4|f|<100|pdf"),
    (HOST + "/teams/T/Docs/%ZZbad.txt", "contoso.sharepoint.com|teams|4|pb|<100|txt"),
    (HOST + "/sites/T/%2541.txt", "contoso.sharepoint.com|sites|3|pd|<100|txt"),
    (HOST + "/sites/T/Plan ü.docx", "contoso.sharepoint.com|sites|3|sn|<100|docx"),
    (HOST + "/sites/T/a+b[1].docx", "contoso.sharepoint.com|sites|3|x|<100|docx"),
    (HOST + "/sites/T/_layouts/15/Doc.aspx?sourcedoc=x", "contoso.sharepoint.com|sites|5|q|<100|aspx"),
    ("ftp://x.example/a", "|other|1|h|<100|"),
    ("not a url", "|other|0|hs|<100|"),
])
def test_link_facts_are_host_shape_and_flags_never_the_link(url, expected):
    key = chat_trace.link_key(url)
    assert key == expected
    for secret in ("Team", "Plan", "a_b", "Shared", "Documents", "sourcedoc=x"):
        assert secret not in key


def test_link_key_takes_the_extension_from_the_attachment_name_and_drops_the_name():
    assert chat_trace.link_key(HOST + "/:w:/g/personal/a/EaBc", name="Board minutes.docx").endswith("|docx")
    assert chat_trace.link_key(None, name="x.pdf") is None


def fail(status, code="invalidRequest", inner=None, request_id="rid-1"):
    return SimpleNamespace(status_code=status, code=code, inner_code=inner, request_id=request_id)


def test_attachment_failure_records_content_type_and_link_facts():
    with ledger_module().ChatObservationLedger(scope()) as ledger:
        ledger.failure(0, "CHAT_ATTACHMENT", fail(400, inner="badArgument"), "att", "msg",
                       content_type="reference", url=HOST + "/sites/T/a.docx", name="a.docx")
        detail = ledger.failure_details()[0]
    assert detail["content_type"] == "reference"
    assert detail["link"] == "contoso.sharepoint.com|sites|3||<100|docx"
    assert detail["provider_inner_code"] == "badArgument" and detail["provider_request_id"] == "rid-1"
    assert "a.docx" not in str(detail) and "/sites/T" not in str(detail)


def test_files_still_open_are_kept_before_settled_ones_when_the_cap_is_reached():
    """The next runs count the answers to open files (_repeated_refusal); a settled file has its record."""
    from shared.chat_capture_graph import ChatFileLookupIncomplete
    with ledger_module().ChatObservationLedger(scope()) as ledger:
        for n in range(60):
            ledger.failure(0, "CHAT_ATTACHMENT", fail(400), f"settled-{n}", "m", settled_as="repeated_refusal")
        for n in range(30):
            ledger.failure(0, "CHAT_ATTACHMENT", fail(None, code="untrustedTarget"), f"card-{n}", "m")
        ledger.failure(0, "CHAT_ATTACHMENT", fail(400), "open", "m")
        ledger.failure(0, "CHAT_ATTACHMENT", ChatFileLookupIncomplete("sharing_form", fail(404, code="itemNotFound")), "looked-up", "m")
        assert [d["graph_id"] for d in ledger.failure_details()[:2]] == ["open", "looked-up"]


def test_http_failures_are_kept_before_local_rejections_when_the_cap_is_reached():
    """TM 731bba0e kept the first 50 failures per attempt: 2,392 card rejections per chat could crowd
    out the 400/423 rows the next cycle's evidence and the 423 streak depend on."""
    with ledger_module().ChatObservationLedger(scope()) as ledger:
        for n in range(80):
            ledger.failure(0, "CHAT_ATTACHMENT", fail(None, code="untrustedTarget", request_id=None), f"card-{n}", "m")
        ledger.failure(0, "CHAT_ATTACHMENT", fail(423, code="notAllowed"), "locked", "m")
        ledger.failure(1, "CHAT_ATTACHMENT", fail(400), "bad", "m")
        details = ledger.failure_details()
        summary = ledger.failure_summary()
    assert len(details) == 50
    assert [d["status_code"] for d in details[:2]] == [423, 400]
    assert summary["total"] == 82 and summary["kept"] == 50
    groups = {(g["status_code"], g["provider_code"]): g["count"] for g in summary["groups"]}
    assert groups == {(None, "untrustedTarget"): 80, (423, "notAllowed"): 1, (400, "invalidRequest"): 1}


def test_failure_groups_are_bounded_and_say_what_was_folded():
    with ledger_module().ChatObservationLedger(scope()) as ledger:
        for n in range(60):
            ledger.failure(0, "CHAT_ATTACHMENT", fail(400, code=f"code{n}"), f"a{n}", "m")
        summary = ledger.failure_summary()
    assert len(summary["groups"]) == 30 and summary["groups_folded"] == 30 and summary["total"] == 60


def test_settled_refusal_is_marked_in_the_failure_row():
    module = ledger_module()
    with module.ChatObservationLedger(scope()) as ledger:
        stats, pending = SimpleNamespace(unresolved=0), []
        error = module.ChatGraphError("locked", status_code=423)
        error.code = "notAllowed"
        ledger.expect(0, "CHAT_ATTACHMENT", "file", "m", required=True)
        ledger.record_binary_failure(0, "CHAT_ATTACHMENT", {"id": "file", "contentType": "reference",
            "contentUrl": HOST + "/sites/T/a.docx", "name": "a.docx"}, "m", error, stats, pending,
            {"reason": "repeated_refusal", "http_status": 423, "code": "notAllowed"})
        detail = ledger.failure_details()[0]
    assert detail["settled_as"] == "repeated_refusal" and detail["status_code"] == 423


def test_attachment_shapes_count_every_attachment_by_class_and_outcome():
    """The attachment contentType histogram and the working-link control group of a failing chat come from
    the capture itself, not from a scan of stored message payloads."""
    with ledger_module().ChatObservationLedger(scope()) as ledger:
        card = {"id": "c", "contentType": "application/vnd.microsoft.teams.card.profile", "content": "{}"}
        ledger.shape(card, "inline")
        ledger.shape(card, "inline")
        ref = {"id": "r", "contentType": "reference", "contentUrl": HOST + "/sites/T/a.docx", "name": "a.docx"}
        ledger.shape(ref, "captured")
        ledger.shape({**ref, "contentUrl": HOST + "/:x:/r/sites/T/b.xlsx?d=1", "name": "b.xlsx"}, "unresolved")
        shapes = ledger.attachment_shapes()
    assert shapes["application/vnd.microsoft.teams.card.profile|url=0|content=1|inline|"] == 2
    assert shapes["reference|url=1|content=0|captured|contoso.sharepoint.com|sites|3||<100|docx"] == 1
    assert shapes["reference|url=1|content=0|unresolved|contoso.sharepoint.com|share-link|5|q|<100|xlsx"] == 1


def test_attachment_shapes_are_bounded():
    with ledger_module().ChatObservationLedger(scope()) as ledger:
        for n in range(100):
            ledger.shape({"id": str(n), "contentType": f"type{n}", "content": "{}"}, "inline")
        shapes = ledger.attachment_shapes()
    assert len(shapes) == 41 and shapes["folded"] == 60


def test_pace_waits_are_counted_per_resource():
    from shared import resource_progress
    handle = resource_progress.begin_turn(uuid4(), snapshot=uuid4(), type="USER_CHATS")
    try:
        resource_progress.paced(1.5)
        resource_progress.paced(0.5)
        assert resource_progress.current().pace_wait_s == 2.0
    finally:
        resource_progress.end_turn(handle)
