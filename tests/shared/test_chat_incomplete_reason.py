"""TM finding 05: 18 chats said only "source coverage, reconciliation or durable content is incomplete". Every
way publish_inventory refuses COMPLETE now has a specific reason, even with no capture_errors history."""
from datetime import datetime, timezone

from shared.chat_catalogue import _GENERIC_INCOMPLETE, incomplete_reason
from shared.chat_catalogue_identity import CaptureEvidence

H = "a" * 64
NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)


def evidence(required=2, durable=2, membership=H):
    return CaptureEvidence(True, True, membership, membership, 0, required, durable, 0, NOW, NOW)


def test_no_recorded_evidence():
    assert incomplete_reason(None, None) == "capture evidence missing"


def test_capture_read_content_it_did_not_store():
    assert incomplete_reason(evidence(durable=1), None, required=1, durable=1) == "content not stored: 1 of 2"


def test_stored_rows_differ_from_what_the_capture_read():
    assert incomplete_reason(evidence(), None, required=2, durable=2, source_hash="b" * 64) == \
        "stored rows differ from the capture"


def test_stored_content_count_differs_from_what_the_capture_read():
    assert incomplete_reason(evidence(), None, required=1, durable=1, source_hash=H) == \
        "stored content differs from the capture (2 read, 1 stored)"


def test_generic_text_is_never_returned_for_these():
    for reason in (incomplete_reason(None, []), incomplete_reason(evidence(durable=1), [], required=1, durable=1)):
        assert reason != _GENERIC_INCOMPLETE


def test_hosted_image_still_answering_500_is_named_as_the_cause():
    """chat_capture keeps a hosted image's persistent 500 unresolved (the chat stays PARTIAL); the reason
    must apply the same rule and name it, not fall back to "items unresolved"."""
    import base64
    image = base64.b64encode(b"https://graph.microsoft.com/v1.0/chats/c/messages/m/hostedContents/x/views/imgo").decode()
    unresolved = CaptureEvidence(True, True, H, H, 0, 2, 2, 1, NOW, NOW)
    history = [{"capture_errors": [{"phase": "CHAT_HOSTED_CONTENT", "graph_id": image, "parent_graph_id": "m",
                                    "status_code": 500, "error_type": "ChatGraphError"}]}]
    reason = incomplete_reason(unresolved, history, required=2, durable=2, source_hash=H)
    assert "hosted contents unresolved: 1 (500)" in reason, reason


def test_a_settled_file_is_not_counted_as_unresolved():
    unresolved = CaptureEvidence(True, True, H, H, 0, 2, 2, 1, NOW, NOW)
    error = {"phase": "CHAT_ATTACHMENT", "parent_graph_id": "m", "error_type": "ChatGraphError"}
    history = [{"capture_errors": [{**error, "graph_id": "open", "status_code": 503},
                                   {**error, "graph_id": "refused", "status_code": 400, "settled_as": "repeated_refusal"}]}]
    assert incomplete_reason(unresolved, history, required=2, durable=2, source_hash=H) == "attachments unresolved: 1 (503)"


def test_partial_summary_groups_each_missing_cause_across_18_chats():
    from shared.chat_catalogue import incomplete_summary
    causes = [incomplete_reason(None, [])] * 10 + [
        incomplete_reason(evidence(), [], required=2, durable=2, source_hash="b" * 64)
    ] * 8
    assert incomplete_summary(dict(enumerate(causes)), 5198) == (
        "18 of 5198 chats incomplete: 10 capture evidence missing, 8 stored rows differ from the capture")


def test_partial_summary_counts_files_not_chats():
    """Live 2026-12-22: "1 attachments unresolved" for one chat with 8 open files."""
    from shared.chat_catalogue import incomplete_summary
    assert incomplete_summary({"a": "attachments unresolved: 7 (423 notAllowed ×6, 500); changed during capture (3 conflicts)",
                               "b": "attachments unresolved: 1 (423 notAllowed)", "c": None}, 40) == (
        "3 of 40 chats incomplete: 8 attachments unresolved, 1 changed during capture, "
        "1 source coverage, reconciliation or durable content is incomplete")
