"""USER_MAIL attachment candidates: Graph's hasAttachments ignores inline (cid:) images,
and the streaming persist path filtered on hasAttachments only, so 44 of Divyansh's
messages with 297 inline attachments never reached the attachment helper
(2026-11-04 local audit). One predicate must gate both sites."""
import importlib.util
import sys
from pathlib import Path

import pytest


@pytest.fixture(scope="module")
def bw():
    path = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
    spec = importlib.util.spec_from_file_location("bw_mail_candidates", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_inline_only_message_is_an_attachment_candidate(bw):
    assert bw._mail_needs_attachments({"hasAttachments": False, "body": {"content": '<img src="cid:logo">'}})
    assert bw._mail_needs_attachments({"hasAttachments": True, "body": {"content": "plain"}})
    assert not bw._mail_needs_attachments({"hasAttachments": False, "body": {"content": "plain"}})
    assert not bw._mail_needs_attachments({})


def test_streaming_candidate_filter_keeps_inline_only_messages(bw):
    rows = [("EMAIL", "a", "x", {"raw": {"hasAttachments": False, "body": {"content": "cid:img1"}}}),
            ("EMAIL", "b", "y", {"raw": {"hasAttachments": True}}),
            ("EMAIL", "c", "z", {"raw": {"hasAttachments": False, "body": {"content": "nothing"}}}),
            ("EMAIL", "d", "w", {})]
    assert [t[1] for t in bw._mail_attachment_candidates(rows)] == ["a", "b"]


def test_false_flag_embedded_item_survives_listing_and_resume(bw):
    from shared.mail_raw import note_expanded_attachments, slim_raw, matches_expanded_attachments
    msg = {"id": "m", "hasAttachments": False, "attachments": [{"id": "inner"}]}
    note_expanded_attachments(msg)
    assert msg["hasAttachments"] is False
    assert "attachments" not in msg
    durable = slim_raw(msg)
    assert bw._mail_needs_attachments(durable)
    assert matches_expanded_attachments(durable, [{"id": "inner"}])
    assert not matches_expanded_attachments(durable, [{"id": "different"}])
    assert not matches_expanded_attachments(durable, [])


def test_attachment_metadata_only_and_zero_extra_reads_for_empty_list(bw):
    from shared.mail_raw import note_expanded_attachments
    assert bw.mail_delta_initial_params('id,subject')["$expand"] == "attachments($select=id)"
    msg = {"id": "m", "hasAttachments": False, "attachments": []}
    note_expanded_attachments(msg)
    assert not bw._mail_needs_attachments(msg)


@pytest.mark.parametrize("page", [{}, {"attachments": None}, {"attachments": {}}])
def test_opaque_old_delta_must_check_missing_attachment_list(bw, page):
    from shared.mail_raw import note_expanded_attachments, matches_expanded_attachments
    msg = {"id": "m", "hasAttachments": False, **page}
    note_expanded_attachments(msg)
    assert bw._mail_needs_attachments(msg)
    assert matches_expanded_attachments(msg, [])
    assert matches_expanded_attachments(msg, [{"id": "hidden"}])


def test_continuation_keeps_known_ids_and_rejects_duplicate_list(bw):
    from shared.mail_raw import note_expanded_attachments, matches_expanded_attachments
    msg = {"id": "m", "hasAttachments": False, "attachments": [{"id": "first"}],
           "attachments@odata.nextLink": "more"}
    note_expanded_attachments(msg)
    assert not matches_expanded_attachments(msg, [{"id": "first"}, {"id": "first"}])
    assert matches_expanded_attachments(msg, [{"id": "first"}, {"id": "second"}])


@pytest.mark.asyncio
async def test_embedded_item_uses_direct_mime_even_with_stale_inline_bytes():
    from shared.mail_raw import listed_attachment_bytes, mail_attachment_fields

    async def unexpected(*args):
        pytest.fail("an embedded email needs its own MIME read")

    attached = {"id": "fwd", "@odata.type": "#microsoft.graph.itemAttachment",
                "name": "attached.EML", "contentBytes": "e30="}
    assert mail_attachment_fields(attached, reused=object()) == (
        "#microsoft.graph.fileAttachment", "attached.EML", "message/rfc822", {"item_attachment": True}, None)
    assert await listed_attachment_bytes(attached, "mail", unexpected, 1024) is None


@pytest.mark.asyncio
async def test_invalid_inline_base64_is_retrieved_again():
    from shared.mail_raw import listed_attachment_bytes

    async def read_small(mid, aid, size):
        assert (mid, aid, size) == ("mail", "file", 4)
        return b"good"

    att = {"id": "file", "contentBytes": "Y!mFk", "size": 4}
    assert await listed_attachment_bytes(att, "mail", read_small, 1024) == b"good"
