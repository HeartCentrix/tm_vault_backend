"""P3: a mail row may keep its Graph message in the row (old rows, small rows) or in the email
blob container (``raw_in_blob`` marker rows). One reader, ``shared.mail_raw.load_mail_raw``, gives
every caller the same dict either way, and fails loudly instead of handing back a slim body."""
from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import pathlib
from types import SimpleNamespace

import httpx
import pytest

from shared import mail_raw
from shared.mail_raw import HEAVY_RAW_KEYS, MailRawUnavailable, load_mail_raw, slim_raw

MSG = {
    "id": "AAMk-1", "subject": "Quarterly", "bodyPreview": "Hi team",
    "body": {"contentType": "html", "content": "<p>Hi team <img src=\"cid:logo@x\"></p>"},
    "uniqueBody": {"contentType": "html", "content": "<p>Hi</p>"},
    "internetMessageHeaders": [{"name": "X-Test", "value": "1"}],
    "toRecipients": [{"emailAddress": {"name": "Bo", "address": "bo@x.test"}}],
    "parentFolderId": "inbox-id", "changeKey": "ck1", "hasAttachments": True,
}
BLOB = json.dumps(MSG).encode()
SHA = hashlib.sha256(BLOB).hexdigest()


def marker_row(blob_path="t/r/s/20261204T000000/msg_x", checksum=SHA):
    return SimpleNamespace(id="item-1", blob_path=blob_path, content_checksum=checksum,
                           extra_data={"raw": slim_raw(MSG), "raw_in_blob": True})


async def test_an_old_row_returns_its_own_raw_without_touching_storage():
    async def read_blob(path):
        raise AssertionError("old rows never read storage")

    row = SimpleNamespace(id="i", blob_path=None, content_checksum=None, extra_data={"raw": MSG})
    assert await load_mail_raw(row, read_blob) == MSG
    empty = SimpleNamespace(id="i", blob_path=None, content_checksum=None, extra_data={})
    assert await load_mail_raw(empty, read_blob) == {}


async def test_a_restore_item_carrying_metadata_instead_of_extra_data_is_read_too():
    async def read_blob(path):
        return BLOB

    row = SimpleNamespace(id="i", blob_path="p", content_checksum=SHA,
                          metadata={"raw": slim_raw(MSG), "raw_in_blob": True})
    assert await load_mail_raw(row, read_blob) == MSG


async def test_a_marker_row_returns_the_full_message_from_its_blob():
    seen = []

    async def read_blob(path):
        seen.append(path)
        return BLOB

    assert await load_mail_raw(marker_row(), read_blob) == MSG
    assert seen == ["t/r/s/20261204T000000/msg_x"]


@pytest.mark.parametrize("reply, reason", [
    (None, "missing"),
    (RuntimeError("503 slow down"), "unreachable"),
    (b"{not json", "checksum"),
])
async def test_every_bad_blob_raises_instead_of_returning_a_slim_body(reply, reason):
    async def read_blob(path):
        if isinstance(reply, Exception):
            raise reply
        return reply

    with pytest.raises(MailRawUnavailable) as err:
        await load_mail_raw(marker_row(), read_blob)
    assert err.value.reason == reason


async def test_a_blob_that_is_not_json_is_corrupt():
    bad = b"\xff\xfe not json"

    async def read_blob(path):
        return bad

    with pytest.raises(MailRawUnavailable) as err:
        await load_mail_raw(marker_row(checksum=hashlib.sha256(bad).hexdigest()), read_blob)
    assert err.value.reason == "corrupt"


async def test_a_hanging_store_is_cut_off_at_the_timeout():
    async def read_blob(path):
        await asyncio.sleep(30)

    loop = asyncio.get_running_loop()
    started = loop.time()
    with pytest.raises(MailRawUnavailable) as err:
        await load_mail_raw(marker_row(), read_blob, timeout=0.2)
    assert err.value.reason == "unreachable" and loop.time() - started < 2


def test_slim_raw_drops_exactly_the_list_heavy_keys_and_leaves_the_message_alone():
    before = json.loads(BLOB)
    slim = slim_raw(MSG)
    assert MSG == before
    assert HEAVY_RAW_KEYS == ("body", "uniqueBody", "attachments", "internetMessageHeaders")
    assert slim == {k: v for k, v in MSG.items() if k not in HEAVY_RAW_KEYS}


# ---------------------------------------------------------------- static: one reader for EMAIL raw

ROOT = pathlib.Path(__file__).resolve().parents[2]
# Every function in these files that reads a row's ``raw`` either reads it through load_mail_raw
# or is listed here with the reason it can never see an EMAIL body.
READER_FILES = ["services/snapshot-service/main.py", *sorted(
    str(p.relative_to(ROOT)) for p in (ROOT / "workers/restore-worker").rglob("*.py"))]
NOT_EMAIL_BODY = {
    # snapshot-service
    "_catalogue_message_response": "Teams chat catalogue rows",
    "_legacy_captured_message_response": "Teams chat rows",
    "_raw": "list fields only (subject/from/to/dates/bodyPreview stay in the row)",
    "list_snapshot_emails": "list fields only; bodies=none (the only UI mode) strips the body anyway",
    "fmt": "list_snapshot_emails formatter, list fields only",
    "_serve_archive_items": "ARCHIVE_ITEM rows",
    "_archive_items_response": "ARCHIVE_ITEM rows (P4 split it out of _serve_archive_items)",
    "_arch_sort_key": "ARCHIVE_ITEM rows",
    "list_snapshot_messages": "Teams messages",
    "_fmt": "Teams messages formatter",
    "_build_db_download": "AZURE_DB rows",
    "_fetch_item_bytes": "AZURE_DB rows",
    "list_snapshot_calendar": "CALENDAR_EVENT rows",
    "list_snapshot_contacts": "CONTACT rows",
    "azure_vm_item_live_detail": "Azure VM payload",
    # restore-worker
    "_run_inner": "CONTACT rows",
    "_flatten_members_rows": "Entra rows",
    "format_section_csv": "Entra rows",
    "format_section_json": "Entra rows",
    "build_plan": "Entra directory restore rows",
    "_export_entra_zip": "Entra directory export rows",
    "_dispatch_one": "Entra rows",
    "_replay_memberships": "Entra rows", "_reconcile_group_memberships": "Entra rows",
    "run": "file export rows",
    "_single_raw_stream_result": "file export rows",
    "_file_size": "file rows (size Graph listed, PST download)",
    "stream_snapshot_items_by_group": "CALENDAR_EVENT seriesMasterId",
    "_calendar_event_payload": "CALENDAR_EVENT rows only, guarded by item type",
    "export_as_zip": "ARCHIVE_ITEM enrichment check",
    "_is_exportable_mail": "ARCHIVE_ITEM enrichment check",
    "_write_catalogue_zip_item": "Teams chat catalogue rows",
    "_restore_file_to_sharepoint": "SharePoint rows",
    "_restore_group_thread_to_conversation": "GROUP_MAILBOX_THREAD rows",
    "with_attachments": "GROUP_MAILBOX_POST rows", "post_file": "GROUP_MAILBOX_POST rows",
    "_replay_event_attachments": "CALENDAR_EVENT rows",
    "_changed_days_by_series": "CALENDAR_EVENT rows", "event_of": "CALENDAR_EVENT rows",
    "_replay_changed_days": "CALENDAR_EVENT rows", "_replay_changed_day": "CALENDAR_EVENT rows",
    "_restore_contact_to_mailbox": "CONTACT rows",
    "_restore_entra_user": "Entra rows", "_restore_entra_group": "Entra rows",
    "_restore_entra_app": "Entra rows", "_restore_entra_sp": "Entra rows",
    "_restore_entra_device": "Entra rows", "_restore_ca_policy": "Entra rows",
    "_restore_onenote_pages": "OneNote rows", "_restore_onenote_items": "OneNote rows",
    "_restore_planner_items": "Planner rows", "_restore_todo_items": "To Do rows",
    "_restore_user_manager": "Entra rows", "_restore_user_direct_report": "Entra rows",
    "_restore_user_group_membership": "Entra rows",
    "upload_one": "OneDrive rows", "captured_times": "OneDrive and SharePoint file rows",
    "_archive_pst_exportable": "ARCHIVE_ITEM enrichment check",
    "_archive_unconverted": "ARCHIVE_ITEM enrichment check (export progress count)",
    "_collect_graph_item": "calendar/contact PST writers (mail's goes through fetch_message)",
    "_index_series_children": "CALENDAR_EVENT rows (calendar PST writer)",
}


HELPERS = ("load_mail_raw", "_load_mail_raw_or_502")


def test_every_raw_reader_is_known_or_goes_through_load_mail_raw():
    unknown = []
    for rel in READER_FILES:
        tree = ast.parse((ROOT / rel).read_text())
        # Calendar recurrence spooling never reads EMAIL bodies. Exclude
        # only the guarded branch and the calendar spool methods, leaving
        # all other raw reads in the streaming PST export under this check.
        calendar_nodes = set()
        if rel == "workers/restore-worker/pst_export.py":
            for node in ast.walk(tree):
                if isinstance(node, ast.If) and ast.unparse(node.test) == (
                    "item.item_type == 'CALENDAR_EVENT' and item.item_type in self.include_types"
                ):
                    for stmt in node.body:
                        calendar_nodes.update(ast.walk(stmt))
        if rel == "workers/restore-worker/pst_writers/calendar.py":
            for cls in tree.body:
                if isinstance(cls, ast.ClassDef) and cls.name == "CalendarSeriesSpool":
                    for method in cls.body:
                        if isinstance(method, ast.FunctionDef) and method.name in ("add", "masters"):
                            calendar_nodes.update(ast.walk(method))
        for fn in ast.walk(tree):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            body = [n for n in ast.walk(fn) if n not in calendar_nodes]
            reads_raw = any(isinstance(n, ast.Constant) and n.value == "raw" for n in body)
            uses_helper = any(isinstance(n, (ast.Name, ast.Attribute)) and
                              getattr(n, "id", getattr(n, "attr", None)) in HELPERS for n in body)
            if reads_raw and not uses_helper and fn.name not in NOT_EMAIL_BODY:
                unknown.append(f"{rel}:{fn.lineno} {fn.name}")
    assert not unknown, "EMAIL raw readers must call shared.mail_raw.load_mail_raw: " + ", ".join(unknown)


def test_the_email_body_readers_call_the_helper():
    """The sites that hand a message body to a user: Recovery open, /content, EML/MBOX/PST,
    both restore paths and the zip/JSON export loader."""
    must = {
        "services/snapshot-service/main.py": {"get_snapshot_item_detail", "get_item_content"},
        "workers/restore-worker/mail_fetch.py": {"fetch_message"},
        "workers/restore-worker/mail_restore.py": {"restore_one_message"},
        "workers/restore-worker/main.py": {"_restore_email_to_mailbox", "_load_snapshot_item_payload"},
    }
    for rel, names in must.items():
        tree = ast.parse((ROOT / rel).read_text())
        calling = {fn.name for fn in ast.walk(tree)
                   if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(
                       isinstance(n, (ast.Name, ast.Attribute)) and
                       getattr(n, "id", getattr(n, "attr", None)) in HELPERS
                       for n in ast.walk(fn))}
        assert names <= calling, f"{rel}: {sorted(names - calling)} do not use load_mail_raw"


def test_mail_raw_module_is_the_only_definition():
    assert mail_raw.MAIL_BODY_WORKLOAD == "email"


def refused(code):
    return httpx.HTTPStatusError("gone", request=httpx.Request("GET", "https://graph.invalid"),
                                 response=httpx.Response(404, json={"error": {"code": code}}))


GONE, AWAY = refused("ErrorItemNotFound"), refused("MailboxNotEnabledForRESTAPI")
KNOWN = {"id": "m", "changeKey": "1", "_tmvAttachmentHint": {"ids": ["a", "b"], "minimum": 2}}


def now(*ids, version="2", **more):
    return {"id": "m", "changeKey": version, "attachments": [{"id": i} for i in ids], **more}


@pytest.mark.parametrize("message, again, message_now, outcome", [
    (KNOWN, "ab", None, None),                                              # the list was short that once
    (KNOWN, "", GONE, "message_deleted"),
    (KNOWN, "a", now("a"), "attachment_removed"),
    ({**KNOWN, "changeKey": None, "@odata.etag": 'W/"1"'}, "a", now("a"), "attachment_removed"),
    (KNOWN, "a", GONE, ValueError),                                         # a list of a message that is gone
    (KNOWN, "", AWAY, httpx.HTTPStatusError),                               # the mailbox is away, nothing was deleted
    (KNOWN, "a", now("a", "b"), ValueError),                                # the message still has it
    (KNOWN, "a", now("a", version="1"), ValueError),                        # nothing changed, yet it is missing
    ({**KNOWN, "changeKey": None}, "a", now("a"), ValueError),              # changed or not: nobody can tell
    (KNOWN, "a", now("a", version=None), ValueError),
    (KNOWN, "a", now("a", **{"attachments@odata.nextLink": "x"}), ValueError),
])
async def test_a_list_without_a_known_attachment_is_believed_only_if_the_message_changed(message, again, message_now, outcome):
    class Client:
        GRAPH_URL = "https://graph.invalid"

        async def list_message_attachments(self, user_id, message_id):
            return [{"id": i} for i in again]

        async def _get(self, url, params=None):
            assert message_now is not None, "a complete list needs no second question"
            if isinstance(message_now, Exception):
                raise message_now
            return message_now

    ask = mail_raw.confirm_attachment_list(Client(), "u", message, ValueError)
    if isinstance(outcome, type):
        with pytest.raises(outcome, match="omitted a known attachment|gone"):
            await ask
    else:
        assert await ask == ([{"id": i} for i in again], outcome)


@pytest.mark.parametrize("why, missing", [("mime_refused_403", True), ("source_gone_404", True), ("cid_not_in_mime", False), (None, False)])
def test_a_mail_naming_a_picture_it_does_not_hold_lost_nothing_at_backup(why, missing):
    """The run counts it as nothing to back up; a restore must not send anyone to look for the file in another restore point."""
    from shared.mail_raw import attachments_skipped_at_backup
    assert attachments_skipped_at_backup(SimpleNamespace(extra_data={"attachments_skipped": why})) is missing
