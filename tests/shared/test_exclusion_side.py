"""Whose side a recorded gap is on: every reason the code can write has one, and nobody is blamed without Microsoft's answer."""
import re
from pathlib import Path

import pytest

from shared.exclusion_side import (BACKUP, MICROSOFT, NONE, SIDES, TENANT, UNCLASSIFIED, by_unit, chat_gap_side, chat_gap_text,
                                   count_key, exclusion_side, reason_label, summary_sentence)

ROOT = Path(__file__).resolve().parents[2]


def _source(*paths):
    return "\n".join((ROOT / p).read_text() for p in paths)


def _written_keys():
    """Every reason key in the writers' source, as they store it."""
    from shared.archive_capture import _NOTED_REASON
    from shared.chat_catalogue_identity import _EXCLUSION_REASONS
    worker, archive = _source("workers/backup-worker/main.py"), _source("shared/archive_capture.py", "workers/backup-worker/archive_backup.py")
    mail = set(re.findall(r'skip_why = f?"(\w+)', worker)) | set(re.findall(r'self\.skipped\[[^\]]+\]+ = "(\w+)"', worker))
    mail |= set(re.findall(r'(?:"attachment_list_404" if .*?\n\s+else )"(\w+)"', worker)) | {"attachment_list_404"}
    folders = set(re.findall(r'kind="([a-z_]+)"', worker)) | set(re.findall(r'f"(hidden_folder_refused_)', worker))
    gaps = set(re.findall(r"gap_kind = '\w+', '(\w+)'|gap_kind='(\w+)'|fail_items\([^\n]*'(\w+)'\)|(?<!row\.)gap_kind,?'?,? ?'(\w+)'", archive))
    gaps = {k for found in gaps for k in found if k}
    parts = set(re.findall(r'"(part_\w+)', _source("shared/capture_gaps.py")))
    assert len(mail) >= 5 and len(gaps) >= 12 and len(_EXCLUSION_REASONS) >= 8 and len(parts) >= 2, (mail, gaps, parts)   # the patterns still find them
    return {*_EXCLUSION_REASONS, *_NOTED_REASON, *mail, *folders, *gaps, *parts}


def test_every_reason_the_code_can_write_has_a_side_and_a_label():
    for key in sorted(_written_keys()):
        key += "403" if key.endswith("_") else ""
        side = exclusion_side(key, status=404, code="notFound")
        assert side in SIDES and side != UNCLASSIFIED, key
        assert f"({key})" not in reason_label(key), key   # the wording of an unknown reason


@pytest.mark.parametrize("key, status, code, side", [
    ("repeated_refusal", 423, "notAllowed", MICROSOFT), ("app_content_denied", 403, "accessDenied", MICROSOFT),
    ("hidden_folder_refused_403", None, None, MICROSOFT), ("mime_refused_403", None, None, MICROSOFT),
    ("archive_folder_gone", 404, None, MICROSOFT), ("archive_count_gap", None, None, MICROSOFT), ("chat_refused", None, None, MICROSOFT),
    ("export_item_error:ItemNotFound", None, None, MICROSOFT),
    ("onedrive_locked", 423, "notAllowed", TENANT), ("onedrive_owner_left", 423, None, TENANT), ("site_locked", 423, None, TENANT),
    ("loop_component", 403, "accessDenied", TENANT), ("loop_kept", 403, "accessDenied", TENANT), ("no_mailbox", 404, "MailboxNotEnabledForRESTAPI", TENANT),
    ("picture_gone", 404, "NotFound", MICROSOFT), ("picture_gone", 410, None, MICROSOFT),
    ("sharepoint_page", 400, "invalidRequest", NONE), ("external_reference", None, None, NONE), ("not_found", 404, "itemNotFound", NONE),
    ("teams_compliance_copies", None, None, NONE), ("source_gone_404", None, None, NONE), ("link_kept", None, None, NONE),
    ("group_attachments_left", None, None, BACKUP), ("upload_failed", None, None, BACKUP), ("chat_incomplete", None, None, BACKUP),
    ("part_not_read_403", None, None, MICROSOFT), ("part_not_read_400", None, None, UNCLASSIFIED), ("part_not_read", None, None, UNCLASSIFIED),
    ("part_not_read_503", None, None, BACKUP), ("part_not_read_401", None, None, BACKUP), ("part_unfinished", None, None, BACKUP),
])
def test_sides(key, status, code, side):
    assert exclusion_side(key, status, code) == side


@pytest.mark.parametrize("key", ["repeated_refusal", "app_content_denied", "onedrive_locked", "loop_component", "no_mailbox",
                                 "archive_folder_gone", "group_attachment_refused", "not_found", "picture_gone"])
def test_nobody_is_blamed_without_microsofts_answer(key):
    assert exclusion_side(key) == UNCLASSIFIED
    assert exclusion_side(key, 400, "invalidRequest") == UNCLASSIFIED   # a request Microsoft calls malformed may be ours
    for transient in (401, 408, 429, 500, 503):
        assert exclusion_side(key, transient) == BACKUP
    assert exclusion_side("export_item_error:ErrorServerBusy") == BACKUP


def test_the_same_answer_without_a_proven_cause_is_not_called_a_refusal():
    from shared.chat_catalogue_identity import exclusion_text
    said = summary_sentence({"unclassified|file|repeated_refusal": 8}) + exclusion_text({"reason": "repeated_refusal", "http_status": "400"})
    assert "refus" not in said and "the same answer from Microsoft" in said and "the cause is not proven" in said
    assert "Microsoft refused" in summary_sentence({"microsoft|file|repeated_refusal": 8})
    assert exclusion_text({"reason": "repeated_refusal", "http_status": 403}).startswith("Microsoft refused")


def test_unknown_reasons_are_unclassified_and_owed_work_is_ours():
    assert exclusion_side("something_new", 403, "accessDenied") == exclusion_side(None) == exclusion_side("") == UNCLASSIFIED
    assert exclusion_side("something_new", owed=True) == BACKUP       # a failed part of this run, read again by the next one
    assert exclusion_side("something_new", 404, owed=True) == MICROSOFT and exclusion_side("something_new", 503, owed=True) == BACKUP
    assert exclusion_side("something_new", 400, owed=True) == UNCLASSIFIED
    assert "something_new" in reason_label("something_new")


@pytest.mark.parametrize("reason, side", [
    ("attachments unresolved: 8 (423 notAllowed ×8)", MICROSOFT), ("attachments unresolved: 2 (423 notAllowed, 500)", BACKUP),
    ("attachments unresolved: 1 (423 notAllowed); changed during capture (1 conflicts)", BACKUP),
    ("attachments unresolved: 1 (sharePointCertificateNotConfigured)", TENANT),
    ("attachments unresolved: 3 (sharePointTokenUnavailable ×3)", TENANT), ("attachments unresolved: 1 (400 invalidRequest)", UNCLASSIFIED),
    ("message enumeration incomplete (429)", BACKUP), (None, BACKUP)])
def test_an_unfinished_chat_is_microsofts_only_when_every_open_file_is(reason, side):
    assert chat_gap_side(reason) == side


MISSING = "attachments unresolved: 2 (sharePointCertificateNotConfigured ×2)"
REJECTED = MISSING.replace("sharePointCertificateNotConfigured", "sharePointTokenUnavailable")


@pytest.mark.parametrize("answered", [False, True])
def test_a_certificate_problem_is_always_named(answered):
    """A customer's certificate was rejected in June: "the next backup reads it again" would have hidden it."""
    missing, rejected = chat_gap_text(MISSING, answered), chat_gap_text(REJECTED, answered)
    assert "the backup app has none" in missing and "administrator has to add it" in missing
    assert "Microsoft did not accept" in rejected and "check the certificate on the app registration" in rejected
    assert all(text.endswith("the next backup then finishes the chat.") for text in (missing, rejected))
    for other in ("400 invalidRequest", "423 notAllowed", "503 serviceNotAvailable"):
        rest = chat_gap_text(f"attachments unresolved: 1 ({other})", answered)
        for alone in (MISSING, REJECTED):
            mixed = chat_gap_text(alone.replace(": 2", ": 3").replace(")", f", {other})"), answered)
            assert mixed.endswith(" " + rest) and "ertificate" in mixed and "finishes the chat" not in mixed


def test_the_sentence_never_adds_files_to_folders():
    counts = {count_key("microsoft", "repeated_refusal"): 8, count_key("microsoft", "archive_folder_gone"): 2,
              count_key("tenant", "onedrive_locked"): 1, count_key("none", "sharepoint_page"): 24}
    assert by_unit(counts) == {"microsoft": {"file": 8, "folder": 2}, "tenant": {"file": 1}, "none": {"link": 24}}
    assert summary_sentence(counts) == (
        "Missing or incomplete in this backup: 8 files and 2 folders refused or limited by Microsoft; 1 file held back by a condition in the Microsoft 365 "
        "tenant that an administrator can change. Most: 8 files Microsoft refused on every backup. Not counted: 24 links with nothing "
        "to back up.")
    assert summary_sentence({count_key("none", "sharepoint_page"): 24}).startswith("Nothing is missing. 24 links ")
    assert summary_sentence({}) is None


def test_every_side_has_a_sentence_for_an_unfinished_chat():
    assert len({chat_gap_text(reason) for reason in ("attachments unresolved: 1 (423 notAllowed)", MISSING, REJECTED,
                                                     "attachments unresolved: 1 (400 invalidRequest)", None)}) == 5


@pytest.mark.parametrize("reason, side", [
    ("something odd", UNCLASSIFIED), ("attachments unresolved: 1 (ReadError)", UNCLASSIFIED), ("items unresolved: 500", UNCLASSIFIED),
    ("attachments unresolved: 8 (423 notAllowed ×8)", MICROSOFT), ("attachments unresolved: 1 (503 generalException)", BACKUP),
    ("message enumeration incomplete (500)", BACKUP), ("changed during capture (1 conflicts)", BACKUP),
])
def test_an_answer_kept_in_full_is_nobodys_fault_yet_unless_its_status_says_so(reason, side):
    assert chat_gap_side(reason, answered=True) == side
    assert exclusion_side("a_new_gap", 403, owed=True, answered=True) == MICROSOFT and exclusion_side("a_new_gap", 503, owed=True, answered=True) == BACKUP
    assert exclusion_side("a_new_gap", owed=True, answered=True) == UNCLASSIFIED and exclusion_side("upload_failed", owed=True, answered=True) == BACKUP
