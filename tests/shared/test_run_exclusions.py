"""What the Activity API says a run left out, and why: snapshot_issue_details, the Activity rows, restore outcomes."""
import json
from types import SimpleNamespace

import httpx
import pytest

from shared.batch_rollup import (ISSUE_LIST_CAP, _issue_of, exclusion_counts, left_out_counts, run_summary,
                                 snapshot_issue_details)
from shared.capture_gaps import CaptureGaps
from shared.chat_catalogue_identity import EXCLUSION_EXAMPLES
from shared.exclusion_side import SIDES
from shared.job_outcome import job_outcome


def _files(*scopes, count=3, **issue):
    return snapshot_issue_details({"source_exclusions": count, "chats": list(scopes), **issue}, None)["chatSourceExclusions"]


def test_a_cause_the_api_never_heard_of_is_passed_through_with_all_it_carries():
    total = {"reason": "brand_new", "http_status": "423", "code": "notAllowed", "host": "sharepoint_my", "sub_reason": "deleted",
             "inner_code": "resourceLocked", "site": "https://x-my.example/personal/jane", "owner": "jane@x.example", "files": 4,
             "chats": 2, "first_seen": "2026-12-22T19:01:28+00:00", "last_asked": "2026-12-25T03:00:11+00:00", "times_asked": 7,
             "later_field": "kept too"}
    shown = _files({"excluded_totals": [total]}, count=4)
    assert shown["reasons"] == [{
        "reason": "brand_new", "subReason": "deleted", "httpStatus": 423, "code": "notAllowed", "innerCode": "resourceLocked",
        "host": "sharepoint_my", "site": "https://x-my.example/personal/jane", "owner": "jane@x.example", "files": 4, "chats": 2,
        "firstSeenAt": "2026-12-22T19:01:28+00:00", "lastAskedAt": "2026-12-25T03:00:11+00:00", "timesAsked": 7,
        "laterField": "kept too", "side": "unclassified", "examples": []}]
    assert shown["reasonsTotal"] == 1


def _chat(cid, reasons, names=(), examples=None):
    return {"chat_id": cid, "reasons": reasons, "names": list(names), **({"examples": examples} if examples else {})}


def test_file_names_are_given_per_reason():
    page, locked = "made_up_page|400|invalidRequest|sharepoint", "made_up_lock|423|notAllowed|sharepoint_my||resourceLocked|https://a|jane"
    shown = _files({"excluded_count": 2, "names": {"c1": "Project"}, "excluded": [
        _chat("c1", {page: 2, locked: 1}, ["Home.aspx", "plan.docx"], {page: ["Home.aspx"], locked: ["plan.docx"]}),
        _chat("c2", {page: 1}, ["News.aspx"])]}, count=4)
    by_reason = {r["reason"]: r for r in shown["reasons"]}
    assert by_reason["made_up_page"] == {
        "reason": "made_up_page", "side": "unclassified", "httpStatus": 400, "code": "invalidRequest", "host": "sharepoint", "files": 3, "chats": 2,
        "examples": [{"chatId": "c1", "name": "Project", "count": 2, "files": ["Home.aspx"]},
                     {"chatId": "c2", "name": None, "count": 1, "files": ["News.aspx"]}]}
    assert by_reason["made_up_lock"]["innerCode"] == "resourceLocked" and by_reason["made_up_lock"]["owner"] == "jane"
    assert by_reason["made_up_lock"]["examples"] == [{"chatId": "c1", "name": "Project", "count": 1, "files": ["plan.docx"]}]
    first = {r["reason"]: r for r in shown["chats"][0]["reasons"]}
    assert first["made_up_lock"]["examples"] == ["plan.docx"] and shown["chats"][0]["examples"] == ["Home.aspx", "plan.docx"]
    assert [r["reason"] for r in shown["reasons"]] == ["made_up_page", "made_up_lock"]   # most files first


def test_names_an_older_build_kept_per_chat_are_not_guessed_onto_a_reason():
    shown = _files({"excluded": [_chat("c1", {"not_found|404|itemNotFound|sharepoint": 1, "malware|400|x|sharepoint": 1}, ["a.txt"])]}, count=2)
    assert all("examples" not in r for r in shown["chats"][0]["reasons"]) and shown["chats"][0]["examples"] == ["a.txt"]
    assert [r["examples"][0]["files"] for r in shown["reasons"]] == [[], []]
    assert all(r["text"] for r in shown["reasons"])   # reasons this build knows come with the sentence an export writes


def test_counts_are_true_counts_not_the_page_size():
    many = [_chat(f"c{i:03}", {"not_found|404|itemNotFound|sharepoint": 1}, [f"{i}.txt"]) for i in range(ISSUE_LIST_CAP)]
    shown = _files({"excluded": many, "excluded_count": 812, "excluded_totals": [
        {"reason": "not_found", "http_status": "404", "code": "itemNotFound", "host": "sharepoint", "files": 900, "chats": 812}]}, count=900)
    assert (shown["chatsTotal"], len(shown["chats"])) == (812, ISSUE_LIST_CAP) and "chatsTotalAtLeast" not in shown
    assert (shown["reasons"][0]["files"], shown["reasons"][0]["chats"], len(shown["reasons"][0]["examples"])) == (900, 812, EXCLUSION_EXAMPLES)
    # A record of an older build stopped at 50 chats and kept no count: said so, and no per-reason sums made up from a part.
    old = _files({"excluded": many}, count=900)
    assert (old["chatsTotal"], old["chatsTotalAtLeast"]) == (ISSUE_LIST_CAP, True) and "reasons" not in old


def test_the_parts_of_a_split_backup_all_describe_the_whole_and_are_not_added_up():
    entry = _chat("c1", {"not_found|404|itemNotFound|sharepoint": 2}, ["a.txt"])
    total = {"reason": "not_found", "http_status": "404", "code": "itemNotFound", "host": "sharepoint"}
    shown = _files({"excluded": [entry], "excluded_count": 1, "excluded_totals": [{**total, "files": 2, "chats": 1}]},
                   {"excluded": [entry, _chat("c2", {"not_found|404|itemNotFound|sharepoint": 1}, ["b.txt"])], "excluded_count": 2,
                    "excluded_totals": [{**total, "files": 3, "chats": 2}]})
    assert (shown["chatsTotal"], len(shown["chats"])) == (2, 2)
    assert [(r["files"], r["chats"]) for r in shown["reasons"]] == [(3, 2)]


def test_chats_microsoft_refused_and_chats_of_another_organization_are_named():
    gaps = snapshot_issue_details({"chats": [{"inaccessible": [{"chat_id": "r1", "reason": "refused (403 Forbidden)"}], "fallback": ["f1"],
        "external": ["x1", "x2"], "external_count": 70, "names": {"r1": "Refused", "x1": "Vendor"}}]}, None)["chatGaps"]
    assert gaps["inaccessible"] == [{"chatId": "r1", "name": "Refused", "reason": "refused (403 Forbidden)", "side": "microsoft"}]
    assert (gaps["incompleteCount"], gaps["incomplete"], gaps["exportFallbackTotal"]) == (0, [], 1)
    assert [(c["chatId"], c["name"]) for c in gaps["externalTenant"]] == [("x1", "Vendor"), ("x2", None)]
    assert gaps["externalTenantTotal"] == 70 and "organization" in gaps["externalTenant"][0]["reason"]


def _rows(key, issue):
    rows = snapshot_issue_details(issue, None)[key]
    assert all(set(r) >= {"kind", "side", "reason", "count", "httpStatus", "code", "missing", "paths", "examples"} for r in rows)
    return {r["kind"]: r for r in rows}


def test_link_attachments_are_listed_kept_or_not():
    rows = _rows("attachmentLinks", {"attachment_links": {"stored": 9, "mail gone": 2, "refused 403": 1, "no link": 1, "left": 0}})
    assert set(rows) == {"link_kept", "link_mail_gone", "link_refused_403", "link_no_link"}
    assert (rows["link_kept"]["count"], rows["link_kept"]["missing"]) == (9, 0)
    assert (rows["link_refused_403"]["count"], rows["link_refused_403"]["missing"], rows["link_refused_403"]["httpStatus"]) == (1, 1, 403)
    assert rows["link_mail_gone"]["httpStatus"] is None
    assert "attachmentLinks" not in snapshot_issue_details({"attachment_links": {"left": 0}}, None)


def test_group_post_attachments_microsoft_refused_are_listed_by_answer():
    rows = _rows("groupPostAttachments", {"group_post_attachments": {"stored": 4, "left": 3, "refused_count": 2, "refused": [
        "a (1).pdf (HTTP 404)", "thread 'Plans' (HTTP 403)"]}})
    assert {k: (r["count"], r["httpStatus"], r["side"], r["examples"]) for k, r in rows.items()} == {
        "group_attachment_refused_404": (1, 404, "microsoft", ["a (1).pdf"]), "group_attachment_refused_403": (1, 403, "microsoft", ["thread 'Plans'"]),
        "group_attachments_left": (3, None, "backup", [])}
    many = _rows("groupPostAttachments", {"group_post_attachments": {"refused_count": 61, "refused": [f"{i}.pdf (HTTP 404)" for i in range(50)]}})
    assert (many["group_attachment_refused_404"]["count"], len(many["group_attachment_refused_404"]["examples"])) == (61, EXCLUSION_EXAMPLES)
    old = _rows("groupPostAttachments", {"group_post_attachments": {"stored": 0, "left": 0, "refused": ["a.pdf"]}})
    old = old["group_attachment_refused"]
    assert (old["count"], old["examples"], old["side"]) == (1, ["a.pdf"], "unclassified")   # no answer was kept
    assert "groupPostAttachments" not in snapshot_issue_details({"group_post_attachments": {"stored": 4, "left": 0, "refused": []}}, None)


def test_no_mailbox_is_said_with_microsofts_answer():
    text = "No Exchange Online mailbox (Microsoft 404 MailboxNotEnabledForRESTAPI)"
    row = _rows("noMailbox", {"no_mailbox": text})["no_mailbox"]
    assert (row["reason"], row["count"], row["httpStatus"], row["code"]) == (text, 1, 404, "MailboxNotEnabledForRESTAPI")


def test_archive_items_name_microsofts_code_and_folders():
    row = _rows("archiveItemErrors", {
        "archive_items": [{"kind": "export_item_error:ItemNotFound", "code": "ItemNotFound", "inner_code": "X", "items": 7, "waited_s": 0.0}],
        "archive": {"items": [{"kind": "export_item_error:ItemNotFound", "count": 7, "top_paths": [{"path": "Inbox", "count": 7}]}], "folders": []},
    })["export_item_error:ItemNotFound"]
    assert (row["count"], row["missing"], row["code"], row["innerCode"], row["paths"]) == (7, 7, "ItemNotFound", "X", ["Inbox"])


def _refusal(status):
    request = httpx.Request("GET", "https://graph.example/onenote")
    return httpx.HTTPStatusError("no", request=request, response=httpx.Response(status, request=request))


def test_unread_parts_of_a_notebook_or_workspace_are_named_with_their_side():
    """Microsoft's refusal is recorded and the run stays as it is; only what failed on our side or for now is owed."""
    gaps = CaptureGaps()
    assert gaps.note() == {} and gaps.owed == 0
    for name in ("Section A", "Section B"):
        gaps.add(name, _refusal(403), ref=ERROR["id"])
    gaps.add("Report", ValueError("definition has no parts"))
    assert gaps.owed == 0
    gaps.add("Page C", _refusal(503))
    gaps.add("Page D", httpx.ReadTimeout("slow"))
    gaps.add("Page E")   # not stored
    assert gaps.owed == 3
    rows = _rows("archiveItemErrors", {"capture_gaps": gaps.note()["capture_gaps"]})
    assert {k: (r["count"], r["side"], r["httpStatus"], r["examples"]) for k, r in rows.items()} == {
        "part_not_read_403": (2, "microsoft", 403, ["Section A", "Section B"]), "part_not_read": (1, "unclassified", None, ["Report"]),
        "part_not_read_503": (1, "backup", 503, ["Page C"]), "part_unfinished": (2, "backup", None, ["Page D", "Page E"])}
    assert all(r["reason"] for r in rows.values())


def test_a_part_master_counts_stays_counted_unless_microsoft_refused_it():
    gaps = CaptureGaps()
    gaps.add("Page A", _refusal(400), counted=True)
    gaps.add("Page B", _refusal(404), counted=True)
    assert gaps.owed == 1


def test_the_names_of_unread_parts_are_bounded_and_their_count_is_not():
    gaps = CaptureGaps()
    for i in range(300):
        gaps.add(f"Page {i}", _refusal(403))
    row = _rows("archiveItemErrors", gaps.note())["part_not_read_403"]
    assert (row["count"], len(row["examples"])) == (300, EXCLUSION_EXAMPLES)
    assert len(json.dumps(gaps.note())) < 4096


@pytest.mark.parametrize("issue", [None, {}, "x", {"capture_gaps": {"part_not_read": 3}}, {"capture_gaps": "x"}, {"chats": [None, {}, {"excluded": "x", "external": {}, "names": []}], "attachment_links": [],
                                                  "group_post_attachments": "x", "no_mailbox": {}, "archive_items": {}, "source_exclusions": 1.5}])
def test_nothing_or_nonsense_stored_says_nothing(issue):
    assert snapshot_issue_details(issue, None) == {}


def test_restore_names_the_items_that_failed():
    items = [{"item_id": str(i), "external_id": f"AAMk{i}", "name": f"Mail {i}", "reason": "HTTP 413"} for i in range(ISSUE_LIST_CAP + 5)]
    items[0]["link"] = "https://x.example/a.docx"
    job = SimpleNamespace(type="RESTORE", result={"restored_count": 3, "failed_count": 900, "failed_items": items})
    out = job_outcome(job)
    assert (len(out["failedItems"]), out["failedItemsTotal"]) == (ISSUE_LIST_CAP, 900)
    assert out["failedItems"][:2] == [
        {"itemId": "0", "name": "Mail 0", "reason": "HTTP 413", "side": "microsoft", "link": "https://x.example/a.docx"},
        {"itemId": "1", "name": "Mail 1", "reason": "HTTP 413", "side": "microsoft"}]
    assert "failedItems" not in job_outcome(SimpleNamespace(type="RESTORE", result={"restored_count": 3, "failed_count": 1}))
    named = [{"item_id": "1", "name": "a", "reason": "x", "providerError": e} for e in (ERROR["id"], "gone")]
    told = job_outcome(SimpleNamespace(type="RESTORE", result={"failed_count": 2, "failed_items": named, "provider_errors": [ERROR]}))
    assert told["providerErrors"] == [ERROR] and [i.get("providerError") for i in told["failedItems"]] == [ERROR, None]


@pytest.mark.parametrize("reason, side", [
    ("Client error '403 Forbidden' for url", "microsoft"), ("HTTPStatusError: Server error '503 Service Unavailable'", "backup"),
    ("HTTP 400 ErrorInvalidRequest", "unclassified"), ("KeyError: 'subject'", "unclassified"), (None, "unclassified")])
def test_a_failed_restore_item_says_whose_side_it_is(reason, side):
    job = SimpleNamespace(type="RESTORE", result={"failed_count": 1, "failed_items": [{"item_id": "1", "name": "x", "reason": reason}]})
    assert job_outcome(job)["failedItems"][0]["side"] == side


ERROR = {"id": "a1b2c3d4e5f6", "site": "chat_file", "status": 418, "code": "teapot", "message": "no", "inner": [{"code": "x"}], "headers": {"request-id": "1"},
         "request": {"method": "GET", "route": "/chats"}, "error": {"type": "E", "frames": ["a:1"]}, "field_of_tomorrow": [1, {"a": None}]}
EVERYTHING = {
    "chat_source_exclusions": 12, "archive_provider_gaps": {"archive_folder_gone": {"count": 2, "status": 404, "code": "ErrorItemNotFound",
                                                                                   "reason": "gone", "paths": ["/Old"], "providerError": ERROR["id"]}},
    "mail_source_exclusions": {"teams_compliance_copies": {"count": 1, "missing": 3, "reason": "copies", "paths": ["/Conversation History/Team Chat"]}},
    "archive_failure_breakdown": {"items": [{"kind": "upload_failed", "count": 5, "top_paths": []},
                                            {"kind": "export_item_error:ItemNotFound", "count": 7, "top_paths": [{"path": "Inbox", "count": 7}]}],
                                  "folders": [{"kind": "archive", "status": "403", "count": 1, "paths": ["Old"], "providerError": ERROR["id"]}], "folder_checks": []},
    "archive_folder_diagnostics": {"items": [{"kind": "export_item_error:ItemNotFound", "code": "ItemNotFound", "items": 7, "providerError": ERROR["id"]}]},
    "attachment_links": {"stored": 2, "refused 403": 1}, "group_post_attachments": {"refused": ["a (HTTP 403)"], "left": 2},
    "no_mailbox": "No Exchange Online mailbox (Microsoft 404 MailboxNotEnabledForRESTAPI)",
    "mail_folder_gaps": {"mail_folder_not_read": {"count": 3, "paths": ["/Sent Items"], "reason": "again"}},
    "chat_catalogue_scopes": {"resource": {
        "incomplete_chats": [{"chat_id": "i1", "reason": "attachments unresolved: 8 (423 notAllowed ×8)"},
                             {"chat_id": "i2", "reason": "changed during capture (1 conflicts)"},
                             {"chat_id": "i3", "reason": "something odd", "providerError": ERROR["id"]}],
        "incomplete_chat_count": 4, "inaccessible_chats": [{"chat_id": "r1", "reason": "refused (HTTP 403)"}],
        "export_fallback_chats": ["f1"], "external_tenant_chats": ["x1", "x2"], "chat_names": {"i1": "Project"},
        "source_exclusion_chat_count": 1, "source_exclusion_chats": [
            {"chat_id": "c1", "names": ["a", "b"], "reasons": {"repeated_refusal|423|notAllowed|sharepoint_my": 8, "no_reference_url|||": 1}}]}}}
SKIPPED = {"mime_refused_403": 2, "source_gone_404": 1, "attachment_list_empty": 1}


def _entries(value):
    """Every entry the API lists: the dicts that name a kind or reason."""
    if isinstance(value, list):
        for each in value:
            yield from _entries(each)
    elif isinstance(value, dict):
        if ("kind" in value or "reason" in value) and value is not ERROR:
            yield value
        for key, each in value.items():
            if key != "providerError":
                yield from _entries(each)


def test_every_entry_says_whose_side_it_is_and_hands_on_microsofts_answer():
    shown = snapshot_issue_details(_issue_of("PARTIAL", EVERYTHING), SKIPPED, provider_errors=[{"count": 3}, ERROR])
    entries = list(_entries({k: v for k, v in shown.items() if k != "attachmentsSkipped"}))
    assert len(entries) > 20 and all(e.get("side") in SIDES for e in entries), [e for e in entries if e.get("side") not in SIDES]
    chats = {c["chatId"]: c for c in shown["chatGaps"]["incomplete"]}
    assert {k: c["side"] for k, c in chats.items()} == {"i1": "microsoft", "i2": "backup", "i3": "unclassified"}
    assert len({c["text"] for c in chats.values()}) == 3
    assert [e["providerError"] for e in (chats["i3"], shown["archiveProviderGaps"][0], shown["archiveItemErrors"][0], shown["archiveGaps"]["folders"][0])
            ] == [ERROR] * 4   # the run's record of that id, unchanged, whatever it holds
    assert shown["providerErrors"] == [{"count": 3}, ERROR]
    assert {r["kind"]: r["side"] for r in shown["attachmentsSkippedReasons"]} == {
        "mime_refused_403": "microsoft", "source_gone_404": "none", "attachment_list_empty": "microsoft"}
    assert shown["exclusionUnits"]["microsoft"] == {"file": 9, "item": 7, "chat": 4, "folder": 3, "mail": 3, "link": 1, "attachment": 1}
    assert shown["exclusionUnits"]["backup"] == {"item": 5, "folder": 3, "chat": 2, "conversation": 2}   # one chat is counted, not listed
    assert shown["exclusionSides"]["tenant"] == 1 and "9 files" in shown["exclusionSummary"]


@pytest.mark.parametrize("stored", [None, [], [{"count": 3}, "x", None], [{"id": "another"}], "x"])
def test_an_answer_the_run_did_not_keep_is_not_sent(stored):
    """The entry stays, without a cause we would have to invent; a run keeps the first 20 different answers."""
    shown = snapshot_issue_details(_issue_of("PARTIAL", EVERYTHING), SKIPPED, provider_errors=stored)
    (odd,) = [c for c in shown["chatGaps"]["incomplete"] if c["chatId"] == "i3"]
    assert odd["side"] == "unclassified" and "providerError" not in str({k: v for k, v in shown.items() if k != "providerErrors"})


def test_a_run_that_only_has_its_own_reason_is_on_the_backups_side():
    assert left_out_counts("FAILED", {"failure_reason": "token expired"}) == {"backup|workload|run_incomplete": 1}
    assert left_out_counts("COMPLETED", {"failure_reason": "not an issue"}) == {}


def test_the_activity_row_carries_the_sentence():
    shown = run_summary(exclusion_counts('{"microsoft|file|repeated_refusal": 8, "none|link|sharepoint_page": 24}'))
    assert shown["exclusionSides"] == {"microsoft": 8, "none": 24} and shown["exclusionSummary"].startswith("Missing or incomplete in this backup: 8 files ")
    assert run_summary(exclusion_counts(None)) == {} == run_summary(exclusion_counts("null"))
