"""What the Activity API says a run left out, and why: snapshot_issue_details, the Activity rows, restore outcomes."""
from types import SimpleNamespace

import pytest

from shared.batch_rollup import ISSUE_LIST_CAP, snapshot_issue_details
from shared.chat_catalogue_identity import EXCLUSION_EXAMPLES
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
        "laterField": "kept too", "examples": []}]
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
        "reason": "made_up_page", "httpStatus": 400, "code": "invalidRequest", "host": "sharepoint", "files": 3, "chats": 2,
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
    assert gaps["inaccessible"] == [{"chatId": "r1", "name": "Refused", "reason": "refused (403 Forbidden)"}]
    assert (gaps["incompleteCount"], gaps["incomplete"], gaps["exportFallbackTotal"]) == (0, [], 1)
    assert [(c["chatId"], c["name"]) for c in gaps["externalTenant"]] == [("x1", "Vendor"), ("x2", None)]
    assert gaps["externalTenantTotal"] == 70 and "organization" in gaps["externalTenant"][0]["reason"]


def _rows(key, issue):
    rows = snapshot_issue_details(issue, None)[key]
    assert all(set(r) >= {"kind", "reason", "count", "httpStatus", "code", "missing", "paths", "examples"} for r in rows)
    return {r["kind"]: r for r in rows}


def test_link_attachments_are_listed_kept_or_not():
    rows = _rows("attachmentLinks", {"attachment_links": {"stored": 9, "mail gone": 2, "refused 403": 1, "no link": 1, "left": 0}})
    assert set(rows) == {"link_kept", "link_mail_gone", "link_refused_403", "link_no_link"}
    assert (rows["link_kept"]["count"], rows["link_kept"]["missing"]) == (9, 0)
    assert (rows["link_refused_403"]["count"], rows["link_refused_403"]["missing"], rows["link_refused_403"]["httpStatus"]) == (1, 1, 403)
    assert rows["link_mail_gone"]["httpStatus"] is None
    assert "attachmentLinks" not in snapshot_issue_details({"attachment_links": {"left": 0}}, None)


def test_group_post_attachments_microsoft_refused_are_listed_by_answer():
    rows = _rows("groupPostAttachments", {"group_post_attachments": {"stored": 4, "left": 3, "refused": ["a.pdf", "b.pdf"],
        "refused_by_status": {"404": {"count": 61, "names": ["a.pdf"]}, "403": {"count": 1, "names": ["b.pdf"]}}}})
    assert {k: (r["count"], r["httpStatus"], r["examples"]) for k, r in rows.items()} == {
        "group_attachment_refused_404": (61, 404, ["a.pdf"]), "group_attachment_refused_403": (1, 403, ["b.pdf"]),
        "group_attachments_left": (3, None, [])}
    old = _rows("groupPostAttachments", {"group_post_attachments": {"stored": 0, "left": 0, "refused": ["a.pdf"]}})
    assert (old["group_attachment_refused"]["count"], old["group_attachment_refused"]["examples"]) == (1, ["a.pdf"])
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


@pytest.mark.parametrize("issue", [None, {}, "x", {"chats": [None, {}, {"excluded": "x", "external": {}, "names": []}], "attachment_links": [],
                                                  "group_post_attachments": "x", "no_mailbox": {}, "archive_items": {}, "source_exclusions": 1.5}])
def test_nothing_or_nonsense_stored_says_nothing(issue):
    assert snapshot_issue_details(issue, None) == {}


def test_restore_names_the_items_that_failed():
    items = [{"item_id": str(i), "external_id": f"AAMk{i}", "name": f"Mail {i}", "reason": "HTTP 413"} for i in range(ISSUE_LIST_CAP + 5)]
    items[0]["link"] = "https://x.example/a.docx"
    job = SimpleNamespace(type="RESTORE", result={"restored_count": 3, "failed_count": 900, "failed_items": items})
    out = job_outcome(job)
    assert (len(out["failedItems"]), out["failedItemsTotal"]) == (ISSUE_LIST_CAP, 900)
    assert out["failedItems"][:2] == [{"itemId": "0", "name": "Mail 0", "reason": "HTTP 413", "link": "https://x.example/a.docx"},
                                      {"itemId": "1", "name": "Mail 1", "reason": "HTTP 413"}]
    assert "failedItems" not in job_outcome(SimpleNamespace(type="RESTORE", result={"restored_count": 3, "failed_count": 1}))
