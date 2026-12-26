"""Whose side a recorded gap is on, for the Activity API and the log: Microsoft's refusal or limit, a condition in the
customer's tenant an administrator can change, or this backup's own unfinished work.

One table for every reason key a backup or restore stores (chat, mail, archive, group posts). ``microsoft`` and
``tenant`` need Microsoft's stored answer: the status or code beside the key, in the key's end (hidden_folder_refused_403),
or the key itself where it is only written after that answer. Without it the cause is ``unclassified``; a throttle, an
expired sign-in or a server error is ``backup``: the next run asks again."""
from __future__ import annotations

import re
from collections import Counter

MICROSOFT, TENANT, BACKUP, NONE, UNCLASSIFIED = SIDES = ("microsoft", "tenant", "backup", "none", "unclassified")

# reason key: (side, unit, the rest of "8 files ..." for the summary sentence). The key alone says it.
_SAYS_IT = {
    # nothing is missing that could be backed up: links, copies, things deleted before they were read
    "external_reference": (NONE, "link", "to web pages"),
    "external_tenant": (NONE, "link", "to files of another organization"),
    "sharepoint_page": (NONE, "link", "to SharePoint pages"),
    "sharepoint_list": (NONE, "link", "to SharePoint lists"),
    "sharepoint_site": (NONE, "link", "to SharePoint sites"),
    "teams_compliance_copies": (NONE, "folder", "with Teams' own copies of chats"),
    "vault_preview_copies": (NONE, "folder", "with TM Vault's own temporary copies of archive mail"),
    "cid_not_in_mime": (NONE, "mail", "naming a picture that is not in the mail"),
    "message_gone": (NONE, "mail", "deleted before the attachments were read"),
    "link_kept": (NONE, "link", "attached to mails or events, kept as links"),
    "link_mail_gone": (NONE, "link", "of mails deleted since"),
    "chat_export": (NONE, "chat", "read through the Teams export"),
    # written only after Microsoft's own answer
    "malware": (MICROSOFT, "file", "blocked by Microsoft as malware"),
    "no_reference_url": (MICROSOFT, "file", "listed by Microsoft without a link"),
    "attachment_list_empty": (MICROSOFT, "mail", "whose attachments Microsoft does not list"),
    "link_no_link": (MICROSOFT, "link", "Microsoft gives no address for"),
    "archive_count_gap": (MICROSOFT, "folder", "of the Online Archive where Microsoft counts more than it lists"),
    "archive_item_refused": (MICROSOFT, "folder", "of the Online Archive with items Microsoft names but does not hand out"),
    "archive_count_unverified": (MICROSOFT, "folder", "of the Online Archive where Microsoft counts more than it lists"),
    **dict.fromkeys(("archive_list_refused", "folder_list_refused", "archive_list_unusable", "folder_list_unusable"),
                    (MICROSOFT, "folder", "tree of the Online Archive whose complete list Microsoft does not give")),
    **dict.fromkeys(("archive_folder_unplaced", "folder_unplaced"), (MICROSOFT, "folder", "of the Online Archive that Microsoft names without their place")),
    "archive_recoverable_not_given": (MICROSOFT, "folder", "with the Recoverable Items of the Online Archive that Microsoft does not show"),
    "archive_recoverable_refused": (MICROSOFT, "folder", "in the Recoverable Items of the Online Archive that Microsoft does not hand out completely"),
    "chat_refused": (MICROSOFT, "chat", "refused by Microsoft"),
    "chat_external": (MICROSOFT, "chat", "hosted by another organization"),
    # this backup's own unfinished work, done again by the next run
    "stored_copy_lost": (BACKUP, "file", "lost in the backup storage and not given out by Microsoft again"),
    "chat_incomplete": (BACKUP, "chat", "not read completely"),
    "mail_folder_not_read": (BACKUP, "folder", "of the mailbox not read completely"),
    "group_attachments_left": (BACKUP, "conversation", "of the group still to be read"),
    "link_left": (BACKUP, "link", "not asked for yet"),
    "no_download": (MICROSOFT, "file", "Microsoft offers no download for"),
    "permissions_unreadable": (MICROSOFT, "file", "whose sharing permissions Microsoft answered with the same error on several backups"),
    "too_large": (BACKUP, "file", "larger than this backup stores"),
    "not_supported": (BACKUP, "item", "of a kind this backup does not store"),
    "stored_file_damaged": (BACKUP, "file", "whose stored copy is not what the backup recorded"),
    "part_unfinished": (BACKUP, "item", "not finished"),
    "permission_missing": (TENANT, "item", "the backup app has no permission to read"),
    "power_bi_admin_setting": (TENANT, "workspace", "whose permissions and lineage a Power BI tenant setting keeps closed"),
    "run_incomplete": (BACKUP, "workload", "with its own failure reason"),
    "archive_recoverable_left": (BACKUP, "folder", "in the Recoverable Items of the Online Archive not read completely"),
    "archive_recoverable_too_large": (BACKUP, "folder", "in the Recoverable Items of the Online Archive too large to be listed in one backup"),
    "folder_list_unanswered": (BACKUP, "folder", "tree of the Online Archive whose complete list Microsoft did not answer"),
    "unlisted": (UNCLASSIFIED, "file", "counted without a stored reason"),
    **dict.fromkeys((
        "source_changed", "identity_conflict", "upload_failed", "export_change_key_missing", "invalid_export_data", "empty_export_data",
        "export_failed", "invalid_export_identity", "missing_export_receipt", "missing_storage_receipt", "no_receipt",
        "receipt_conflict", "attachment_receipt_conflict", "location_cap", "count_shortfall", "cursor_restart_exhausted",
        "count_reconciliation_exhausted", "count_metadata_unavailable", "count_changed_during_repair", "enumeration_failed",
        "count_reconciliation_pending", "required_folder_not_covered"), (BACKUP, "item", "of the Online Archive not finished")),
}
# Only with Microsoft's stored answer (its status, or for an archive item its code).
_WITH_ANSWER = {
    "not_found": (NONE, "file", "deleted or moved since they were linked"),
    "not_listed": (NONE, "file", "deleted or moved since they were linked"),
    "attachment_list": (NONE, "mail", "deleted before the attachments were read"),
    "source_gone": (NONE, "mail", "deleted before the attachments were read"),
    "app_content_denied": (MICROSOFT, "file", "Microsoft shows but does not hand out"),
    "repeated_refusal": (MICROSOFT, "file", "Microsoft refused on every backup"),
    "picture_gone": (MICROSOFT, "file", "inside messages that Microsoft no longer has"),
    "loop_unanswered": (MICROSOFT, "file", "of Loop that Microsoft has not handed out"),
    "hidden_folder_refused": (MICROSOFT, "folder", "hidden in the mailbox that Microsoft refuses"),
    "mime_refused": (MICROSOFT, "mail", "whose pictures Microsoft refuses"),
    "archive_folder_gone": (MICROSOFT, "folder", "of the Online Archive that Microsoft lists but cannot open"),
    "export_item_error": (MICROSOFT, "item", "of the Online Archive that Microsoft refuses to hand out"),
    "link_refused": (MICROSOFT, "link", "Microsoft refuses to give the address of"),
    "link_failed": (MICROSOFT, "link", "Microsoft refuses to give the address of"),
    "group_attachment_refused": (MICROSOFT, "attachment", "of group posts refused by Microsoft"),
    "part_not_read": (MICROSOFT, "item", "Microsoft did not hand out"),
    "restore_item": (MICROSOFT, "item", "not accepted by Microsoft"),
    "onedrive_owner_left": (TENANT, "file", "in the locked OneDrive of someone who left"),
    "onedrive_locked": (TENANT, "file", "in a locked OneDrive"),
    "site_locked": (TENANT, "file", "on a locked SharePoint site"),
    "loop_component": (TENANT, "file", "of Loop, in a workspace the backup app has no access to"),
    "loop_kept": (TENANT, "file", "of Loop kept as last saved, in a workspace that refuses the backup app now"),
    "no_mailbox": (TENANT, "workload", "without an Exchange Online mailbox"),
}
_REFUSED = (403, 404, 410, 413, 423, 451)   # not 400: a request Microsoft calls malformed may be ours
_LATER = (401, 408, 425, 429)
# An archive item's error code that means "later": Exchange or its store busy, a connection lost, the mailbox moving. The
# names are Exchange's (learn.microsoft.com/exchange/client-developer/web-service-reference/responsecode), which exportItems
# passes on with or without "Error", or as a .NET exception name. No such code was provoked live; ItemNotFound,
# ...InvalidIdMalformedException and System.ArgumentException were (2026-12-22): refusals, like any code not named here.
BUSY_CODE = re.compile(r"serverbusy|transient|time-?d?out|throttl|unavailable|toomany(requests|objectsopened|connections)"
                       r"|exceededconnectioncount|insufficientresources|batchprocessingstopped|moveinprogress|intransit"
                       r"|connectionfailed", re.I)


def _split(reason):
    """(key without the answer at its end, that status, that code): 'mime_refused_403', 'export_item_error:ItemNotFound'."""
    base, _, code = str(reason or "").partition(":")
    end = re.fullmatch(r"(\w+?)_([45]\d\d)", base)
    return (end[1], int(end[2]), code) if end else (base, None, code)


def status_in(reason):
    """The HTTP status a reason key ends in, if any."""
    return _split(reason)[1]


def exclusion_side(reason, status=None, code=None, *, owed=False, answered=False) -> str:
    """The side of a stored ``reason`` key with Microsoft's stored answer. ``owed``: a failed part of this run, which the
    next one reads again: ours unless Microsoft answered. ``answered``: its full answer was kept (shared/provider_error)
    because nobody has classified it: then not ours either, unless the status says it."""
    key, own_status, own_code = _split(reason)
    status, code = status or own_status, code or own_code
    if key in _SAYS_IT:
        return _SAYS_IT[key][0]
    if key not in _WITH_ANSWER and not owed:
        return UNCLASSIFIED
    if status in _LATER or (status or 0) >= 500 or (code and BUSY_CODE.search(str(code))):
        return BACKUP
    named = key == "export_item_error" and code and not re.search(r"malformed|argument|invalid|^unknown$", str(code), re.I)
    if status in _REFUSED or named:
        return _WITH_ANSWER.get(key, (MICROSOFT,))[0]
    return BACKUP if owed and not status and not answered else UNCLASSIFIED   # any other answer (400, 409, 412) proves nothing


# Parts of a chat's reason that are ours whatever answer was kept for another part.
_OWN_PART = re.compile(r"changed during capture|capture evidence|content not stored|stored content|validation gaps"
                       r"|.*(?:\(|, )(?:401|408|425|429|5\d\d)\b")


# Ours to look links up with, the customer's to give: why there is none to use, by the code of the open file.
_CERTIFICATE = {
    "sharePointCertificateNotConfigured": "Links in this chat can only be looked up with a certificate for SharePoint, and the backup app has "
                                          "none. An administrator has to add it; the next backup then {}.",
    "sharePointTokenUnavailable": "Links in this chat can only be looked up with the backup app's certificate for SharePoint, and Microsoft did "
                                  "not accept it. An administrator has to check the certificate on the app registration; the next backup then {}.",
}


def _chat_gap(reason, answered):
    """(certificate codes, sides of every other open part) of an unfinished chat's reason."""
    codes, sides = {}, set()
    for part in str(reason or "").split("; "):
        found = re.fullmatch(r"(?:attachments|hosted contents) unresolved: \d+ \((.+)\)", part)
        for answer in found[1].split(", ") if found else [""]:
            code, status = answer.split(" ")[0], re.match(r"([45]\d\d)\b", answer)
            if code in _CERTIFICATE:
                codes[code] = True
            else:
                sides.add(exclusion_side("chat_file", int(status[1]) if status else None, owed=True,
                                         answered=answered and not _OWN_PART.match(part)))
    return codes, sides


def chat_gap_side(reason, answered=False) -> str:
    """The side of a chat this run did not finish, from its reason ("attachments unresolved: 8 (423 notAllowed ×8)"): Microsoft's
    when every open part of it is a file Microsoft refused, the tenant's when only a usable certificate is missing, unclassified
    when an answer proves nothing, ours as soon as one part is our own."""
    codes, sides = _chat_gap(reason, answered)
    return next(side for side in (BACKUP, UNCLASSIFIED, TENANT, MICROSOFT) if side in sides or side == TENANT and codes)


def chat_gap_text(reason, answered=False) -> str:
    """The sentences for a chat this run did not finish, beside its raw reason: a certificate problem always has its own."""
    codes, sides = _chat_gap(reason, answered)
    rest = {MICROSOFT: "Microsoft refuses files in this chat. Every backup asks for them again; a file with the same answer for two days is "
                       "listed as refused, and the chat then completes.",
            UNCLASSIFIED: "Microsoft's answer for this chat does not prove a cause. The next backup reads it again.",
            BACKUP: "This backup did not finish the chat. The next one reads it again."}
    other = [rest[side] for side in (BACKUP, UNCLASSIFIED, MICROSOFT) if side in sides][:1]
    then = "looks them up" if other else "finishes the chat"
    return " ".join([_CERTIFICATE[code].format(then) for code in codes] + other)


def with_full_answers(shown, stored):
    """``shown`` with Microsoft's full answer (shared/provider_error) for every ``providerError`` id: the record of that id in
    ``stored``, the run's provider_errors, unchanged. An id the run did not keep is left out."""
    records = {r["id"]: r for r in stored if isinstance(r, dict) and r.get("id")} if isinstance(stored, list) else {}

    def full(value):
        if isinstance(value, list):
            return [full(v) for v in value]
        if not isinstance(value, dict):
            return value
        found = records.get(str(value.get("providerError")))
        return {**{k: full(v) for k, v in value.items() if k != "providerError"}, **({"providerError": found} if found else {})}
    return full(shown)


def _known(reason):
    key = _split(reason)[0]
    return _SAYS_IT.get(key) or _WITH_ANSWER.get(key)


def unit_of(reason) -> str:
    return (_known(reason) or (None, "item"))[1]


def counted(n, unit) -> str:
    """"1 file", "8 files"."""
    return f"{n:,} {unit}" + "s" * (n != 1)


def reason_label(reason, n=2, unit=None, side=None) -> str:
    """"files Microsoft refused on every backup"; with the key itself when it is unknown."""
    unit = unit or unit_of(reason)
    if side == UNCLASSIFIED and reason == "repeated_refusal":   # a 400: the same answer, but no refusal
        return unit + "s" * (n != 1) + " with the same answer from Microsoft on every backup"
    return unit + "s" * (n != 1) + " " + (_known(reason) or (None, None, f"({reason or 'no stored reason'})"))[2]


def count_key(side, reason, unit=None) -> str:
    """How a run's counts are keyed and stored (extra_data.exclusions): one unit per entry, never added across units."""
    return f"{side}|{unit or unit_of(reason)}|{reason}"


def by_side(counts) -> dict:
    """{side: how many entries} of {count_key: how many}, whatever their units (by_unit has them)."""
    return {side: sum(units.values()) for side, units in by_unit(counts).items()}


def by_unit(counts) -> dict:
    """{side: {unit: how many}}, largest first within a side."""
    found = {side: Counter() for side in SIDES}
    for key, n in counts.items():
        side, unit, _ = key.split("|", 2)
        found.setdefault(side, Counter())[unit] += n
    return {side: dict(units.most_common()) for side, units in found.items() if units}


def top_reason(counts):
    """(side, unit, reason, how many) of the largest entry; what is nobody's fault only when there is nothing else."""
    key = max(counts, key=lambda k: (not k.startswith(NONE + "|"), counts[k], k))
    return (*key.split("|", 2), counts[key])


_WORDS = {MICROSOFT: "refused or limited by Microsoft", TENANT: "held back by a condition in the Microsoft 365 tenant that an administrator can change",
          BACKUP: "not finished by the backup, which tries again", UNCLASSIFIED: "without a proven cause"}


def summary_sentence(counts):
    """One sentence for a run from {count_key: how many}, every number with its unit; None when nothing was left out."""
    if not counts:
        return None
    units = {side: " and ".join(", ".join(counted(n, unit) for unit, n in found.items()).rsplit(", ", 1))
             for side, found in by_unit(counts).items()}
    side, unit, reason, n = top_reason(counts)
    top = f"Most: {n:,} {reason_label(reason, n, unit, side)}."
    if side == NONE:
        return f"Nothing is missing. {units[NONE]} had nothing to back up. {top}"
    return ("Missing or incomplete in this backup: " + "; ".join(f"{units[s]} {words}" for s, words in _WORDS.items() if s in units) + ". " + top
            + (f" Not counted: {units[NONE]} with nothing to back up." if NONE in units else ""))
