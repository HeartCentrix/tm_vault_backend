"""Self-checks: database facts (new and old backend builds), answers found only by the file lookup, the archive folder
check, the throttle and size-limit fixes. Run: python3 -I test_facts.py (from the source folder)."""
import contextlib, io, json, os, subprocess, sys, tempfile, textwrap, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import archive_probe, facts, incident, review, stalls, teams_events

CHAT = "19:secretchat_abc@thread.v2"
LEAKS = ("secretchat", "Budget", "Jane", "contoso-my", "/sites/T", "Plan.docx", "MBX:")


def h16(value):
    import hashlib
    return hashlib.sha256(value.encode()).hexdigest()[:16]


def new_build_rows():
    turn = {"at": "2026-12-22T03:00:00+00:00", "end": "finished", "s": 120.5, "chats": 3, "processed": 2, "linked": 1,
            "phases": {"list": 2.0, "delta": 1.0, "link": 3.0, "capture": 100.0, "final_list": 2.0, "finish": 0.5},
            "paths": {"full": 1, "refused": 1}, "probes": 1, "probes_shared": 0, "probe_changed": 1, "feed_missed": 1,
            "feed_missed_samples": [{"chat": h16(CHAT), "changed_at": "2026-12-22T02:00:00+00:00", "observed_at": "2026-12-21T19:00:00+00:00"}],
            "feed": {"mode": "resumed", "cursor_at": "2026-12-19T03:00:00+00:00", "changed": 0, "changed_hashes": []},
            "requests": 40, "retry_after_s": 0.0, "pace_s": 12.5, "admission_s": 3.0, "cursor_promoted": True,
            "refused_chats": [{"chat": h16("19:refused@thread.v2"), "type": "group", "elsewhere": False, "status": 403,
                               "code": "Forbidden", "inner": None, "export_rows": 0}],
            "export": {"since": "2026-12-21T19:00:00+00:00", "until": "2026-12-22T03:00:00+00:00", "s": 4.2, "rows": 0, "chats": 1, "empty": 1}}
    later = dict(turn, at="2026-12-22T11:00:00+00:00", feed_missed=0, feed_missed_samples=[],
                 feed={"mode": "resumed", "cursor_at": "2026-12-22T03:00:00+00:00", "changed": 1, "changed_hashes": [h16(CHAT)]})
    scope = {"planned": 3, "completed": 2, "incomplete": [{"chat_id": CHAT, "reason": "attachments unresolved for Budget"}],
             "external": [], "export_sweep": {"until": "2026-12-22T03:00:00+00:00", "empty": ["19:refused@thread.v2"]}}
    snaps = [
        {"pilot": "C", "kind": "USER_CHATS", "sid": "11111111-1111-1111-1111-111111111111", "status": "PARTIAL", "run_type": "INCREMENTAL",
         "created_at": "2026-12-22T03:00:00", "started_at": "2026-12-22T03:00:00", "wall_s": 200, "new_item_count": 5, "bytes_added": 10,
         "turns": [turn], "turns_dropped": "0", "chat_scope": scope, "reason": "1 chat incomplete for Jane"},
        {"pilot": "C", "kind": "USER_CHATS", "sid": "22222222-1111-1111-1111-111111111111", "status": "COMPLETED", "run_type": "INCREMENTAL",
         "created_at": "2026-12-22T11:00:00", "started_at": "2026-12-22T11:00:00", "wall_s": 100, "new_item_count": 1, "bytes_added": 1,
         "turns": [later], "chat_scope": dict(scope, incomplete=[])},
        {"pilot": "C", "kind": "USER_ARCHIVE", "sid": "33333333-1111-1111-1111-111111111111", "status": "PARTIAL", "run_type": "INCREMENTAL",
         "created_at": "2026-12-22T03:00:00", "wall_s": 300,
         "archive_folders": {"total": 1, "folders": [{"scope": "a" * 64, "phase": "children", "gap": "count_metadata_unavailable",
             "declared": 23, "observed": 19, "http_status": None, "metadata_validation": "count proof id differs",
             "delta_reason": "observation_missing_or_changed", "folder_type": "IPF.Note", "depth": 3, "parent_route_differs": True}]},
         "archive_sql": [{"op": "analyze", "s": 0.4, "result": "skipped:55P03"}, {"op": "classify", "s": 1800.0, "result": "error:57014"}],
         "statement_timeouts": "1"}]
    failures = [{"chat_id": CHAT, "phase": "CHAT_ATTACHMENT", "att": "att-1", "msg": "m1", "status": "400", "code": "invalidRequest",
                 "inner_code": "badArgument", "error_type": "ChatGraphError", "content_type": "reference",
                 "link": "contoso-my.sharepoint.com|share-link|6|qpx|<100|docx", "rows": 6, "cycles": 3,
                 "first_seen": "2026-12-20T03:00:00", "last_seen": "2026-12-22T03:00:00", "pilots": ["C"],
                 "request_ids": ["12345678-aaaa-bbbb-cccc-1234567890ab"]}]
    shapes = [{"kind": "shape", "pilot": "C", "failing_chat": True, "n": 4,
               "key": "reference|url=1|content=0|captured|contoso-my.sharepoint.com|personal|4||<100|xlsx"},
              {"kind": "errors", "pilot": "C", "failing_chat": True, "n": 120, "kept": 50, "folded": 2}]
    refused = [{"chat_id": "19:refused@thread.v2", "status": "403", "code": "Forbidden", "inner_code": None, "pilots": ["C", "D"],
                "cycles": 9, "chat_type": "group", "last_direct_read": None, "request_ids": []}]
    sizing = [{"pilot": "C", "chats": 3, "items": 900, "keys": ["a", "b", "c"]}, {"pilot": "D", "chats": 2, "items": 10, "keys": ["a", "d"]}]
    return snaps, failures, shapes, refused, sizing


def check_new_build():
    incident.INCLUDE_HOSTS = True
    snaps, failures, shapes, refused, sizing = new_build_rows()
    f = facts.analyse(snaps, failures, shapes, refused, [], sizing, [{"kind": "USER_CHATS", "resources": 5000}], None,
                      {"status": "ok", "queries": {}})
    a = f["A_attachment_failures"]["attachments"][0]
    assert (a["status"], a["inner_code"], a["cycles"], a["content_type"], a["settled"]) == (400, "badArgument", 3, "reference", "no")
    assert a["link"]["path_shape"] == "share-link" and a["link"]["has_query"] and a["link"]["has_special_chars"] and not a["link"]["has_fragment"]
    assert f["A_attachment_failures"]["attachment_classes"][0]["link"]["path_shape"] == "personal"
    cyc = f["C_chat_cycles"]["cycles"]
    assert cyc[0]["cursor_age_h"] == 72.0 and cyc[0]["our_pacing_wait_s"] == 12.5 and cyc[0]["paths"] == {"full": 1, "refused": 1}
    assert cyc[1]["retried_from_previous_partial"] == 1
    miss = f["D_feed"]["misses"][0]
    assert miss["chat"] == review.chat_key(CHAT) and miss["a_later_feed_reported_it"] is True
    ref = f["B_refused_chats"]["chats"][0]
    assert ref["hosted"] == "this_organization" and ref["users_tried"] == ["C", "D"] and ref["chat_type"] == "group"
    assert f["B_refused_chats"]["export_sweeps"][0]["seconds"] == 4.2
    folder = f["E_archive"]["gap_folders"][0]
    assert folder["metadata_check"]["metadata_validation"] == "count proof id differs" and folder["parent_route_differs"] is True
    assert f["E_archive"]["runs"][0]["sql"][1]["result"] == "error:57014"
    assert f["G_sizing"]["distinct_chats_across_users"] == 4 and f["G_sizing"]["shared_chat_overlap_ratio"] == 1.25
    lines = facts.verdict_lines(f, [{"pilot": "C", "kind": "USER_MAIL", "status": "COMPLETED"}])
    text = "\n".join(lines)
    assert "User C" in text and "400 invalidRequest/badArgument" in text and "refused chat 403 Forbidden/None this_organization" in text
    assert "parent_route_differs=True" in text and "Feed misses" in text
    out = json.dumps(f, default=str) + text
    for leak in LEAKS[:3]:
        assert leak not in out, leak
    incident.INCLUDE_HOSTS = False
    masked = json.dumps(facts.analyse(*new_build_rows()[:3], [], [], [], [], None, {"status": "ok", "queries": {}}), default=str)
    assert "contoso-my" not in masked
    incident.INCLUDE_HOSTS = True


def check_old_build():
    """731bba0e: no chat_turns, no link class, no folder diagnostics: every section says so and nothing crashes."""
    snaps, failures, _, refused, sizing = new_build_rows()
    for s in snaps:
        for k in ("turns", "archive_folders", "archive_sql"):
            s.pop(k, None)
        s["chat_scope"] = {"planned": 3, "incomplete": s["chat_scope"]["incomplete"]} if s.get("chat_scope") else None
    for r in failures:
        r.pop("link"), r.pop("content_type")
    versions = [{"chat_id": CHAT, "att": "att-1", "content_type": "reference", "has_url": True, "has_content": False,
                 "host": "contoso-my.sharepoint.com", "path_shape": "share-link", "path_depth": 6, "has_query": True}]
    rows = [{"pilot": "C", "sid": "33333333-1111-1111-1111-111111111111", "scope": "b" * 16, "phase": "children", "state": "unresolved",
             "gap_kind": "count_metadata_unavailable", "declared": 5, "observed": 1, "http_status": None, "parent_route_differs": False}]
    f = facts.analyse(snaps, failures, [], refused, rows, sizing, [], versions, {"status": "ok", "queries": {}})
    assert f["build"]["chat_turns"] is False
    a = f["A_attachment_failures"]["attachments"][0]
    assert a["link"] == facts.NOT_RECORDED and a["settled"] == facts.NOT_RECORDED
    assert f["A_attachment_failures"]["attachment_classes"][0]["outcome"] == "failed"
    assert f["C_chat_cycles"]["cycles"][0]["turns"] == facts.NOT_RECORDED and f["D_feed"] == {"status": facts.NOT_RECORDED}
    assert f["E_archive"]["gap_folders"][0]["gap"] == "count_metadata_unavailable" and "census" in f["E_archive"]["source"]
    assert "User C" in "\n".join(facts.verdict_lines(f, []))


def check_throttle_trace():
    logs = review.Logs(0)
    base = {"snapshot": "9d1f0c2a-1111-2222-3333-444444444444", "trace_id": "t", "seq": 1, "stage": "metadata",
            "status": 403, "host": "graph.microsoft.com", "path": "/v1.0/chats/x/messages", "retry_after": None}
    for n, extra in enumerate(({}, {"retry_after": "7", "status": 429, "seq": 2})):
        line = "chat_reference_trace " + json.dumps({**base, **extra})
        logs.feed(("2026-12-17T19:0%d:00Z %s\n" % (n, line)).encode(), "2026-12-17T19:0%d:00Z" % n, "regular-1")
    groups = logs.out()["throttle_lines"]["groups"]
    assert sum(g["count"] for g in groups) == 1, groups


def check_teams_size_limit():
    stalls.active = None
    events = teams_events.TeamsEvents({}, False)
    old, teams_events.LIMIT = teams_events.LIMIT, 1
    try:
        row = {"snapshot": "9d1f0c2a-1111-2222-3333-444444444444", "trace_id": "a" * 32, "seq": 1, "stage": "metadata",
               "status": 400, "code": "invalidRequest", "chat_hash": "c" * 64}
        events.observe(teams_events.chat_trace.MARKER + json.dumps(row), "2026-12-17T19:00:00Z", "regular-1")
        out = events.finish()
    finally:
        teams_events.LIMIT = old
    assert out["over_size_limit"]["records"] == 1 and out["over_size_limit"]["kept_as_counts"][0]["records"] == 1, out


FAKE_GRAPH = '''
import json
USED, LISTING = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:A/folders", "https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:B/folders"
CALLS = []
class R:
    def __init__(self, status, body, headers=None):
        self.status_code, self._body, self.headers = status, body, headers or {"request-id": "12345678-aaaa-bbbb-cccc-1234567890ab"}
    def json(self):
        return self._body
class Http:
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False
    async def request(self, method, url, headers=None, timeout=None):
        assert method == "GET"
        CALLS.append(url)
        if url.startswith(USED):
            return R(404, {"error": {"code": "ErrorItemNotFound", "message": "Jane Budget", "innerError": {"code": "folderGone", "innerError": {"code": "deeper"}}}})
        if url.endswith("/childFolders?includeHiddenFolders=true&$top=200"):
            return R(200, {"value": [{"id": "kid-known", "displayName": "Budget"}, {"id": "kid-new", "displayName": "Jane"}]})
        return R(200, {"id": "fid", "childFolderCount": 2, "totalItemCount": 0, "displayName": "Budget"})
class GraphClient:
    def __init__(self, *a): pass
    async def _get_token(self): return "token"
    def _http_session(self): return Http()
'''


def check_archive_probe():
    """The in-pod script against a fake Graph: GET only, both routes, codes and counts back, no names or ids."""
    import hashlib
    used = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:A/folders"
    listing = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:B/folders"
    picked = [{"key": "f-abc", "user": "C", "phases": ["children"], "base": used, "listing": listing, "folder": "fid", "tid": "t",
               "known": [hashlib.sha256(b"kid-known").hexdigest()]}]
    p = in_fake_pod(archive_probe.script(picked), FAKE_GRAPH)
    rows = archive_probe.parse(p.stdout)
    reqs = [r for r in rows if r.get("kind") == "request"]
    assert len(reqs) == 5, (rows, p.stderr[-500:])   # folder and childFolders on both routes, the delta where the folder answers
    used_folder = next(r for r in reqs if r["route"] == "used" and r["what"] == "folder")
    assert used_folder["status"] == 404 and used_folder["inner_codes"] == ["folderGone", "deeper"]
    kids = next(r for r in reqs if r["route"] == "listing" and r["what"] == "childFolders")
    assert kids["children_listed"] == 2 and kids["children_not_in_backup"] == 1
    summary = archive_probe.summarise(picked, reqs)
    assert summary[0]["verdict"].startswith("wrong_mailbox_likely") and summary[0]["count_check"] == "refused", summary
    assert not any(leak in json.dumps(rows) for leak in ("Jane", "Budget", "MBX:", "fid", "kid-"))


CERT_CHAT, HASH_CHAT = "19:secretcert_abc@thread.v2", "19:secrethash_abc@thread.v2"
OK = {"status": "ok", "queries": {}}


def lookup_rows(recorded=True):
    """Links Microsoft answered during the lookup only: status_code null, the answer in lookup_status/lookup_stage."""
    def row(att, lookup_status, code, **more):
        return {"chat_id": CERT_CHAT, "phase": "CHAT_ATTACHMENT", "att": att, "msg": "m-" + att, "status": None,
                "lookup_status": lookup_status, "lookup_stage": "sharing_certificate", "code": code,
                "error_type": "ChatFileLookupIncomplete", "rows": 12, "cycles": 6, "pilots": ["C", "D"],
                "first_seen": "2026-12-20T03:00:00", "last_seen": "2026-12-22T11:00:00",
                **({"content_type": "reference", "link": "contoso-my.sharepoint.com|personal|5||<100|docx"} if recorded else {}), **more}
    return [row("a1", "404", "itemNotFound"), row("a2", "404", "itemNotFound"), row("a3", "403", "accessDenied"),
            row("a4", None, "itemNotFound"),   # the lookup before it kept no status either: still one known file
            {"chat_id": CERT_CHAT, "phase": "CHAT_ATTACHMENT", "att": None, "msg": None, "status": None, "code": "untrustedTarget",
             "error_type": "ChatGraphError", "rule": "missing_url", "rows": 78, "cycles": 6, "pilots": ["C"]}]


def lookup_snaps():
    """C is PARTIAL in the newest finished run because of the chat; D was, and its newest finished run is complete."""
    bad = {"planned": 3, "incomplete": [{"chat_id": CERT_CHAT, "reason": "attachments unresolved: 4 (itemNotFound x3)"}]}
    def snap(user, n, status, chat_scope):
        return {"pilot": user, "kind": "USER_CHATS", "sid": "%s%07d-1111-1111-1111-111111111111" % (user.lower(), n), "status": status,
                "run_type": "INCREMENTAL", "created_at": "2026-12-22T%02d:00:00" % n, "wall_s": 9, "chat_scope": chat_scope}
    return [snap("C", 3, "PARTIAL", bad), snap("C", 9, "PARTIAL", bad), snap("C", 11, "IN_PROGRESS", None),
            snap("D", 3, "PARTIAL", bad), snap("D", 9, "COMPLETED", {"planned": 3, "incomplete": []})]


def check_lookup_answers():
    failures = lookup_rows() + new_build_rows()[1]
    f = facts.analyse(lookup_snaps(), failures, [], [], [], [], [], None, dict(OK))
    a = f["A_attachment_failures"]
    assert a["distinct_failing_attachments"] == 5, a["distinct_failing_attachments"]
    assert a["by_status_code"] == {"404 itemNotFound/None": 2, "403 accessDenied/None": 1, "None itemNotFound/None": 1,
                                   "400 invalidRequest/badArgument": 1}, a["by_status_code"]
    row = next(x for x in a["attachments"] if x["status"] == 403)
    assert (row["lookup_stage"], row["answered_by"], row["cycles"], row["users"]) == ("sharing_certificate", "lookup", 6, ["C", "D"])
    assert row["chat"] == review.chat_key(CERT_CHAT) and row["link"]["path_shape"] == "personal"
    assert row["link"]["host_class"] == "*.sharepoint.com" and row["link"]["has_fragment"] is False
    assert [(r["rule"], r["rows"]) for r in a["local_rejections"]] == [("missing_url", 78)]
    direct = next(x for x in a["attachments"] if x["status"] == 400)
    assert direct["answered_by"] == "file" and direct["lookup_stage"] is None
    cause = next(c for c in a["causes"] if c["status"] == 404)
    assert (cause["lookup_stage"], cause["files"], cause["chats"], cause["users"]) == ("sharing_certificate", 2, 1, ["C", "D"])
    assert cause["partial_now"] == {"users": ["C"], "chats": 1}, cause
    lines = facts.verdict_lines(f, [])
    text = "\n".join(lines)
    line = next(x for x in lines if "404 itemNotFound" in x and "files" in x)
    for part in ("sharing_certificate", "personal *.sharepoint.com fragment=no", "2 files", "1 chats", "2 users", "PARTIAL now: 1 users / 1 chats"):
        assert part in line, (part, line)
    assert sum("sharing_certificate" in x and " files" in x and "PARTIAL now" in x for x in lines) == 3, text
    assert "attachment 404 itemNotFound/None at sharing_certificate" in text and "5 distinct" in text
    out = json.dumps(f, default=str) + text
    assert not any(leak in out for leak in ("secretcert", "19:", "m-a1", '"a1"')), out
    assert "contoso" not in text


def check_same_file_counted_once():
    """Two answers for one file (before and after an upgrade) are two rows but one file."""
    first, second = lookup_rows()[0], dict(lookup_rows()[0], lookup_status="403", code="accessDenied")
    a = facts.analyse(lookup_snaps(), [first, second], [], [], [], [], [], None, dict(OK))["A_attachment_failures"]
    assert a["distinct_failing_attachments"] == 1 and len(a["attachments"]) == 2


def check_archive_record_wording():
    chats = {"pilot": "C", "kind": "USER_CHATS", "sid": "1", "status": "COMPLETED", "turns": [{"end": "finished"}]}
    arch = {"pilot": "C", "kind": "USER_ARCHIVE", "sid": "2", "status": "COMPLETED"}
    sql = [{"op": "analyze", "s": 1, "result": "ok"}]
    def says(*snaps):
        f = facts.analyse([dict(s) for s in snaps], [], [], [], [], [], [], None, dict(OK))
        value = f["build"]["archive_folder_diagnostics"]
        assert "archive_folder_diagnostics=" + value in "\n".join(facts.verdict_lines(f, []))
        return value
    assert says(arch) == facts.NOT_RECORDED
    assert says(chats, dict(arch, archive_sql=sql)) == "recorded (no gap folder in the window)"
    assert says(dict(arch, archive_sql=sql, archive_folders={"total": 3, "folders": []}), arch) == "recorded (3 gap folder rows)"
    assert says(chats) == "no archive run of this build in the window"


def check_detectors():
    key = "reference|url=1|content=0|%s|%s|personal|5|%s|<100|docx"
    def shape(outcome, host, flags, n, pilot, chats=None):
        return {"kind": "shape", "pilot": pilot, "failing_chat": False, "n": n, "key": key % (outcome, host, flags), "chats": chats}
    shapes = [shape("settled", "contoso-my.sharepoint.com", "fp", 3, "C", [HASH_CHAT]), shape("settled", "contoso-my.sharepoint.com", "f", 1, "D", [HASH_CHAT]),
              shape("settled", "contoso-my.sharepoint.com", "p", 9, "C"), shape("captured", "contoso-my.sharepoint.com", "f", 9, "C"),
              shape("settled", "www.example.com", "f", 9, "C")]
    f = facts.analyse(lookup_snaps(), lookup_rows(), shapes, [], [], [], [], None, dict(OK))
    a = f["A_attachment_failures"]
    assert a["raw_hash_recorded_missing"] == {"reads": 4, "chats": 1, "chat_keys": [review.chat_key(HASH_CHAT)], "users": ["C", "D"]}, a
    assert a["certificate_lookup_not_performed"] == {"files": 4, "chats": 1, "users": ["C", "D"]}, a
    text = "\n".join(facts.verdict_lines(f, []))
    assert "possible raw # in file name recorded as missing: 4 reads in 1 chats of 2 users" in text, text
    assert "certificate-app lookup not performed: 4 files in 1 chats of 2 users" in text
    assert "secrethash" not in json.dumps(f, default=str) + text
    settled = [dict(r, settled_as="not_found") for r in lookup_rows()[:1]]
    a = facts.analyse(lookup_snaps(), settled, [], [], [], [], [], None, dict(OK))["A_attachment_failures"]
    assert a["certificate_lookup_not_performed"]["files"] == 0


def check_lookup_on_old_builds():
    """731bba0e keeps the lookup answer but no link class and no attachment classes; an older build keeps neither."""
    f = facts.analyse(lookup_snaps(), lookup_rows(recorded=False), [], [], [], [], [], None, dict(OK))
    a = f["A_attachment_failures"]
    assert a["distinct_failing_attachments"] == 4 and a["attachments"][0]["link"] == facts.NOT_RECORDED
    assert a["causes"][0]["link_class"] == facts.NOT_RECORDED and a["causes"][0]["settled"] == facts.NOT_RECORDED
    assert a["raw_hash_recorded_missing"] == facts.NOT_RECORDED and a["certificate_lookup_not_performed"]["files"] == 4
    text = "\n".join(facts.verdict_lines(f, []))
    assert "recorded as missing: " + facts.NOT_RECORDED in text and "link " + facts.NOT_RECORDED in text
    older = [{k: v for k, v in r.items() if not k.startswith("lookup_")} for r in lookup_rows(recorded=False)]
    for s in (snaps := lookup_snaps()):
        s["chat_scope"] = None
    f = facts.analyse(snaps, older, [], [], [], [], [], None, dict(OK))
    assert f["A_attachment_failures"]["distinct_failing_attachments"] == 0
    assert f["A_attachment_failures"]["certificate_lookup_not_performed"] == facts.NOT_RECORDED
    assert "not performed: " + facts.NOT_RECORDED in "\n".join(facts.verdict_lines(f, []))
    f = facts.analyse(None, None, None, None, None, None, None, None, dict(OK))   # every query failed
    assert "query_failed" in "\n".join(facts.verdict_lines(f, []))


# --------------------------------------------------------------------------- build 5

DOCS, MAIN, MY = "contoso-my.sharepoint.com", "https://contoso.sharepoint.com", "https://contoso-my.sharepoint.com"
OPEN_CHAT, OPEN2, OPEN3 = "19:secretopen_1@thread.v2", "19:secretopen_2@thread.v2", "19:secretopen_3@thread.v2"
LEAKS5 = ("secret", "Secret", "contoso", "jane", "Jane", "Budget", "Merger", "19:", "token")


def failing(n, url, status, code, inner=None, chat_id=OPEN_CHAT, pilots=("C",), name="Budget", last="2026-12-22T09:01:00"):
    """One failing attachment as 731bba0e stores it (no link class), and the link row read for it."""
    row = {"chat_id": chat_id, "phase": "CHAT_ATTACHMENT", "att": "att-%s" % n, "msg": "m-%s" % n, "status": status, "code": code,
           "inner_code": inner, "error_type": "ChatGraphError", "rows": 2, "cycles": 1, "pilots": list(pilots),
           "first_seen": "2026-12-20T03:00:00", "last_seen": last}
    return row, {"chat_id": chat_id, "msg": "m-%s" % n, "att": "att-%s" % n, "u": url, "name_ext": "aspx" if name.endswith("aspx") else None}


def customer_shape():
    """The customer's three groups: page links 400, locked OneDrives 423, a Loop component 403."""
    pairs = [failing("p%d" % i, MAIN + "/sites/SecretHR/SitePages/Merger%d.aspx" % i, "400", "invalidRequest", name="Merger.aspx") for i in range(3)]
    pairs += [failing("l1", MAIN + "/sites/SecretHR/Lists/Budget", "400", "invalidRequest"),
              failing("s1", MAIN + "/sites/SecretHR", "400", "invalidRequest", chat_id=OPEN2),
              failing("o1", MAIN + "/sites/SecretHR/Budget%20Library/Merger", "400", "invalidRequest", chat_id=OPEN3)]
    pairs += [failing("k%d" % i, MY + "/personal/jane%d_contoso_com/Documents/Budget %d.pdf" % (i % 3, i), "423", "notAllowed", "resourceLocked",
                      chat_id=OPEN2 if i < 6 else OPEN_CHAT) for i in range(10)]
    pairs += [failing("c1", MAIN + "/contentstorage/CSP_secret/Document%20Library/LoopAppData/Budget.loop", "403", "accessDenied", chat_id=OPEN2)]
    return [a for a, _ in pairs], [b for _, b in pairs]


def customer_snaps():
    scope = {"planned": 9, "incomplete": [{"chat_id": c, "reason": "attachments unresolved: 2 (invalidRequest x2)"} for c in (OPEN_CHAT, OPEN2, OPEN3)]
             + [{"chat_id": "19:secretopen_4@thread.v2", "reason": "TimeoutError for Jane"}],
             "export_fallback": ["19:secretr1@thread.v2"], "export_empty": ["19:secretr2@thread.v2", "19:secretr3@thread.v2"], "inaccessible": []}
    base = {"kind": "USER_CHATS", "run_type": "INCREMENTAL", "wall_s": 9}
    return [dict(base, pilot="C", sid="c-1", status="PARTIAL", created_at="2026-12-22T09:00:00", started_at="2026-12-22T09:00:00", chat_scope=scope),
            dict(base, pilot="B", sid="b-1", status="COMPLETED", created_at="2026-12-22T09:00:00", started_at="2026-12-22T09:00:00",
                 chat_scope={"planned": 4, "incomplete": []})]


def customer_facts(**more):
    failures, links = customer_shape()
    worked = [{"chat_id": OPEN_CHAT, "att": "ok-1", "content_type": "reference", "has_url": True, "file_ext": "docx", "path_shape": "sites",
               "u": MAIN + "/sites/SecretHR/Shared%20Documents/Budget.docx"}]
    args = dict(links=links)
    args.update(more)
    return facts.analyse(customer_snaps(), failures, [], args.pop("refused", []), [], [], [], worked, dict(OK, queries={}), **args)


def check_container_classes():
    for url, expected in ((MAIN + "/sites/HR/SitePages/x.aspx", "SitePages"), (MAIN + "/SitePages/x.aspx", "SitePages"),
                          (MAIN + "/sites/HR/sub/Lists/Tasks/AllItems.aspx", "Lists"), (MAIN + "/sites/HR/_layouts/15/Doc.aspx?x=1", "_layouts"),
                          (MAIN + "/contentstorage/CSP_1/Document%20Library/a.loop", "contentstorage"),
                          (MAIN + "/sites/HR/Shared%20Documents/Lists/a.docx", "default_library"), (MY + "/personal/j_c/Documents/a b.pdf", "default_library"),
                          (MAIN + "/teams/HR/Plans/a.docx", "other_library"), (MAIN + "/sites/HR/", "site_root"), (MAIN, "tenant_root"),
                          (MAIN + "/:x:/s/HR/abc?e=1", "sharing_link"), (MAIN + "/:w:/r/sites/HR/Shared%20Documents/a.docx?d=1", "default_library"),
                          ("https://www.example.com/a", "not_sharepoint"), ("mailto:x", "not_http"), (None, "no_link")):
        assert facts.place(url)["container"] == expected, (url, facts.place(url))
    assert facts.place(MY + "/:b:/g/personal/jane_c/tok")["site"] == facts.place(MY + "/personal/Jane_c/Documents/a.pdf")["site"]


def check_link_places():
    a = customer_facts()["A_attachment_failures"]
    rows = {(r["outcome"], r["container"], r["leaf"], r["status"], r["code"]): r for r in a["link_places"]}
    pages = rows[("failed", "SitePages", "aspx", 400, "invalidRequest")]
    assert (pages["files"], pages["chats"], pages["name_has_extension"]) == (3, 1, True), a["link_places"]
    assert rows[("failed", "Lists", "none", 400, "invalidRequest")]["name_has_extension"] is False
    assert rows[("failed", "contentstorage", "loop", 403, "accessDenied")]["files"] == 1
    assert rows[("worked", "default_library", "docx", None, None)]["files"] == 1
    other = rows[("failed", "other_library", "none", 400, "invalidRequest")]
    assert other["library"].startswith("lib-") and rows[("failed", "site_root", "none", 400, "invalidRequest")]["library"] is None


def check_locked_sites():
    locked = customer_facts()["A_attachment_failures"]["locked_sites"]
    assert (locked["files"], locked["sites"]) == (10, 3), locked
    first = locked["by_site"][0]
    assert first["kind"] == "personal OneDrive" and first["files"] == 4 and first["chats"] == 2 and first["users"] == ["C"]
    assert first["first_seen"] == "2026-12-20T03:00:00" and first["last_seen"] == "2026-12-22T09:01:00"
    assert "10 files in 3 OneDrives or sites" in "\n".join(facts.verdict_lines(customer_facts(), []))


def check_refused_by_user():
    refused = [{"chat_id": "19:secretr%d@thread.v2" % n, "status": "403", "code": "Forbidden", "inner_code": "InsufficientPrivileges", "pilots": ["C"], "cycles": 3 * n}
               for n in (1, 2, 3)]
    f = customer_facts(refused=refused)
    b = f["B_refused_chats"]["by_user"]["C"]
    assert "refused chats with a saved attempt: 3, each asked in 3 to 9 backups of the window" in "\n".join(facts.verdict_lines(f, []))
    assert b.pop("newest_run_record")["refused"] == 0
    assert b == {"refused_chats": 3, "backups_that_asked_each_chat": {"min": 3, "max": 9}, "answers": {"403 Forbidden/InsufficientPrivileges": 3},
                 "newest_run_read_through_teams_export": 1, "newest_run_teams_export_empty": 2}, b


def check_group_posts():
    groups = [{"grp": "g1", "sid": "s1", "status": "COMPLETED", "run_type": "FULL", "started_at": "2026-12-01T00:00:00", "threads": 18, "posts": 0, "attachments": 0},
              {"grp": "g2", "sid": "s2", "status": "COMPLETED", "run_type": "INCREMENTAL", "started_at": "2026-12-22T00:00:00", "threads": 0, "posts": 0, "attachments": 0}]
    storage = [{"kind": "seaweedfs", "name": "onprem", "active": True, "enabled": True}, {"kind": "azure_blob", "name": "https://x", "active": False, "enabled": True}]
    f = customer_facts(groups=groups, storage=storage)
    g = f["H_group_posts"]
    assert g["totals"] == {"runs": 2, "groups": 2, "runs_with_threads": 1, "runs_with_threads_without_posts": 1,
                           "threads": 18, "posts": 0, "attachments": 0}, g
    assert g["storage_backends"][0] == {"kind": "seaweedfs", "name": "onprem", "active": True, "enabled": True} and g["storage_backends"][1]["name"] == "other"
    text = "\n".join(facts.verdict_lines(f, []))
    assert "Group posts: 18 threads, 0 posts, 0 attachments" in text and "NO POST STORED in 1 of 1 runs with threads" in text and "storage=seaweedfs" in text
    stored = facts.verdict_lines(customer_facts(groups=[dict(groups[0], posts=30)], storage=storage), [])
    assert not any("NO POST STORED" in x for x in stored)
    assert "query_failed" in "\n".join(facts.verdict_lines(customer_facts(groups=None, storage=None), []))


def check_checklist():
    f = customer_facts()
    sheet = facts.checklist(f, None)
    c = sheet["users"]["C"]
    assert (c["open_chats"], c["next_build"], c["needs_admin"], c["unknown"]) == (4, 0, 2, 2), c
    left = {r["what"]: r for r in c["left"]}
    page = next(r for w, r in left.items() if "SharePoint page" in w)
    assert (page["files"], page["chats"], page["outcome"]) == (3, 1, facts.NEXT)
    assert next(r for w, r in left.items() if "locked" in w)["outcome"] == facts.ADMIN
    assert next(r for w, r in left.items() if "Loop" in w)["outcome"] == facts.ADMIN
    assert next(r for w, r in left.items() if "other_library" in w)["outcome"] == facts.UNKNOWN
    assert any("no saved cause" in w and "TimeoutError" in w for w in left), left
    lines = "\n".join(facts.checklist_lines(sheet))
    assert "User C: 4 chats open (PARTIAL, started 2026-12-22T09:00:00) = 0 expected to settle with the next build + 2 expected to settle, but a file in them needs an administrator + 2 unknown" in lines, lines
    assert "User B: nothing open" in lines
    key = next(x["attachment"] for x in f["A_attachment_failures"]["attachments"] if x["container"] == "other_library")
    after = facts.checklist(f, {"proofs": {key: "sharepoint_list"}})["users"]["C"]
    assert (after["next_build"], after["unknown"]) == (1, 1), after
    out = lines + json.dumps(sheet) + json.dumps({k: v for k, v in f.items() if not k.startswith("_")}, default=str) + "\n".join(facts.verdict_lines(f, []))
    assert not any(leak in out.replace("not_recorded", "") for leak in LEAKS5), [x for x in LEAKS5 if x in out]


def check_settle_follows_the_probe():
    """Once Microsoft was asked, its answer decides, not the address: the next build asks for the same proof."""
    cause = {"attachment": "a", "phase": "CHAT_ATTACHMENT", "status": 400, "code": "invalidRequest", "inner_code": None, "lookup_stage": None,
             "error_type": "ChatGraphError", "rule": None, "container": "SitePages", "leaf": "aspx"}
    def end(proof, **more):
        return facts.settle(dict(cause, **more), proof)
    assert end(None)[1] == end("sharepoint_page")[1] == end("no_answer")[1] == facts.NEXT and end("not_proven")[1] == facts.UNKNOWN
    locked, loop = dict(status=423, container="default_library"), dict(status=403, container="contentstorage")
    assert end(None, **locked)[1] == end("onedrive_owner_left/deleted", **locked)[1] == facts.ADMIN
    assert end("file_locked_site_opens", **locked)[1] == facts.UNKNOWN and "48 hours" in end("onedrive_locked/owner_active", **locked)[0]
    assert end("loop_component", **loop)[1] == end(None, **loop)[1] == facts.ADMIN and end("site_opens_file_refused", **loop)[1] == facts.UNKNOWN
    assert end(None, status=None, lookup_stage="sharing_certificate", container="sharing_link")[1] == facts.NEXT


def check_fixed_file_is_not_open():
    """A file that failed in an older attempt of a chat and no longer fails in the newest one keeps nothing open."""
    old, _ = failing("old", MAIN + "/x", "403", "accessDenied", last="2026-12-20T03:00:00")
    failures, links = customer_shape()
    f = facts.analyse(customer_snaps(), failures + [old], [], [], [], [], [], [], dict(OK, queries={}), links=links)
    assert not any("403" in r["what"] and "Loop" not in r["what"] for r in facts.checklist(f, None)["users"]["C"]["left"])


def check_timeout_is_loud():
    """The attachment queries get a longer limit, one user at a time after a timeout, within one shared budget; what still
    timed out stands on the first page with the way out."""
    asked = []
    def slow(sql, seconds=7, statement_s=5):
        asked.append((statement_s, sql.count("::uuid)"), "capture_errors" in sql))
        return {"status": "statement_timeout" if "capture_errors" in sql else "ok", "rows": []}
    old, review.q = review.q, slow
    try:
        f = facts.collect(0, {"C": "11111111-1111-1111-1111-111111111111", "D": "21111111-1111-1111-1111-111111111111"},
                          "31111111-1111-1111-1111-111111111111")
    finally:
        review.q = old
    heavy = [s for s, _, errors in asked if errors]
    assert heavy and set(heavy) == {60} and all(s <= 60 for s, _, _ in asked), asked
    alert = facts.alert_lines(f)
    assert "INCOMPLETE" in alert[0] and "attachment_failures" in alert[0] and "SQL file" in " ".join(alert), alert
    assert facts.alert_lines({"status": "ok", "queries": {"attachment_failures": "ok"}}) == []
    assert "INCOMPLETE" in facts.alert_lines({"status": "no_pilot_anchor"})[0]


def check_statement_limit():
    """A longer statement limit changes nothing else: read only, 100 ms locks, a stricter role limit still wins."""
    import db_read
    sent = []
    class Done:
        returncode, stdout, stderr = 0, b"", b""
    def fake(cmd, **kw):
        sent.append((kw["input"].decode(), kw["timeout"]))
        return Done
    old, db_read.subprocess.run = db_read.subprocess.run, fake
    try:
        review.q("SELECT 1 AS a")
        review.q("SELECT 1 AS a", statement_s=60)
    finally:
        db_read.subprocess.run = old
    (short, t1), (long, t2) = sent
    assert "least(5000,nullif" in short and "least(60000,nullif" in long and t1 <= 8 and 60 < t2 <= 66
    for sql in (short, long):
        assert sql.startswith("BEGIN READ ONLY;") and "least(100,nullif" in sql and "ROLLBACK;" in sql


FAKE_LINKS = """
import json, base64
CALLS, SEEN = [], {"429": 0}
class R:
    def __init__(self, status, body, headers=None):
        self.status_code, self._body, self.content = status, body, b"x"
        self.headers = {"request-id": "12345678-aaaa-bbbb-cccc-1234567890ab", **(headers or {})}
    def json(self): return self._body
def err(status, code, inner=None):
    return R(status, {"error": {"code": code, "message": "Jane Budget", "innerError": {"code": inner} if inner else {}}})
class ReadTimeout(Exception): pass
class Http:
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False
    async def request(self, method, url, headers=None, timeout=None):
        assert method == "GET"
        CALLS.append(url)
        path = url.split("graph.microsoft.com/v1.0", 1)[1]
        if path.startswith("/shares/u!"):
            token, _, tail = path[len("/shares/u!"):].partition("/")
            link = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
            if "slow" in link: raise ReadTimeout("Jane")
            if "expired" in link: return err(401, "InvalidAuthenticationToken")
            if "busy" in link and tail == "driveItem" and not SEEN["429"]:
                SEEN["429"] = 1
                return R(429, {"error": {"code": "tooManyRequests"}}, {"retry-after": "1"})
            if tail == "driveItem":
                if "/personal/" in link: return err(423, "notAllowed", "resourceLocked")
                if "contentstorage" in link: return err(403, "accessDenied")
                if "fixed" in link: return R(200, {"id": "x", "name": "Budget", "file": {}})
                return err(400, "invalidRequest")
            if tail.startswith("list"):
                if "SitePages" in link: return R(200, {"webUrl": link, "list": {"template": "webPageLibrary"}, "drive": {"id": "d"}})
                if "/Lists/" in link: return R(200, {"webUrl": link, "list": {"template": "genericList"}})
                return err(400, "invalidRequest")
            if tail.startswith("site"): return R(200, {"webUrl": "https://contoso.sharepoint.com/sites/SecretHR"})
        if path.startswith("/sites/contoso-my.sharepoint.com:/personal/janeopen"): return R(200, {"id": "s"})
        if path.startswith("/sites/contoso-my.sharepoint.com:/personal/"): return err(423, "notAllowed", "resourceLocked")
        if path.startswith("/sites/contoso.sharepoint.com:/contentstorage/"): return err(403, "accessDenied")
        if path.startswith("/sites/"): return R(200, {"id": "root"})
        if path.startswith("/users?"):
            return R(200, {"value": [{"id": "1", "userPrincipalName": "jane0@contoso.com", "accountEnabled": False, "assignedPlans": []}]
                           if "jane0" in path else [{"id": "3", "userPrincipalName": "jane3@contoso.com", "accountEnabled": True,
                           "assignedPlans": [{"service": "SharePoint", "capabilityStatus": "Enabled"}]}] if "jane3" in path else []})
        if path.startswith("/directory/deletedItems/"):
            return R(200, {"value": [{"id": "ab-cd", "userPrincipalName": "abcdjane1@contoso.com"}]})
        return err(404, "itemNotFound")
class GraphClient:
    def __init__(self, *a): pass
    async def _get_token(self):
        return "a." + base64.urlsafe_b64encode(json.dumps({"roles": ["Sites.Read.All", "SecretRole"]}).encode()).decode().rstrip("=") + ".c"
    def _http_session(self): return Http()
"""


def in_fake_pod(script, graph):
    with tempfile.TemporaryDirectory() as tmp:
        os.makedirs(os.path.join(tmp, "shared"))
        open(os.path.join(tmp, "shared", "__init__.py"), "w").close()
        open(os.path.join(tmp, "shared", "config.py"), "w").write(
            "class S:\n    GRAPH_APPS = [{'client_id': 'c', 'client_secret': 's'}]\nsettings = S()\n")
        open(os.path.join(tmp, "shared", "graph_client.py"), "w").write(textwrap.dedent(graph))
        return subprocess.run([sys.executable, "-"], input=script.encode(), capture_output=True, cwd=tmp, timeout=90)


def probe_links(rows):
    import link_probe
    return [dict(r, tid="t") for r in link_probe.pick(rows)]


def check_link_probe():
    """The in-pod re-ask against a fake Graph: the backup's own lookup, the backend's proof requests, the lock's owner and
    the Loop container; GET only; codes, request ids and booleans back, never a name, id or address."""
    import link_probe
    urls = {"p": (400, MAIN + "/sites/SecretHR/SitePages/Merger.aspx"), "l": (400, MAIN + "/sites/SecretHR/Lists/Budget"),
            "s": (400, MAIN + "/sites/SecretHR"), "n": (400, MAIN + "/sites/SecretHR/Odd%20Library/Budget"), "f": (400, MAIN + "/sites/SecretHR/Odd/fixed"),
            "0": (423, MY + "/personal/jane0_contoso_com/Documents/a.pdf"), "1": (423, MY + "/personal/jane1_contoso_com/Documents/a.pdf"),
            "2": (423, MY + "/personal/jane2_contoso_com/Documents/a.pdf"), "c": (403, MAIN + "/contentstorage/CSP_secret/Document%20Library/Budget.loop"),
            "3": (423, MY + "/personal/jane3_contoso_com/Documents/a.pdf"), "4": (423, MY + "/personal/janeopen_contoso_com/Documents/a.pdf"),
            "t": (400, MAIN + "/sites/SecretHR/slow"), "b": (400, MAIN + "/sites/SecretHR/SitePages/busy.aspx")}
    picked = probe_links([{"attachment": k, "status": s, "url": u, **facts.place(u)} for k, (s, u) in urls.items()]
                         + [{"attachment": "p2", "status": 400, "url": urls["p"][1], **facts.place(urls["p"][1])}])
    assert len(picked) == len(urls), picked          # the same address is asked once and answers both attachments
    p = in_fake_pod(link_probe.script(picked), FAKE_LINKS)
    rows = link_probe.parse(p.stdout)
    assert rows and rows[-1]["kind"] == "done", (rows, p.stderr[-800:])
    out = link_probe.summarise(picked, rows)
    proofs = out["proofs"]
    assert proofs["p"] == proofs["p2"] == proofs["b"] == "sharepoint_page" and proofs["l"] == "sharepoint_list" and proofs["s"] == "sharepoint_site", proofs
    assert proofs["n"] == "not_proven" and proofs["f"] == "resolves_now" and proofs["c"] == "loop_component" and proofs["t"] == "no_answer", proofs
    assert (proofs["0"], proofs["1"], proofs["2"]) == ("onedrive_owner_left/disabled", "onedrive_owner_left/deleted", "onedrive_owner_left/no_account"), proofs
    assert (proofs["3"], proofs["4"]) == ("onedrive_locked/owner_active", "file_locked_site_opens"), proofs
    lock = next(r for r in rows if r.get("what") == "lookup" and r.get("item") == next(x["key"] for x in picked if "0" in x["attachments"]))
    assert (lock["status"], lock["code"], lock["inner_codes"], lock["request_id"]) == (423, "notAllowed", ["resourceLocked"], "12345678-aaaa-bbbb-cccc-1234567890ab")
    assert next(r for r in rows if r["kind"] == "app")["roles"]["Sites.Read.All"] is True and "SecretRole" not in json.dumps(rows)
    assert sum(r.get("what") == "deleted_users" for r in rows) == 1 and sum(r["kind"] == "request" for r in rows) <= 200
    text = json.dumps(rows) + json.dumps(out)
    assert not any(leak in text for leak in ("Secret", "contoso", "jane", "Jane", "Budget", "Merger", "https:")), text
    assert any("sharepoint_page" in x for x in link_probe.lines(out)), link_probe.lines(out)


def check_link_probe_stops():
    import link_probe
    urls = [MAIN + "/sites/a/expired", MAIN + "/sites/a/SitePages/x.aspx"]
    picked = probe_links([{"attachment": u[-3:], "status": 400, "url": u, **facts.place(u)} for u in urls])
    rows = link_probe.parse(in_fake_pod(link_probe.script(picked), FAKE_LINKS).stdout)
    assert [r["status"] for r in rows if r["kind"] == "limit"] == ["stopped_at_401"] and sum(r["kind"] == "request" for r in rows) == 1, rows
    many = [{"attachment": str(n), "status": s, "url": MAIN + "/sites/a/%s/%d.aspx" % (lib, n), **facts.place(MAIN + "/sites/a/%s/%d.aspx" % (lib, n))}
            for n in range(40) for s, lib in ((400, "SitePages"), (423, "Documents"))]
    picked = link_probe.pick(many)
    assert len(picked) == 2 * link_probe.PER_CLASS and {picked[0]["container"], picked[1]["container"]} == {"SitePages", "default_library"}


FAKE_ARCHIVE = """
import json
B = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:A/folders"
class R:
    def __init__(self, status, body):
        self.status_code, self._body, self.headers, self.content = status, body, {"request-id": "12345678-aaaa-bbbb-cccc-1234567890ab"}, json.dumps(body).encode()
    def json(self): return self._body
class ReadTimeout(Exception): pass
def kid(n, **more): return {"id": "kid-%d" % n, "parentFolderId": more.pop("parent"), "displayName": "Jane", "totalItemCount": 1, "childFolderCount": 0, **more}
class Http:
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False
    async def request(self, method, url, headers=None, timeout=None):
        assert method == "GET" and url.startswith("https://graph.microsoft.com/beta/admin/")
        folder, _, tail = url[len(B) + 1:].partition("/")
        if tail.startswith("childFolders/delta") and "token" not in url:
            return R(200, {"value": [kid(1, parent=folder)], "@odata.nextLink": "https://graph.microsoft.com/beta/admin/Exchange/Mailboxes('MBX:A')/folders('%s')/childFolders/delta?$skiptoken=token" % folder})
        if tail.startswith("childFolders/delta") or "childFolders/delta" in url:
            return R(200, {"value": [kid(9, parent="twin", parentMailboxUrl="https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:Z")], "@odata.deltaLink": "x"})
        if tail.startswith("childFolders"):
            return R(200, {"value": [kid(1, parent=folder), kid(2, parent=folder)]})
        if folder == "f-slow": raise ReadTimeout("Jane")
        if folder == "f-denied": return R(403, {"error": {"code": "ErrorAccessDenied", "message": "Jane"}})
        if folder == "f-other": return R(200, {"id": "f-twin", "displayName": "Budget", "childFolderCount": 5, "totalItemCount": 0})
        if folder == "f-nocount": return R(200, {"id": "f-nocount", "displayName": "Budget", "totalItemCount": 3, "x": "y" * 70000})
        if folder == "f-enc_-": return R(200, {"id": "f-enc/+", "displayName": "Budget", "childFolderCount": 5, "totalItemCount": 0})
        return R(200, {"id": folder, "displayName": "Budget", "childFolderCount": 2 if folder == "f-full" else 5, "totalItemCount": 0})
class GraphClient:
    def __init__(self, *a): pass
    async def _get_token(self): return "token"
    def _http_session(self): return Http()
"""


def check_archive_hypotheses():
    """Why 13 folders never settle: the by-id read answers another id, has no count, or does not answer; one refused folder
    does not end the check; the delta listing is read to its end."""
    import hashlib
    base = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:A/folders"
    h = lambda v: hashlib.sha256(v.encode()).hexdigest()
    folders = ["f-other", "f-nocount", "f-slow", "f-denied", "f-enc_-", "f-plain", "f-full"]
    picked = [{"key": f, "user": "C", "phases": ["children"], "base": base, "listing": None, "folder": f, "tid": "t", "name": h("Budget"),
               "known": [h("kid-1"), h("kid-2"), h("kid-3")]} for f in folders]
    p = in_fake_pod(archive_probe.script(picked, {"C": [h("f-twin")[:16]]}), FAKE_ARCHIVE)
    rows = archive_probe.parse(p.stdout)
    assert rows and rows[-1]["kind"] == "done", (rows, p.stderr[-800:])
    by = {r["folder"]: r for r in archive_probe.summarise(picked, [r for r in rows if r["kind"] == "request"])}
    assert {k: v["count_check"] for k, v in by.items()} == {
        "f-other": "answers_another_id", "f-nocount": "no_count", "f-slow": "no_answer", "f-denied": "refused",
        "f-enc_-": "answers_another_id", "f-plain": "readable_now", "f-full": "readable_now"}, {k: v["count_check"] for k, v in by.items()}
    other = by["f-other"]["used"]["folder"]
    assert (other["id_matches"], other["returned_id_is_another_folder_of_this_backup"], other["name_matches"], other["child_count_present"]) == (False, True, True, True), other
    assert by["f-enc_-"]["used"]["folder"]["id_differs_only_in_encoding"] is True and other["id_differs_only_in_encoding"] is False
    assert by["f-nocount"]["used"]["folder"]["child_count_present"] is False and by["f-nocount"]["used"]["folder"]["over_64_kib"] is True
    assert by["f-slow"]["used"]["folder"]["outcome"] == "timeout" and by["f-slow"]["used"]["folder"]["status"] is None
    assert by["f-plain"]["verdict"].startswith("microsoft_gap") and by["f-full"]["verdict"].startswith("complete_now"), by["f-full"]["verdict"]
    order = [r["what"] for r in rows if r["kind"] == "request"]   # the deciding reads of every folder come before the longer delta reads
    assert order == ["folder", "childFolders"] * len(folders) + ["delta"] * len(folders), order
    delta = by["f-plain"]["used"]["delta"]
    assert (delta["finished"], delta["pages"], delta["entries"], delta["direct_children"], delta["known_children_missing"], delta["children_on_another_mailbox"]) == (
        True, 2, 2, 1, 2, 1), delta
    assert not any(leak in json.dumps(rows) for leak in ("Jane", "Budget", "MBX", "kid-", "twin")), rows
    assert any("answers_another_id" in x for x in archive_probe.lines({"status": "ok", "summary": list(by.values())}))


def check_archive_folder_changed_since_the_backup():
    """Seen live on own test folders (2026-12-23): a deleted folder still answers by id under another parent, and a folder's items
    row can come before its children row. The first page has to say what changed, or 'complete now' reads as nothing wrong."""
    import hashlib
    h = lambda v: hashlib.sha256(v.encode()).hexdigest()
    base = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:A/folders"
    def row(phase, folder, declared, listed, **more):
        return {"pilot": "C", "scope_key": phase + folder, "phase": phase, "base_url": base, "folder_id": folder, "request_base": base, "tid": "t",
                "gap_kind": "count_metadata_unavailable", "declared_count": declared, "observed_count": listed, "name": "Budget", "parent_id": "home", "known": None, **more}
    old, review.q = review.q, lambda *a: {"status": "ok", "rows": [
        row("items", "f-moved", 9, 8), row("children", "f-moved", 2, 1, known=["kid-1"]), row("children", "f-still", 2, 2, known=["kid-1", "kid-2"])]}
    try:
        picked = archive_probe.items({"C": "11111111-1111-1111-1111-111111111111"}, "t")[1]
    finally:
        review.q = old
    assert [p["phases"] for p in picked] == [["items", "children"], ["children"]] and picked[0]["known"] == [h("kid-1")], picked
    assert picked[0]["backup"] == {"items": {"declared": 9, "listed": 8}, "children": {"declared": 2, "listed": 1}}
    graph = FAKE_ARCHIVE.replace('return R(200, {"id": folder, "displayName": "Budget", "childFolderCount": 2 if folder == "f-full" else 5, "totalItemCount": 0})',
                                 'return R(200, {"id": folder, "displayName": "Jane" if folder == "f-moved" else "Budget", "parentFolderId": "bin" if folder == "f-moved" else "home", '
                                 '"childFolderCount": 2, "totalItemCount": 11})')
    assert graph != FAKE_ARCHIVE
    rows = archive_probe.parse(in_fake_pod(archive_probe.script(picked), graph).stdout)
    what = [r["what"] for r in rows if r["kind"] == "request"]
    assert what.index("items_delta") > max(n for n, w in enumerate(what) if w == "delta"), what   # the longest reads last
    moved, still = archive_probe.summarise(picked, [r for r in rows if r["kind"] == "request"])
    assert moved["changed"] == ["under_another_parent", "other_name", "1_more_children", "more_items"] and still["changed"] == [], (moved, still)
    text = "\n".join(archive_probe.lines({"status": "ok", "summary": [moved, still]}))
    assert "since the backup: under_another_parent, other_name, 1_more_children, more_items" in text, text
    assert not any(leak in json.dumps(rows) + text for leak in ("Jane", "Budget", "home", "MBX", "kid-1")), rows


def check_archive_probe_reads_a_finished_run():
    """An archive run in progress lists hundreds of folders as not complete: they are not gaps and would fill the cap."""
    assert "s.status::text IN ('PARTIAL','COMPLETED')" in archive_probe.ITEMS_SQL and "f.state='unresolved'" in archive_probe.ITEMS_SQL


HOME = "aaaaaaaa-0000-0000-0000-000000000001"


def refused_snaps():
    """The newest finished runs of D and E as both 731bba0e and the next build record them; another-organization chats have no attempt row."""
    listed = lambda *ids: ["19:secret%s@thread.v2" % i for i in ids]
    base = {"kind": "USER_CHATS", "run_type": "INCREMENTAL", "wall_s": 9, "status": "PARTIAL", "created_at": "2026-12-22T09:00:00", "started_at": "2026-12-22T09:00:00"}
    return [dict(base, pilot="D", sid="d-1", chat_scope={"planned": 50, "external": listed("ox", "o1", "o2", "o3", "o4", "o5"), "export_empty": listed("ox", "o1", "o2", "o3", "o4", "o5", "h1", "h2"),
                 "inaccessible": [{"chat_id": listed(i)[0], "reason": "Microsoft refused access; its Teams export shows no messages to this user"} for i in ("h1", "h2")],
                 "export_fallback": listed("r1"), "incomplete": [
                     {"chat_id": listed("p1")[0], "reason": "message enumeration incomplete (403 Forbidden \u00d71)"},
                     {"chat_id": listed("p2")[0], "reason": "attachments unresolved: 1 (403 accessDenied \u00d71)"}]}),
            dict(base, pilot="E", sid="e-1", chat_scope={"planned": 9, "external": listed("ox"), "export_empty": [], "inaccessible": [], "incomplete": []}),
            dict(base, pilot="F", sid="f-1", status="COMPLETED", chat_scope={"planned": 9})]


def check_refused_record():
    """A chat of another organization that Microsoft refuses has no saved attempt: only the run's own record counts all."""
    f = facts.analyse(refused_snaps(), [], [], [{"chat_id": "19:secretp1@thread.v2", "status": "403", "code": "Forbidden", "pilots": ["D"], "cycles": 2}],
                      [], [], [], None, dict(OK, queries={}))
    d = f["B_refused_chats"]["by_user"]["D"]
    assert d["newest_run_record"] == {"refused": 9, "other_organization": 6, "export_empty": 2, "keeps_run_partial": 1, "read_through_teams_export": 1}, d
    assert d["refused_chats"] == 1 and f["B_refused_chats"]["by_user"]["F"]["newest_run_record"]["refused"] == 0
    assert set(facts.REFUSED_NOW) == {"D", "E"} and facts.REFUSED_NOW["D"]["19:secreth1@thread.v2"] == ("export_empty", "nothing")
    assert facts.REFUSED_NOW["E"]["19:secretox@thread.v2"] == ("other_organization", "not_recorded")
    text = "\n".join(facts.verdict_lines(f, []))
    assert "refused chats in the newest finished run: 9 (complete, from the run's record) = 6 other organization + 2 not listed as other organization, Teams export empty + 1 keeping the run PARTIAL; 1 more read through the Teams export" in text, text
    assert "secret" not in json.dumps(f, default=str) + text


FAKE_CHATS = """
import json, base64, urllib.parse
CALLS = []
class R:
    def __init__(self, status, body):
        self.status_code, self._body, self.headers, self.content = status, body, {"request-id": "12345678-aaaa-bbbb-cccc-1234567890ab"}, b"x"
    def json(self): return self._body
def err(status, code, inner, message): return R(status, {"error": {"code": code, "message": message, "innerError": {"code": inner} if inner else {}}})
class ReadTimeout(Exception): pass
def last(kind, **more): return {"id": "1", "messageType": kind, "body": {"content": "SecretBody of Jane"}, "from": {"user": {"displayName": "Jane"}}, **more}
OTHER, HOME = "bbbbbbbb-0000-0000-0000-000000000002", "AAAAAAAA-0000-0000-0000-000000000001"
CHATS = {"o1": (OTHER, "meeting", None), "ox": (OTHER, "meeting", last("message")), "o2": (OTHER, "oneOnOne", last("unknownFutureValue")), "o3": (None, "unknownFutureValue", last("message")),
         "o4": (OTHER, "group", last("message", isDeleted=True)), "h1": (HOME, "group", None), "h2": (HOME, "SecretType", last("message")), "p1": (HOME, "meeting", None)}
class Http:
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False
    async def request(self, method, url, headers=None, timeout=None):
        assert method == "GET"
        CALLS.append(url)
        path = urllib.parse.unquote(url.split("graph.microsoft.com/v1.0", 1)[1])
        name = path.split("19:secret")[1].split("@")[0]
        if name == "o5": raise ReadTimeout("SecretBody of Jane")
        tenant, kind, preview = CHATS[name]
        if path.startswith("/users/"):
            assert path.endswith("?$select=id,chatType,tenantId&$expand=lastMessagePreview")
            return R(200, {"id": "19:secret" + name, "chatType": kind, "tenantId": tenant, "lastMessagePreview": preview})
        if path.endswith("/messages?$top=1"):
            return err(403, "Forbidden", "1", "Tenant Id mismatch for Jane" if name == "ox" else "InsufficientPrivileges")
        return err(404, "NotFound", None, "Chat with Id '19:secret' could not be found") if tenant is None else R(200, {"id": "x"})
class GraphClient:
    def __init__(self, *a): pass
    async def _get_token(self): return "token"
    def _http_session(self): return Http()
"""


def picked_chats():
    import chat_probe
    facts.analyse(refused_snaps(), [], [], [], [], [], [], None, dict(OK, queries={}))
    return [dict(x, uid="user-" + x["user"], tid=HOME) for x in chat_probe.pick(facts.REFUSED_NOW)]


def check_chat_probe_order():
    """The unexplained chats (not another organization's) first, then evenly over users; a chat two users share is asked once."""
    picked = picked_chats()
    assert [p["record"] for p in picked[:3]] == ["keeps_run_partial", "export_empty", "export_empty"] and len(picked) == 9, picked
    shared = next(p for p in picked if "secretox" in p["chat"])
    assert sorted(shared["users"]) == [("D", "nothing"), ("E", "not_recorded")], shared
    many = {u: {"19:%s-%d" % (u, n): ("other_organization", "nothing") for n in range(300)} for u in "AB"}
    import chat_probe
    assert [p["user"] for p in chat_probe.pick(many)[:4]] == ["A", "B", "A", "B"]


def check_chat_probe():
    """In-pod: whose chat it is, whether Microsoft lists a last message, and the direct answer of a small sample. The preview holds
    message text: it is classified in memory and nothing of it comes back."""
    import chat_probe
    picked = [dict(p, sample=True) for p in picked_chats()]
    p = in_fake_pod(chat_probe.script(picked, 200, 240), FAKE_CHATS)
    rows = chat_probe.parse(p.stdout)
    assert rows and rows[-1]["kind"] == "done", (rows, p.stderr[-800:])
    out = chat_probe.summarise(picked, rows)
    table = {(r["user"], r["host"], r["chat_type"], r["last_message"], r["export"]): r["chats"] for r in out["table"]}
    assert table == {("D", "other_organization", "meeting", "none", "nothing"): 1, ("D", "other_organization", "meeting", "user_message", "nothing"): 1,
                     ("E", "other_organization", "meeting", "user_message", "not_recorded"): 1, ("D", "other_organization", "oneOnOne", "system_event", "nothing"): 1,
                     ("D", "no_organization_listed", "unknownFutureValue", "user_message", "nothing"): 1, ("D", "other_organization", "group", "deleted_message", "nothing"): 1,
                     ("D", "this_organization", "group", "none", "nothing"): 1,
                     ("D", "this_organization", "other", "user_message", "nothing"): 1, ("D", "this_organization", "meeting", "none", "not_recorded"): 1}, table
    direct = {(r["host"], r["what"], r["status"], r["code"], r["inner_code"], r["message_class"]) for r in out["direct"]}
    assert ("other_organization", "messages", 403, "Forbidden", "1", "tenant_id_mismatch") in direct, direct
    assert ("no_organization_listed", "chat", 404, "NotFound", None, "could_not_be_found") in direct, direct
    text = "\n".join(chat_probe.lines(dict(out, status="ok", requests_sent=20)))
    assert "User D: asked 8 of 9 refused chats" in text and "chat list entry not shown" not in text and "this organization 3 (2 no message, 1 a user message the export did not return)" in text, text
    assert "the backup's read, repeated for a sample" in text and "this organization 403 Forbidden/1 insufficient_privileges x3" in text, text
    raw = p.stdout.decode() + p.stderr.decode() + json.dumps(rows) + json.dumps(out) + text
    assert not any(leak in raw for leak in ("Secret", "secret", "Jane", "19:", "user-D", "aaaaaaaa", "bbbbbbbb")), raw


def check_chat_probe_budget():
    """Every refused chat plus the sample, a ceiling, and a window that follows from the pace; what a limit cuts off is counted."""
    import chat_probe
    picked = picked_chats()
    rows = chat_probe.parse(in_fake_pod(chat_probe.script(picked, 3, 240), FAKE_CHATS).stdout)
    assert sum(r["kind"] == "request" for r in rows) == 3 and rows[-1]["requests"] == 3, rows
    text = "\n".join(chat_probe.lines(dict(chat_probe.summarise(picked, rows), status="ok", requests_sent=3)))
    assert "User E: asked 0 of 1 refused chats" in text, text
    requests, seconds = chat_probe.limits(700, 50)
    assert 800 <= requests <= 900 and requests / 2 < seconds <= 1800, (requests, seconds)
    assert chat_probe.limits(9000, 50) == (3000, 1800) and chat_probe.limits(1, 1)[1] >= 60
    assert 5 <= chat_probe.minutes(700, 50) <= 9
    many = {u: {"19:%s-%d" % (u, n): ("other_organization", "nothing") for n in range(300)} for u in "AB"}
    assert len(chat_probe.pick(many)) == 600 and sum(p["sample"] for p in chat_probe.pick(many)) == 6


def fake_answers(*statuses):
    """FAKE_CHATS whose list entries answer these statuses in turn, then normally."""
    return FAKE_CHATS.replace("        tenant, kind, preview = CHATS[name]\n", """        if path.startswith("/users/") and len([c for c in CALLS if "/users/" in c]) <= len(PLAN):
            status = PLAN[len([c for c in CALLS if "/users/" in c]) - 1]
            if status: return err(status, "tooManyRequests" if status == 429 else "serverError", None, "SecretBody")
        tenant, kind, preview = CHATS.get(name, CHATS["o1"])
""").replace("CALLS = []", "CALLS, PLAN = [], %r" % (list(statuses),)).replace('if name == "o5": raise ReadTimeout("SecretBody of Jane")', "")


def check_chat_probe_stops_and_retries():
    """Throttling without a wait and a failing service end the check; a single failure is asked again at the end."""
    import chat_probe
    picked = [dict(p, sample=False) for p in picked_chats()]
    def go(*statuses):
        rows = chat_probe.parse(in_fake_pod(chat_probe.script(picked, 200, 240), fake_answers(*statuses)).stdout)
        out = chat_probe.summarise(picked, rows)
        return next((r["status"] for r in rows if r["kind"] == "limit"), None), out["asked"], sum(r["kind"] == "request" for r in rows)
    assert go(0, 429, 429, 429) == ("throttled", 1, 4), go(0, 429, 429, 429)
    assert go(500, 503, 502, 500, 500) == ("server_errors", 0, 5)
    assert go(0, 429, 0, 500) == (None, 9, 11)     # both chats answered on the second try


def kubectl(folder, body):
    path = os.path.join(folder, "kubectl")
    with open(path, "w") as f:
        f.write("#!%s\nimport sys, time\nargs = sys.argv[1:]\nif 'can-i' in args: print('yes'); sys.exit()\nsys.stdin.read()\n%s\n" % (sys.executable, body))
    os.chmod(path, 0o755)
    return [path, "--context=x", "--request-timeout=30s"]


def check_exec_keeps_what_arrived():
    """The pod's lines are read as they come: Ctrl-C, a cut connection or a hanging pod leaves the answers so far. kubectl's 30 s
    request timeout is for short calls and not passed to a long exec."""
    say = "print('{\"kind\": \"request\", \"args\": \"%s\"}' % ('timeout' if any('request-timeout' in a for a in args) else 'none'), flush=True)"
    with tempfile.TemporaryDirectory() as tmp:
        ran, raw = archive_probe.run(kubectl(tmp, say + "\nsys.exit(1)"), {"p": "regular-1"}, "x")
        assert ran["status"] == "ok" and ran["ended"] == "connection_ended" and b'"none"' in raw, (ran, raw)
        def stop(line):
            raise KeyboardInterrupt
        began = time.time()
        ran, raw = archive_probe.run(kubectl(tmp, say + "\ntime.sleep(60)"), {"p": "regular-1"}, "x", 240, stop)
        assert ran["status"] == "ok" and ran["ended"] == "interrupted_by_the_operator" and raw and time.time() - began < 20, ran
        # The pod goes on after kubectl has left (seen on a real cluster): its own script, and only that, is told to stop.
        log = os.path.join(tmp, "calls")
        body = "open(%r, 'a').write(' '.join(args) + chr(10))\nprint('{\"kind\": \"start\", \"pid\": 4711}', flush=True)\nif '-c' in args[-3:-1]: sys.exit()\ntime.sleep(60)" % log
        ran, raw = archive_probe.run(kubectl(tmp, body), {"p": "regular-1"}, "x", 240, stop)
        calls = open(log).read()
        assert calls.count("exec") == 2 and calls.rstrip().endswith(" 4711") and "cmdline" in calls, calls
        ran, raw = archive_probe.run(kubectl(tmp, say + "\ntime.sleep(60)"), {"p": "regular-1"}, "x", -39)
        assert ran["ended"] == "connection_ended" and raw, ran
        ran, raw = archive_probe.run(kubectl(tmp, "print('{\"kind\": \"done\"}')"), {"p": "regular-1"}, "x")
        assert ran["ended"] is None, ran


def check_probes_need_no_late_database_read():
    """The customer's earlier run used up the database budget before the checks: what they ask about is read at the start."""
    import link_probe, chat_probe
    old = review.q, archive_probe.run, archive_probe.PREPARED, facts.WHO
    late = []
    def gone(*a, **k):
        late.append(a[0][:40])
        return {"status": "database_budget_exhausted", "rows": []}
    folder = {"pilot": "C", "scope_key": "s", "phase": "children", "base_url": "b", "folder_id": "f", "tid": "t", "known": []}
    try:
        review.q = lambda sql, *a, **k: {"status": "ok", "rows": [{"pilot": "C", "ids": ["f"]}] if "AS ids" in sql else [folder]}
        archive_probe.prepare({"C": "11111111-1111-1111-1111-111111111111"}, "t")
        review.q, archive_probe.run = gone, lambda *a, **k: ({"status": "ok", "ended": None}, b'{"kind": "done", "requests": 0}')
        facts.analyse(refused_snaps(), [], [], [], [], [], [], None, dict(OK, queries={}))
        facts.WHO = {u: {"uid": "u-" + u, "tid": "t"} for u in "CDE"}
        facts.PROBE[:] = [{"attachment": "a", "status": 400, "url": MAIN + "/sites/a", **facts.place(MAIN + "/sites/a")}]
        with tempfile.TemporaryDirectory() as tmp:
            k = kubectl(tmp, "")
            assert archive_probe.collect(k, {}, {"C": "x"}, "t")["status"] == "ok" and link_probe.collect(k, {}, "t")["status"] == "ok"
            assert chat_probe.collect(k, {})["status"] == "ok" and not late, late
    finally:
        review.q, archive_probe.run, archive_probe.PREPARED, facts.WHO = old


def main_module():
    import importlib.util
    spec = importlib.util.spec_from_file_location("collector_main", os.path.join(os.path.dirname(os.path.abspath(__file__)), "__main__.py"))
    main = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(main)
    return main


def check_interrupt_still_writes_the_zip():
    import pathlib, signal, threading, zipfile
    from types import SimpleNamespace
    main = main_module()
    def active(args, data, k, names, crashed):
        data["active_steps"] = {"summary": "x"}
        data["archive_probe"] = {"status": "ok", "summary": [], "requests_sent": 3}
        raise KeyboardInterrupt
    main.active = active
    args = SimpleNamespace(read_only=True, no_exec=True, no_stack_dump=False, probe=True, archive_probe=True, link_probe=True, chat_probe=None, worker_log=None)
    old, hup = {n: signal.getsignal(n) for n in (signal.SIGINT, signal.SIGTERM)}, signal.SIGHUP
    del signal.SIGHUP   # as on Windows
    with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        out = pathlib.Path(tmp) / "e.zip"
        try:
            code = main.finish(args, threading.Event(), None, {"lock_evidence": {}}, set(), [], ["/usr/bin/false"], out)
        finally:
            signal.SIGHUP = hup
            for n, handler in old.items():
                signal.signal(n, handler)
        page = zipfile.ZipFile(out).read("START-HERE.txt").decode()
        assert code == 0 and "archive_probe.json" in zipfile.ZipFile(out).namelist(), code
    assert "stopped by the operator" in page and "refused-chat check not done: not_run" in page and "--archive-probe): 0 folders, 3 GET" in page, page[:1500]


def check_chat_probe_says_when_not_done():
    import chat_probe
    bare = [dict(x, chat_scope={"planned": None}) for x in refused_snaps()]     # e.g. a run split into parts: no record is not "none refused"
    facts.analyse(bare, [], [], [], [], [], [], None, dict(OK, queries={}))
    assert chat_probe.collect(["kubectl"], {})["status"] == "run_record_missing"
    for result in ({"status": "collector_error"}, {"status": "exec_no"}, {"status": "not_run"}):
        assert chat_probe.lines(result) == ["Refused-chat check: refused-chat check not done: " + result["status"]]
    stopped = dict(chat_probe.summarise(picked_chats(), []), status="ok", requests_sent=0, stopped="interrupted_by_the_operator")
    assert "stopped: interrupted_by_the_operator after 0 of 9" in chat_probe.lines(stopped)[0], chat_probe.lines(stopped)
    assert chat_probe.lines({"status": "no_refused_chat"}) == ["Refused-chat check: no refused chat in the newest finished runs, nothing asked"]


def check_a_check_that_did_not_run_is_named():
    import link_probe
    for probe, flag in ((archive_probe, "--archive-probe"), (link_probe, "--link-probe")):
        text = probe.lines({"status": "not_run", "why": "Read-only run (no Kubernetes context, active checks not possible)."})[0]
        assert flag in text and "not_run" in text and "no Kubernetes context" in text


def check_flags():
    """Both opt-in checks run with --read-only when asked for by name, and nothing else does."""
    from types import SimpleNamespace
    import link_probe
    main = main_module()
    ran = []
    import chat_probe
    keep = archive_probe.collect, archive_probe.plan, link_probe.collect, link_probe.plan, main.time.sleep, chat_probe.collect, chat_probe.plan
    budgets = []
    def chats(k, names):
        ran.append("chat")
        if budgets:
            raise RuntimeError("Jane")
        return {"status": "ok", "requests_sent": 5}
    chat_probe.collect, chat_probe.plan = chats, lambda: (700, 50)
    archive_probe.collect = lambda *a: ran.append("archive") or {"status": "ok", "requests_sent": 1}
    link_probe.collect = lambda *a: ran.append("link") or {"status": "ok", "requests_sent": 40, "seconds": 30.0}
    archive_probe.plan, link_probe.plan, main.time.sleep = (lambda *a: ("ok", [], 0, 0)), (lambda: ([], 0)), (lambda s: None)
    def go(**flags):
        ran.clear()
        args = SimpleNamespace(**{"read_only": True, "no_stack_dump": False, "probe": True, "archive_probe": False, "link_probe": False, "chat_probe": None, **flags})
        data = {}
        with contextlib.redirect_stdout(io.StringIO()) as printed:
            main.active(args, data, ["kubectl"], {}, [])
        return list(ran), data["active_steps"], printed.getvalue()
    try:
        assert go()[0] == [] and go(archive_probe=True, link_probe=True)[0] == ["archive", "link", "chat"]
        assert go(chat_probe=True)[0] == ["chat"]
        budgets.append("the chat check fails")
        ran_, steps, printed = go(link_probe=True)
        assert ran_ == ["link", "chat"] and "last message" in printed and "700 chats" in printed and "about 8 minutes" in printed, printed
        assert "collector_error" in steps["summary"] and steps["link_probe"]["requests"] == 40, steps
        archive_probe.collect = lambda *a: ran.append("archive") or {"status": "ok", "stopped": "interrupted_by_the_operator", "requests_sent": 1}
        try:
            go(archive_probe=True, link_probe=True)
            raise AssertionError("the next check started after Ctrl-C")
        except KeyboardInterrupt:
            assert ran == ["archive"], ran
        ran_, steps, printed = go(link_probe=True, chat_probe=False)
        assert ran_ == ["link"] and "last message" not in printed and "--link-probe" in printed and "Stack dump" not in printed and "NOT strictly read-only" not in steps["summary"], steps
    finally:
        archive_probe.collect, archive_probe.plan, link_probe.collect, link_probe.plan, main.time.sleep, chat_probe.collect, chat_probe.plan = keep


def check_run_reasons_hold_no_names():
    """The customer's page showed the start of a lower-case folder name: lower-case words pass as vocabulary, and the backup cuts its reason mid-word."""
    reason = ("13 folders count_metadata_unavailable (Budget Jane/Merger (old), Term - jdoe; x - Archive); 1,204 items export_item_error:ItemNotFound "
              "(inbox/secretdeal 1,000); 6 folders HTTP 404 (Term - jdoe - Archive/Archive, secretna\u2026")
    line = 'resource_done type=USER_ARCHIVE status=PARTIAL reason="%s" duration_s=12.5' % reason
    for text in (review.reason_class(reason), review.template(reason), review.scrub(reason), review.scrub(line), review.reason_class(reason[:60]), review.template(line)):
        assert not any(leak in text for leak in ("jdoe", "secret", "Budget", "Merger", "inbox", "(old)")), text
        assert "folders count_metadata_unavailable ([names])" in text, text
    assert review.reason_class(reason) == ("N folders count_metadata_unavailable ([names]); N,N items export_item_error ([names]); N folders HTTP N ([names])"), review.reason_class(reason)
    assert "duration_s=12.5" in review.scrub(line)
    assert review.reason_class("attachments unresolved: 4 (3 invalidRequest)") == review.reason_class("attachments unresolved: 9 (1 invalidRequest)")
    assert review.template("attachments unresolved: 4 (3 invalidRequest)") == "attachments unresolved: N (N invalidRequest)"


def check_a_left_out_chat_check_is_named():
    """The customer's page did not mention the check at all: left out by option, it has to say so, and what it could have asked."""
    import chat_probe
    picked_chats()
    refused = len(chat_probe.pick(facts.REFUSED_NOW))
    assert refused, "the run record of both builds names every refused chat"
    text = chat_probe.lines({"status": "left_out"})
    assert text == ["Refused-chat check: left out with --no-chat-probe. It could ask Microsoft about %d refused chats of the newest finished runs (whose chat, is "
                    "there a message; never why it refuses)" % refused], text
    main = main_module()
    from types import SimpleNamespace
    flags = lambda **more: SimpleNamespace(archive_probe=False, link_probe=True, chat_probe=None, **more)
    data = {"active_steps": {"summary": "x"}}
    main.name_what_did_not_run(SimpleNamespace(archive_probe=False, link_probe=True, chat_probe=False), data)
    assert data["chat_probe"] == {"status": "left_out"} and data["link_probe"]["status"] == "not_run" and "archive_probe" not in data, data
    data = {"active_steps": {"summary": "x"}}
    main.name_what_did_not_run(flags(), data)
    assert data["chat_probe"]["status"] == "not_run", data


FAKE_TREES = """
import urllib.parse
CALLS = []
class R:
    def __init__(self, status, body):
        self.status_code, self._body, self.content, self.headers = status, body, b"x", {"request-id": "12345678-aaaa-bbbb-cccc-1234567890ab"}
    def json(self): return self._body
ROOT = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/"
def f(key, parent, box, items, known=None): return {"id": key, "parentFolderId": parent, "displayName": "Jane", "parentMailboxUrl": ROOT + box, "totalItemCount": items, "wellKnownName": known}
TREES = {"MBX:Main": [f("m-top", "m-root", "MBX:Main", 0, "archivemsgfolderroot"), f("m-1", "m-top", "MBX:Main", 10), f("m-2", "m-top", "MBX:Aux", 0), f("m-3", "m-2", "MBX:Main", 500), f("m-4", "m-2", "MBX:Main", 70)],
         "MBX:Aux": [f("a-top", "a-root", "MBX:Aux", 0, "archivemsgfolderroot"), f("a-2", "a-top", "MBX:Aux", 30), f("a-3", "a-2", "MBX:Main", 0)]}
class Http:
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False
    async def request(self, method, url, headers=None, timeout=None):
        assert method == "GET"
        CALLS.append(url)
        box, _, tail = url[len(ROOT):].partition("/folders")
        if tail.startswith("/delta"):
            assert headers["Prefer"] == "odata.maxpagesize=200", headers
            rows = TREES[box]
            if "skiptoken" in tail: return R(200, {"value": rows[2:], "@odata.deltaLink": url})
            return R(200, {"value": rows[:2], "@odata.nextLink": ROOT.replace("exchange/mailboxes", "Exchange/Mailboxes") + box + "/folders/delta?$skiptoken=x"})
        key, _, rest = tail[1:].partition("/")
        if rest.startswith("childFolders"):
            if key == "a-root": return R(503, {"error": {"code": "serviceNotAvailable"}})
            return R(200, {"value": [f("ri", key, box, 0, "archiverecoverableitemsroot"), f("other", key, box, 9)] if key == "m-root" else
                           [dict(f("p", key, box, 40), childFolderCount=0), dict(f("v", key, box, 2), childFolderCount=1)]})
        if rest.startswith("items/delta"): return R(200, {"value": [{"id": "i-%d" % n} for n in range(2, 6)], "@odata.deltaLink": url})
        return R(200, {"value": [{"id": "i-%d" % n} for n in range(3)]})
class GraphClient:
    def __init__(self, *a): pass
    async def _get_token(self): return "t"
    def _http_session(self): return Http()
"""


def check_archive_count():
    """What Microsoft counts in every mailbox of a pilot user's archive, next to what the backup has: counts only."""
    import archive_count
    box = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/%s/folders"
    old, review.q = review.q, lambda sql, *a: {"status": "ok", "rows": [{"pilot": "C", "stored": 45, "tid": "t", "main": box % "MBX:Main", "boxes": [box % "MBX:Aux", box % "MBX:Main"],
        "ids": ["m-1", "m-2", "a-2", "a-3"], "short": [{"scope": "a" * 64, "base": box % "MBX:Main", "folder": "m-1", "declared": 6}]}]}
    try:
        status, asks, backup = archive_count.items({"C": "11111111-1111-1111-1111-111111111111"}, "t")
    finally:
        review.q = old
    p = in_fake_pod(archive_count.script(asks, backup), FAKE_TREES)
    rows = archive_count.parse(p.stdout)
    assert rows and rows[-1]["kind"] == "done", (rows, p.stderr[-800:])
    total = archive_count.summarise(asks, backup, rows)
    user, = total
    assert (user["user"], user["backup_items"], user["microsoft_items"], user["items_in_folders_not_opened"], user["folders_not_opened"]) == ("C", 45, 610, 570, 2), user
    assert [(b["mailbox"], b["folders"], b["held_here"], b["items"], b["items_not_opened"], b["recoverable_items"], b["recoverable_folders_below"]) for b in user["mailboxes"]] == [
        ("main", 4, 3, 580, 570, 42, 1), ("auxiliary 1", 2, 1, 30, 0, None, None)], user
    assert [(f["counted"], f["listed"], f["in_delta"], f["together"]) for f in user["short_folders"]] == [(6, 3, 4, 6)], user
    text = "\n".join(archive_count.lines({"status": "ok", "users": total, "requests_sent": rows[-1]["requests"]}))
    assert "User C: the backup holds 45 items; Microsoft counts 610 in 2 mailboxes, 570 of them in 2 folders the backup did not open" in text, text
    assert "Recoverable Items" in text and "not answered" in text and rows[-1]["requests"] <= archive_count.MAX_REQUESTS, text
    assert not any(leak in json.dumps(rows) + json.dumps(total) + text for leak in ("Jane", "MBX", "m-1", "m-3", "i-1", "a-2")), rows
    assert archive_count.lines({"status": "not_run"}) == ["Archive item count (--archive-probe): not done: not_run"]


CHECKS = (check_run_reasons_hold_no_names, check_a_left_out_chat_check_is_named, check_archive_count, check_new_build, check_old_build, check_lookup_answers, check_same_file_counted_once, check_archive_record_wording,
          check_detectors, check_lookup_on_old_builds, check_throttle_trace, check_teams_size_limit, check_archive_probe,
          check_container_classes, check_link_places, check_locked_sites, check_refused_by_user, check_group_posts, check_checklist, check_settle_follows_the_probe,
          check_fixed_file_is_not_open, check_timeout_is_loud, check_statement_limit, check_link_probe, check_link_probe_stops,
          check_archive_hypotheses, check_archive_folder_changed_since_the_backup, check_archive_probe_reads_a_finished_run, check_a_check_that_did_not_run_is_named,
          check_refused_record, check_chat_probe_order, check_chat_probe, check_chat_probe_budget, check_chat_probe_stops_and_retries, check_chat_probe_says_when_not_done,
          check_exec_keeps_what_arrived, check_probes_need_no_late_database_read, check_interrupt_still_writes_the_zip, check_flags)
if __name__ == "__main__":
    import traceback
    failed = 0
    for fn in CHECKS:
        try:
            fn()
            print("ok", fn.__name__)
        except Exception:
            failed += 1
            print("FAILED", fn.__name__, traceback.format_exc()[-900:] if "-v" in sys.argv else traceback.format_exc().strip().splitlines()[-1][:300])
    sys.exit(bool(failed))
