"""Self-checks: database facts (new and old backend builds), answers found only by the file lookup, the archive folder
check, the throttle and size-limit fixes. Run: python3 -I test_facts.py (from the source folder)."""
import json, os, subprocess, sys, tempfile, textwrap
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
    with tempfile.TemporaryDirectory() as tmp:
        os.makedirs(os.path.join(tmp, "shared"))
        open(os.path.join(tmp, "shared", "__init__.py"), "w").close()
        open(os.path.join(tmp, "shared", "config.py"), "w").write(
            "class S:\n    GRAPH_APPS = [{'client_id': 'c', 'client_secret': 's'}]\nsettings = S()\n")
        open(os.path.join(tmp, "shared", "graph_client.py"), "w").write(textwrap.dedent(FAKE_GRAPH))
        used = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:A/folders"
        listing = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:B/folders"
        items = [{"key": "f-abc", "base": used, "listing": listing, "folder": "fid", "tid": "t",
                  "known": [hashlib.sha256(b"kid-known").hexdigest()]}]
        script = archive_probe.POD.replace("__ITEMS__", repr(json.dumps(items))).replace("__MAX__", "200")
        p = subprocess.run([sys.executable, "-"], input=script.encode(), capture_output=True, cwd=tmp, timeout=60)
    rows = archive_probe.parse(p.stdout)
    reqs = [r for r in rows if r.get("kind") == "request"]
    assert len(reqs) == 4, (rows, p.stderr[-500:])
    used_folder = next(r for r in reqs if r["route"] == "used" and r["what"] == "folder")
    assert used_folder["status"] == 404 and used_folder["inner_codes"] == ["folderGone", "deeper"]
    kids = next(r for r in reqs if r["route"] == "listing" and r["what"] == "childFolders")
    assert kids["children_listed"] == 2 and kids["children_not_in_backup"] == 1
    summary = archive_probe.summarise([{"key": "f-abc", "user": "C"}], reqs)
    assert summary[0]["verdict"].startswith("wrong_mailbox_likely"), summary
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


CHECKS = (check_new_build, check_old_build, check_lookup_answers, check_same_file_counted_once, check_archive_record_wording,
          check_detectors, check_lookup_on_old_builds, check_throttle_trace, check_teams_size_limit, check_archive_probe)
if __name__ == "__main__":
    import traceback
    failed = 0
    for fn in CHECKS:
        try:
            fn()
            print("ok", fn.__name__)
        except Exception:
            failed += 1
            print("FAILED", fn.__name__, traceback.format_exc().strip().splitlines()[-1][:300])
    sys.exit(bool(failed))
