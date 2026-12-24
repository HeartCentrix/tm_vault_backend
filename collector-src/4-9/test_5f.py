"""Self-checks for build 5f: the archive questions, and the four backend builds. Run: python3 -I test_5f.py (from the source folder)."""
import contextlib, io, json, os, re, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import archive_count, archive_probe, builds, facts, incident, review
from test_facts import OK, in_fake_pod, main_module

# Folder names as the customer has them: lower case, digits, unicode, and the shape that passed the 5d mask.
NAMES = ("budget merger", "projekt 2026 alpha", "\u00dcn\u00efcode ordner \u65e5\u672c", "inbox/secretdeal 1,000", "Term - jdoe - Archive", "q4plan")
LEAKS = ("budget", "merger", "projekt", "alpha", "ordner", "\u00dcn", "\u65e5\u672c", "secretdeal", "jdoe", "q4plan", "MBX", "m-2", "m-1", "a-2", "i-1", "graph.microsoft")
BOX = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/%s/folders"
SID = "11111111-1111-1111-1111-111111111111"

FAKE = r"""
import json, os
from urllib.parse import unquote
NAMES = %r
MODE = json.loads(%r)
SEEN = {}
class R:
    def __init__(self, status, body, headers=None):
        self.status_code, self._body, self.content = status, body, b"x"
        self.headers = {"request-id": "12345678-aaaa-bbbb-cccc-1234567890ab", **(headers or {})}
    def json(self): return self._body
ROOT = "https://graph.microsoft.com/beta/admin/exchange/mailboxes/"
def err(status, code, **headers):
    return R(status, {"error": {"code": code, "message": "no folder " + NAMES[0] + " for " + NAMES[4]}}, {k.replace("_", "-"): v for k, v in headers.items()})
def f(key, parent, box, items=0, kids=0, known=None, name=0):
    return {"id": key, "parentFolderId": parent, "displayName": NAMES[name], "parentMailboxUrl": ROOT + box, "totalItemCount": items, "childFolderCount": kids, "wellKnownName": known}
M, A, N, B = "MBX:Main", "MBX:Aux", "MBX:New", "MBX:Other"
TREES = {M: [f("m-1", "m-top", M, 10, name=1), f("m-2", "m-top", A, 0, 3, name=2), f("m-21", "m-2", A, 5, name=3), f("m-22", "m-2", M, 500, 2, name=5), f("m-23", "m-2", N, 7),
             f("m-221", "m-22", M, 1), f("m-222", "m-22", M, 1), f("m-cal", "m-1", M, 6), f("m-lost", "m-nobody", M, 1), dict(f("m-gone", "m-1", M), **{"@removed": {"reason": "deleted"}})],
         A: [f("a-2", "a-top", A, 30), f("a-21", "a-2", A, 5)], N: [f("n-1", "n-top", N, 7)], B: [f("b-1", "b-top", B, 4, name=4)]}
TOPS = {"m-top": ("m-root", M, 2, "archivemsgfolderroot"), "a-top": ("a-root", A, 1, "archivemsgfolderroot"), "n-top": ("n-root", N, 1, "archivemsgfolderroot"), "b-top": ("b-root", B, 1, None),
        "m-root": ("m-root", M, 3, "archiveroot"), "a-root": ("a-root", A, 1, "archiveroot"), "n-root": ("n-root", N, 1, "archiveroot"), "b-root": ("b-root", B, 1, NAMES[5])}
RI = {"m-root": [f("m-other", "m-root", M, 9), f("m-ri", "m-root", M, 0, 3, "archiverecoverableitemsroot")], "b-root": [f("b-other", "b-root", B, 9, known=NAMES[1])], "a-root": [], "n-root": []}
KIDS = {(M, "m-2"): ["m-21"], (A, "m-2"): ["a-21"], (A, "a-22"): ["a-221", "a-222"], (M, "m-22"): ["m-221"],
        (M, "m-ri"): [f("m-p", "m-ri", M, 42, 0, "archiverecoverableitemspurges"), f("m-d", "m-ri", M, 2, 1, "archiverecoverableitemsdeletions"), f("m-x", "m-ri", M, 0, 0, NAMES[0])]}
ITEMS = ["i-%%d" %% n for n in range(6)]
class Http:
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False
    async def request(self, method, url, headers=None, timeout=None, follow_redirects=True):
        assert method == "GET" and follow_redirects is False, (method, url)
        with open("calls", "a") as log: log.write(url + "\n")
        prefer = (headers or {}).get("Prefer") or ""
        v1 = "/v1.0/" in url
        box, _, tail = url.replace("/v1.0/", "/beta/").replace("Exchange/Mailboxes", "exchange/mailboxes").partition("mailboxes/")[2].partition("/folders")
        path, _, query = tail.partition("?")
        query = unquote(query)
        for part, answer in MODE.items():
            if part in url:
                SEEN[part] = SEEN.get(part, 0) + 1
                status, more = answer[min(SEEN[part], len(answer)) - 1]
                if status == "junk": return R(200, more)
                if status != 200: return err(status, "ErrorAccessDenied" if status == 403 else NAMES[0], **more)
        if path == "/delta":
            assert prefer == "odata.maxpagesize=200", prefer
            rows = TREES[box]
            if "skiptoken" in query: return R(200, {"value": rows[4:], "@odata.deltaLink": url})
            return R(200, {"value": rows[:4], "@odata.nextLink": ROOT.replace("exchange/mailboxes", "Exchange/Mailboxes") + box + "/folders/delta?$skiptoken=x"} if rows[4:] else {"value": rows, "@odata.deltaLink": url})
        if not path: return R(200, {"value": [e for e in TREES[box] if e["parentFolderId"].endswith("-top")]})
        key, _, rest = path[1:].partition("/")
        key = unquote(key)
        if rest == "childFolders":
            if key in RI: return R(200, {"value": RI[key]})
            if (box, key) == (M, "m-21"): return err(308, "x", location=ROOT + A + "/folders/m-21/childFolders?includeHiddenFolders=true&$top=200")
            if (box, key) in KIDS: return R(200, {"value": [e if isinstance(e, dict) else f(e, key, box) for e in KIDS[box, key]]})
            return R(200, {"value": []}) if key != "a-22" else err(404, "ErrorItemNotFound")
        if rest == "items" and key != "m-cal":
            if key == "m-21" and box == M: return err(308, "x", location=ROOT + A + "/folders/m-21/items?$select=id&$top=1")
            return R(200, {"value": [{"id": "i-1", "subject": NAMES[0]}]})
        if key == "m-cal":
            if rest == "items/delta": return R(200, {"value": [{"id": i} for i in ITEMS[:2]], "@odata.deltaLink": url})
            if rest == "items" and "track-changes" in prefer:
                assert "maxpagesize=1000" in prefer
                at = 3 if "$deltatoken=2" in query else 6 if "$deltatoken=3" in query else 0
                return R(200, {"value": [{"id": i} for i in ITEMS[at:at + 3]], "@odata.deltaLink": url.partition("?")[0] + "?$deltatoken=%%d" %% (2 if at == 0 else 3)})
            if rest == "items" and "$skip=" in query: return R(200, {"value": []})
            if rest == "items" and "SystemTime 0x0E06" in query:
                return R(200, {"value": [dict({"id": i}, **({"singleValueExtendedProperties": [{"id": "SystemTime 0xe06", "value": "2020"}]} if n else {})) for n, i in enumerate(ITEMS[:3])]})
            if rest == "items": return R(200, {"value": [{"id": i, "subject": NAMES[0]} for i in ITEMS[:3]], **({} if v1 else {"@odata.count": 6} if "$count=true" in query else {})})
            return R(200, dict(f("m-cal", "m-1", M, 6), singleValueExtendedProperties=[{"id": "Integer 0x3602", "value": "6"}, {"id": "Integer 0x3617", "value": "1"}]))
        if key in TOPS:
            parent, at, kids, known = TOPS[key]
            return R(200, dict(f(key, parent, at, 0, kids, known)))
        if (box, key) == (A, "m-21"): return R(200, dict(f("a-21", "a-2", A, 5)))
        entry = next((e for e in TREES[box] if e["id"] == key), None)
        return R(200, entry) if entry else err(404, "ErrorItemNotFound")
class GraphClient:
    def __init__(self, *a): pass
    async def _get_token(self): return "t"
    def _http_session(self): return Http()
"""


def fake(**mode):
    return FAKE % (NAMES, json.dumps({k: v for k, v in mode.items()}))


def h16(value):
    import hashlib
    return hashlib.sha256(value.encode()).hexdigest()[:16]


def database(sql, *a):
    """What the database holds for user C (class 2 and 3 folders, one short calendar) and for B, an ordinary archive."""
    if "archive_item_work" in sql:
        return {"status": "ok", "rows": [{"pilot": "C", "base": BOX % "MBX:Main", "items": 13}, {"pilot": "C", "base": BOX % "MBX:Aux", "items": 35}, {"pilot": "B", "base": BOX % "MBX:Other", "items": 4}]}
    gap = lambda n, folder, base, listing, name, parent, declared, observed: {"scope": n * 64, "folder": folder, "base": base, "listing": listing, "name": name, "parent": parent, "declared": declared,
                                                                               "observed": observed, "gap": "count_metadata_unavailable" if n == "a" else "enumeration_failed"}
    return {"status": "ok", "rows": [
        {"pilot": "C", "status": "PARTIAL", "started": "2026-12-23T03:00:00", "stored": 48, "tid": "t", "main": BOX % "MBX:Main", "boxes": [BOX % "MBX:Aux", BOX % "MBX:Main"],
         "known": ["m-1", "m-2", "m-21", "a-2", "a-21", "a-22", "m-cal"], "read": ["m-1", "m-21", "m-cal", "a-2", "a-21"], "main_here": ["m-1", "m-cal"],
         "gaps": [gap("b", "a-22", BOX % "MBX:Main", BOX % "MBX:Aux", NAMES[5], "m-2", 2, 0), gap("a", "m-2", BOX % "MBX:Aux", BOX % "MBX:Main", NAMES[2], None, 3, 1),
                  gap("d", "a-9", BOX % "MBX:Aux", BOX % "MBX:Aux", NAMES[2], None, 3, 1)],
         "short": [{"scope": "c" * 64, "base": BOX % "MBX:Main", "folder": "m-cal", "declared": 6, "observed": 3, "type": "IPF.Appointment"}],
         "away": [{"folder": "m-21", "base": BOX % "MBX:Aux", "below": True}]},
        {"pilot": "B", "status": "COMPLETED", "started": "2026-12-23T03:00:00", "stored": 4, "tid": "t", "main": BOX % "MBX:Other", "boxes": [BOX % "MBX:Other"], "known": ["b-1"], "read": ["b-1"],
         "main_here": ["b-1"], "gaps": None, "short": None, "away": None}]}


def asked(caps=None, seconds=None, **mode):
    """The whole check against the fake: (result, first-page text, addresses asked)."""
    old, review.q = review.q, database
    try:
        prepared = archive_count.read({"B": SID, "C": SID, "D": SID}, SID)
    finally:
        review.q = old
    with tempfile.TemporaryDirectory() as tmp:
        text = archive_count.script(prepared, caps)
        assert "GAP, WALL, PATIENCE = time.monotonic(), 400, 0.5, 600, 60" in text      # 2 a second, 10 minutes, waits of up to a minute
        p = in_fake_pod(text.replace("400, 0.5, 600", "400, 0.0, 600"), fake(**mode), tmp)
        calls = open(os.path.join(tmp, "calls")).read().split() if os.path.exists(os.path.join(tmp, "calls")) else []
    result = archive_count.result(prepared, p.stdout)
    assert result["rows"], p.stderr[-1500:].decode()
    result = dict({"status": "ok"}, **result)
    text = "\n".join(archive_count.lines(result))
    everything = json.dumps(result, ensure_ascii=False) + text
    assert not [x for x in LEAKS if x in everything], [(x, everything[max(0, everything.index(x) - 80):][:160]) for x in LEAKS if x in everything]
    return result, text, calls


def user(result, letter):
    return next(u for u in result["users"] if u["user"] == letter)


def check_all_questions():
    result, text, calls = asked()
    c, b = user(result, "C"), user(result, "B")
    assert result["stopped"] is None and not result["limits_hit"] and not result["errors"], result
    # 4. totals per mailbox: the backup knew two, the main archive's list names a third
    assert [(m["mailbox"], m["folders"], m["items"], m["stored"], m["difference"]) for m in c["mailboxes"]] == [
        ("m1", 6, 519, 13, 506), ("m2", 2, 35, 35, 0), ("m3", 1, 7, 0, 7)], c["mailboxes"]
    assert [(m["mailbox"], m["items"], m["difference"]) for m in b["mailboxes"]] == [("m1", 4, 0)], b
    # 2. the list of all folders, requested as the backup does
    lst = c["list"]
    assert (lst["status"], lst["pages"], lst["named"], lst["in_backup"], lst["not_in_backup"], lst["parent_not_named"], lst["without_parent"], lst["removed"], lst["whole"]) == (
        200, 2, 9, 4, 5, 1, 0, 1, True), lst
    assert (lst["main_folders_of_backup"], lst["main_folders_not_named"]) == (2, 0), lst
    assert any(x.endswith("MBX:Main/folders/delta?includeHiddenFolders=true") for x in calls), calls[:3]
    top = c["top"]
    assert (top["counted"], top["named_by_list"]) == (2, 2), top
    two, again, three = sorted(c["children"], key=lambda r: (r["held_by"] == "m1", r["issued_by"]))
    assert again["found_in_list_by_name"] is True and again["same_folder_as"] == two["item"], again        # an auxiliary mailbox lists it too: one folder
    assert (two["issued_by"], two["held_by"], two["counted_by_main"], two["listed_at_main"], two["listed_at_holder"], two["named_by_list"], two["unnamed"]) == ("m1", "m2", 3, 1, 1, 3, 0), two
    assert (three["issued_by"], three["held_by"], three["status_at_holder"], three["found_in_list_by_name"], three["counted_by_main"], three["listed_at_main"], three["named_by_list"], three["unnamed"]) == (
        "m2", "m1", 404, True, 2, 1, 2, 0), three
    # 3. ids across mailboxes
    ids, second = c["ids"]        # the backup's own, then one that only the list of all folders names
    assert (second["held_by"], second["holder_status"], second["items_status"], second["items_to_holder"]) == ("m3", 404, 200, None) and ids["below_another_folder"] is True, c["ids"]
    assert (ids["held_by"], ids["holder_status"], ids["holder_same_id"], ids["items_status"], ids["items_to_holder"], ids["children_status"], ids["children_listed"]) == ("m2", 200, False, 308, True, 308, 0), ids
    assert b["ids"] == []
    # 1. the short calendar
    cal, = c["calendar"]
    assert (cal["counted"], cal["normal"], cal["associated"], cal["odata_count"], cal["stored"]) == (6, 6, 1, 6, 3), cal
    v = cal["variants"]
    assert {k: (x["rows"], x["not_in_listing"], x["missing_from_listing"]) for k, x in v.items()} == {"listing": (3, 0, 0), "past_the_end": (0, 0, 3), "v1": (3, 0, 0), "received": (3, 0, 0),
                                                                                                     "change_listing": (2, 0, 1), "track_changes": (6, 3, 0)}, v
    assert cal["without_received_time"] == 1 and cal["requests"] <= 9 and "can be backed up" in cal["verdict"], cal
    # 5. Recoverable Items: never by a well-known name in the address
    ri = c["recoverable"][0]
    assert (ri["mailbox"], ri["found"], ri["held_by"], ri["folders"], ri["items"]) == ("m1", True, "m1", 3, 44), ri
    assert [(r["folder"], r["name"], r["items"]) for r in ri["children"]] == [("r1", "purges", 42), ("r2", "deletions", 2), ("r3", None, 0)], ri
    assert [(r["folder"], r["status"], r["redirected"], r["rows"]) for r in ri["reads"]] == [("r1", 200, False, 1), ("r2", 200, False, 1)], ri
    assert b["recoverable"][0]["found"] is False
    assert not any(re.search(r"(?i)recoverable|msgfolderroot|deletions|purges", x) for x in calls), calls
    # every address is a plain read, and the whole run stays inside its limits
    assert len(calls) == result["requests_sent"] <= archive_count.MAX_REQUESTS == 400 and all(x.startswith("https://graph.microsoft.com/") for x in calls)
    for x in ("Archive: what this run found", "User C", "User B", "User D: ", "m1 counts 519", "513 fewer", "holds 4: the same", "Microsoft lists their items to the backup app; the export itself is not tested", "names all folders the child listing left out", "3 of 3 folders asked (2 different ones): the main archive counts 5 and lists 2", "can be backed up", "accepts the main archive's id for 1 of 2 folders", "1 cannot be reached either way", "Recoverable Items: "):
        assert x in text, (x, text)
    assert all(len(x) < 400 for x in text.splitlines()), text


def check_a_refused_list():
    result, text, _ = asked(**{"Main/folders/delta": [[403, {}]]})
    c = user(result, "C")
    assert (c["list"]["status"], c["list"]["code"], c["list"].get("named")) == (403, "ErrorAccessDenied", None), c["list"]
    assert "refused with 403 ErrorAccessDenied" in text and "the fixed build will name 3 folders" in text, text
    two = next(r for r in c["children"] if r["issued_by"] == "m1")
    assert (two["counted_by_main"], two["listed_at_main"], two["named_by_list"], two["unnamed"]) == (3, 1, None, 2), two
    assert c["recoverable"][0]["found"] and c["calendar"][0]["variants"]["track_changes"]["rows"] == 6 and c["ids"], c     # the other checks still ran
    assert [m["mailbox"] for m in c["mailboxes"]] == ["m1", "m2"] and c["mailboxes"][0]["items"] is None and "not answered" in text


def check_a_list_that_breaks_off():
    result, text, _ = asked(**{"skiptoken": [[500, {}]]})
    c = user(result, "C")
    assert (c["list"]["status"], c["list"]["code"], c["list"]["named"], c["list"]["whole"]) == (500, "other", 4, False) and "4 folders, then 500" in text and "not read to its end" in text, (c["list"], text)
    assert "the total is not known" in text, text


def check_a_redirected_list():
    result, text, calls = asked(**{"Main/folders/delta": [[308, {"location": BOX % "MBX:Aux" + "/delta?includeHiddenFolders=true"}]]})
    c = user(result, "C")
    assert (c["list"]["status"], c["list"]["redirected_to"], c["list"]["pages"]) == (308, "m2", 0) and "redirected to m2" in text, (c["list"], text)


def check_one_failure_stops_nothing_else():
    junk = {"value": [7, {"id": 5}, None], "childFolderCount": "x", "parentFolderId": 9}
    for part in ("Main/folders/delta", "Aux/folders/m-21", "Main/folders/m-cal", "Main/folders/m-root", "Main/folders/m-2/"):
        result, text, _ = asked(**{part: [["junk", junk]]})
        c = user(result, "C")
        assert sum(bool(x) for x in (c["list"], c["calendar"], c["ids"], c["recoverable"], c["children"])) >= 4 and user(result, "B")["mailboxes"][0]["items"] == 4, (part, result)
    result, text, _ = asked(**{"m-cal?": [["junk", ["not", "an", "object"]]]})
    assert user(result, "C")["recoverable"][0]["found"], result


def check_waits_and_stops_when_microsoft_says_so():
    result, _, calls = asked(**{"Main/folders/delta": [[429, {"retry_after": "1"}], [200, {}]]})
    assert user(result, "C")["list"]["named"] == 9 and result["stopped"] is None, result
    for status, wait in ((429, "300"), (503, "300"), (429, "0x")):
        result, text, calls = asked(**{"Main/folders/delta": [[status, {"retry_after": wait}]]})
        assert result["stopped"] == "microsoft_asks_to_wait" and len([x for x in calls if "Main" in x]) == 1 and "stopped" in text.splitlines()[0], (calls, text)


def check_every_limit_is_said():
    result, text, calls = asked(caps={"lists": [1, 1], "calendar": [3, 3], "children": [1, 1], "ids": [1, 1], "recoverable": [3, 3]})
    assert {x["check"] for x in result["limits_hit"]} == {"lists", "calendar", "children", "ids", "recoverable"}, result["limits_hit"]
    assert len(calls) <= 1 + 3 + 1 + 1 + 3 and "Limit reached" in text and not user(result, "C")["list"]["whole"], (calls, text)
    assert "not decided" in user(result, "C")["calendar"][0]["verdict"], result
    assert sum(cap for cap, _ in archive_count.CAPS.values()) <= archive_count.MAX_REQUESTS == 400 and archive_count.CAPS["ids"][1] == 12 and archive_count.CAPS["recoverable"][1] == 15


def check_calendar_verdicts():
    """The table of the calendar study, one case per row."""
    def says(counted, listed, **more):
        variant = lambda rows, new=0, status=200: {"rows": rows, "not_in_listing": new, "missing_from_listing": 0, "status": status, "whole": status == 200}
        v = {"listing": variant(listed), "past_the_end": variant(0), "v1": variant(listed), "received": variant(listed), "change_listing": variant(listed - 2), "track_changes": variant(listed)}
        v.update({k: variant(*x) for k, x in more.items() if k in v})
        return archive_count.verdict({"counted": counted, "associated": more.get("associated", 0), "variants": v})
    assert "can be backed up" in says(241, 173, track_changes=(241, 68)), says(241, 173, track_changes=(241, 68))
    assert "paging" in says(241, 173, past_the_end=(68, 68)) and "version" in says(241, 173, v1=(241, 68))
    assert "hidden" in says(241, 173, associated=68)
    assert "never lists" in says(241, 173)
    assert "names 10 of the 68" in says(241, 173, track_changes=(183, 10)), says(241, 173, track_changes=(183, 10))
    assert "no gap" in says(173, 173)
    assert "not decided" in says(241, 173, track_changes=(0, 0, 403)) and "403" in says(241, 173, track_changes=(0, 0, 403))


def check_only_get_can_leave_the_pod():
    """Every script that runs in a pod: one request call, with GET; and the HTTP client itself refuses everything else but the sign-in."""
    prepared = ("ok", {}, {}, "ok")
    import link_probe, chat_probe
    for text in (archive_count.script(prepared, None), archive_probe.script([]), link_probe.script([]), chat_probe.script([], 1, 1)):
        assert text.count(".request(") == 1 and '.request("GET"' in text and not re.search(r"\.(post|put|patch|delete|stream|build_request)\(", text.replace("_get_token()", "")), text[:200]
        assert "READ_ONLY" in text
    body = """
class Q:
    def __init__(self, method, host): self.method, self.url = method, type("U", (), {"host": host})()
async def go():
    for method, host in (("GET", "graph.microsoft.com"), ("POST", "login.microsoftonline.com"), ("POST", "graph.microsoft.com"), ("PATCH", "graph.microsoft.com"), ("DELETE", "graph.microsoft.com"), ("POST", "login.example.com")):
        try: sent = await httpx.AsyncClient().send(Q(method, host))
        except Exception as e: sent = type(e).__name__
        out(kind="try", method=method, host=host, sent=sent)
asyncio.run(go())
"""
    rows = [json.loads(x) for x in in_fake_pod(archive_probe.build("x", body, [], {}), fake()).stdout.decode().splitlines() if '"try"' in x]
    assert [(r["method"], r["host"].split(".")[0], r["sent"]) for r in rows] == [("GET", "graph", "sent"), ("POST", "login", "sent"), ("POST", "graph", "READ_ONLY"), ("PATCH", "graph", "READ_ONLY"),
                                                                              ("DELETE", "graph", "READ_ONLY"), ("POST", "login", "READ_ONLY")], rows


def check_not_run_and_no_data():
    assert archive_count.lines({"status": "not_run"}) == ["Archive: what this run found (--archive-probe)", "  not done: not_run"]
    old, review.q = review.q, lambda *a: {"status": "statement_timeout", "rows": []}
    try:
        prepared = archive_count.read({"C": SID}, SID)
    finally:
        review.q = old
    archive_count.PREPARED = prepared
    assert archive_count.collect(["kubectl"], {})["status"] == "database_statement_timeout"
    archive_count.PREPARED = None


# --------------------------------------------------------------------------- the four backend builds

SOURCE = os.path.dirname(os.path.abspath(__file__))
OPEN = "19:secretopen_%d@thread.v2"
OLD, NEW = "731bba0e", ("016ed26c", "4b24f41d", "de18e14b")


def show(commit, path):
    """A file of a backend build, when this folder lies in a clone that has it (not in the ZIP)."""
    import subprocess
    p = subprocess.run(["git", "-C", SOURCE, "show", "%s:%s" % (commit, path)], capture_output=True)
    return p.stdout if p.returncode == 0 else None


def record(commit, incomplete, **more):
    """A chat run's own record as the build writes it (chat_catalogue_entry.finish), through the collector's query."""
    base = {"planned": 9, "completed": 9 - len(incomplete), "incomplete": [{"chat_id": OPEN % n, "reason": why} for n, why in incomplete], "inaccessible": [{"chat_id": OPEN % 8, "reason": "x"}],
            "external": [OPEN % 9], "export_fallback": [], "export_empty": [OPEN % 8], "unavailable_items": 4, "exclusions": None, "export_sweep": None, "settled": None}
    if commit != OLD:
        base.update(export_sweep={"until": "2026-12-24T03:00:00+00:00", "empty": [OPEN % 8]}, exclusions=[{"chat_id": OPEN % 7, "reasons": {"sharepoint_page": 2}}],
                    settled=[{"reason": "sharepoint_page", "status": "400", "code": "invalidRequest", "files": 5, "chats": 3}, {"reason": "no_reference_url", "files": 78, "chats": 6},
                             {"reason": "onedrive_owner_left", "status": "423", "code": "notAllowed", "sub_reason": "no_account", "files": 2, "chats": 1, "first_seen": "2026-12-24T03:00:00+00:00", "times_asked": 2},
                             {"reason": "budget merger", "status": "x", "code": "secret deal", "files": 1, "chats": 1}])
    return dict(base, **more)


def runs(commit):
    """User C's newest chat run with three open chats, user A's without one, as each build leaves them."""
    turn = [{"at": "2026-12-24T03:00:00+00:00", "end": "finished", "s": 9.0, "phases": {}, "paths": {}, "feed": {"mode": "resumed"}}]
    row = {"kind": "USER_CHATS", "run_type": "INCREMENTAL", "wall_s": 9, "created_at": "2026-12-24T03:00:00", "started_at": "2026-12-24T03:00:00"}
    snaps = [dict(row, pilot="C", sid="c-1", status="PARTIAL", chat_scope=record(commit, [(1, "attachments unresolved: 2 (400 invalidRequest, 423 notAllowed)"), (2, "x"), (3, "TimeoutError")])),
             dict(row, pilot="A", sid="a-1", status="COMPLETED", chat_scope=record(commit, []))]
    if commit != OLD:
        snaps = [dict(s, turns=turn) for s in snaps]
    fail = lambda n, chat, status, code, **more: {"chat_id": OPEN % chat, "phase": "CHAT_ATTACHMENT", "att": "att-%d" % n, "msg": "m-%d" % n, "status": status, "code": code, "inner_code": None,
        "error_type": "ChatGraphError", "rows": 2, "cycles": 1, "pilots": ["C"], "first_seen": "2026-12-24T03:00:00", "last_seen": "2026-12-24T03:05:00",
        **({"content_type": "reference", "link": "contoso.sharepoint.com|sites|5||<100|docx"} if commit != OLD else {}), **more}
    failures = [fail(1, 1, "400", "invalidRequest"), fail(2, 1, "423", "notAllowed")]
    failures.append(fail(3, 2, None, "sharePointCertificateNotConfigured" if commit != OLD else "itemNotFound", lookup_stage="sharing_certificate", lookup_status="404", error_type="ChatFileLookupIncomplete"))
    if commit != OLD:       # a settled file keeps its failure row for the next run's count: it keeps nothing open
        failures.append(fail(4, 1, "403", "accessDenied", settled_as="repeated_refusal"))
    links = [{"chat_id": f["chat_id"], "msg": f["msg"], "att": f["att"], "u": "https://contoso.sharepoint.com/sites/SecretHR/" + ("SitePages/Budget.aspx" if f["att"] == "att-1" else "Shared%20Documents/x.docx"),
              "name_ext": "docx"} for f in failures]
    return facts.analyse(snaps, failures, [], [], [], [], [], [], dict(OK, queries={}), links=links)


def check_the_build_is_recognised():
    """In a pod that holds each build's own files; and without a pod, by image tag or by what the runs left behind."""
    for commit in (OLD, *NEW):
        builds.SEEN.clear()
        files = {name: show(commit, "shared/" + name) for name in builds.FILES}
        if None in files.values():
            blobs, marks = dict(zip(builds.FILES, builds.KNOWN[commit])), {fix: commit != OLD and "several" not in fix for fix, _, _ in builds.MARKS}
            raw = json.dumps({"kind": "code", "blobs": blobs, "marks": marks}).encode()
        else:
            with tempfile.TemporaryDirectory() as tmp:
                raw = in_fake_pod(archive_probe.build("x", "", [], {}), fake(), tmp, files).stdout
        builds.note(raw)
        b = builds.found({}, None)
        assert b["commit"] == ("4b24f41d or de18e14b" if commit in NEW[1:] else commit), (commit, b, raw[-600:])
        assert b["all_chat_fixes"] is (commit != OLD) and b["fixes"]["archive over several mailboxes"] is False, b
        text = "\n".join(builds.lines(b))
        assert ("HAS the fixes for cards, locked files, links and refused chats" if commit != OLD else "does NOT have the fixes for cards, locked files, links and refused chats") in text, text
        pods = {"pods": {"p": {"containers": {"c": {"image": "tmvault-backup-worker:hc-%s-1" % commit}}}}}
        assert builds.found(pods, None)["commit"] == commit, builds.found(pods, None)
        builds.SEEN.clear()
        assert builds.found(pods, None)["commit"] == commit and builds.found(pods, None)["all_chat_fixes"] is (commit != OLD)
        by_data = builds.found({}, runs(commit))
        assert by_data["all_chat_fixes"] is (commit != OLD) and ("016ed26c or newer" == by_data["commit"] or commit == OLD and "731bba0e" in by_data["commit"]), by_data
    builds.note(json.dumps({"kind": "code", "blobs": {n: "0" * 12 for n in builds.FILES}, "marks": {fix: True for fix, _, _ in builds.MARKS}}).encode())
    b = builds.found({}, None)
    assert b["commit"] == "none of the known builds" and b["all_chat_fixes"] and "is in this build" in "\n".join(builds.lines(b)), b
    builds.SEEN.clear()
    assert builds.found({}, None)["all_chat_fixes"] is None and "not known" in "\n".join(builds.lines(builds.found({}, None)))


def check_the_records_of_each_build_are_as_in_its_code():
    """The fixtures above use names that the build's own code writes, and leave out what it does not know."""
    entry = {c: show(c, "shared/chat_catalogue_entry.py") for c in (OLD, *NEW)}
    if None in entry.values():
        return
    for commit, code in entry.items():
        for name in (b'"incomplete_chats"', b'"inaccessible_chats"', b'"external_tenant_chats"', b'"export_fallback_empty"', b'"planned_chats"'):
            assert name in code, (commit, name)
        for name in (b'"source_exclusion_totals"', b'"source_exclusion_chats"', b'"export_sweep"', b'chat_turns'):
            assert (name in code) is (commit != OLD), (commit, name)
        capture, archive = show(commit, "shared/chat_capture.py"), show(commit, "shared/archive_capture.py")
        assert (b"settled_as" in capture) is (commit != OLD) and (b"sharePointCertificateNotConfigured" in capture) is (commit != OLD), commit
        for name in (b"'archive_capture'", b"'generation'", b"'source'", b"'request_base'", b"'folder_shape'", b"'count_shortfall'", b"'enumeration_failed'", b"phase='membership'", b"state='stored'"):
            assert name in archive, (commit, name)
        assert (b"archive_provider_gaps" in archive) is (commit != OLD)


def check_the_chat_list_follows_the_build():
    old = "\n".join(facts.checklist_lines(facts.checklist(runs(OLD), None, False)))
    assert "User C: 3 chats open" in old and "expected to settle with the next build" in old and "settled:" not in old, old
    waiting = "\n".join(facts.checklist_lines(facts.checklist(runs(OLD), None, True)))
    assert "with the next build" not in waiting and "expected to settle with the next run" in waiting and "older than the update" in waiting, waiting
    for commit in NEW:
        f = runs(commit)
        sheet = facts.checklist(f, None, True)
        c, text = sheet["users"]["C"], "\n".join(facts.checklist_lines(sheet))
        assert "next build" not in text and "next run" not in text, text
        assert (c["open_chats"], c["settled_files"], c["needs_admin"], c["settles_by_itself"], c["asked_again"]) == (3, 86, 1, 1, 1), c
        assert "User C: PARTIAL, started 2026-12-24T03:00:00: 86 files settled, 3 chats still open" in text, text
        for part in ("settled: 5 files in 3 chats: link to a SharePoint page, not a file (400)", "settled: 78 files in 6 chats: card without a link", "settled: 2 files in 1 chats: file in the locked OneDrive of someone who left (423, no_account)",
                     "open: 1 files in 1 chats: file in a locked OneDrive or site (423)", facts.WAITS, facts.CERTIFICATE, "refused chats: 2 settled, 0 still keep the run PARTIAL",
                     "User A: COMPLETED, started 2026-12-24T03:00:00: 86 files settled, nothing open"):
            assert part in text, (part, text)
        assert "accessDenied" not in text, text        # the settled 403 keeps nothing open
        assert f["A_attachment_failures"]["certificate_lookup_not_performed"]["files"] == 1, f["A_attachment_failures"]["certificate_lookup_not_performed"]
        everything = text + json.dumps(sheet) + json.dumps(f, default=str)
        assert not [x for x in ("budget", "merger", "secret deal", "Secret", "contoso.sharepoint.com/", "19:") if x in everything], [x for x in ("budget", "merger", "secret deal", "Secret", "19:") if x in everything]


def check_reasons_of_newer_builds_hold_no_names():
    """Newer builds name mail folders behind a dash or a semicolon, and log Microsoft's whole answer to a failure nobody classified."""
    for reason in ("3 mail folder(s) not read completely \u2014 /inbox/secret deal (holds 19,012 items), /projekt alpha (holds 3 items) +2 more",
                   "1 of 48 mail folder drain(s) failed; /budget; merger 2026/q4plan (holds 7 items), /jdoe",
                   "1 of 48 folder(s) did not run \u2014 secret deal (holds 4 items)"):
        for text in (review.reason_class(reason), review.scrub(reason), review.scrub('resource_done type=USER_MAIL reason="%s" duration_s=12.5' % reason), review.template(reason)):
            assert not [x for x in ("secret", "deal", "projekt", "alpha", "budget", "merger", "q4plan", "jdoe") if x in text] and "[names]" in text, text
        assert "duration_s=12.5" in review.scrub('resource_done reason="%s" duration_s=12.5' % reason)
    assert review.reason_class("1 primary folder(s) held back \u2014 message/attachment persist failed").endswith("message/attachment persist failed")
    logs = review.Logs(0)
    logs.feed(b'2026-12-24T03:00:00Z provider_error_unclassified {"status": 429, "message": "budget merger of jdoe Error: secret deal"}\n', "2026-12-24T03:00:00Z", "regular-1")
    out = json.dumps(logs.out(), default=str)
    assert not [x for x in ("budget", "jdoe", "secret") if x in out] and logs.lines == 1, out[:500]


def check_nothing_reaches_the_three_files():
    """The whole way to the ZIP, on each build, with every name in the fake: START-HERE.txt, archive_probe.json and db_facts.json."""
    import pathlib, signal, threading, zipfile
    from types import SimpleNamespace
    for commit, mask in ((OLD, True), (NEW[2], False)):
        incident.MASK = mask        # as at the start of a run with --mask-request-ids
        result, _, _ = asked(**{"m-ri/childFolders": [[403, {}]]})
        main = main_module()
        def active(args, data, k, names, crashed):
            data["active_steps"] = {"summary": "x"}
            data["archive_probe"], data["archive_count"] = {"status": "ok", "summary": [], "requests_sent": 3}, result
        main.active = active
        builds.SEEN.clear()
        args = SimpleNamespace(read_only=True, no_exec=True, no_stack_dump=False, probe=True, archive_probe=True, link_probe=False, chat_probe=False, worker_log=None)
        old = {n: signal.getsignal(n) for n in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            out = pathlib.Path(tmp) / "e.zip"
            try:
                main.finish(args, threading.Event(), None, {"lock_evidence": {}, "review_database": {"facts": runs(commit)}}, set(), [], ["/usr/bin/false"], out)
            finally:
                incident.MASK = False
                for n, handler in old.items():
                    signal.signal(n, handler)
            z = zipfile.ZipFile(out)
            page, probe, db = (z.read(n).decode() for n in ("START-HERE.txt", "archive_probe.json", "db_facts.json"))
        first = page.splitlines()[:4]
        assert "build 5f" in first[0] and "Backend build found: " + ("older than 016ed26c, most likely 731bba0e" if commit == OLD else "016ed26c or newer") in first[1], first
        assert ("does NOT have" if commit == OLD else "HAS the fixes") in first[2], first
        assert "Archive: what this run found" in page and "User C (newest finished archive run: PARTIAL" in page, page[:3000]
        assert json.loads(probe)["what_this_run_found"]["users"][1]["user"] == "C" and json.loads(db)["build_found"]["all_chat_fixes"] is (commit != OLD)
        assert "left out with --no-chat-probe" in page and "drop --no-chat-probe" in page, page
        assert ("12345678-aaaa-bbbb-cccc-1234567890ab" in probe) is not mask, "request ids of refusals are kept for a support case, unless masked"
        for name, text in (("START-HERE", page), ("archive_probe", probe), ("db_facts", db)):
            assert not [x for x in (*LEAKS[:12], "SecretHR", "Budget", "secret deal", "19:") if x in text], (name, [x for x in (*LEAKS[:12], "SecretHR", "Budget", "19:") if x in text])


CHECKS = [fn for name, fn in sorted(globals().items()) if name.startswith("check_")]
if __name__ == "__main__":
    import traceback
    failed = 0
    for fn in CHECKS:
        try:
            fn()
            print("ok", fn.__name__)
        except Exception:
            failed += 1
            print("FAILED", fn.__name__, traceback.format_exc()[-1500:] if "-v" in sys.argv else traceback.format_exc().strip().splitlines()[-1][:400])
    sys.exit(bool(failed))
