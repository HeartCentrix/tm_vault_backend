"""Opt-in archive folder check (--archive-probe; off unless asked, also with --read-only). Answers, on any backend
build, why the archive folders the backup could not fully list never settle: for each gap folder of the pilot users'
latest finished archive run (at most MAX_FOLDERS) it repeats the backup's own three reads, at (a) the route the backup used
and (b) the route of the listing that named the folder, when that differs (the folder's parentMailboxUrl pointed elsewhere):
  folder        the by-id read that has to confirm the count: does it answer, for the same id, with a count?
  childFolders  the listing (hidden folders included)
  delta         the complete change listing the backup uses as its second opinion (childFolders or items)

Runs inside ONE backup-worker pod with TM Vault's existing app credentials (the same way as graph_probe). Hard limits
in the in-pod script (PRELUDE, shared with link_probe): GET only, allow-listed paths, <= MAX_REQUESTS requests, <= 2/s,
Retry-After honoured up to 30 s once per request, stops at the first 401, wall-clock cap. Nothing is written. Only HTTP
status, Graph error code and innerError chain, request id, counts and booleans come back: never ids, names or URLs (each
folder is reported under the collector's anonymous key)."""

import hashlib
import json
import re
import threading
import time

import builds
import incident
import review
import workers

NS = review.NS
MAX_FOLDERS, MAX_REQUESTS, WALL = 50, 200, 240

ITEMS_SQL = """WITH u(pilot,parent) AS (VALUES {users}),
latest AS (SELECT DISTINCT ON (u.pilot) u.pilot,s.id FROM u JOIN resources r ON r.parent_resource_id=u.parent
    AND r.tenant_id='{tenant}'::uuid AND r.type::text='USER_ARCHIVE' JOIN snapshots s ON s.resource_id=r.id
    WHERE s.status::text IN ('PARTIAL','COMPLETED') AND EXISTS (SELECT 1 FROM archive_folder_work w WHERE w.snapshot_id=s.id
      AND w.phase IN ('items','children') AND w.state='unresolved') ORDER BY u.pilot,s.created_at DESC)
SELECT l.pilot,f.scope_key,f.phase,f.base_url,f.folder_id,f.evidence->>'request_base' AS request_base,f.gap_kind,
  f.declared_count,f.observed_count,f.evidence->'folder_shape'->>'folder_type' AS folder_type,
  length(coalesce(f.display_path,''))-length(replace(coalesce(f.display_path,''),'/','')) AS depth,
  substring(f.display_path from '[^/]+$') AS name,
  (SELECT nullif(p.folder_id,'') FROM archive_folder_work p WHERE p.snapshot_id=f.snapshot_id AND p.capture_generation=f.capture_generation
     AND p.scope_key=f.parent_scope_key) AS parent_id,
  (SELECT t.external_tenant_id::text FROM tenants t WHERE t.id='{tenant}'::uuid) AS tid,
  (SELECT array_agg(m.folder_id) FROM archive_folder_work m WHERE m.snapshot_id=f.snapshot_id
     AND m.capture_generation=f.capture_generation AND m.parent_scope_key=f.scope_key AND m.phase='membership') AS known
FROM latest l JOIN archive_folder_work f ON f.snapshot_id=l.id
WHERE f.phase IN ('items','children') AND f.state='unresolved'
ORDER BY f.gap_kind='count_metadata_unavailable' DESC NULLS LAST,l.pilot,f.scope_key LIMIT 401"""

# Every folder id of those runs: tells whether the by-id read answered with another folder the backup already has.
FOLDERS_SQL = ITEMS_SQL.split("SELECT l.pilot")[0] + """SELECT l.pilot,array_agg(DISTINCT f.folder_id) AS ids
  FROM latest l JOIN archive_folder_work f ON f.snapshot_id=l.id WHERE f.phase IN ('items','children','membership') GROUP BY 1"""

PRELUDE = r'''
import asyncio, base64, hashlib, json, os, re, sys, time
ITEMS, EXTRA = json.loads(__ITEMS__), json.loads(__EXTRA__)
ALLOW = re.compile(__ALLOW__, re.I)
START, MAX_REQ, GAP, WALL, PATIENCE = time.monotonic(), __MAX__, 0.5, __WALL__, __PATIENCE__
def out(**kw):
    print(json.dumps(kw), flush=True)
try:
    sys.path.insert(0, os.readlink("/proc/1/cwd"))
except OSError:
    pass
try:
    sys.path.insert(0, os.getcwd())
    from shared.config import settings
    from shared.graph_client import GraphClient
except Exception as e:
    out(kind="fatal", status="product_modules_unavailable", error=type(e).__name__); sys.exit(0)
if not settings.GRAPH_APPS:
    out(kind="fatal", status="no_app_registration"); sys.exit(0)
out(kind="start", pid=os.getpid())
try:
    import httpx
except ImportError:
    out(kind="fatal", status="no_http_client"); sys.exit(0)
class READ_ONLY(Exception):
    pass
HTTPX_SEND = httpx.AsyncClient.send
async def only_get(self, request, **kw):
    """Whatever this script or a module of the product tries: nothing but a GET is sent, and the sign-in for the app's own token."""
    if request.method != "GET" and request.url.host != "login.microsoftonline.com":
        raise READ_ONLY()
    return await HTTPX_SEND(self, request, **kw)
httpx.AsyncClient.send = only_get
def code(files, marks):
    """Which build runs here: hashes of a few files and whether a name occurs in them. The code itself is not reported."""
    at, text = os.path.dirname(sys.modules["shared.config"].__file__), {}
    for name in files:
        try:
            with open(os.path.join(at, name), "rb") as f:
                text[name] = f.read()
        except OSError:
            pass
    out(kind="code", blobs={k: hashlib.sha1(b"blob %d\0" % len(v) + v).hexdigest()[:12] for k, v in text.items()},
        marks={fix: mark.encode() in text.get(name, b"") for fix, name, mark in marks})
code(*json.loads(__CODE__))
class Stop(Exception):
    pass
def inner(err):
    chain, node = [], err.get("innerError") or err.get("innererror") or {}
    while isinstance(node, dict) and node and len(chain) < 5:
        if node.get("code"):
            chain.append(str(node["code"])[:60])
        node = node.get("innerError") or node.get("innererror") or {}
    return chain
def h(value):
    return hashlib.sha256(str(value).encode()).hexdigest()
CLIENTS, COUNT = {}, {"sent": 0, "last": 0.0}
async def client(tid):
    if tid not in CLIENTS:
        app = settings.GRAPH_APPS[0]
        c = GraphClient(app["client_id"], app["client_secret"], tid)
        CLIENTS[tid] = (c, await c._get_token())
    return CLIENTS[tid]
async def get(tid, url, prefer=None, follow=True, timeout=20):
    """One bounded GET: (what may leave the pod, body). A request without an answer is an answer too (outcome). With follow=False a
    redirect is not followed: its address is body["@location"], for this script only."""
    if not ALLOW.match(url):
        return {"status": None, "outcome": "path_not_allow_listed"}, {}
    for attempt in (1, 2):
        if COUNT["sent"] >= MAX_REQ or time.monotonic() - START > WALL:
            raise Stop("request_or_time_cap_reached")
        c, tok = await client(tid)
        await asyncio.sleep(max(0, GAP - (time.monotonic() - COUNT["last"])))
        COUNT["last"] = began = time.monotonic(); COUNT["sent"] += 1
        try:
            async with c._http_session() as http:
                http = getattr(http, "raw", http)       # not through the workers' shared request budget: nothing is written there, and Retry-After comes to us
                r = await http.request("GET", url, headers={"Authorization": "Bearer " + tok, **({"Prefer": prefer} if prefer else {})}, timeout=timeout,
                                       **({} if follow else {"follow_redirects": False}))
        except Exception as e:
            return {"status": None, "outcome": "timeout" if "Timeout" in type(e).__name__ else "no_answer", "error": type(e).__name__,
                    "seconds": round(time.monotonic() - began, 1)}, {}
        wait = r.headers.get("retry-after")
        if r.status_code in (429, 503) and attempt == 1 and wait and wait.isdigit() and int(wait) <= PATIENCE:
            await asyncio.sleep(int(wait))
            continue
        break
    try:
        body = r.json()
    except Exception:
        body = {}
    body = body if isinstance(body, dict) else {}
    if not follow and 300 <= r.status_code < 400:
        body = {"@location": r.headers.get("location")}
    err = body.get("error") if r.status_code >= 400 and isinstance(body.get("error"), dict) else {}
    res = {"status": r.status_code, "outcome": "answered", "code": (err.get("code") or None) and str(err["code"])[:60],
           "inner_codes": inner(err), "request_id": r.headers.get("request-id"), "retry_after": wait,
           "seconds": round(time.monotonic() - began, 1), "over_64_kib": len(getattr(r, "content", b"")) > 65536}
    if r.status_code == 401:
        out(kind="request", **res)
        raise Stop("stopped_at_401")
    return res, body
'''

ALLOW = (r"^https://graph\.microsoft\.com/(v1\.0|beta)/admin/exchange/mailboxes(/[^/?#]+|\('[^/?#]+'\))/folders(/[^/?#]+|\('[^/?#]+'\))"
         r"(/childFolders\?includeHiddenFolders=true&\$top=200|/(childFolders|items)/delta\?[^#]*)?$")

BODY = r'''
def plain(value):
    return str(value).replace("-", "+").replace("_", "/").rstrip("=")
def other_mailbox(entry, base):
    named = entry.get("parentMailboxUrl")
    return bool(named) and str(named).rstrip("/").lower() + "/folders" != base.lower()
async def delta(it, base, phase):
    """The change listing from its start: every direct child it names, against what the backup listed."""
    items = phase == "items"
    url = "%s/%s/%s" % (base, it["folder"], "items/delta?$select=id,changeKey,size,type&$top=200" if items else "childFolders/delta?includeHiddenFolders=true")
    known, seen, pages, entries, direct, elsewhere, res = set(it.get("known") or []), set(), 0, 0, 0, 0, {}
    while url and pages < 40:      # Microsoft serves 10 entries a page here, whatever $top says
        res, body = await get(it["tid"], url)
        if res["status"] != 200:
            break
        pages += 1
        for e in body.get("value") or []:
            if not isinstance(e, dict):
                continue
            entries += 1
            elsewhere += other_mailbox(e, base)
            if items or e.get("parentFolderId") == it["folder"]:
                direct += 1
                seen.add(h(e.get("id")))
        url = body.get("@odata.nextLink")
        if "@odata.deltaLink" in body:
            break
    return {**res, "phase": phase, "pages": pages, "finished": res.get("status") == 200 and "@odata.deltaLink" in body, "entries": entries,
            "direct_children": direct, **({} if items else {"known_children_missing": len(known - seen), "children_not_in_backup": len(seen - known),
                                                             "children_on_another_mailbox": elsewhere})}
async def main():
    plan = [(it, "used", it["base"]) for it in ITEMS] + [(it, "listing", it["listing"]) for it in ITEMS if it.get("listing") and it["listing"] != it["base"]]
    listed = []
    # The two reads that decide come first for every folder and route; the longer delta reads use what is left of the limit.
    for step, it, name, base in [("read", *x) for x in plan] + [("children", *x) for x in plan] + [("items", *x) for x in plan]:
        known, others = set(it.get("known") or []), set(EXTRA.get(it["user"]) or [])
        try:
            if step != "read":
                if step in it["phases"] and (it["key"], name) in listed:
                    out(kind="request", item=it["key"], route=name, what="delta" if step == "children" else "items_delta", **await delta(it, base, step))
            else:
                res, body = await get(it["tid"], "%s/%s" % (base, it["folder"]))
                folder = {}
                if res["status"] == 200:
                    same = body.get("id") == it["folder"]
                    folder = {"id_matches": same, "id_differs_only_in_encoding": not same and plain(body.get("id")) == plain(it["folder"]),
                              "returned_id_is_another_folder_of_this_backup": not same and h(body.get("id"))[:16] in others,
                              "name_matches": h(body.get("displayName")) == it["name"] if it.get("name") else None,
                              "same_parent": h(body.get("parentFolderId")) == it["parent"] if it.get("parent") else None,
                              "names_another_mailbox": other_mailbox(body, base),
                              "child_count_present": type(body.get("childFolderCount")) is int, "item_count_present": type(body.get("totalItemCount")) is int,
                              "child_folder_count": body.get("childFolderCount"), "total_item_count": body.get("totalItemCount")}
                out(kind="request", item=it["key"], route=name, what="folder", **res, **folder)
                res, body = await get(it["tid"], "%s/%s/childFolders?includeHiddenFolders=true&$top=200" % (base, it["folder"]))
                kids = [c.get("id") for c in body.get("value") or [] if isinstance(c, dict)] if res["status"] == 200 else []
                out(kind="request", item=it["key"], route=name, what="childFolders", **res,
                    children_listed=len(kids) if res["status"] == 200 else None, more_pages="@odata.nextLink" in body,
                    children_not_in_backup=sum(1 for k in kids if h(k) not in known) if res["status"] == 200 else None)
                if res["status"] == 200:
                    listed.append((it["key"], name))
        except Stop as stop:
            out(kind="limit", status=str(stop)); break
        except Exception as e:
            out(kind="error", item=it["key"], error=type(e).__name__)
    out(kind="done", requests=COUNT["sent"], seconds=round(time.monotonic() - START, 1))
asyncio.run(main())
'''


def build(allow, body, sent, extra, requests=MAX_REQUESTS, seconds=WALL, patience=30):
    """A complete in-pod script: the shared bounded GET, one allow list, one body."""
    text = PRELUDE + body
    for mark, value in (("__ITEMS__", repr(json.dumps(sent))), ("__EXTRA__", repr(json.dumps(extra))), ("__ALLOW__", repr(allow)),
                        ("__MAX__", str(int(requests))), ("__WALL__", str(int(seconds))), ("__PATIENCE__", str(patience)), ("__CODE__", repr(json.dumps([builds.FILES, builds.MARKS])))):
        text = text.replace(mark, value, 1)
    return text


def script(picked, others=None):
    keep = ("key", "user", "phases", "base", "listing", "folder", "tid", "known", "name", "parent")
    return build(ALLOW, BODY, [{k: v for k, v in p.items() if k in keep} for p in picked], others or {})


# Ends our own script in the pod, never another process: its command line is exactly "python -", the worker's is not.
STOP = ("import os,signal,sys\np=sys.argv[1]\nif open('/proc/'+p+'/cmdline','rb').read()==b'python\\0-\\0': os.kill(int(p),signal.SIGTERM)")


def run(k, names, text, seconds=WALL, progress=None):
    """The script in the first backup-worker pod that has the product's modules. Returns (result part, raw output). Lines are kept as they
    arrive, so Ctrl-C, a cut connection or a hanging pod loses nothing that was answered; ``ended`` says which, None when the script finished."""
    tried, short = [], [a for a in k if not a.startswith("--request-timeout")]   # 30 s is for short calls, this one runs for minutes
    for pod in sorted(names)[:6]:
        first, lines, ended, rc = time.time(), [], "connection_ended", None
        try:
            proc = workers.subprocess.Popen(short + ["-n", NS, "exec", "-i", pod, "-c", "backup-worker", "--", "python", "-"],
                                            stdin=workers.subprocess.PIPE, stdout=workers.subprocess.PIPE, stderr=workers.subprocess.DEVNULL)
        except OSError as exc:
            tried.append({"pod": names[pod], "exit": type(exc).__name__, "fatal": False})
            continue
        timer = threading.Timer(max(1, seconds + 40), proc.kill)
        timer.start()
        try:
            try:
                proc.stdin.write(text.encode())
                proc.stdin.close()
            except OSError:
                pass   # kubectl gave up before it read the script: its exit code says so
            for line in proc.stdout:
                lines.append(line)
                if progress:
                    progress(line)
            rc = proc.wait()
        except KeyboardInterrupt:
            ended = "interrupted_by_the_operator"
        finally:
            timer.cancel()
            if proc.poll() is None:
                proc.kill()
        raw = b"".join(lines)
        builds.note(raw)
        pid = re.search(rb'"kind": "start", "pid": (\d+)', raw)
        if pid and b'"kind": "done"' not in raw:
            workers.command(short + ["-n", NS, "exec", pod, "-c", "backup-worker", "--", "python", "-c", STOP, pid[1].decode()], 15)
        fatal = b'"kind": "fatal"' in raw
        tried.append({"pod": names[pod], "exit": rc, "fatal": fatal})
        if ended.startswith("interrupted") or raw and not fatal:
            return {"status": "ok" if raw and not fatal else ended, "ended": None if b'"kind": "done"' in raw else ended, "pod": names[pod], "pods_tried": tried,
                    "first_utc": workers.iso(first), "last_utc": workers.iso(time.time())}, raw
    return {"status": "no_pod_with_product_modules", "ended": None, "pods_tried": tried}, b""


PREPARED = None   # (query status, folders, skipped, {user: folder id hashes}, status of that query), read by prepare()


def prepare(mapping, tenant):
    """What the check asks about, read right after the durable facts: later sections can use up the database budget."""
    global PREPARED
    if not mapping or not tenant:
        return {"status": "no_pilot_anchor"}
    status, picked, skipped = items(mapping, tenant)
    others, every = {}, "not_needed"
    if picked:
        users = ",".join("('%s','%s'::uuid)" % (p, parent) for p, parent in sorted(mapping.items()))
        r = review.q(FOLDERS_SQL.format(users=users, tenant=tenant), 15, 60)
        others, every = {x["pilot"]: [hashlib.sha256(str(i).encode()).hexdigest()[:16] for i in (x.get("ids") or [])[:20000]] for x in r["rows"]}, r["status"]
    PREPARED = status, picked, skipped, others, every
    return {"status": status, "folders": len(picked), "skipped": skipped}


def items(mapping, tenant):
    users = ",".join("('%s','%s'::uuid)" % (p, parent) for p, parent in sorted(mapping.items()))
    r = review.q(ITEMS_SQL.format(users=users, tenant=tenant), 15, 60)
    picked, seen, skipped = [], {}, 0
    for x in r.get("rows") or []:
        if not (x.get("base_url") and x.get("folder_id") and x.get("tid")):
            continue
        key = (x["base_url"], x["folder_id"])
        counts, known = {"declared": x.get("declared_count"), "listed": x.get("observed_count")}, [
            hashlib.sha256(str(k).encode()).hexdigest() for k in x.get("known") or []]
        if key in seen:
            seen[key]["phases"].append(x["phase"])
            seen[key]["backup"][x["phase"]] = counts
            seen[key]["known"] += known      # only the children row names the children, and it can come second
            continue
        if len(picked) >= MAX_FOLDERS:
            skipped += 1
            continue
        item = {"key": "f-" + review.anon(x["scope_key"][:16])[:12], "user": x["pilot"], "phases": [x["phase"]],
                "base": x["base_url"], "listing": x.get("request_base"), "folder": x["folder_id"], "tid": x["tid"],
                "name": hashlib.sha256(x["name"].encode()).hexdigest() if x.get("name") else None,
                "known": known, "parent": hashlib.sha256(x["parent_id"].encode()).hexdigest() if x.get("parent_id") else None, "backup": {x["phase"]: counts},
                "gap": review._label(x.get("gap_kind")), "folder_class": review._label(x.get("folder_type")),
                "depth": x.get("depth"), "declared": x.get("declared_count"), "listed": x.get("observed_count")}
        seen[key] = item
        picked.append(item)
    return r.get("status"), picked, skipped


def plan(mapping, tenant):
    """Folders and the most requests the check would make, before any request."""
    if PREPARED is None:
        prepare(mapping, tenant)
    status, picked, skipped = PREPARED[:3]
    requests = sum((2 if p["listing"] and p["listing"] != p["base"] else 1) * (2 + 5 * len(p["phases"])) for p in picked)
    return status, picked, skipped, min(requests, MAX_REQUESTS)


def collect(k, names, mapping, tenant):
    if not mapping or not tenant:
        return {"status": "no_pilot_anchor", "requests_sent": 0}
    allowed = review.can_i(k, "create", "pods", NS, "exec")
    if allowed != "yes":
        return {"status": "exec_" + allowed, "requests_sent": 0}
    status, picked, skipped, planned = plan(mapping, tenant)
    if not picked:
        return {"status": "no_gap_folders_in_census" if status == "ok" else "database_" + str(status), "requests_sent": 0,
                "note": "no finished archive run of a pilot user still has an unresolved folder in the census"}
    others, every = PREPARED[3:]
    result = {"folders": len(picked), "folders_skipped_over_cap": skipped, "requests_planned_max": planned, "requests_sent": 0,
              "all_folder_ids": every, "folders_checked": [{k2: v for k2, v in p.items() if k2 in (
                  "key", "user", "phases", "gap", "folder_class", "depth", "declared", "listed", "backup")}
                  | {"routes": 2 if p["listing"] and p["listing"] != p["base"] else 1} for p in picked]}
    ran, raw = run(k, names, script(picked, others))
    result.update(ran)
    if result["status"] == "ok":
        rows = parse(raw)
        reqs = [r for r in rows if r.get("kind") == "request"]
        result.update(rows=rows, requests_sent=next((r["requests"] for r in rows if r.get("kind") == "done"), len(reqs)),
                      summary=summarise(picked, reqs), stopped=next((r.get("status") for r in rows if r.get("kind") == "limit"), ran["ended"]))
    return result


SAFE = {"kind", "item", "route", "what", "status", "outcome", "code", "inner_codes", "request_id", "retry_after", "seconds", "over_64_kib",
        "id_matches", "id_differs_only_in_encoding", "returned_id_is_another_folder_of_this_backup", "name_matches", "same_parent", "names_another_mailbox",
        "child_count_present", "item_count_present", "child_folder_count", "total_item_count", "children_listed", "more_pages",
        "children_not_in_backup", "phase", "pages", "finished", "entries", "direct_children", "known_children_missing",
        "children_on_another_mailbox", "requests", "error"}


def parse(raw, safe=SAFE):
    rows = []
    for line in (raw or b"").decode("utf-8", "replace").splitlines():
        try:
            obj = json.loads(line)
        except ValueError:
            continue
        if not isinstance(obj, dict):
            continue
        clean = {}
        for key, value in obj.items():
            if key not in safe:
                continue
            if key == "request_id":
                clean[key] = incident.request_id(value, incident.MASK) if value is not None else None
            elif isinstance(value, str):
                clean[key] = review._label(value)
            elif isinstance(value, list):
                clean[key] = [review._label(str(c)) for c in value[:20]]
            elif value is None or isinstance(value, (bool, int, float)):
                clean[key] = value
        rows.append(clean)
    return rows


def count_check(folder):
    """What the backup's count check meets for this folder: the three open explanations, or nothing wrong any more."""
    if not folder:
        return "not_checked"
    if folder.get("outcome") != "answered":
        return "no_answer"
    if folder.get("status") != 200:
        return "refused"
    if folder.get("id_matches") is not True:
        return "answers_another_id"
    if not (folder.get("child_count_present") and folder.get("item_count_present")):
        return "no_count"
    return "answer_too_large" if folder.get("over_64_kib") else "readable_now"   # the backup reads at most 64 KiB here


def changed(p, used):
    """What is different now from what the backup recorded: such a folder may answer in full and still not be the same case."""
    folder, kids = used.get("folder") or {}, used.get("childFolders") or {}
    items = ((p.get("backup") or {}).get("items") or {}).get("listed")
    more = kids.get("children_not_in_backup") if "children" in p["phases"] else 0
    return [name for name, yes in (("under_another_parent", folder.get("same_parent") is False), ("other_name", folder.get("name_matches") is False),
                                   ("%s_more_children" % more, more), ("more_items", items is not None and (folder.get("total_item_count") or 0) > items)) if yes]


def summarise(picked, reqs):
    """Per folder: what each route answered. 'listing route finds what the used route misses' is the wrong-mailbox case."""
    by = {}
    for r in reqs:
        by.setdefault(r.get("item"), {}).setdefault(r.get("route"), {})[r.get("what")] = r
    out = []
    for p in picked:
        routes = by.get(p["key"]) or {}
        used, listing = routes.get("used") or {}, routes.get("listing") or {}
        u_kids = (used.get("childFolders") or {}).get("children_listed")
        l_kids = (listing.get("childFolders") or {}).get("children_listed")
        verdict = ("not_checked" if not routes else
                   "wrong_mailbox_likely (the listing's mailbox serves the folder, the used route does not)"
                   if listing and (listing.get("folder") or {}).get("status") == 200
                   and ((used.get("folder") or {}).get("status") != 200 or (used.get("folder") or {}).get("id_matches") is False
                        or (l_kids or 0) > (u_kids or 0)) else
                   "microsoft_gap (every route answers the same and lists fewer than declared)"
                   if (used.get("folder") or {}).get("status") == 200 and u_kids is not None
                   and (used.get("folder") or {}).get("child_folder_count") is not None
                   and u_kids < (used.get("folder") or {}).get("child_folder_count") else
                   "complete_now (the folder answers, and lists as many children as it declares)"
                   if count_check(used.get("folder")) == "readable_now" and u_kids is not None
                   and u_kids >= used["folder"]["child_folder_count"] else
                   "folder_gone_at_every_route" if all((v.get("folder") or {}).get("status") == 404 for v in routes.values()) else
                   "inconclusive")
        trim = lambda side: {w: {k: v for k, v in r.items() if k not in ("kind", "item", "route", "what")} for w, r in side.items()}
        out.append({"folder": p["key"], "user": p["user"], "gap": p.get("gap"), "verdict": verdict, "changed": changed(p, used), "count_check": count_check(used.get("folder")),
                    "used": trim(used), "listing": trim(listing)})
    return out


def lines(result):
    """First page: how many gap folders behave how, per user."""
    if result.get("status") != "ok":
        return ["Archive folder check (--archive-probe): " + " | ".join(str(result[x]) for x in ("status", "why", "note") if result.get(x))]
    from collections import Counter
    groups = Counter()
    for f in result.get("summary") or []:
        d = f["used"].get("delta") or f["used"].get("items_delta") or {}
        first = f["used"].get("folder") or {}
        groups[(f["user"], f.get("gap"), f["count_check"], first.get("status"), first.get("code"), f["verdict"].split(" ")[0],
                "delta=%s" % ("not read" if not d else "complete" if d.get("finished") else "stopped at %s" % d.get("status")),
                "; since the backup: " + ", ".join(f["changed"]) if f.get("changed") else "")] += 1
    out = ["Archive folder check (--archive-probe): %d folders, %s GET requests%s" % (
        len(result.get("summary") or []), result.get("requests_sent"), ", " + result["stopped"] if result.get("stopped") else "")]
    for (user, gap, check, status, code, verdict, delta, since), n in groups.most_common(20):
        out.append("  User %s: %d x gap=%s, count check: %s (%s %s), %s, %s%s" % (user, n, gap, check, status, code, verdict, delta, since))
    return out
