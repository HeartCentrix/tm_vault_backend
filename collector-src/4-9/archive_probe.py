"""Opt-in archive folder check (--archive-probe; off unless asked, also with --read-only). Answers, on any backend
build, whether the archive folders the backup could not fully list are Microsoft's gaps or are read at the wrong
mailbox: for each gap folder of the pilot users' latest archive run (at most MAX_FOLDERS) it reads the folder and its
child-folder list (hidden folders included) at (a) the route the backup used and (b) the route of the listing that
named the folder, when that differs (the folder's parentMailboxUrl pointed elsewhere).

Runs inside ONE backup-worker pod with TM Vault's existing app credentials (the same way as graph_probe). Hard limits
in the in-pod script: GET only, allow-listed archive folder paths, <= MAX_REQUESTS requests, <= 2/s, Retry-After
honoured up to 30 s once per request, stops at the first 401 or 403, 150 s wall. Nothing is written. Only HTTP status,
Graph error code and innerError chain, request id, counts and booleans come back: never ids, names or URLs (each folder
is reported under the collector's anonymous key)."""

import hashlib
import json
import time

import review
import workers

NS = review.NS
MAX_FOLDERS, MAX_REQUESTS = 50, 200

ITEMS_SQL = """WITH u(pilot,parent) AS (VALUES {users}),
latest AS (SELECT DISTINCT ON (u.pilot) u.pilot,s.id FROM u JOIN resources r ON r.parent_resource_id=u.parent
    AND r.tenant_id='{tenant}'::uuid AND r.type::text='USER_ARCHIVE' JOIN snapshots s ON s.resource_id=r.id
    WHERE EXISTS (SELECT 1 FROM archive_folder_work w WHERE w.snapshot_id=s.id) ORDER BY u.pilot,s.created_at DESC)
SELECT l.pilot,f.scope_key,f.phase,f.base_url,f.folder_id,f.evidence->>'request_base' AS request_base,f.gap_kind,
  f.declared_count,f.observed_count,f.evidence->'folder_shape'->>'folder_type' AS folder_type,
  length(coalesce(f.display_path,''))-length(replace(coalesce(f.display_path,''),'/','')) AS depth,
  (SELECT t.external_tenant_id::text FROM tenants t WHERE t.id='{tenant}'::uuid) AS tid,
  (SELECT array_agg(m.folder_id) FROM archive_folder_work m WHERE m.snapshot_id=f.snapshot_id
     AND m.capture_generation=f.capture_generation AND m.parent_scope_key=f.scope_key AND m.phase='membership') AS known
FROM latest l JOIN archive_folder_work f ON f.snapshot_id=l.id
WHERE f.phase IN ('items','children') AND f.state<>'excluded' AND (f.state<>'complete' OR NOT f.terminal_page
  OR (f.evidence->'count_reconciliation' IS NOT NULL AND coalesce(f.evidence->'count_reconciliation'->>'stable','false')<>'true'))
ORDER BY l.pilot,f.scope_key LIMIT 401"""

POD = r'''
import asyncio, hashlib, json, os, re, sys, time
ITEMS = json.loads(__ITEMS__)
ALLOW = re.compile(r"^https://graph\.microsoft\.com/(v1\.0|beta)/admin/exchange/mailboxes/[^/?#]+/folders/[^/?#]+"
                   r"(/childFolders\?includeHiddenFolders=true&\$top=200)?$")
START, MAX_REQ, GAP, WALL = time.monotonic(), __MAX__, 0.5, 150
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
class Stop(Exception):
    pass
def inner(err):
    chain, node = [], err.get("innerError") or err.get("innererror") or {}
    while isinstance(node, dict) and node and len(chain) < 5:
        if node.get("code"):
            chain.append(str(node["code"])[:60])
        node = node.get("innerError") or node.get("innererror") or {}
    return chain
async def main():
    sent, last = 0, 0.0
    apps = settings.GRAPH_APPS
    if not apps:
        out(kind="fatal", status="no_app_registration"); return
    clients = {}
    async def client(tid):
        if tid not in clients:
            c = GraphClient(apps[0]["client_id"], apps[0]["client_secret"], tid)
            clients[tid] = (c, await c._get_token())
        return clients[tid]
    async def get(tid, url):
        nonlocal sent, last
        if not ALLOW.match(url):
            raise Stop("path_not_allow_listed")
        for attempt in (1, 2):
            if sent >= MAX_REQ or time.monotonic() - START > WALL:
                raise Stop("request_or_time_cap_reached")
            c, tok = await client(tid)
            await asyncio.sleep(max(0, GAP - (time.monotonic() - last)))
            last = time.monotonic(); sent += 1
            async with c._http_session() as http:
                r = await http.request("GET", url, headers={"Authorization": "Bearer " + tok}, timeout=20)
            wait = r.headers.get("retry-after")
            if r.status_code in (429, 503) and attempt == 1 and wait and wait.isdigit() and int(wait) <= 30:
                await asyncio.sleep(int(wait))
                continue
            break
        try:
            body = r.json()
        except Exception:
            body = {}
        body = body if isinstance(body, dict) else {}
        err = body.get("error") or {} if r.status_code >= 400 else {}
        res = {"status": r.status_code, "code": (err.get("code") or None) and str(err["code"])[:60],
               "inner_codes": inner(err) if err else [], "request_id": r.headers.get("request-id"),
               "retry_after": wait}
        if r.status_code in (401, 403):
            out(kind="request", **res)
            raise Stop("stopped_at_%d" % r.status_code)
        return res, body
    def h(value):
        return hashlib.sha256(str(value).encode()).hexdigest()
    for it in ITEMS:
        routes = [("used", it["base"])] + ([("listing", it["listing"])] if it.get("listing") and it["listing"] != it["base"] else [])
        known = set(it.get("known") or [])
        try:
            for name, base in routes:
                res, body = await get(it["tid"], "%s/%s" % (base, it["folder"]))
                folder = {"id_matches": body.get("id") == it["folder"] if res["status"] == 200 else None,
                          "child_folder_count": body.get("childFolderCount") if res["status"] == 200 else None,
                          "total_item_count": body.get("totalItemCount") if res["status"] == 200 else None}
                out(kind="request", item=it["key"], route=name, what="folder", **res, **folder)
                res, body = await get(it["tid"], "%s/%s/childFolders?includeHiddenFolders=true&$top=200" % (base, it["folder"]))
                kids = [c.get("id") for c in body.get("value") or [] if isinstance(c, dict)] if res["status"] == 200 else []
                out(kind="request", item=it["key"], route=name, what="childFolders", **res,
                    children_listed=len(kids) if res["status"] == 200 else None, more_pages="@odata.nextLink" in body,
                    children_not_in_backup=sum(1 for k in kids if h(k) not in known) if res["status"] == 200 else None)
        except Stop as stop:
            out(kind="limit", status=str(stop)); break
        except Exception as e:
            out(kind="error", item=it["key"], error=type(e).__name__)
    out(kind="done", requests=sent, seconds=round(time.monotonic() - START, 1))
asyncio.run(main())
'''


def items(mapping, tenant):
    users = ",".join("('%s','%s'::uuid)" % (p, parent) for p, parent in sorted(mapping.items()))
    r = review.q(ITEMS_SQL.format(users=users, tenant=tenant), 15)
    picked, seen, skipped = [], {}, 0
    for x in r.get("rows") or []:
        if not (x.get("base_url") and x.get("folder_id") and x.get("tid")):
            continue
        key = (x["base_url"], x["folder_id"])
        if key in seen:
            seen[key]["phases"].append(x["phase"])
            continue
        if len(picked) >= MAX_FOLDERS:
            skipped += 1
            continue
        item = {"key": "f-" + review.anon(x["scope_key"][:16])[:12], "user": x["pilot"], "phases": [x["phase"]],
                "base": x["base_url"], "listing": x.get("request_base"), "folder": x["folder_id"], "tid": x["tid"],
                "known": [hashlib.sha256(str(k).encode()).hexdigest() for k in x.get("known") or []],
                "gap": review._label(x.get("gap_kind")), "folder_class": review._label(x.get("folder_type")),
                "depth": x.get("depth"), "declared": x.get("declared_count"), "listed": x.get("observed_count")}
        seen[key] = item
        picked.append(item)
    return r.get("status"), picked, skipped


def plan(mapping, tenant):
    """Folders and the most requests the check would make, before any request."""
    status, picked, skipped = items(mapping, tenant)
    requests = sum(4 if p["listing"] and p["listing"] != p["base"] else 2 for p in picked)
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
                "note": "the backend prunes a settled run's folder census; run soon after an archive run with gaps"}
    sent_items = [{k2: v for k2, v in p.items() if k2 in ("key", "base", "listing", "folder", "tid", "known")} for p in picked]
    script = POD.replace("__ITEMS__", repr(json.dumps(sent_items))).replace("__MAX__", str(MAX_REQUESTS))
    result = {"status": "no_pod_with_product_modules", "folders": len(picked), "folders_skipped_over_cap": skipped,
              "requests_planned_max": planned, "requests_sent": 0, "pods_tried": [],
              "folders_checked": [{k2: v for k2, v in p.items() if k2 in ("key", "user", "phases", "gap", "folder_class", "depth",
                                                                          "declared", "listed")} | {"routes": 2 if p["listing"] and p["listing"] != p["base"] else 1}
                                  for p in picked]}
    for pod in sorted(names)[:6]:
        first = time.time()
        try:
            p = workers.subprocess.run(k + ["-n", NS, "exec", "-i", pod, "-c", "backup-worker", "--", "python", "-"],
                                       input=script.encode(), capture_output=True, timeout=180)
            raw, rc = p.stdout, p.returncode
        except (OSError, workers.subprocess.TimeoutExpired) as exc:
            raw, rc = b"", type(exc).__name__
        rows = parse(raw)
        fatal = next((r for r in rows if r.get("kind") == "fatal"), None)
        result["pods_tried"].append({"pod": names[pod], "exit": rc, "fatal": fatal and fatal.get("status")})
        if fatal or not rows:
            continue
        reqs = [r for r in rows if r.get("kind") == "request"]
        result.update(status="ok", pod=names[pod], rows=rows, requests_sent=len(reqs), first_utc=workers.iso(first),
                      last_utc=workers.iso(time.time()), summary=summarise(picked, reqs),
                      stopped=next((r.get("status") for r in rows if r.get("kind") == "limit"), None))
        break
    return result


SAFE = {"kind", "item", "route", "what", "status", "code", "inner_codes", "request_id", "retry_after", "id_matches",
        "child_folder_count", "total_item_count", "children_listed", "more_pages", "children_not_in_backup", "requests",
        "seconds", "error"}


def parse(raw):
    rows = []
    for line in (raw or b"").decode("utf-8", "replace").splitlines():
        try:
            obj = json.loads(line)
        except ValueError:
            continue
        if isinstance(obj, dict):
            obj = {k: v for k, v in obj.items() if k in SAFE}
            for f in ("code", "error", "route", "what", "kind", "status"):
                if isinstance(obj.get(f), str):
                    obj[f] = review._label(obj[f])
            obj["inner_codes"] = [review._label(str(c)) for c in obj.get("inner_codes") or []]
            if obj.get("request_id") is not None:
                import incident
                obj["request_id"] = incident.request_id(obj["request_id"], incident.MASK)
            rows.append(obj)
    return rows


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
                   "folder_gone_at_every_route" if all((v.get("folder") or {}).get("status") == 404 for v in routes.values()) else
                   "inconclusive")
        out.append({"folder": p["key"], "user": p["user"], "verdict": verdict,
                    "used": {w: {k: v for k, v in r.items() if k not in ("kind", "item", "route", "what")} for w, r in used.items()},
                    "listing": {w: {k: v for k, v in r.items() if k not in ("kind", "item", "route", "what")} for w, r in listing.items()}})
    return out
