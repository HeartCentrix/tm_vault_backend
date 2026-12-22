"""Opt-in chat link check (--link-probe; off unless asked, also with --read-only): why does Microsoft refuse these files?
For up to PER_CLASS different addresses per class (Microsoft's status x container the link points into) of the pilot users'
failing chat attachments it asks, with GET only:
  lookup         the request the backup itself makes for the link (the product's own file_reference_path)
  list, site     after a 400: is the address a page, a list or a site? The same proof the next backend build asks for
  host           after a 400: does the host belong to this organization at all
  place          the OneDrive, site or Loop container that holds the file, by its address
  owner,         for a locked personal OneDrive (423): does the owner's account exist, is it enabled, does it have a plan
  deleted_users  with SharePoint; else, is it in the directory's deleted users (when the app may read them)
The general Graph check (graph_probe, without --read-only) repeats only the lookup; it is not repeated by it.

Same pod, access and hard limits as archive_probe (shared code): one backup-worker pod, existing app access, GET only,
allow-listed paths, <= 200 requests, <= 2/s, Retry-After honoured, stops at the first 401, 240 s. Nothing is written. Only
status, Graph code, innerError chain, request id, fixed Microsoft list-template names, booleans and counts come back."""

import json
from collections import Counter, defaultdict

import archive_probe
import facts
import review

PER_CLASS = 10
ROLES = ("Sites.Read.All", "Sites.ReadWrite.All", "Sites.FullControl.All", "Files.Read.All", "Files.ReadWrite.All", "User.Read.All",
         "Directory.Read.All", "FileStorageContainer.Selected", "Chat.Read.All")

ALLOW = (r"^https://graph\.microsoft\.com/v1\.0/(shares/[us]![A-Za-z0-9_-]+/(driveItem|list\?\$select=webUrl,list&\$expand=drive\(\$select=id\)|site\?\$select=webUrl)"
         r"|drives/[^/?#]+/(items/[^/?#]+|root:/[^?#]+)(\?\$expand=listItem\(\$select=sharepointIds\))?"
         r"|(users|groups|sites)/[^/?#]+/drive/(items/[^/?#]+|root:/[^?#]+)(\?\$expand=listItem\(\$select=sharepointIds\))?"
         r"|sites/[a-z0-9.-]+(:/[^?#]+)?\?\$select=id"
         r"|users\?\$filter=startsWith\(userPrincipalName,'[a-z0-9]+'\)&\$select=id,userPrincipalName,accountEnabled,assignedPlans&\$top=999"
         r"|directory/deletedItems/microsoft\.graph\.user\?[^#]*)$")

BODY = r'''
from urllib.parse import quote, unquote, urlsplit
G = "https://graph.microsoft.com/v1.0"
try:
    from shared.graph_file_reference import file_reference_path as backup_path
except Exception:
    backup_path = None
def share(url):
    return "/shares/u!" + base64.urlsafe_b64encode(url.encode()).decode().rstrip("=")
def clean(url):
    return url.strip(" ").partition("#")[0]
def path_of(url):
    return unquote(urlsplit(url or "").path).rstrip("/").lower()
def fold(name):
    return re.sub(r"[^a-z0-9]", "_", str(name).lower())
def roles(token):
    try:
        body = token.split(".")[1]
        have = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4))).get("roles") or []
    except Exception:
        return None
    return {name: name in have for name in EXTRA["roles"]}
DELETED, ONCE = {}, {}
async def deleted_users(tid):
    if tid not in DELETED:
        url, names, last = G + "/directory/deletedItems/microsoft.graph.user?$select=id,userPrincipalName&$top=999", [], {}
        for _ in range(5):
            last, body = await get(tid, url)
            names += [(u.get("id"), u.get("userPrincipalName")) for u in body.get("value") or [] if isinstance(u, dict)]
            url = body.get("@odata.nextLink")
            if not url:
                break
        out(kind="request", item=None, what="deleted_users", **last, entries=len(names), more_pages=bool(url))
        DELETED[tid] = (last.get("status") == 200, {fold(re.sub("^" + str(i).replace("-", ""), "", str(n), flags=re.I)) for i, n in names})
    return DELETED[tid]
async def once(item, what, tid, path):
    """A site, host or container is asked once; every file in it shares the answer."""
    if path not in ONCE:
        res, _ = await get(tid, G + path)
        ONCE[path] = res
        out(kind="request", item=item, what=what, **res)
    return ONCE[path]
async def owner(it, personal):
    start = re.match(r"[a-z0-9]*", personal.lower())[0]
    if not start:
        return "owner_unreadable"
    res, body = await get(it["tid"], G + "/users?$filter=startsWith(userPrincipalName,'%s')&$select=id,userPrincipalName,accountEnabled,assignedPlans&$top=999" % start)
    user = next((u for u in body.get("value") or [] if isinstance(u, dict) and fold(u.get("userPrincipalName")) == fold(personal)), None)
    plans = (user or {}).get("assignedPlans")
    plan = any(isinstance(p, dict) and p.get("service") == "SharePoint" and p.get("capabilityStatus") in ("Enabled", "Warning") for p in plans) if isinstance(plans, list) else None
    out(kind="request", item=it["key"], what="owner", **res, owner_found=user is not None if res["status"] == 200 else None,
        owner_enabled=user.get("accountEnabled") if user else None, owner_has_sharepoint_plan=plan if user else None, more_pages="@odata.nextLink" in body)
    if res["status"] != 200 or (not user and "@odata.nextLink" in body):
        return "owner_unreadable"
    if user:
        return "onedrive_owner_left/disabled" if user.get("accountEnabled") is False else "onedrive_owner_left/unlicensed" if plan is False else "onedrive_locked/owner_active"
    readable, gone = await deleted_users(it["tid"])
    return "onedrive_owner_left/deleted" if fold(personal) in gone else "onedrive_owner_left/no_account" if readable else "onedrive_owner_left/no_account_deleted_users_unreadable"
OWNERS = {}
async def ask(it):
    url, tid = clean(it["url"]), it["tid"]
    host = (urlsplit(url).hostname or "").lower()
    res, body = await get(tid, G + (backup_path(it["url"]) if backup_path else share(url) + "/driveItem"))
    out(kind="request", item=it["key"], what="lookup", **res, same_as_before=res["status"] == it["status"], is_file="file" in body, is_folder="folder" in body)
    if res["status"] is None:
        return "no_answer"
    if res["status"] == 200:
        return "resolves_now"
    if res["status"] == 400:
        base = share(url.rstrip("/"))
        res, body = await get(tid, G + base + "/list?$select=webUrl,list&$expand=drive($select=id)")
        listed = body.get("list") if isinstance(body.get("list"), dict) else {}
        out(kind="request", item=it["key"], what="list", **res, template=listed.get("template"), has_drive=bool(body.get("drive")) if res["status"] == 200 else None)
        if listed.get("template") == "webPageLibrary":
            return "sharepoint_page"
        if listed.get("template") and not body.get("drive"):
            return "sharepoint_list"
        if res["status"] == 400:
            res, body = await get(tid, G + base + "/site?$select=webUrl")
            same = res["status"] == 200 and path_of(body.get("webUrl")) == path_of(url)
            out(kind="request", item=it["key"], what="site", **res, address_is_the_site=same if res["status"] == 200 else None)
            if same:
                return "sharepoint_site"
        if (await once(it["key"], "host", tid, "/sites/%s?$select=id" % host))["status"] == 400:
            return "other_organization"
        if it.get("site_path") and it["site_path"] != "/":
            await once(it["key"], "place", tid, "/sites/%s:%s?$select=id" % (host, quote(unquote(it["site_path"]), safe="/")))
        return "not_proven"
    if res["status"] in (403, 423) and it.get("site_path") and it["site_path"] != "/":
        path = unquote(it["site_path"])
        at = await once(it["key"], "place", tid, "/sites/%s:%s?$select=id" % (host, quote(path, safe="/")))
        area = path.split("/")[1].lower()
        if area == "contentstorage" and at["status"] == 403:
            return "loop_component"
        if res["status"] == 423 and at["status"] != 423:
            return "file_locked_site_opens" if at["status"] == 200 else "file_locked_site_%s" % (at["status"] or "no_answer")
        if at["status"] == 423:
            if area != "personal":
                return "site_locked"
            if path.lower() not in OWNERS:
                OWNERS[path.lower()] = await owner(it, path.split("/")[2])
            return OWNERS[path.lower()]
        return "site_opens_file_refused" if at["status"] == 200 else "site_refused"
    return "answer_%s" % res["status"]
async def main():
    first = True
    for it in ITEMS:
        try:
            if first:
                first = False
                out(kind="app", apps_configured=len(settings.GRAPH_APPS), roles=roles((await client(it["tid"]))[1]))
            out(kind="proof", item=it["key"], proof=await ask(it))
        except Stop as stop:
            out(kind="limit", status=str(stop)); break
        except Exception as e:
            out(kind="error", item=it["key"], error=type(e).__name__)
    out(kind="done", requests=COUNT["sent"], seconds=round(time.monotonic() - START, 1))
asyncio.run(main())
'''


def pick(rows):
    """Up to PER_CLASS different addresses per class, classes in turn, so a limit never hides a whole class."""
    classes, by_url = defaultdict(list), {}
    for r in rows:
        if r["url"] in by_url:
            by_url[r["url"]]["attachments"].append(r["attachment"])
            continue
        group = classes[(r["status"], r["container"])]
        if len(group) < PER_CLASS:
            by_url[r["url"]] = {"key": "l-" + review.anon(r["url"])[2:], "status": r["status"], "container": r["container"], "url": r["url"],
                                "site_path": r["site_path"], "attachments": [r["attachment"]]}
            group.append(by_url[r["url"]])
    return [group[n] for n in range(PER_CLASS) for group in classes.values() if n < len(group)]


def plan():
    picked = pick(facts.PROBE)
    return picked, min(5 * len(picked), archive_probe.MAX_REQUESTS)


def script(picked):
    keep = ("key", "status", "url", "site_path", "tid")
    return archive_probe.build(ALLOW, BODY, [{k: v for k, v in p.items() if k in keep} for p in picked], {"roles": ROLES})


SAFE = {"kind", "item", "what", "status", "outcome", "code", "inner_codes", "request_id", "retry_after", "seconds", "same_as_before", "is_file",
        "is_folder", "template", "has_drive", "address_is_the_site", "owner_found", "owner_enabled", "owner_has_sharepoint_plan", "more_pages",
        "entries", "proof", "apps_configured", "requests", "error"}


def parse(raw):
    """archive_probe's filter, and the fixed permission names as booleans."""
    rows = archive_probe.parse(raw, SAFE)
    for line in (raw or b"").decode("utf-8", "replace").splitlines():
        if '"kind": "app"' in line:
            have = json.loads(line).get("roles") or {}
            next(r for r in rows if r.get("kind") == "app")["roles"] = {
                k: v for k, v in have.items() if isinstance(v, bool) and k in ROLES}
    return rows


def summarise(picked, rows):
    proof = {r.get("item"): r.get("proof") for r in rows if r.get("kind") == "proof"}
    classes = defaultdict(Counter)
    for p in picked:
        classes["%s into %s" % (p["status"], p["container"])][proof.get(p["key"], "not_asked")] += 1
    answers = Counter("%s %s %s/%s" % (r.get("what"), r.get("status") or r.get("outcome"), r.get("code"), ">".join(r.get("inner_codes") or []) or None)
                      for r in rows if r.get("kind") == "request")
    return {"proofs": {a: proof[p["key"]] for p in picked if p["key"] in proof for a in p["attachments"]},
            "by_class": {k: dict(v) for k, v in classes.items()}, "answers": dict(answers.most_common())}


def collect(k, names, tenant):
    if not tenant:
        return {"status": "no_pilot_anchor", "requests_sent": 0}
    picked, planned = plan()
    if not picked:
        return {"status": "no_failing_link_found", "requests_sent": 0}
    allowed = review.can_i(k, "create", "pods", archive_probe.NS, "exec")
    if allowed != "yes":
        return {"status": "exec_" + allowed, "requests_sent": 0}
    r = review.q("SELECT external_tenant_id::text AS tid FROM tenants WHERE id='%s'::uuid" % tenant)
    if not (r["rows"] and r["rows"][0].get("tid")):
        return {"status": "database_" + r["status"], "requests_sent": 0}
    picked = [dict(p, tid=r["rows"][0]["tid"]) for p in picked]
    result = {"addresses": len(picked), "attachments": sum(len(p["attachments"]) for p in picked), "requests_planned_max": planned, "requests_sent": 0}
    ran, raw = archive_probe.run(k, names, script(picked))
    result.update(ran)
    if result["status"] == "ok":
        rows = parse(raw)
        result.update(rows=rows, **summarise(picked, rows), requests_sent=next((x["requests"] for x in rows if x.get("kind") == "done"), None),
                      seconds=next((x.get("seconds") for x in rows if x.get("kind") == "done"), None),
                      stopped=next((x.get("status") for x in rows if x.get("kind") == "limit"), None))
    return result


def lines(result):
    if result.get("status", "ok") != "ok":
        return ["Chat link check (--link-probe): " + " | ".join(str(result[x]) for x in ("status", "why", "note") if result.get(x))]
    out = ["Chat link check (--link-probe): what Microsoft answers now, %s addresses, %s GET requests%s" % (
        sum(sum(v.values()) for v in result["by_class"].values()), result.get("requests_sent"), ", " + result["stopped"] if result.get("stopped") else "")]
    return out + ["  %s: %s" % (cls, ", ".join("%s x%d" % kv for kv in sorted(found.items(), key=lambda kv: -kv[1]))) for cls, found in result["by_class"].items()]
