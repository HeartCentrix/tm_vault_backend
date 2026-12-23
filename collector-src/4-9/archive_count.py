"""Archive item count (part of --archive-probe): what Microsoft counts in every mailbox that holds a part of a pilot user's archive (the
main archive and the auxiliary ones of an auto-expanding archive), next to what the backup stored. For the users whose newest finished
archive run has an open folder:
  tree      the mailbox's own list of all folders (folders/delta, 200 a page): folders, items in the folders it holds, and how many
            of these folders the backup never opened
  items     for a folder whose item listing is short: ids in the listing, in the change listing, and in both together
  special   the folders under Recoverable Items (never part of the archive backup): their item count
Counts only: no id, name or address leaves the pod. Same access, pace and rules as archive_probe, at most 60 requests of its own."""

import hashlib
import json

import archive_probe
import review

MAX_REQUESTS, WALL = 60, 240

SQL = archive_probe.ITEMS_SQL.split("SELECT l.pilot")[0] + """SELECT l.pilot,(SELECT s.item_count FROM snapshots s WHERE s.id=l.id) AS stored,
  (SELECT t.external_tenant_id::text FROM tenants t WHERE t.id='{tenant}'::uuid) AS tid,
  (SELECT s.extra_data->'archive_capture'->'source'->>'base' FROM snapshots s WHERE s.id=l.id) AS main,
  (SELECT array_agg(DISTINCT b.base) FROM (SELECT f.base_url AS base FROM archive_folder_work f WHERE f.snapshot_id=l.id AND f.phase IN ('root','items','children')
     UNION SELECT f.evidence->>'request_base' FROM archive_folder_work f WHERE f.snapshot_id=l.id AND f.phase IN ('items','children')) b WHERE b.base IS NOT NULL) AS boxes,
  (SELECT array_agg(DISTINCT f.folder_id) FROM archive_folder_work f WHERE f.snapshot_id=l.id AND f.phase='items' AND f.state='complete') AS ids,
  (SELECT json_agg(json_build_object('scope',f.scope_key,'base',f.base_url,'folder',f.folder_id,'declared',f.declared_count)) FROM archive_folder_work f
     WHERE f.snapshot_id=l.id AND f.phase='items' AND f.state='unresolved' AND f.gap_kind='count_shortfall') AS short
FROM latest l"""

ALLOW = (r"^https://graph\.microsoft\.com/(v1\.0|beta)/admin/exchange/mailboxes(/[^/?#]+|\('[^/?#]+'\))/folders(/delta\?[^#]*|(/[^/?#]+|\('[^/?#]+'\))"
         r"(/childFolders\?includeHiddenFolders=true&\$top=200|/items\?[^#]*|/items/delta\?[^#]*)?)$")

BODY = r'''
async def pages(tid, url, prefer=None):
    rows, res = [], {"status": None}
    while url:
        res, body = await get(tid, url, prefer)
        if res["status"] != 200:
            return rows, False, res
        rows += [e for e in body.get("value") or [] if isinstance(e, dict)]
        url = body.get("@odata.nextLink")
    return rows, True, res
BIG = "odata.maxpagesize=200"
def named(entries, name):
    return next((e for e in entries if str(e.get("wellKnownName") or "").lower().endswith(name)), None)
async def tree(it, roots):
    rows, whole, res = await pages(it["tid"], it["base"] + "/delta?includeHiddenFolders=true", BIG)
    have = set(EXTRA.get(it["user"]) or [])
    here = [e for e in rows if not e.get("parentMailboxUrl") or str(e["parentMailboxUrl"]).rstrip("/").lower() + "/folders" == it["base"].lower()]
    top = named(rows, "msgfolderroot")
    roots[it["key"]] = top and top.get("parentFolderId")
    here = [e for e in here if e is not top]
    new = [e for e in here if h(e.get("id"))[:16] not in have]
    count = lambda es: sum(e["totalItemCount"] for e in es if type(e.get("totalItemCount")) is int)
    out(kind="tree", item=it["key"], whole=whole, status=res["status"], folders=len(rows) - bool(top), held_here=len(here), items=count(here),
        folders_not_opened=len(new), items_not_opened=count(new))
async def short(it, roots):
    url = "%s/%s/items" % (it["base"], it["folder"])
    listed, a, _ = await pages(it["tid"], url + "?$select=id&$top=1000")
    changed, b, _ = await pages(it["tid"], url + "/delta?$select=id", BIG)
    listed, changed = {e.get("id") for e in listed}, {e.get("id") for e in changed}
    out(kind="short", item=it["key"], whole=a and b, listed=len(listed), in_delta=len(changed), together=len(listed | changed))
async def special(it, roots):
    if not roots.get(it["key"]):
        return
    rows, whole, res = await pages(it["tid"], "%s/%s/childFolders?includeHiddenFolders=true&$top=200" % (it["base"], roots[it["key"]]))
    root = named(rows, "recoverableitemsroot")
    if whole and root:
        rows, whole, res = await pages(it["tid"], "%s/%s/childFolders?includeHiddenFolders=true&$top=200" % (it["base"], root.get("id")))
        if whole:
            out(kind="special", item=it["key"], items=sum(e.get("totalItemCount") or 0 for e in rows), folders_below=sum(e.get("childFolderCount") or 0 for e in rows))
            return
    out(kind="special", item=it["key"], items=None, status=res["status"])
async def main():
    roots = {}
    try:
        for step, what in ((tree, "mailbox"), (short, "folder"), (special, "mailbox")):
            for it in ITEMS:
                if it["what"] == what:
                    await step(it, roots)
    except Stop as stop:
        out(kind="limit", status=str(stop))
    except Exception as e:
        out(kind="error", error=type(e).__name__)
    out(kind="done", requests=COUNT["sent"], seconds=round(time.monotonic() - START, 1))
asyncio.run(main())
'''

PREPARED = None


def items(mapping, tenant):
    """(query status, what to ask, {user: stored items and the hashes of the folder ids the backup read})."""
    users = ",".join("('%s','%s'::uuid)" % (p, parent) for p, parent in sorted(mapping.items()))
    r = review.q(SQL.format(users=users, tenant=tenant), 15, 60)
    asks, backup = [], {}
    for x in r.get("rows") or []:
        if not (x.get("tid") and x.get("boxes")):
            continue
        backup[x["pilot"]] = {"stored": x.get("stored"), "ids": [hashlib.sha256(str(i).encode()).hexdigest()[:16] for i in (x.get("ids") or [])[:20000]]}
        for n, base in enumerate(sorted(x["boxes"], key=lambda b: (b != x.get("main"), b))):
            name = "main" if base == x.get("main") else "auxiliary %d" % (n if x.get("main") in x["boxes"] else n + 1)
            asks.append({"what": "mailbox", "user": x["pilot"], "key": "%s %s" % (x["pilot"], name), "tid": x["tid"], "base": base})
        asks += [{"what": "folder", "user": x["pilot"], "key": "f-" + review.anon(f["scope"][:16])[:12], "tid": x["tid"], "base": f["base"], "folder": f["folder"],
                  "declared": f.get("declared")} for f in x.get("short") or []]
    return r.get("status"), asks, backup


def prepare(mapping, tenant):
    global PREPARED
    if mapping and tenant:
        PREPARED = items(mapping, tenant)


def script(asks, backup):
    return archive_probe.build(ALLOW, BODY, [{k: v for k, v in a.items() if k != "declared"} for a in asks], {u: b["ids"] for u, b in backup.items()}, MAX_REQUESTS, WALL)


SAFE = {"kind", "item", "whole", "status", "folders", "held_here", "items", "folders_not_opened", "items_not_opened", "listed", "in_delta", "together",
        "folders_below", "requests", "seconds", "error"}


def parse(raw):
    """As archive_probe.parse; the item is our own label ("C auxiliary 1"), not free text."""
    labels = {}
    for line in (raw or b"").decode("utf-8", "replace").splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if isinstance(row, dict) and row.get("item"):
            labels[len(labels)] = str(row["item"])[:40]
    rows, n = archive_probe.parse(raw, SAFE), 0
    for row in rows:
        if "item" in row:
            row["item"], n = labels[n], n + 1
    return rows


def summarise(asks, backup, rows):
    got = {(r["kind"], r.get("item")): r for r in rows}
    out = []
    for user, held in sorted(backup.items()):
        boxes = []
        for a in asks:
            if a["user"] == user and a["what"] == "mailbox":
                t, s = got.get(("tree", a["key"])) or {}, got.get(("special", a["key"])) or {}
                boxes.append({"mailbox": a["key"].partition(" ")[2], "read_to_the_end": t.get("whole", False), "recoverable_items": s.get("items"),
                              "recoverable_folders_below": s.get("folders_below"),
                              **{k: t.get(k) for k in ("folders", "held_here", "items", "folders_not_opened", "items_not_opened")}})
        total = lambda k: sum(b[k] or 0 for b in boxes)
        out.append({"user": user, "backup_items": held["stored"], "microsoft_items": total("items"), "folders_not_opened": total("folders_not_opened"),
                    "items_in_folders_not_opened": total("items_not_opened"), "complete": all(b["read_to_the_end"] for b in boxes), "mailboxes": boxes,
                    "short_folders": [{"folder": a["key"], "counted": a.get("declared"), **{k: got[("short", a["key"])].get(k) for k in ("listed", "in_delta", "together", "whole")}}
                                      for a in asks if a["user"] == user and a["what"] == "folder" and ("short", a["key"]) in got]})
    return out


def collect(k, names):
    if PREPARED is None:
        return {"status": "no_pilot_anchor", "requests_sent": 0}
    status, asks, backup = PREPARED
    if not asks:
        return {"status": "no_gap_folders_in_census" if status == "ok" else "database_" + str(status), "requests_sent": 0}
    allowed = review.can_i(k, "create", "pods", archive_probe.NS, "exec")
    if allowed != "yes":
        return {"status": "exec_" + allowed, "requests_sent": 0}
    ran, raw = archive_probe.run(k, names, script(asks, backup), WALL)
    result = {"requests_sent": 0, **ran}
    if result["status"] == "ok":
        rows = parse(raw)
        result.update(users=summarise(asks, backup, rows), requests_sent=next((r["requests"] for r in rows if r["kind"] == "done"), None),
                      stopped=next((r.get("status") for r in rows if r["kind"] == "limit"), ran["ended"]))
    return result


def lines(result):
    if result.get("status") != "ok":
        return ["Archive item count (--archive-probe): not done: " + str(result.get("status"))]
    out = ["Archive item count (--archive-probe): %s GET requests%s" % (result.get("requests_sent"), ", " + result["stopped"] if result.get("stopped") else "")]
    n = lambda v: "not answered" if v is None else format(v, ",")
    for u in result["users"]:
        out.append("  User %s: the backup holds %s items; Microsoft counts %s in %d mailboxes, %s of them in %s folders the backup did not open%s" % (
            u["user"], n(u["backup_items"]), n(u["microsoft_items"]), len(u["mailboxes"]), n(u["items_in_folders_not_opened"]), n(u["folders_not_opened"]),
            "" if u["complete"] else " (INCOMPLETE: a folder list was not read to its end)"))
        out += ["    %s: %s folders, %s held here with %s items, not opened %s with %s items; Recoverable Items (not in the archive backup): %s" % (
            b["mailbox"], *(n(b[k]) for k in ("folders", "held_here", "items", "folders_not_opened", "items_not_opened", "recoverable_items"))) for b in u["mailboxes"]]
        out += ["    folder %s: Microsoft counts %s items, lists %s, its change listing names %s, together %s" % (
            f["folder"], *(n(f[k]) for k in ("counted", "listed", "in_delta", "together"))) for f in u["short_folders"]]
    return out
