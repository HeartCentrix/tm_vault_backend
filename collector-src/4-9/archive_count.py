"""Archive questions (part of --archive-probe): what one run has to answer about the pilot users' Online Archives, from the record of each
user's newest finished archive run and Microsoft's answers. GET only, at most MAX_REQUESTS requests and WALL seconds:
  lists        per mailbox of the archive, its list of all folders (folders/delta, the backup's own request): folders and items Microsoft
               counts there, against what the backup stored; and whether the main archive's list names what the child listings leave out
  calendar     a folder where Microsoft counts more items than it lists: eight ways to read it, compared by id in memory
  children     a folder with fewer child folders listed than counted: listed at the main archive, listed at the holder, named by the list
  ids          a folder below another one that an auxiliary mailbox holds: does that mailbox accept the main archive's id, and where does the
               main archive redirect to
  recoverable  Recoverable Items: found by walking up from a known folder, never by a well-known name in the address; can it be read
Each check has an allowance of its own (CAPS), a failure of one does not stop the others, and every limit that is hit is reported. Mailboxes
are m1 (main archive), m2 ...; only numbers, yes/no, HTTP status, Graph codes and Microsoft's own folder kinds leave the pod: no id, name or address."""

import hashlib
import json
import re

import archive_probe
import facts
import incident
import review

MAX_REQUESTS, WALL = 400, 600
CAPS = {"lists": (160, 100), "calendar": (64, 16), "children": (50, 12), "ids": (36, 12), "recoverable": (90, 15)}   # in all; per user, folder or list
CALENDARS = 4

LATEST = """WITH u(pilot,parent) AS (VALUES {users}),
latest AS (SELECT DISTINCT ON (u.pilot) u.pilot,s.id,s.status::text AS status,s.started_at,s.item_count,s.extra_data->'archive_capture'->'source'->>'base' AS main,
    s.extra_data->'archive_capture'->>'generation' AS gen FROM u JOIN resources r ON r.parent_resource_id=u.parent
    AND r.tenant_id='{tenant}'::uuid AND r.type::text='USER_ARCHIVE' JOIN snapshots s ON s.resource_id=r.id
    WHERE s.status::text IN ('PARTIAL','COMPLETED') AND EXISTS (SELECT 1 FROM archive_folder_work w WHERE w.snapshot_id=s.id AND w.phase='items')
    ORDER BY u.pilot,s.created_at DESC)"""

# scope_key of the parent's listing leads to the parent's own id. A gap counts whether the run is PARTIAL for it or only names it (newer builds).
SQL = LATEST + """,
f AS MATERIALIZED (SELECT l.pilot,l.main,w.* FROM latest l JOIN archive_folder_work w ON w.snapshot_id=l.id AND w.capture_generation::text=coalesce(l.gen,w.capture_generation::text)
    WHERE w.phase IN ('root','items','children','membership') AND w.state<>'excluded'),
short AS (SELECT f.pilot,f.phase,f.scope_key AS scope,f.folder_id AS folder,f.base_url AS base,f.evidence->>'request_base' AS listing,f.declared_count AS declared,
    f.observed_count AS observed,f.gap_kind AS gap,f.evidence->'folder_shape'->>'folder_type' AS type,substring(f.display_path from '[^/]+$') AS name,
    (SELECT nullif(p.folder_id,'') FROM f p WHERE p.pilot=f.pilot AND p.scope_key=f.parent_scope_key AND p.phase IN ('root','children') LIMIT 1) AS parent,
    row_number() OVER (PARTITION BY f.pilot,f.phase ORDER BY f.gap_kind='enumeration_failed' DESC NULLS LAST,f.evidence->'folder_shape'->>'folder_type'='IPF.Appointment' DESC NULLS LAST,
      f.declared_count-f.observed_count DESC NULLS LAST,f.scope_key) AS n
    FROM f WHERE f.phase IN ('items','children') AND f.folder_id<>'' AND (f.state='unresolved' OR f.phase='items' AND f.observed_count<f.declared_count)),
away AS (SELECT f.pilot,f.folder_id AS folder,f.base_url AS base,p.phase='children' AS below,
      row_number() OVER (PARTITION BY f.pilot ORDER BY p.phase='children' DESC,f.declared_count>0 DESC NULLS LAST,f.scope_key) AS n
    FROM f JOIN f p ON p.pilot=f.pilot AND p.scope_key=f.parent_scope_key AND p.phase IN ('root','children') WHERE f.phase='items' AND f.base_url<>f.main AND f.evidence->>'request_base'=f.main)
SELECT l.pilot,l.status,l.started_at AS started,l.item_count AS stored,l.main,(SELECT t.external_tenant_id::text FROM tenants t WHERE t.id='{tenant}'::uuid) AS tid,
  (SELECT array_agg(DISTINCT b.base) FROM (SELECT f.base_url AS base FROM f WHERE f.pilot=l.pilot AND f.phase<>'membership' UNION SELECT f.evidence->>'request_base' FROM f
     WHERE f.pilot=l.pilot AND f.phase IN ('items','children')) b WHERE b.base IS NOT NULL) AS boxes,
  (SELECT array_agg(DISTINCT f.folder_id) FROM f WHERE f.pilot=l.pilot AND f.folder_id<>'') AS known,
  (SELECT array_agg(DISTINCT f.folder_id) FROM f WHERE f.pilot=l.pilot AND f.phase='items' AND f.state='complete') AS read,
  (SELECT array_agg(DISTINCT f.folder_id) FROM f WHERE f.pilot=l.pilot AND f.phase='items' AND f.base_url=l.main AND f.evidence->>'request_base'=l.main) AS main_here,
  (SELECT json_agg(s ORDER BY s.n) FROM short s WHERE s.pilot=l.pilot AND s.phase='children' AND s.n<=25) AS gaps,
  (SELECT json_agg(s ORDER BY s.n) FROM short s WHERE s.pilot=l.pilot AND s.phase='items' AND s.observed<s.declared AND s.n<=25) AS short,
  (SELECT json_agg(json_build_object('folder',a.folder,'base',a.base,'below',a.below) ORDER BY a.n) FROM away a WHERE a.pilot=l.pilot AND a.n<=3) AS away
FROM latest l"""

# Counted by a hash and one mailbox at a time: sorting a million item ids would write hundreds of megabytes on the database server.
# ponytail: an item in a folder that was dropped later still counts here; the difference per mailbox is what matters.
STORED = LATEST + """ SELECT l.pilot,b.base,(SELECT count(DISTINCT hashtextextended(i.external_id,0)) FROM archive_item_work i WHERE i.snapshot_id=l.id
    AND i.capture_generation::text=coalesce(l.gen,i.capture_generation::text) AND i.location=b.base AND i.state='stored') AS items
  FROM latest l CROSS JOIN LATERAL (SELECT DISTINCT f.base_url AS base FROM archive_folder_work f WHERE f.snapshot_id=l.id AND f.phase IN ('root','items')) b"""

BOXED = r"^https://graph\.microsoft\.com/(v1\.0|beta)/admin/exchange/mailboxes(/[^/?#]+|\('[^/?#]+'\))/folders"
ALLOW = (BOXED + r"(/?\?includeHiddenFolders=true&\$top=200|/delta\?[^#]*|(/[^/?#]+|\('[^/?#]+'\))(\?\$expand=[^#]*|/childFolders\?[^#]*|/items\?[^#]*|/items/delta\?[^#]*)?)$")

# Microsoft's own kinds of folders under Recoverable Items; anything else is not reported by name.
KINDS = ("deletions", "purges", "versions", "discoveryholds", "substrateholds", "calendarlogging", "audits", "adminauditlogs", "syncissues")

BODY = r'''
from urllib.parse import quote, unquote, urljoin
CAPS, USERS, KINDS = EXTRA["caps"], EXTRA["users"], EXTRA["kinds"]
USED, LISTS, TOPS, SAME, SAID = {}, {}, {}, {}, set()
BIG, KIDS, SELECT = "odata.maxpagesize=200", "/childFolders?includeHiddenFolders=true&$top=200", "$select=id,changeKey,size,type"
class Cap(Exception):
    pass
def q(value):
    return quote(str(value), safe="=")
def base_of(url):
    """The folders address of the mailbox an address belongs to, or None."""
    m = re.match(r"https://graph\.microsoft\.com/(?:v1\.0|beta)/admin/exchange/mailboxes(?:/([^/?#]+)|\('([^/?#]+)'\))", str(url), re.I)
    return "https://graph.microsoft.com/beta/admin/exchange/mailboxes/%s/folders" % (m[1] or m[2]) if m else None
def label(user, url, add=False):
    """m1, m2 ... of a mailbox. One that the database does not know gets the next number when the list of all folders names it."""
    base, boxes = base_of(url), USERS[user]["boxes"]
    if not base:
        return None
    same = [unquote(b).lower() for b in boxes]
    if unquote(base).lower() not in same:
        if not add:
            return "another mailbox"
        boxes.append(base); same.append(unquote(base).lower())
    return "m%d" % (same.index(unquote(base).lower()) + 1)
def whole(value):
    return value if type(value) is int else None
def entries(body):
    rows = body.get("value")
    return [e for e in rows if isinstance(e, dict) and isinstance(e.get("id"), str) and e["id"]] if isinstance(rows, list) else []
async def ask(check, who, tid, url, prefer=None):
    """One GET within the allowance of its check. A redirect comes back as such. When Microsoft asks to wait longer than we do, everything ends."""
    for key, cap in ((check, CAPS[check][0]), (check + "/" + who, CAPS[check][1])):
        if USED.get(key, 0) >= cap:
            if key not in SAID:
                SAID.add(key); out(kind="cap", check=check, who=who, all=key == check, requests=cap)
            raise Cap(check)
    before = COUNT["sent"]
    try:
        res, body = await get(tid, url, prefer, follow=False, timeout=60)
    finally:
        for key in (check, check + "/" + who):
            USED[key] = USED.get(key, 0) + COUNT["sent"] - before
    if res["status"] == 429 or res["status"] == 503 and res.get("retry_after"):
        out(kind="answer", check=check, who=who, status=res["status"], code=res.get("code"), request_id=res.get("request_id"))
        raise Stop("microsoft_asks_to_wait")
    return res, body
def said(res):
    return {"status": res["status"], "code": res.get("code"), "request_id": res.get("request_id") if res["status"] != 200 else None, "answer": res.get("outcome")}
async def pages(check, who, tid, url, prefer=None, to_empty=False, hops=0):
    """(rows, what may be said about the reading). to_empty: follow the delta link too, until a page is empty."""
    rows, n, seen, meta, first = [], 0, set(), {"status": None}, {}
    while url and url not in seen:
        seen.add(url)
        try:
            res, body = await ask(check, who, tid, url, prefer)
            while hops and res["status"] in (301, 302, 307, 308):
                hops -= 1
                res, body = await ask(check, who, tid, urljoin(url, str(body.get("@location"))), prefer)
        except Cap:
            return rows, {**meta, "status": meta["status"], "pages": n, "whole": False, "limit": True}, first
        meta = said(res)
        if res["status"] != 200:
            return rows, {**meta, "pages": n, "whole": False}, first or body
        new = entries(body)
        n, first, rows = n + 1, first or body, rows + new
        meta["readable"] = isinstance(body.get("value"), list)
        url = body.get("@odata.nextLink") or (body.get("@odata.deltaLink") if to_empty and new else None)
    return rows, {**meta, "pages": n, "whole": not url and meta.get("readable", False)}, first
async def folder_list(user, base):
    """A mailbox's list of all folders, asked as the backup asks: hidden folders too, 200 a page by header, a redirect is an answer."""
    m, u, began = label(user, base), USERS[user], time.monotonic()
    rows, meta, body = await pages("lists", user + m, u["tid"], base + "/delta?includeHiddenFolders=true", BIG)
    latest = {e["id"]: None if "@removed" in e else e for e in rows}
    names = LISTS[user, m] = {k: e for k, e in latest.items() if e}
    sees = {k: label(user, e.get("parentMailboxUrl"), add=True) or m for k, e in names.items()}
    here = [e for k, e in names.items() if sees[k] == m]
    known, read, mine = set(u["known"]), set(u["read"]), set(u["main_here"])
    hashed = {k: h(k)[:16] for k in names}
    up = {}
    for e in names.values():
        if e.get("parentFolderId") and e["parentFolderId"] not in names:
            up[e["parentFolderId"]] = up.get(e["parentFolderId"], 0) + 1
    top = TOPS[user, m] = max(up, key=up.get) if up else None
    count = lambda es: sum(e["totalItemCount"] for e in es if type(e.get("totalItemCount")) is int)
    good = bool(rows) or meta["status"] == 200 and meta.get("readable", False)     # a list that breaks off still names folders
    out(kind="list", user=user, mailbox=m, **meta, redirected_to=label(user, urljoin(base, str(body.get("@location")))) if body.get("@location") else None, seconds=round(time.monotonic() - began, 1),
        **({} if not good else dict(named=len(names), removed=sum(e is None for e in latest.values()), in_backup=sum(x in known for x in hashed.values()),
        not_in_backup=sum(x not in known for x in hashed.values()), parent_not_named=sum(n for k, n in up.items() if k != top),
        without_parent=sum(not e.get("parentFolderId") for e in names.values()), in_other_mailboxes=len(names) - len(here), mailboxes_named=len(set(sees.values())),
        folders=len(here), items=count(here), folders_not_read=sum(hashed[e["id"]] not in read for e in here), items_not_read=count([e for e in here if hashed[e["id"]] not in read]),
        main_folders_of_backup=len(mine) if m == "m1" else None, main_folders_not_named=len(mine - set(hashed.values())) if m == "m1" else None)))
async def calendar(it):
    """Eight ways to read one folder, compared by id in memory."""
    tid, url, who = it["tid"], "%s/%s" % (it["base"], q(it["folder"])), it["key"]
    sent = COUNT["sent"]
    said_count = dict(counted=None, normal=None, associated=None)
    try:
        res, body = await ask("calendar", who, tid, url + "?$expand=" + quote("singleValueExtendedProperties($filter=id eq 'Integer 0x3602' or id eq 'Integer 0x3617')", safe="$=(),'"))
        tags = {str(p.get("id")).lower(): p.get("value") for p in body.get("singleValueExtendedProperties") or [] if isinstance(p, dict)} if res["status"] == 200 else {}
        number = lambda v: int(v) if str(v).isdigit() else None
        said_count = dict(counted=whole(body.get("totalItemCount")), normal=number(tags.get("integer 0x3602")), associated=number(tags.get("integer 0x3617")), **said(res))
    except Cap:
        pass
    seen, odata = {}, None
    async def read(name, path, prefer=None, to_empty=False, at=url):
        rows, meta, first = await pages("calendar", who, tid, at + path, prefer, to_empty)
        seen[name] = {h(r["id"]) for r in rows}
        base = seen["listing"]
        out(kind="variant", item=who, user=it["user"], variant=name, **meta, rows=len(rows), different=len(seen[name]), not_in_listing=len(seen[name] - base), missing_from_listing=len(base - seen[name]))
        return rows, first
    rows, first = await read("listing", "/items?" + SELECT + "&$top=1000&$count=true")
    odata = whole(first.get("@odata.count"))
    await read("track_changes", "/items?" + SELECT, "odata.track-changes, odata.maxpagesize=1000", True)
    await read("past_the_end", "/items?" + SELECT + "&$top=1000&$skip=%d" % len(rows))
    await read("v1", "/items?" + SELECT + "&$top=1000", at=url.replace("/beta/", "/v1.0/", 1))
    dated, _ = await read("received", "/items?$select=id,type&$top=1000&$expand=" + quote("singleValueExtendedProperties($filter=id eq 'SystemTime 0x0E06')", safe="$=(),'"))
    await read("change_listing", "/items/delta?" + SELECT, "odata.maxpagesize=1000")
    out(kind="calendar", item=who, user=it["user"], **said_count, odata_count=odata, without_received_time=sum(not r.get("singleValueExtendedProperties") for r in dated),
        ids_of_all_variants=len(set().union(*seen.values())), requests=COUNT["sent"] - sent)
async def kids(check, who, tid, base, folder):
    rows, meta, _ = await pages(check, who, tid, "%s/%s%s" % (base, q(folder), KIDS))
    return {e["id"] for e in rows}, meta
async def children(it):
    """One folder whose child folders are short: what each side lists and what the main archive's list of all folders names."""
    user, tid, who = it["user"], it["tid"], it["key"]
    listing, names = it.get("listing") or it["base"], LISTS.get((user, "m1"))
    usable = bool(names)
    main, by, at = USERS[user]["boxes"][0], label(user, listing), label(user, it["base"])
    folder, entry, by_name = it["folder"], None, None
    if by == "m1":
        entry = (names or {}).get(folder)
    elif usable:        # an auxiliary mailbox issued the id: the main archive knows the folder under another one, found by its place and name
        place = it.get("parent") or h(TOPS.get((user, "m1")))      # no parent folder: it lies directly below the top folder
        same = [e for e in names.values() if h(e.get("parentFolderId")) == place and h(e.get("displayName")) == it.get("name")]
        entry, by_name = (same[0], True) if len(same) == 1 else (None, False)
    ours = folder if by == "m1" else (entry or {}).get("id")
    counted = whole((entry or {}).get("childFolderCount"))
    counted = it.get("declared") if counted is None and by == "m1" else counted      # what the main archive said to the backup
    row = dict(issued_by=by, held_by=at, found_in_list_by_name=by_name, counted_by_main=counted, named_by_list=None, listed_at_main=None,
               main_status=None, listed_at_holder=None, status_at_holder=None, listed_at_issuer=None, unnamed=None,
               same_folder_as=None)
    if ours and SAME.setdefault((user, ours), who) != who:      # several mailboxes list one folder: counted once on the first page
        row["same_folder_as"] = SAME[user, ours]
    if usable and ours:
        named = {k for k, e in names.items() if e.get("parentFolderId") == ours}
        row["named_by_list"] = len(named)
    else:
        named = set()
    try:
        if by != "m1":
            found, meta = await kids("children", who, tid, listing, folder)
            row["listed_at_issuer"] = len(found) if meta["status"] == 200 else None
        if it["base"] != listing or by != "m1":
            found, meta = await kids("children", who, tid, it["base"], folder)
            row.update(listed_at_holder=len(found) if meta["status"] == 200 else None, status_at_holder=meta["status"])
        if ours:
            found, meta = await kids("children", who, tid, main, ours)
            row.update(listed_at_main=len(found) if meta["status"] == 200 else None, main_status=meta["status"])
            if at == "m1" and ours == folder:
                row.update(listed_at_holder=row["listed_at_main"], status_at_holder=meta["status"])
            row["unnamed"] = max(0, counted - len(found | named)) if counted is not None and (meta["status"] == 200 or usable) else None
    except Cap:
        pass
    out(kind="children", item=who, user=user, **row)
async def ids(user, n, folder, home, below):
    """The main archive's id of a folder that an auxiliary mailbox holds: accepted there, and where the main archive leads."""
    u, m = USERS[user], label(user, home)
    row = {}
    try:
        res, body = await ask("ids", user, u["tid"], "%s/%s" % (home, q(folder)))
        row.update(holder_status=res["status"], holder_code=res.get("code"), holder_same_id=body.get("id") == folder if res["status"] == 200 else None)
        res, body = await ask("ids", user, u["tid"], "%s/%s/items?$select=id&$top=1" % (u["boxes"][0], q(folder)))
        to = body.get("@location")
        row.update(items_status=res["status"], items_code=res.get("code"), items_rows=len(entries(body)) if res["status"] == 200 else None, items_to_holder=label(user, urljoin(home, str(to))) == m if to else None)
        res, body = await ask("ids", user, u["tid"], "%s/%s%s" % (u["boxes"][0], q(folder), KIDS))
        to = body.get("@location")
        row.update(children_status=res["status"], children_code=res.get("code"), children_to_holder=label(user, urljoin(home, str(to))) == m if to else None)
        if to:
            res, body = await ask("ids", user, u["tid"], urljoin(home, str(to)))
        row.update(children_listed=len(entries(body)) if res["status"] == 200 else None)
    finally:
        if row:
            out(kind="ids", item="n%d" % n, user=user, held_by=m, below_another_folder=below, **row)
async def recoverable(user):
    u, tested = USERS[user], False
    for base in list(u["boxes"]):
        m, tid = label(user, base), u["tid"]
        row, get_one = dict(found=None, held_by=None), lambda path, at=base: ask("recoverable", user, tid, at + path)
        try:
            at, root = TOPS.get((user, m)), None
            if not at:
                res, body = await get_one("?includeHiddenFolders=true&$top=200")
                row.update(said(res))
                at = next((e.get("parentFolderId") for e in entries(body) if isinstance(e.get("parentFolderId"), str)), None)
            for _ in range(6):
                if not isinstance(at, str):
                    break
                res, body = await get_one("/" + q(at))
                row.update(said(res))
                up = body.get("parentFolderId") if res["status"] == 200 else None
                if str(body.get("wellKnownName")).lower().endswith("msgfolderroot"):
                    named = LISTS.get((user, m))
                    out(kind="top", user=user, mailbox=m, counted=whole(body.get("childFolderCount")), named_by_list=sum(e.get("parentFolderId") == at for e in named.values()) if named else None)
                    root = up; break
                if res["status"] != 200 or not isinstance(up, str):
                    break
                if up == at:
                    root = at; break
                at = up
            if isinstance(root, str):
                rows, meta, _ = await pages("recoverable", user, tid, "%s/%s%s" % (base, q(root), KIDS))
                row.update(meta, beside=len(rows))
                it = next((e for e in rows if str(e.get("wellKnownName")).lower().endswith("recoverableitemsroot")), None)
                row["found"] = bool(it) if it or meta["whole"] else None
                if it:
                    home = base_of(it.get("parentMailboxUrl")) or base
                    row["held_by"] = label(user, home, add=True)
                    rows, meta, _ = await pages("recoverable", user, tid, "%s/%s%s" % (home, q(it["id"]), KIDS))
                    row.update(meta, folders=len(rows), items=sum(whole(e.get("totalItemCount")) or 0 for e in rows), below=sum(whole(e.get("childFolderCount")) or 0 for e in rows))
                    for n, e in enumerate(rows, 1):
                        kind = re.sub("^(archive)?(recoverableitems)?", "", str(e.get("wellKnownName") or "").lower())
                        out(kind="under", user=user, mailbox=m, folder="r%d" % n, name=kind if kind in KINDS else None, items=whole(e.get("totalItemCount")), below=whole(e.get("childFolderCount")))
                    if not tested:
                        full = sorted((-(whole(e.get("totalItemCount")) or 0), n, e) for n, e in enumerate(rows, 1) if whole(e.get("totalItemCount")))[:3]
                        tested = bool(full)
                        for _, n, e in full:
                            res, body = await ask("recoverable", user, tid, "%s/%s/items?$select=id&$top=1" % (home, q(e["id"])))
                            out(kind="opened", user=user, mailbox=m, folder="r%d" % n, status=res["status"], code=res.get("code"), request_id=res.get("request_id") if res["status"] != 200 else None,
                                redirected=bool(body.get("@location")), rows=len(entries(body)) if res["status"] == 200 else None)
        finally:
            if row.get("status") or row["found"] is not None:
                out(kind="recoverable", user=user, mailbox=m, **row)
async def step(check, who, job):
    """A failure ends this one question only. The end of time or requests, a refused sign-in and a long wait end everything."""
    try:
        await job
    except Stop:
        raise
    except Cap:
        pass
    except Exception as e:
        out(kind="error", check=check, who=who, error=type(e).__name__)
async def main():
    spread = sorted(USERS, key=lambda u: (len(USERS[u]["boxes"]) < 2, u))
    try:
        for user in spread:
            await step("lists", user, folder_list(user, USERS[user]["boxes"][0]))
        for it in ITEMS:
            if it["what"] == "calendar":
                await step("calendar", it["key"], calendar(it))
        for it in ITEMS:
            if it["what"] == "children":
                await step("children", it["key"], children(it))
        for user in spread:
            # Folders of the main archive that another mailbox holds: below another folder first, from the backup, then from the list of all folders.
            u, names = USERS[user], LISTS.get((user, "m1")) or {}
            listed = [(k, base_of(e["parentMailboxUrl"]), True) for k, e in names.items()
                      if base_of(e.get("parentMailboxUrl")) and label(user, e["parentMailboxUrl"]) != "m1" and e.get("parentFolderId") in names]
            known = [(x["folder"], x["base"], x["below"]) for x in u["away"]]
            picked = {}
            for folder, home, below in [x for x in known if x[2]] + listed + [x for x in known if not x[2]]:
                if len(picked) < 3:
                    picked.setdefault(folder, (home, below))
            for n, (folder, (home, below)) in enumerate(picked.items(), 1):
                await step("ids", user, ids(user, n, folder, home, below))
        for user in spread:
            done = 1
            while done < len(USERS[user]["boxes"]):      # an auxiliary mailbox can name a further one
                await step("lists", user, folder_list(user, USERS[user]["boxes"][done]))
                done += 1
        for user in spread:
            await step("recoverable", user, recoverable(user))
    except Stop as stop:
        out(kind="limit", status=str(stop))
    except Exception as e:
        out(kind="error", check="all", error=type(e).__name__)
    out(kind="done", requests=COUNT["sent"], seconds=round(time.monotonic() - START, 1))
asyncio.run(main())
'''

PREPARED = None   # (query status, {user: what the database says}, users without records, status of the count per mailbox)


def users_sql(mapping):
    return ",".join("('%s','%s'::uuid)" % (p, parent) for p, parent in sorted(mapping.items()))


def read(mapping, tenant):
    """What the database says about each pilot user's newest finished archive run."""
    r = review.q(SQL.format(users=users_sql(mapping), tenant=tenant), 15, 60)
    if r.get("status") != "ok":
        return r.get("status"), {}, [], None
    users = {}
    for x in r["rows"]:
        if x.get("tid") and x.get("boxes") and x.get("main"):
            boxes = sorted(x["boxes"], key=lambda b: (b != x["main"], b))
            users[x["pilot"]] = dict(x, boxes=boxes if boxes[0] == x["main"] else [x["main"], *boxes], stored_at={})
    stored = review.q(STORED.format(users=users_sql(mapping), tenant=tenant), 15, 60) if users else {"status": "not_needed", "rows": []}
    for x in stored.get("rows") or []:
        if x["pilot"] in users:
            users[x["pilot"]]["stored_at"][x["base"]] = x["items"]
    return "ok", users, sorted(set(mapping) - set(users)), stored.get("status")


def prepare(mapping, tenant):
    global PREPARED
    if mapping and tenant:
        PREPARED = read(mapping, tenant)
        return {"status": PREPARED[0], "users": len(PREPARED[1])}


def key(row):
    return "f-" + review.anon(row["scope"][:16])[:12]


def hashes(values, digits=16):
    return [hashlib.sha256(str(v).encode()).hexdigest()[:digits] for v in (values or [])[:20000]]


def asks(users):
    """The folders to ask about: short calendars and other item folders first by gap, child folders that could not be read before short ones."""
    full = lambda v: hashlib.sha256(v.encode()).hexdigest() if v else None
    out, calendars = [], 0
    for user, x in sorted(users.items(), key=lambda kv: (len(kv[1]["boxes"]) < 2, kv[0])):
        common = lambda f, what: {"what": what, "user": user, "key": key(f), "tid": x["tid"], "base": f["base"], "folder": f["folder"]}
        for f in x.get("short") or []:
            if calendars < CALENDARS:
                calendars += 1
                out.append(common(f, "calendar"))
        out += [dict(common(f, "children"), listing=f.get("listing"), declared=f.get("declared"), parent=full(f.get("parent")), name=full(f.get("name"))) for f in x.get("gaps") or []]
    return out


def script(prepared, caps=None):
    users = {u: {"tid": x["tid"], "boxes": x["boxes"], "known": hashes(x.get("known")), "read": hashes(x.get("read")), "main_here": hashes(x.get("main_here")),
                 "away": [{"folder": a["folder"], "base": a["base"], "below": a["below"] is True} for a in x.get("away") or []]} for u, x in prepared[1].items()}
    return archive_probe.build(ALLOW, BODY, asks(prepared[1]), {"caps": caps or CAPS, "users": users, "kinds": KINDS}, MAX_REQUESTS, WALL, 60)


# --------------------------------------------------------------------------- what may be kept

WORDS = {"kind": ("list", "variant", "calendar", "children", "ids", "top", "recoverable", "under", "opened", "cap", "answer", "error", "limit", "done"),
         "check": (*CAPS, "all"), "variant": ("listing", "past_the_end", "v1", "received", "change_listing", "track_changes"), "name": KINDS,
         "answer": ("answered", "timeout", "no_answer", "path_not_allow_listed"),
         "limit": ("request_or_time_cap_reached", "stopped_at_401", "microsoft_asks_to_wait")}
SHAPES = {"user": r"[A-Z]\d{0,2}", "mailbox": r"m\d{1,3}", "held_by": r"m\d{1,3}|another mailbox", "issued_by": r"m\d{1,3}|another mailbox", "redirected_to": r"m\d{1,3}|another mailbox",
          "folder": r"r\d{1,4}", "item": r"f-u-[0-9a-f]{4,12}|n\d{1,2}", "who": r"[A-Z]\d{0,2}(m\d{1,3})?|f-u-[0-9a-f]{4,12}", "same_folder_as": r"f-u-[0-9a-f]{4,12}", "error": r"[A-Za-z_]{1,60}"}
CODE = re.compile(r"Error[A-Za-z]{2,60}|[a-z]+[A-Z][A-Za-z]{2,60}|Forbidden|BadRequest|NotFound|ResourceNotFound|UnknownError|ServiceUnavailable|GatewayTimeout|TooManyRequests|Unauthorized|InternalServerError")


def clean(row):
    """Numbers, yes/no and our own words. A text that is none of these becomes "other": no name, id or address can pass."""
    out = {}
    for name, value in row.items():
        if value is None or isinstance(value, (bool, int, float)):
            out[name] = value
        elif name == "request_id":
            out[name] = incident.request_id(value, incident.MASK)
        elif isinstance(value, str):
            word = "limit" if name == "status" else name
            out[name] = value if word in WORDS and value in WORDS[word] or word in SHAPES and re.fullmatch(SHAPES[word], value) or (
                name.endswith("code") and CODE.fullmatch(value)) else "other"
    return out


def parse(raw):
    rows = []
    for line in (raw or b"").decode("utf-8", "replace").splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if isinstance(row, dict) and row.get("kind") in WORDS["kind"]:
            rows.append({k: v for k, v in clean(row).items() if re.fullmatch(r"[a-z_0-9]{1,40}", k)})
    return rows


# --------------------------------------------------------------------------- what it means

def verdict(c):
    """The table of the calendar study: what the eight ways to read a short folder say together."""
    v, counted = c["variants"], c["counted"]
    listing = v.get("listing") or {}
    if counted is None or listing.get("status") != 200:
        return "not decided: the folder's count or its listing did not answer (%s)" % listing.get("status")
    listed = listing["rows"]
    missing, all_ways = counted - listed, max((x.get("not_in_listing") or 0) for x in v.values())
    if missing <= 0:
        return "no gap now: Microsoft counts %d and lists %d" % (counted, listed)
    tracked = v.get("track_changes") or {}
    if (tracked.get("not_in_listing") or 0) >= missing:
        return "the missing items exist and can be backed up: the listing with change tracking names all %d" % counted
    if (v.get("past_the_end") or {}).get("not_in_listing"):
        return "a paging fault in the listing: rows come after its end. Reading on that way finds them"
    if (v.get("v1") or {}).get("not_in_listing"):
        return "a version fault: v1.0 lists items that beta leaves out. Reading v1.0 finds them"
    if c.get("associated") == missing:
        return "the count includes %d hidden (associated) items: nothing the user can see is missing" % missing
    if all_ways:
        return "one of the other ways names %d of the %d missing items; the rest is not listed anywhere" % (all_ways, missing)
    open_ = ["%s %s" % (name, x.get("status") or x.get("answer") or "not asked") for name in WORDS["variant"] for x in [v.get(name) or {}] if x.get("status") != 200 or not x.get("whole")]
    if open_:
        return "not decided: " + ", ".join(open_)
    return "every way of reading says %d, only the count says %d: a wrong count, or items Microsoft never lists. Ask Microsoft with these numbers" % (listed, counted)


def result(prepared, raw):
    rows = parse(raw)
    of = lambda kind, **where: [{k: v for k, v in r.items() if k not in ("kind", "user", *where)} for r in rows if r["kind"] == kind and all(r.get(k) == v for k, v in where.items())]
    out = []
    for user, x in sorted(prepared[1].items()):
        lists, stored = {r["mailbox"]: r for r in of("list", user=user)}, {}
        for base, n in x["stored_at"].items():
            stored["m%d" % (x["boxes"].index(base) + 1) if base in x["boxes"] else "another"] = n
        boxes = []
        for m in sorted({*lists, *("m%d" % (n + 1) for n in range(len(x["boxes"]))), *stored}, key=lambda m: (m == "another", int(m[1:] or 0) if m != "another" else 0)):
            r, kept = lists.get(m) or {}, stored.get(m, 0) if prepared[3] == "ok" else None
            boxes.append({"mailbox": m, "folders": r.get("folders"), "items": r.get("items"), "stored": kept, "difference": r["items"] - kept if r.get("items") is not None and kept is not None else None,
                          "read_to_the_end": bool(r.get("whole")), "status": r.get("status"), "folders_not_read": r.get("folders_not_read"), "items_not_read": r.get("items_not_read")})
        gaps = {key(f): f for f in (x.get("gaps") or []) + (x.get("short") or [])}
        calendar = []
        for f in of("calendar", user=user) + [{"item": i} for i in dict.fromkeys(r["item"] for r in rows if r["kind"] == "variant" and r.get("user") == user) if not of("calendar", item=i)]:
            c = {"counted": None, "associated": None, **f, "stored": (gaps.get(f["item"]) or {}).get("observed"), "counted_by_backup": (gaps.get(f["item"]) or {}).get("declared"),
                 "variants": {v["variant"]: {k: y for k, y in v.items() if k != "variant"} for v in of("variant", item=f["item"])}}
            calendar.append(dict(c, verdict=verdict(c)))
        children = [dict(r, counted_by_backup=(gaps.get(r["item"]) or {}).get("declared"), listed_by_backup=(gaps.get(r["item"]) or {}).get("observed"),
                         gap=review._label((gaps.get(r["item"]) or {}).get("gap"))) for r in of("children", user=user)]
        recover = [dict(r, children=of("under", user=user, mailbox=r["mailbox"]), reads=of("opened", user=user, mailbox=r["mailbox"])) for r in of("recoverable", user=user)]
        out.append({"user": user, "status": review._label(x.get("status")), "started": facts.when(x.get("started")), "stored": x.get("stored"), "mailboxes": boxes, "list": lists.get("m1"),
                    "top": next(iter(of("top", user=user, mailbox="m1")), None), "children": children, "children_asked": len(x.get("gaps") or []),
                    "calendar": calendar, "calendar_folders": len(x.get("short") or []), "ids": of("ids", user=user), "recoverable": recover})
    done = next((r for r in rows if r["kind"] == "done"), {})
    return {"users": out, "without_records": prepared[2], "stored_per_mailbox": prepared[3], "rows": rows, "limits_hit": of("cap"), "errors": of("error"), "requests_sent": done.get("requests"),
            "requests_allowed": MAX_REQUESTS, "seconds": done.get("seconds"), "seconds_allowed": WALL, "stopped": next((r["status"] for r in rows if r["kind"] == "limit"), None)}


def collect(k, names):
    if PREPARED is None:
        return {"status": "no_pilot_anchor", "requests_sent": 0}
    if not PREPARED[1]:
        return {"status": "database_" + str(PREPARED[0]) if PREPARED[0] != "ok" else "no_finished_archive_run_with_folder_records", "requests_sent": 0}
    allowed = review.can_i(k, "create", "pods", archive_probe.NS, "exec")
    if allowed != "yes":
        return {"status": "exec_" + allowed, "requests_sent": 0}
    ran, raw = archive_probe.run(k, names, script(PREPARED), WALL)
    if ran["status"] != "ok":
        return {"requests_sent": 0, **ran}
    found = result(PREPARED, raw)
    return {**ran, **found, "stopped": found["stopped"] or ran["ended"]}


# --------------------------------------------------------------------------- first page

TITLE = "Archive: what this run found (--archive-probe)"
STOPS = {"microsoft_asks_to_wait": "stopped: Microsoft asked to wait longer than a minute", "request_or_time_cap_reached": "stopped at the limit of requests or time", "stopped_at_401": "stopped: sign-in refused"}


def n(value):
    return "not answered" if value is None else format(value, ",") if type(value) is int else str(value)


def total_line(u):
    parts = ["%s counts %s, stored %s" % (m["mailbox"], n(m["items"]), "not known" if m["stored"] is None else n(m["stored"])) for m in u["mailboxes"]]
    known = [m["items"] for m in u["mailboxes"]]
    if None in known or not all(m["read_to_the_end"] for m in u["mailboxes"]):
        end = "the total is not known"
    else:
        lack = sum(known) - (u["stored"] or 0)
        end = "Microsoft counts %s in all, the backup holds %s: %s" % (n(sum(known)), n(u["stored"]), "the same" if not lack else "%s %s" % (n(abs(lack)), "fewer" if lack > 0 else "more"))
        both = [m["stored"] for m in u["mailboxes"]]
        if None not in both and sum(both) != (u["stored"] or 0):
            end += " (stored per mailbox adds up to %s)" % n(sum(both))
    shown = "; ".join(parts[:6]) + ("; +%d more in archive_probe.json" % (len(parts) - 6) if len(parts) > 6 else "")
    return "Items: %d mailbox%s: %s -> %s" % (len(parts), "" if len(parts) == 1 else "es", shown, end)


def list_line(u):
    r = u["list"]
    if not r:
        return "List of all folders: not asked"
    gaps = u["children_asked"]
    if r["status"] != 200 and not r.get("named"):
        why = "redirected to %s" % r["redirected_to"] if r.get("redirected_to") else "refused with %s %s" % (r["status"], r.get("code") or "") if r["status"] and r["status"] < 500 else "not answered (%s)" % (
            r["status"] or r.get("answer"))
        return "List of all folders: %s -> the backup cannot use it; the fixed build will name %d folders instead" % (why.strip(), gaps)
    if r["status"] != 200:
        return "List of all folders: %s folders, then %s -> not read to its end: the next backup asks again" % (n(r["named"]), "%s %s" % (r["status"] or r.get("answer"), r.get("code") or ""))
    text = "List of all folders: answered, %s folders on %s page%s in %s s, %s not in our backup, %s below a parent it does not name, %s without a parent" % (
        n(r.get("named")), r["pages"], "" if r["pages"] == 1 else "s", r["seconds"], n(r.get("not_in_backup")), n(r.get("parent_not_named")), n(r.get("without_parent")))
    if not r["whole"]:
        return text + " -> not read to its end"
    if r.get("main_folders_not_named"):
        return text + " -> it leaves out %s folders our backup read in the main archive: they are gone since, or the list is not complete" % n(r["main_folders_not_named"])
    return text + (" -> usable, and it names every folder our backup read in the main archive")


def children_line(u):
    rows = u["children"]
    if not rows:
        return "Child folders left out: none to ask about" if not u["children_asked"] else "Child folders left out: %d folders, not asked" % u["children_asked"]
    asked, rows = len(rows), [r for r in rows if not r.get("same_folder_as")]
    total = lambda name: sum(r[name] or 0 for r in rows)
    unknown = sum(r["unnamed"] is None for r in rows)
    end = ("not decided for %d folders" % unknown if unknown == len(rows) else
           "every counted child folder is listed now" if not total("unnamed") and total("listed_at_main") >= total("counted_by_main") else
           "the list names all folders the child listing left out" if not total("unnamed") else "%s child folders stay unnamed: the fixed build names these folders as a gap" % n(total("unnamed")))
    return "Child folders left out: %d of %d folders asked%s: the main archive counts %s and lists %s, the mailbox that holds them lists %s, the list names %s, still unnamed %s -> %s%s" % (
        asked, u["children_asked"], "" if asked == len(rows) else " (%d different ones)" % len(rows), n(total("counted_by_main")), n(total("listed_at_main")), n(total("listed_at_holder")), n(total("named_by_list")), n(total("unnamed")), end,
        "" if not unknown or unknown == len(rows) else ", not decided for %d" % unknown)


def ids_line(u):
    rows = u["ids"]
    if not rows:
        return "Folder ids across mailboxes: one mailbox, nothing to ask" if len(u["mailboxes"]) < 2 else "Folder ids across mailboxes: no folder to ask about"
    accept = sum(r.get("holder_status") == 200 for r in rows)
    lead = sum(bool(r.get("items_to_holder")) for r in rows)
    lost = sum(r.get("holder_status") != 200 and not r.get("items_to_holder") for r in rows)
    end = ("the fixed build reads these folders at the holder" if accept == len(rows) else "the fixed build reads these folders, some of them through the main archive" if not lost else
           "%d cannot be reached either way: the fixed build will name them" % lost)
    return "Folder ids across mailboxes: the holder accepts the main archive's id for %d of %d folders (same id back: %d); the main archive answers %s for items (to the holder: %d), %s for child folders -> %s" % (
        accept, len(rows), sum(bool(r.get("holder_same_id")) for r in rows), "/".join(sorted({str(r.get("items_status")) for r in rows})), lead,
        "/".join(sorted({str(r.get("children_status")) for r in rows})), end)


def calendar_lines(u):
    out = []
    for c in u["calendar"]:
        got = lambda name: n((c["variants"].get(name) or {}).get("rows"))
        out.append("Folder %s, items short: counted %s (hidden %s), listed %s, after the end %s, v1.0 %s, change listing %s, with change tracking %s, without a received time %s -> %s" % (
            c["item"], n(c["counted"]), n(c["associated"]), got("listing"), got("past_the_end"), got("v1"), got("change_listing"), got("track_changes"), n(c.get("without_received_time")), c["verdict"]))
    if u["calendar_folders"] > len(u["calendar"]):
        out.append("Folders with items short: %d more, not asked (at most %d folders in a run)" % (u["calendar_folders"] - len(u["calendar"]), CALENDARS))
    return out


def recoverable_line(u):
    rows = u["recoverable"]
    found = [r for r in rows if r["found"]]
    if not rows:
        return "Recoverable Items: not asked"
    if not found:
        return "Recoverable Items: %s" % ("not identifiable: no folder beside the visible tree carries Microsoft's name for it" if any(r["found"] is False for r in rows) else
                                          "not found, the way up answered %s" % "/".join(sorted({"%s %s" % (r.get("status") or r.get("answer"), r.get("code") or "") for r in rows})).strip())
    reads = [x for r in found for x in r["reads"]]
    kinds = ", ".join("%s %s" % (c["name"] or "unnamed kind", n(c["items"])) for r in found for c in r["children"] if c["items"])[:120]
    left = len(u["mailboxes"]) - len(rows)
    end = ("nothing in them to read" if not sum(r.get("items") or 0 for r in found) else "not asked whether they can be read" if not reads else
           "Microsoft lists their items to the backup app; the export itself is not tested (this check only reads). Not in the backup today" if all(x["status"] == 200 for x in reads) else
           "listing them answers %s" % "/".join(sorted({"%s %s" % (x["status"], x.get("code") or "") for x in reads})).strip())
    return "Recoverable Items: found in %s, %s items in %s folders%s%s -> %s" % (
        ", ".join(dict.fromkeys(r["held_by"] or r["mailbox"] for r in found)), n(sum(r.get("items") or 0 for r in found)), n(sum(r.get("folders") or 0 for r in found)), " (%s)" % kinds if kinds else "",
        ", %d mailboxes not looked at" % left if left > 0 else "", end)


def lines(r):
    if r.get("status") != "ok":
        return [TITLE, "  not done: " + str(r.get("status"))]
    out = ["%s: %s GET requests in %s s%s" % (TITLE, n(r.get("requests_sent")), "?" if r.get("seconds") is None else r["seconds"], "; " + STOPS.get(r["stopped"], "stopped: " + str(r["stopped"])) if r.get("stopped") else "")]
    for u in r["users"]:
        out.append("  User %s (newest finished archive run: %s, %s items stored)" % (u["user"], u["status"], n(u["stored"])))
        out += ["    " + x for x in (total_line(u), list_line(u), children_line(u), *calendar_lines(u), ids_line(u), recoverable_line(u))]
    out += ["  User %s: no finished archive run with folder records in the database (they are kept for a day), nothing asked" % u for u in r["without_records"]]
    names = {"lists": "lists of folders", "calendar": "folders with items short", "children": "child folders left out", "ids": "folder ids", "recoverable": "Recoverable Items"}
    out += ["  Limit reached: %s, %s requests%s" % (names.get(x["check"], x["check"]), x["requests"], " in all" if x.get("all") else " for " + re.sub(r"(?<=[A-Z\d])(?=m\d)", " ", str(x["who"]))) for x in r["limits_hit"]]
    out += ["  A question failed in our own code: %s %s (%s)" % (names.get(x.get("check"), x.get("check")), x.get("who") or "", x["error"]) for x in r["errors"]]
    return out
