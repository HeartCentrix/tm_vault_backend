"""Active Graph check (GET only). Runs inside ONE backup-worker pod with the application's own GraphClient and app
credentials, for a small sample of items that already failed, and records Microsoft's full answer.

Hard limits (enforced in the in-pod script, not just documented): GET only, allow-listed Graph paths, <= 50 items,
<= 150 requests, <= 2 requests/s, stop at the first 429/503, 120 s wall. Nothing is written anywhere. Tokens, secrets,
chat/message ids, URLs and names never leave the pod: only status, error codes, request ids, header facts and token
claim NAMES come back.
"""

import json
import time

import incident
import ours
import review
import workers

NS = review.NS
PER_FAMILY, MAX_ITEMS = 20, 50

ITEMS_SQL = """SELECT a.chat_id,e.obj->>'parent_graph_id' AS msg,e.obj->>'graph_id' AS att,e.obj->>'phase' AS phase,
  coalesce(e.obj->>'status_code',e.obj->>'lookup_status') AS status,e.obj->>'provider_code' AS code,
  r.external_id AS uid,t.external_tenant_id::text AS tid
  FROM chat_capture_attempts a JOIN resources r0 ON r0.id=a.resource_id LEFT JOIN resources r ON r.id=r0.parent_resource_id
  JOIN tenants t ON t.id=a.tenant_id
  CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(a.evidence_history)='array' THEN a.evidence_history ELSE '[]'::json END) h(obj)
  CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(h.obj->'capture_errors')='array' THEN h.obj->'capture_errors' ELSE '[]'::json END) e(obj)
  WHERE a.state::text IN ('PARTIAL','FAILED') AND a.created_at>={since}
  ORDER BY a.created_at DESC LIMIT 600"""

# In-pod script. ITEMS is replaced with a JSON literal. Prints one JSON object per line, nothing else.
POD = r'''
import asyncio, base64, json, os, re, sys, time, uuid
ITEMS = json.loads(__ITEMS__)
ALLOW = [re.compile(p) for p in (r"^/v1\.0/chats/[^/?]+(\?\$select=id,chatType)?$", r"^/v1\.0/chats/[^/?]+/members\?\$top=50$",
         r"^/v1\.0/chats/[^/?]+/messages\?\$top=1$", r"^/v1\.0/chats/[^/?]+/messages/[^/?]+$",
         r"^/v1\.0/users/[^/?]+/chats/[^/?]+\?\$select=id$", r"^/v1\.0/shares/u![A-Za-z0-9_-]+/driveItem\?\$select=id,size$")]
START, MAX_REQ, GAP, WALL = time.monotonic(), 150, 0.5, 120
def out(**kw):
    print(json.dumps(kw), flush=True)
try:
    sys.path.insert(0, os.readlink("/proc/1/cwd"))
    sys.path.insert(0, os.getcwd())
    from shared.config import settings
    from shared.graph_client import GraphClient
except Exception as e:
    out(kind="fatal", status="product_modules_unavailable", error=type(e).__name__); sys.exit(0)
def claims(token):
    try:
        body = token.split(".")[1]; body += "=" * (-len(body) % 4)
        c = json.loads(base64.urlsafe_b64decode(body))
        return sorted(c.get("roles") or []) + sorted((c.get("scp") or "").split())
    except Exception:
        return ["unreadable"]
def cls(msg):
    msg = re.sub(r"'[^']*'|\"[^\"]*\"|\S*[/@:]\S*|[0-9a-fA-F-]{16,}", "?", msg or "")
    return " ".join(msg.split()[:14])[:160]
async def main():
    sent, last = 0, 0.0
    apps = settings.GRAPH_APPS
    if not apps:
        out(kind="fatal", status="no_app_registration"); return
    clients = {}
    async def client(tid):
        if tid not in clients:
            c = GraphClient(apps[0]["client_id"], apps[0]["client_secret"], tid)
            tok = await c._get_token()
            clients[tid] = (c, tok)
            out(kind="token", app_index=1, apps_configured=len(apps), claims=claims(tok))
        return clients[tid]
    async def get(tid, path):
        nonlocal sent, last
        assert any(p.match(path) for p in ALLOW), "path not allow-listed"
        if sent >= MAX_REQ or time.monotonic() - START > WALL:
            raise TimeoutError("limit")
        c, tok = await client(tid)
        await asyncio.sleep(max(0, GAP - (time.monotonic() - last)))
        last = time.monotonic(); sent += 1
        crid = str(uuid.uuid4())
        async with c._http_session() as http:
            r = await http.request("GET", "https://graph.microsoft.com" + path,
                                   headers={"Authorization": "Bearer " + tok, "client-request-id": crid}, timeout=20)
        err = {}
        try:
            body = r.json()
            err = body.get("error") or {} if isinstance(body, dict) else {}
        except Exception:
            body = None
        h = r.headers
        res = {"status": r.status_code, "code": err.get("code"),
               "inner_code": ((err.get("innerError") or err.get("innererror") or {}).get("code")),
               "message_class": cls(err.get("message")), "request_id": h.get("request-id"), "client_request_id": crid,
               "date": h.get("date"), "retry_after": h.get("retry-after"),
               "ratelimit": {k: v for k, v in h.items() if k.lower().startswith(("ratelimit", "x-ms-throttle"))},
               "www_authenticate": {"present": "www-authenticate" in h,
                                    "claims": "claims=" in h.get("www-authenticate", ""),
                                    "error": (re.search(r'error="([a-z_]{1,40})"', h.get("www-authenticate", "")) or [None, None])[1]}}
        if r.status_code in (429, 503):
            res["stopped"] = True
        return res, body
    for it in ITEMS:
        fam, tid = it["family"], it["tid"]
        try:
            if it.get("att") and it.get("msg"):
                res, body = await get(tid, "/v1.0/chats/%s/messages/%s" % (it["chat"], it["msg"]))
                out(kind="request", family=fam, item=it["key"], route="chats/{id}/messages/{id}", **res)
                if res.get("stopped"): break
                att = next((a for a in (body or {}).get("attachments") or [] if a.get("id") == it["att"]), None) if res["status"] == 200 else None
                url = (att or {}).get("contentUrl") or ""
                host = re.sub(r"^https?://([^/]+).*$", r"\1", url).lower()
                out(kind="attachment", family=fam, item=it["key"], in_message=att is not None,
                    content_type=re.sub(r"[^a-z0-9./-]", "", ((att or {}).get("contentType") or "")[:60].lower()),
                    host_family="sharepoint" if host.endswith(".sharepoint.com") else "other" if host else None,
                    personal_site="-my." in host)
                if url.startswith("https://"):
                    enc = base64.urlsafe_b64encode(url.encode()).decode().rstrip("=")
                    res, _ = await get(tid, "/v1.0/shares/u!%s/driveItem?$select=id,size" % enc)
                    out(kind="request", family=fam, item=it["key"], route="shares/{url}/driveItem", **res)
                    if res.get("stopped"): break
            else:
                for route, path in (("chats/{id}", "/v1.0/chats/%s?$select=id,chatType" % it["chat"]),
                                    ("chats/{id}/messages?top=1", "/v1.0/chats/%s/messages?$top=1" % it["chat"])):
                    res, body = await get(tid, path)
                    extra = {"chat_type": (body or {}).get("chatType")} if route == "chats/{id}" and res["status"] == 200 else {}
                    out(kind="request", family=fam, item=it["key"], route=route, **res, **extra)
                    if res.get("stopped"): break
                res, body = await get(tid, "/v1.0/chats/%s/members?$top=50" % it["chat"])
                members = [m.get("userId") for m in (body or {}).get("value") or []] if res["status"] == 200 else []
                out(kind="request", family=fam, item=it["key"], route="chats/{id}/members", members=len(members),
                    user_is_member=(it.get("uid") in members) if members else None, **res)
                if it.get("uid"):
                    res, _ = await get(tid, "/v1.0/users/%s/chats/%s?$select=id" % (it["uid"], it["chat"]))
                    out(kind="request", family=fam, item=it["key"], route="users/{id}/chats/{id}", **res)
        except TimeoutError:
            out(kind="limit", status="request_or_time_cap_reached"); break
        except Exception as e:
            out(kind="error", family=fam, item=it["key"], error=type(e).__name__)
    out(kind="done", requests=sent, seconds=round(time.monotonic() - START, 1))
asyncio.run(main())
'''


def items(since):
    r = review.q(ITEMS_SQL.format(since=review.lit(since)), 15)
    picked, per = [], {}
    seen = set()
    for x in r.get("rows") or []:
        if not (x.get("chat_id") and x.get("tid")):
            continue
        fam = "%s/%s/%s" % (review._label(x.get("phase")), x.get("status"), review._label(x.get("code")))
        key = (x["chat_id"], x.get("msg"), x.get("att"))
        if key in seen or per.get(fam, 0) >= PER_FAMILY or len(picked) >= MAX_ITEMS:
            continue
        seen.add(key)
        per[fam] = per.get(fam, 0) + 1
        is_att = (x.get("phase") or "").upper().endswith("ATTACHMENT") and x.get("att") and x.get("msg")
        picked.append({"family": fam, "key": review.anon(x["chat_id"] + "|" + (x.get("att") or "")), "chat": x["chat_id"],
                       "msg": x.get("msg") if is_att else None, "att": x.get("att") if is_att else None,
                       "uid": x.get("uid"), "tid": x["tid"]})
    return r.get("status"), picked


def keep(value, name=None):
    """Numbers, yes/no, request ids and words of TM Vault's own code; the wording of an error only as far as it is one of its phrases."""
    if isinstance(value, dict):
        return {ours.text(str(key)): keep(item, key) for key, item in value.items()}
    if isinstance(value, list):
        return [keep(item, name) for item in value]
    if not isinstance(value, str) or name in ("date", "family", "item", "route"):      # item and family were made by items(), route is a constant of the script
        return value
    if name in ("request_id", "client_request_id"):
        return incident.request_id(value, incident.MASK)
    return review.scrub(value, 160) if name == "message_class" else review._label(value)


def collect(k, names, data):
    allowed = review.can_i(k, "create", "pods", NS, "exec")
    if allowed != "yes":
        return {"status": "exec_" + allowed, "requests_sent": 0}
    since = review.parse_utc((data.get("window") or {}).get("since_utc") or "") or int(time.time()) - 86400
    status, picked = items(since)
    if not picked:
        return {"status": "no_failed_items_in_database" if status == "ok" else "database_" + str(status), "requests_sent": 0}
    script = POD.replace("__ITEMS__", repr(json.dumps(picked)))
    result = {"status": "no_pod_with_product_modules", "items": len(picked),
              "families": sorted({p["family"] for p in picked}), "requests_sent": 0, "pods_tried": []}
    for pod in sorted(names)[:6]:
        first = time.time()
        try:
            p = workers.subprocess.run(k + ["-n", NS, "exec", "-i", pod, "-c", "backup-worker", "--", "python", "-"],
                                       input=script.encode(), capture_output=True, timeout=150)
            raw, rc = p.stdout, p.returncode
        except (OSError, workers.subprocess.TimeoutExpired) as exc:
            raw, rc = b"", type(exc).__name__
        rows = []
        for line in raw.decode("utf-8", "replace").splitlines():
            try:
                obj = json.loads(line)
            except ValueError:
                continue
            if isinstance(obj, dict):
                rows.append(keep(obj))
        fatal = next((r for r in rows if r.get("kind") == "fatal"), None)
        result["pods_tried"].append({"pod": names[pod], "exit": rc, "fatal": fatal and fatal.get("status")})
        if fatal or not rows:
            continue
        reqs = [r for r in rows if r.get("kind") == "request"]
        result.update(status="ok", pod=names[pod], rows=rows, requests_sent=len(reqs),
                      first_utc=workers.iso(first), last_utc=workers.iso(time.time()),
                      token_claims=next((r.get("claims") for r in rows if r.get("kind") == "token"), None))
        summary = {}
        for r in reqs:
            s = summary.setdefault(r["family"], {})
            key = "%s %s %s/%s" % (r["route"], r["status"], r.get("code"), r.get("inner_code"))
            s[key] = s.get(key, 0) + 1
        result["summary"] = summary
        break
    return result
