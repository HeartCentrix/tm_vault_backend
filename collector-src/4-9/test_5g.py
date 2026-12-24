"""Self-checks for build 5g: only TM Vault's own things, and no content or identity, in anything the collector writes. Run: python3 -I test_5g.py
A made-up cluster, database and Microsoft 365 around the whole collector: two other apps, another database, another pooler and events that are not TM Vault's, and one
recognisable invented name for every kind of content. A run must leave none of them in any file or on the screen, also with the last filter (ours.clean) switched off."""
import json, os, re, shutil, subprocess, sys, tempfile, zipfile
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import ours

# kind of content or identity -> how it is written in the made-up customer's data
CONTENT = {"chat topic": "Zebrafish acquisition talks", "member": "Quokka Wintergreen", "message preview": "please wire the narwhal funds", "mail subject": "Ostrich severance package",
           "file": "Pangolin-Budget-2031.xlsx", "folder": "Axolotl litigation", "site": "https://wombatcorp.sharepoint.com/sites/PlatypusDeal/Shared%20Documents/Pangolin-Budget-2031.xlsx",
           "address": "tapir.lemur@wombatcorp.example", "tenant domain": "wombatcorp.onmicrosoft.com", "sql literal": "Capybara salary"}
WORDS = ("zebrafish quokka wintergreen narwhal ostrich pangolin axolotl wombatcorp platypus tapir lemur capybara "      # content and identity
         "walrus okapi dugong manatee cassowary "                                                                       # other apps, their database, pooler, events, images
         "ibisnode gibbon 10.9.8.7").split()                                                                            # node, cluster name, address
SNAP, CHAT, TENANT, PERSON = "3a722671-1111-4111-8111-111111111111", "19:zebrafish0quokka@thread.v2", "31111111-1111-1111-1111-111111111111", "21111111-1111-1111-1111-111111111111"
C = CONTENT

LOG = """
INFO resource_progress type=USER_CHATS snapshot=%(s)s step=chat messages api=/chats/x/messages requests=9 items=4 since_last_progress_s=3
WARNING chat_capture_failure snapshot=%(s)s phase=CHAT_ATTACHMENT error=ChatGraphError status=403 code=accessDenied rejection_rule=host_not_allowed rejected_hostname=wombatcorp.sharepoint.com target_stage=content attachment_id=pangolin request_id=12345678-aaaa-4bbb-8ccc-1234567890ab topic="%(topic)s"
WARNING chat_note zebrafish acquisition talks with quokka wintergreen, 429
WARNING chat_odd phase=zebrafish reason=Axolotl error=Quokka
INFO resource_done type=USER_MAIL snapshot=%(s)s status=PARTIAL items=3 duration_s=9 reason="2 folders HTTP 404 (%(folder)s, inbox/axolotl); could not read %(subject)s of %(member)s"
INFO resource_done type=USER_MAIL snapshot=%(s)s status=PARTIAL items=3 duration_s=9 reason="3 mail folder(s) not read completely \u2014 /%(folder)s (holds 19,012 items), /ostrich severance (holds 3 items)"
ERROR GraphDownloadFailed: %(file)s for %(address)s in %(folder)s, upload failed
ERROR S3 upload failed key=wombatcorp/%(file)s bucket=wombatcorp-backup host 10.9.8.7 statement timeout
INFO HTTP Request: GET https://graph.microsoft.com/v1.0/users/%(address)s/mailFolders/Axolotl/messages?$search=ostrich "HTTP/1.1 429 Too Many Requests"
WARNING [GraphClient ab] 429 throttled reading "%(subject)s" for %(member)s, Retry-After 7
WARNING provider_turn_stalled snapshot=%(s)s stage=Zebrafish reason=%(member)s
WARNING chat_reference_trace {"snapshot":"%(s)s","trace_id":"%(hex)s","seq":1,"stage":"metadata","status":404,"code":"itemNotFound","host":"wombatcorp.sharepoint.com","path":"/sites/PlatypusDeal/%(file)s","source_url":"%(site)s","share_input":"%(site)s","attachment_id":"pangolin","request_id":"12345678-aaaa-4bbb-8ccc-1234567890ab","rule":"Quokka","target":"Zebrafish"}
WARNING shared.archive_diagnostics [ARCHIVE] archive_folder_gap {"snapshot_id":"%(s)s","stage":"post_repair","scope":"%(scope)s","path":"/%(folder)s","folder_type":"IPF.Note.Wombatcorp","well_known_name":"axolotl","code":"Zebrafish","validation":"axolotl litigation","declared":4,"observed":1}
WARNING [ARCHIVE] export failed for %(folder)s of %(member)s
WARNING MemoryError while loading %(subject)s
ERROR Traceback (most recent call last):
  File "/app/quokka/main.py", line 12, in _run
    raise ValueError("%(preview)s")
ValueError: %(preview)s
WARNING canceling statement due to statement timeout: SELECT * FROM resources WHERE display_name = '%(literal)s'
WARNING [MAIL-ATT-SKIP] WARNING %(member)s: 3 message(s) skipped
INFO provider_error_unclassified {"message":"%(preview)s"}
WARNING throttled 429 %(preview)s
""" % dict(s=SNAP, hex="a" * 32, scope="b" * 64, topic=C["chat topic"], folder=C["folder"], subject=C["mail subject"], member=C["member"], file=C["file"], address=C["address"], site=C["site"],
           preview=C["message preview"], literal=C["sql literal"])

DBLOG = [{"record": {"database_name": "tmvault_prod", "user_name": "quokka", "message": "duration: 9000.1 ms  statement: UPDATE resources SET display_name='%s' WHERE id=1 FOR UPDATE" % C["sql literal"],
                     "statement": "UPDATE resources SET display_name='%s'" % C["sql literal"], "sql_state_code": "57014"}},
         {"record": {"database_name": "walrus_crm", "user_name": "dugong", "message": "duration: 1.0 ms statement: select * from dugong where x='tmvault_prod' lock timeout"}},
         {"record": {"message": "automatic vacuum of table \"walrus_crm.public.manatee\" tmvault_prod statement timeout"}}]

KUBECTL = r'''#!%(python)s
import json, os, re, sys
W = os.environ["WORLD"]
a = [x for x in sys.argv[1:] if not x.startswith(("--context", "--request-timeout"))]
open(W + "/kubectl.log", "a").write(json.dumps(a) + "\n")
w = json.load(open(W + "/world.json"))
if a[:2] == ["config", "current-context"]: print("gibbon-prod-cluster"); sys.exit()
def opt(name): return a[a.index(name) + 1] if name in a else None
ns = opt("-n")
if "can-i" in a: print("yes"); sys.exit()
if "exec" in a:
    if a[-1] == "-":
        os.chdir(W + "/pod"); os.execv(sys.executable, [sys.executable, "-"])
    if a[-1].endswith("/fd"): print("0\n1\n2")
    if a[-1].endswith("limits"): print("Max open files            1024                 4096                 files")
    sys.exit()
if "logs" in a:
    print("\n".join(w["logs"].get(ns + "/" + a[a.index("logs") + 1], [])) if "--previous=true" not in a else ""); sys.exit()
def match(labels, selector):
    for part in re.findall(r"[^,(]+(?:\([^)]*\))?", selector or ""):
        m = re.fullmatch(r"\s*(\S+) (in|notin) \(([^)]*)\)", part)
        if m: hit = labels.get(m[1]) in m[3].split(","); hit = hit if m[2] == "in" else not hit
        elif "!=" in part: k, v = part.split("!="); hit = labels.get(k) != v
        elif "=" in part: k, v = part.split("="); hit = labels.get(k) == v
        else: hit = part in labels
        if not hit: return False
    return True
if "top" in a:
    for p in w["pods"]:
        if p["metadata"]["namespace"] == ns and match(p["metadata"]["labels"], opt("-l")): print(p["metadata"]["name"], "12m", "300Mi")
    sys.exit()
if "get" not in a: sys.exit(1)
if "--raw" in a: print("{}"); sys.exit()
rest = a[a.index("get") + 1:]; kind = {"pod": "pods", "configmap": "configmaps", "poolers.postgresql.cnpg.io": "poolers", "services": "services"}.get(rest[0], rest[0])
name = rest[1] if len(rest) > 1 and not rest[1].startswith("-") and rest[1] != opt("-n") else None
items = [o for o in w.get(kind, []) if (ns is None or "--all-namespaces" in a or o["metadata"]["namespace"] == ns) and match(o["metadata"].get("labels") or {}, opt("-l") or opt("--selector"))
         and (name is None or o["metadata"]["name"] == name)]
field = opt("--field-selector")
if field:
    for part in field.split(","):
        k, v = part.split("=")
        items = [o for o in items if str((o.get(k.split(".")[0]) or {}).get(k.split(".")[1]) if "." in k else o.get(k)) == v]
if name and not items: sys.stderr.write("NotFound"); sys.exit(1)
form = opt("-o")
if form == "json": print(json.dumps(items[0] if name else {"items": items})); sys.exit()
def walk(o, path):
    out = [o]
    for step in re.findall(r"\[[^\]]*\]|[^.\[\]]+", path):
        nxt = []
        for x in out:
            m = re.fullmatch(r'\[\?\(@\.name=="([^"]*)"\)\]', step)
            if m: nxt += [y for y in x or [] if y.get("name") == m[1]]
            elif step == "[*]": nxt += x or []
            elif isinstance(x, dict) and x.get(step) is not None: nxt.append(x[step])
        out = nxt
    return out
def render(form, o):
    out, pos = "", 0
    while pos < len(form):
        if form[pos] != "{":
            out += form[pos]; pos += 1; continue
        end = form.index("}", pos); tag = form[pos + 1:end]; pos = end + 1
        if tag.startswith("range"):
            depth, at = 1, pos
            while depth:
                m = re.compile(r"\{(range|end)").search(form, at); depth += 1 if m[1] == "range" else -1; at = m.end()
            for x in walk(o, tag[6:].lstrip(".")): out += render(form[pos:m.start()], x)
            pos = form.index("}", m.start()) + 1
        elif tag.startswith('"'): out += json.loads(tag)
        elif tag != "end": out += " ".join(str(x).lower() if isinstance(x, bool) else str(x) if not isinstance(x, dict) else json.dumps(x) for x in walk(o, tag.lstrip(".")))
    return out
sys.stdout.write(render(form.partition("=")[2], {"items": items}))
'''

PSQL = r'''#!%(python)s
import json, os, re, sys
W = os.environ["WORLD"]; sql = sys.stdin.read()
open(W + "/psql.log", "a").write(sql + "\n=====\n")
w = json.load(open(W + "/world.json"))
if "pg_namespace WHERE nspname" in sql: print("t"); sys.exit()
def show(rows):
    for r in rows: print(json.dumps(r))
if "/* report anchor */" in sql:
    show({"tag": tag, "id": prefix + "-1111-4111-8111-111111111111", "tenant_id": w["tenant"]} for tag, prefix in re.findall(r"SELECT '([\w-]+)' AS tag.*?BETWEEN '([0-9a-f]{8})-", sql, re.S)); sys.exit()
for key, rows in w["rows"]:
    if key in sql:
        show(rows); break
'''


def pod(ns, name, app, *, stack=True, container=None, image="harbor.wombatcorp.example/library/tmvault-backup-worker:20261223-4b24f41d", restarts=0, labels=None):
    c = container or app
    return {"metadata": {"namespace": ns, "name": name, "labels": labels or {"app": app, **({"stack": "tmvault"} if stack else {})}},
            "spec": {"nodeName": "ibisnode-01.gibbon.internal", "containers": [{"name": c, "image": image, "env": [{"name": "BACKUP_CONCURRENCY", "value": "4"}, {"name": "GRAPH_LABEL", "value": "wombatcorp"}],
                     "envFrom": [{"configMapRef": {"name": "tmvault-config" if stack else app + "-config"}}], "resources": {"limits": {"memory": "2Gi"}}}]},
            "status": {"phase": "Running", "startTime": NOW[:11] + "00:00:00Z", "podIP": "10.9.8.7", "containerStatuses": [{"name": c, "ready": True, "restartCount": restarts, "state": {"running": {"startedAt": NOW}},
                       "lastState": {"terminated": {"reason": "Error", "exitCode": 1, "finishedAt": NOW}} if restarts else {}}]}}


def event(ns, name, reason, message, kind="Pod", n=3):
    return {"metadata": {"namespace": ns, "name": "e"}, "involvedObject": {"kind": kind, "name": name}, "type": "Warning", "reason": reason, "message": message, "count": n, "firstTimestamp": NOW, "lastTimestamp": NOW}


import datetime as dt
NOW = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
WORKER = "backup-worker-7c9d8b6f5d-abcde"


def world(labelled=True):
    import test_5f as five
    base = {"run_type": "INCREMENTAL", "created_at": NOW[:19], "started_at": NOW[:19], "completed_at": NOW[:19], "wall_s": 9, "new_item_count": 1, "bytes_added": 1, "item_count": 9}
    reason = "2 folders HTTP 404 (%s, q4plan); GraphDownloadFailed: %s for %s; %s" % (C["folder"], C["file"], C["address"], C["mail subject"])
    error = {"chat_id": CHAT, "phase": "CHAT_ATTACHMENT", "att": "att-1", "msg": "m1", "status": "423", "code": "notAllowed", "inner_code": "Quokka", "error_type": "ChatGraphError", "lookup_status": None, "lookup_stage": None,
             "rule": None, "stage": None, "settled_as": None, "content_type": "application/vnd.wombatcorp.card", "link": "wombatcorp.sharepoint.com|sites|3|p|<100|xlsx", "rows": 6, "cycles": 3, "first_seen": NOW[:19],
             "last_seen": NOW[:19], "pilots": ["C"], "request_ids": ["12345678-aaaa-4bbb-8ccc-1234567890ab"]}
    foreign = {"pid": 77, "state": "active", "wait_event_type": "Lock", "wait_event": "transactionid", "backend_type": "client backend", "app": "dugong", "xact_age_s": 1, "query_age_s": 1, "state_age_s": 1, "has_xid": True,
               "query": "SELECT manatee FROM dugong", "blocked_by": []}
    rows = [
        ("ffff-ffff-ffff-ffffffffffff'::uuid)", [{"pilot": "C", "parent": PERSON, "tenant_id": TENANT}, {"pilot": "B", "parent": PERSON[:-1] + "2", "tenant_id": TENANT}]),
        ("main_here", five.database("x")["rows"]), ("hashtextextended", five.database("archive_item_work")["rows"]),
        ("chat_catalogue_scopes'->'resource' AS c", [
            dict(base, pilot="C", kind="USER_CHATS", sid="c1111111-1111-1111-1111-111111111111", status="PARTIAL", turns=None, chat_scope=five.record(five.OLD, [(1, "attachments unresolved: 1 (423 notAllowed)"), (2, "message enumeration incomplete (403 Forbidden)"), (3, C["chat topic"])]), reason=reason),
            dict(base, pilot="C", kind="USER_ARCHIVE", sid="a1111111-1111-1111-1111-111111111111", status="PARTIAL", chat_scope=None, reason=reason)]),
        ("AS nested", [dict(base, pilot="C", kind="USER_MAIL", sid="b1111111-1111-1111-1111-111111111111", status="PARTIAL", work_reasons="Quokka,checkpoint", numbers={"axolotl": 3}, nested={}, keys=["axolotl"], reason=reason)]),
        ("rejected_type", [error]),
        ("name_ext", [{"chat_id": CHAT, "msg": "m1", "att": "att-1", "u": C["site"], "name_ext": "quokka"}]),
        ("AS broken_percent_encoding", [{"chat_id": CHAT, "u": C["site"], "att": "a2", "content_type": "reference", "has_url": True, "has_content": False, "host": "wombatcorp.sharepoint.com", "path_shape": "sites", "file_ext": "quokka", "path_depth": 3, "url_length": "<100"}]),
        ("last_direct_read", [{"chat_id": CHAT, "status": "403", "code": "Forbidden", "inner_code": "Quokka", "pilots": ["C"], "cycles": 2, "chat_type": "zebrafish", "request_ids": [], "last_direct_read": None, "first_seen": NOW[:19], "last_seen": NOW[:19]}]),
        ("left(f.scope_key,16) AS scope", [{"pilot": "C", "sid": "a1111111-1111-1111-1111-111111111111", "scope": "a" * 16, "phase": "children", "state": "unresolved", "gap_kind": "axolotl", "declared": 3, "observed": 1, "code": "Quokka",
                                            "folder_type": "IPF.Note.Wombatcorp", "well_known_name": "axolotl", "metadata_validation": "axolotl litigation", "delta_reason": "Zebrafish"}]),
        ("storage_backends b", [{"kind": "s3", "name": "wombatcorp-backup", "enabled": True, "active": True}]),
        ("i.threads,i.posts", [{"grp": PERSON, "sid": SNAP, "status": "PARTIAL", "run_type": "FULL", "started_at": NOW[:19], "reason": reason, "threads": 2, "posts": 0, "attachments": 0}]),
        ("AS uid,t.external_tenant_id", [{"id": PERSON, "uid": "41111111-1111-1111-1111-111111111111", "tid": "t"}]),
        ("AS reason,count(*) AS snapshots", [{"kind": "USER_MAIL", "status": "PARTIAL", "reason": reason, "snapshots": 3}]),
        ("md5(r.tenant_id::text)", [{"tenant_key": "abcdef0123456789", "kind": "USER_MAIL", "status": "PARTIAL", "run_type": "FULL", "snapshots": 3}]),
        ("AS parent_id", [{"pilot": "C", "scope_key": "a" * 64, "phase": "children", "base_url": five.BOX % "MBX:Main", "folder_id": "m-2", "request_base": five.BOX % "MBX:Aux", "gap_kind": "axolotl", "declared_count": 3, "observed_count": 1,
                           "folder_type": "IPF.Note.Wombatcorp", "depth": 1, "name": C["folder"], "parent_id": None, "tid": "t", "known": ["m-21"]}]),
        ("SELECT c.pilot, newest.id FROM candidates", [{"pilot": "A", "id": SNAP}]),
        ("b.state AS bstate", [{"seen": NOW, "pid": 77, "xact_start": NOW, "query_start": NOW, "query": "SELECT id FROM resources WHERE display_name='%s' FOR UPDATE" % C["sql literal"], "qid": "5", "wait_event": "transactionid", "clipped": False,
                                 "holder": 78, "bstate": "active", "bstart": NOW, "bxact": NOW, "bquery": "UPDATE resources SET display_name='%s'" % C["member"], "bqid": "6", "bclipped": False, "blockers": 1}]),
        ("AS has_xid", [dict(foreign, app="quokka", query="SELECT * FROM resources WHERE display_name='%s'" % C["sql literal"], blocked_by=[78])]),
        (".pg_stat_statements", [{"calls": 3, "total_ms": 5, "mean_ms": 1, "max_ms": 2, "rows": 1, "shared_blks_read": 1, "temp_blks_written": 0, "query": "SELECT * FROM resources WHERE display_name='%s'" % C["sql literal"]}]),
        ("pg_extension", [{"schema": "public"}]),
        ("pg_db_role_setting", [{"database_level": True, "role_level": True, "role_key": "0123456789abcdef", "setconfig": ["search_path=walrus, dugong", "work_mem=64MB"]}]),
        ("AS waited_relation", [{"waited_relation": "manatee", "mode": "ShareLock", "waiting": 1}]),
        ("AS table_name", [{"table_name": "snapshot_items_%s" % TENANT.replace("-", ""), "n_live_tup": 1}]),
        ("a.state::text IN ('PARTIAL','FAILED') AND a.created_at", [{"chat_id": CHAT, "msg": "m1", "att": "att-1", "phase": "CHAT_ATTACHMENT", "status": "423", "code": "notAllowed", "uid": "u", "tid": "t"}]),
    ]
    stack = {} if labelled else {"stack": False}
    log = ["%s %s" % (NOW, line) if not line.startswith("  ") else "%s %s" % (NOW, line) for line in LOG.strip("\n").splitlines()]
    return {"tenant": TENANT, "rows": rows,
            "pods": [pod("itops", WORKER, "backup-worker", restarts=1, **stack), pod("itops", "job-service-5d8f7c6b9f-xk2lp", "job-service", image="harbor.wombatcorp.example/library/tmvault-job-service:1.2"),
                     pod("itops", "walrus-portal-5d8f7c6b9f-xk2lp", "walrus-portal", stack=False, container="walrus-nginx", image="registry.dugong.example/walrus/portal:9", restarts=6),
                     pod("itops", "okapi-etl-0", "okapi-etl", stack=False, container="okapi", image="registry.dugong.example/okapi:2", restarts=4),
                     pod("itops", "auth-service-5d8f7c6b9f-zz2lp", "auth-service", stack=False, container="cassowary", image="registry.dugong.example/cassowary:2", restarts=9),
                     pod("databases", "postgres-ha-1", "x", labels={"cnpg.io/cluster": "postgres-ha"}, container="postgres"), pod("databases", "tmvault-pooler-rw-6d8f7c6b9f-abcde", "x", labels={"cnpg.io/poolerName": "tmvault-pooler-rw"}, container="pgbouncer"),
                     pod("databases", "walrus-db-1", "x", labels={"cnpg.io/cluster": "walrus-db"}, container="postgres", restarts=3), pod("manatee", "seaweedfs-okapi-0", "okapi", stack=False, image="registry.dugong.example/seaweedfs-okapi:3")],
            "poolers": [{"metadata": {"namespace": "databases", "name": n}, "spec": {"cluster": {"name": c}, "type": "rw", "instances": i, "pgbouncer": {"poolMode": m, "parameters": {"default_pool_size": "120", **p}}}}
                        for n, c, i, m, p in (("tmvault-pooler-rw", "postgres-ha", 2, "transaction", {}), ("walrus-pooler", "walrus-db", 7, "session", {"walrus_param": "1"}))],
            "events": [event("itops", WORKER, "Unhealthy", "Readiness probe failed for wombatcorp at http://10.9.8.7:8080"), event("itops", "walrus-portal-5d8f7c6b9f-xk2lp", "BackOff", "Back-off restarting walrus-nginx"),
                       event("itops", "okapi-etl-0", "OkapiSyncFailed", "okapi sync failed"), event("itops", "auth-service-5d8f7c6b9f-zz2lp", "BackOff", "cassowary"), event("itops", "job-service-6d8f7c6b9f-gone1", "Evicted", "node ibisnode-01 low"),
                       event("databases", "postgres-ha-1", "Unhealthy", "probe 10.9.8.7"), event("databases", "walrus-db-1", "BackOff", "walrus"), event("databases", "dugong", "DugongFailed", "dugong", "Cluster")],
            "configmaps": [{"metadata": {"namespace": "itops", "name": "tmvault-config"}, "data": {"BACKUP_CONCURRENCY": "4", "GRAPH_LABEL": "wombatcorp", "DB_HOST": "x"}},
                           {"metadata": {"namespace": "itops", "name": "walrus-portal-config"}, "data": {"BACKUP_WALRUS": "7", "WORKER_OKAPI": "1"}}],
            "services": [{"metadata": {"namespace": "monitoring", "name": "loki", "labels": {"app.kubernetes.io/name": "loki"}}, "spec": {"ports": [{"port": 3100, "name": "http"}]}}],
            "logs": {"itops/" + WORKER: log, "databases/postgres-ha-1": ["%s %s" % (NOW, json.dumps(x)) for x in DBLOG], "itops/walrus-portal-5d8f7c6b9f-xk2lp": [NOW + " walrus"]}}


GRAPH = r'''
class Http(Http):
    async def request(self, method, url, headers=None, timeout=None, follow_redirects=True):
        if "/admin/exchange/" in url: 
            return await super().request(method, url, headers=headers, timeout=timeout, follow_redirects=False)
        no = lambda status, code: R(status, {"error": {"code": code, "message": C["message preview"] + " " + C["member"], "innerError": {"code": "Quokka"}}})
        if "lastMessagePreview" in url: return R(200, {"id": "x", "chatType": "zebrafish", "topic": C["chat topic"], "tenantId": "t", "lastMessagePreview": {"messageType": "message", "body": {"content": C["message preview"]}, "from": {"user": {"displayName": C["member"]}}}})
        if "/members" in url: return R(200, {"value": [{"userId": "u", "displayName": C["member"], "email": C["address"]}]})
        if "/chats/" in url: return no(403, "Forbidden")
        if "/list?" in url: return R(200, {"webUrl": C["site"], "list": {"template": "Platypus"}, "displayName": C["folder"]})
        if "/users?" in url: return R(200, {"value": [{"id": "1", "userPrincipalName": C["address"], "accountEnabled": True, "assignedPlans": []}]})
        if "deletedItems" in url: return R(200, {"value": [{"id": "1", "userPrincipalName": C["address"]}]})
        return no(423, "notAllowed")
'''


def setup(folder, labelled=True):
    import test_5f as five
    names, five.NAMES = five.NAMES, (C["folder"], "axolotl litigation", C["mail subject"], "inbox/ostrich severance", C["member"], "quokka")
    try:
        w, graph = world(labelled), five.fake()
    finally:
        five.NAMES = names
    json.dump(w, open(folder + "/world.json", "w"))
    os.makedirs(folder + "/bin"), os.makedirs(folder + "/pod/shared"), os.makedirs(folder + "/out")
    for name, text in (("kubectl", KUBECTL), ("psql", PSQL)):
        with open(folder + "/bin/" + name, "w") as f:
            f.write(text % {"python": sys.executable})
        os.chmod(folder + "/bin/" + name, 0o755)
    for name, text in {"httpx.py": "class AsyncClient:\n    async def send(self, request, **kw):\n        return 'sent'\n", "shared/__init__.py": "",
                       "shared/config.py": "class S:\n    GRAPH_APPS = [{'client_id': 'c', 'client_secret': 's'}]\nsettings = S()\n",
                       "shared/graph_client.py": "C = %r\n" % C + graph.replace("class GraphClient:", GRAPH + "\nclass GraphClient:")}.items():
        open(folder + "/pod/" + name, "w").write(text)


COMMAND = ("--read-only", "--no-exec", "--mask-folder-paths", "--archive-probe", "--link-probe")


def run(target, folder, args=COMMAND, **env):
    """The collector at ``target`` (ZIP or folder) in the made-up world: (the files of its ZIP, what it printed, its kubectl calls, its SQL)."""
    p = subprocess.run([sys.executable, "-I", target, *args], cwd=folder + "/out", capture_output=True, timeout=420, env={**os.environ, "WORLD": folder, "PATH": folder + "/bin:" + os.environ["PATH"], **env})
    found = sorted(n for n in os.listdir(folder + "/out") if n.endswith(".zip"))
    assert found, (p.returncode, p.stdout[-1500:], p.stderr[-1500:])
    with zipfile.ZipFile(folder + "/out/" + found[-1]) as z:
        files = {n: z.read(n).decode() for n in z.namelist()}
    calls = [json.loads(line) for line in open(folder + "/kubectl.log")]
    return files, (p.stdout + p.stderr).decode(), calls, open(folder + "/psql.log").read().split("\n=====\n")


def quick(folder, filtered):
    """The sources with a shorter wait between the two observations; ``filtered`` False also switches the last filter off."""
    src = folder + "/src"
    shutil.copytree(HERE, src, ignore=shutil.ignore_patterns("__pycache__", "*.zip"))
    for name, old, new in (("__main__.py", "INTERVAL = 60", "INTERVAL = 2"), ("archive_probe.py", "time.monotonic(), __MAX__, 0.5,", "time.monotonic(), __MAX__, 0.0,")):
        text = open(src + "/" + name).read()
        assert old in text, name
        open(src + "/" + name, "w").write(text.replace(old, new))
    if not filtered:
        open(src + "/ours.py", "a").write("\nclean = page = lambda value: value\n")
    return src


def leaks(files, printed):
    return sorted({(name, word) for name, body in [*files.items(), ("screen", printed)] for word in WORDS if word in body.lower()})


def judge(files, printed, calls, sql):
    found = leaks(files, printed)
    assert not found, found
    for call in calls:
        assert "--all-namespaces" not in call and "-A" not in call, call
        assert not any(x in " ".join(call) for x in ("walrus", "okapi", "dugong", "cassowary", "manatee")), call
        if "get" in call and "can-i" not in call and call[call.index("get") + 1] not in ("events",):
            rest = call[call.index("get") + 1:]
            assert "-l" in rest or not rest[1].startswith("-"), ("not scoped at the request", call)
        assert call[:2] == ["config", "current-context"] or call[call.index("-n") + 1] in (ours.NAMESPACE, ours.DATABASE_NAMESPACE), call
    for q in sql:
        if "pg_stat_statements" in q and "FROM pg_catalog.pg_extension" not in q and "pg_extension e" not in q and "pg_stat_statements_info" not in q:
            assert "dbid=" in q.replace(" ", ""), q[-900:]
        if "pg_locks" in q:
            assert "current_database()" in q.split("pg_locks", 1)[1], q[-900:]
        assert "datname IS NULL" not in q, q[-900:]
    page = files["START-HERE.txt"]
    assert "Other pods in the namespace, not looked at: 3\n" in page, page[:3000]
    assert "No message, mail, file or folder content and no names are in these files" in page
    pods = json.loads(files["review_pods.json"])
    assert sorted(p["app"] for p in pods["pods"].values()) == ["backup-worker", "job-service"], pods["pods"]
    assert pods["other_pods_not_looked_at"] == 3 and list(pods["configmaps"]) == ["tmvault-config"]
    ev = json.loads(files["kubernetes_events.json"])
    assert sorted((e["object"], e["reason"]) for ns in ev.values() if isinstance(ns, dict) for e in ns["events"]) == [("backup-worker", "Unhealthy"), ("job-service", "Evicted"), ("postgres-ha", "Unhealthy")], ev


def check_sources_clean_without_the_last_filter():
    """Every section on its own keeps names out: the last filter is a second lock, not the only one."""
    with tempfile.TemporaryDirectory() as folder:
        setup(folder)
        judge(*run(quick(folder, False), folder))


def check_everything_with_every_switch():
    """Also with the options the customer does not use (the general Graph check, no masking options): the defaults are the safe ones."""
    with tempfile.TemporaryDirectory() as folder:
        setup(folder)
        judge(*run(quick(folder, True), folder, ("--archive-probe", "--link-probe", "--no-stack-dump")))


def check_request_ids_masked_on_request():
    with tempfile.TemporaryDirectory() as folder:
        setup(folder)
        files, printed, calls, sql = run(quick(folder, False), folder, (*COMMAND, "--mask-hosts", "--mask-request-ids"))
        judge(files, printed, calls, sql)
        assert not [n for n, body in files.items() if "12345678-aaaa" in body or "1234567890ab" in body]


def check_old_cluster_without_the_label():
    """Pods that do not carry stack=tmvault yet: the backup workers are found by their own name, everything else without the label is not ours."""
    with tempfile.TemporaryDirectory() as folder:
        setup(folder, labelled=False)
        judge(*run(quick(folder, False), folder))


def check_filter():
    ours.REQUEST_IDS.clear()
    for kind, value in CONTENT.items():
        for text in (value, value.lower(), "count %s 3" % value, value.replace(" ", "_")):
            assert not [w for w in WORDS if w in ours.text(text).lower()], (kind, ours.text(text))
            assert not [w for w in WORDS if w in ours.phrases(text).lower()], (kind, ours.phrases(text))
    for name in ("Legal hold review", "Client report archive", "please send the client report before friday", "Failed payment export notice", "budget plan summary", "Grant Page"):       # ordinary words
        left = [w for w in ours.phrases("could not read %s of %s, 3 items" % (name, name)).replace("[w]", "").replace(",", "").split() if len(w) > 1 and w not in ours.SMALL | {"3", "items", "could", "read"}]
        assert not left, (name, left)
    for text in ("3 mail folder(s) not read completely", "1 of 9 chats incomplete: 1 attachments unresolved (423 notAllowed)", "chat visibility changed during resource capture", "canceling statement due to statement timeout",
                 "message enumeration incomplete (403 Forbidden)", "2 folders HTTP 404 ([names])", "resource_done type=USER_MAIL status=PARTIAL items=3"):
        assert ours.phrases(text) == text, (text, ours.phrases(text))
    same = ("chat_capture_failure CHAT_ATTACHMENT 423 notAllowed", "u-0123456789ab", "2026-12-24T03:00:00Z", "tmvault-backup-worker:20261223-4b24f41d", "ErrorItemNotFound", "500m", "8Gi", "IPF.Note", "graph.microsoft.com/users/{id}/chats/getAllMessages")
    for text in same:
        assert ours.text(text) == text, (text, ours.text(text))
    a, b = "12345678-aaaa-4bbb-8ccc-1234567890ab", "22345678-aaaa-4bbb-8ccc-1234567890ab"
    assert ours.clean({"request_id": a, "x": [b, a]}) == {"request_id": a, "x": ["[id]", a]}


CHECKS = [fn for name, fn in sorted(globals().items()) if name.startswith("check_")]
if __name__ == "__main__":
    import traceback
    failed = 0
    for fn in CHECKS:
        try:
            fn()
            print("ok", fn.__name__, flush=True)
        except Exception:
            failed += 1
            print("FAILED", fn.__name__, traceback.format_exc()[-3500:] if "-v" in sys.argv else traceback.format_exc().strip().splitlines()[-1][:3000], flush=True)
    sys.exit(bool(failed))
