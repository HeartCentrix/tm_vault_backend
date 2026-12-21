"""Bounded metadata-only lock samples, independent of access to the backup tables."""
import re
import time

import incident

# Keep statement structure only. No log text or statement from a server is ever executed.
WORDS = set("""select from where and or not is null as on in any returning by order limit offset
asc desc inner outer left right join of for key no share nowait skip locked update delete
insert into values set with only lock table mode access exclusive row start begin transaction
tm_vault public resources provider_work snapshots jobs provider_work_units snapshot_partitions
chat_capture_attempts chat_inventories snapshot_chat_inventories chat_item_versions
chat_inventory_items archive_item_work archive_folder_work snapshot_items copy_work_tasks
id resource_id parent_resource_id snapshot_id job_id tenant_id type external_id display_name
extra_data status state lease_owner_id lease_token lease_expires_at generation updated_at
created_at started_at last_reason next_eligible_at parent_lease_token snapshot_lease_token
suspension_generation continuation provider_work_id work_id partition_id
uuid text varchar bigint integer timestamp without time zone boolean json jsonb true false""".split())
KEYWORDS = set("select from where and or not is null as on in any returning by order limit offset asc desc inner outer left right join of for key no share nowait skip locked update delete insert into values set with only lock table mode access exclusive row uuid text varchar bigint integer timestamp without time zone boolean json jsonb".split())
TOKENS = re.compile(r"\s+|--[^\n]*|/\*.*?\*/|'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|\$\d{1,4}\b|[a-zA-Z_][\w$]*|\d+|::|<>|>=|<=|[.,()*=<>]|.", re.S)
TARGET = re.compile(r"\b(?:resources|provider_work(?:_units)?|snapshots|chat_capture_attempts|snapshot_chat_inventories|chat_item_versions|chat_inventories|chat_inventory_items)\b", re.I)


def template(query):
    """Render only fixed vocabulary and placeholders. Unknown identifiers stay masked."""
    if not query or query.startswith("<") or len(query)>8192:
        return None
    sql = []
    for m in TOKENS.finditer(query):
        token = m[0]
        if token.isspace() or token.startswith(("--", "/*")):
            continue
        word = token.lower().strip('"')
        if word in WORDS:
            sql.append(word.upper() if word in KEYWORDS else word)
        elif token in (".",",","(",")","*","=","<",">",">=","<=","<>","::") or re.fullmatch(r"\$[0-9]{1,4}",token):
            sql.append(token)
        elif token == ";":
            break
        elif token in ("'",'"',"$","\\","/"):
            return None
        else:
            sql.append("?")
    if not sql or sql[0] not in ("SELECT","UPDATE","INSERT","DELETE","WITH","LOCK"):
        return None
    return re.sub(r"\s*(::|\.)\s*",r"\1"," ".join(sql)).replace(" ,",",")[:4096]


# No query against a user relation. Restrict the wait list before asking the lock manager.
# Activity visibility is limited to the current role. No PID leaves this module.
SQL = r"""WITH w AS MATERIALIZED (
 SELECT a.pid,a.query,a.query_start,a.xact_start,a.wait_event,to_jsonb(a)->>'query_id' AS qid
 FROM pg_catalog.pg_stat_activity a
 WHERE a.datname=current_database() AND a.wait_event_type='Lock' AND a.state='active'
 AND a.pid<>pg_backend_pid() AND a.application_name IS DISTINCT FROM 'tmvault-focus-49'
 AND a.query ~* '\m(resources|provider_work|provider_work_units|snapshots|chat_capture_attempts|chat_inventories|chat_item_versions|chat_inventory_items|snapshot_chat_inventories)\M'
 ORDER BY a.query_start LIMIT 17
), pairs AS MATERIALIZED (
 SELECT w.*,pg_catalog.pg_blocking_pids(w.pid) AS blockers FROM w
)
SELECT statement_timestamp() AS seen,
 w.pid,w.xact_start,w.query_start,left(w.query,8192) AS query,w.qid,w.wait_event,
 octet_length(w.query)>=least(pg_size_bytes(current_setting('track_activity_query_size'))-1,8192) AS clipped,
 k.holder,b.state AS bstate,b.query_start AS bstart,b.xact_start AS bxact,
 left(b.query,8192) AS bquery,to_jsonb(b)->>'query_id' AS bqid,
 octet_length(b.query)>=least(pg_size_bytes(current_setting('track_activity_query_size'))-1,8192) AS bclipped,
 cardinality(w.blockers) AS blockers
 FROM pairs w LEFT JOIN LATERAL unnest(w.blockers) k(holder) ON true
 LEFT JOIN pg_catalog.pg_stat_activity b ON b.pid=k.holder AND b.datname=current_database()
 ORDER BY w.query_start,k.holder LIMIT 33"""


def statement(pid, start, xact, query, qid, clipped, state):
    from database_signals import fingerprint
    result = {"process_key": process_key(pid), "statement_start": start, "transaction_start": xact, "query_fingerprint": fingerprint(qid),
              "state": state if state in ("active","idle in transaction","idle in transaction (aborted)") else "unavailable"}
    if pid and xact:
        result["transaction_key"] = incident.anonymous(str(pid)+"/"+xact)
    shown = template(query)
    result["template"] = shown
    result["visibility"] = ("unavailable" if not query or query.startswith("<") else
                            "possibly_truncated" if clipped or (shown and len(shown)>=4096) else
                            "redacted" if shown else "withheld")
    return result


def sample():
    response = incident.select(SQL, private=True, activity=True)
    status = response["status"]
    if status == "permission_denied":
        response = incident.select(SQL.replace("pg_catalog.pg_blocking_pids(w.pid)","NULL::integer[]"),
                                   private=True, activity=True)
        status = "blocker_lookup_denied" if response["status"]=="ok" else response["status"]
    rows = []
    for r in response["rows"][:32]:
        waiter = statement(r["pid"],r["query_start"],r["xact_start"],r["query"],r["qid"],r["clipped"],"active")
        holder = statement(r["holder"],r["bstart"],r["bxact"],r["bquery"],r["bqid"],r["bclipped"],r["bstate"])
        holder["observation"] = ("current" if r["bstate"]=="active" else
                                 "last_visible" if r["bstate"] and r["bstate"].startswith("idle in transaction") else "unknown")
        rows.append({"observed_utc":r["seen"],"waiting":waiter,"blocking":holder,
                     "blocking_sessions":r["blockers"],"wait_event":r["wait_event"] if re.fullmatch(
                         "[a-z_]{1,36}",r["wait_event"] or "") else "other"})
    return {"status":status,"limit_reached":len(response["rows"])>32 or len({r["pid"] for r in response["rows"]})>=17,
            "utc":time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime()),"waits":rows}


def watch(stop, interval):
    samples = []
    start = time.monotonic()
    for offset in (0,2,6,12,22,36,50,60,90,120,150,180,230):
        if offset and (not interval or stop.wait(max(0,start+offset-time.monotonic()))):
            break
        try:
            result = sample()
        except Exception:
            result = {"status":"sample_failed","waits":[]}
        samples.append(result)
        if result["status"] not in ("ok","blocker_lookup_denied","statement_timeout","lock_timeout"):
            break
    return {"samples":samples,"observations":sum(len(r["waits"]) for r in samples),
            "scope":"Database-wide TM table waits. No pilot attribution from timing alone.",
            "interpretation":"A blocker can be running a later statement. A current or last query alone cannot prove which statement first acquired the lock."}


def process_key(value):
    if re.fullmatch(r"[1-9][0-9]{0,9}",str(value)):
        return incident.anonymous("pg-process/"+str(value))


def logged(rec, text, utc, fingerprint):
    """Keep only relevant SQL shapes from already-authorized PostgreSQL log streams."""
    if not TARGET.search(text):
        return None
    message = str(rec.get("message") or text)
    query = rec.get("statement") or rec.get("query")
    if not query:
        m = re.search(r"(?i)\b(?:statement|execute [^:\n]{1,96}|process [0-9]+):\s*((?:select|update|insert|delete|lock|with)\b.*)",message,re.S)
        query = m[1] if m else ""
    shaped = template(str(query)[:8192])
    if not shaped or not TARGET.search(shaped):
        return None
    holder = re.search(r"(?i)process holding the lock:\s*(\d+)", text)
    waiting = re.search(r"(?i)process (\d+) (?:still waiting|acquired|waits)",text)
    lock_wait = bool(holder or waiting or re.search(r"(?i)lock timeout|deadlock detected",message))
    if not lock_wait and not re.search(r"\bFOR (?:NO KEY )?UPDATE\b|^LOCK |^(UPDATE|DELETE FROM) (?:tm_vault\.)?(?:resources|provider_work)\b",shaped):
        return None
    return {"utc":utc, "template":shaped, "query_fingerprint":fingerprint,
            "process_key":process_key(rec.get("process_id") or rec.get("pid") or (waiting[1] if waiting else None)),
            "blocking_process_key":process_key(holder[1]) if holder else None,
            "signal":"wait_or_lock_event" if lock_wait else "possible_locking_statement",
            "possibly_truncated":len(str(query))>=8192 or len(shaped)>=4096}
