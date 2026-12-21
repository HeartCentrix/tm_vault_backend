"""Read-only evidence for the six December 16 USER_CHATS runs. No message content or raw stacks."""
from collections import Counter
from datetime import datetime
import json
import re
import threading

import chat_trace
import db_read
import incident
import worker_summary as ws

REPORT = dict(zip(("3a722671", "0c6c90ab", "b98937b8", "d4f6c093", "391bfc17", "e5bdbb1e"),
                  ("A-stall", "B-stall", "C-stall", "D-stall", "E-stall", "F-stall")))
START = "2026-12-16T19:35:00"
# Comparison only. Counts below never generate events or replace measured values.
REPORTED = dict(zip("ABCDEF", zip((128,188,154,37,91,38), (104,103,107,103,77,104))))
active = None

# A database refusal, a verified miss or an ambiguous match never authorizes a log fallback.
TRANSIENT = {"database_pressure", "connection_pressure", "persistent_database_pressure",
             "persistent_connection_pressure", "database_budget_exhausted", "lock_timeout",
             "statement_timeout", "client_timeout"}
RESOURCE_TYPE = re.compile(r"(?<!\S)type=([^\s]+)")


# Only match the reported chat snapshots. The caller checks tenant uniqueness, type and prefix first.
def scope(ids):
    tenant = incident.TENANT
    if not incident.UUID.fullmatch(tenant or "") or not ids:
        raise ValueError("No verified chat scope")
    values = []
    for sid, tag in ids.items():
        if not incident.UUID.fullmatch(sid) or REPORT.get(sid[:8]) != tag:
            raise ValueError("Invalid chat scope")
        values.append(f"('{tag[0]}','{sid}'::uuid)")
    return f"""WITH target(pilot,sid) AS (VALUES {','.join(values)}), p AS MATERIALIZED (
        SELECT t.pilot,s.id,s.resource_id,s.job_id,s.status,s.type,s.created_at,s.started_at,s.completed_at,
               s.lease_token,s.lease_owner_id,s.lease_expires_at,s.requeue_count,s.item_count,s.bytes_total,
               r.tenant_id
        FROM target t JOIN snapshots s ON s.id=t.sid JOIN resources r ON r.id=s.resource_id
        WHERE r.type::text='USER_CHATS' AND r.tenant_id='{tenant}'::uuid
          AND coalesce(s.started_at,s.created_at) >= timestamp '2026-12-13'
          AND coalesce(s.started_at,s.created_at) < timestamp '2026-12-16 21:41')
    """


WORK = """SELECT p.pilot,statement_timestamp() AS sampled_utc,p.status AS snapshot_status,p.type AS mode,
    p.started_at,p.completed_at,p.item_count,p.bytes_total,p.lease_expires_at AS snapshot_lease,
    p.requeue_count,j.status AS job_status,j.updated_at AS job_updated_at,j.requeue_count AS job_requeues,
    j.attempts AS job_attempts,j.max_attempts AS job_max_attempts,
    w.id AS work_key,w.state,w.generation,w.suspension_generation,w.protocol_version,
    w.lease_owner_id AS owner_key,w.lease_expires_at,w.lease_expires_at<=statement_timestamp() AS expired,
    w.next_eligible_at,w.next_eligible_at<=statement_timestamp() AS eligible_by_time,
    w.queue_entered_at,w.created_at AS work_created_at,w.completed_at AS work_completed_at,
    w.parent_settle_pending,w.partition_id IS NOT NULL AS partitioned,
    w.snapshot_lease_token=p.lease_token AS snapshot_fence_matches,w.job_lease_token=j.lease_token AS job_fence_matches,
    w.lease_owner_id=p.lease_owner_id AS snapshot_owner_matches,
    w.continuation->>'stall_strikes' AS stall_strikes,w.continuation->>'no_progress_turns' AS no_progress_turns,
    w.continuation->>'first_no_progress_at' AS first_no_progress_at,
    CASE WHEN w.continuation->>'last_error' LIKE 'lease expired:%' THEN 'lease_expired'
         WHEN w.continuation->>'last_error' LIKE 'turn stalled%' THEN 'stalled'
         WHEN w.continuation->>'last_error' IS NOT NULL THEN 'other' END AS last_error,
    CASE WHEN w.last_reason IN ('turn_stalled','turn_deadline','worker_interrupted','renewal_failed','child_cancelled',
        'ownership_moved','lease_lost','provider_budget_exhausted','fair_checkpoint','throttle','congestion',
        'checkpoint','busy','copy_handoff','parent_generation_changed','provider_turn_stalled') THEN w.last_reason
        WHEN w.last_reason IS NOT NULL THEN 'other' END AS last_reason
    FROM p LEFT JOIN jobs j ON j.id=p.job_id AND j.tenant_id=p.tenant_id
    LEFT JOIN provider_work w ON w.snapshot_id=p.id AND w.tenant_id=p.tenant_id
    ORDER BY p.pilot,w.id LIMIT 601"""

HEARTBEATS = """SELECT p.pilot,w.id AS work_key,w.lease_owner_id AS owner_key,
    h.worker_id IS NOT NULL AS heartbeat_found,h.started_at,h.last_seen_at,
    round(extract(epoch from statement_timestamp()-h.last_seen_at))::bigint AS heartbeat_age_s
    FROM p JOIN provider_work w ON w.snapshot_id=p.id AND w.tenant_id=p.tenant_id
    LEFT JOIN worker_heartbeats h ON h.worker_id=w.lease_owner_id ORDER BY p.pilot LIMIT 601"""

CAPACITY = """SELECT statement_timestamp() AS sampled_utc,c.enabled,c.epoch,c.tenant_capacity,c.total_capacity,
    count(w.id) AS active_global,count(w.id) FILTER(WHERE w.tenant_id=(SELECT tenant_id FROM p LIMIT 1)) AS active_tenant
    FROM provider_work_control c LEFT JOIN provider_work w ON w.state IN ('DRAINING','RESUMING')
        AND w.lease_expires_at>statement_timestamp()
    WHERE c.id='global' GROUP BY c.enabled,c.epoch,c.tenant_capacity,c.total_capacity"""

UNITS = """SELECT p.pilot,w.id AS work_key,CASE WHEN u.kind IN ('planning','chat','chat_list','export') THEN u.kind
    ELSE 'other' END AS kind,u.state,count(*) AS units,max(u.attempts) AS most_attempts,
    sum(u.waited_s) AS waited_s,max(u.reconciliations) AS reconciliations,
    min(u.next_eligible_at) AS earliest_eligible,min(u.deadline_at) AS earliest_deadline,
    count(*) FILTER(WHERE u.deadline_at<statement_timestamp()) AS expired,
    count(*) FILTER(WHERE u.receipt_id IS NOT NULL) AS receipts,
    count(*) FILTER(WHERE u.checkpoint::text NOT IN ('{}','null')) AS checkpoints
    FROM p JOIN provider_work w ON w.snapshot_id=p.id AND w.tenant_id=p.tenant_id
    JOIN provider_work_units u ON u.work_id=w.id
    GROUP BY p.pilot,w.id,3,u.state LIMIT 601"""

ATTEMPTS = """SELECT p.pilot,a.state,count(*) AS attempts,count(*) FILTER(WHERE a.expires_at<statement_timestamp()) AS expired,
    count(*) FILTER(WHERE a.reused_inventory) AS reused,max(a.generation) AS max_generation,
    min(a.created_at) AS first_started,max(a.created_at) AS last_started,max(a.expires_at) AS last_expiry
    FROM p JOIN chat_capture_attempts a ON a.snapshot_id=p.id AND a.tenant_id=p.tenant_id
    GROUP BY p.pilot,a.state"""

PUBLISHED = """SELECT p.pilot,i.coverage_status,count(*) AS published_chats,sum(i.live_new_items) AS live_new_items,
    sum(i.uploaded_bytes) AS uploaded_bytes,max(i.finished_at) AS last_published
    FROM p JOIN snapshot_chat_inventories i ON i.snapshot_id=p.id AND i.tenant_id=p.tenant_id
    GROUP BY p.pilot,i.coverage_status"""

# No JSON histories or message joins. Only inspect the most recent attempt for each chat.
# The same one-way key is used by the worker in its chat checkpoint and by the trace collector.
CHAT_STATE = """, latest AS (
    SELECT DISTINCT ON (a.chat_id) a.chat_id,a.state AS attempt_state,a.generation,a.created_at,a.expires_at,
      a.failure_reason
    FROM p JOIN chat_capture_attempts a ON a.snapshot_id=p.id AND a.tenant_id=p.tenant_id
    ORDER BY a.chat_id,a.generation DESC LIMIT 12001
), linked AS (
    SELECT i.chat_id,i.coverage_status,i.finished_at FROM p
    JOIN snapshot_chat_inventories i ON i.snapshot_id=p.id AND i.tenant_id=p.tenant_id LIMIT 12001
)
SELECT encode(sha256(convert_to(coalesce(a.chat_id,i.chat_id),'UTF8')),'hex') AS chat_hash,
    a.attempt_state,a.generation,a.created_at,a.expires_at,i.coverage_status,i.finished_at,
    CASE WHEN a.failure_reason='chat_export_fallback interrupted' THEN 'export_interrupted'
         WHEN a.failure_reason='chat_export_fallback rejected' THEN 'export_rejected'
         WHEN a.failure_reason ILIKE '%403%' OR a.failure_reason ILIKE '%forbidden%' THEN 'forbidden'
         WHEN a.failure_reason ILIKE '%404%' THEN 'not_found'
         WHEN a.failure_reason ILIKE '%moved%' OR a.failure_reason ILIKE '%changed%' THEN 'movement'
         WHEN a.failure_reason IS NOT NULL THEN 'other' END AS failure_kind
FROM latest a FULL JOIN linked i ON i.chat_id=a.chat_id LIMIT 12001"""

# Independent of worker retention. Only extract enumeration failures and export
# provenance from this snapshot. No bodies, general error strings or raw JSON.
ROUTES = """, attempts AS (
    SELECT a.chat_id,a.generation,a.state,a.evidence_history
    FROM p JOIN chat_capture_attempts a ON a.snapshot_id=p.id AND a.tenant_id=p.tenant_id
    WHERE a.state='FAILED' OR a.reused_inventory OR a.generation>1
       OR a.state IN ('PUBLISHED','COMPLETE','PARTIAL','READY')
)
SELECT encode(sha256(convert_to(a.chat_id,'UTF8')),'hex') AS chat_hash,
    a.generation,a.state AS attempt_state,
    CASE WHEN h.obj->>'source'='export_fallback' THEN 'export_fallback'
         ELSE 'message_enumeration' END AS route,
    CASE WHEN h.obj->>'source'='export_fallback' AND h.obj->>'export_rows' ~ '^[0-9]{1,12}$'
         THEN (h.obj->>'export_rows')::bigint END AS export_rows,
    CASE WHEN e.obj->>'status_code' ~ '^[1-5][0-9]{2}$' THEN (e.obj->>'status_code')::int END AS http,
    left(e.obj->>'provider_request_id',64) AS request_id,
    left(e.obj->>'provider_code',64) AS provider_code,
    left(e.obj->>'provider_inner_code',64) AS provider_inner_code
FROM attempts a
CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(a.evidence_history)='array'
    THEN a.evidence_history ELSE '[]'::json END) h(obj)
LEFT JOIN LATERAL json_array_elements(CASE WHEN json_typeof(h.obj->'capture_errors')='array'
    THEN h.obj->'capture_errors' ELSE '[]'::json END) e(obj)
    ON e.obj->>'phase'='message_enumeration'
WHERE h.obj->>'source'='export_fallback' OR e.obj IS NOT NULL LIMIT 12001"""

# Unit keys are already SHA-256 in the application. Retain only that exact format.
OPEN_UNITS = """SELECT p.pilot,w.id AS work_key,substring(u.unit_key FROM 6) AS chat_hash,
    u.state,u.attempts,u.waited_s,u.reconciliations,u.created_at,u.next_eligible_at,u.deadline_at,
    u.receipt_id IS NOT NULL AS receipt
    FROM p JOIN provider_work w ON w.snapshot_id=p.id AND w.tenant_id=p.tenant_id
    JOIN provider_work_units u ON u.work_id=w.id WHERE u.kind='chat' AND u.state<>'COMPLETED'
    AND u.unit_key ~ '^chat:[0-9a-f]{64}$' LIMIT 12001"""

QUERIES = {"work": WORK, "heartbeats": HEARTBEATS, "capacity": CAPACITY, "units": UNITS,
           "attempts": ATTEMPTS, "published": PUBLISHED, "open_units": OPEN_UNITS}
ALLOWED = db_read.ENUM_VALUES | set("ABCDEF") | set(("CREATED ENUMERATING CONTENT_PENDING VERIFYING PUBLISHED "
    "INCOMPLETE COMPLETE SUPERSEDED PARTIAL FAILED TERMINAL INITIAL FULL INITIAL_FULL MANUAL ACTIVE ERROR "
    "EXCLUDED SKIPPED UNAVAILABLE DEFERRED CLAIMED BLOCKED OBSERVING STAGED VALIDATING CAPTURING ").split())


def query(ids, sql, cap=600):
    if not ids:
        return {"status": "no_verified_snapshots", "rows": []}
    result = incident.select(scope(ids) + sql, private=True)
    terms = ALLOWED | set(re.findall(r"'([a-zA-Z][a-zA-Z0-9_]{0,52})'", sql))
    columns = set(re.findall(r"\b[a-z][a-z0-9_]*\b", sql))
    clean = []
    for row in result["rows"][:cap]:
        keys = {}
        for key in ("work_key", "owner_key"):
            value = row.pop(key, None)
            if incident.UUID.fullmatch(value or ""):
                keys[key] = incident.anonymous(value)
        request_id = row.pop("request_id", None)
        if incident.UUID.fullmatch(request_id or ""):
            keys["request_id"] = incident.request_id(request_id, incident.MASK)
        for code in ("provider_code","provider_inner_code"):
            if code in row:
                keys[code] = chat_trace.label(row.pop(code))
        digest = row.pop("chat_hash", None)
        if digest is not None and re.fullmatch(r"[a-f0-9]{64}", digest):
            keys["chat_hash"] = digest
        for key in ("stall_strikes", "no_progress_turns"):
            if key in row and re.fullmatch(r"[0-9]{1,10}", row[key] or ""):
                row[key] = int(row[key])
        safe = db_read.safe_row(row, columns, terms)
        if "[withheld]" in safe.values():
            result["status"] = "unexpected_value_withheld"
        clean.append(dict(safe, **keys))
    if len(result["rows"]) > cap:
        result["status"] = "row_limit"
    return {"status": result["status"], "rows": clean}


def sample(ids):
    result = {}
    for name, sql in QUERIES.items():
        cap = 12000 if name == "open_units" else 600
        block = query(ids, sql, cap)
        if len(ids) > 1 and block["status"] in ("statement_timeout", "lock_timeout", "client_timeout"):
            # One slow snapshot must not hide its peers.
            block = {"rows": [], "status": "ok", "per_pilot": {}}
            for sid, tag in ids.items():
                sub = query({sid: tag}, sql, cap)
                block["rows"].extend(sub["rows"])
                block["per_pilot"][tag[0]] = sub["status"]
                if sub["status"] != "ok":
                    block["status"] = "partial"
        result[name] = block
    return result

# A dump covers all concurrent tasks on one worker, not just the one triggering the watchdog.
# Keep only code coordinates, task state and aggregate counts. Never keep a stack's source text.
DUMP = re.compile(r"asyncio task dump: (\d{1,7}) tasks\s*$")
FRAME = re.compile(r'File "(?:[^"\n]*/)?([a-zA-Z_][a-zA-Z_0-9]{0,64}\.py)", line (\d{1,7}), in ([A-Za-z_][A-Za-z0-9_]{0,80}|<[^<> ]{1,16}>)\s*$')
CORO = re.compile(r"--- .*?<(?:coroutine|async_generator) object ([a-zA-Z_][a-zA-Z_0-9.<>]{0,150}) at 0x[0-9a-fA-F]+>")
EVENT = re.compile(r"\b(resource_progress|resource_stalled|resource_done|provider_turn_(?:started|ended|deferred|stalled|error|zombie)|provider_lease_renewal_failed|provider_held_wait)\s")
SNAP = re.compile(r"(?<!\S)snapshot(?:_id)?=([a-fA-F0-9-]{8,36})(?=\s|$)")
COUNTERS = set(ws.FIELDS) | {"zombies", "budget_charge_s", "wait_s", "ms", "dropped"}
SAFE_CODES = set("turn_stalled turn_deadline renewal_failed worker_interrupted lease_lost child_cancelled "
                 "ownership_moved throttle checkpoint fair_checkpoint busy congestion rate concurrency cooldown "
                 "shared_chat_wait provider_throttle provider_batch_throttle provider_wait provider_concurrency_drain_expired "
                 "None TimeoutError RuntimeError DBAPIError OperationalError ChatGraphError ProviderWorkConflict "
                 "FAILED COMPLETED PARTIAL CANCELLED".split())
APIS = {"chats/messages", "users/chats/getAllMessages", "users/chats/getAllMessages/delta",
        "users/chats", "shares/driveItem", "chats/messages/hostedContents", "chats/messages/attachments"}


class Stream:
    """Only link a dump to the ensuing watchdog marker in this source."""
    def __init__(self, collector, source):
        self.collector = collector
        self.source = source
        self.dump = None
        self.coro = None
        self.state = None

    def feed(self, raw, when):
        if not when or when < START:
            return
        when = when.replace("Z", "+00:00")
        if 'asyncio task dump:' in raw:
            match = DUMP.search(raw)
            self.dump = None
            if match:
                self.dump = dict(utc=when, declared=int(match[1]), seen=0, frames=Counter(), tasks=Counter())
            return
        if self.dump is not None:
            d = self.dump
            if '--- ' in raw:
                self.coro = None
                self.state = 'unknown'
                d["seen"] += 1
                match = CORO.search(raw[:1024])
                if match:
                    self.coro = match[1]
                    if len(d["tasks"]) < 256 or self.coro in d["tasks"]:
                        d["tasks"][self.coro] += 1
                    else:
                        d["truncated"] = True
                return
            if 'Stack for <Task' in raw:
                self.state = ('cancelling' if 'Task cancelling' in raw else
                              'gather' if '_GatheringFuture' in raw else
                              'wait' if 'wait_for=' in raw else 'other')
                return
            if 'File "' in raw:
                loc = FRAME.search(raw[:1024])
                if loc:
                    key = (self.coro, self.state, loc[1], int(loc[2]), loc[3])
                    if len(d["frames"]) < 512 or key in d["frames"]:
                        d["frames"][key] += 1
                    else:
                        d["truncated"] = True
                return
        event = EVENT.search(raw)
        if not event:
            return
        kind, line = event[1], raw[event.end():]
        dump = None
        sids = SNAP.findall(line)
        if len(sids) != 1:
            return
        if kind == "provider_turn_stalled":
            dump, self.dump = self.dump, None
        sid = sids[0].lower()
        tag = REPORT.get(sid[:8])
        if not tag or (len(sid) != 8 and not incident.UUID.fullmatch(sid)):
            return
        kinds = RESOURCE_TYPE.findall(line)
        if kinds and kinds != ["USER_CHATS"]:
            self.collector.reject_type(sid[:8])
            return
        if len(sid) == 8 and not kinds:
            return
        self.collector.note(sid, bool(kinds))
        pilot = tag[0]
        row = {"event": kind, "source": self.source, "utc": when, "pilot": pilot,
               "_snapshot": incident.anonymous(sid) if len(sid) > 8 else None}
        for name, val in re.findall(r"(?<!\S)([a-z_]+)=([^\s]+)", line):
            if name == "work_id" and incident.UUID.fullmatch(val):
                row["work_key"] = incident.anonymous(val)
            elif name in COUNTERS and re.fullmatch(r"\d{1,18}(?:\.\d{1,8})?", val):
                row[name] = float(val) if "." in val else int(val)
            elif name in {"stage", "reason", "status", "error_type", "scope"}:
                row[name] = val if val in SAFE_CODES or re.fullmatch(r"[1-5]\d\d", val) else "other"
            elif name == "api":
                row[name] = val if val in APIS else "other"
            elif name == "next_eligible_at" and db_read.DATE.fullmatch(val):
                row[name] = val
        if " step=" in (" " + line):
            row["step"] = next((s for s in ws.STEPS if " step=" + s + " " in " " + line + " "), "other")
        if dump:
            seconds = (datetime.fromisoformat(when) - datetime.fromisoformat(dump["utc"])).total_seconds()
            if 0 <= seconds <= 30:
                dump["frames"] = [dict(coroutine=k[0], wait=k[1], file=k[2], line=k[3], function=k[4], count=v)
                                  for k, v in dump["frames"].most_common()]
                dump["pilot"] = pilot
                dump["source"] = self.source
                dump["watchdog_utc"] = when
                dump["work_key"] = row.get("work_key")
                dump["incomplete"] = bool(dump.get("truncated") or not dump["frames"] or dump["declared"] != dump["seen"])
            else:
                dump = None
        self.collector.add(row, dump)


class Stalls:
    def __init__(self, ids, checks):
        self.ids = ids
        self.checks = checks
        self.candidates = {}
        self.chat_evidence = set()
        self.conflicts = set()
        self.flags = Counter()
        self.lock = threading.Lock()
        self.events = []
        self.dumps = []
        self.seen = {}
        self.size = 0
        self.observations = []
        self.chat_state = {}
        self.routes = {}

    def reject_type(self, prefix):
        with self.lock:
            self.conflicts.add(prefix)

    def note(self, sid, chat_evidence):
        # Keep at most one candidate UUID per report prefix. Finalize after all sources
        # have reported, so a conflict in a later stream also suppresses earlier rows.
        prefix = sid[:8]
        if prefix not in REPORT:
            return
        with self.lock:
            if len(sid) > 8 and self.candidates.setdefault(prefix, sid) != sid:
                self.conflicts.add(prefix)
            if chat_evidence:
                self.chat_evidence.add(prefix)

    def log_matches(self):
        # Do not add log candidates to self.ids or any SQL input.
        return {prefix: self.candidates.get(prefix) for prefix,tag in REPORT.items()
                if self.checks.get(tag, self.checks.get("schema")) in TRANSIENT
                and prefix in self.chat_evidence and prefix not in self.conflicts
                and tag not in self.ids.values()}

    def filtered_events(self, matches):
        # Keep task links local to the exact accepted turn after filtering.
        accepted = {sid[:8]:sid for sid in self.ids}
        accepted.update(matches)
        by_pilot = {REPORT[prefix][0]:(prefix,incident.anonymous(sid) if sid else None)
                    for prefix,sid in accepted.items()}
        events, dumps = [], []
        for raw in self.events:
            pilot = raw["pilot"]
            if pilot not in by_pilot:
                continue
            prefix, expected = by_pilot[pilot]
            event = raw.copy()
            actual = event.pop("_snapshot")
            if actual is not None and actual != expected:
                continue
            if actual is None and prefix in self.conflicts:
                continue
            if prefix in matches:
                event["match"] = "logs_only"
            if "dump_index" in event:
                dump = self.dumps[event["dump_index"]].copy()
                event["dump_index"] = len(dumps)
                if prefix in matches:
                    dump["match"] = "logs_only"
                dumps.append(dump)
            events.append(event)
        return events, dumps

    def add(self, row, dump):
        size = len(json.dumps(row)) + (len(json.dumps(dump)) if dump else 0)
        key = chat_trace.digest(json.dumps({k:v for k,v in row.items() if k != "source"}, sort_keys=True))
        with self.lock:
            previous = self.seen.get(key)
            if previous and previous["source"] != row["source"]:
                self.flags["possible_overlapping_history"] += 1
                if dump and "dump_index" not in previous and self.size + size <= 16 * 1024 * 1024:
                    previous["dump_index"] = len(self.dumps)
                    self.dumps.append(dump)
                    self.size += size
                return
            if self.size + size > 16 * 1024 * 1024 or len(self.events) >= 40000:
                self.flags["event_limit"] += 1
                return
            self.seen[key] = row
            self.size += size
            if dump:
                row["dump_index"] = len(self.dumps)
                self.dumps.append(dump)
            self.events.append(row)

    def finish(self, teams):
        pilots, details = {}, []
        matches = self.log_matches()
        timeline, accepted_dumps = self.filtered_events(matches)
        for prefix, tag in REPORT.items():
            p = tag[0]
            sid = next((k for k,v in self.ids.items() if v == tag), None)
            verified = sid is not None
            if not verified:
                sid = matches.get(prefix)
            events = [e for e in timeline if e["pilot"] == p]
            counts = Counter(e["event"] for e in events)
            traces = [r for r in teams["requests"] if sid and r["snapshot"] == incident.anonymous(sid)
                      and r.get("route") == "chats/messages" and r.get("status") == 403]
            denied = Counter(r.get("chat_hash") for r in traces if r.get("chat_hash"))
            stats = self.chat_state.get(p, {"status":"not_available", "rows":[]})
            routes = self.routes.get(p, {"status":"not_available", "rows":[]})
            direct_db = {r["chat_hash"] for r in routes["rows"] if r.get("http")==403}
            exported = {r["chat_hash"] for r in routes["rows"] if r.get("route")=="export_fallback"}
            affected = set(denied) | direct_db
            published = {r["chat_hash"] for r in stats["rows"] if r.get("coverage_status")}
            linked = 0
            for row in stats["rows"]:
                h = row.get("chat_hash")
                if h in affected or h in exported or (row.get("attempt_state") and not row.get("coverage_status")):
                    linked += int(h in denied and row.get("attempt_state") is not None)
                    details.append(dict(row, pilot=p, forbidden_responses=denied[h]))
            watchdogs = counts["provider_turn_stalled"]
            dumps = [d for d in accepted_dumps if d["pilot"] == p]
            issues = []
            if not verified:
                issues.append("snapshot_not_verified")
                if prefix in matches and sid is None:
                    issues.append("short_id_progress_only")
            if prefix in self.conflicts:
                issues.append("conflicting_worker_snapshot")
            if not events:
                issues.append("turn_logs_absent")
            if not watchdogs:
                issues.append("watchdog_not_observed")
            if watchdogs > len(dumps) or any(d.get("incomplete") for d in dumps):
                issues.append("task_dump_missing_or_incomplete")
            if not traces:
                issues.append("direct_403_not_observed")
            reported_403, reported_stalls = REPORTED[p]
            if len(traces) < reported_403:
                issues.append("fewer_direct_403s_than_reported")
            if counts["resource_stalled"] < reported_stalls:
                issues.append("fewer_stall_warnings_than_reported")
            if routes["status"] != "ok":
                issues.append("database_route_evidence_" + routes["status"])
            if stats["status"] != "ok":
                issues.append("chat_state_" + stats["status"])
            samples = [s.get("work", {}) for s in self.observations]
            if len(samples) < 2 or any(not any(row.get("pilot")==p for row in s.get("rows",[])) for s in samples):
                issues.append("live_work_samples_incomplete")
            match = "ok" if verified else "logs_only" if prefix in matches else "unverified"
            pilots[p] = dict(snapshot_prefix=prefix, match=match,
                  db_lookup=self.checks.get(tag, self.checks.get("schema","unavailable")),
                  snapshot=incident.anonymous(sid) if sid else None, flags=issues,
                  first_event=min((r["utc"] for r in events), default=None),
                  last_event=max((r["utc"] for r in events), default=None), events=counts,
                  resource_stalled=counts["resource_stalled"], watchdogs=watchdogs,
                  linked_dumps=len(dumps), deferred=counts["provider_turn_deferred"],
                  forbidden_responses=len(traces), forbidden_chats=len(denied),
                  reported_403=reported_403, reported_stalls=reported_stalls,
                  first_direct_403=min((r["utc"] for r in traces), default=None),
                  last_direct_403=max((r["utc"] for r in traces), default=None),
                  db_403_chats=len(direct_db), denied_with_export_evidence=len(affected & exported),
                  denied_with_publication=len(affected & published),
                  forbidden_chats_with_attempts=linked, chat_lookup=stats["status"],
                  forbidden_request_ids=sum(bool(r.get("request_id")) for r in traces))
        return dict(pilots=pilots, flags=dict(self.flags), observations=self.observations,
                    timeline=sorted(timeline,key=lambda e:(e["pilot"],e["utc"])),
                    dumps=accepted_dumps, chat_details=details, database_routes=self.routes)
