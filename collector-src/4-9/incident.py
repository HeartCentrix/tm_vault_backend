"""Incident-specific reads. Raw keys are used locally and never copied to the ZIP."""

import collections
import hashlib
import hmac
import json
import os
import re
import time
from urllib.parse import urlsplit

import db_read
from worker_summary import ALIASES, EXTRA

SAFE_TAGS = set(ALIASES.values()) | EXTRA
UUID = re.compile(r"[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}")
_SALT = os.urandom(32)


def anonymous(key):
    return hmac.new(_SALT, str(key).encode(), hashlib.sha256).hexdigest()[:16]


def transaction(sql, seconds):
    return f"""BEGIN READ ONLY;
SET LOCAL lock_timeout='100ms';
SET LOCAL statement_timeout='5s';
SET LOCAL idle_in_transaction_session_timeout='3s';
SET LOCAL TIME ZONE 'UTC';
SET LOCAL max_parallel_workers_per_gather=0;
{sql};
ROLLBACK;
"""


def select(sql, seconds=7, private=False, *, activity=False):
    """Only reviewed queries. Private reads must pass a dedicated projector."""
    if not sql.strip().startswith(("WITH ", "SELECT ")) or ";" in sql:
        raise ValueError("unexpected section")
    cmd = transaction("SELECT row_to_json(incident_row) FROM (" + sql + ") incident_row", seconds)
    data, status = db_read.pg(cmd, seconds + 8, activity=activity)
    if status not in ("ok", "partial_archive_recheck"):
        return {"status": status, "rows": []}
    columns = set(re.findall(r"\b[a-z][a-z0-9_]*\b", sql.lower()))
    terms = (
        db_read.ENUM_VALUES
        | set("ABCDEF")
        | SAFE_TAGS
        | {"COMPLETE", "PUBLISHED", "SUPERSEDED", "INCOMPLETE", "DEFERRED", "CLAIMED", "BLOCKED"}
        | set(re.findall(r"'([a-zA-Z0-9][a-zA-Z0-9._ /-]{0,60})'", sql))
    )
    terms = {t for t in terms if not re.fullmatch("[0-9a-f]{8}", t)}
    rows = []
    try:
        for line in data.splitlines():
            row = json.loads(line)
            if not private:
                row = db_read.safe_row(row, columns, terms)
                if "[withheld]" in row.values():
                    status = "unexpected_value_withheld"
            rows.append(row)
    except (ValueError, TypeError, KeyError, AttributeError):
        return {"status": "unexpected_response", "rows": []}
    return {"status": status, "rows": rows}


TENANT = None


def scope(aliases):
    """Only exact, previously resolved UUIDs. Revalidate kind, tenant and time in every query."""
    if not aliases or not UUID.fullmatch(TENANT or ""):
        raise ValueError("no trusted anchors")
    vals = []
    for sid, tag in aliases.items():
        if not UUID.fullmatch(sid) or tag not in SAFE_TAGS:
            raise ValueError("invalid tag")
        kind = {
            "archive": "USER_ARCHIVE",
            "chats": "USER_CHATS",
            "mail": "USER_MAIL",
            "calendar": "USER_CALENDAR",
        }[tag.split("-")[-1]]
        vals.append(f"('{tag}','{sid}'::uuid,'{kind}')")
    return (
        """WITH wanted(tag,id,kind) AS (VALUES """
        + ",".join(vals)
        + r"""),
    hit AS (
      SELECT q.tag,q.kind,s.id,s.job_id,s.resource_id,r.tenant_id,s.started_at,s.completed_at,s.status,
        s.item_count,s.bytes_total,s.overlay_base_id,s.type,s.requeue_count,s.lease_expires_at,
        replace(s.extra_data::text,'\u0000','\ufffd')::json AS info
      FROM wanted q JOIN snapshots s ON s.id=q.id
      JOIN resources r ON r.id=s.resource_id AND r.type::text=q.kind
      WHERE r.tenant_id='"""
        + TENANT
        + """'::uuid AND s.started_at>=TIMESTAMP '2026-12-13'
        AND s.started_at<TIMESTAMP '2026-12-15 14:28'
    ), pilot AS MATERIALIZED (
      SELECT hit.*,CASE WHEN info->'archive_capture'->>'generation' ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
        THEN (info->'archive_capture'->>'generation')::uuid END AS gen
      FROM hit
    ) """
    )


# Compare every retained attempt, including failed and unfinished chats without an inventory.
# Resolve the exact chat, parent and child in that run. Do not join to a later version.
ATTEMPTS = """
, failures AS MATERIALIZED (
  SELECT p.tag,p.tenant_id,a.chat_id,a.id AS attempt,a.generation,a.created_at,c.inventory_id,
    a.staged_inventory_id,c.coverage_status,h.ord,e.n,e.obj,
    e.obj->>'parent_graph_id' AS parent,e.obj->>'graph_id' AS child
  FROM pilot p JOIN chat_capture_attempts a ON a.snapshot_id=p.id AND a.tenant_id=p.tenant_id
  LEFT JOIN snapshot_chat_inventories c ON c.capture_attempt_id=a.id AND c.snapshot_id=p.id
    AND c.tenant_id=p.tenant_id AND c.chat_id=a.chat_id
  CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(a.evidence_history)='array'
    THEN a.evidence_history ELSE '[]'::json END) WITH ORDINALITY h(obj,ord)
  CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(h.obj->'capture_errors')='array'
    THEN h.obj->'capture_errors' ELSE '[]'::json END) WITH ORDINALITY e(obj,n)
  WHERE p.kind='USER_CHATS' AND p.tag='TAG' AND e.obj->>'phase' IN ('CHAT_ATTACHMENT','CHAT_HOSTED_CONTENT')
  ORDER BY a.id,h.ord,e.n LIMIT 50001
), refs AS MATERIALIZED (
 SELECT DISTINCT tenant_id,chat_id,coalesce(inventory_id,staged_inventory_id) AS inv,parent,child,obj->>'phase' AS phase
 FROM failures WHERE child IS NOT NULL AND parent IS NOT NULL
), located AS MATERIALIZED (
 SELECT r.*,v.stored,v.marker,v.link
 FROM refs r LEFT JOIN LATERAL (
    SELECT v.object_id IS NOT NULL AS stored,
      coalesce(v.payload->>'chat_catalogue_source_unavailable'='true',false) AS marker,
      CASE WHEN r.phase='CHAT_ATTACHMENT' THEN translate(v.payload->>'contentUrl',chr(9)||chr(10)||chr(13),'') END AS link
    FROM chat_item_versions v JOIN chat_inventory_items ii
      ON ii.inventory_id=r.inv AND ii.version_id=v.id AND ii.logical_key=v.logical_key
    WHERE v.tenant_id=r.tenant_id AND v.chat_id=r.chat_id AND v.item_type=r.phase
      AND md5(v.graph_id)=md5(r.child) AND v.graph_id=r.child AND v.parent_graph_id=r.parent
    LIMIT 1
 ) v ON true
)
SELECT f.tag,md5(json_build_array(f.chat_id,f.parent,f.child,f.obj->>'phase')::text) AS ref,
 md5(f.chat_id) AS chat_token,f.generation,f.created_at,f.coverage_status,
 f.inventory_id IS NOT NULL AS linked,f.obj->>'phase' AS phase,f.obj->>'observation' AS observation,
 f.obj->>'status_code' AS http,f.obj->>'provider_code' AS code,f.obj->>'provider_inner_code' AS inner_code,
 f.obj->>'provider_request_id' AS request_id,f.obj->>'error_type' AS error_class,
 f.child IS NOT NULL AND f.parent IS NOT NULL AS scoped,l.stored,l.marker,
 l.link IS NOT NULL AND l.link<>'' AS has_url,
 left(substring(l.link FROM '^[^:/?#]*://[^/?#]*'),1025) AS authority,
 position('#' IN l.link)>0 AND position('#' IN l.link)<length(l.link) AS fragment
 FROM failures f LEFT JOIN located l ON l.tenant_id=f.tenant_id AND l.chat_id=f.chat_id
   AND l.inv=coalesce(f.inventory_id,f.staged_inventory_id) AND l.child=f.child AND l.parent=f.parent
   AND l.phase=f.obj->>'phase' ORDER BY f.attempt,f.ord,f.n
"""

# Same host rules as shared/chat_capture_graph.py at 5ae626e. Never resolve or open a link.
DIRECT = {"1drv.ms", "1drv.com", "onedrive.com", "onedrive.live.com", "storage.live.com"}
SUFFIX = (
    ".sharepoint.com",
    ".sharepoint.us",
    ".1drv.com",
    ".onedrive.com",
    ".onedrive.live.com",
    ".storage.live.com",
    ".livefilestore.com",
    ".sharepointonline.com",
)
KNOWN_DOMAINS = SUFFIX + (
    ".sharepoint.de",
    ".sharepoint.cn",
    ".safelinks.protection.outlook.com",
    ".teams.microsoft.com",
    ".microsoft.com",
    ".office.com",
    ".microsoftonline.com",
    ".microsoft365.com",
    ".sharepoint-mil.us",
    ".sharepoint-df.com",
    ".office365.com",
    ".office.net",
    ".1drv.ms",
    ".onedrive.us",
    ".teams.microsoft.com",
    ".microsoftusercontent.com",
    ".azureedge.net",
    ".blob.core.windows.net",
    ".live.com",
    ".cloud.microsoft",
    ".microsoft.us",
    ".google.com",
    ".dropbox.com",
    ".box.com",
    ".teams.live.com",
)


def rule(authority, fragment, has_url):
    if not has_url:
        return "no retained URL", "unknown", None
    if authority is None:
        return "missing scheme or authority", "unknown", None
    if not isinstance(authority, str) or len(authority) > 1024:
        return "truncated authority", "unknown", None
    try:
        u = urlsplit(authority)
        host = (u.hostname or "").lower()
        family = (
            host
            if host in DIRECT
            else next(("*" + s for s in KNOWN_DOMAINS if host.endswith(s)), "other host")
        )
        failures = []
        if u.scheme != "https":
            failures.append("non-HTTPS")
        if u.port not in (443, None):
            failures.append("nonstandard port")
        if u.username or u.password:
            failures.append("user info")
        if fragment:
            failures.append("fragment")
        if not host:
            failures.append("empty host")
        elif host not in DIRECT and not host.endswith(SUFFIX):
            failures.append("host outside release allowlist")
        return (
            ", ".join(failures) or "passes recorded source gate",
            family,
            anonymous(host) if host else None,
        )
    except (TypeError, ValueError):
        return "invalid authority or port", "unknown", None


CODE = set(
    "invalidRequest itemNotFound accessDenied notAllowed notFound resourceLocked generalException TooManyRequests tooManyRequests throttledRequest serviceNotAvailable unauthenticated InvalidAuthenticationToken externalTenantFile untrustedTarget malwareDetected ErrorItemNotFound ErrorAccessDenied ErrorFolderNotFound BadRequest forbidden resourceModified fileNotFound invalidRange notSupported".split()
)
ERROR = set(
    "ChatGraphError ChatStorageCaptureError ChatContentInterrupted ChatContentLengthChanged TimeoutError ReadTimeout ConnectTimeout OSError RuntimeError ValueError ClientError ReadError HTTPStatusError RemoteProtocolError ConnectionError".split()
)


def request_id(value, mask):
    if not isinstance(value, str) or not UUID.fullmatch(value):
        return None
    return anonymous(value.lower()) if mask else value.lower()


def category(v, known):
    return v if v in known else ("unknown" if not v else "other")


def chat_trace(rows, mask):
    out = collections.Counter()
    refs, hosts, requests = set(), collections.Counter(), {}
    observations = collections.defaultdict(set)
    request_overflow = 0
    rejected_hosts = collections.Counter()
    by_ref = {}
    rejected_rules = collections.Counter()
    for r in rows[:50000]:
        phase = category(r["phase"], {"CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"})
        code = category(r["code"], CODE)
        status = r["http"] if re.fullmatch("[1-5][0-9]{2}", r["http"] or "") else "none"
        state = (
            "inventory absent"
            if r["stored"] is None
            else "object present"
            if r["stored"]
            else "unavailable marker"
            if r["marker"]
            else "metadata only"
        )
        lookup = "published association" if r["linked"] else "staged or absent"
        gate, domain, key = rule(r["authority"], r["fragment"], r["has_url"])
        if phase != "CHAT_ATTACHMENT":
            gate, domain, key = "hosted content", "not applicable", None
        if key and code == "untrustedTarget" and INCLUDE_HOSTS:
            host = urlsplit(r["authority"]).hostname or ""
            if (
                not any(c in r["authority"] for c in ("@", chr(92), "%"))
                and len(host) <= 253
                and re.fullmatch(r"(?:[a-z0-9][a-z0-9-]{0,62}\.)+[a-z]{2,63}", host)
            ):
                rejected_hosts[host] += 1
                rejected_rules[(host, gate, state)] += 1
        if key:
            hosts[(key, domain, gate)] += 1
        obs = category(r["observation"], {"0", "1"})
        error = category(r["error_class"], ERROR)
        group = (
            phase,
            status,
            code,
            category(r["inner_code"], CODE),
            error,
            obs,
            lookup,
            state,
            domain,
            gate,
        )
        out[group] += 1
        if r["scoped"]:
            refs.add(r["ref"])
            if code == "untrustedTarget":
                by_ref[r["ref"]] = (key, gate, state)
            observations[r["ref"]].add((obs, status, code, state))
        req = (
            request_id(r["request_id"], mask) if status != "none" and error == "ChatGraphError" else None
        )
        if req:
            if len(requests) < 5000:
                requests[req] = {
                    "phase": phase,
                    "http": status,
                    "code": code,
                    "observation": obs,
                    "item_alias": anonymous(r["ref"]) if r["scoped"] else None,
                    "attempt_start_utc": r["created_at"]
                    if db_read.DATE.fullmatch(r["created_at"] or "")
                    else None,
                }
            elif req not in requests:
                request_overflow += 1
    keys = "phase http provider inner_code error_class observation inventory retained_result family source_validation".split()
    return {
        "status": "limit_reached" if len(rows) > 50000 or request_overflow else "ok",
        "observations": sum(out.values()),
        "distinct_scoped_items": len(refs),
        "matching_host_groups": len(hosts),
        "different_results_across_observations": sum(
            len({it[1:] for it in values}) > 1 for values in observations.values()
        ),
        "classified": [dict(zip(keys, g), observations=n) for g, n in out.most_common()],
        "rejected_hostnames": dict(rejected_hosts.most_common(500)),
        "distinct_rejected_references": len(by_ref),
        "rejected_host_checks": [
            {"dns": host, "check": gate, "result": state, "observations": n}
            for (host, gate, state), n in rejected_rules.most_common(500)
        ],
        "hosts": [
            dict(host_alias=h, domain_family=d, validation=gate, observations=n)
            for (h, d, gate), n in hosts.most_common(500)
        ],
        "host_examples_capped": len(hosts) > 500,
        "provider_requests": requests,
        "omitted_request_observations": request_overflow,
    }, refs


def teams(aliases):
    result = {}
    prior = {}
    rejected = {}
    deadline = time.monotonic() + 240
    for tag in (
        "C3-chats",
        "C4-chats",
        "C2-chats",
        "A-chats",
        "D-chats",
        "C1-chats",
        "B-chats",
        "E-chats",
        "F-chats",
    ):
        if tag not in aliases.values():
            continue
        if time.monotonic() > deadline:
            result[tag] = {"status": "budget_exhausted"}
            continue
        # A slow capture cannot prevent reading the other seven.
        sql = scope({sid: t for sid, t in aliases.items() if t == tag}) + ATTEMPTS.replace(
            "'TAG'", "'" + tag + "'"
        )
        raw = select(sql, 18, True)
        fallback = None
        if raw["status"] in ("statement_timeout", "client_timeout"):
            fallback = raw["status"]
            raw = select(sql.replace("LIMIT 50001", "LIMIT 201"), 8, True)
        if raw["status"] != "ok":
            result[tag] = {"status": raw["status"]}
            continue
        result[tag], prior[tag] = chat_trace(raw["rows"], MASK)
        rejected[tag] = {
            r["ref"] for r in raw["rows"][:50000] if r["scoped"] and r["code"] == "untrustedTarget"
        }
        if fallback:
            result[tag]["fallback_after"] = fallback
            if len(raw["rows"]) > 200:
                result[tag]["status"] = "sample_only_201"
    for before, after in zip(("C1-chats", "C2-chats", "C3-chats"), ("C2-chats", "C3-chats", "C4-chats")):
        if before in prior and after in prior:
            result[after]["rejected_refs_also_rejected_before"] = len(rejected[before] & rejected[after])
            result[after]["rejected_refs_absent_from_prior_errors"] = len(rejected[after] - prior[before])
            result[after]["comparisons_are_samples"] = any(
                result[t]["status"] != "ok" for t in (before, after)
            )
            result[after]["error_refs_also_seen_in_previous"] = len(prior[before] & prior[after])
            result[after]["error_refs_not_in_previous_samples"] = len(prior[after] - prior[before])
    return result


MASK = False
INCLUDE_HOSTS = True

# Separate transactions. Failure or a stale schema in one optional source cannot hide the other evidence.
CHECKS = {
    "publication": """SELECT p.tag,s.status,s.item_count,s.bytes_total,
    p.info->'archive_terminal_receipt' IS NOT NULL AS publication_marker,
    p.info->>'copy_required_failed'='true' AS required_copy_failed,
    p.info->>'failure_reason' ILIKE '%without progress%' AS failure_no_progress,
    p.info->>'failure_reason' ILIKE '%statement%' AS failure_statement,
    CASE WHEN p.info->'archive_capture'->>'baseline_count' ~ '^[0-9]{1,15}$' THEN (p.info->'archive_capture'->>'baseline_count')::bigint END AS baseline,
    CASE WHEN s.delta_tokens_json->>'items_enumerated' ~ '^[0-9]{1,15}$' THEN (s.delta_tokens_json->>'items_enumerated')::bigint END AS enumerated,
    CASE WHEN s.delta_tokens_json->>'files_succeeded' ~ '^[0-9]{1,15}$' THEN (s.delta_tokens_json->>'files_succeeded')::bigint END AS succeeded,
    CASE WHEN s.delta_tokens_json->>'files_failed' ~ '^[0-9]{1,15}$' THEN (s.delta_tokens_json->>'files_failed')::bigint END AS failed,
    CASE WHEN s.delta_tokens_json->>'scopes_pending' ~ '^[0-9]{1,15}$' THEN (s.delta_tokens_json->>'scopes_pending')::bigint END AS pending
    FROM pilot p JOIN snapshots s ON s.id=p.id WHERE p.kind='USER_ARCHIVE' ORDER BY 1""",
    "archive_gap_causes": """SELECT p.tag,
 CASE WHEN f.phase IN ('items','children','root') THEN f.phase ELSE 'other' END AS phase,
 CASE WHEN f.evidence->'error'->>'status' ~ '^[1-5][0-9]{2}$' THEN f.evidence->'error'->>'status' END AS http,
 CASE WHEN f.evidence->'error'->>'type' IN ('ArchivePageError','ProviderReadError','HTTPStatusError','ReadTimeout','ConnectError','GraphRetryExhaustedError')
 THEN f.evidence->'error'->>'type' ELSE 'unrecorded or other' END AS failure,
 f.evidence->'count_reconciliation'->>'basis'='reread_meets_declared' AS reread_met_count,
 f.evidence->'count_reconciliation'->>'metadata_unavailable'='true' AS metadata_unavailable,
 f.display_path ILIKE '%calendar%' AS calendar_hint,(f.display_path ILIKE '%import%' OR f.display_path ILIKE '%Term - % - Archive%') AS import_hint,
 count(*) AS scopes,sum(f.declared_count) AS declared,sum(f.observed_count) AS observed,
 count(*) FILTER (WHERE f.terminal_page) AS terminal_page_count,
 count(*) FILTER (WHERE f.restart_count>0) AS restarted,
 count(*) FILTER (WHERE f.evidence->'error'->>'request_id' IS NOT NULL) AS request_ids_present
 FROM pilot p JOIN archive_folder_work f ON f.snapshot_id=p.id AND f.capture_generation=p.gen
 WHERE p.kind='USER_ARCHIVE' AND f.phase IN ('root','children','items') AND f.state<>'excluded'
 AND (f.gap_kind IS NOT NULL OR f.error_count>0 OR f.evidence->'count_reconciliation' IS NOT NULL)
 GROUP BY 1,2,3,4,5,6,7,8 ORDER BY 1,2,3,4,5,6,7,8""",
    "jobs": """SELECT p.tag,p.status AS snapshot_status,p.completed_at,j.status AS job_status,
   j.completed_at AS job_end_utc,j.progress_pct,j.error_message IS NOT NULL AS has_job_error,
   j.error_message ILIKE '%timeout%' AS timeout_hint, j.error_message ILIKE '%statement%' AS statement_hint,
   j.error_message ILIKE '%without progress%' AS stall_hint,
   w.state AS work_state,w.generation,w.created_at AS work_start_utc,w.completed_at AS work_end_utc,
   w.parent_settle_pending, w.continuation->>'last_error' ILIKE '%TimeoutError%' AS turn_timeout_hint,
   w.continuation->>'last_error' ILIKE '%EnumerationFailed%' AS enumeration_error,
   w.continuation->>'last_error' ILIKE '%without progress%' AS no_progress,
   w.continuation->>'last_error' ILIKE '%statement limit%' AS statement_limit,
   extract(epoch FROM w.completed_at-p.completed_at)::int AS work_minus_snapshot_end_s,
   extract(epoch FROM j.completed_at-p.completed_at)::int AS job_minus_snapshot_end_s,
   CASE WHEN w.state='WAITING' THEN extract(epoch FROM now()-w.queue_entered_at)::int END AS waiting_s,
   w.next_eligible_at AS due_utc,w.lease_expires_at AS expires_utc
   FROM pilot p LEFT JOIN jobs j ON j.id=p.job_id AND j.tenant_id=p.tenant_id
   LEFT JOIN provider_work w ON w.snapshot_id=p.id AND w.tenant_id=p.tenant_id
   ORDER BY p.tag,w.generation LIMIT 501""",
    "job_log": """SELECT p.tag,CASE WHEN l.level IN ('WARN','WARNING','ERROR','CRITICAL') THEN l.level ELSE 'other' END AS severity,
 CASE WHEN concat_ws(' ',l.message,l.details) ILIKE '%statement timeout%' THEN 'database timeout'
   WHEN concat_ws(' ',l.message,l.details) ILIKE '%TimeoutError%' THEN 'timeout'
   WHEN concat_ws(' ',l.message,l.details) ILIKE '%without progress%' THEN 'no progress'
   WHEN concat_ws(' ',l.message,l.details) ILIKE '%429%' THEN 'throttle hint'
   WHEN concat_ws(' ',l.message,l.details) ILIKE '%upload%' THEN 'upload'
   WHEN concat_ws(' ',l.message,l.details) ILIKE '%attachment%' THEN 'attachment'
   WHEN concat_ws(' ',l.message,l.details) ILIKE '%settle%' THEN 'settlement'
   WHEN concat_ws(' ',l.message,l.details) ILIKE '%lease%' THEN 'lease'
   ELSE 'other' END AS category, count(*) AS lines,min(l.timestamp) AS first_utc,max(l.timestamp) AS last_utc
 FROM pilot p JOIN job_logs l ON l.job_id=p.job_id WHERE l.timestamp>=p.started_at
  AND l.level IN ('WARN','WARNING','ERROR','CRITICAL') GROUP BY 1,2,3 ORDER BY 1,2,3""",
    "copies": """SELECT p.tag,t.state,count(*) AS tasks,sum(t.checkpoint) AS checkpoint,sum(t.row_count) AS rows_done,
 sum(t.bytes_count) AS bytes_done, sum(t.execution_s) AS execution_s,max(t.attempts) AS attempts_max,
 sum(t.cumulative_wait_s) AS total_wait_s,max(t.wait_max_s) AS max_wait_s,
 count(*) FILTER (WHERE t.error IS NOT NULL) AS error_objects,
 count(*) FILTER (WHERE t.state='RUNNING' AND t.lease_expires_at<now()) AS expired,
 min(t.ready_at) AS earliest_ready_utc, max(t.lease_expires_at) AS latest_lease_utc
 FROM pilot p JOIN copy_workflows w ON w.target_snapshot_id=p.id
 JOIN copy_work_tasks t ON t.workflow_id=w.id AND t.tenant_id=p.tenant_id GROUP BY 1,2 ORDER BY 1,2""",
    "receipt_check": """SELECT p.tag,r.sampled,r.matched,r.pointer_absent,r.different_external,r.mismatch,
 r.base_snapshot_rows,r.no_blob,r.unverified
 FROM pilot p CROSS JOIN LATERAL (
   SELECT count(*) AS sampled,count(s.id) AS matched,count(*) FILTER(WHERE s.id IS NULL) AS pointer_absent,
     count(*) FILTER(WHERE i.external_id<>s.external_id) AS different_external,
     count(*) FILTER(WHERE s.id IS NOT NULL AND s.snapshot_id<>p.id) AS base_snapshot_rows,
     count(*) FILTER(WHERE s.id IS NOT NULL AND NULLIF(s.blob_path,'') IS NULL) AS no_blob,
     count(*) FILTER(WHERE i.receipt->>'hash' IS NULL OR i.receipt->>'size' IS NULL OR
       i.receipt->>'blob_path' IS NULL OR i.receipt->>'backend_id' IS NULL) AS unverified,
     count(*) FILTER(WHERE s.id IS NOT NULL AND (s.item_type<>'ARCHIVE_ITEM'
       OR s.content_hash IS DISTINCT FROM i.receipt->>'hash' OR s.blob_path IS DISTINCT FROM i.receipt->>'blob_path'
       OR s.content_size::text IS DISTINCT FROM i.receipt->>'size' OR s.backend_id::text IS DISTINCT FROM i.receipt->>'backend_id'
       OR s.encryption_key_id IS DISTINCT FROM i.receipt->>'encryption_key_id'
       OR s.backup_version::text IS DISTINCT FROM i.receipt->>'backup_version'
       OR coalesce(s.metadata->>'changeKey',s.metadata->>'change_key') IS DISTINCT FROM i.change_key)) AS mismatch
   FROM (SELECT a.receipt,a.external_id,a.receipt_item_id,a.change_key FROM archive_item_work a
     JOIN archive_folder_work f ON f.snapshot_id=a.snapshot_id AND f.capture_generation=a.capture_generation
       AND f.scope_key=a.scope_key AND f.scope_generation=a.scope_generation AND f.state<>'excluded'
     WHERE a.snapshot_id=p.id AND a.capture_generation=p.gen AND a.state='stored'
     ORDER BY a.external_id DESC LIMIT 1024) i
   LEFT JOIN snapshot_items s ON s.id=i.receipt_item_id AND s.tenant_id=p.tenant_id
 ) r WHERE p.kind='USER_ARCHIVE' AND p.gen IS NOT NULL AND p.tag IN ('A1-archive','A2-archive','A3-archive','A4-archive','F-archive')
 ORDER BY p.tag""",
    "repair": """SELECT p.tag,CASE WHEN f.phase IN ('items','children','root') THEN f.phase ELSE 'other' END AS phase,
 CASE WHEN f.state IN ('complete','reading','unresolved','pending','failed') THEN f.state ELSE 'other' END AS state,
 CASE WHEN f.gap_kind IN ('count_shortfall','count_metadata_unavailable','count_changed_during_repair',
 'location_cap','count_reconciliation_exhausted','cursor_restart_exhausted') THEN f.gap_kind
 WHEN f.gap_kind IS NULL THEN 'none' ELSE 'other' END AS gap,
 count(*) AS scopes,count(*) FILTER(WHERE f.next_url IS NOT NULL) AS with_cursor,
 count(*) FILTER(WHERE f.logical_attempts>=2 OR f.restart_count>=1) AS attempted_repair,
 count(*) FILTER(WHERE f.not_before>now()) AS deferred,
 count(*) FILTER(WHERE f.state='unresolved' AND f.logical_attempts<2 AND f.gap_kind<>'location_cap'
    AND coalesce(f.not_before,now())<=now() AND f.next_url IS NULL AND f.restart_count>=1) AS selected_without_restart_or_cursor,
 count(*) FILTER(WHERE f.evidence->>'hidden_children' IS NOT NULL) AS hidden_confirmed,
 count(*) FILTER(WHERE f.evidence->>'unlisted_system_children' IS NOT NULL) AS system_child_exception,
 count(*) FILTER(WHERE f.evidence->'count_reconciliation'->>'metadata_unavailable'='true') AS metadata_unavailable,
 count(*) FILTER(WHERE f.evidence->'count_reconciliation'->>'stable'='true') AS stable_after_repair,
 count(*) FILTER(WHERE f.evidence->'count_reconciliation'->>'after_done'='true') AS recount_finished,
 count(*) FILTER(WHERE f.evidence->'count_reconciliation'->>'refreshed_count' IS DISTINCT FROM f.evidence->'count_reconciliation'->>'final_count'
 AND f.evidence->'count_reconciliation'->>'final_count' IS NOT NULL) AS declared_count_moved,
 count(*) FILTER(WHERE f.evidence->'count_reconciliation'->>'final_route' IS NOT NULL
 AND f.evidence->'count_reconciliation'->>'final_route' IS DISTINCT FROM f.evidence->'count_reconciliation'->>'refreshed_route') AS route_changed,
 sum(greatest(f.declared_count-f.observed_count,0)) AS short_by_total,
 count(*) FILTER(WHERE NOT f.terminal_page) AS nonterminal,
 max(f.not_before) AS last_defer_utc
 FROM pilot p JOIN archive_folder_work f ON f.snapshot_id=p.id AND f.capture_generation=p.gen
 WHERE f.phase IN ('items','children','root') AND f.state<>'excluded'
 GROUP BY 1,2,3,4 ORDER BY 1,2,3,4""",
    "chat_times": """SELECT p.tag,c.coverage_status,a.reused_inventory,count(*) AS chats,sum(c.uploaded_bytes) AS uploaded,
 sum(c.live_new_items) AS new_items,count(*) FILTER(WHERE c.live_new_items=0) AS no_new_items,
 percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM c.finished_at-c.started_at)) AS p50_s,
 percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM c.finished_at-c.started_at)) AS p95_s,
 percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM c.finished_at-c.started_at)) AS p99_s,
 max(extract(epoch FROM c.finished_at-c.started_at)) AS slowest_s
 FROM pilot p JOIN snapshot_chat_inventories c ON c.snapshot_id=p.id AND c.tenant_id=p.tenant_id
 JOIN chat_capture_attempts a ON a.id=c.capture_attempt_id AND a.snapshot_id=p.id
 WHERE p.kind='USER_CHATS' GROUP BY 1,2,3 ORDER BY 1,2,3""",
    "chat_movement": """SELECT p.tag,
 CASE WHEN a.state IN ('CREATED','ENUMERATING','CONTENT_PENDING','VERIFYING','READY','PUBLISHED','PARTIAL','FAILED','SUPERSEDED')
 THEN a.state ELSE 'other' END AS state,
 count(DISTINCT a.id) AS attempts,count(DISTINCT a.chat_id) AS chats,max(a.generation) AS max_generation,
 count(*) FILTER(WHERE h.obj->'observation_mismatch' IS NOT NULL) AS mismatches,
 sum(CASE WHEN h.obj->'observation_mismatch'->>'only_first' ~ '^[0-9]{1,12}$' THEN (h.obj->'observation_mismatch'->>'only_first')::bigint END) AS first_only,
 sum(CASE WHEN h.obj->'observation_mismatch'->>'only_second' ~ '^[0-9]{1,12}$' THEN (h.obj->'observation_mismatch'->>'only_second')::bigint END) AS second_only,
 sum(CASE WHEN h.obj->'observation_mismatch'->>'changed' ~ '^[0-9]{1,12}$' THEN (h.obj->'observation_mismatch'->>'changed')::bigint END) AS changed,
 count(*) FILTER(WHERE json_typeof(h.obj->'capture_errors')='array' AND json_array_length(h.obj->'capture_errors')>=50) AS capped_histories,
 count(*) FILTER(WHERE h.obj->>'delta_unchanged_since_snapshot' IS NOT NULL) AS reused_via_delta
 FROM pilot p JOIN chat_capture_attempts a ON a.snapshot_id=p.id AND a.tenant_id=p.tenant_id
 LEFT JOIN LATERAL json_array_elements(a.evidence_history) h(obj) ON true
 WHERE p.kind='USER_CHATS' GROUP BY 1,2 ORDER BY 1,2""",
    "calendar": """ , event_rows AS MATERIALIZED (
 SELECT p.tag,p.id,e.external_id,e.metadata AS meta FROM pilot p JOIN snapshot_items e
 ON e.snapshot_id=p.id AND e.tenant_id=p.tenant_id AND e.item_type='CALENDAR_EVENT' AND NOT e.is_deleted WHERE p.tag='F-calendar'
 ), attached AS (
 SELECT s.parent_external_id,count(*) AS entries,count(s.blob_path) AS blob_pointers
 FROM pilot p JOIN snapshot_items s ON s.snapshot_id=p.id AND s.tenant_id=p.tenant_id
 WHERE p.tag='F-calendar' AND s.item_type='EVENT_ATTACHMENT' AND NOT s.is_deleted GROUP BY 1)
 SELECT e.tag,CASE WHEN coalesce(e.meta->'raw'->>'type',e.meta->>'type') IN ('singleInstance','seriesMaster','occurrence','exception') THEN coalesce(e.meta->'raw'->>'type',e.meta->>'type') ELSE 'unknown' END AS event_type,
 count(*) AS direct_events,count(*) FILTER(WHERE e.meta->>'event_attachments_checked'='true') AS attachment_checked,
 count(*) FILTER(WHERE json_typeof(e.meta->'event_attachment_ids')='array' AND
 CASE WHEN json_typeof(e.meta->'event_attachment_ids')='array' THEN json_array_length(e.meta->'event_attachment_ids') END>coalesce(a.entries,0)) AS expected_more_than_direct_children,
count(*) FILTER(WHERE coalesce(e.meta->'raw'->>'hasAttachments',e.meta->>'hasAttachments')='true') AS positive_flags,
 count(*) FILTER(WHERE coalesce(e.meta->'raw'->>'hasAttachments',e.meta->>'hasAttachments')='true' AND a.entries IS NULL) AS flagged_no_direct_child,
 count(*) FILTER(WHERE json_typeof(e.meta->'attachments')='array' AND e.meta->'attachments'->0 IS NOT NULL
 AND a.entries IS NULL) AS indexed_but_no_direct_child,
 sum(a.entries) AS direct_attachments,sum(a.blob_pointers) AS blob_pointers
 FROM event_rows e LEFT JOIN attached a ON a.parent_external_id=e.external_id GROUP BY 1,2 ORDER BY 1,2""",
}
