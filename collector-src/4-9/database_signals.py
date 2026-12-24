"""Collect database pressure and plan shapes without exporting text, literals or backend IDs."""

import json
import math
import re
import time

import db_read
import incident

RELATIONS = set(
    "archive_item_work archive_folder_work snapshot_items snapshots copy_work_tasks copy_workflows provider_work chat_capture_attempts snapshot_chat_inventories chat_item_versions chat_inventory_items".split()
)
NODES = set(
    "Aggregate|Append|Bitmap Heap Scan|Bitmap Index Scan|BitmapAnd|BitmapOr|CTE Scan|Custom Scan|Function Scan|Gather|Gather Merge|Group|Hash|Hash Join|Incremental Sort|Index Only Scan|Index Scan|Limit|Materialize|Memoize|Merge Append|Merge Join|Nested Loop|ProjectSet|Recursive Union|Result|Seq Scan|SetOp|Sort|Subquery Scan|Unique|Values Scan|WindowAgg|WorkTable Scan".split(
        "|"
    )
)
CLASS = """CASE WHEN query ILIKE '%bool_and(%' AND query ILIKE '%receipt_item_id%' AND query ILIKE '%external_id%' THEN 'archive effective join'
WHEN query ILIKE '%archive_item_work%' AND query ILIKE '%grouping sets%' THEN 'archive item gap breakdown'
WHEN query ILIKE '%archive_item_work%' AND query ILIKE '%sum(size)%' THEN 'archive export totals'
WHEN query ILIKE '%archive_folder_work%' AND query ILIKE '%locations_walked%' THEN 'archive folder totals'
WHEN query ILIKE '%archive_item_work%' AND query ILIKE '%snapshot_items_effective%' THEN 'archive effective join'
WHEN query ILIKE '%archive_item_work%' AND query ILIKE '%copy_work_tasks%' AND query ILIKE '%update archive_item_work%' THEN 'copy receipt update'
WHEN query ILIKE '%archive_item_work%' AND query ILIKE '%copy_work_tasks%' THEN 'copy resolution'
WHEN query ILIKE '%archive_item_work%' AND query ILIKE '%export_pending%' THEN 'export selection'
WHEN query ILIKE '%archive_item_work%' THEN 'archive items'
WHEN query ILIKE '%archive_folder_work%' AND query ILIKE '%target_key%' THEN 'membership check'
WHEN query ILIKE '%archive_folder_work%' AND query ILIKE '%logical_attempts%' THEN 'folder repair selection'
WHEN query ILIKE '%archive_folder_work%' THEN 'archive folders'
WHEN query ILIKE '%snapshot_items_effective%' AND query ILIKE '%sum(content_size)%' THEN 'archive byte total'
WHEN query ILIKE '%snapshot_items_effective%' THEN 'effective inventory'
WHEN query ILIKE '%chat_capture_attempts%' OR query ILIKE '%chat_item_versions%' OR query ILIKE '%snapshot_chat_inventories%'
 OR query ILIKE '%chat_inventory_items%' THEN 'Teams catalogue'
WHEN query ILIKE '%copy_work_tasks%' OR query ILIKE '%copy_workflows%' THEN 'copy queue'
WHEN query ILIKE '%provider_work%' THEN 'provider turns'
WHEN query ILIKE '%snapshot_items%' THEN 'snapshot items' END"""

ACTIVITY = (
    """WITH active AS MATERIALIZED (
SELECT pid,query_start,xact_start,wait_event_type,wait_event,
    to_jsonb(a)->>'query_id' AS fingerprint, query_start AS statement_start,
    length(query)>=pg_size_bytes(current_setting('track_activity_query_size'))-1 AS possibly_truncated,
    /* correlate */ 'unattributed' AS target,
 """
    + CLASS
    + """ AS operation
 FROM pg_stat_activity a WHERE datname=current_database() AND pid<>pg_backend_pid() AND state='active'
 AND application_name IS DISTINCT FROM 'tmvault-focus-49'
), qualified AS MATERIALIZED (
 SELECT * FROM active WHERE operation IS NOT NULL ORDER BY query_start LIMIT 80
), candidates AS MATERIALIZED (
 SELECT q.*, CASE WHEN wait_event_type='Lock' THEN pg_blocking_pids(pid) ELSE ARRAY[]::integer[] END AS blocked_by
 FROM qualified q)
SELECT c.operation,c.wait_event_type,c.wait_event,c.fingerprint,c.target,c.statement_start,c.possibly_truncated,
    max(CASE WHEN b.pid IS NOT NULL AND b.query ILIKE '%archive_item_work%' THEN 'archive items'
         WHEN b.pid IS NOT NULL AND b.query ILIKE '%snapshots%' THEN 'snapshot'
         WHEN b.pid IS NOT NULL AND b.query ILIKE '%provider_work%' THEN 'provider turns'
         WHEN b.pid IS NOT NULL THEN 'other or hidden' END) AS blocker_category,
 count(DISTINCT c.pid) AS active,count(DISTINCT c.pid) FILTER (WHERE cardinality(c.blocked_by)>0) AS blocked,
 max(extract(epoch FROM statement_timestamp()-c.query_start))::int AS query_age_s,
 max(extract(epoch FROM statement_timestamp()-c.xact_start))::int AS xact_age_s,
 max(extract(epoch FROM statement_timestamp()-b.xact_start))::int AS oldest_blocker_transaction_s,
 count(DISTINCT b.pid) FILTER(WHERE b.state LIKE 'idle in transaction%') AS idle_blockers
FROM candidates c LEFT JOIN pg_stat_activity b ON b.pid=ANY(c.blocked_by) AND b.datname=current_database()
GROUP BY 1,2,3,4,5,6,7 ORDER BY 1,2,3"""
)
INDEXES = (
    """SELECT c.relname AS relation,c.reltuples::bigint AS estimated_rows,s.n_live_tup AS live_estimate,
 s.n_dead_tup AS dead_estimate,s.n_mod_since_analyze AS modifications,s.last_autoanalyze,s.last_analyze,
 s.seq_scan,s.seq_tup_read,s.idx_scan,s.idx_tup_fetch,pg_relation_size(c.oid) AS table_bytes,
 count(i.indexrelid) AS indexes,count(*) FILTER(WHERE i.indisvalid IS FALSE OR i.indisready IS FALSE) AS unusable_indexes,
 bool_or(pg_get_indexdef(i.indexrelid) ILIKE '%(snapshot_id, capture_generation, state, external_id)%') AS pending_lookup,
 bool_or(pg_get_indexdef(i.indexrelid) ILIKE '%(snapshot_id, capture_generation, external_id)%') AS identity_lookup,
 bool_or(pg_get_indexdef(i.indexrelid) ILIKE '%md5(graph_id)%') AS child_lookup
FROM pg_class c JOIN pg_stat_user_tables s ON s.relid=c.oid LEFT JOIN pg_index i ON i.indrelid=c.oid
WHERE s.relid=to_regclass(c.relname) AND c.relname IN ("""
    + ",".join("'" + x + "'" for x in sorted(RELATIONS))
    + """)
GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12 ORDER BY 1"""
)
STATEMENTS = (
    """WITH input AS MATERIALIZED (
SELECT """
    + CLASS
    + """ AS operation,queryid::text AS fingerprint,calls,total_exec_time,max_exec_time,rows,shared_blks_read,shared_blks_hit,
 temp_blks_read,temp_blks_written,blk_read_time,blk_write_time
 FROM SCHEMA.pg_stat_statements
 WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
 AND query NOT ILIKE '%incident_row%' AND query NOT ILIKE '%json_build_array%row_to_json(q)%'
 AND query NOT ILIKE '%pg_stat_activity%' AND query NOT ILIKE '%pg_stat_statements%'
 AND query NOT ILIKE '%WITH wanted(prefix,kind)%' AND query NOT ILIKE '%report anchor%'  AND query NOT ILIKE '%EXPLAIN (%')
SELECT operation,fingerprint,sum(calls) AS calls,sum(total_exec_time) AS total_ms,max(max_exec_time) AS slowest_ms,
 sum(rows) AS rows_processed,sum(shared_blks_read) AS blocks_read,sum(shared_blks_hit) AS blocks_hit,
 sum(temp_blks_read) AS temp_read,sum(temp_blks_written) AS temp_written,sum(blk_read_time) AS io_read_ms,
 sum(blk_write_time) AS io_write_ms FROM input WHERE operation IS NOT NULL GROUP BY 1,2 ORDER BY sum(total_exec_time) DESC LIMIT 501"""
)


def stats_schema():
    r = incident.select(
        """SELECT n.nspname AS schema_name FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace
       WHERE e.extname='pg_stat_statements' AND n.nspname IN ('public','tm_vault','extensions','pg_catalog')""",
        3,
        activity=True,
    )
    if r["status"] != "ok" or not r["rows"]:
        return None
    return (
        r["rows"][0]["schema_name"]
        if r["rows"][0]["schema_name"] in ("public", "tm_vault", "extensions", "pg_catalog")
        else None
    )


def snapshot(schema):
    result = {
        "settings": incident.select(
            """SELECT statement_timestamp() AS sampled_utc,pg_is_in_recovery() AS replica,
      current_setting('track_io_timing')='on' AS io_timing,pg_size_bytes(current_setting('work_mem')) AS work_mem_bytes,
      current_setting('enable_nestloop')='on' AS nested_loops,current_setting('enable_hashjoin')='on' AS hash_join,
      current_setting('max_connections')::int AS connection_limit,
      current_setting('block_size')::int AS block_bytes,current_setting('transaction_read_only')='on' AS read_only""",
            3,
        ),
        "indexes": incident.select(INDEXES, 4),
    }
    if not schema:
        result["statements"] = {"status": "extension_unavailable_or_hidden"}
    else:
        result["statements"] = projected(STATEMENTS.replace("SCHEMA.", schema + "."))
        if len(result["statements"]["rows"]) >= 501:
            result["statements"]["status"] = "limit_reached"
        result["reset"] = incident.select(
            "SELECT stats_reset,dealloc FROM " + schema + ".pg_stat_statements_info", 3
        )
        result["visibility"] = incident.select(
            "SELECT count(*) AS entries,count(*) FILTER (WHERE query IS NULL OR query='<insufficient privilege>') AS hidden FROM "
            + schema
            + ".pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())",
            3,
        )
    return result


def changes(left, right):
    a, b = [snapshot["statements"] for snapshot in (left, right)]
    if a["status"] != "ok" or b["status"] != "ok":
        return {"status": "statistics_unavailable"}
    resets = [s.get("reset", {}).get("rows", []) for s in (left, right)]
    if not all(resets) or resets[0] != resets[1]:
        return {"status": "reset_or_eviction_possible"}
    if any(not row["fingerprint"] for block in (a, b) for row in block["rows"]):
        return {"status": "fingerprint_unavailable"}
    start = {r["operation"] + " / " + str(r["fingerprint"]): r for r in a["rows"]}
    end = {r["operation"] + " / " + str(r["fingerprint"]): r for r in b["rows"]}
    if start.keys() - end.keys():
        return {"status": "entries_removed"}
    delta = {}
    for op, r in end.items():
        diff = {
            k: round(v - start.get(op, {}).get(k, 0), 3)
            for k, v in r.items()
            if k not in ("operation", "slowest_ms", "fingerprint")
        }
        if min(diff.values()) < 0:
            return {"status": "counter_decrease"}
        if diff["calls"]:
            diff["mean_exec_ms"] = round(diff["total_ms"] / diff["calls"], 2)
            delta[op] = diff
    return {"status": "ok", "operations": delta}


def projected(sql):
    # No SQL, literal, process identifier, application label or customer name leaves PostgreSQL.
    block = incident.select(sql, private=True, activity=True)
    columns = set(re.findall(r"\b[a-z][a-z0-9_]*\b", sql.lower()))
    terms = set(re.findall(r"'([a-zA-Z0-9][a-zA-Z0-9._ /-]{0,60})'", sql)) | incident.SAFE_TAGS
    for pos, row in enumerate(block["rows"]):
        key = row.pop("fingerprint", None)
        safe = db_read.safe_row(row, columns, terms)
        if "[withheld]" in safe.values():
            block["status"] = "unexpected_value_withheld"
        safe["fingerprint"] = fingerprint(key)
        block["rows"][pos] = safe
    return block


def fingerprint(key):
    if not re.fullmatch(r"-?[0-9]{1,20}", str(key)) or int(key) == 0:
        return None
    # PostgreSQL logs may print an unsigned value, while pg_stat_statements uses signed bigint.
    return incident.anonymous("statement:" + str(int(key) % (1 << 64)))


def watch(interval, ids):
    predicates = [
        "WHEN position('" + sid + "' IN query)>0 THEN '" + tag + "'"
        for sid, tag in ids.items()
        if incident.UUID.fullmatch(sid) and tag in incident.SAFE_TAGS
    ]
    activity = (
        ACTIVITY.replace(
            "/* correlate */ 'unattributed'", "CASE " + " ".join(predicates) + " ELSE 'unattributed' END"
        )
        if predicates
        else ACTIVITY
    )

    # Independent short transactions. No connection or lock retained while sleeping.
    schema = stats_schema()
    next_observation = time.monotonic()
    pulses = []
    for i in range(7):
        time.sleep(max(0, next_observation - time.monotonic()))
        pulse = projected(activity)
        if pulse["status"] == "permission_denied":
            # A role may see its own activity but lack access to the blocker function.
            pulse = projected(activity.replace("pg_blocking_pids(pid)", "NULL::integer[]"))
            pulse["blocker_visibility"] = "unavailable"
        stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        next_observation = time.monotonic() + interval / 6
        pulses.append({"utc": stamp, **pulse})
        if i == 0:
            before = snapshot(schema)
        if pulse["status"] in (
            "connection_unavailable",
            "permission_denied",
            "psql_unavailable",
            "database_budget_exhausted",
        ):
            break
    after = snapshot(schema)
    return {
        "scope": incident.select(
            """SELECT current_setting('server_version_num') AS pg_version,
          current_setting('track_activities')='on' AS activity_enabled,pg_size_bytes(current_setting('track_activity_query_size')) AS sql_visibility_bytes,
          current_setting('log_lock_waits',true)='on' AS lock_logging, current_setting('compute_query_id',true) IN ('auto','on') AS query_id_configured,
          current_setting('log_min_duration_statement',true) IS NOT NULL AND current_setting('log_min_duration_statement',true)<>'-1' AS duration_logging,
          current_setting('log_temp_files',true) IS NOT NULL AND current_setting('log_temp_files',true)<>'-1' AS temp_logging""",
            activity=True,
        ),
        "visibility": incident.select(
            """SELECT count(*) AS sessions,
           count(*) FILTER(WHERE state IS NULL OR query='<insufficient privilege>') AS hidden_sessions,
           statement_timestamp() AS sampled_utc FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()""",
            activity=True,
        ),
        "pulses": pulses,
        "before": before,
        "after": after,
        "statement_changes": changes(before, after),
    }


def shape(node, depth=0):
    if not isinstance(node, dict) or depth > 40:
        raise ValueError()
    result = {"operation": incident.category(node.get("Node Type"), NODES)}
    if "Relation Name" in node:
        result["relation"] = incident.category(node["Relation Name"], RELATIONS)
    if "Join Type" in node:
        result["join"] = incident.category(
            node["Join Type"], {"Inner", "Left", "Right", "Full", "Semi", "Anti"}
        )
    for k in [
        "Plan Rows",
        "Plan Width",
        "Startup Cost",
        "Total Cost",
        "Actual Rows",
        "Actual Loops",
        "Actual Total Time",
        "Shared Hit Blocks",
        "Shared Read Blocks",
        "I/O Read Time",
        "I/O Write Time",
        "Rows Removed by Join Filter",
        "Hash Batches",
        "Sort Space Used",
        "Peak Memory Usage",
        "Temp Read Blocks",
        "Temp Written Blocks",
        "Rows Removed by Filter",
    ]:
        if type(node.get(k)) in (int, float) and math.isfinite(node[k]):
            result[k] = node[k]
    if node.get("Plans"):
        result["children"] = [shape(child, depth + 1) for child in node["Plans"][:40]]
    return result


PLAN_SQL = {
    # Read-only statements from the local incident release archive_capture.py.
    "finalize_receipts": """WITH current AS (
            SELECT i.external_id, bool_and(i.state='stored' AND s.id IS NOT NULL
              AND s.content_hash=i.receipt->>'hash' AND s.blob_path=i.receipt->>'blob_path'
              AND s.content_size=(i.receipt->>'size')::bigint AND s.backend_id::text=i.receipt->>'backend_id'
              AND s.encryption_key_id IS NOT DISTINCT FROM i.receipt->>'encryption_key_id'
              AND s.backup_version IS NOT DISTINCT FROM (i.receipt->>'backup_version')::integer
              AND COALESCE(s.metadata->>'changeKey',s.metadata->>'change_key') IS NOT DISTINCT FROM i.change_key) AS stored
            FROM archive_item_work i JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation
              AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
            LEFT JOIN snapshot_items_effective(CAST(:sid AS uuid)) s ON s.id=i.receipt_item_id AND s.external_id=i.external_id AND s.item_type='ARCHIVE_ITEM'
            WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND f.state<>'excluded' GROUP BY i.external_id)
            SELECT count(*) AS items_enumerated,count(*) FILTER (WHERE stored) AS files_succeeded,
              count(*) FILTER (WHERE NOT COALESCE(stored,false)) AS items_failed FROM current""",
    "byte_total": "SELECT COALESCE(sum(content_size),0) FROM snapshot_items_effective(CAST(:sid AS uuid))",
    "folder_counts": """SELECT count(*) FILTER (WHERE phase='root' AND logical_attempts>0) AS locations_walked,
            count(*) FILTER (WHERE phase='root') AS locations_planned,
            count(*) FILTER (WHERE state='complete' AND terminal_page AND
                (evidence->'count_reconciliation' IS NULL OR evidence->'count_reconciliation'->>'stable'='true')) AS scopes_complete,
            count(*) FILTER (WHERE state IN ('pending','reading')) AS scopes_pending,
            count(*) FILTER (WHERE state='unresolved' OR (state='complete' AND
                evidence->'count_reconciliation' IS NOT NULL AND
                COALESCE(evidence->'count_reconciliation'->>'stable','false')<>'true')) AS scopes_unresolved,
            count(*) FILTER (WHERE not_before>NOW()) AS scopes_deferred,
            count(*) FILTER (WHERE state<>'complete' OR NOT terminal_page OR
                (evidence->'count_reconciliation' IS NOT NULL AND
                    COALESCE(evidence->'count_reconciliation'->>'stable','false')<>'true')) AS folders_failed,
            count(*) AS scopes_planned FROM archive_folder_work WHERE snapshot_id=:sid AND capture_generation=:gen
            AND phase NOT IN ('receipt','membership') AND state<>'excluded' """,
    "membership_check": """SELECT count(DISTINCT required.key)
            FROM archive_folder_work m JOIN archive_folder_work p
              ON p.snapshot_id=m.snapshot_id AND p.capture_generation=m.capture_generation
              AND p.scope_key=m.parent_scope_key AND p.scope_generation=m.parent_generation
            CROSS JOIN LATERAL (VALUES (m.evidence->>'target_key'),(m.evidence->>'children_key')) required(key)
            LEFT JOIN archive_folder_work target ON target.snapshot_id=m.snapshot_id
              AND target.capture_generation=m.capture_generation AND target.scope_key=required.key
            WHERE m.snapshot_id=:sid AND m.capture_generation=:gen AND m.phase='membership'
              AND m.state<>'excluded' AND p.state<>'excluded' AND required.key IS NOT NULL
              AND (target.scope_key IS NULL OR target.state='excluded')""",
    "export_totals": """SELECT count(*),COALESCE(sum(size),0) FROM (
            SELECT DISTINCT i.external_id,(i.receipt->>'size')::bigint AS size FROM archive_item_work i
            JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation
            AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation WHERE i.snapshot_id=:sid
            AND i.capture_generation=:gen AND f.state<>'excluded' AND i.state='stored' AND i.receipt->>'kind'='export') v""",
    "item_failures": """SELECT COALESCE(i.gap_kind,'no_receipt') AS kind, i.display_path AS path,
                GROUPING(i.display_path) AS total, count(DISTINCT i.external_id) AS count
            FROM archive_item_work i JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id
              AND f.capture_generation=i.capture_generation AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
            WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND f.state<>'excluded' AND i.state<>'stored'
            GROUP BY GROUPING SETS ((COALESCE(i.gap_kind,'no_receipt')), (COALESCE(i.gap_kind,'no_receipt'), i.display_path))
            ORDER BY GROUPING(i.display_path) DESC, count DESC, kind, path LIMIT 60""",
    "export_batch": """SELECT DISTINCT ON(i.external_id) i.* FROM archive_item_work i
                JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation
                 AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation
                WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.state='export_pending' AND f.state<>'excluded'
                ORDER BY i.external_id,i.scope_key LIMIT 20""",
    "repair_selection": """SELECT * FROM archive_folder_work WHERE snapshot_id=:sid AND capture_generation=:gen AND state='unresolved'
 AND phase IN ('root','items','children') AND logical_attempts<2 AND gap_kind<>'location_cap'
 AND (not_before IS NULL OR not_before<=now()) LIMIT 100""",
    "copy_resolution": """SELECT i.* FROM archive_item_work i LEFT JOIN copy_work_tasks t ON t.id=i.copy_task_id
 WHERE i.snapshot_id=:sid AND i.capture_generation=:gen AND i.state IN ('copy_pending','stored')
 AND i.receipt->>'kind'='copy' AND i.external_id>'' AND (i.copy_task_id IS NULL OR t.state='COMPLETED')
 ORDER BY i.external_id,i.scope_key LIMIT 128""",
}


def estimates(aliases):
    if not aliases:
        return {"status": "no_match", "runs": {}}
    runs = incident.select(
        incident.scope(aliases)
        + """SELECT tag,id,gen FROM pilot WHERE tag IN ('A4-archive','F-archive','A3-archive','A2-archive','A1-archive') AND gen IS NOT NULL ORDER BY CASE tag WHEN 'F-archive' THEN 1 WHEN 'A4-archive' THEN 2 ELSE 3 END""",
        4,
        True,
    )
    output = {"status": runs["status"], "runs": {}}
    if not runs["rows"]:
        if runs["status"] == "ok":
            output["status"] = "no_retained_archive_generation"
        return output
    deadline = time.monotonic() + 240
    for r in runs["rows"]:
        if r["tag"] not in incident.SAFE_TAGS or not all(
            incident.UUID.fullmatch(r[k]) for k in ("id", "gen")
        ):
            continue
        section = output["runs"][r["tag"]] = {}
        for name, query in PLAN_SQL.items():
            if time.monotonic() > deadline:
                section[name] = {"status": "budget_exhausted"}
                continue
            # Fixed release SELECTs only. No captured SQL is replayed and ANALYZE is never enabled.
            if ";" in query or not query.startswith(("SELECT ", "WITH ")):
                raise ValueError()
            sql = query.replace(":sid", "'" + r["id"] + "'::uuid").replace(
                ":gen", "'" + r["gen"] + "'::uuid"
            )
            data, state = db_read.pg(
                incident.transaction("EXPLAIN (FORMAT JSON, COSTS ON) " + sql, 4), 10
            )
            section[name] = {"status": state}
            if state == "ok":
                try:
                    section[name]["estimated_plan"] = shape(json.loads(data)[0]["Plan"])
                except (ValueError, TypeError, IndexError, KeyError):
                    section[name] = {"status": "malformed_plan"}
    return output


def correlate(signals, logs, events):
    """Keep timing candidates distinct from evidence which identifies a snapshot."""
    from datetime import datetime
    from focus import ARCHIVE

    by_key = {}
    for label in ("before", "after"):
        for row in signals.get(label, {}).get("statements", {}).get("rows", []):
            if row.get("fingerprint"):
                by_key.setdefault(row["fingerprint"], set()).add(row["operation"])
    for sample in signals.get("pulses", []):
        for row in sample.get("rows", []):
            if row.get("fingerprint"):
                by_key.setdefault(row["fingerprint"], set()).add(row["operation"])
    turns = set()
    for e in events:
        for tag in ARCHIVE:
            for row in e.get("observations", {}).get(tag + " provider_turn_error", {}).get("events", []):
                if row.get("utc"):
                    turns.add((tag, row["utc"]))
    result = []
    for source in logs:
        for row in source.get("cancellations", []) + source.get("logged_plan_examples", []):
            key = row.get("fingerprint")
            refs = sorted(set(row.get("report_references", [])) & set(ARCHIVE))
            try:
                at = datetime.fromisoformat(row["utc"])
                nearby = [
                    {"run": tag, "turn_utc": ts}
                    for tag, ts in sorted(turns)
                    if abs((at - datetime.fromisoformat(ts)).total_seconds()) <= 60
                ]
            except (KeyError, ValueError, TypeError):
                nearby = []
            if not refs and not nearby and not by_key.get(key):
                continue
            result.append(
                {
                    "utc": row["utc"],
                    "operation": row["operation"],
                    "signal": row["signal"],
                    "sqlstate": row.get("sqlstate"),
                    "fingerprint": key,
                    "matching_sql_categories": sorted(by_key.get(key, ())),
                    "named_snapshots": refs,
                    "worker_errors_within_60s": nearby,
                    "runtime_plan": row.get("has_runtime_counters", False),
                }
            )
    result.sort(key=lambda r: (not r["named_snapshots"], not r["runtime_plan"], r["utc"]))
    return {
        "matches": result[:500],
        "capped": len(result) > 500,
        "interpretation": "A matching time or statement shape alone does not tie SQL to a specific backup. Named snapshots were present in the record.",
    }
