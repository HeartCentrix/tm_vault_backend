"""Limited projections of retained traces. Free text never goes into a report."""

import json
import re
from collections import Counter

import database_signals
import lock_evidence
import incident
from worker_summary import utc

INTERESTING = (
    b"GraphClient",
    b"graph_request",
    b"archive folder ",
    b"[ARCHIVE",
    b"storage_",
    b"[storage]",
    b"PutObject",
    b"UploadPart",
    b"SlowDown",
    b"Wasabi",
    b"wasabi",
    b"chat_capture_mismatch",
    b"QueryCanceled",
    b"query_wait_timeout",
    b"QueuePool",
    b"statement timeout",
    b"OperationalError",
    b"HTTP Request:",
    b"event_attachment",
    b"GraphRetryExhaustedError",
)
EXTRA_PATTERN = "|".join(re.escape(x.decode()) for x in INTERESTING).replace(r"\ ", " ")
STATE = re.compile(
    r"(?<![a-zA-Z0-9])(57014|55P03|40P01|40001|53100|53200|53300|08006|08003)(?![a-zA-Z0-9])"
)
CODE = re.compile(
    r'(?:\bHTTP(?:/\d(?:\.\d)?)?|\bstatus(?:_code)?|\bGET|\bPOST|\[GraphClient[^]]*\])[\s=:"\x27]+([1-5][0-9]{2})\b',
    re.I,
)
TRACE_ID = re.compile(r"(?<![A-Za-z0-9_-])request_id=([0-9A-Fa-f-]{36})(?=\s|$)")
PLAN_NODES = re.compile(
    r"\b(Nested Loop|Hash Join|Merge Join|Index Only Scan|Seq Scan|Bitmap Heap Scan|Index Scan|Sort|GroupAggregate|HashAggregate|Function Scan)\b"
)
STORAGE = re.compile(
    r"(?i)(?:\[storage\]|storage_(?:write|upload|error)|\bPutObject\b|\bUploadPart\b|\bSlowDown\b|\bWasabi\b|\bChatStorageCaptureError\b|\[ARCHIVE\].*?Upload FAILED)"
)
LATENCY = re.compile(
    r"(?i)\b(?:latency|duration|elapsed|wait|retry_after|retry-after)(?:_(ms|s))?[:= ]+(\d{1,7}(?:\.\d{1,6})?)\s*(ms|s)?\b"
)
RETRY = re.compile(
    r"(?i)(?:retrying in|sleeping|retry in|retry-after[=:]|retry_after_s=)\s*(\d{1,6}(?:\.\d{1,3})?)s?\b"
)


def route(s):
    low = s.lower()
    for fragment, label in (
        ("exportitems", "archive export"),
        ("/childfolders", "child folders"),
        ("/mailfolders", "mail folders"),
        ("/shares/", "share lookup"),
        ("/sites/", "site lookup"),
        ("/drives/", "drive lookup"),
        ("/events/", "calendar"),
        ("event_attachment", "calendar"),
        ("hostedcontents", "hosted content"),
        ("/chats/", "chat"),
        ("/messages/", "mail or chat"),
        ("delta", "delta"),
    ):
        if fragment in low:
            if label == "calendar" and "/attachments" in low:
                return (
                    "calendar attachment content"
                    if "/$value" in low
                    else "calendar attachment listing or metadata"
                )
            return label
    return "unknown route"


def operation(text):
    s = text.lower()
    if "archive_item_work" in s and (
        "items_enumerated" in s or ("receipt_item_id" in s and "bool_and" in s)
    ):
        return "archive effective join"
    if "archive_item_work" in s and "sum(size)" in s:
        return "archive export totals"
    if "archive_item_work" in s and "export_pending" in s and "distinct on" in s:
        return "export selection"
    if "archive_item_work" in s and "grouping sets" in s:
        return "archive item gap breakdown"
    if "archive_folder_work" in s and "target_key" in s:
        return "membership check"
    if "archive_folder_work" in s and "scopes_planned" in s:
        return "archive folder totals"
    if "archive_folder_work" in s and "logical_attempts" in s and "archive_item_work" not in s:
        return "folder repair selection"
    if "snapshot_items_effective" in s and "sum(content_size)" in s and "archive_item_work" not in s:
        return "archive byte total"
    if "archive_item_work" in s and "copy_work_tasks" in s:
        return "copy receipt update" if "update archive_item_work" in s else "copy resolution"
    if "archive_item_work" in s and "snapshot_items_effective" in s:
        return "archive effective join"
    for name in (
        "archive_item_work",
        "archive_folder_work",
        "snapshot_items_effective",
        "snapshot_items",
        "copy_work_tasks",
        "provider_work",
        "chat_capture_attempts",
        "chat_item_versions",
        "snapshot_chat_inventories",
        "chat_inventory_items",
    ):
        if name in s:
            return name
    return "other"


def failure(line):
    s = line.lower()
    for needle, kind in (
        ("query_wait_timeout", "PgBouncer query wait timeout"),
        ("queuepool limit", "application pool timeout"),
        ("canceling statement due to statement timeout", "statement timeout"),
        ("statement timeout", "statement timeout"),
        ("lock timeout", "lock timeout"),
        ("deadlock detected", "deadlock"),
        ("still waiting for", "lock wait"),
        ("temporary file:", "temporary file"),
        ("too many clients", "connection limit"),
        ("connection reset", "reset"),
        ("out of memory", "out of memory"),
        ("no space left", "storage full"),
        ("slowdown", "SlowDown"),
        ("throttl", "throttle"),
        ("timeout", "timeout"),
        ("accessdenied", "access denied"),
        ("upload failed", "failed upload"),
        ("connection refused", "connection refused"),
        ("retri", "retry"),
        ("error", "error"),
        ("failed", "failure"),
    ):
        if needle in s:
            return kind
    return "observed"


# PostgreSQL auto_explain can log a text plan inside a JSON server log record.
# Retain only operator names from our allow-list and numeric node counters.
_TEXT_COUNTERS = re.compile(
    r"\(actual (?:time=(\d{1,16}(?:\.\d{1,9})?)\.\.(\d{1,16}(?:\.\d{1,9})?) )?rows=(\d{1,20}) loops=(\d{1,20})\)"
)
_TEXT_HEAD = re.compile(
    r"^(?:->\s*)?(?:Parallel )?("
    + "|".join(map(re.escape, sorted(database_signals.NODES, key=len, reverse=True)))
    + r")\b"
)


def text_plan(text):
    if "plan:" not in text:
        return []
    result = []
    for line in text.split("plan:", 1)[1].splitlines():
        head = _TEXT_HEAD.match(line.lstrip())
        if not head or "(cost=" not in line:
            continue
        node = {"operation": head[1]}
        counters = _TEXT_COUNTERS.search(line)
        if counters:
            node.update({"Actual Rows": int(counters[3]), "Actual Loops": int(counters[4])})
            if counters[2]:
                node["Actual Total Time"] = float(counters[2])
        result.append(node)
        if len(result) >= 120:
            break
    return result


def database_lines(lines, ids):
    counts = Counter()
    examples = []
    targeted = []
    plans = []
    times = {}
    cancellations = []
    named_plans = []
    lock_samples, lock_count = [], 0
    n_cancelled = 0
    retained_plans = 0
    for raw in lines:
        if len(raw) > 262144:
            counts["oversized"] += 1
            continue
        if any(
            marker in raw
            for marker in (
                "tmvault-focus-49",
                "pg_catalog.pg_read_binary_file(",
                "pg_catalog.pg_read_file(",
                "row_to_json(incident_row)",
                "row_to_json(review_row)",
                "EXPLAIN (FORMAT JSON, COSTS ON)",
            )
        ):
            continue
        stamp = utc(raw[:34])
        text = raw.split(" ", 1)[-1]
        if not stamp:
            continue
        fingerprint = None
        rec = {}
        details = ""
        # CloudNativePG emits a JSON record. Do not return the record, SQL, parameters, path or names.
        try:
            d = json.loads(text)
            rec = d.get("record") or d
            fingerprint = database_signals.fingerprint(rec.get("query_id") or rec.get("queryid"))
            db = rec.get("database_name") or rec.get("dbname") or rec.get("database")
            if db and db != "tmvault_prod":
                continue
            details = str(rec.get("message") or "")
            text = " ".join(
                str(rec.get(k, ""))
                for k in (
                    "message",
                    "detail",
                    "statement",
                    "query",
                    "sql_state_code",
                    "state_code",
                    "msg",
                    "context",
                    "sqlstate",
                    "statement_detail",
                )
            )
        except (TypeError, ValueError, AttributeError, RecursionError):
            pass
        if not ("tmvault_prod" in raw or "tmvault-pooler-rw" in raw or any(sid in raw for sid in ids)):
            continue
        if lock_count < 500:
            item = lock_evidence.logged(rec if isinstance(rec,dict) else {},text,stamp,fingerprint)
            if item:
                lock_samples.append(item)
                lock_count += 1
        op = operation(text)
        if op == "other" and "tmvault_prod" not in raw and "tmvault-pooler-rw" not in raw:
            continue
        cause = failure(text)
        state = STATE.search(text)
        duration = re.search(r"\bduration:\s*(\d{1,12}(?:\.\d+)?)\s*ms", text, re.I)
        nodes = Counter(PLAN_NODES.findall(text))
        entry = {"utc": stamp, "operation": op, "signal": cause}
        entry["report_references"] = [
            tag for sid, tag in ids.items() if sid in raw and tag in incident.SAFE_TAGS
        ]
        if fingerprint:
            entry["fingerprint"] = fingerprint
        if state:
            entry["sqlstate"] = state[1]
        if duration:
            entry["duration_ms"] = float(duration[1])
        if "plan:" in text.lower() or '"Plan"' in text or nodes:
            try:
                value = json.JSONDecoder().raw_decode(
                    (details if "plan:" in details else text).split("plan:", 1)[-1].strip()
                )[0]
                if isinstance(value, list):
                    value = value[0]
                entry["logged_plan"] = database_signals.shape(value["Plan"])
                entry["has_runtime_counters"] = (
                    "Actual Total Time" in value["Plan"] or "Actual Rows" in value["Plan"]
                )
                if not fingerprint:
                    key = database_signals.fingerprint(value.get("Query Identifier"))
                    if key:
                        entry["fingerprint"] = key
            except (KeyError, ValueError, AttributeError, TypeError, IndexError):
                parsed = text_plan(details or text)
                if parsed:
                    entry["logged_plan"] = {"text_nodes": parsed}
                    entry["has_runtime_counters"] = any("Actual Rows" in n for n in parsed)
                elif nodes:
                    entry["logged_operators"] = dict(nodes)
            if "logged_plan" in entry or "logged_operators" in entry:
                retained_plans += 1
                if entry["report_references"] and len(named_plans) < 50:
                    named_plans.append(entry)
                elif len(plans) < 50:
                    plans.append(entry)
        if entry.get("sqlstate") in ("57014", "55P03", "40P01") or cause in (
            "statement timeout",
            "lock timeout",
            "PgBouncer query wait timeout",
            "deadlock",
        ):
            n_cancelled += 1
            if len(cancellations) < 500:
                cancellations.append(entry)
        if cause == "observed" and not (state or duration or nodes or "logged_plan" in entry):
            continue
        key = " ".join((op, cause, entry.get("sqlstate", ""))).strip()
        counts[key] += 1
        t = times.setdefault(key, {"first": stamp, "last": stamp})
        t["first"] = min(stamp, t["first"])
        t["last"] = max(stamp, t["last"])
        if duration:
            t["slowest_ms"] = max(t.get("slowest_ms", 0), entry["duration_ms"])
        if (entry["report_references"] or op.startswith("archive")) and len(targeted) < 500:
            targeted.append(entry)
        if len(examples) < 300:
            examples.append(entry)
    return {
        "counts": dict(counts),
        "timing": times,
        "examples": examples,
        "archive_or_matched_examples": targeted,
        "examples_capped": sum(counts.values()) > len(examples),
        "logged_plan_examples": named_plans + plans,
        "logged_plans_seen": retained_plans,
        "cancellations": cancellations,
        "cancellation_count": n_cancelled,
        "lock_statements": lock_samples,
        "lock_statement_limit":lock_count>=500,
    }


class Signals:
    def __init__(self):
        self.groups = {}
        self.requests = {}
        self.progress = {}
        self.limits = Counter()

    def external(self, raw, kind, tag, when):
        if not when:
            return
        if kind == "chat_capture_failure":
            request = TRACE_ID.search(raw)
            if tag and request and re.search(r"\berror=ChatGraphError\s+status=[45][0-9]{2}\b", raw):
                key = incident.request_id(request[1], incident.MASK)
                if key and len(self.requests) < 5000:
                    status = re.search(r"\bstatus=([45][0-9]{2})\b", raw)
                    self.requests[key] = {"utc": when, "tag": tag, "http": status[1]}
                elif key:
                    self.limits["request_examples"] += 1
            if "ChatStorageCaptureError" not in raw:
                return
        if kind in (
            "resource_progress",
            "resource_stalled",
            "chat_turn_phases",
            "provider_turn_started",
            "provider_turn_ended",
        ):
            return
        if STORAGE.search(raw):
            service = "storage"
            op = next(
                (
                    s
                    for s in (
                        "PutObject",
                        "UploadPart",
                        "GetObject",
                        "HeadObject",
                        "CompleteMultipartUpload",
                    )
                    if s in raw
                ),
                "storage operation",
            )
        elif any(
            k in raw
            for k in ("[GraphClient", "graph_request", "GraphRetryExhaustedError", "event_attachment")
        ) or ("HTTP Request:" in raw and "graph.microsoft.com/" in raw):
            service = "Graph"
            op = route(raw)
        elif "archive folder " in raw or "[ARCHIVE" in raw:
            service = "archive"
            op = "folder" if "folder" in raw else "export" if "export" in raw.lower() else "other"
        elif any(
            k in raw
            for k in (
                "QueryCanceled",
                "query_wait_timeout",
                "QueuePool",
                "statement timeout",
                "OperationalError",
            )
        ):
            service = "database"
            op = operation(raw)
        elif "provider_network_wait" in raw or "provider_network_granted" in raw:
            service = "admission"
            op = "network grant" if "granted" in raw else "network wait"
        else:
            return
        code = CODE.search(raw)
        key = " ".join(
            (tag or "worker-only", service, op, failure(raw), code[1] if code else "no-status")
        )
        if key not in self.groups and len(self.groups) >= 500:
            self.limits["signal_groups"] += 1
            return
        g = self.groups.setdefault(key, {"count": 0, "first_utc": when, "last_utc": when})
        g["count"] += 1
        g["first_utc"] = min(g["first_utc"], when)
        g["last_utc"] = max(g["last_utc"], when)
        if "calendar" in op and "2026-12-14T20:30" <= when < "2026-12-14T20:35":
            g["calendar_incident_window"] = g.get("calendar_incident_window", 0) + 1
        retry = RETRY.search(raw)
        if retry:
            g["max_retry_s"] = max(g.get("max_retry_s", 0), float(retry[1]))
        duration = LATENCY.search(raw)
        if duration and (duration[1] or duration[3]):
            val = float(duration[2]) / (1000 if (duration[1] or duration[3]) == "ms" else 1)
            label = (
                "wait" if "wait" in duration[0].lower() or "retry" in duration[0].lower() else "duration"
            )
            g["max_" + label + "_s"] = max(g.get("max_" + label + "_s", 0), val)
            g["total_" + label + "_s"] = round(g.get("total_" + label + "_s", 0) + val, 5)
            g[label + "_samples"] = g.get(label + "_samples", 0) + 1

    def advance(self, tag, kind, step, row):
        if kind not in ("resource_progress", "resource_stalled", "resource_done") or not row["utc"]:
            return
        # At most one latest observation per five-minute bucket, per snapshot and step.
        stamp = row["utc"]
        bucket = stamp[:14] + str(int(stamp[14:16]) // 5 * 5).zfill(2)
        key = " ".join((tag, step or "end", bucket))
        if key not in self.progress and len(self.progress) >= 7000:
            self.limits["timeline"] += 1
            return
        previous = self.progress.get(key)
        if not previous or previous["utc"] <= stamp:
            self.progress[key] = {"kind": kind, **row}

    def output(self):
        return {
            "service_signals": self.groups,
            "provider_requests": self.requests,
            "progress_5min_utc": self.progress,
            "limits": dict(self.limits),
        }
