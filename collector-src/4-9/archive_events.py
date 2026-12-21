"""Project the new archive worker events. Never export raw log lines or SQL parameters."""

import hashlib
import json
import re
import threading
from collections import Counter, defaultdict

import incident

MARKER = "[ARCHIVE] archive_"
LIMIT = 32 * 1024 * 1024
LABEL = re.compile(r"[A-Za-z0-9_#.:=-]{1,128}")
RUN = re.compile(
    r"snapshot_id=([a-f0-9-]{36}) phase=(\w{1,64}) pid=(-|\d{1,10}) operation=(\d{1,24}) sql_id=([a-f0-9]{24}) (.*)",
    re.ASCII,
)
SQL = re.compile(r"part=(\d{1,2})/(\d{1,2}) truncated=(True|False) sql=(.{1,2000})")
TIMING = re.compile(r"outcome=(running|failed|finished) elapsed_ms=(\d{1,15}) sqlstate=(-|[A-Z0-9]{5})")
WAIT = re.compile(
    r"wait_type=(\w{1,64}) event=(\w{1,90}) blockers=\[((?:\d{1,10}(?:, \d{1,10}){0,7})?)\]", re.ASCII
)
NOTE = re.compile(
    r"snapshot_id=([a-f0-9-]{36}) (?:generation=([a-f0-9-]{36}) missing=(\d{1,12})|expected=(\d{1,12}) error=(\w{1,96})|phase=(\w{1,64}) error=(\w{1,96}))",
    re.ASCII,
)
LABELS = """stage scope parent_scope phase folder_id_hash state gap mailbox_route_hash response_route_hash
code delta_outcome delta_reason metadata_phase metadata_code folder_type odata_type well_known_name
parent_id_hash error_type""".split()
COUNTS = """folder_id_length declared observed pages restarts attempts missing_reads http_status
delta_status delta_attempts original_observed original_count refreshed_count final_count
metadata_status child_count item_count""".split()


def recent(ids, kind="USER_ARCHIVE"):
    """Revalidate pilot ownership and read the newest 128 snapshot keys per resource."""
    if kind not in ("USER_ARCHIVE", "USER_CHATS"):
        raise ValueError("unexpected resource type")
    if not ids or not incident.UUID.fullmatch(incident.TENANT or ""):
        return {}, "no_report_anchor"
    values = ",".join(
        f"('{sid}'::uuid,'{tag[0]}')"
        for sid, tag in ids.items()
        if tag in incident.SAFE_TAGS
        and incident.UUID.fullmatch(sid)
        and tag.endswith(("-archive", "-chats"))
    )
    if not values:
        return {}, "no_report_anchor"
    result = incident.select(
        f"""WITH anchor(id,pilot) AS (VALUES {values}),
    owners AS (SELECT DISTINCT a.pilot, r.id, r.parent_resource_id, r.tenant_id
       FROM anchor a JOIN snapshots s ON s.id=a.id JOIN resources r ON r.id=s.resource_id
       WHERE r.tenant_id='{incident.TENANT}'::uuid AND r.type::text IN ('USER_ARCHIVE','USER_CHATS')),
    candidates AS (
       SELECT DISTINCT o.pilot,r.id FROM owners o JOIN resources r ON r.tenant_id=o.tenant_id
         AND (r.id=o.id OR r.parent_resource_id=o.parent_resource_id)
       WHERE r.type::text='{kind}')
    SELECT c.pilot, newest.id FROM candidates c CROSS JOIN LATERAL
      (SELECT s.id FROM snapshots s WHERE s.resource_id=c.id
        AND s.created_at>=TIMESTAMP '2026-12-13' ORDER BY s.created_at DESC LIMIT 128) newest""",
        private=True,
    )
    matches = defaultdict(set)
    for row in result["rows"]:
        if incident.UUID.fullmatch(row["id"]) and row["pilot"] in list("ABCDEF"):
            matches[row["id"]].add(row["pilot"])
    return {
        sid: next(iter(tags)) + ("-archive" if kind == "USER_ARCHIVE" else "-chats") for sid, tags in matches.items() if len(tags) == 1
    }, result["status"]


def folder(raw, mask):
    x = json.loads(raw)
    if not isinstance(x, dict) or x.get("stage") not in (
        "post_repair",
        "enumeration",
        "listing_shortfall",
    ):
        raise ValueError
    if not re.fullmatch("[a-f0-9]{64}", x["scope"]):
        raise ValueError
    out = {}
    for key in LABELS:
        val = x.get(key)
        out[key] = val if isinstance(val, str) and LABEL.fullmatch(val) else None
    for key in COUNTS:
        val = x.get(key)
        out[key] = val if type(val) is int and abs(val) < 2**63 else None
    for key in ("path_truncated", "terminal", "explicit_route", "hidden", "stable"):
        val = x.get(key)
        out[key] = val if type(val) is bool else None
    for key in ("request_id", "metadata_request_id"):
        val = x.get(key)
        if isinstance(val, str) and LABEL.fullmatch(val):
            out[key] = incident.anonymous(val) if incident.MASK else val
    if isinstance(x.get("generation"), str) and incident.UUID.fullmatch(x["generation"]):
        out["generation"] = incident.anonymous(x["generation"])
    path = x.get("path")
    if isinstance(path, str):
        out["path_key"] = incident.anonymous(path)
        private = re.search(r"(?i)://|(?:token|sig|key|auth|password|secret)=|bearer\s", path)
        out["path"] = "[withheld]" if mask or private else path[:384]
    if isinstance(x.get("validation"), str) and re.fullmatch(
        r"[A-Za-z0-9_., ()/-]{1,200}", x["validation"]
    ):
        out["validation"] = x["validation"]
    return x["snapshot_id"], out


def template(parts, sql_id):
    """Verify all bytes before exporting a template. Do not publish a partial statement."""
    total = parts[0][1]
    chunks = {i: chunk for i, n, cut, chunk in parts}
    if any(cut or n != total or chunks[i] != chunk for i, n, cut, chunk in parts):
        return "truncated_or_conflicting", None
    if sorted(chunks) != list(range(1, total + 1)):
        return "missing_parts", None
    sql = "".join(chunks[i] for i in sorted(chunks))
    if hashlib.sha256(sql.encode()).hexdigest()[:24] != sql_id:
        return "hash_mismatch", None
    if sql == "<template unavailable>":
        return "worker_withheld", None
    if not re.match(
        r"(?i)^(select|insert|update|delete|with|set|analyze|show|savepoint|release|rollback)\b",
        sql.lstrip(" ("),
    ):
        return "unsafe_shape", None
    if (
        not sql.isascii()
        or not sql.isprintable()
        or re.search(
            r"""(?i)['";@\\]|--|/\*|\*/|\$\w*\$|://|\b(?:bearer|password|secret|credentials|access_token)\b""",
            sql,
        )
    ):
        return "unsafe_shape", None
    return "verified", sql


class ArchiveEvents:
    def __init__(self, ids, mask=False):
        self.mask = mask
        self.bind(ids)
        self.lock = threading.Lock()
        self.raw = []
        self.bytes = 0
        self.flags = Counter()

    def bind(self, ids):
        self.ids = ids
        self.known, self.status = recent(ids)
        self.anchors = {sid: tag for sid, tag in ids.items() if tag.endswith("-archive")}

    def observe(self, line, when, source):
        if MARKER not in line:
            return
        prefix, _, body = line.rstrip("\r\n").partition(MARKER)
        if not when or not re.search(r"(?:^|\s)shared\.archive_(?:diagnostics|capture)\s+$", prefix):
            with self.lock:
                self.flags["unrecognized_worker_format"] += 1
            return
        with self.lock:
            size = len(body.encode("utf8"))
            if size > 16384 or self.bytes + size > LIMIT or len(self.raw) >= 50000:
                self.flags["worker_evidence_limit"] += 1
                return
            self.bytes += size
            self.raw.append((body, when, source))

    def parse(self, body):
        kind, _, raw = body.partition(" ")
        if kind == "folder_gap":
            sid, row = folder(raw, self.mask)
            return sid, kind, row
        if kind in ("membership_gap", "folder_diagnostics_incomplete", "sql_trace_unavailable"):
            sid, gen, count, expected, err, phase, trace = NOTE.fullmatch(raw).groups()
            return (
                sid,
                kind,
                dict(
                    generation=incident.anonymous(gen) if gen else None,
                    missing=count,
                    expected=expected,
                    error=err or trace,
                    phase=phase,
                ),
            )
        sid, phase, pid, op, key, detail = RUN.fullmatch(raw).groups()
        row = dict(phase=phase, pid=None if pid == "-" else int(pid), operation=op, sql_id=key)
        if kind == "sql":
            outcome, ms, state = TIMING.fullmatch(detail).groups()
            row.update(outcome=outcome, elapsed_ms=int(ms), sqlstate=None if state == "-" else state)
        elif kind == "sql_wait":
            wt, event, pids = WAIT.fullmatch(detail).groups()
            row.update(wait_type=wt, event=event, blockers=[int(pid) for pid in pids.split(", ") if pid])
        elif kind == "sql_template":
            i, n, cut, text = SQL.fullmatch(detail).groups()
            if not 1 <= int(i) <= int(n) <= 16:
                raise ValueError
            row["part"] = (int(i), int(n), cut == "True", text)
        elif kind == "sql_probe_unavailable" and re.fullmatch(r"reason=[A-Za-z_0-9]{1,96}", detail):
            row["error"] = detail[7:]
        else:
            raise ValueError
        return sid, kind, row

    def finish(self):
        parsed = []
        for body, when, source in self.raw:
            try:
                sid, kind, row = self.parse(body)
                if not incident.UUID.fullmatch(sid):
                    raise ValueError
                parsed.append((sid, kind, row, when, source))
            except (AttributeError, TypeError, ValueError, KeyError, RecursionError, OverflowError):
                self.flags["unreadable_event"] += 1
        # A new backup may have started between observations. Use the original budget and permissions.
        refresh = "not_needed"
        if any(sid not in self.known and sid not in self.anchors for sid, *_ in parsed):
            latest, refresh = recent(self.ids)
            self.known.update(latest)
        self.known.update(self.anchors)
        folders, other, operations, templates = [], [], {}, {}
        parts = defaultdict(list)
        for sid, kind, row, when, source in parsed:
            if sid not in self.known:
                self.flags["unverified_or_out_of_scope"] += 1
                continue
            base = dict(pilot=self.known[sid], snapshot=incident.anonymous(sid))
            if "operation" not in row:
                (folders if kind == "folder_gap" else other).append(
                    dict(**base, kind=kind, utc=when, source=source, **row)
                )
                continue
            common = {k: row.pop(k) for k in ("phase", "pid", "operation", "sql_id")}
            key = (sid, *common.values())
            entry = operations.setdefault(key, dict(**base, **common, events=[]))
            if "part" in row:
                parts[key].append(row.pop("part"))
            else:
                entry["events"].append(dict(utc=when, source=source, kind=kind, **row))
        for key, entry in operations.items():
            sql_id = entry["sql_id"]
            fragments = parts.get(key)
            status, sql = template(fragments, sql_id) if fragments else ("missing_template", None)
            entry["template_status"] = status
            if sql:
                templates[sql_id] = sql
            else:
                self.flags[status] += 1
            if not any(e["kind"] == "sql" for e in entry["events"]):
                self.flags["missing_timing"] += 1
        if not folders and not other and not operations:
            self.flags["no_matching_archive_events"] += 1
        return dict(
            scope=self.status,
            scope_refresh=refresh,
            folder_events=folders,
            sql_operations=list(operations.values()),
            sql_templates=templates,
            diagnostics=other,
            flags=dict(self.flags),
        )


active = None
