"""Scoped, read-only PostgreSQL server log access with the operator's existing grants."""

import csv
import datetime as dt
import io
import json
import re
import time
import zlib
from collections import Counter

import db_read
import incident
import log_evidence
import workers

CHUNK = 512 * 1024
LIMIT = 32 * 1024 * 1024
LINE = 262144
FILE_COUNT = 24
REPORT = int(dt.datetime(2026, 12, 15, 14, 28, tzinfo=dt.timezone.utc).timestamp())
# Only ordinary PostgreSQL log basenames. No external path, command, or arbitrary file parameter.
LOGNAME = re.compile(
    r"(?:postgres(?:ql)?|pgsql|pg_log)(?:[-_.][a-zA-Z0-9_-]+(?:[.][a-zA-Z0-9_-]+)*)?\.(?:csv|log|json|jsonlog)(?:\.[0-9]+)?(?:\.gz)?",
    re.I,
)
STAMP = re.compile(
    r"^(20\d\d-\d\d-\d\d[ T]\d\d:\d\d:\d\d(?:\.\d{1,9})?)(?: ?(Z|UTC|GMT|[+-]\d\d(?::?\d\d)?))?(?=\s|$)"
)
READERS = {
    "binary4": ("pg_read_binary_file", True),
    "binary3": ("pg_read_binary_file", False),
    "text4": ("pg_read_file", True),
    "text3": ("pg_read_file", False),
}
DB_SCOPE = """pg_catalog.current_setting('log_directory') ~ '^/?[A-Za-z0-9_][A-Za-z0-9_./-]*$'
    AND pg_catalog.current_setting('log_directory') !~ '(^|/)[.][.]?(/|$)'"""


def grant(fn):
    return (
        "pg_catalog.has_function_privilege(pg_catalog.to_regprocedure('pg_catalog." + fn + "'),'EXECUTE')"
    )


ACCESS = "SELECT " + ", ".join(
    [
        grant("pg_ls_logdir()") + " AS can_list",
        grant("pg_current_logfile(text)") + " AS can_current",
        "pg_catalog.current_setting('logging_collector')='on' AS collecting",
        "pg_catalog.current_setting('log_timezone') IN ('GMT','UTC','Etc/UTC') AS utc_zone",
        "coalesce((SELECT ("
        + DB_SCOPE.replace("pg_catalog.current_setting('log_directory')", "setting")
        + ") FROM pg_catalog.pg_settings WHERE name='log_directory'),false) AS scoped",
        *[
            grant(fn + "(text,bigint,bigint" + (",boolean" if four else "") + ")") + " AS " + kind
            for kind, (fn, four) in READERS.items()
        ],
    ]
)


def inventory(listed):
    # Prioritize rotations spanning the incident, then newer and earlier ones.
    if listed:
        base = """SELECT name,size,extract(epoch from modification)::bigint AS modified
            FROM pg_catalog.pg_ls_logdir() WHERE modification >= TIMESTAMPTZ '2026-12-14 20:00Z' AND size>0"""
    else:
        # An existing grant on the active log need not include directory listing.
        base = """SELECT substring(path from length(current_setting('log_directory'))+2) AS name,
          NULL::bigint AS size, NULL::bigint AS modified
          FROM (SELECT pg_catalog.pg_current_logfile(dest) AS path
              FROM unnest(ARRAY['jsonlog','csvlog','stderr']) AS x(dest)
              WHERE dest = ANY(regexp_split_to_array(current_setting('log_destination'),', *'))) current_logs
          WHERE left(path,length(current_setting('log_directory'))+1)=current_setting('log_directory')||'/'"""
    return incident.select(
        "SELECT name,size,modified FROM ("
        + base
        + ") f WHERE name ~* '^(postgres|pgsql|pg_log)' ORDER BY abs(modified-"
        + str(REPORT)
        + "), name LIMIT 101",
        private=True,
    )


def read_part(kind, name, offset, length):
    if (
        len(name) > 180
        or not LOGNAME.fullmatch(name)
        or not (0 <= offset < 2**63 and 0 < length <= CHUNK)
    ):
        raise ValueError("invalid log slice")
    fn, four = READERS[kind]
    path = "pg_catalog.current_setting('log_directory') || '/" + name + "'"
    call = f"pg_catalog.{fn}({path},{int(offset)}::bigint,{int(length)}::bigint" + (
        ",true)" if four else ")"
    )
    if kind.startswith("text"):
        call = "pg_catalog.convert_to(" + call + ",'UTF8')"
    q = "SELECT pg_catalog.encode(" + call + ",'hex') WHERE " + DB_SCOPE
    raw, state = db_read.pg(incident.transaction(q, 5), 7)
    if state != "ok":
        return None, state
    if not raw.strip():
        return b"", "ok"
    try:
        return bytes.fromhex(raw.decode("ascii").strip()), "ok"
    except (ValueError, UnicodeError):
        return None, "invalid_log_response"


def stamp(value, utc_zone):
    m = STAMP.match(value or "")
    if not m:
        return None
    suffix = m[2]
    if suffix in ("Z", "UTC", "GMT") or (not suffix and utc_zone):
        suffix = "+00:00"
    if not suffix:
        return None
    if len(suffix) == 3:
        suffix += ":00"
    if len(suffix) == 5:
        suffix = suffix[:3] + ":" + suffix[3:]
    try:
        return int(dt.datetime.fromisoformat(re.sub(r"(\.\d{6})\d+", r"\1", m[1]) + suffix).timestamp())
    except (ValueError, OverflowError):
        return None


def records(buf, fmt, zone, flags):
    """Normalize native PostgreSQL JSON/CSV and timestamped text for the same redactor as CNPG."""
    stream = io.StringIO(buf.decode("utf-8", "replace"), newline="")
    if fmt == "csv":
        try:
            for row in csv.reader(stream, strict=True):
                if len(row) < 20 or sum(map(len, row)) > LINE:
                    flags["unparsed_or_large"] += 1
                    continue
                if row[2] != "tmvault_prod":
                    continue
                rec = dict(
                    database_name=row[2],
                    process_id=row[3],
                    sql_state_code=row[12],
                    message=row[13],
                    detail=row[14],
                    context=row[18],
                    statement=row[19],
                    application_name=row[22] if len(row) > 22 else "",
                    query_id=row[25] if len(row) > 25 else None,
                )
                yield stamp(row[0], zone), json.dumps(rec, ensure_ascii=False)
        except csv.Error:
            flags["incomplete_csv"] += 1
        return
    pending = None
    for line in stream:
        if len(line) > LINE:
            flags["oversize_lines"] += 1
            pending = None
            continue
        if line.startswith("{"):
            if pending:
                yield tuple(pending)
                pending = None
            try:
                data = json.loads(line)
                rec = data.get("record") or data
                when = rec.get("timestamp") or rec.get("log_time") or data.get("ts")
                yield stamp(when, zone), line
            except (ValueError, AttributeError, TypeError, RecursionError):
                flags["unparsed_json"] += 1
            continue
        if pending and line.startswith(("\t", " ")):
            if len(pending[1]) + len(line) <= LINE:
                pending[1] += line
            else:
                flags["oversize_lines"] += 1
            continue
        if pending:
            yield tuple(pending)
        pending = [stamp(line, zone), line]
    if pending:
        yield tuple(pending)


def collect(ids, end):
    """Lowest priority DB work. Shared client, timeouts, pressure checks and wall-clock budget."""
    if not ids:
        return {"status": "no_report_match"}
    access = incident.select(ACCESS, private=True)
    if not access["rows"]:
        return {"status": access["status"] if access["status"] != "ok" else "unknown_access"}
    caps = access["rows"][0]
    kind = next((key for key in READERS if caps.get(key) is True), None)
    result = {
        "status": "ok",
        "logging_collector": caps["collecting"],
        "can_list": caps["can_list"],
        "can_read": bool(kind),
        "can_current": caps["can_current"],
        "files": [],
        "bytes_read": 0,
        "expanded_bytes": 0,
    }
    if not kind or not (caps["can_list"] or caps["can_current"]):
        return dict(result, status="permission_unavailable")
    if not caps["scoped"]:
        return dict(result, status="unsupported_log_directory")
    if not caps["can_list"] and not caps["collecting"]:
        return dict(result, status="no_current_log")
    metadata = inventory(caps["can_list"])
    if metadata["status"] != "ok":
        return dict(result, status=metadata["status"])
    files = [f for f in metadata["rows"] if len(f["name"]) <= 180 and LOGNAME.fullmatch(f["name"])]
    flags = Counter()
    if not caps["can_list"]:
        flags["active_files_only"] += 1
    if len(files) != len(metadata["rows"]):
        flags["unsupported_names"] += len(metadata["rows"]) - len(files)
    if len(files) > FILE_COUNT:
        flags["file_limit"] += 1
    result["matched_files"] = len(files)
    if not files:
        return dict(result, status="no_matching_files", limits=dict(flags))
    deadline = time.monotonic() + 35

    def lines():
        for f in files[:FILE_COUNT]:
            name, size = f["name"], f["size"]
            gz = name.endswith(".gz")
            fmt = "csv" if ".csv" in name else "json" if ".json" in name else "text"
            item = {"format": fmt, "compressed": gz, "bytes": 0, "lines_in_window": 0, "status": "ok"}
            result["files"].append(item)
            remaining = LIMIT - result["bytes_read"]
            offset = 0
            if size and size > remaining and not gz:
                offset = size - remaining
                flags["older_bytes_omitted"] += 1
            data = bytearray()
            skip = offset > 0
            inflater = zlib.decompressobj(31) if gz else None
            while size is None or offset < size:
                length = min(CHUNK, LIMIT - result["bytes_read"], size - offset if size else CHUNK)
                free = LIMIT - result["expanded_bytes"]
                if length <= 0 or free <= 0 or time.monotonic() >= deadline:
                    item["status"] = "history_budget"
                    break
                block, state = read_part(kind, name, offset, length)
                if state != "ok":
                    item["status"] = state
                    break
                offset += len(block)
                item["bytes"] += len(block)
                result["bytes_read"] += len(block)
                try:
                    raw = inflater.decompress(block, free + 1) if inflater else block
                except zlib.error:
                    item["status"] = "compressed_log_error"
                    break
                data.extend(raw[:free])
                result["expanded_bytes"] += min(len(raw), free)
                if len(raw) > free:
                    item["status"] = "history_budget"
                    break
                if len(block) < length:
                    if size is not None:
                        item["status"] = "rotated_during_read"
                    break
            if inflater and (not inflater.eof or inflater.unused_data) and item["status"] == "ok":
                item["status"] = "incomplete_compressed_log"
            if skip:
                del data[: data.find(b"\n") + 1 if b"\n" in data else len(data)]
            if item["status"] != "ok":
                flags[item["status"]] += 1
                del data[data.rfind(b"\n") + 1 :]
            for when, line in records(data, fmt, caps["utc_zone"], flags):
                if when is None:
                    flags["unresolved_time"] += 1
                    continue
                if workers.START <= when < end:
                    item["lines_in_window"] += 1
                    item.setdefault("first_utc", workers.iso(when))
                    item["last_utc"] = workers.iso(when)
                    yield workers.iso(when) + " " + line
            if item["status"] in (
                "history_budget",
                "permission_denied",
                "database_budget_exhausted",
                "persistent_database_pressure",
                "persistent_connection_pressure",
                "statement_timeout",
                "client_timeout",
            ):
                break

    result["events"] = log_evidence.database_lines(lines(), ids)
    result["limits"] = dict(flags)
    if flags:
        result["status"] = "partial"
    elif not result["events"]["counts"]:
        result["status"] = "no_matching_signals"
    return result
