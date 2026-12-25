"""Archive evidence only. No SQL parameters, provider bodies, tokens or content."""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import time

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession

from shared import provider_error
from shared.db_retry import first_db_sqlstate

logger = logging.getLogger(__name__)
_PROBES = set()


def _label(value):
    if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_#.:=-]{1,128}", value):
        return value
    return None


def _fingerprint(value):
    return hashlib.sha256(str(value).encode()).hexdigest()[:24] if value else None


def folder_shape(folder):
    """Persist only the Graph properties relevant to folder reconciliation."""
    fields = {"folder_type": "type", "odata_type": "@odata.type", "well_known_name": "wellKnownName"}
    shape = {key: _label(folder.get(field)) for key, field in fields.items()}
    for key, field in (("child_count", "childFolderCount"), ("item_count", "totalItemCount")):
        value = folder.get(field)
        shape[key] = value if type(value) is int else None
    hidden = folder.get("isHidden")
    shape.update(hidden=hidden if type(hidden) is bool else None,
                 parent_id_hash=_fingerprint(folder.get("parentFolderId")))
    return shape


def _path_label(row):
    path = row.display_path or ""
    # Display names are tenant data. Omit URL-like paths and opaque ID fallbacks.
    if re.search(r"(?i)https?://|(?:token|sig|key|auth)=", path):
        return "[link omitted]"
    if row.folder_id and path.endswith("/" + row.folder_id):
        return path[:-len(row.folder_id)] + "[unnamed]"
    return path


def folder_gap(row, stage, recorded_as=None):
    """Keep the same folder path as the admin report, encoded on one line. ``recorded_as``: the
    archive_provider_gaps kind the run records this folder under instead of failing it."""
    info = folder_facts(row, stage, recorded_as)
    level = logging.INFO if stage == "listing_shortfall" else logging.WARNING
    logger.log(level, "[ARCHIVE] archive_folder_gap %s", json.dumps(info, ensure_ascii=True, separators=(",", ":")))


def folder_facts(row, stage, recorded_as=None):
    """One folder scope's evidence: counts, every read's status and Graph codes, the count re-read's
    rejecting check, the delta answer, routes (hashed) and folder shape. ``path`` is the display path."""
    evidence = row.evidence or {}
    counts = evidence.get("count_reconciliation") or {}
    error = evidence.get("error") or {}
    delta = evidence.get("delta_repair") or {}
    tracked, proof = evidence.get("tracked") or {}, evidence.get("proof") or {}
    path = _path_label(row)
    info = {
        "snapshot_id": str(row.snapshot_id),
        "generation": str(row.capture_generation),
        "stage": stage,
        "scope": row.scope_key,
        "parent_scope": row.parent_scope_key,
        "phase": row.phase,
        "folder_id_hash": _fingerprint(row.folder_id),
        "folder_id_length": len(row.folder_id or ""),
        "path": path[:384],
        "path_truncated": len(path) > 384,
        "state": row.state,
        "gap": _label(row.gap_kind) or "count_reconciliation_pending",
        "mailbox_route_hash": _fingerprint(row.base_url),
        "explicit_route": evidence.get("explicit_route"),
        "response_route_hash": _fingerprint(evidence.get("response_base")),
        "declared": row.declared_count,
        "observed": row.observed_count,
        "terminal": row.terminal_page,
        "pages": row.page_ordinal,
        "restarts": row.restart_count,
        "attempts": row.logical_attempts,
        "missing_reads": evidence.get("missing_reads", 0),
        "http_status": error.get("status"),
        "code": _label(error.get("code")),
        "inner_code": _label(error.get("inner_code")),
        "request_id": _label(error.get("request_id")),
        "delta_status": delta.get("status"),
        "delta_code": _label(delta.get("code")),
        "delta_attempts": delta.get("attempts"),
        "delta_outcome": _label(delta.get("outcome")),
        "delta_reason": _label(delta.get("reason")),
        "tracked_outcome": _label(tracked.get("outcome")),
        "tracked_reason": _label(tracked.get("reason")),
        "tracked_status": tracked.get("status"),
        "tracked_named": tracked.get("named"),
        "proof_counted": proof.get("counted"),
        "proof_named": proof.get("again"),
    }
    info.update({name: counts.get(name) for name in (
        "original_observed", "original_count", "refreshed_count", "final_count",
        "metadata_status", "metadata_phase", "metadata_code", "metadata_inner_code", "metadata_request_id",
        "metadata_error_type", "metadata_validation", "stable")})
    info.update(evidence.get("folder_shape") or {})
    info["error_type"] = _label(error.get("type"))
    if recorded_as:
        info["recorded_as"] = _label(recorded_as)
    # Local validation errors are fixed diagnostic strings. Provider exception
    # messages can contain signed URLs, payloads and mailbox addresses.
    message = error.get("message")
    if info["error_type"] in ("ArchivePageError", "ArchiveLocationCap") and isinstance(message, str):
        if re.fullmatch(r"[A-Za-z0-9_., ()/-]{1,200}", message):
            info["validation"] = message
    return info


def stored_folder_facts(row, recorded_as=None):
    """folder_facts for snapshots.extra_data.archive_folder_diagnostics: no display path or snapshot ids;
    the folder's depth, and whether the mailbox Microsoft named for it (parentMailboxUrl) differs from the
    route of the listing that returned it."""
    info = folder_facts(row, "final", recorded_as)
    path = row.display_path or ""
    request = (row.evidence or {}).get("request_base")
    info = {k: v for k, v in info.items() if k not in ("path", "path_truncated", "snapshot_id", "generation", "stage")
            and v is not None}
    held = row.evidence or {}
    info.update(provider_error.ref(next((part[provider_error.REF] for name in ("error", "count_reconciliation", "delta_repair")
                                         if (part := held.get(name) or {}).get(provider_error.REF)), None)))
    info.update(depth=path.count("/"), parent_route_differs=bool(request) and request != row.base_url)
    return info


def _template(context):
    # Use the compiled template BEFORE parameter expansion, even for bulk writes.
    # Never fall back to driver SQL, exception strings or repr(parameters).
    raw = getattr(getattr(context, "compiled", None), "string", None)
    if not raw or re.search(r"\$\w*\$|/\*|--|\\", raw):
        return "<template unavailable>"
    masked = re.sub(r"""(?:'[^']*'|"[^"]*")""", "?", raw)
    if "'" in masked or '"' in masked:
        return "<template unavailable>"
    return " ".join(masked.split())


async def _sample_wait(engine, attempt):
    """One bounded read of this backend only. Never wait on it in the worker."""
    try:
        async with asyncio.timeout(1), engine.connect() as probe:
            if attempt.finished:
                return
            result = await probe.execute(text("""
                SELECT wait_event_type, wait_event, (pg_blocking_pids(pid))[1:8] AS blockers
                  FROM pg_stat_activity WHERE pid=:pid AND datname=current_database()
                   AND usename=current_user AND state='active'
            """), {"pid": attempt.pid})
            row = result.mappings().first()
            if row and not attempt.finished:
                logger.warning("[ARCHIVE] archive_sql_wait %s wait_type=%s event=%s blockers=%s",
                               attempt.identity, row["wait_event_type"], row["wait_event"], row["blockers"])
    except Exception as exc:
        logger.info("[ARCHIVE] archive_sql_probe_unavailable %s reason=%s", attempt.identity, type(exc).__name__)


class _Statement:
    def __init__(self, context, label, engine, pid, threshold):
        self.context = context
        self.identity = f"{label} operation={time.monotonic_ns()}"
        self.engine = engine
        self.pid = pid
        self.started = time.monotonic()
        self.finished = self.reported = False
        self.timer = asyncio.get_running_loop().call_later(threshold, self.running)

    def report(self, outcome, state=None):
        elapsed = round((time.monotonic() - self.started) * 1000)
        if not self.reported:
            sql = _template(self.context)
            fingerprint = hashlib.sha256(sql.encode()).hexdigest()[:24]
            self.identity += f" sql_id={fingerprint}"
            self.reported = True
            # Split long statements so container log framing cannot hide the end.
            chunks = [sql[i:i+2000] for i in range(0, min(len(sql), 32000), 2000)]
            for index, chunk in enumerate(chunks, 1):
                logger.warning("[ARCHIVE] archive_sql_template %s part=%d/%d truncated=%s sql=%s",
                               self.identity, index, len(chunks), len(sql) > 32000, chunk)
        logger.warning("[ARCHIVE] archive_sql %s outcome=%s elapsed_ms=%s sqlstate=%s",
                       self.identity, outcome, elapsed, state or "-")

    def running(self):
        if self.finished:
            return
        self.report("running")
        if self.pid and not _PROBES:
            task = asyncio.create_task(_sample_wait(self.engine, self))
            _PROBES.add(task)
            task.add_done_callback(_PROBES.discard)

    def finish(self, error=None):
        self.timer.cancel()
        self.finished = True
        self.context._archive_statement = None
        if error is not None or self.reported:
            self.report("failed" if error is not None else "finished", first_db_sqlstate(error))


def _failed(error):
    attempt = getattr(error.execution_context, "_archive_statement", None)
    if attempt is not None:
        attempt.finish(error.original_exception)


def _after(conn, cursor, statement, parameters, context, executemany):
    attempt = getattr(context, "_archive_statement", None)
    if attempt is not None:
        attempt.finish()


async def trace_sql(db, snapshot_id, phase, *, settings_result=None):
    """Scope the trace to this archive transaction. It cannot decide backup success."""
    if not isinstance(db, AsyncSession):
        return
    try:
        pid = settings_result.one()[1] if settings_result is not None else None
        await _install(db, snapshot_id, phase, pid)
    except Exception as exc:
        logger.warning("[ARCHIVE] archive_sql_trace_unavailable snapshot_id=%s phase=%s error=%s",
                       snapshot_id, phase, type(exc).__name__)


async def _install(db, snapshot_id, phase, pid):
    connection = await db.connection()
    conn = connection.sync_connection
    if getattr(conn, "_archive_trace", False):
        return
    try:
        threshold = float(os.getenv("ARCHIVE_SQL_WARN_S", "30"))
    except ValueError:
        threshold = 30
    if threshold <= 0:
        return
    label = f"snapshot_id={snapshot_id} phase={phase} pid={pid or '-'}"
    engine = connection.engine

    def start(_conn, _cursor, _statement, _params, context, _many):
        context._archive_statement = _Statement(context, label, engine, pid, threshold)

    if not event.contains(conn.engine, "handle_error", _failed):
        event.listen(conn.engine, "handle_error", _failed)
    event.listen(conn, "before_cursor_execute", start)
    event.listen(conn, "after_cursor_execute", _after)
    conn._archive_trace = True


def graph_error(error):
    """HTTP status, Graph error code, inner code and request id of a provider failure. An httpx error's
    body is parsed for the codes (an HTTPStatusError carries none itself); never the message."""
    from shared.provider_read import ProviderReadError
    response = getattr(error, "response", None)
    parsed = error
    if not isinstance(error, ProviderReadError) and response is not None:
        try:
            parsed = ProviderReadError.from_response(response, "archive")
        except Exception:
            parsed = error
    status = getattr(error, "status_code", None) or getattr(response, "status_code", None)
    headers = getattr(response, "headers", None) or {}
    return {"status": status if isinstance(status, int) else None,
            "code": _label(getattr(parsed, "code", None)), "inner_code": _label(getattr(parsed, "inner_code", None)),
            "request_id": _label(getattr(error, "request_id", None) or headers.get("request-id")
                                 or headers.get("SPRequestGuid"))}


def provider_details(error):
    """A failed folder count re-read: Microsoft's codes, or which local check rejected the answer."""
    details = graph_error(error)
    message = str(error)
    return {"metadata_code": details["code"], "metadata_inner_code": details["inner_code"],
            "metadata_request_id": details["request_id"], "metadata_error_type": _label(type(error).__name__),
            "metadata_validation": message if type(error).__name__ == "ArchivePageError"
            and re.fullmatch(r"[A-Za-z0-9_., ()/-]{1,200}", message) else None}
