"""Collect only validated, pilot-scoped Teams events. Never copy arbitrary log tails."""
from collections import Counter, defaultdict
import json
import re
import threading

import archive_events
import chat_trace
import incident
import stalls
from urllib.parse import unquote

active = None
LIMIT = 32 * 1024 * 1024
EVENT = re.compile(r"\b(chat_source_movement|chat_source_exclusion|chat_capture_failure|chat_turn_phases|"
                   r"chat_publish_validated|chat_pace_wait|chat_graph_retry|chat_delta_resume_failed|"
                   r"chat_delta_start_failed|chat_export_fallback_sweep_failed|chat_list_done_stamp_failed)\s")
SNAP = re.compile(r"(?<!\S)snapshot(?:_id)?=([0-9a-f-]{8,36})(?=\s|$)")
NUMERIC = set(("items seconds retry only_first only_second changed observations status http_status "
               "lookup_status attempt retry_after wait_s ms chats captured list_s delta_s link_s capture_s final_list_s finish_s").split())
STAGES = set(("metadata download content resume batch legacy_single legacy_download rejected failed "
              "resolved metadata_only metadata_resolved unresolved fetch_finished unreadable").split())


def project(body, hide_paths):
    obj = json.loads(body)
    if not isinstance(obj, dict) or obj.get("stage") not in STAGES:
        raise ValueError
    sid = obj["snapshot"]
    if not incident.UUID.fullmatch(sid) or not re.fullmatch("[0-9a-f]{32}", obj["trace_id"]):
        raise ValueError
    if type(obj["seq"]) is not int or not 0 < obj["seq"] < 2**31:
        raise ValueError
    row = {k: obj[k] for k in ("trace_id", "seq", "stage")}
    if type(obj.get("status")) is int and 100 <= obj["status"] < 600:
        row["status"] = obj["status"]
    for key in ("source_sha256", "share_input_sha256", "path_sha256", "message_hash", "chat_hash"):
        if re.fullmatch("[a-f0-9]{64}", obj.get(key) or ""):
            row[key] = obj[key]
    for key in ("code", "rule", "target", "retry_after", "attachment_id"):
        if chat_trace.label(obj.get(key)):
            row[key] = obj[key]
    if chat_trace.label(obj.get("request_id")):
        row["request_id"] = incident.anonymous(obj["request_id"]) if incident.MASK else obj["request_id"]
    host = chat_trace.label(obj.get("host"))
    path = obj.get("path")
    if host == "graph.microsoft.com" and isinstance(path, str) and len(path) <= 4096:
        direct = re.fullmatch(r"/(?:(?:v1\.0|beta)/)?chats/([^/?#]+)/messages/?", path)
        if direct:
            row["route"] = "chats/messages"
            row["chat_hash"] = chat_trace.digest(unquote(direct[1]))
        elif re.fullmatch(r"/(?:(?:v1\.0|beta)/)?users/[^/?#]+/chats/getAllMessages(?:/delta)?/?", path):
            row["route"] = "users/chats/getAllMessages"
    if incident.INCLUDE_HOSTS and host:
        row["host"] = host
    if not hide_paths and incident.INCLUDE_HOSTS:
        for key in ("source_url", "share_input"):
            safe = chat_trace.safe_link(obj.get(key))
            if safe:
                row[key] = safe
        path = obj.get("path")
        if isinstance(path, str) and path.startswith("/"):
            if row.get("route") == "chats/messages":
                row["path"] = re.sub(r"(/chats/)[^/]+", r"\1[chat]", path)
            elif row.get("route") == "users/chats/getAllMessages":
                row["path"] = re.sub(r"(/users/)[^/]+", r"\1[user]", path)
            else:
                row["path"] = chat_trace.request_path(host, path)
    return sid, row


def summary(text):
    event = EVENT.search(text)
    if not event:
        return None
    fields = text[event.end():]
    ids = SNAP.findall(fields)
    if len(ids) != 1 or not incident.UUID.fullmatch(ids[0]):
        return None
    row = {"stage": event[1]}
    for name, val in re.findall(r"(?<!\S)([a-z_]+)=([^\s]+)", fields):
        if name in NUMERIC and re.fullmatch(r"\d{1,16}(?:\.\d{1,6})?", val):
            row[name] = float(val) if "." in val else int(val)
        elif name in {"phase", "code", "error", "outcome", "endpoint", "service", "lookup_stage", "rejection_rule", "target_stage"}:
            row[name] = chat_trace.label(val)
        elif name == "status" and val == "transport":
            row[name] = val
        elif name == "reason" and event[1] == "chat_source_exclusion":
            row[name] = chat_trace.label(val)
        elif name == "url_fingerprint" and re.fullmatch("[a-f0-9]{64}", val):
            row[name] = val
        elif name == "attachment_id":
            row[name] = chat_trace.label(val)
        elif name == "request_id" and incident.UUID.fullmatch(val):
            row[name] = incident.request_id(val, incident.MASK)
        elif name == "chat":
            row["chat_hash"] = chat_trace.digest(val)
    return ids[0], row


def log_projection(row):
    # A log match may explain a stall but cannot verify tenant ownership.
    # Withhold all file locators, free text, identities and non-Graph request paths.
    safe = {k:v for k,v in row.items() if k in NUMERIC or k in {
        "trace_id","seq","stage","chat_hash","message_hash","path_sha256","route"}}
    if row.get("route") in ("chats/messages","users/chats/getAllMessages"):
        for k in ("host","path"):
            if k in row:
                safe[k] = row[k]
    if row.get("code") in {"Forbidden","accessDenied","AccessDenied","InsufficientPrivileges",
                            "invalidRequest","itemNotFound","NotFound","TooManyRequests","UnknownError"}:
        safe["code"] = row["code"]
    rid = row.get("request_id")
    if rid and (incident.UUID.fullmatch(rid) or (incident.MASK and re.fullmatch("[a-f0-9]{16}", rid))):
        safe["request_id"] = rid
    wait = row.get("retry_after")
    if wait is not None and re.fullmatch(r"[0-9]{1,9}",str(wait)):
        safe["retry_after"] = int(wait)
    safe["match"] = "logs_only"
    return safe


class TeamsEvents:
    def __init__(self, ids, hide_paths):
        self.hide_paths = hide_paths
        self.bind(ids)
        self.rows = {}
        self.size = 0
        self.lock = threading.Lock()
        self.flags = Counter()
        self.dropped = Counter()   # records over the size limit, aggregated instead of lost

    def bind(self, ids):
        self.ids = ids
        self.known, self.scope = archive_events.recent(ids, "USER_CHATS")
        self.known.update({sid:tag for sid,tag in ids.items() if tag.endswith("-chats")})

    def observe(self, raw, when, source):
        # Project before retaining anything. Worker history and current/previous pods can overlap.
        is_request = chat_trace.MARKER in raw
        try:
            if is_request:
                sid, row = project(raw.split(chat_trace.MARKER, 1)[1], self.hide_paths)
                key = (sid, row["trace_id"], row["seq"])
            else:
                result = summary(raw)
                if result is None:
                    return
                sid, row = result
                key = (sid, when, chat_trace.digest(raw.rstrip()))
            if not when:
                raise ValueError
        except (TypeError, ValueError, KeyError, RecursionError, OverflowError):
            with self.lock:
                self.flags["unreadable_event"] += 1
            return
        reported = sid[:8] in stalls.REPORT and when >= stalls.START
        if reported and stalls.active is not None:
            stalls.active.note(sid, bool(row.get("route")))
        with self.lock:
            if key in self.rows:
                return
            size = len(json.dumps(row)) + 200
            # Reserve space for the six pilots even if older attachment traces are noisy.
            if self.size + size > (LIMIT if reported or stalls.active is None else LIMIT - 4*1024*1024):
                self.flags["size_limit"] += 1
                self.dropped[(sid, row.get("stage"), row.get("status"), row.get("code"), row.get("route"))] += 1
                return
            self.size += size
            self.rows[key] = (sid, when, source, row)

    def finish(self):
        refresh = "not_needed"
        if any(k[0] not in self.known for k in self.rows):
            active_ids, refresh = archive_events.recent(self.ids, "USER_CHATS")
            self.known.update(active_ids)
        fallback = {sid:stalls.REPORT[prefix][0]+"-chats"
                    for prefix,sid in (stalls.active.log_matches() if stalls.active else {}).items() if sid}
        requests, other = [], []
        traces = defaultdict(set)
        active_files = set()
        finished = set()
        for sid, when, source, row in self.rows.values():
            pilot = self.known.get(sid)
            if sid in fallback and when >= stalls.START:
                pilot = fallback[sid]
                row = log_projection(row)
            elif not pilot:
                self.flags["unverified_or_out_of_scope"] += 1
                continue
            row.update(pilot=pilot, snapshot=incident.anonymous(sid), utc=when, source=source)
            if "trace_id" in row:
                requests.append(row)
                tid = row["trace_id"]
                traces[tid].add(row["seq"])
                if row.get("attachment_id") or row.get("source_sha256"):
                    active_files.add(tid)
                if row["stage"] in {"failed", "resolved", "metadata_only", "metadata_resolved",
                                   "unresolved", "fetch_finished"}:
                    finished.add(tid)
            else:
                other.append(row)
        for seq in traces.values():
            if max(seq) != len(seq):
                self.flags["missing_steps"] += 1
        if active_files - finished:
            self.flags["missing_outcome"] += len(active_files - finished)
        requests.sort(key=lambda x:(x["trace_id"], x["seq"]))
        dropped = Counter()
        for (sid, stage, status, code, route), n in self.dropped.items():
            pilot = self.known.get(sid) or fallback.get(sid)
            dropped[(pilot or "out_of_scope", stage, status, code if isinstance(code, str) and code.isalnum() else None,
                     route)] += n
        aggregate = [{"pilot": k[0], "stage": k[1], "status": k[2], "code": k[3], "route": k[4], "records": n}
                     for k, n in dropped.most_common(1000)]
        return dict(scope=self.scope, refresh=refresh, flags=dict(self.flags), traces=len(traces),
                    over_size_limit={"records": sum(self.dropped.values()), "kept_as_counts": aggregate,
                                     "note": "records past the 32 MiB limit are counted here by pilot/stage/status/code/route "
                                             "instead of kept one by one"},
                    paths_masked=self.hide_paths or not incident.INCLUDE_HOSTS,
                    requests=requests, events=other)
