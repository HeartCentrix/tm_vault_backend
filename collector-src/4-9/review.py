"""Backend 731bba0 follow-up. Anchor-free state, pilot runs, pods and redacted worker log families.

Every section is independent: a denial, timeout or parser error is recorded and the rest continues.
"""

import datetime as dt
import json
import random
import re
import threading
import time
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

import chat_trace
import db_read
import incident
import knobs
import lock_evidence
import log_evidence
import stalls
import workers

NS = "itops"
active = None
MAX_WINDOW_H = 72

# --------------------------------------------------------------------------- redaction

UUID = re.compile(r"\b[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}\b")
CHAT_ID = re.compile(r"\b19:[A-Za-z0-9_.@:=-]{6,300}")
EMAIL = re.compile(r"[A-Za-z0-9._%+'-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")
URL = re.compile(r"(?i)\b(?:https?|wss?)://[^\s\"'<>\]\)]+")
IPV4 = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b")
HOST = re.compile(r"\b(?:[a-z0-9-]{1,63}\.)+(?:com|net|org|us|io|ms|de|cn|cloud|local|internal|microsoft)\b", re.I)
HEX64 = re.compile(r"\b[a-f0-9]{64}\b")
TOKEN = re.compile(r"(?<![\w/])[A-Za-z0-9+/_=-]{32,}")
FILE = re.compile(r"[^\s\"'=/]+\.(?:docx?|xlsx?|xlsm|pptx?|pdf|txt|csv|png|jpe?g|gif|bmp|heic|zip|msg|eml|pst|mp4|mov|wav|m4a|one|vsdx?|html?|xml|loop|fluid|whiteboard)\b", re.I)
PATH = re.compile(r"(?<![\w=/.:])/[^\s\"',;]+")
QUOTED = re.compile(r"\"(?:\\.|[^\"\\]){0,2000}\"|'(?:\\.|[^'\\]){0,2000}'")
NAMED = re.compile(r"(?i)\b(name|display_name|displayname|user|upn|subject|topic|file|filename|folder|folder_path|path|owner|member|email|mailbox|site|team|channel)=(\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*'|\S+)")
WORD = re.compile(r"[A-Za-z][A-Za-z0-9_'.-]*")
SAFE_WORDS = set("""HTTP HTTPS Graph GraphClient Error Warning Traceback File Task Stack None True False Retry
Retrying Failed Failure Upload Download Request Response Too Many Requests Max Open Files Exception Timeout
Timed Unauthorized Forbidden Not Found Bad Gateway Service Unavailable Internal Server Conflict Locked Gone
Precondition Accepted Created OK No Content Partial Moved Temporary Redirect Permanent Payload Large Slow Down
Connection Read Write Pool Query Canceled Cancelled Statement Lock Deadlock Operational Database Storage Archive
Chat Teams Mail Calendar Contacts OneDrive SharePoint Entra Postgres PostgreSQL SeaweedFS Wasabi Loki Redis
RabbitMQ WARN WARNING INFO ERROR DEBUG CRITICAL Coroutine Future Event Queue Semaphore Condition Running Pending
Retry-After Errno Done Cancelling Skipping Skipped Waiting Waited Exhausted Invalid Missing Unknown Unexpected Using Retried""".split())
SEGMENT = re.compile(r"[a-z$][A-Za-z$]{0,40}|v1\.0|beta|u-[0-9a-f]{12,16}|chat-[0-9a-f]{12}|\[[a-z]+\]|\{id\}")
MS_FAMILIES = ("graph.microsoft.com", "login.microsoftonline.com", "outlook.office365.com", "outlook.office.com")


def anon(value):
    return "u-" + incident.anonymous(value.lower())[:12]


def chat_key(value):
    return "chat-" + chat_trace.digest(value)[:12]


def host_family(host):
    host = (host or "").lower().strip(".")
    if host in MS_FAMILIES or host in incident.DIRECT:
        return host
    family = next(("*" + s for s in incident.KNOWN_DOMAINS if host.endswith(s)), None)
    return family or "[host]"


def _segments(path):
    out = []
    for seg in path.split("/")[1:]:
        seg = seg.split("?", 1)[0]
        out.append(seg if SEGMENT.fullmatch(seg) else "{id}" if seg else "")
    return "/" + "/".join(out)


def route(url):
    """Host family plus a path template: known API words kept, every identifier replaced."""
    try:
        parts = urlsplit(url)
        host = parts.hostname or ""
    except ValueError:
        return "[url]"
    family = host_family(host)
    if family == "graph.microsoft.com":
        return family + _segments(parts.path or "/")
    return family + "/[path]"


def _word(m):
    w = m[0]
    if w[0].islower() or w in SAFE_WORDS or w.isupper() or (len(w) > 3 and sum(ch.isupper() for ch in w) >= 2):
        return w
    return "[w]"


# A run's reason lists folder paths after each count, cut at 300 characters: "6 folders HTTP 404 (<path>, <pa". A name can be any
# word, brackets and semicolons included, so the list goes as a whole, up to the next count, a closing quote or the end.
NAME_LIST = re.compile(r'(\b\d[\d,]* (?:items?|folders?) (?:HTTP \d+|[\w.:]+)) \(.*?(?=; \d[\d,]* (?:items?|folders?) |"(?:\s|$)|$)', re.S)


# Newer builds name mail folders after a dash or a semicolon: "3 mail folder(s) not read completely \u2014 /Sent Items (holds 19,012 items), /Old".
FOLDER_LIST = re.compile(r'(?:(?<=\u2014 )/|(?<=; )/|(?<=\u2014 )(?=[^\u2014]*\(holds [\d,]+ items\))).*?(?="(?:\s|$)|$)', re.S)


def no_name_lists(text):
    return FOLDER_LIST.sub("[names]", NAME_LIST.sub(r"\1 ([names])", text))


def scrub(text, limit=700):
    """Redact a free-text log line. Keep structure, keys, numbers and product vocabulary only."""
    if not isinstance(text, str):
        return None
    text = no_name_lists(text[:4000].replace("\t", " "))
    keep = {}

    def hold(value):
        key = "\x00%d\x00" % len(keep)
        keep[key] = value
        return key

    text = CHAT_ID.sub(lambda m: hold(chat_key(m[0])), text)
    text = URL.sub(lambda m: hold("[url " + route(m[0]) + "]"), text)
    text = EMAIL.sub(lambda m: hold("[email]"), text)
    text = NAMED.sub(lambda m: hold(m[1] + "=[" + m[1].lower() + "]"), text)

    def uuid(m):
        before = text[max(0, m.start() - 24):m.start()].lower()
        if not incident.MASK and re.search(r"(request[_-]id|requestid|sprequestguid|client-request-id)[=:\"' ]+$", before):
            return hold(m[0].lower())
        return hold(anon(m[0]))

    text = UUID.sub(uuid, text)
    text = HEX64.sub(lambda m: hold(m[0][:12] + "~"), text)
    text = IPV4.sub(lambda m: hold("[ip]"), text)
    text = HOST.sub(lambda m: hold(host_family(m[0])), text)
    text = FILE.sub(lambda m: hold("[file]"), text)
    text = TOKEN.sub(lambda m: hold("[token]"), text)
    text = PATH.sub(lambda m: hold(_segments(m[0])), text)
    text = QUOTED.sub(lambda m: m[0][0] + WORD.sub(_word, m[0][1:-1]) + m[0][-1], text)
    text = WORD.sub(_word, text)
    for _ in range(3):
        if "\x00" not in text:
            break
        text = re.sub("\x00\\d+\x00", lambda m: keep.get(m[0], "[x]"), text)
    text = text.replace("\x00", "")
    return text[:limit] + ("~" if len(text) > limit else "")


def reason_class(text):
    """A run's failure reason without the chat or folder names it lists after a colon (template alone keeps
    short name tokens such as 'Q4')."""
    return template(re.sub(r":[^; ]*(?= \(\[names\]\))|:[^;]*", "", no_name_lists(text))) if text else None


def template(text):
    """Grouping key: scrubbed text with numbers collapsed."""
    if not text:
        return None
    return re.sub(r"\b\d+(?:\.\d+)?\b", "N", scrub(str(text), 200))


# --------------------------------------------------------------------------- log families

KV = re.compile(r"(?<!\S)([a-z_/]{1,40})=(\S{1,300})")
FAMILIES = [
    # name, byte needles (any)
    ("chat_turn_phases", (b"chat_turn_phases ",)),
    ("chat_probe_shared", (b"chat_probe_shared ", b"chat_probe_share_unavailable")),
    ("chat_overlay_built", (b"chat_overlay_built ",)),
    ("chat_link_overlay", (b"chat_link_overlay ",)),
    ("chat_link_chunk", (b"chat_link_chunk ",)),
    ("chat_link_fallback", (b"chat_link_fallback ",)),
    ("chat_db_busy", (b"chat_db_busy ",)),
    ("chat_delta_bulk_linked", (b"chat_delta_bulk_linked ",)),
    ("chat_shared_alternate", (b"chat_shared_alternate ",)),
    ("chat_incremental_linked", (b"chat_incremental_linked",)),
    ("chat_unchanged_backup_reused", (b"chat_unchanged_backup_reused ",)),
    ("chat_capture_failure", (b"chat_capture_failure ",)),
    ("chat_export_fallback", (b"chat_export_fallback",)),
    ("chat_reference_trace", (b"chat_reference_trace",)),
    ("chat_graph_retry", (b"chat_graph_retry ",)),
    ("chat_pace_wait", (b"chat_pace_wait ",)),
    ("chat_delta_failed", (b"chat_delta_start_failed", b"chat_delta_resume_failed")),
    ("chat_other", (b" chat_",)),
    ("resource_stalled", (b"resource_stalled ",)),
    ("resource_done", (b"resource_done ",)),
    ("resource_progress", (b"resource_progress ",)),
    ("provider_turn", (b"provider_turn_",)),
    ("provider_held_wait", (b"provider_held_wait ",)),
    ("provider_lease", (b"provider_lease_renewal_failed", b"lease_lost", b"lease lost", b"ownership_moved",
                        b"LeaseMoved", b"provider_network_lease_lost")),
    ("provider_admission", (b"provider_pace_wait_deferred", b"provider_admission_local_fallback",
                            b"admission coordinator", b"provider_network_wait", b"host_throttle_shared_unavailable")),
    ("untrusted_target", (b"untrustedTarget", b"untrusted HTTPS capture target")),
    ("graph_http", (b"HTTP Request:",)),
    ("graph_client", (b"[GraphClient",)),
    ("throttle", (b"429", b"hrottl", b"Retry-After", b"retry_after", b"Too Many Requests", b"TooManyRequests")),
    ("open_files", (b"Too many open files", b"EMFILE", b"Errno 24")),
    ("graph_download_failed", (b"GraphDownloadFailed",)),
    ("upload_failed", (b"upload failed", b"Upload FAILED", b"upload FAILED", b"UploadFailed")),
    ("storage", (b"storage_unavailable", b"breaker open", b"BackendUnreachable", b"SlowDown", b"Slow Down",
                 b"EndpointConnectionError", b"slow_put", b"slow put", b"[storage]", b"StorageError",
                 b"ChatStorageCaptureError", b"seaweed", b"S3 ")),
    ("archive_failure", (b"[ARCHIVE",)),
    ("database_error", (b"QueryCanceled", b"statement timeout", b"lock timeout", b"deadlock", b"QueuePool",
                        b"OperationalError", b"too many clients", b"57014", b"55P03", b"query_wait_timeout",
                        b"DBAPIError", b"InterfaceError", b"connection was closed")),
    ("memory", (b"MemoryError", b"memory_monitor", b"OOM", b"Killed", b"rss_mb")),
    ("traceback", (b"Traceback (most recent call last)",)),
    ("exception", (b"Error:", b"Exception:", b"Error(", b"Timeout:")),
    ("task_dump", (b"asyncio task dump:",)),
]
NEEDLES = tuple(n for _, needles in FAMILIES for n in needles)
TEXT_NEEDLES = {name: tuple(n.decode() for n in needles) for name, needles in FAMILIES}
FAMILY_NAMES = [name for name, _ in FAMILIES]
EVENT_WORD = re.compile(r"\b(chat_[a-z_]{3,60}|provider_turn_[a-z]+|resource_(?:stalled|done|progress))\b")
EXC_LINE = re.compile(r"^\s*(?:[\w.]+\.)?([A-Z][A-Za-z0-9_]{0,80}(?:Error|Exception|Timeout|Exit|Interrupt|Failed|Refused|Unavailable|Conflict|Busy|Slow|Moved))(?::\s|\s*$|\()")
HTTP = re.compile(r"HTTP Request: ([A-Z]{3,7}) (\S+) \"HTTP/[0-9.]+ (\d{3})")
FRAME = re.compile(r'File "(?:[^"\n]*/)?([A-Za-z_][\w]{0,64}\.py)", line (\d{1,7}), in ([A-Za-z_<][\w<>]{0,80})')
CORO = re.compile(r"<(?:coroutine|async_generator) object ([A-Za-z_][\w.<>]{0,150}) at 0x")
NUMERIC = re.compile(r"-?\d{1,18}(?:\.\d{1,9})?")
SAFE_LABEL = re.compile(r"[A-Za-z0-9_.:/-]{1,80}")
SAMPLE_HEAD = SAMPLE_TAIL = SAMPLE_RANDOM = 100
GROUP_CAP = 400


def _num(value):
    if value is None or not NUMERIC.fullmatch(value):
        return None
    return float(value) if "." in value else int(value)


def _label(value):
    """A product enum or short code. Anything else is reduced to its scrubbed template."""
    if value is None or value in ("None", "-", "?"):
        return value
    if SAFE_LABEL.fullmatch(value) and not UUID.search(value) and not value.startswith("19:") and "@" not in value:
        return value if not re.search(r"[A-Z][a-z]+", value) or re.fullmatch(r"[A-Za-z]+(?:[A-Z][a-z0-9]*)*|[A-Z_]+", value) else template(value)
    return template(value)


class Stat:
    __slots__ = ("n", "total", "top")

    def __init__(self):
        self.n, self.total, self.top = 0, 0.0, None

    def add(self, value):
        if value is None:
            return
        self.n += 1
        self.total += value
        self.top = value if self.top is None or value > self.top else self.top

    def out(self):
        return {"n": self.n, "sum": round(self.total, 3), "max": self.top}


class Family:
    def __init__(self, name):
        self.name = name
        self.count = 0
        self.unparsed = 0
        self.first = self.last = None
        self.pods = Counter()
        self.hours = Counter()
        self.head, self.tail, self.pool = [], deque(maxlen=SAMPLE_TAIL), []
        self.unparsed_samples = []
        self.seen = 0

    def add(self, when, stream, line):
        self.count += 1
        if when:
            self.first = min(self.first or when, when)
            self.last = max(self.last or when, when)
            self.hours[when[:13]] += 1
        self.pods[stream] += 1
        sample = (when, stream, line)
        if len(self.head) < SAMPLE_HEAD:
            self.head.append(sample)
            return
        self.tail.append(sample)
        self.seen += 1
        if len(self.pool) < SAMPLE_RANDOM:
            self.pool.append(sample)
        else:
            slot = random.randrange(self.seen)
            if slot < SAMPLE_RANDOM:
                self.pool[slot] = sample

    def miss(self, when, stream, line):
        self.unparsed += 1
        if len(self.unparsed_samples) < 50:
            self.unparsed_samples.append((when, stream, line))

    def out(self):
        def rows(items):
            return [{"utc": w, "stream": s, "line": scrub(t)} for w, s, t in items]
        tail = [x for x in self.tail if x not in self.head]
        return {"count": self.count, "unparsed": self.unparsed, "first_utc": self.first, "last_utc": self.last,
                "per_stream": dict(self.pods.most_common(60)), "per_hour_utc": dict(sorted(self.hours.items())[-200:]),
                "first_lines": rows(self.head), "last_lines": rows(tail),
                "random_lines": rows(sorted((p for p in self.pool if p not in self.head and p not in tail), key=lambda p: p[0] or "")),
                "unparsed_lines": rows(self.unparsed_samples),
                "lines_capped": self.count > len(self.head) + len(tail) + len(self.pool)}


class Groups:
    """Bounded counter keyed by tuples, with per-key numeric fields."""

    def __init__(self, cap=GROUP_CAP):
        self.cap = cap
        self.rows = {}
        self.overflow = 0

    def add(self, key, **values):
        row = self.rows.get(key)
        if row is None:
            if len(self.rows) >= self.cap:
                self.overflow += 1
                return None
            row = self.rows[key] = {"count": 0, "stats": {}}
        row["count"] += 1
        for name, value in values.items():
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                row["stats"].setdefault(name, Stat()).add(value)
        return row

    def out(self, fields):
        result = []
        for key, row in sorted(self.rows.items(), key=lambda kv: -kv[1]["count"]):
            item = dict(zip(fields, key))
            item["count"] = row["count"]
            for name, stat in sorted(row["stats"].items()):
                item[name] = stat.out()
            for extra in ("chats", "request_ids", "first_utc", "last_utc"):
                if extra in row:
                    value = row[extra]
                    item[extra] = len(value) if extra == "chats" else sorted(value)[:10] if extra == "request_ids" else value
            result.append(item)
        return {"groups": result, "groups_capped": self.overflow}


class Logs:
    """Fed every worker log line (all pods, current and previous containers). Thread-safe."""

    def __init__(self, since):
        self.since = since
        self.lock = threading.Lock()
        self.families = {name: Family(name) for name in FAMILY_NAMES}
        self.streams = {}
        self.lines = 0
        self.matched = 0
        self.g = {k: Groups() for k in (
            "chat_capture_failure", "chat_db_busy", "chat_graph_retry", "chat_pace_wait", "chat_export_fallback",
            "reference_trace", "untrusted", "resource_stalled", "provider_turn", "provider_held_wait",
            "provider_lease", "graph_http", "graph_client", "exceptions", "dump_frames", "dump_tasks", "done",
            "chat_events", "admission", "storage", "archive", "database", "throttle_lines", "chat_other")}
        self.turns = {}            # snapshot -> chat_turn_phases totals
        self.progress = {}         # (snapshot, stream) -> latest cumulative counters
        self.results = {}          # snapshot -> resource_done fields
        self.denied = {"responses": 0, "chats": set(), "request_ids": []}
        self.export_hours = Counter()
        self.all_messages_hours = Counter()
        self.state = {}            # per-stream parser state (tracebacks, dumps)
        self.dumps = []
        self.items = {}            # (family, item key) -> per-item evidence across snapshots (verdicts)
        self.turn_times = {}       # snapshot -> [(utc, provider_turn_* event)]

    def _item(self, family, key, snap, attempt, when, rid=None, code=None):
        if not key or (len(self.items) >= 20000 and (family, key) not in self.items):
            return
        it = self.items.setdefault((family, key), {"snapshots": set(), "attempts": Counter(), "codes": Counter(),
                                                   "request_ids": [], "first_utc": when})
        it["snapshots"].add(snap or "-")
        it["attempts"][attempt] += 1
        if code:
            it["codes"][code] += 1
        it["last_utc"], it["last_attempt"] = when, attempt
        if rid and len(it["request_ids"]) < 3 and rid not in it["request_ids"]:
            it["request_ids"].append(rid)

    # Called by workers.read_pod for every line in the selected window.
    def feed(self, raw, when, stream):
        if not any(n in raw for n in NEEDLES):
            with self.lock:
                self.lines += 1
                st = self.state.get(stream)
                if st and (st.get("dump") or st.get("traceback")):
                    self._continuation(raw.decode("utf-8", "replace"), when, stream, st)
            return
        if b"provider_error_unclassified" in raw:     # newer builds: Microsoft's whole answer, names included. The database keeps its status and code
            with self.lock:
                self.lines += 1
            return
        text = raw.decode("utf-8", "replace").rstrip("\n")
        body = text.split(" ", 1)[1] if text[:4].isdigit() and " " in text else text
        with self.lock:
            self.lines += 1
            self.matched += 1
            try:
                self._line(body, when, stream)
            except Exception:
                self.families["exception"].miss(when, stream, "[parser error] " + body[:300])

    def _continuation(self, text, when, stream, st):
        body = text.split(" ", 1)[1] if text[:4].isdigit() and " " in text else text
        dump = st.get("dump")
        if dump is not None:
            if body.startswith("--- "):
                coro = CORO.search(body[:1024])
                dump["tasks"] += 1
                self._close_task(dump)
                dump["coro"] = coro[1] if coro else "other"
                return
            frame = FRAME.search(body[:1024])
            if frame:
                dump["frame"] = (frame[1], int(frame[2]), frame[3])
                return
            if body.startswith("Stack for <Task"):
                return
            self._close_task(dump)
            st["dump"] = None
            return
        tb = st.get("traceback")
        if tb is not None:
            frame = FRAME.search(body[:1024])
            if frame:
                tb["frames"].append("%s:%s:%s" % (frame[1], frame[2], frame[3]))
                return
            if body.startswith("    "):
                return
            exc = EXC_LINE.match(body)
            if exc:
                frames = " < ".join(reversed(tb["frames"][-6:]))
                row = self.g["exceptions"].add((exc[1], frames or "-"))
                if row is not None:
                    row.setdefault("first_utc", when)
                    row["last_utc"] = when
            st["traceback"] = None

    def _close_task(self, dump):
        if dump.get("frame"):
            self.g["dump_frames"].add(dump["frame"] + (dump.get("coro") or "other",))
        elif dump.get("coro"):
            self.g["dump_tasks"].add((dump["coro"],))
        dump["frame"] = None

    def _family(self, name, when, stream, body):
        self.families[name].add(when, stream, body)

    def _line(self, body, when, stream):
        st = self.state.setdefault(stream, {})
        hit = False
        if "asyncio task dump:" in body:
            m = re.search(r"asyncio task dump: (\d+) tasks", body)
            st["dump"] = {"tasks": 0, "declared": int(m[1]) if m else None, "frame": None, "coro": None}
            if len(self.dumps) < 500:
                self.dumps.append({"utc": when, "stream": stream, "declared_tasks": int(m[1]) if m else None})
            self._family("task_dump", when, stream, body)
            return
        if st.get("dump") is not None:
            self._continuation(body, when, stream, st)
            if st.get("dump") is not None:
                return
        if "Traceback (most recent call last)" in body:
            st["traceback"] = {"frames": []}
            self._family("traceback", when, stream, body)
            return
        if st.get("traceback") is not None:
            self._continuation(body, when, stream, st)
            if st.get("traceback") is not None:
                return
        kv = {}
        for key, value in KV.findall(body):
            kv.setdefault(key, value)
        event = EVENT_WORD.search(body)
        word = event[1] if event else None
        snap = kv.get("snapshot") or kv.get("snapshot_id")
        snap = anon(snap) if snap and UUID.fullmatch(snap) else None
        rtype = kv.get("type") if re.fullmatch(r"[A-Z_]{2,40}", kv.get("type") or "") else None
        for name, needles in FAMILIES:
            if name in ("traceback", "task_dump"):
                continue
            if name == "chat_other":
                if word and word.startswith("chat_") and not hit:
                    self._family(name, when, stream, body)
                    self._p_chat_other(body, kv, word, snap, rtype, when)
                continue
            if name == "exception" and not EXC_LINE.match(body):
                continue
            if name == "throttle" and (word in ("resource_progress", "resource_stalled", "resource_done")
                                       or "throttle_waits=" in body):
                continue
            if name == "throttle" and not re.search(r"(?i)\b429\b|throttl|retry-after|retry_after|too ?many ?requests", body):
                continue
            if name == "throttle" and chat_trace.MARKER in body:
                # Every trace line carries a "retry_after" field, null unless Microsoft sent one (build 2 counted
                # 11,539 such lines as throttling): the trace parser adds the real ones (Retry-After or 429/503).
                continue
            if any(n in body for n in TEXT_NEEDLES[name]):
                if name.startswith("chat_") and name != "chat_other":
                    hit = True
                self._family(name, when, stream, body)
                parsed = getattr(self, "_p_" + name, None)
                if parsed is not None and parsed(body, kv, word, snap, rtype, when) is False:
                    self.families[name].miss(when, stream, body)

    # ------------------------------------------------------------------ structured parsers
    def _chat_event(self, word, kv, snap, fields):
        values = {f: _num(kv.get(f)) for f in fields}
        row = self.g["chat_events"].add((word, snap or "-"), **values)
        return row is not None or True

    def _p_chat_turn_phases(self, body, kv, word, snap, rtype, when):
        if not snap:
            return False
        t = self.turns.setdefault(snap, {"turns": 0, "chats": 0, "captured": 0, "first_utc": when, "last_utc": when,
                                         **{k: 0.0 for k in ("list_s", "delta_s", "link_s", "capture_s", "final_list_s", "finish_s")}})
        t["turns"] += 1
        t["chats"] = max(t["chats"], _num(kv.get("chats")) or 0)
        t["captured"] += _num(kv.get("captured")) or 0
        for key in ("list_s", "delta_s", "link_s", "capture_s", "final_list_s", "finish_s"):
            t[key] = round(t[key] + (_num(kv.get(key)) or 0), 2)
        if when:
            t["first_utc"] = min(t["first_utc"] or when, when)
            t["last_utc"] = max(t["last_utc"] or when, when)
        return True

    def _p_chat_probe_shared(self, body, kv, word, snap, rtype, when):
        return self._chat_event(word or "chat_probe_shared", kv, snap, ("checked", "reused"))

    def _p_chat_overlay_built(self, body, kv, word, snap, rtype, when):
        return snap is not None and self._chat_event(word, kv, snap, ("inherited", "copied", "removed", "base_rows"))

    def _p_chat_link_overlay(self, body, kv, word, snap, rtype, when):
        if not snap:
            return False
        self.g["chat_events"].add(("chat_link_overlay built=" + str(kv.get("built")), snap),
                                  chats=_num(kv.get("chats")), elapsed_ms=_num(kv.get("elapsed_ms")))
        return True

    def _p_chat_link_chunk(self, body, kv, word, snap, rtype, when):
        return snap is not None and self._chat_event(word, kv, snap, ("chats", "rows", "linked", "of", "elapsed_ms"))

    def _p_chat_link_fallback(self, body, kv, word, snap, rtype, when):
        return snap is not None and self._chat_event(word, kv, snap, ("linked", "left"))

    def _p_chat_db_busy(self, body, kv, word, snap, rtype, when):
        if not snap:
            return False
        self.g["chat_db_busy"].add((_label(kv.get("phase")), _label(kv.get("sqlstate")), snap),
                                   elapsed_ms=_num(kv.get("elapsed_ms")))
        return True

    def _p_chat_delta_bulk_linked(self, body, kv, word, snap, rtype, when):
        return self._chat_event(word, kv, snap, ("chats", "eligible", "checked_changed", "candidates"))

    def _p_chat_shared_alternate(self, body, kv, word, snap, rtype, when):
        return snap is not None and self._chat_event(word, kv, snap, ())

    def _p_chat_incremental_linked(self, body, kv, word, snap, rtype, when):
        if word != "chat_incremental_linked":
            return True
        attempt = kv.get("attempt_id")
        self.g["chat_events"].add((word, "-"), items=_num(kv.get("items")))
        return bool(attempt)

    def _p_chat_unchanged_backup_reused(self, body, kv, word, snap, rtype, when):
        return snap is not None and self._chat_event(word, kv, snap, ("chats",))

    def _p_chat_capture_failure(self, body, kv, word, snap, rtype, when):
        key = tuple(_label(kv.get(k)) for k in ("phase", "error", "status", "code", "observation",
                                                    "rejection_rule", "target_stage", "lookup_stage", "lookup_status"))
        att = kv.get("attachment_id")
        rid0 = kv.get("request_id") if UUID.fullmatch(kv.get("request_id") or "") else None
        self._item("chat_capture_failure", anon(att) if att and att != "None" else None, snap,
                   "|".join(str(x) for x in (key[0], key[1], key[7], key[8], key[3])), when,
                   incident.request_id(rid0, incident.MASK) if rid0 else None,
                   "%s/%s" % (key[8] if key[8] not in (None, "None") else key[2], key[3]))
        row = self.g["chat_capture_failure"].add(key + (snap or "-",))
        rid = kv.get("request_id")
        if row is not None and rid and UUID.fullmatch(rid):
            row.setdefault("request_ids", set())
            if len(row["request_ids"]) < 10:
                row["request_ids"].add(incident.request_id(rid, incident.MASK))
        host = kv.get("rejected_hostname")
        if host and host != "None":
            self._untrusted(kv.get("rejection_rule"), host, kv.get("target_stage"), "chat_capture_failure")
        return snap is not None and "phase" in kv

    def _untrusted(self, rule, host, stage, source):
        safe = host.lower() if incident.INCLUDE_HOSTS and re.fullmatch(r"(?:[a-z0-9][a-z0-9-]{0,62}\.)+[a-z]{2,63}", (host or "").lower()) else host_family(host or "")
        self.g["untrusted"].add((_label(rule), safe, _label(stage), source))

    def _p_chat_export_fallback(self, body, kv, word, snap, rtype, when):
        word = word or "chat_export_fallback"
        self.g["chat_export_fallback"].add((word, _label(kv.get("outcome")), _label(kv.get("prior")),
                                            template(kv.get("reason")) if kv.get("reason") else None,
                                            _label(kv.get("status")), _label(kv.get("error"))),
                                           rows=_num(kv.get("rows")))
        if word == "chat_export_fallback" and when:
            self.export_hours[when[:13]] += 1
        return word.startswith("chat_export_fallback")

    def _p_chat_reference_trace(self, body, kv, word, snap, rtype, when):
        if chat_trace.MARKER not in body:
            return "chat_reference_trace_invalid" in body
        try:
            obj = json.loads(body.split(chat_trace.MARKER, 1)[1])
        except ValueError:
            return False
        if not isinstance(obj, dict):
            return False
        path = obj.get("path") if isinstance(obj.get("path"), str) else ""
        host = chat_trace.label(obj.get("host"))
        route_name = "-"
        if host == "graph.microsoft.com" and re.fullmatch(r"/(?:(?:v1\.0|beta)/)?chats/[^/?#]+/messages/?", path):
            route_name = "chats/{id}/messages"
        elif host == "graph.microsoft.com" and "/getAllMessages" in path:
            route_name = "users/{id}/chats/getAllMessages"
        elif host:
            route_name = host_family(host) + _segments(path or "/")[:120]
        status = obj.get("status") if type(obj.get("status")) is int else None
        code = chat_trace.label(obj.get("code"))
        stage = obj.get("stage") if obj.get("stage") in teams_stages() else "other"
        row = self.g["reference_trace"].add((stage, status, code, route_name))
        tsnap = obj.get("snapshot") if UUID.fullmatch(str(obj.get("snapshot") or "")) else None
        att = obj.get("attachment_id") if isinstance(obj.get("attachment_id"), str) else None
        ch = obj.get("chat_hash") if re.fullmatch("[a-f0-9]{64}", str(obj.get("chat_hash") or "")) else None
        rid1 = chat_trace.label(obj.get("request_id"))
        self._item("chat_reference_trace", anon(att) if att else ("chat-" + ch[:12] if ch else None),
                   anon(tsnap) if tsnap else snap, "%s|%s|%s|%s" % (stage, status, code, route_name), when,
                   (incident.anonymous(rid1) if incident.MASK else rid1) if rid1 else None,
                   "%s/%s" % (status, code) if status or code else None)
        ra = _num(str(obj.get("retry_after"))) if obj.get("retry_after") is not None else None
        if ra is not None or status in (429, 503):
            self.g["throttle_lines"].add(("chat_reference_trace", "USER_CHATS", "-"), retry_after=float(ra) if ra is not None else None)
        if route_name == "users/{id}/chats/getAllMessages" and when:
            self.all_messages_hours[when[:13]] += 1
        if stage == "rejected":
            self._untrusted(obj.get("rule"), obj.get("host") or "", obj.get("target"), "chat_reference_trace")
        if status == 403 and route_name == "chats/{id}/messages":
            self.denied["responses"] += 1
            if re.fullmatch("[a-f0-9]{64}", obj.get("chat_hash") or ""):
                self.denied["chats"].add(obj["chat_hash"][:12])
            rid = chat_trace.label(obj.get("request_id"))
            rid = incident.anonymous(rid) if rid and incident.MASK else rid
            if rid and rid not in self.denied["request_ids"] and len(self.denied["request_ids"]) < 20:
                self.denied["request_ids"].append(rid)
        if row is not None and when:
            row.setdefault("first_utc", when)
            row["last_utc"] = when
        return True

    def _p_chat_graph_retry(self, body, kv, word, snap, rtype, when):
        self.g["chat_graph_retry"].add((_label(kv.get("status")), _label(kv.get("endpoint"))),
                                       retry_after=_num(kv.get("retry_after")), wait_s=_num(kv.get("wait_s")),
                                       attempt=_num(kv.get("attempt")))
        return "status" in kv

    def _p_chat_pace_wait(self, body, kv, word, snap, rtype, when):
        self.g["chat_pace_wait"].add((_label(kv.get("service")),), ms=_num(kv.get("ms")))
        return "ms" in kv

    def _p_chat_other(self, body, kv, word, snap, rtype, when):
        self.g["chat_other"].add((word, _label(kv.get("phase") or kv.get("reason") or kv.get("error"))))
        return True

    def _p_resource_stalled(self, body, kv, word, snap, rtype, when):
        api = kv.get("api")
        self.g["resource_stalled"].add((rtype, _label(kv.get("step")), log_evidence.route("/" + api + "/") if api and api != "-" else "-", snap or "-"),
                                       since_last_progress_s=_num(kv.get("since_last_progress_s")),
                                       turn_age_s=_num(kv.get("turn_age_s")))
        self._progress(kv, snap, rtype, when)
        return snap is not None

    def _p_resource_progress(self, body, kv, word, snap, rtype, when):
        self._progress(kv, snap, rtype, when)
        return snap is not None

    def _progress(self, kv, snap, rtype, when):
        if not snap:
            return
        row = self.progress.setdefault(snap, {"type": rtype, "lines": 0})
        row["lines"] += 1
        row["last_utc"] = when
        row["first_utc"] = row.get("first_utc") or when
        for key in ("requests", "pages", "items", "bytes", "errors", "throttle_waits", "throttle_wait_s",
                    "admission_waits", "admission_wait_s", "since_last_progress_s"):
            value = _num(kv.get(key))
            if value is not None and value > row.get("max_" + key, -1):
                row["max_" + key] = value
        step = kv.get("step")
        if step:
            row["last_step"] = _label(step)

    def _p_resource_done(self, body, kv, word, snap, rtype, when):
        if not snap:
            return False
        m = re.search(r"\breason=(\"(?:\\.|[^\"\\])*\"|-)", body)
        reason = template(m[1].strip('"')) if m and m[1] != "-" else None
        self.results[snap] = {"utc": when, "type": rtype, "status": _label(kv.get("status")),
                              **{k: _num(kv.get(k)) for k in ("items", "bytes", "duration_s", "turns",
                                                             "throttle_waits", "throttle_wait_s", "errors")},
                              "reason": reason}
        self.g["done"].add((rtype, _label(kv.get("status")), reason), duration_s=_num(kv.get("duration_s")),
                           items=_num(kv.get("items")), bytes=_num(kv.get("bytes")))
        return True

    def _p_provider_turn(self, body, kv, word, snap, rtype, when):
        if not word or not word.startswith("provider_turn_"):
            return False
        if snap and when and len(self.turn_times.setdefault(snap, [])) < 400:
            self.turn_times[snap].append((when, word, _num(kv.get("elapsed_s"))))
        self.g["provider_turn"].add((word, rtype, _label(kv.get("stage")), _label(kv.get("reason")),
                                     _label(kv.get("error_type")), _label(kv.get("scope")), snap or "-"),
                                    elapsed_s=_num(kv.get("elapsed_s")), idle_s=_num(kv.get("idle_s")),
                                    bound_s=_num(kv.get("bound_s")), retry_after_s=_num(kv.get("retry_after_s")),
                                    claim_transaction_s=_num(kv.get("claim_transaction_s")),
                                    local_slot_wait_s=_num(kv.get("local_slot_wait_s")))
        return snap is not None

    def _p_provider_held_wait(self, body, kv, word, snap, rtype, when):
        self.g["provider_held_wait"].add((_label(kv.get("stage")), rtype), wait_s=_num(kv.get("wait_s")))
        return "wait_s" in kv

    def _p_provider_lease(self, body, kv, word, snap, rtype, when):
        kind = next((k for k in ("provider_lease_renewal_failed", "provider_network_lease_lost", "ownership_moved",
                                 "lease_lost", "lease lost", "LeaseMoved") if k in body), "other")
        self.g["provider_lease"].add((kind, word, _label(kv.get("error_type")), _label(kv.get("reason") or kv.get("stage"))))
        return True

    def _p_provider_admission(self, body, kv, word, snap, rtype, when):
        kind = next((k for k in ("provider_pace_wait_deferred", "provider_admission_local_fallback",
                                 "admission coordinator", "provider_network_wait", "host_throttle_shared_unavailable")
                     if k in body), "other")
        self.g["admission"].add((kind, _label(kv.get("stage"))), waited_s=_num(kv.get("waited_s")),
                                rate_per_s=_num(kv.get("rate_per_s")), queued=_num(kv.get("queued")))
        return True

    def _p_untrusted_target(self, body, kv, word, snap, rtype, when):
        if "chat_capture_failure" in body or chat_trace.MARKER in body:
            return True   # counted by its own parser
        self._untrusted(kv.get("rejection_rule"), kv.get("rejected_hostname") or "", kv.get("target_stage"), "other_line")
        return "rejection_rule" in kv

    def _p_graph_http(self, body, kv, word, snap, rtype, when):
        m = HTTP.search(body)
        if not m:
            return False
        r = route(m[2])
        self.g["graph_http"].add((m[1], r, int(m[3])))
        if "/getAllMessages" in r and when:
            self.all_messages_hours[when[:13]] += 1
        return True

    def _p_graph_client(self, body, kv, word, snap, rtype, when):
        code = log_evidence.CODE.search(body)
        self.g["graph_client"].add((log_evidence.route(body), log_evidence.failure(body), code[1] if code else None))
        return True

    def _p_throttle(self, body, kv, word, snap, rtype, when):
        source = word or ("HTTP" if "HTTP Request:" in body else "GraphClient" if "[GraphClient" in body else "other")
        wait = re.search(r"(?i)retry[-_ ]?after[=:\" ]+(\d{1,6}(?:\.\d+)?)", body)
        self.g["throttle_lines"].add((source, rtype, "exhausted" if "exhausted" in body.lower() else "-"),
                                     retry_after=float(wait[1]) if wait else None)
        return True

    def _p_storage(self, body, kv, word, snap, rtype, when):
        kind = next((k for k in ("storage_unavailable", "breaker open", "BackendUnreachable", "SlowDown", "Slow Down",
                                 "EndpointConnectionError", "slow_put", "slow put", "ChatStorageCaptureError",
                                 "StorageError", "[storage]") if k in body), "other")
        self.g["storage"].add((kind, log_evidence.failure(body)))
        return True

    def _p_archive_failure(self, body, kv, word, snap, rtype, when):
        low = body.lower()
        if not any(w in low for w in ("fail", "error", "partial", "refus", "gap", "timeout")):
            return True
        kind = next((k for k in ("export", "upload", "folder", "copy", "receipt", "finalize") if k in low), "other")
        self.g["archive"].add((kind, log_evidence.failure(body), _label(kv.get("stage") or kv.get("phase"))))
        return True

    def _p_database_error(self, body, kv, word, snap, rtype, when):
        state = log_evidence.STATE.search(body)
        self.g["database"].add((log_evidence.failure(body), state[1] if state else None, word))
        return True

    def out(self):
        with self.lock:
            per_type = {}
            for snap, row in self.progress.items():
                agg = per_type.setdefault(row.get("type") or "?", Counter())
                agg["snapshots"] += 1
                for key in ("throttle_waits", "throttle_wait_s", "admission_waits", "admission_wait_s", "requests", "errors"):
                    agg[key] += row.get("max_" + key, 0) or 0
            return {
                "since_utc": workers.iso(self.since),
                "lines_seen": self.lines, "lines_matching_families": self.matched,
                "families": {name: f.out() for name, f in self.families.items()},
                "chat_turn_phases_by_snapshot": dict(sorted(self.turns.items(), key=lambda kv: kv[1]["first_utc"] or "")[:2000]),
                "chat_events": self.g["chat_events"].out(("event", "snapshot")),
                "chat_db_busy": self.g["chat_db_busy"].out(("phase", "sqlstate", "snapshot")),
                "chat_capture_failure": self.g["chat_capture_failure"].out(
                    ("phase", "error", "status", "code", "observation", "rejection_rule", "target_stage", "lookup_stage", "lookup_status", "snapshot")),
                "chat_reference_trace": self.g["reference_trace"].out(("stage", "status", "code", "route")),
                "untrusted_targets": self.g["untrusted"].out(("rule", "host", "target_stage", "source")),
                "direct_message_403": {"responses": self.denied["responses"], "distinct_chats": len(self.denied["chats"]),
                                       "request_id_examples": self.denied["request_ids"]},
                "chat_export_fallback": self.g["chat_export_fallback"].out(("event", "outcome", "prior", "reason", "status", "error")),
                "export_fallback_per_hour_utc": dict(sorted(self.export_hours.items())),
                "get_all_messages_requests_per_hour_utc": dict(sorted(self.all_messages_hours.items())),
                "chat_graph_retry": self.g["chat_graph_retry"].out(("status", "endpoint")),
                "chat_pace_wait": self.g["chat_pace_wait"].out(("service",)),
                "chat_other": self.g["chat_other"].out(("event", "detail")),
                "resource_stalled": self.g["resource_stalled"].out(("type", "step", "api", "snapshot")),
                "progress_by_snapshot": dict(list(self.progress.items())[:3000]),
                "progress_totals_by_type": {k: dict(v) for k, v in per_type.items()},
                "results_from_logs": dict(list(self.results.items())[:3000]),
                "results_from_logs_grouped": self.g["done"].out(("type", "status", "reason")),
                "provider_turns": self.g["provider_turn"].out(("event", "type", "stage", "reason", "error_type", "scope", "snapshot")),
                "provider_held_wait": self.g["provider_held_wait"].out(("stage", "type")),
                "provider_lease": self.g["provider_lease"].out(("kind", "event", "error_type", "reason")),
                "admission": self.g["admission"].out(("kind", "stage")),
                "graph_http": self.g["graph_http"].out(("method", "route", "status")),
                "graph_client": self.g["graph_client"].out(("route", "signal", "status")),
                "throttle_lines": self.g["throttle_lines"].out(("source", "type", "exhausted")),
                "storage": self.g["storage"].out(("kind", "signal")),
                "archive_failures": self.g["archive"].out(("kind", "signal", "stage")),
                "database_errors": self.g["database"].out(("signal", "sqlstate", "event")),
                "exceptions": self.g["exceptions"].out(("exception", "innermost_frames")),
                "task_dumps": {"dumps": self.dumps, "innermost_frames": self.g["dump_frames"].out(("file", "line", "function", "coroutine")),
                               "tasks_without_frames": self.g["dump_tasks"].out(("coroutine",))},
                "streams": self.streams,
                "items": [{"family": f, "item": k, "snapshots": sorted(v["snapshots"]), "attempts": dict(v["attempts"]),
                           "codes": dict(v["codes"]), "request_ids": v["request_ids"], "first_utc": v["first_utc"],
                           "last_utc": v["last_utc"], "last_attempt": v["last_attempt"]}
                          for (f, k), v in list(self.items.items())[:20000]],
                "turn_times": {k: v for k, v in list(self.turn_times.items())[:3000]},
            }


_STAGES = None


def teams_stages():
    global _STAGES
    if _STAGES is None:
        import teams_events
        _STAGES = teams_events.STAGES
    return _STAGES


# --------------------------------------------------------------------------- window

def parse_utc(value):
    try:
        t = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None
    if t.tzinfo is None:
        t = t.replace(tzinfo=dt.timezone.utc)
    return int(t.timestamp())


def window(k, since=None, hours=None):
    now = int(time.time())
    info = {"now_utc": workers.iso(now)}
    if since:
        start = parse_utc(since)
        if start is None or start >= now:
            raise SystemExit("--since must be an ISO UTC time in the past, for example 2026-12-17T18:00:00Z")
        info.update(basis="operator --since", since_utc=workers.iso(start))
        return start, info
    floor = now - int(float(hours or 24) * 3600)
    starts = []
    if k:
        data, state = workers.command(k + ["-n", NS, "get", "pods", "-l", workers.SELECTOR, "-o",
                                           'jsonpath={range .items[*]}{.status.startTime}{"\\n"}{end}'], 20)
        info["pod_listing"] = state
        for line in (data or b"").decode(errors="replace").split():
            t = parse_utc(line)
            if t:
                starts.append(t)
    rollout = min(starts) if starts else None
    start = min(floor, rollout) if rollout else floor
    if not hours and start < now - MAX_WINDOW_H * 3600:
        start = now - MAX_WINDOW_H * 3600
        info["capped_to_hours"] = MAX_WINDOW_H
    info.update(basis="earliest current worker start or the last %s h, whichever is earlier" % (hours or 24),
                rollout_utc=workers.iso(rollout) if rollout else None, since_utc=workers.iso(start))
    return start, info


# --------------------------------------------------------------------------- kubernetes

def can_i(k, verb, resource, ns=NS, sub=None):
    args = k + ["-n", ns, "auth", "can-i", verb, resource] + (["--subresource=" + sub] if sub else [])
    data, state = workers.command(args, 10)
    if state == "ok":
        return "yes" if data.strip() == b"yes" else "no"
    return "no" if state == "permission_denied" else state


def preflight(k):
    access = {"kubectl_context": "ok" if k else "unavailable"}
    if k:
        for name, args in (("get_pods", ("get", "pods")), ("pod_logs", ("get", "pods", NS, "log")),
                           ("pod_exec", ("create", "pods", NS, "exec")), ("get_configmaps", ("get", "configmaps")),
                           ("get_events", ("list", "events")), ("pod_metrics", ("get", "pods.metrics.k8s.io")),
                           ("database_namespace_pods", ("get", "pods", "databases")),
                           ("database_poolers", ("get", "poolers.postgresql.cnpg.io", "databases"))):
            verb, res = args[0], args[1]
            ns = args[2] if len(args) > 2 else NS
            sub = args[3] if len(args) > 3 else None
            access[name] = can_i(k, verb, res, ns, sub)
    schema = db_read.schema()
    access["database"] = schema
    return access


KNOB_PREFIX = re.compile(r"^(PROVIDER_|CHAT_|MAX_CONCURRENT|GRAPH_|SHAREPOINT_|BACKUP_|DB_|STORAGE_|ONPREM_S3_|ACTIVE_STORAGE|"
                         r"ARCHIVE_|MAIL_|ONEDRIVE_|RESOURCE_|COPY_|WORKER_|CARRY_FORWARD|TEAMS_|CALENDAR_|CONTACTS_|"
                         r"ENTRA_|HEAVY_|SEAWEED|S3_|BLOB_|UPLOAD_|DOWNLOAD_|PREFETCH|CONCURRENCY|RABBITMQ_PREFETCH|"
                         r"PYTHON|UVLOOP|GRAPHCLIENT_|MALLOC_|WEB_CONCURRENCY)")
SECRET_NAME = re.compile(r"SECRET|PASSWORD|PASSWD|TOKEN|_KEY|KEY_|CERT|CREDENTIAL|THUMBPRINT|DSN|CONN|URL|URI|ENDPOINT|"
                         r"HOST|BUCKET|ACCOUNT|TENANT|CLIENT|USER|UPN|EMAIL|PATH|NAME|DOMAIN|SAS|AUTH|PRIVATE|SIGN")
SAFE_VALUE = re.compile(r"(?i)true|false|on|off|yes|no|-?\d{1,12}(?:\.\d{1,6})?|[a-z][a-z0-9_.-]{0,23}")


def knob(name, value):
    """Name only, unless an allowlisted non-secret tuning name carries a numeric, boolean or short enum value."""
    if not re.fullmatch(r"[A-Z][A-Z0-9_]{1,80}", name or "") or not KNOB_PREFIX.match(name):
        return None
    if value is None:
        return "set (value not shown)"
    if SECRET_NAME.search(name) or not isinstance(value, str) or not SAFE_VALUE.fullmatch(value.strip()) or "@" in value:
        return "set (value not shown)"
    return value.strip()


def pods(k, names, allow_exec):
    """All pods in the TM Vault namespace: restarts, termination reasons, images, resources, tuning knobs."""
    result = {"status": "ok"}
    data, state = workers.command(k + ["-n", NS, "get", "pods", "-o", "json"], 40)
    if state != "ok":
        return {"status": state}
    try:
        items = json.loads(data)["items"]
    except (ValueError, KeyError, TypeError):
        return {"status": "unrecognized_response"}
    out, maps, nodes = {}, {}, {}
    for pod in items:
        meta, spec, status = pod.get("metadata", {}), pod.get("spec", {}), pod.get("status", {})
        name = meta.get("name", "")
        app = (meta.get("labels") or {}).get("app") or "other"
        app = app if re.fullmatch(r"[a-z][a-z0-9-]{0,40}", app) else "other"
        key = names.get(name) or app + "-" + incident.anonymous(name)[:6]
        node = spec.get("nodeName")
        if node and node not in nodes:
            nodes[node] = "node-" + str(len(nodes) + 1)
        row = {"app": app, "phase": status.get("phase"), "started_utc": status.get("startTime"),
               "node": nodes.get(node), "qos": status.get("qosClass"), "containers": {}}
        statuses = {c.get("name"): c for c in status.get("containerStatuses") or []}
        for c in spec.get("containers") or []:
            cname = c.get("name") if re.fullmatch(r"[a-z][a-z0-9-]{0,40}", c.get("name") or "") else "other"
            cs = statuses.get(c.get("name")) or {}
            last = (cs.get("lastState") or {}).get("terminated") or {}
            image = c.get("image") or ""
            image_id = cs.get("imageID") or ""
            env, refs = {}, []
            for e in c.get("env") or []:
                shown = knob(e.get("name"), e.get("value") if "valueFrom" not in e else None)
                if shown:
                    env[e["name"]] = shown
            for src in c.get("envFrom") or []:
                if "configMapRef" in src:
                    ref = (src["configMapRef"] or {}).get("name")
                    if ref and re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,62}", ref):
                        refs.append("configmap:" + ref)
                        maps.setdefault(ref, set()).add(key)
                elif "secretRef" in src:
                    refs.append("secret:not_read")
            resources = c.get("resources") or {}
            row["containers"][cname] = {
                "image": image.rsplit("/", 1)[-1][:120],
                "image_digest": (re.search(r"sha256:[0-9a-f]{12}", image_id) or [None])[0],
                "ready": cs.get("ready"), "restarts": cs.get("restartCount"),
                "started_utc": ((cs.get("state") or {}).get("running") or {}).get("startedAt"),
                "previous_started_utc": last.get("startedAt"),
                "state": next(iter(cs.get("state") or {}), None),
                "waiting_reason": ((cs.get("state") or {}).get("waiting") or {}).get("reason"),
                "last_termination": {"reason": last.get("reason"), "exit_code": last.get("exitCode"),
                                     "finished_utc": last.get("finishedAt")} if last else None,
                "requests": {k2: v for k2, v in (resources.get("requests") or {}).items() if k2 in ("cpu", "memory", "ephemeral-storage")},
                "limits": {k2: v for k2, v in (resources.get("limits") or {}).items() if k2 in ("cpu", "memory", "ephemeral-storage")},
                "env_tuning": env, "env_sources": refs,
            }
        out[key] = row
    result["pods"] = out
    result["configmaps"] = {}
    for ref, users in maps.items():
        data, state = workers.command(k + ["-n", NS, "get", "configmap", ref, "-o", "json"], 20)
        entry = {"status": state, "used_by_pods": len(users)}
        if state == "ok":
            try:
                values = json.loads(data).get("data") or {}
                entry["tuning"] = {n: knob(n, v) for n, v in sorted(values.items()) if knob(n, v)}
                entry["other_keys"] = len(values) - len(entry["tuning"])
            except (ValueError, AttributeError):
                entry["status"] = "unrecognized_response"
        result["configmaps"][ref] = entry
    seen = set()
    for row in out.values():
        for c in row["containers"].values():
            seen.update(c["env_tuning"])
    for entry in result["configmaps"].values():
        seen.update(entry.get("tuning", {}))
    result["known_knobs_not_set"] = sorted(knobs.KNOWN - seen)
    result["set_knobs_not_known_to_the_backend"] = sorted(n for n in seen if n not in knobs.KNOWN)
    result["open_files"] = open_files(k, [n for n in names], names) if allow_exec else {"status": "exec_not_attempted"}
    return result


def open_files(k, pods_, names):
    """Read-only: /proc/1/limits and the /proc/1/fd listing of each backup worker. Skipped if exec is denied."""
    allowed = can_i(k, "create", "pods", NS, "exec")
    if allowed != "yes":
        return {"status": "exec_" + allowed}

    def one(pod):
        res = {}
        data, state = workers.command(k + ["-n", NS, "exec", pod, "-c", "backup-worker", "--", "cat", "/proc/1/limits"], 15)
        res["limits_status"] = state
        for line in (data or b"").decode(errors="replace").splitlines():
            m = re.match(r"Max open files\s+(\S+)\s+(\S+)", line)
            if m:
                res["soft"], res["hard"] = m[1], m[2]
            m = re.match(r"Max processes\s+(\S+)\s+(\S+)", line)
            if m:
                res["max_processes_soft"] = m[1]
        data, state = workers.command(k + ["-n", NS, "exec", pod, "-c", "backup-worker", "--", "ls", "/proc/1/fd"], 15)
        res["fd_status"] = state
        if state == "ok":
            res["open_fds"] = len(data.split())
        return names[pod], res

    with ThreadPoolExecutor(max_workers=4) as pool:
        return {"status": "ok", "workers": dict(pool.map(one, sorted(pods_)))}


def storage_versions(k):
    """Image tags of SeaweedFS or other S3 gateway pods, wherever the current identity can list them."""
    found, statuses = Counter(), {}
    fields = 'jsonpath={range .items[*]}{range .spec.containers[*]}{.image}{"\\n"}{end}{end}'
    for scope in (["--all-namespaces"], ["-n", NS], ["-n", "seaweedfs"], ["-n", "storage"]):
        data, state = workers.command(k + ["get", "pods"] + scope + ["-o", fields], 25)
        statuses[" ".join(scope)] = state
        for image in (data or b"").decode(errors="replace").split():
            base = image.rsplit("/", 1)[-1]
            if re.search(r"(?i)seaweed|minio|s3", base):
                found[base[:120]] += 1
        if state == "ok" and scope == ["--all-namespaces"]:
            break
    return {"listing": statuses, "storage_images": dict(found)}


def pooler(k):
    data, state = workers.command(k + ["-n", "databases", "get", "poolers.postgresql.cnpg.io", "-o", "json"], 20)
    if state != "ok":
        return {"status": state}
    try:
        items = json.loads(data)["items"]
    except (ValueError, KeyError, TypeError):
        return {"status": "unrecognized_response"}
    out = []
    for p in items:
        spec = p.get("spec") or {}
        bouncer = spec.get("pgbouncer") or {}
        params = {n: v for n, v in (bouncer.get("parameters") or {}).items()
                  if re.fullmatch(r"[a-z_]{1,40}", n) and re.fullmatch(r"[0-9a-z_.]{1,20}", str(v))}
        out.append({"type": spec.get("type"), "instances": spec.get("instances"),
                    "pool_mode": bouncer.get("poolMode"), "parameters": params})
    return {"status": "ok", "poolers": out}


# --------------------------------------------------------------------------- database

def q(sql, seconds=7, statement_s=5):
    """Bounded read-only query. Proceeds under I/O pressure; stops on connection pressure or role limits. A query with a
    longer statement limit (facts.collect) is not repeated after a timeout."""
    if not sql.strip().startswith(("WITH ", "SELECT ")) or ";" in sql:
        raise ValueError("unexpected query")
    cmd = incident.transaction("SELECT row_to_json(review_row) FROM (" + sql + ") review_row", seconds)
    data, status = db_read.pg(cmd, max(seconds, statement_s) + 8, activity=True, retry_statement=statement_s <= 5, statement_s=statement_s)
    if status != "ok":
        return {"status": status, "rows": []}
    rows = []
    try:
        for line in data.splitlines():
            rows.append(json.loads(line))
    except ValueError:
        return {"status": "unexpected_response", "rows": []}
    return {"status": "ok", "rows": rows}


def lit(ts):
    return "TIMESTAMP '" + dt.datetime.fromtimestamp(ts, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S") + "'"


TABLES = ("snapshots", "snapshot_items", "chat_inventory_items", "snapshot_chat_inventories", "snapshot_overlay_removals",
          "provider_work", "provider_work_units", "jobs", "chat_capture_attempts", "chat_item_versions",
          "chat_inventories", "chat_threads", "archive_item_work", "archive_folder_work", "resources", "job_logs")
SETTINGS = ("server_version", "server_version_num", "max_connections", "shared_buffers", "work_mem", "maintenance_work_mem",
            "effective_cache_size", "random_page_cost", "effective_io_concurrency", "statement_timeout", "lock_timeout",
            "idle_in_transaction_session_timeout", "idle_session_timeout", "deadlock_timeout", "max_wal_size",
            "checkpoint_timeout", "autovacuum", "autovacuum_max_workers", "autovacuum_naptime",
            "autovacuum_vacuum_scale_factor", "autovacuum_analyze_scale_factor", "autovacuum_vacuum_cost_limit",
            "default_statistics_target", "max_parallel_workers_per_gather", "max_parallel_workers", "jit",
            "track_io_timing", "log_lock_waits", "log_min_duration_statement", "synchronous_commit", "wal_level",
            "max_locks_per_transaction", "temp_buffers", "huge_pages", "enable_partitionwise_join")
VOCAB = set("""count sum max min coalesce now interval exists distinct group having case when then else end between like ilike
cast array unnest json_build_object jsonb_build_object extra_data chat_id chat_hash item_type logical_key version_id inventory_id
capture_attempt_id coverage_status finished_at uploaded_bytes live_new_items attempts unit_key kind waited_s deadline_at
receipt_id checkpoint item_count bytes_total completed_at duration_secs requeue_count object_id content_hash blob_path
overlay_base_id is_deleted parent_external_id content_size backend_id staged_inventory_id evidence evidence_history
failure_reason reused_inventory expires_at queue_entered_at parent_settle_pending protocol_version leaf_key weight""".split())
lock_evidence.WORDS.update(VOCAB | set(TABLES) | {"snapshot_overlay_removals", "chat_threads", "job_logs"})
APP = re.compile(r"[a-z][a-z0-9_.-]{0,30}")


def _app(value):
    if not value:
        return None
    return value if APP.fullmatch(value) and not re.search(r"\d{3,}|-[a-z0-9]{5}$", value) else "other"


def activity():
    sql = """SELECT statement_timestamp() AS seen,a.pid,a.state,a.wait_event_type,a.wait_event,a.backend_type,a.application_name AS app,
      round(extract(epoch FROM statement_timestamp()-a.xact_start)::numeric,1) AS xact_age_s,
      round(extract(epoch FROM statement_timestamp()-a.query_start)::numeric,1) AS query_age_s,
      round(extract(epoch FROM statement_timestamp()-a.state_change)::numeric,1) AS state_age_s,
      a.backend_xid IS NOT NULL AS has_xid,left(a.query,8192) AS query,pg_catalog.pg_blocking_pids(a.pid) AS blocked_by
      FROM pg_catalog.pg_stat_activity a
      WHERE a.pid<>pg_backend_pid() AND (a.datname=current_database() OR a.datname IS NULL)
        AND (a.state IS DISTINCT FROM 'idle' OR a.backend_type<>'client backend')
      ORDER BY a.xact_start NULLS LAST LIMIT 301"""
    r = q(sql)
    if r["status"] == "permission_denied":
        r = q(sql.replace("pg_catalog.pg_blocking_pids(a.pid)", "NULL::integer[]"))
    rows, pairs = [], []
    for x in r["rows"][:300]:
        key = lock_evidence.process_key(x.get("pid"))
        blockers = [lock_evidence.process_key(p) for p in (x.get("blocked_by") or [])]
        pairs.extend({"waiting": key, "blocking": b} for b in blockers)
        rows.append({"session": key, "state": x.get("state"), "wait_event_type": x.get("wait_event_type"),
                     "wait_event": x.get("wait_event"), "backend_type": x.get("backend_type"), "app": _app(x.get("app")),
                     "xact_age_s": x.get("xact_age_s"), "query_age_s": x.get("query_age_s"),
                     "state_age_s": x.get("state_age_s"), "has_xid": x.get("has_xid"),
                     "query_template": lock_evidence.template(x.get("query")) if x.get("backend_type") == "client backend" else None,
                     "blocked_by": blockers})
    states = Counter()
    total = q("""SELECT coalesce(state,'background') AS state,count(*) AS n,
      current_setting('max_connections')::int AS max_connections FROM pg_catalog.pg_stat_activity GROUP BY 1""")
    for x in total["rows"]:
        states[x["state"]] = x["n"]
    return {"status": r["status"], "utc": workers.iso(time.time()), "sessions": rows, "blocking_pairs": pairs,
            "capped": len(r["rows"]) > 300, "connections_by_state": dict(states),
            "max_connections": (total["rows"] or [{}])[0].get("max_connections")}


def database_state():
    out = {}
    r = q("SELECT name,setting,unit,source FROM pg_catalog.pg_settings WHERE name IN (%s)" % ",".join("'%s'" % s for s in SETTINGS))
    out["settings"] = {"status": r["status"], "rows": r["rows"]}
    r = q("""SELECT d.datname IS NOT NULL AS database_level,r.rolname IS NOT NULL AS role_level,
      md5(coalesce(r.rolname,'')) AS role_key,s.setconfig FROM pg_catalog.pg_db_role_setting s
      LEFT JOIN pg_catalog.pg_database d ON d.oid=s.setdatabase LEFT JOIN pg_catalog.pg_roles r ON r.oid=s.setrole
      WHERE s.setdatabase IN (0,(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database()))""")
    rows = []
    for x in r["rows"]:
        kept = {}
        for item in x.get("setconfig") or []:
            name, _, value = str(item).partition("=")
            if name in SETTINGS or name in ("search_path",):
                kept[name] = value if re.fullmatch(r"[A-Za-z0-9_., $\"-]{0,60}", value) else "[withheld]"
        rows.append({"database_level": x["database_level"], "role_level": x["role_level"],
                     "role_key": (x.get("role_key") or "")[:10], "settings": kept})
    out["role_and_database_overrides"] = {"status": r["status"], "rows": rows}
    r = q("SELECT version_num FROM alembic_version")
    out["alembic_version"] = {"status": r["status"], "versions": [x["version_num"] for x in r["rows"]
                                                                  if re.fullmatch(r"[0-9a-zA-Z_]{1,64}", str(x["version_num"]))]}
    r = q("""SELECT locktype,mode,granted,count(*) AS n,
      count(*) FILTER(WHERE NOT granted AND relation IS NOT NULL) AS waiting_on_relation
      FROM pg_catalog.pg_locks GROUP BY 1,2,3 ORDER BY 4 DESC LIMIT 200""")
    out["locks_summary"] = r
    names = ",".join("'%s'" % t for t in TABLES)
    r = q("""SELECT c.relname AS waited_relation,l.mode,count(*) AS waiting FROM pg_catalog.pg_locks l
      JOIN pg_catalog.pg_class c ON c.oid=l.relation WHERE NOT l.granted GROUP BY 1,2 ORDER BY 3 DESC LIMIT 50""")
    out["lock_waits_by_relation"] = {"status": r["status"], "rows": [
        x if x["waited_relation"] in TABLES or re.fullmatch(r"[a-z_]{1,63}", x["waited_relation"] or "") else dict(x, waited_relation="other")
        for x in r["rows"]]}
    r = q("""SELECT s.relname AS table_name,s.n_live_tup,s.n_dead_tup,s.n_mod_since_analyze,s.last_analyze,s.last_autoanalyze,
      s.last_vacuum,s.last_autovacuum,s.seq_scan,s.idx_scan,s.n_tup_ins,s.n_tup_upd,s.n_tup_del,s.n_tup_hot_upd,
      pg_catalog.pg_relation_size(s.relid) AS table_bytes,pg_catalog.pg_indexes_size(s.relid) AS index_bytes,
      pg_catalog.pg_total_relation_size(s.relid) AS total_bytes
      FROM pg_catalog.pg_stat_user_tables s WHERE s.relname IN (%s)
         OR s.relname ~ '^(snapshot_items|chat_inventory_items|chat_item_versions)_' ORDER BY total_bytes DESC LIMIT 400""" % names, 10)
    out["tables"] = r
    r = q("""SELECT s.relname AS table_name,s.indexrelname AS index_name,s.idx_scan,s.idx_tup_read,
      pg_catalog.pg_relation_size(s.indexrelid) AS index_bytes,i.indisvalid AS valid
      FROM pg_catalog.pg_stat_user_indexes s JOIN pg_catalog.pg_index i ON i.indexrelid=s.indexrelid
      WHERE s.relname IN (%s) ORDER BY index_bytes DESC LIMIT 400""" % names, 10)
    out["indexes"] = r
    r = q("SELECT current_setting('server_version_num') AS server_version_num,pg_catalog.pg_postmaster_start_time() AS started,"
          "pg_catalog.pg_is_in_recovery() AS replica,current_setting('transaction_read_only') AS read_only")
    out["server"] = r
    ext = q("SELECT n.nspname AS schema FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace "
            "WHERE e.extname='pg_stat_statements'")
    if ext["status"] == "ok" and ext["rows"] and re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", ext["rows"][0].get("schema") or ""):
        r = q("SELECT calls,round(total_exec_time::numeric) AS total_ms,round(mean_exec_time::numeric,1) AS mean_ms,"
              "round(max_exec_time::numeric) AS max_ms,rows,shared_blks_read,temp_blks_written,query FROM %s.pg_stat_statements "
              "ORDER BY total_exec_time DESC LIMIT 40" % ext["rows"][0]["schema"], 10)
        for x in r.get("rows") or []:
            x["query"] = lock_evidence.template(x.get("query") or "")
        out["pg_stat_statements"] = r
    else:
        out["pg_stat_statements"] = {"status": "extension_not_installed" if ext["status"] == "ok" else ext["status"]}
    return out


def events(k):
    """Kubernetes events in the worker and database namespaces: reasons only (OOM, eviction, probe, back-off, pressure)."""
    out = {}
    for ns in (NS, "databases"):
        data, state = workers.command(k + ["-n", ns, "get", "events", "-o", "json"], 30)
        if state != "ok":
            out[ns] = {"status": state}
            continue
        try:
            items = json.loads(data).get("items") or []
        except ValueError:
            out[ns] = {"status": "unrecognized_response"}
            continue
        groups = {}
        for e in items:
            obj = e.get("involvedObject") or {}
            name = obj.get("name") or ""
            app = re.sub(r"-[a-z0-9]{8,10}-[a-z0-9]{5}$|-[a-z0-9]{5}$|-\d+$", "", name) if re.fullmatch(r"[a-z0-9.-]{1,120}", name) else "other"
            key = (e.get("type"), e.get("reason"), obj.get("kind"), app[:60], scrub(e.get("message") or "", 160))
            g = groups.setdefault(key, {"count": 0, "last_utc": None})
            g["count"] += e.get("count") or 1
            g["last_utc"] = max(filter(None, (g["last_utc"], e.get("lastTimestamp") or e.get("eventTime"))), default=None)
        out[ns] = {"status": "ok", "events": [dict(zip(("type", "reason", "kind", "object", "message"), k2), **v)
                                              for k2, v in sorted(groups.items(), key=lambda kv: -kv[1]["count"])[:300]]}
    return out


PILOT_SQL = """WITH pref(pilot,lo,hi) AS (VALUES {values}),
anchor AS MATERIALIZED (SELECT DISTINCT p.pilot,r.parent_resource_id AS parent,r.tenant_id
  FROM pref p JOIN snapshots s ON s.id BETWEEN p.lo AND p.hi JOIN resources r ON r.id=s.resource_id
  WHERE r.type::text='USER_CHATS' AND r.parent_resource_id IS NOT NULL)
SELECT pilot,parent::text AS parent,tenant_id::text AS tenant_id FROM anchor"""


def pilots():
    values = ",".join("('%s','%s-0000-0000-0000-000000000000'::uuid,'%s-ffff-ffff-ffff-ffffffffffff'::uuid)" % (tag[0], prefix, prefix)
                      for prefix, tag in stalls.REPORT.items())
    r = q(PILOT_SQL.format(values=values), 10)
    found, tenants = {}, set()
    for x in r["rows"]:
        if incident.UUID.fullmatch(x.get("parent") or "") and incident.UUID.fullmatch(x.get("tenant_id") or ""):
            found.setdefault(x["pilot"], set()).add(x["parent"])
            tenants.add(x["tenant_id"])
    mapping = {p: next(iter(v)) for p, v in found.items() if len(v) == 1}
    status = r["status"] if r["status"] != "ok" else "ok" if mapping and len(tenants) == 1 else "mixed_tenants" if len(tenants) > 1 else "no_pilot_anchor"
    return mapping, (tenants.pop() if len(tenants) == 1 else None), {"status": status, "pilots_found": sorted(mapping),
                                                                         "ambiguous": sorted(p for p, v in found.items() if len(v) > 1)}


REASON = "coalesce(s.extra_data->>'failure_reason',s.extra_data->>'degraded_reason',s.extra_data->>'error')"
NUMBERS = """(SELECT json_object_agg(e.key,e.value) FROM json_each(CASE WHEN json_typeof(s.extra_data)='object' THEN s.extra_data ELSE '{}'::json END) e
     WHERE json_typeof(e.value) IN ('number','boolean')) AS numbers,
   (SELECT json_object_agg(e.key||'.'||f.key,f.value) FROM json_each(CASE WHEN json_typeof(s.extra_data)='object' THEN s.extra_data ELSE '{}'::json END) e
     CROSS JOIN LATERAL json_each(CASE WHEN json_typeof(e.value)='object' THEN e.value ELSE '{}'::json END) f
     WHERE json_typeof(f.value) IN ('number','boolean') AND e.key ~ '^[a-z][a-z0-9_]{0,60}$') AS nested,
   (SELECT json_agg(e.key) FROM json_each(CASE WHEN json_typeof(s.extra_data)='object' THEN s.extra_data ELSE '{}'::json END) e) AS keys"""


def _numbers(row):
    out = {}
    for field in ("numbers", "nested"):
        for key, value in (row.pop(field, None) or {}).items():
            if re.fullmatch(r"[a-z][a-z0-9_]{0,60}(?:\.[a-z][a-z0-9_]{0,60})?", key) and isinstance(value, (int, float, bool)):
                out[key] = value
    keys = [k for k in (row.pop("keys", None) or []) if re.fullmatch(r"[a-z][a-z0-9_]{0,60}", str(k))]
    return out, sorted(keys)


def runs(since, mapping, tenant):
    """Every snapshot of the six pilot users in the window, all resource types."""
    if not mapping:
        return {"status": "no_pilot_anchor", "rows": []}
    users = ",".join("('%s','%s'::uuid)" % (p, parent) for p, parent in sorted(mapping.items()))
    sql = """WITH u(pilot,parent) AS (VALUES {users}),
    sib AS MATERIALIZED (SELECT u.pilot,r.id,r.type::text AS kind FROM u JOIN resources r
        ON (r.parent_resource_id=u.parent OR r.id=u.parent) AND r.tenant_id='{tenant}'::uuid)
    SELECT sib.pilot,sib.kind,s.id::text AS sid,s.status::text AS status,s.type::text AS run_type,s.started_at,s.completed_at,
      s.duration_secs,round(extract(epoch FROM coalesce(s.completed_at,statement_timestamp() AT TIME ZONE 'UTC')-s.started_at)::numeric) AS wall_s,
      s.item_count,s.new_item_count,s.bytes_added,s.bytes_total,s.requeue_count,s.overlay_base_id IS NOT NULL AS overlay,
      {reason} AS reason,{numbers},
      (SELECT count(*) FROM provider_work w WHERE w.snapshot_id=s.id) AS work_rows,
      (SELECT max(w.generation) FROM provider_work w WHERE w.snapshot_id=s.id) AS turns,
      (SELECT string_agg(DISTINCT w.state,',') FROM provider_work w WHERE w.snapshot_id=s.id) AS work_states,
      (SELECT string_agg(DISTINCT w.last_reason,',') FROM provider_work w WHERE w.snapshot_id=s.id) AS work_reasons,
      j.status::text AS job_status
    FROM sib JOIN snapshots s ON s.resource_id=sib.id LEFT JOIN jobs j ON j.id=s.job_id
    WHERE s.started_at>={since} OR s.completed_at>={since} OR s.status::text IN ('IN_PROGRESS','PENDING','RUNNING','QUEUED')
    ORDER BY sib.pilot,sib.kind,s.started_at LIMIT 3001""".format(users=users, tenant=tenant, reason=REASON,
                                                                numbers=NUMBERS, since=lit(since))
    r = q(sql, 12)
    rows = []
    for x in r["rows"][:3000]:
        x["snapshot"] = anon(x.pop("sid"))
        x["numbers"], x["extra_data_keys"] = _numbers(x)
        x["reason"] = reason_class(x.get("reason"))
        x["work_reasons"] = ",".join(_label(v) or "" for v in (x.get("work_reasons") or "").split(",")) or None
        rows.append(x)
    return {"status": r["status"], "rows": rows, "capped": len(r["rows"]) > 3000}


def chat_detail(since, mapping, tenant):
    """Per pilot chat snapshot: attempts, coverage, capture errors and the chat type of 403 message reads."""
    if not mapping:
        return {"status": "no_pilot_anchor"}
    users = ",".join("('%s','%s'::uuid)" % (p, parent) for p, parent in sorted(mapping.items()))
    scope = """WITH u(pilot,parent) AS (VALUES {users}),
    snaps AS MATERIALIZED (SELECT u.pilot,s.id,r.tenant_id FROM u JOIN resources r ON r.parent_resource_id=u.parent
        AND r.tenant_id='{tenant}'::uuid AND r.type::text='USER_CHATS' JOIN snapshots s ON s.resource_id=r.id
        WHERE s.started_at>={since} OR s.completed_at>={since} OR s.status::text='IN_PROGRESS') """.format(
        users=users, tenant=tenant, since=lit(since))
    out = {}
    parts = {
        "attempts": """SELECT n.pilot,n.id::text AS sid,a.state,a.reused_inventory,count(*) AS attempts,count(DISTINCT a.chat_id) AS chats,
            max(a.generation) AS max_generation,
            CASE WHEN a.failure_reason IS NULL THEN NULL WHEN a.failure_reason LIKE 'chat_export_fallback%%' THEN a.failure_reason
              WHEN a.failure_reason ~* '403|forbidden' THEN 'forbidden' WHEN a.failure_reason ~* '404' THEN 'not_found'
              WHEN a.failure_reason ~* 'moved|changed' THEN 'movement' WHEN a.failure_reason ~* 'timeout|57014' THEN 'timeout'
              WHEN a.failure_reason ~* 'rejected' THEN 'rejected' ELSE 'other' END AS failure_kind
            FROM snaps n JOIN chat_capture_attempts a ON a.snapshot_id=n.id GROUP BY 1,2,3,4,8 ORDER BY 1,2 LIMIT 2001""",
        "coverage": """SELECT n.pilot,n.id::text AS sid,c.coverage_status,count(*) AS chats,sum(c.uploaded_bytes) AS uploaded_bytes,
            sum(c.live_new_items) AS live_new_items,count(*) FILTER(WHERE c.live_new_items=0) AS unchanged_chats,
            round(percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM c.finished_at-c.started_at))::numeric,2) AS p50_s,
            round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM c.finished_at-c.started_at))::numeric,2) AS p95_s,
            round(max(extract(epoch FROM c.finished_at-c.started_at))::numeric,2) AS max_s,
            min(c.started_at) AS first_started,max(c.finished_at) AS last_finished
            FROM snaps n JOIN snapshot_chat_inventories c ON c.snapshot_id=n.id GROUP BY 1,2,3 ORDER BY 1,2 LIMIT 2001""",
        "capture_errors": """, bad AS MATERIALIZED (
              SELECT n.pilot,n.id AS sid,n.tenant_id,a.chat_id,a.evidence_history FROM snaps n JOIN chat_capture_attempts a ON a.snapshot_id=n.id
              WHERE a.state IN ('FAILED','PARTIAL') OR EXISTS (SELECT 1 FROM snapshot_chat_inventories c
                 WHERE c.capture_attempt_id=a.id AND c.coverage_status='PARTIAL') LIMIT 20001)
            SELECT b.pilot,b.sid::text AS sid,e.obj->>'phase' AS phase,
              coalesce(e.obj->>'status_code',e.obj->>'lookup_status') AS http,e.obj->>'provider_code' AS code,
              e.obj->>'error_type' AS error_class,e.obj->>'lookup_stage' AS lookup_stage,e.obj->>'settled_as' AS settled_as,count(*) AS errors,count(DISTINCT b.chat_id) AS chats,
              min(t.chat_type) AS some_chat_type,count(DISTINCT t.chat_type) AS chat_types,
              (array_agg(DISTINCT left(e.obj->>'provider_request_id',64)) FILTER (WHERE e.obj->>'provider_request_id' IS NOT NULL))[1:5] AS request_ids
            FROM bad b CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(b.evidence_history)='array' THEN b.evidence_history ELSE '[]'::json END) h(obj)
            CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(h.obj->'capture_errors')='array' THEN h.obj->'capture_errors' ELSE '[]'::json END) e(obj)
            LEFT JOIN chat_threads t ON t.tenant_id=b.tenant_id AND t.chat_id=b.chat_id
            GROUP BY 1,2,3,4,5,6,7,8 ORDER BY 9 DESC LIMIT 2001""",
        "denied_chat_types": """, denied AS MATERIALIZED (
              SELECT DISTINCT n.tenant_id,a.chat_id FROM snaps n JOIN chat_capture_attempts a ON a.snapshot_id=n.id
              CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(a.evidence_history)='array' THEN a.evidence_history ELSE '[]'::json END) h(obj)
              CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(h.obj->'capture_errors')='array' THEN h.obj->'capture_errors' ELSE '[]'::json END) e(obj)
              WHERE e.obj->>'phase'='message_enumeration' AND e.obj->>'status_code'='403' LIMIT 20001)
            SELECT coalesce(t.chat_type,'unknown') AS chat_type,count(*) AS chats FROM denied d
            LEFT JOIN chat_threads t ON t.tenant_id=d.tenant_id AND t.chat_id=d.chat_id GROUP BY 1 ORDER BY 2 DESC LIMIT 50""",
        "work": """SELECT n.pilot,n.id::text AS sid,w.state,w.generation,w.last_reason,w.parent_settle_pending,
            w.continuation->>'stall_strikes' AS stall_strikes,w.continuation->>'no_progress_turns' AS no_progress_turns,
            round(extract(epoch FROM coalesce(w.completed_at,now())-w.created_at)::numeric) AS work_age_s,
            (SELECT count(*) FROM provider_work_units x WHERE x.work_id=w.id) AS units,
            (SELECT count(*) FROM provider_work_units x WHERE x.work_id=w.id AND x.state<>'COMPLETED') AS open_units,
            (SELECT round(sum(x.waited_s)::numeric,1) FROM provider_work_units x WHERE x.work_id=w.id) AS units_waited_s
            FROM snaps n JOIN provider_work w ON w.snapshot_id=n.id ORDER BY 1,2 LIMIT 2001""",
        "overlay_removals": """SELECT n.pilot,n.id::text AS sid,o.item_type,count(*) AS removals
            FROM snaps n JOIN snapshot_overlay_removals o ON o.snapshot_id=n.id GROUP BY 1,2,3 LIMIT 2001""",
    }
    for name, sql in parts.items():
        r = q(scope + sql, 12)
        rows = []
        for x in r["rows"][:2000]:
            if "sid" in x:
                x["snapshot"] = anon(x.pop("sid"))
            for f in ("failure_kind", "phase", "code", "error_class", "lookup_stage", "settled_as", "last_reason", "item_type", "chat_type", "some_chat_type"):
                if f in x and x[f] is not None:
                    x[f] = _label(str(x[f]))
            if "request_ids" in x:
                x["request_ids"] = [incident.request_id(v, incident.MASK) for v in (x["request_ids"] or [])
                                    if incident.UUID.fullmatch(v or "")]
            rows.append(x)
        out[name] = {"status": r["status"], "rows": rows, "capped": len(r["rows"]) > 2000}
    return out


def archive_detail(since, mapping, tenant):
    if not mapping:
        return {"status": "no_pilot_anchor"}
    users = ",".join("('%s','%s'::uuid)" % (p, parent) for p, parent in sorted(mapping.items()))
    scope = """WITH u(pilot,parent) AS (VALUES {users}),
    snaps AS MATERIALIZED (SELECT u.pilot,s.id FROM u JOIN resources r ON r.parent_resource_id=u.parent
        AND r.tenant_id='{tenant}'::uuid AND r.type::text='USER_ARCHIVE' JOIN snapshots s ON s.resource_id=r.id
        WHERE s.started_at>={since} OR s.completed_at>={since} OR s.status::text='IN_PROGRESS') """.format(
        users=users, tenant=tenant, since=lit(since))
    out = {}
    for name, sql in {
        "folders": """SELECT n.pilot,n.id::text AS sid,f.phase,f.state,f.gap_kind,count(*) AS scopes,
            sum(f.declared_count) AS declared,sum(f.observed_count) AS observed,
            sum(greatest(f.declared_count-f.observed_count,0)) AS short_by,sum(f.error_count) AS errors,
            count(*) FILTER(WHERE f.restart_count>0) AS restarted
            FROM snaps n JOIN archive_folder_work f ON f.snapshot_id=n.id GROUP BY 1,2,3,4,5 LIMIT 2001""",
        "items": """SELECT n.pilot,n.id::text AS sid,a.state,count(*) AS items FROM snaps n
            JOIN archive_item_work a ON a.snapshot_id=n.id GROUP BY 1,2,3 LIMIT 2001""",
    }.items():
        r = q(scope + sql, 12)
        rows = []
        for x in r["rows"][:2000]:
            x["snapshot"] = anon(x.pop("sid"))
            for f in ("phase", "state", "gap_kind"):
                if x.get(f) is not None:
                    x[f] = _label(str(x[f]))
            rows.append(x)
        out[name] = {"status": r["status"], "rows": rows}
    return out


def tenant_overview(since):
    """All resource types in the window, every tenant (anonymous key). No pilot anchor required."""
    sql = """SELECT md5(r.tenant_id::text) AS tenant_key,r.type::text AS kind,s.status::text AS status,s.type::text AS run_type,
      count(*) AS snapshots,sum(s.item_count) AS items,sum(s.new_item_count) AS new_items,sum(s.bytes_added) AS bytes_added,
      round(avg(extract(epoch FROM s.completed_at-s.started_at))::numeric) AS avg_s,
      round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM s.completed_at-s.started_at))::numeric) AS p95_s,
      round(max(extract(epoch FROM coalesce(s.completed_at,statement_timestamp() AT TIME ZONE 'UTC')-s.started_at))::numeric) AS max_s,
      sum(s.requeue_count) AS requeues
      FROM resources r CROSS JOIN LATERAL (SELECT * FROM snapshots x WHERE x.resource_id=r.id
        AND x.created_at>={since}-interval '2 days') s
      WHERE s.started_at>={since} OR s.completed_at>={since} OR s.status::text='IN_PROGRESS'
      GROUP BY 1,2,3,4 ORDER BY 1,2,3 LIMIT 2001""".format(since=lit(since))
    r = q(sql, 15)
    for x in r["rows"]:
        x["tenant_key"] = (x.get("tenant_key") or "")[:10]
    reasons = q("""SELECT r.type::text AS kind,s.status::text AS status,{reason} AS reason,count(*) AS snapshots
      FROM resources r CROSS JOIN LATERAL (SELECT * FROM snapshots x WHERE x.resource_id=r.id
        AND x.created_at>={since}-interval '2 days') s
      WHERE (s.started_at>={since} OR s.completed_at>={since}) AND s.status::text IN ('PARTIAL','FAILED','CANCELLED')
      GROUP BY 1,2,3 ORDER BY 4 DESC LIMIT 501""".format(reason=REASON, since=lit(since)), 15)
    grouped = Counter()
    for x in reasons["rows"]:
        grouped[(x["kind"], x["status"], reason_class(x.get("reason")))] += x["snapshots"]
    return {"status": r["status"], "rows": r["rows"][:2000], "reasons_status": reasons["status"],
            "reasons": [{"kind": k[0], "status": k[1], "reason": k[2], "snapshots": n} for k, n in grouped.most_common(300)]}


WORST_SQL = """SELECT r.parent_resource_id::text AS parent,r.tenant_id::text AS tenant_id,
  count(*) FILTER (WHERE s.status::text NOT IN ('COMPLETED')) AS not_completed,
  max(extract(epoch FROM coalesce(s.completed_at,statement_timestamp() AT TIME ZONE 'UTC')-s.started_at)) AS wall
  FROM resources r JOIN snapshots s ON s.resource_id=r.id
  WHERE r.type::text IN ('USER_CHATS','USER_ARCHIVE') AND r.parent_resource_id IS NOT NULL
    AND (s.started_at>={since} OR s.completed_at>={since} OR s.status::text IN ('IN_PROGRESS','PENDING','RUNNING','QUEUED'))
  GROUP BY 1,2 ORDER BY 3 DESC,4 DESC NULLS LAST LIMIT 12"""


def worst_users(since):
    """No TM report snapshot matched: take the 12 users whose chat/archive runs in the window were worst
    (most not-COMPLETED, then longest), labelled U1-U12, from the tenant with the most of them."""
    r = q(WORST_SQL.format(since=lit(since)), 12)
    rows = [x for x in r["rows"] if incident.UUID.fullmatch(x.get("parent") or "") and incident.UUID.fullmatch(x.get("tenant_id") or "")]
    if not rows:
        return {}, None, {"status": r["status"] if r["status"] != "ok" else "no_chat_or_archive_runs_in_window"}
    tenant = Counter(x["tenant_id"] for x in rows).most_common(1)[0][0]
    mapping = {"U%d" % n: x["parent"] for n, x in enumerate((x for x in rows if x["tenant_id"] == tenant), 1)}
    return mapping, tenant, {"status": "ok", "users": sorted(mapping), "rule": "12 worst chat/archive users in the window"}


PILOTS = ({}, None)   # (pilot letter -> parent resource id, tenant id) once database() resolved them


def database(since):
    """Live activity, the pilot anchor and the durable facts first (build 3: they answer the open questions and
    must not lose the database budget to later sections), then the rest. Each part records its own status."""
    import facts
    result = {"utc": workers.iso(time.time())}
    try:
        result["activity_1"] = activity()
    except Exception as exc:
        result["activity_1"] = {"status": "collector_error", "error": type(exc).__name__}
    try:
        mapping, tenant, result["pilot_anchor"] = pilots()
    except Exception as exc:
        mapping, tenant, result["pilot_anchor"] = {}, None, {"status": "collector_error", "error": type(exc).__name__}
    if not mapping:
        try:
            mapping, tenant, fallback = worst_users(since)
            result["pilot_anchor"]["fallback"] = fallback
        except Exception as exc:
            result["pilot_anchor"]["fallback"] = {"status": "collector_error", "error": type(exc).__name__}
    global PILOTS
    PILOTS = (mapping, tenant)
    try:
        result["facts"] = facts.collect(since, mapping, tenant)
    except Exception as exc:
        result["facts"] = {"status": "collector_error", "error": type(exc).__name__,
                           "where": [f"{f.name}:{f.lineno}" for f in __import__("traceback").extract_tb(exc.__traceback__)[-6:]]}
    for name, fn in (("state", database_state), ("overview", lambda: tenant_overview(since))):
        try:
            result[name] = fn()
        except Exception as exc:
            result[name] = {"status": "collector_error", "error": type(exc).__name__}
    for name, fn in (("pilot_runs", runs), ("pilot_chats", chat_detail), ("pilot_archive", archive_detail)):
        try:
            result[name] = fn(since, mapping, tenant) if tenant else {"status": result["pilot_anchor"]["status"]}
        except Exception as exc:
            result[name] = {"status": "collector_error", "error": type(exc).__name__}
    return result


# --------------------------------------------------------------------------- tail top-up for capped streams

def top_up(k, pod_reports, names):
    """For a stream cut by the byte or time budget, read its newest lines so the latest state is never lost."""
    done = {}
    for label, report in pod_reports.items():
        if not isinstance(report, dict) or report.get("status") not in ("byte_limit", "budget_exhausted", "timeout"):
            continue
        pod = next((p for p, n in names.items() if n == label.replace("-previous", "")), None)
        if not pod:
            continue
        previous = label.endswith("-previous")
        last = report.get("retained_to_utc")
        args = k + ["-n", NS, "logs", pod, "-c", "backup-worker", "--timestamps=true", "--tail=200000",
                    "--limit-bytes=" + str(64 * 1024 * 1024)] + (["--previous=true"] if previous else [])
        try:
            data, state = workers.command(args, 60)
        except Exception:
            data, state = None, "client_error"
        fed = 0
        for line in (data or b"").splitlines(True):
            when = workers.zulu(line[:40])
            if not when or (last and when <= last) or when < workers.iso(active.since):
                continue
            active.feed(line, when, label + "-tail")
            fed += 1
        done[label] = {"status": state, "lines_added_after_cut": fed}
    return done


# --------------------------------------------------------------------------- coverage and summary

NEW_731 = ("chat_link_overlay", "chat_link_chunk", "chat_link_fallback", "chat_db_busy", "chat_delta_bulk_linked",
           "chat_shared_alternate", "chat_incremental_linked")


def _st(block):
    return block.get("status", "ok") if isinstance(block, dict) else "missing"


def assess(data):
    """Per brief item a-h: collected / partial / failed, with the reason and the counts behind it."""
    db = data.get("review_database") or {}
    logs = data.get("review_logs") or {}
    pods_ = data.get("review_pods") or {}
    fam = {n: (logs.get("families") or {}).get(n, {}).get("count", 0) for n in FAMILY_NAMES}
    lines = logs.get("lines_seen", 0)
    runs_ = db.get("pilot_runs") or {}
    chats = db.get("pilot_chats") or {}
    out = {}

    def item(key, title, sources, missing=()):
        good = [n for n, ok, _ in sources if ok]
        bad = ["%s (%s)" % (n, why) for n, ok, why in sources if not ok]
        status = "collected" if not bad else "partial" if good else "failed"
        out[key] = {"title": title, "status": status, "collected": good, "not_collected": bad,
                    "not_collectable_automatically": list(missing)}

    logs_ok = lines > 0
    why_logs = "no worker log lines in the window" if not logs_ok else "0 lines in window"
    item("a", "Chat timing per snapshot", [
        ("chat_turn_phases log lines: %d" % fam["chat_turn_phases"], fam["chat_turn_phases"] > 0, why_logs),
        ("link/overlay/busy events: " + ", ".join("%s=%d" % (n, fam.get(n, 0)) for n in NEW_731), logs_ok,
         why_logs + "; zero counts mean the event was not emitted (older build or path not taken)"),
        ("chat_probe_shared/overlay_built: %d/%d" % (fam["chat_probe_shared"], fam["chat_overlay_built"]), logs_ok, why_logs),
        ("per-user wall time from the database", _st(runs_) == "ok", _st(runs_)),
        ("per-chat publication timings from the database", _st(chats.get("coverage")) == "ok", _st(chats.get("coverage") or chats)),
    ])
    item("b", "Chat failures grouped", [
        ("chat_capture_failure groups: %d lines" % fam["chat_capture_failure"], logs_ok, why_logs),
        ("chat_reference_trace: %d lines" % fam["chat_reference_trace"], logs_ok, why_logs),
        ("untrustedTarget by host and rule: %d lines" % fam["untrusted_target"], logs_ok, why_logs),
        ("direct message 403s with request ids: %d" % (logs.get("direct_message_403") or {}).get("responses", 0), logs_ok, why_logs),
        ("export fallback and getAllMessages rate", logs_ok, why_logs),
        ("Graph 429 / Retry-After / admission waits", logs_ok, why_logs),
        ("saved capture errors from the database", _st(chats.get("capture_errors")) == "ok", _st(chats.get("capture_errors") or chats)),
        ("chat type of 403 chats", _st(chats.get("denied_chat_types")) == "ok", _st(chats.get("denied_chat_types") or chats)),
    ], ["Microsoft's reason for a 403 or an unreachable attachment (needs a Microsoft support case with the request ids)"])
    dumps = (logs.get("task_dumps") or {}).get("dumps") or []
    item("c", "Stall and turn lifecycle", [
        ("provider_turn_* / held_wait / lease lines: %d/%d/%d" % (fam["provider_turn"], fam["provider_held_wait"], fam["provider_lease"]), logs_ok, why_logs),
        ("resource_stalled: %d" % fam["resource_stalled"], logs_ok, why_logs),
        ("task dumps: %d" % len(dumps), logs_ok, why_logs),
        ("live provider_work state for pilot chats", _st(chats.get("work")) == "ok", _st(chats.get("work") or chats)),
    ])
    item("d", "Per-snapshot results", [
        ("pilot runs from the database: %d" % len(runs_.get("rows") or []), _st(runs_) == "ok", _st(runs_)),
        ("all tenants' runs by type and status", _st(db.get("overview")) == "ok", _st(db.get("overview"))),
        ("archive folder and item state", _st((db.get("pilot_archive") or {}).get("folders")) == "ok", _st((db.get("pilot_archive") or {}).get("folders") or db.get("pilot_archive"))),
        ("resource_done lines from logs: %d" % fam["resource_done"], logs_ok, why_logs),
    ])
    state = db.get("state") or {}
    item("e", "Database at collection time", [
        ("non-idle sessions and blocking pairs (2 samples)", _st(db.get("activity_1")) == "ok", _st(db.get("activity_1"))),
        ("lock summary", _st(state.get("locks_summary")) == "ok", _st(state.get("locks_summary"))),
        ("settings and role overrides", _st(state.get("settings")) == "ok", _st(state.get("settings"))),
        ("table and index statistics", _st(state.get("tables")) == "ok", _st(state.get("tables"))),
        ("alembic and server version", _st(state.get("alembic_version")) == "ok", _st(state.get("alembic_version"))),
        ("PgBouncer pool mode", _st(data.get("review_pooler")) == "ok", _st(data.get("review_pooler"))),
    ])
    of = pods_.get("open_files") or {}
    item("f", "Pods and runtime", [
        ("restarts, OOMKilled, images, requests/limits", _st(pods_) == "ok", _st(pods_)),
        ("tuning knobs (configmap and env)", bool(pods_.get("configmaps")) or _st(pods_) == "ok", _st(pods_)),
        ("open-file limit and fd count", _st(of) == "ok", _st(of)),
        ("current CPU/memory", any(_st(data.get(k)) != "missing" and (data.get(k) or {}).get("worker", {}).get("usage")
                                   for k in ("sample_1_metrics", "sample_2_metrics")), "metrics API unavailable"),
    ])
    item("g", "Storage", [
        ("storage image versions", bool((data.get("review_storage") or {}).get("storage_images")),
         "no SeaweedFS/S3 pod visible to this identity (external S3 or other namespace)"),
        ("storage errors/breaker/slow PUT lines: %d" % fam["storage"], logs_ok, why_logs),
    ], ["Storage server-side logs and version when the S3 service runs outside this cluster"])
    item("h", "Other resource types in the window", [
        ("runs and reasons per type", _st(db.get("overview")) == "ok", _st(db.get("overview"))),
        ("throttle/open-files/download/upload lines: %d/%d/%d/%d" % (fam["throttle"], fam["open_files"],
                                                                      fam["graph_download_failed"], fam["upload_failed"]), logs_ok, why_logs),
    ])
    return out


def retention(data):
    """Per worker stream: first line kubectl still had vs container start. A gap means the head of the log rotated."""
    out, pods_ = [], (data.get("review_pods") or {}).get("pods") or {}
    since = (data.get("window") or {}).get("since_utc")
    lost = 0
    for label, rep_ in sorted((data.get("pods_1") or {}).items()):
        if not isinstance(rep_, dict) or "status" not in rep_:
            continue
        base = label.replace("-previous", "")
        c = ((pods_.get(base) or {}).get("containers") or {}).get("backup-worker") or {}
        started = c.get("previous_started_utc" if label.endswith("-previous") else "started_utc")
        start = max(x for x in (started, since) if x) if (started or since) else None
        first = rep_.get("retained_from_utc")
        gap = parse_utc(first) - parse_utc(start) if first and start and parse_utc(first) and parse_utc(start) else None
        if first is None:
            verdict = "NO LINES returned (rotated away or silent)" if started else "no lines"
        elif gap is not None and gap > 300:
            verdict = "ROTATED: lines from %s to %s are gone (%d min)" % (start, first, gap // 60)
        else:
            verdict = "complete from container start or window start"
        lost += verdict.startswith(("ROTATED", "NO LINES"))
        out.append("  %-22s container_start=%s first_line=%s lines=%s status=%s  %s" % (
            label, started or "-", first or "-", rep_.get("lines_in_window"), rep_.get("status"), verdict))
    if lost:
        out.append("  %d stream(s) lost their oldest lines. If you saved worker logs earlier, run again with --worker-log <file>." % lost)
    return out or ["  no worker streams read"]


def coverage_window(data):
    """What the database facts cover versus what the logs still hold (kubectl serves only current files)."""
    w = data.get("window") or {}
    firsts = sorted(r.get("retained_from_utc") for r in (data.get("pods_1") or {}).values()
                    if isinstance(r, dict) and r.get("retained_from_utc"))
    loki = (data.get("loki_workers") or {}).get("status")
    facts = ((data.get("review_database") or {}).get("facts") or {}).get("status")
    return ["", "Coverage window",
            "  database facts (db_facts.json): every run from %s to the end of collection, status=%s" % (w.get("since_utc"), facts),
            "  worker logs: oldest retained line %s, newest stream starts %s; Loki=%s%s" % (
                firsts[0] if firsts else "-", firsts[-1] if firsts else "-", loki,
                " (no log history beyond the current files)" if loki and loki != "ok" else ""),
            "  getAllMessages requests per hour: not logged by the backend (request logging is off, traces are failure-only);"
            " export sweeps per run are in db_facts.json B export_sweeps"]


def start_here(data, assessment, edition, version):
    db = data.get("review_database") or {}
    logs = data.get("review_logs") or {}
    pods_ = data.get("review_pods") or {}
    w = data.get("window") or {}
    lines = ["TM Vault | archive, chat and link follow-up | collector " + version + " (" + edition + ")",
             "Window  " + str(w.get("since_utc")) + " to " + str(data.get("finished_utc")) + " UTC  (" + str(w.get("basis")) + ")"
             + ("  capped at %s h" % w["capped_to_hours"] if w.get("capped_to_hours") else ""),
             "Access  " + ", ".join("%s=%s" % kv for kv in (data.get("access") or {}).items() if kv[0] != "section_seconds"),
             (data.get("active_steps") or {}).get("summary", "Read-only run.") + " Times are UTC. Users appear as pilot letters A-F (or U1-U12 when no report snapshot matched), snapshots and chats as anonymous keys.", ""]
    act = db.get("activity_1") or {}
    lines.append("Database  activity=%s non-idle=%s blocking_pairs=%s alembic=%s pilot_anchor=%s" % (
        act.get("status"), len(act.get("sessions") or []), len(act.get("blocking_pairs") or []),
        ",".join((db.get("state") or {}).get("alembic_version", {}).get("versions") or []) or "-",
        (db.get("pilot_anchor") or {}).get("status")))
    for row in (db.get("pilot_runs") or {}).get("rows") or []:
        if row.get("kind") in ("USER_CHATS", "USER_ARCHIVE") or row.get("status") in ("PARTIAL", "FAILED", "IN_PROGRESS"):
            lines.append("  %s %-13s %-11s %-11s items=%s wall_s=%s turns=%s reason=%s" % (
                row.get("pilot"), row.get("kind"), row.get("status"), row.get("run_type"), row.get("item_count"),
                row.get("wall_s"), row.get("turns"), row.get("reason") or "-"))
    fam = logs.get("families") or {}
    lines += ["", "Worker logs  lines=%s matched=%s" % (logs.get("lines_seen"), logs.get("lines_matching_families"))]
    lines.append("  " + "  ".join("%s=%d" % (n, f.get("count", 0)) for n, f in fam.items() if f.get("count")))
    d403 = logs.get("direct_message_403") or {}
    lines.append("  direct chats/messages 403: %s responses, %s chats" % (d403.get("responses"), d403.get("distinct_chats")))
    restarts = oom = 0
    by_app = Counter()
    for pod in (pods_.get("pods") or {}).values():
        for cname, c in pod.get("containers", {}).items():
            restarts += c.get("restarts") or 0
            if c.get("restarts"):
                by_app["%s/%s" % (pod.get("app"), cname)] += c["restarts"]
            oom += ((c.get("last_termination") or {}).get("reason") == "OOMKilled")
    of = pods_.get("open_files") or {}
    fds = [v.get("open_fds") for v in (of.get("workers") or {}).values() if v.get("open_fds") is not None]
    soft = sorted({v.get("soft") for v in (of.get("workers") or {}).values() if v.get("soft")})
    lines += ["", "Worker log retention (kubectl serves only each container's current log file; older lines rotate away)"]
    lines += retention(data)
    lines += ["", "Pods  status=%s restarts=%d (%s) OOMKilled=%d open_files=%s soft_limit=%s max_fds=%s" % (
        pods_.get("status"), restarts, ", ".join("%s=%d" % kv for kv in by_app.most_common()) or "none",
        oom, of.get("status"), ",".join(soft) or "-", max(fds) if fds else "-"),
        "  restarts are summed over every pod in the namespace (app label/container), as in review_pods.json"]
    lines += coverage_window(data)
    lines += ["", "Coverage (brief items a-h)"]
    for key, row in sorted((assessment or {}).items()):
        if not isinstance(row, dict) or "title" not in row:
            continue
        lines.append("%s  %-9s %s" % (key, row["status"], row["title"]))
        for miss in row["not_collected"]:
            lines.append("     missing: " + miss)
        for miss in row["not_collectable_automatically"]:
            lines.append("     not collectable automatically: " + miss)
    crashed = data.get("sections_crashed") or []
    lines += ["", "Sections that raised an error (others continued): " + (", ".join(crashed) or "none"),
              "", "Files",
              "  review_database.json  current sessions, locks, settings, table stats, all runs in the window, pilot runs, chat and archive detail",
              "  review_logs.json      every log family: counts, per pod/hour, parsed groups, and redacted first/last/random lines",
              "  review_pods.json      all pods: restarts, OOM, images, resources, tuning knobs, open-file limits",
              "  archive_probe.json    the archive folder check; what_this_run_found has every number behind 'Archive: what this run found'",
              "  review_coverage.json  the table above with reasons",
              "  other *.json          the earlier 4-8 report sections (unchanged)"]
    return lines
