"""Failure-only Teams request traces. Shared with the offline collector. Standard library only."""
from __future__ import annotations

import base64
from contextlib import contextmanager
from contextvars import ContextVar
import hashlib
import json
import logging
import re
from urllib.parse import unquote, urlsplit
from uuid import uuid4

MARKER = "chat_reference_trace "
_LOG = logging.getLogger(__name__)
_ACTIVE = ContextVar("chat_file_trace", default=None)
_BATCH = ContextVar("chat_batch_references", default=None)
# The running chat turn's durable diagnostics (chat_catalogue_entry.run_chat_catalogue_resource): a dict the
# capture paths add counts to; keys starting with "_" are working state and are not stored.
TURN = ContextVar("chat_turn_diagnostics", default=None)
_GRAPH = "graph.microsoft.com"
_LABEL = re.compile(r"[A-Za-z0-9_.-]{1,128}")
_SECRET = re.compile(r"(?i)(?:[?&#;]|^)(?:signature|sig|access_token|token|authkey|tempauth|code|key|x-amz-[^=]*)=")
_SHARE = re.compile(r"(?i)(/shares/)[^/?#]+")
_LIMIT = 2600


def digest(value):
    return hashlib.sha256(value.encode("utf-8", "surrogatepass")).hexdigest()


def label(value):
    return value if isinstance(value, str) and _LABEL.fullmatch(value) else None


def _identifier(value):
    return label(value) or (digest(str(value)) if value else None)


def _safe_fragment(raw):
    """Check nested escapes without normalizing the bytes used for diagnosis."""
    decoded = raw
    for _ in range(4):
        if (_SECRET.search(decoded) or re.search(r"[\x00-\x1f\x7f\\]", decoded)
                or re.search(r"(?i)(?:^|/)(?:[us]!|shares/(?!\[redacted\]))", decoded)):
            return False
        clear = unquote(decoded)
        if clear == decoded:
            return True
        decoded = clear
    return False


def safe_path(path):
    if not isinstance(path, str) or not path.startswith("/") or path.startswith("//"):
        return None
    path = _SHARE.sub(r"\1[redacted]", path.split("?", 1)[0].split("#", 1)[0])
    if not _safe_fragment(path):
        return "/[redacted]"
    if len(path) > _LIMIT:
        return path[:_LIMIT] + "[truncated]"
    return path


def safe_link(value):
    """Keep original escaped path and file selectors, never arbitrary query data or opaque shares."""
    if not isinstance(value, str) or not value:
        return None
    try:
        parts = urlsplit(value)
        host = parts.hostname or ""
    except ValueError:
        return None
    if (parts.scheme not in ("http", "https") or not re.fullmatch(r"[a-z0-9.-]{1,253}", host)):
        return None
    origin = parts.scheme + "://" + host
    path = parts.path or "/"
    if host == _GRAPH:
        return origin + (safe_path(path) or "/[redacted]")
    if host == "1drv.ms" and (short := re.match(r"^/[a-z]/", path, re.I)):
        return origin + short[0] + "[redacted]"
    if not host.endswith((".sharepoint.com", ".sharepoint.us")):
        return origin + "/[redacted]"
    # Only library paths, Office viewers and path-based /:x:/r/ links are safe.
    if opaque := re.match(r"^/:[a-z]{1,8}:/(?!r/)[a-z]/", path, re.I):
        return origin + opaque[0] + "[redacted]"
    if not re.match(r"^/(?::[a-z]{1,8}:/r/)?(?:(?:sites|teams|personal|_layouts|Shared(?:%20| )Documents)/"
                    r"|my/?$|[^/]+\.[a-z0-9]{1,10}$)", path, re.I):
        return origin + "/[redacted]"
    clean = origin + (safe_path(path) or "/[redacted]")
    selectors = []
    for pair in parts.query.split("&"):
        key, _, raw = pair.partition("=")
        if key.lower() not in ("id", "sourcedoc", "uniqueid", "sourceurl") or not _safe_fragment(raw):
            continue
        decoded = unquote(raw)
        if key.lower() == "sourceurl" and decoded.lower().startswith(origin + "/"):
            decoded = decoded[len(origin):]
        if "?" in decoded:
            continue
        if (re.match(r"^/(sites|teams|personal)/", decoded, re.I)
                or re.fullmatch(r"\{?[a-fA-F0-9-]{36}\}?", decoded)):
            selectors.append(pair)
    if selectors:
        clean += "?" + "&".join(selectors)
    return clean if len(clean) <= _LIMIT else clean[:_LIMIT] + "[truncated]"


def request_path(host, path):
    if host == _GRAPH:
        return safe_path(path)
    if host and path and host.endswith((".sharepoint.com", ".sharepoint.us")):
        origin = "https://" + host
        clean = safe_link(origin + path)
        if clean and clean.startswith(origin + "/"):
            return clean[len(origin):]
    return "/[redacted]"


_SHAPE_HOSTS = {"1drv.ms", "onedrive.live.com", "graph.microsoft.com", "teams.microsoft.com"}
_SHAPE_SEGMENTS = {"sites", "teams", "personal", "_layouts", "15", "l", "file", "my", "redir", "shares", "v1.0", "drives", "items"}
_SHAPE_QUERY = {"web", "csf", "d", "file", "sourcedoc", "tenantid", "id", "uniqueid", "sourceurl", "action", "download", "resid"}


def url_shape(url):
    """A link's class for diagnostics, never the link: host class + path pattern + selector names, e.g.
    ``sharepoint:/:x:/r/sites/*/*.xlsx?csf,d``. Tenant names, folders, file names and values are dropped."""
    if url is None:
        return None
    try:
        parts = urlsplit(url) if isinstance(url, str) else None
        host = (parts.hostname or "") if parts else ""
    except ValueError:
        return "unparsable"
    if not host or (parts.scheme not in ("http", "https")):
        return "unparsable"
    if host.endswith((".sharepoint.com", ".sharepoint.us")):
        kind = "sharepoint_my" if "-my." in host else "sharepoint"
    else:
        kind = host if host in _SHAPE_HOSTS else "other"
    out = []
    segments = [seg for seg in parts.path.split("/") if seg]
    for i, seg in enumerate(segments):
        if seg in _SHAPE_SEGMENTS or re.fullmatch(r":[a-z]{1,8}:", seg) or (
                len(seg) == 1 and seg.isalpha() and (i == 0 or re.fullmatch(r":[a-z]{1,8}:", segments[i - 1]))):
            out.append(seg)
        elif i == len(segments) - 1 and (ext := re.search(r"\.([A-Za-z0-9]{1,8})$", seg)):
            out.append("*." + ext.group(1))
        elif not out or out[-1] != "*":
            out.append("*")
    keys = sorted({k for k, _, _ in (pair.partition("=") for pair in parts.query.split("&")) if k.lower() in _SHAPE_QUERY})
    return f"{kind}:/" + "/".join(out) + ("?" + ",".join(keys) if keys else "")


def chat_hash(chat_id):
    """The 16-hex id a stored diagnostic uses for a chat (sha256 prefix; collectors match it, never the id)."""
    return digest(str(chat_id))[:16]


def probe_overruled(chat_id, changed_at, observed_at, overlap):
    """The direct per-chat check found a change after this member's last reading, so the chat is read
    instead of linked. When the turn's delta feed was in use and did not name the chat although the change
    is older than the feed round less the overlap, the feed missed it: counted and sampled (10 per turn)."""
    turn = TURN.get()
    if turn is None or chat_id in turn.setdefault("_overruled", set()):
        return   # the bulk check and the per-chat path may both overrule the same chat: count it once
    turn["_overruled"].add(chat_id)
    turn["probe_changed"] = turn.get("probe_changed", 0) + 1
    started = turn.get("_started")
    if turn.get("_feed_active") and started is not None and changed_at < started - overlap:
        turn["feed_missed"] = turn.get("feed_missed", 0) + 1
        samples = turn.setdefault("feed_missed_samples", [])
        if len(samples) < 10:
            samples.append({"chat": chat_hash(chat_id), "changed_at": changed_at.isoformat(),
                            "observed_at": observed_at.isoformat() if observed_at else None})


def count(field, n=1):
    turn = TURN.get()
    if turn is not None:
        turn[field] = turn.get(field, 0) + n


_LINK_FLAGS = (("h", r"(?i)^(?!https?://)"), ("q", r"\?"), ("f", "#"), ("p", "%"),
               ("b", r"%([^0-9A-Fa-f]|[0-9A-Fa-f]([^0-9A-Fa-f]|$)|$)"), ("d", r"(?i)%25[0-9a-f]{2}"),
               ("s", r"[\x01-\x20]"), ("n", r"[^\x01-\x7F]"), ("x", r"[+&'\"<>{}|\\^`\[\]]"))


def link_key(url, name=None):
    """``host|shape|depth|flags|length|ext`` of an attachment link for durable diagnostics, never the link:
    the link's domain, its path class (share-link, personal, sites, teams, layouts, other), segment count,
    which encoding/character flags it carries (h not http, q query, f fragment, p percent-escape, b broken
    escape, d double-escaped, s space/control, n non-ASCII, x special), a length bucket and the file
    extension (from ``name`` when given). Same classes as the TM SQL of 2026-12-22."""
    if not isinstance(url, str):
        return None
    host = (re.match(r"(?i)^https?://([^/?#]+)", url) or [None, ""])[1].lower()
    host = host if re.fullmatch(r"[a-z0-9.-]{1,253}", host) else ("other" if host else "")
    rest = url.split("?", 1)[0].split("#", 1)[0]
    shape = next((label for label, pattern in (("share-link", r"(?i)^https?://[^/]+/:[a-z]{1,8}:/"),
        ("personal", r"(?i)^https?://[^/]+/personal/"), ("sites", r"(?i)^https?://[^/]+/sites/"),
        ("teams", r"(?i)^https?://[^/]+/teams/"), ("layouts", r"(?i)_layouts")) if re.search(pattern, url)), "other")
    depth = max(len(rest.split("/")) - 3, 0)
    flags = "".join(letter for letter, pattern in _LINK_FLAGS if re.search(pattern, url))
    size = "<100" if len(url) < 100 else "100-249" if len(url) < 250 else "250-399" if len(url) < 400 else "400+"
    ext = re.search(r"\.([A-Za-z0-9]{1,8})$", name if isinstance(name, str) and name else rest.split("/")[-1] if depth else "")
    return f"{host}|{shape}|{depth}|{flags}|{size}|{ext[1].lower() if ext else ''}"


@contextmanager
def reference(snapshot, chat, message, attachment, url, *, end="resolved"):
    # Keep the normal success path free of URL parsing, hashing and log I/O.
    state = {"context": (snapshot, chat, message, attachment, url), "seq": 0}
    token = _ACTIVE.set(state)
    try:
        yield state
    except BaseException:
        if state["seq"]:
            _emit(state, "failed")
        raise
    else:
        if state["seq"]:
            _emit(state, state.get("end", end))
    finally:
        _ACTIVE.reset(token)


@contextmanager
def batch(references):
    token = _BATCH.set(references)
    try:
        yield
    finally:
        _BATCH.reset(token)


@contextmanager
def batch_item(url):
    fields = (_BATCH.get() or {}).get(url)
    if fields:
        with reference(*fields, url, end="unresolved") as state:
            yield state
    else:
        yield None


def _emit(state, stage, **details):
    try:
        if not state["seq"]:
            snapshot, chat, parent, attachment, url = state["context"]
            state["base"] = {
                "snapshot": str(snapshot), "trace_id": uuid4().hex,
                "chat_hash": digest(str(chat)) if chat else None,
                "message_hash": digest(str(parent)) if parent else None,
                "attachment_id": _identifier(attachment),
                "source_sha256": digest(url) if isinstance(url, str) else None,
                "source_shape": url_shape(url),
            }
        # A local rejection alone has no request. Keep it fingerprint-only until an HTTP response.
        if "status" in details and "source_url" not in state["base"]:
            state["base"]["source_url"] = safe_link(state["context"][-1])
        state["seq"] += 1
        row = {**state["base"], "seq": state["seq"], "stage": stage, **details}
        _LOG.warning("%s%s", MARKER, json.dumps(row, separators=(",", ":"), ensure_ascii=True))
    except Exception:
        # A diagnostic can never abort capture or expose the offending value.
        _LOG.warning("chat_reference_trace_invalid")


def rejected(error):
    state = _ACTIVE.get()
    if state is not None:
        info = getattr(error, "target_diagnostics", {})
        _emit(state, "rejected", rule=label(info.get("rejection_rule")),
              host=label(info.get("rejected_hostname")), target=label(info.get("target_stage")),
              path_sha256=label(info.get("url_fingerprint")))


def response(reply, stage, *, snapshot=None, path=None):
    """Observe actual HTTP requests or their individual Graph batch subrequests."""
    state = _ACTIVE.get()
    if reply.status_code < 400 and (not state or not state["seq"]):
        return
    if state is None:
        if not snapshot:
            return
        state = {"context": (snapshot, None, None, None, None), "seq": 0}
    try:
        if path is None:
            request = reply.request.url
            host = request.host
            path = request.raw_path.partition(b"?")[0].decode("ascii")
        else:
            host = _GRAPH
        headers = reply.headers
        code = inner = None
        if reply.status_code >= 400:
            try:
                error = reply.json().get("error", {})
                code = label(error.get("code"))
                inner = label((error.get("innerError") or error.get("innererror") or {}).get("code"))
            except (ValueError, AttributeError, RuntimeError):
                pass
        details = {"status": reply.status_code, "host": label(host), "code": code, "inner_code": inner,
                   "request_id": label(headers.get("request-id") or headers.get("sprequestguid")),
                   "retry_after": label(headers.get("retry-after")),
                   "path": request_path(host, path),
                   "path_sha256": digest(path)}
        # A u! token is reversible. Compare its decoded input without exporting the token.
        match = re.search(r"/shares/u!([a-zA-Z0-9_-]+)(?:/|$)", path)
        if match and host == _GRAPH:
            key = match[1]
            try:
                original = base64.urlsafe_b64decode(key + "=" * (-len(key) % 4)).decode()
                details.update(share_input=safe_link(original), share_input_sha256=digest(original))
            except ValueError:
                pass
        _emit(state, stage, **details)
    except Exception:
        _emit(state, "unreadable", status=reply.status_code)
