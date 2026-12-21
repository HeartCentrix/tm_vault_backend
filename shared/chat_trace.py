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
    if opaque := re.match(r"^/:[a-z]:/(?!r/)[a-z]/", path, re.I):
        return origin + opaque[0] + "[redacted]"
    if not re.match(r"^/(?::[a-z]:/r/)?(?:(?:sites|teams|personal|_layouts|Shared(?:%20| )Documents)/"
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
