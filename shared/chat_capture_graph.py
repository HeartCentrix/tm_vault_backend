"""Strict, read-only Graph source for immutable chat captures.

The scope hash records owned client configuration; it does not prove granted
permissions or effective visibility. Access tokens remain opaque. Each capture
still enumerates its own source membership.
"""
from __future__ import annotations

import asyncio
import re
import base64
from contextlib import AsyncExitStack, asynccontextmanager
from copy import copy
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
import time
from typing import AsyncIterator
from urllib.parse import parse_qsl, quote, unquote, urlencode, urljoin, urlsplit
from weakref import WeakValueDictionary

import httpx

from shared import chat_trace, resource_progress
from shared.chat_catalogue_identity import _without_url_credentials
from shared.graph_client import EXPIRED_TOKEN_RETRY_WAIT_S, GraphClient, _auth_retry_budget, _sharepoint_quick_budget
from shared.graph_file_reference import (
    _guid, container_of, embedded_share_url, file_reference_path, graph_file_path, hash_readings, is_sharing_link, item_metadata_path,
    library_target, loop_app_target, loop_file, matches_file_reference, share_path as _share_path, sharing_guid, sharing_site,
)
from shared.graph_ratelimit import AsyncTokenBucket, parse_retry_after, retry_wait


# Active sources own these buckets; closing the last source releases its entries.
_RESOURCE_BUCKETS: WeakValueDictionary[tuple[str, str, str], AsyncTokenBucket] = WeakValueDictionary()


from shared.provider_read import ProviderReadError

_GRAPH_HOST = "graph.microsoft.com"
_NEXT_LINK = "@odata.nextLink"
EXTERNAL_TENANT_FILE = "externalTenantFile"
UNTRUSTED_TARGET = "untrustedTarget"   # invalid or unsupported storage reference
EXTERNAL_LINK = "externalLink"         # a web link outside Microsoft storage, metadata only
MALWARE_DETECTED = "malwareDetected"   # SharePoint never serves a file it flagged


def source_unavailable(status, code, kind=None, graph_id=None) -> bool:
    """Classify an inaccessible source separately from incomplete backup work.
    Files locked by an admin or returning a 500 remain eligible for retry. 401/403
    (our permissions), 429 and 502-504 (throttling/outage), transport and storage failures
    stay unresolved, so they keep the chat PARTIAL. A file held by another tenant is that
    tenant's content (like an external-tenant chat), not a gap in our permissions; a file
    SharePoint flagged as malware and a link outside Microsoft storage are never served to us.
    A hosted image or audio item (``kind`` CHAT_HOSTED_CONTENT, view named by ``graph_id``) still
    answering 500 is a failure, read again next run; only a hosted video's 500 is final (Microsoft
    never serves /views/video). Capture and the PARTIAL reason both decide with this one rule."""
    # A local validation failure or temporary lock/server failure is not proof of deletion.
    if code == UNTRUSTED_TARGET or (kind == "CHAT_ATTACHMENT" and status in (423, 500)):
        return False
    if status == 500 and kind == "CHAT_HOSTED_CONTENT" and _hosted_view(graph_id) != "video":
        return False
    return status in (404, 410, 423, 500) or code in (EXTERNAL_TENANT_FILE, EXTERNAL_LINK) or (
        status == 403 and code == MALWARE_DETECTED)


class ChatGraphError(RuntimeError):
    """Capture cannot establish complete source coverage; URLs are redacted."""

    def __init__(self, message: str, *, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code

    @property
    def can_check_locked_file(self) -> bool:
        """A lock on one route is inconclusive. Respect an explicit provider wait."""
        return self.status_code == 423 and not getattr(self, "retry_after", None)

    def after_alternate(self, previous: ChatGraphError | None) -> ChatGraphError:
        """Absence on an alternate route cannot prove deletion after a lock."""
        if previous is None:
            return self
        if previous.status_code == 423 and self.status_code in (404, 410):
            return previous
        if getattr(previous, "target_diagnostics", None) and not getattr(self, "target_diagnostics", None):
            self.target_diagnostics = previous.target_diagnostics
        return self

    @classmethod
    def from_response(cls, response, *, stage):
        safe = ProviderReadError.from_response(response, stage)
        result = cls(f"Graph capture {stage} failed with HTTP {safe.status_code}", status_code=safe.status_code)
        result.code, result.inner_code, result.request_id = safe.code, safe.inner_code, safe.request_id
        result.retry_after = safe.retry_after
        result.answer = response   # for provider_error: the whole answer, should nobody classify it
        return result


class ChatFileLookupIncomplete(ChatGraphError):
    """An intermediate lookup failed. Its HTTP status is not a file verdict."""

    def __init__(self, stage, error):
        super().__init__("Graph file reference could not be verified")
        self.code = getattr(error, "code", None)
        self.request_id = getattr(error, "request_id", None)
        self.answer = getattr(error, "answer", None)
        self.target_diagnostics = {"lookup_stage": stage, "lookup_status": error.status_code}

    def __copy__(self):
        twin = ChatGraphError.__new__(type(self), *self.args)
        twin.__dict__.update(self.__dict__)
        return twin


def _absent_file() -> ChatGraphError:
    """The verdict when Graph answers 404 for a file's own id in every library of its site."""
    error = ChatGraphError("file absent from every library of its site", status_code=404)
    error.code = "itemNotFound"
    return error


class GraphContentDenied(ChatGraphError):
    """Matching metadata was readable. Both Graph content routes denied this app."""

    def __init__(self, denial):
        super().__init__("Graph denied both file content requests", status_code=403)
        self.code = "accessDenied"
        self.request_id = getattr(denial, "request_id", None)


class GraphFileNotListed(ChatGraphError):
    """The app could read the parent, but Graph did not list this file."""

    def __init__(self, share, path):
        super().__init__("File absent from readable Graph folder", status_code=path.status_code)
        self.code, self.request_id = path.code, getattr(path, "request_id", None)
        self.share_status, self.share_code = share.status_code, share.code


class GraphSourceRefused(ChatGraphError):
    """Microsoft's answer is about more than this file, and proven: the link opens a page, list or site
    (``sharepoint_*``), or the whole place that holds the file is closed (``site``, asked again every run).
    ``settled``: recorded on this run; otherwise only after ``_repeated_refusal``'s 48 hours."""

    def __init__(self, reason, answer, *, site=None, sub_reason=None, owner=None, settled=True):
        super().__init__("No file is served for this link: " + reason, status_code=answer.status_code)
        self.code, self.request_id = getattr(answer, "code", None), getattr(answer, "request_id", None)
        self.inner_code = getattr(answer, "inner_code", None)
        self.reason, self.site, self.sub_reason, self.owner, self.settled = reason, site, sub_reason, owner, settled

    def __copy__(self):
        return GraphSourceRefused(self.reason, self, site=self.site, sub_reason=self.sub_reason, owner=self.owner, settled=self.settled)


class ChatContentInterrupted(ChatGraphError):
    """The connection dropped mid-body and could not resume: no verdict on the item, read it again."""


class ChatContentLengthChanged(ChatGraphError):
    """The download's length is not the size Graph just reported: the file changed in between."""


async def _count_response(response):
    """Every Graph and file reply of a chat capture counts for its resource, whether our admission is on (it
    counts too) or off (the raw client: chat_turns recorded 0 requests, dev tenant 2026-12-22)."""
    if response.request.url.host != "login.microsoftonline.com":
        resource_progress.counted(response)


class _PinnedGraphClient(GraphClient):
    provider_chat_pacing = True

    async def _try_migrate_app(self, throttled_app_id):
        return None, None

    async def _get_shared_http(self):
        if self._http is None or self._http.is_closed:
            async with self._http_lock:
                if self._http is None or self._http.is_closed:
                    self._http = httpx.AsyncClient(
                        follow_redirects=False,
                        timeout=httpx.Timeout(connect=30, read=120, write=30, pool=30),
                        # Above _DOWNLOAD_SLOTS: content streams never queue on the pool, and page
                        # and metadata calls keep free connections (8 chats x 8 binaries share it).
                        limits=httpx.Limits(max_connections=20, max_keepalive_connections=20),
                        event_hooks={"response": [_count_response]},
                    )
        return self._admitted_http(self._http)


_ROLES_LOGGED = set()


def _log_app_roles(app, token):
    """Once per app and role set: the application permissions (role names) the chat token carries, so a
    refusal is told apart from a permission the app lacks. Never the token or any other claim."""
    try:
        claims = json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "=" * (-len(token.split(".")[1]) % 4)))
        roles = sorted(r for r in claims.get("roles") or () if isinstance(r, str) and re.fullmatch(r"[A-Za-z0-9.]{1,64}", r))
    except Exception:
        return
    if (app, tuple(roles)) not in _ROLES_LOGGED:
        _ROLES_LOGGED.add((app, tuple(roles)))
        logging.getLogger(__name__).info("chat_app_roles app=%s roles=%s", app, ",".join(roles))


_HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_STORAGE_HOSTS = {"1drv.ms", "1drv.com", "onedrive.com", "onedrive.live.com", "storage.live.com"}
_STORAGE_SUFFIXES = (".sharepoint.com", ".sharepoint.us", ".1drv.com", ".onedrive.com",
                     ".onedrive.live.com", ".storage.live.com", ".livefilestore.com", ".sharepointonline.com")


def _parse_target(url, stage, redirect_from, reject):
    if not isinstance(url, str) or not url:
        reject("missing_url")
    if url.startswith(" "):
        reject("leading_space")
    if stage == "reference":
        # Document anchors are client-side. Downloads and redirects still reject fragments. A "#" that can
        # belong to a file name was already read both ways (resolve_file).
        url = url.partition("#")[0]
    # Check before urlsplit/urljoin can silently discard control characters.
    if re.search(r"[\x00-\x1f\x7f]", url):
        reject("control_character")
    if "\\" in url:
        reject("backslash")
    try:
        if redirect_from is not None:
            url = urljoin(redirect_from, url)
        parsed = urlsplit(url)
        name = parsed.hostname or ""
    except (TypeError, ValueError):
        reject("malformed_url")
    if not name:
        reject("missing_host")
    if len(name) > 253 or not all(_HOST_LABEL.fullmatch(label) for label in name.split(".")):
        reject("invalid_hostname")
    return url, parsed, name


def _validate_authority(parsed, reject):
    if parsed.scheme != "https":
        reject("https_required")
    if parsed.username is not None or parsed.password is not None:
        reject("embedded_credentials")
    if parsed.netloc.endswith(":"):
        reject("invalid_port")
    try:
        port = parsed.port
    except ValueError:
        reject("invalid_port")
    if port not in (None, 443):
        reject("port_not_allowed")
    if parsed.fragment:
        reject("fragment")


def _target(url: str, *, stage: str, redirect_from=None) -> str:
    """Validate the actual request target. Expose only bounded diagnostics on rejection."""
    original = url
    host = None

    def reject(rule):
        error = ChatGraphError("untrusted HTTPS capture target")
        error.code = UNTRUSTED_TARGET
        error.target_diagnostics = {
            "target_stage": stage, "rejection_rule": rule, "rejected_hostname": host,
            "url_fingerprint": hashlib.sha256(original.encode("utf-8", "surrogatepass")).hexdigest()
            if isinstance(original, str) and original else None,
        }
        chat_trace.rejected(error)
        raise error from None

    url, parsed, host = _parse_target(url, stage, redirect_from, reject)
    _validate_authority(parsed, reject)
    if stage == "graph":
        if host != _GRAPH_HOST:
            reject("host_not_allowed")
        if not parsed.path.startswith("/v1.0/"):
            reject("graph_path_not_allowed")
    elif stage == "reference" and host == _GRAPH_HOST and graph_file_path(url):
        return url
    elif host not in _STORAGE_HOSTS and not host.endswith(_STORAGE_SUFFIXES):
        # Only ordinary web references are metadata-only. Never trust an external redirect.
        if (stage == "reference" and re.fullmatch(r"(?:[a-z0-9-]+\.)+[a-z]{2,}", host)
                and not any(label in host for label in ("microsoft", "sharepoint", "onedrive", "1drv"))):
            error = ChatGraphError("external web reference")
            error.code = EXTERNAL_LINK
            raise error
        reject("host_not_allowed")
    return url


def _reference_denied(error: ChatGraphError) -> bool:
    if getattr(error, "retry_after", None) or getattr(error, "inner_code", None) not in (None, "accessDenied", "invalidRequest"):
        return False
    return (error.status_code, getattr(error, "code", None)) in {
        (400, "invalidRequest"), (403, "accessDenied")}


def _reference_denied_or_missing(error: ChatGraphError) -> bool:
    return _reference_denied(error) or (
        error.status_code == 404 and not getattr(error, "retry_after", None)
        and getattr(error, "code", None) in (None, "itemNotFound", "notFound")
    )


def _absent(error: ChatGraphError) -> bool:
    """Microsoft answered that this link's file is not there, or not ours; any other failure is unresolved."""
    return (isinstance(error, GraphFileNotListed) or error.status_code in (404, 410)
            or getattr(error, "code", None) == EXTERNAL_TENANT_FILE)


def _teams_file_link(url):
    """Teams' documented file deep link (/l/file/{id}?...&objectUrl=<file URL>) names the file in objectUrl; the Loop
    app's address holds the SharePoint one."""
    if loop := loop_app_target(url):
        return loop
    if isinstance(url, str):
        try:
            parsed = urlsplit(url.strip(" "))
            if parsed.hostname == "teams.microsoft.com" and parsed.path.lower().startswith("/l/file/"):
                found = [v for k, v in parse_qsl(parsed.query) if k.lower() == "objecturl"]
                if len(found) == 1 and found[0]:
                    return found[0]
        except ValueError:
            pass
    return url


def _link_only(url) -> bool:
    """A chat reference the shares API can never accept: it resolves only OneDrive/SharePoint links, and our
    Graph is the global cloud's (TM 2026-12-21: ~30 links answered 400 every cycle). Another web host, a
    sovereign cloud's SharePoint, or a non-web scheme with no web link inside is kept as a link only."""
    # Unparseable or ambiguous (a browser reads "\" as "/", "@" hides the real host): stays a visible
    # validation failure, never a settled link.
    if not isinstance(url, str) or re.search(r"[\x00-\x1f\x7f\\]", url):
        return False
    try:
        parsed = urlsplit(url.strip(" "))
        host = parsed.hostname
    except ValueError:
        return False
    if "@" in parsed.netloc:
        return False
    if parsed.scheme in ("http", "https"):
        return bool(host) and host != _GRAPH_HOST and host not in _STORAGE_HOSTS and not host.endswith(_STORAGE_SUFFIXES)
    return bool(parsed.scheme) and "http" not in url.lower()   # mailto:, tel:, file:// ...


def _route_end(error, stage):
    """Durable diagnostics: the route on which an unresolved answer ended. Validation evidence wins."""
    if not getattr(error, "target_diagnostics", None):
        error.target_diagnostics = {"lookup_stage": stage, "lookup_status": error.status_code}
    return error


def _fallback_reference(url: str, error: ChatGraphError) -> str | None:
    rule = getattr(error, "target_diagnostics", {}).get("rejection_rule")
    usable = {"port_not_allowed", "host_not_allowed", "https_required", "embedded_credentials"}
    if error.code != EXTERNAL_LINK and rule not in usable:
        return None
    # A scheme check can fail before credential and port checks. Remove userinfo
    # and sensitive parameters before encoding a nonstandard link for Graph.
    cleaned = _without_url_credentials(url, from_source=True)
    if not cleaned:
        return None
    parsed = urlsplit(cleaned)
    if parsed.scheme not in ("http", "https") or parsed.netloc.endswith(":"):
        return None
    try:
        _ = parsed.port
    except ValueError:
        return None
    return cleaned.partition("#")[0]


def _graph_reference(url: str) -> tuple[str, ChatGraphError | None]:
    """A web reference can be data for /shares without being a trusted network destination."""
    if isinstance(url, str):
        url = url.strip(" ")
    try:
        return _target(url, stage="reference"), None
    except ChatGraphError as exc:
        candidate = _fallback_reference(url, exc)
        if not candidate:
            raise
        return candidate, exc


def _retry_by_content(error: ChatGraphError, drive_item: dict) -> bool:
    if not drive_item.get("id") or not drive_item.get("parentReference"):
        return False
    code = getattr(error, "code", None)
    if code == MALWARE_DETECTED or getattr(error, "retry_after", None):
        return False
    if error.status_code == 400:
        return code == "invalidRequest"
    return code == UNTRUSTED_TARGET or error.can_check_locked_file or error.status_code in (401, 403, 404, 410)


_GRAPH_CONTENT = re.compile(r"/v1\.0/(?:drives/[^/]+/items/[^/]+|shares/[us]![A-Za-z0-9_-]+/driveItem)/content")


def _collection_continuation(data, collection_path):
    next_url = data.get(_NEXT_LINK)
    if _NEXT_LINK in data and (not isinstance(next_url, str) or not next_url):
        raise ChatGraphError("malformed Graph page cursor")
    if next_url is not None:
        _target(next_url, stage="graph")
        if _path_scope(urlsplit(next_url).path) != collection_path:
            raise ChatGraphError("Graph page cursor changed collection scope")
    return next_url


def _collection_values(data):
    values = data.get("value")
    if "error" in data or not isinstance(values, list) or any(not isinstance(row, dict) or not isinstance(row.get("id"), str) or not row["id"] for row in values):
        raise ChatGraphError("malformed Graph collection page")
    if "@odata.count" in data:
        count = data["@odata.count"]
        if type(count) is not int or count < 0:
            raise ChatGraphError("malformed Graph page count")
        # Teams may emit per-page counts; completion follows nextLink exhaustion.
    return values


def _graph_denial(error):
    return (getattr(error, "graph_response", False) and _reference_denied(error)
            and error.status_code == 403 and getattr(error, "inner_code", None) in (None, "accessDenied"))


def _content_target(url: str, *, graph: bool, response=None, redirects: int = 0) -> str:
    if response is None:
        return _target(url, stage="graph" if graph else "download")
    location = response.headers.get("Location")
    if not location or redirects >= 5:
        raise ChatGraphError("capture content redirect refused")
    if graph:
        # Derive redirect authority from the validated endpoint. Hosted content
        # cannot grant a redirect, even to an otherwise approved storage host.
        if response.status_code != 302 or not _GRAPH_CONTENT.fullmatch(urlsplit(url).path):
            raise ChatGraphError("capture content redirect refused")
        return _target(location, stage="redirect")
    return _target(location, stage="redirect", redirect_from=url)


def _component(value: str) -> str:
    if not isinstance(value, str) or not value:
        raise ChatGraphError("missing source identity")
    return quote(value, safe="")


def _path_scope(path: str) -> tuple[str, ...]:
    # Decode per segment: an encoded slash inside an ID stays distinct from
    # an actual path separator, while equivalent percent encodings compare equal.
    try:
        return tuple(unquote(part, errors="strict") for part in path.split("/"))
    except UnicodeError:
        raise ChatGraphError("malformed Graph page cursor path") from None


def _content_length(response: httpx.Response) -> int | None:
    raw = response.headers.get("Content-Length")
    if raw is None:
        return None
    try:
        length = int(raw)
    except ValueError:
        raise ChatGraphError("invalid content length") from None
    if length < 0:
        raise ChatGraphError("invalid content length")
    return length


def permission_scope_hash_for(*, tenant_id: str, principal_id: str) -> str:
    """Hash the capture's credential configuration; this does not attest actual grants.

    The app registration is deliberately not part of it: workers round-robin a pool of apps
    with the same tenant consent, and keying on the app made every run a new scope, so
    nothing verified was reused (Railway 2026-11-04: incremental re-downloaded every chat
    binary). Reuse still requires an identical observation fingerprint, and a credential
    change inside one capture is still refused by ``_context``."""
    for value in (tenant_id, principal_id):
        _component(value)
    context = {"tenant": tenant_id, "principal": principal_id, "auth_mode": "client_credentials",
               "requested_scope": "https://graph.microsoft.com/.default"}
    return hashlib.sha256(json.dumps(context, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def effective_capture_scope_hash(base_hash: str, scope_filter_hash: str | None = None) -> str:
    """Include the configured source-selection policy in capture identity."""
    if not isinstance(base_hash, str) or not base_hash:
        raise ValueError("base source scope hash is required")
    if scope_filter_hash is None:
        return base_hash
    if not isinstance(scope_filter_hash, str) or not scope_filter_hash:
        raise ValueError("source filter hash must be nonempty")
    return hashlib.sha256(json.dumps(["chat-capture-filter-v1", base_hash, scope_filter_hash],
        separators=(",", ":")).encode()).hexdigest()


_RETRIES = 4            # server errors, transport: short fixed waits
_DOWNLOAD_SLOTS = 16    # content streams per source, below the pool's 20 connections
_THROTTLE_RETRIES = 8   # 429: backoff budget (Teams answers Retry-After 0 and throttles again)


def _retries(status, server_retries=_RETRIES):
    return _THROTTLE_RETRIES if status == 429 else server_retries


def _hosted_view(hosted_content_id):
    """Teams hosted-content ids are base64 of the media URL, which names the view
    (imgo, audio, video ...). None when the id does not say."""
    try:
        raw = base64.b64decode(hosted_content_id + "=" * (-len(hosted_content_id) % 4)).decode("utf-8", "ignore")
    except (ValueError, TypeError):
        return None
    match = re.search(r"/views/([A-Za-z0-9_]+)", raw)
    return match.group(1) if match else None


# Teams chat routes, each paced fleet-wide per (route, tenant, app) at ~80% of Microsoft's
# per-app-per-tenant limit (learn.microsoft.com/graph/throttling-limits, Teams service limits;
# long windows enforce ~83% of the listed rate). Env name, default requests/s, Microsoft's limit:
_CHAT_ROUTE_RPS = {
    "messages": ("CHAT_GRAPH_MESSAGES_RPS", 16.0),                # GET /chats/{id}/messages: 20
    "hosted_contents": ("CHAT_GRAPH_HOSTED_CONTENTS_RPS", 40.0),  # .../hostedContents: 50
    "hosted_value": ("CHAT_GRAPH_HOSTED_VALUE_RPS", 48.0),        # .../hostedContents/{id}/$value: 60
    "user_chats": ("CHAT_GRAPH_USER_CHATS_RPS", 16.0),            # GET /users/{id}/chats: 20
    "all_messages": ("CHAT_GRAPH_ALL_MESSAGES_RPS", 160.0),       # .../chats/getAllMessages: 200
}


def _chat_route(parts: tuple[str, ...]):
    """(route class, per-chat or per-user pace scope or None) of a Teams chat route; None otherwise."""
    if parts[:3] == ("", "v1.0", "chats") and len(parts) >= 5:
        chat, tail = parts[3], parts[4:]
    elif parts[:3] == ("", "v1.0", "users") and len(parts) >= 5 and parts[4] == "chats":
        if len(parts) == 5:
            return "user_chats", ("user_chats", parts[3])
        if parts[5] == "getAllMessages":
            return "all_messages", None
        if len(parts) < 7:
            return None
        chat, tail = parts[5], parts[6:]
    else:
        return None
    if tail[0] != "messages":
        return None
    if len(tail) >= 3 and tail[2] == "hostedContents":
        # Microsoft's 1 request/s per chat covers messages, hostedContents and $value together.
        return ("hosted_value" if tail[-1] == "$value" else "hosted_contents"), ("chat", chat)
    return "messages", ("chat", chat)


class StrictChatGraphSource:
    """Pinned application source. Construct through ``pinned_chat_source``."""

    def __init__(self, client: _PinnedGraphClient, *, principal_id: str):
        _component(principal_id)
        self._client = client
        self.principal_id = principal_id
        self.snapshot_id = None
        self._initial_app = client.client_id
        self._initial_tenant = client.tenant_id
        self.home_tenant_id = client.tenant_id
        self._initial_secret = client.client_secret
        self.permission_scope_hash = permission_scope_hash_for(
            tenant_id=self._initial_tenant, principal_id=principal_id)
        self._closed = False
        self._pacing_policy = client._policy
        self._resource_buckets: dict[tuple[str, str, str], AsyncTokenBucket] = {}
        self._foreign_hosts: dict[str, bool] = {}
        self._share_sites: dict[str, dict] = {}
        self._owner_sites: dict[tuple[str, str], list[dict]] = {}
        self._site_drives: dict[tuple, dict | ChatGraphError] = {}
        self._asking: dict[tuple, asyncio.Lock] = {}
        self._page_libraries: set[str] = set()
        self._deleted_users: list[dict] | None = None
        self._downloads = asyncio.Semaphore(_DOWNLOAD_SLOTS)

    async def _context(self) -> str:
        if self._closed:
            raise ChatGraphError("capture source is closed")
        if (self._client.client_id, self._client.tenant_id, self._client.client_secret) != (self._initial_app, self._initial_tenant, self._initial_secret):
            raise ChatGraphError("capture authorization context changed")
        try:
            token = await self._client._get_token()
            if not isinstance(token, str) or not token:
                raise ValueError
        except Exception:
            raise ChatGraphError("capture authorization token unavailable") from None
        _log_app_roles(self._initial_app, token)
        return token

    async def _pace(self, url: str):
        started = time.monotonic()
        try:
            await self._pace_inner(url)
        finally:
            waited = time.monotonic() - started
            resource_progress.paced(waited)
            if waited >= 1:
                logging.getLogger(__name__).info("chat_pace_wait ms=%d service=%s snapshot=%s", waited * 1000,
                    "graph" if urlsplit(url).hostname == _GRAPH_HOST else "storage", self.snapshot_id)

    async def _pace_inner(self, url: str):
        from shared.graph_rate_limiter import graph_rate_limiter
        await graph_rate_limiter.acquire(reason="chat_catalogue_capture")
        parsed = urlsplit(url)
        route = _chat_route(_path_scope(parsed.path)) if parsed.hostname == _GRAPH_HOST else None
        if route is None:
            # Shares, sites, drive items and downloads are SharePoint traffic: the global
            # bucket (and scoped admission) pace them, never the Teams chat budget.
            return
        name, resource = route
        env, default = _CHAT_ROUTE_RPS[name]
        if not await graph_rate_limiter.acquire_shared(
                f"chat:{name}:{self._initial_tenant}:{self._initial_app}", float(os.getenv(env, default))):
            # No shared coordinator: the per-process stream and app pacing of before.
            policy = self._pacing_policy
            await policy.stream_bucket.acquire()
            await policy.app_bucket.acquire()
        if graph_rate_limiter.scoped_enabled or resource is None:
            # Shared admission paces the HTTP grant across replicas without a second local delay.
            return
        key = (self._initial_tenant, *resource)
        bucket = self._resource_buckets.get(key)
        if bucket is None:
            bucket = _RESOURCE_BUCKETS.get(key)
            if bucket is None:
                bucket = AsyncTokenBucket(1, capacity=1)
                _RESOURCE_BUCKETS[key] = bucket
            self._resource_buckets[key] = bucket
        await bucket.acquire()

    async def _pause(self, response: httpx.Response | None, attempt: int):
        delay = parse_retry_after(response.headers.get("Retry-After")) if response is not None else None
        wait = min(120, max(0, retry_wait(response.status_code if response is not None else None, delay, attempt)))
        endpoint = "-"
        if response is not None:
            endpoint = "graph" if response.request.url.host == _GRAPH_HOST else "storage"
        logging.getLogger(__name__).warning("chat_graph_retry status=%s endpoint=%s attempt=%s retry_after=%s wait_s=%s snapshot=%s",
                       response.status_code if response is not None else "transport",
                       endpoint, attempt, delay, wait, getattr(self, "snapshot_id", None))
        await asyncio.sleep(wait)

    async def _expired_token_retry(self):
        self._client._access_token = None  # the next _context() mints a fresh token
        await asyncio.sleep(EXPIRED_TOKEN_RETRY_WAIT_S)

    async def _held(self, url, send):
        """Pace and send; under provider_hold_turn_scope a deferral (Microsoft's 429 Retry-After, an admission
        or pacing wait) is slept out and the request sent again, instead of handing the turn back."""
        from shared.provider_runtime import ProviderTurnDeferred, wait_held_deferral
        while True:
            try:
                await self._pace(url)
                return await send()
            except ProviderTurnDeferred as deferred:
                await wait_held_deferral(deferred)

    async def _json(self, url: str, *, params=None) -> dict:
        _target(url, stage="graph")
        auth_retries = 0
        for attempt in range(_THROTTLE_RETRIES + 1):
            token = await self._context()
            client = await self._client._get_shared_http()
            try:
                response = await self._held(url, lambda: client.get(url, params=params,
                    headers={"Authorization": f"Bearer {token}"}, follow_redirects=False))
            except httpx.TransportError:
                if attempt >= _RETRIES:
                    raise ChatGraphError("Graph capture transport retries exhausted") from None
                await self._pause(None, attempt)
                continue
            chat_trace.response(response, "metadata", snapshot=self.snapshot_id)
            await self._context()
            if auth_retries < _auth_retry_budget(response):
                auth_retries += 1
                await self._expired_token_retry()
                continue
            if response.status_code in (429, 500, 502, 503, 504) and attempt < _retries(response.status_code):
                await self._pause(response, attempt)
                continue
            if response.status_code != 200:
                raise ChatGraphError.from_response(response, stage="metadata")
            try:
                data = response.json()
            except ValueError:
                raise ChatGraphError("malformed Graph capture response") from None
            if not isinstance(data, dict):
                raise ChatGraphError("malformed Graph capture response")
            return data
        raise ChatGraphError("Graph capture retries exhausted")

    async def _pages(self, path: str, *, params=None, max_pages=None) -> AsyncIterator[list[dict]]:
        url = self._client.GRAPH_URL + path
        collection_path = _path_scope(urlsplit(url).path)
        seen = set()
        while True:
            parsed = urlsplit(url)
            canonical = parsed._replace(
                path="/".join(quote(part, safe="") for part in _path_scope(parsed.path)),
                query=urlencode(sorted(parse_qsl(parsed.query, keep_blank_values=True))),
            ).geturl()
            fingerprint = hashlib.sha256(canonical.encode()).digest()
            if fingerprint in seen:
                raise ChatGraphError("Graph capture cursor cycle")
            seen.add(fingerprint)
            data = await self._json(url, params=params)
            values = _collection_values(data)
            next_url = _collection_continuation(data, collection_path)
            yield values
            if next_url is None:
                return
            if max_pages is not None and len(seen) >= max_pages:
                raise ChatGraphError("Graph folder recovery page budget reached")
            url, params = next_url, None

    async def iter_chats(self) -> AsyncIterator[dict]:
        # Members ride along so topic-less chats can be labelled after their people.
        async for page in self._pages(f"/users/{_component(self.principal_id)}/chats",
                                      params={"$top": "50", "$expand": "members"}):
            for chat in page:
                yield chat

    async def iter_message_pages(self, chat_id: str, *, before=None) -> AsyncIterator[list[dict]]:
        # Membership comes from the principal-scoped chat list; message reads use the
        # direct chat route. On a real tenant the user-nested route returned inconsistent
        # subsets (364 vs 11 messages) while /chats/{id}/messages was stable.
        # Creation order: the default (lastModifiedDateTime) listing returned 139 of a meeting
        # chat's 4,689 messages on a real tenant; createdDateTime desc returned all of them.
        # ``before`` (aware datetime) resumes a listing: Graph honours `createdDateTime lt` only together
        # with this $orderby (otherwise it ignores the filter; callers also skip newer rows themselves).
        path = f"/chats/{_component(chat_id)}/messages"
        params = {"$top": "50", "$orderby": "createdDateTime desc"}
        if before is not None:
            params["$filter"] = f"createdDateTime lt {before.astimezone(timezone.utc):%Y-%m-%dT%H:%M:%S.000Z}"
        short = None
        async for page in self._pages(path, params=params):
            if len(page) > 50 or any(row.get("chatId", chat_id) != chat_id for row in page):
                raise ChatGraphError("Graph message page changed collection scope")
            if short is not None:
                yield short
                async for skipped in self._jumped_over(path, chat_id, short, page):
                    yield skipped
            short = page if len(page) < 50 else None
            if short is None:
                yield page
        if short is not None:
            yield short

    async def _jumped_over(self, path, chat_id, short, following):
        """Messages created between a short page and the next one. On a real tenant (8wkpkx 2026-12-10)
        the createdDateTime listing's continuation after a short page jumped straight to the next user
        message, skipping the chat's membersAdded system event in between (5 of 17 chats' events); a
        lastModifiedDateTime window over that gap returned it. One request per short page that has a
        next page (1 of 115 pages on a 5,664-message chat); an edited message keeps its place by creation."""
        from shared.chat_catalogue_entry import _graph_time
        upper = [_graph_time(row.get("createdDateTime")) for row in short]
        lower = [_graph_time(row.get("createdDateTime")) for row in following]
        if not upper or not lower or None in upper or None in lower or max(lower) >= min(upper):
            return
        upper, lower = min(upper), max(lower)
        stamp = lambda when: when.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        params = {"$top": "50", "$orderby": "lastModifiedDateTime desc",
                  "$filter": f"lastModifiedDateTime gt {stamp(lower)} and lastModifiedDateTime lt {stamp(upper)}"}
        async for page in self._pages(path, params=params):
            if any(row.get("chatId", chat_id) != chat_id for row in page):
                raise ChatGraphError("Graph message page changed collection scope")
            inside = [row for row in page if (when := _graph_time(row.get("createdDateTime"))) is not None and lower < when < upper]
            if inside:
                yield inside

    async def message_slice(self, chat_id: str, before, *, max_pages: int):
        """(messages created before ``before`` (None: from the newest), newest first, at most ``max_pages``
        pages of 50; True when the listing ended): one bounded slice of the rolling full check. Graph
        documents createdDateTime lt together with $orderby on it; the cursor is whole seconds."""
        # ponytail: holds the slice's payloads (max_pages x 50 messages) until its window is known; lower
        # CHAT_RECONCILE_SLICE_PAGES if memory gets tight, or stream the window into the rebuild page by page.
        found, pages = [], 0
        async for page in self.iter_message_pages(chat_id, before=before):
            found.extend(page)
            pages += 1
            if pages >= max_pages:
                return found, False
        return found, True

    async def get_message(self, chat_id: str, message_id: str):
        """The message, or None only when Graph answers 404 (it is gone)."""
        try:
            data = await self._json(f"{self._client.GRAPH_URL}/chats/{_component(chat_id)}/messages/{_component(message_id)}")
        except ChatGraphError as exc:
            if exc.status_code == 404:
                return None
            raise
        data.pop("@odata.context", None)    # a single entity carries it; listed messages do not
        return data

    async def message_delta(self, delta_link: str | None, *, since=None):
        """One round of this principal's chat-message delta feed: ({chat id: that chat's records, the
        full chatMessage payloads, in feed order} for chats with a new, edited or deleted message,
        next deltaLink). The per-user route covers one-on-one, group and meeting
        chats; /chats/{id}/messages/delta answers 400 (Codex 2026-11-05). A new feed starts at
        ``since`` (lastModifiedDateTime gt, the route's only filter; 50 per page at most)."""
        if delta_link is None:
            url = f"{self._client.GRAPH_URL}/users/{_component(self.principal_id)}/chats/getAllMessages/delta"
            params = {"$top": "50", "$filter": f"lastModifiedDateTime gt {since:%Y-%m-%dT%H:%M:%S.000Z}"}
        else:
            url, params = delta_link, None
        changed = {}
        for _ in range(100_000):
            data = await self._json(url, params=params)
            params = None
            for row in data.get("value") or []:
                chat_id = row.get("chatId") if isinstance(row, dict) else None
                if not isinstance(chat_id, str) or not chat_id:
                    raise ChatGraphError("delta record has no chat")
                changed.setdefault(chat_id, []).append(row)
            if isinstance(data.get("@odata.deltaLink"), str):
                return changed, data["@odata.deltaLink"]
            url = data.get(_NEXT_LINK)
            if not isinstance(url, str):
                raise ChatGraphError("delta round ended without a cursor")
        raise ChatGraphError("delta round did not finish")

    async def messages_modified_after(self, chat_id: str, after, *, max_pages: int):
        """Messages modified after ``after``, newest first (the order latest_message_change reads), or
        None when more than ``max_pages`` pages of 50 would be needed: the caller then reads the
        whole chat. Only the head of this ordering is used; a full enumeration uses createdDateTime."""
        from shared.chat_catalogue_entry import _graph_time
        path = f"/chats/{_component(chat_id)}/messages"
        found, pages = [], 0
        async for page in self._pages(path, params={"$top": "50", "$orderby": "lastModifiedDateTime desc"}):
            if pages >= max_pages:
                return None
            pages += 1
            for row in page:
                if not isinstance(row, dict) or row.get("chatId", chat_id) != chat_id:
                    raise ChatGraphError("Graph message page changed collection scope")
                modified = _graph_time(row.get("lastModifiedDateTime"))
                if modified is None:
                    raise ChatGraphError("Graph message has no modification time")
                if modified <= after:
                    return found
                found.append(row)
        return found

    async def changed_chats_since(self, since, until):
        """(chat ids with a message modified in (since, until), pages, messages): one per-user
        getAllMessages sweep (export API, no charge since 2025-08-25, 200 rps/app/tenant) instead of
        one request per chat. Rows are unordered; edits and soft deletes bump lastModifiedDateTime."""
        changed, pages, messages = set(), 0, 0
        async for page in self._export_pages(since, until):
            pages, messages = pages + 1, messages + len(page)
            changed.update(row["chatId"] for row in page if isinstance(row.get("chatId"), str) and row["chatId"])
        return changed, pages, messages

    def _export_pages(self, since, until):
        # Graph answers 400 unless the filter bounds lastModifiedDateTime on both sides (qfion 2026-12-04).
        window = (f"lastModifiedDateTime gt {since:%Y-%m-%dT%H:%M:%S.000Z}"
                  f" and lastModifiedDateTime lt {until:%Y-%m-%dT%H:%M:%S.000Z}")
        return self._pages(f"/users/{_component(self.principal_id)}/chats/getAllMessages",
                           params={"$top": "250", "$filter": window})

    async def export_messages(self, since, until, chats):
        """{chat id: rows} of ``chats`` only, from one getAllMessages sweep over (since, until): the user's
        own Teams copy, readable when /chats/{id}/messages answers 403 (qfion 2026-12-04: a cross-tenant
        1:1 refused directly returned all 5 rows, the other tenant's senders included)."""
        found = {}
        async for page in self._export_pages(since, until):
            for row in page:
                if row.get("chatId") in chats:
                    found.setdefault(row["chatId"], []).append(row)
        return found

    async def latest_message_change(self, chat_id: str):
        """Modification time of the chat's most recently modified message (None when empty):
        one request, used by the incremental unchanged-chat check."""
        from shared.chat_catalogue_entry import _graph_time
        data = await self._json(f"{self._client.GRAPH_URL}/chats/{_component(chat_id)}/messages",
                                params={"$top": "1", "$orderby": "lastModifiedDateTime desc"})
        values = data.get("value")
        if not isinstance(values, list):
            raise ChatGraphError("malformed Graph collection page")
        if not values:
            return None
        latest = _graph_time(values[0].get("lastModifiedDateTime") if isinstance(values[0], dict) else None)
        if latest is None:
            raise ChatGraphError("Graph message has no modification time")
        return latest

    async def iter_hosted_contents(self, chat_id: str, message_id: str) -> AsyncIterator[dict]:
        path = f"/chats/{_component(chat_id)}/messages/{_component(message_id)}/hostedContents"
        async for page in self._pages(path):
            for item in page:
                yield item

    @staticmethod
    def _file_identity(item: dict) -> tuple[str, str]:
        parent = item.get("parentReference")
        drive = parent.get("driveId") if isinstance(parent, dict) else None
        item_id = item.get("id")
        if not isinstance(drive, str) or not drive or not isinstance(item_id, str) or not item_id:
            raise ChatGraphError("Graph file identity unavailable")
        return drive, item_id

    async def resolve_file(self, source_url: str) -> dict:
        """The driveItem a chat file link names. A raw "#" is read both ways (hash_readings): the file is absent
        only when it is under every reading, and a failure that says nothing about the file outranks that."""
        if _link_only(_teams_file_link(source_url)):
            # Never ask Graph what it cannot answer. The link itself is kept as the reference.
            error = ChatGraphError("external web reference")
            error.code = EXTERNAL_LINK
            raise error
        readings = dict.fromkeys(link for whole in hash_readings(source_url)
                                 for link in hash_readings(_teams_file_link(whole)))
        failure = item = None
        for link in readings:
            try:
                item = await self._resolve_link(link)
            except ChatGraphError as exc:
                if len(readings) > 1 and "url_fingerprint" in (getattr(exc, "target_diagnostics", None) or {}):
                    # Diagnostics name the link as Microsoft gave it, not our reading of it.
                    exc.target_diagnostics["url_fingerprint"] = hashlib.sha256(
                        source_url.strip(" ").encode("utf-8", "surrogatepass")).hexdigest()
                if exc.status_code == 423 or getattr(exc, "retry_after", None) or isinstance(exc, GraphSourceRefused):
                    raise   # this reading's file or address exists, or Microsoft asks to wait
                if failure is None or (_absent(failure) and not _absent(exc)):
                    failure = exc
            else:
                if len(readings) == 1 or "folder" not in item:
                    return item   # a link cut inside a folder's name can name another folder, never the file
        if failure is None:
            return item
        raise failure

    async def _resolve_link(self, source_url: str) -> dict:
        source_url, rejection = _graph_reference(source_url)
        parsed = urlsplit(source_url)
        if (container := container_of(parsed.path)) and isinstance(
                closed := self._site_drives.get((parsed.hostname, container.lower())), GraphSourceRefused):
            raise copy(closed)   # known in this run: no question about any single link into it
        direct = graph_file_path(source_url) if rejection is None else None
        path = direct or _share_path(source_url)
        try:
            item = await self._json(self._client.GRAPH_URL + path)
        except ChatGraphError as exc:
            # A rejected sharing grant and a refusal on the file itself are different outcomes.
            exc.share_lookup = path.startswith("/shares/")
            if direct:
                # A Graph endpoint is not itself a SharePoint site or library.
                web = embedded_share_url(path)
                if not web:
                    raise
                try:
                    source_url = _target(web, stage="reference")
                except ChatGraphError:
                    raise exc from None
                if urlsplit(source_url).hostname == _GRAPH_HOST:
                    raise
                if "#" in web:
                    return await self.resolve_file(web)
            if rejection is not None:
                exc.target_diagnostics = getattr(rejection, "target_diagnostics", None)
            item = await self._recover_share(source_url, exc, rejection)
        if not matches_file_reference(path, item):
            raise ChatGraphError("Graph file identity changed")
        self._file_identity(item)
        return item

    async def _verified_share_site(self, host, path, error):
        """Only Graph can authorize a SharePoint destination for the pinned tenant. ``path``: "" is the root site."""
        origin = "https://" + host + path
        if origin not in self._share_sites:
            site = await self._container(host, path) if container_of(path) else await self._json(
                f"{self._client.GRAPH_URL}/sites/{host}" + (":" + path if path else ""), params={"$select": "id,webUrl,sharepointIds"})
            ids = site.get("sharepointIds")
            if (not isinstance(ids, dict) or not site.get("id") or not ids.get("siteId") or not ids.get("webId")
                    or str(ids.get("tenantId")).lower() != str(self._initial_tenant).lower()
                    or str(site.get("webUrl")).rstrip("/").lower() != origin.lower()):
                raise ChatFileLookupIncomplete("sharing_site", error)
            self._share_sites[origin] = site
        return self._share_sites[origin]

    async def _container(self, host, path):
        """The site of an embedded container (Loop), asked for once in this run whatever Microsoft answers, a throttle and an
        outage too: thousands of messages can link into one container."""
        key = (host, path.lower())
        if key not in self._site_drives:
            try:
                found = await self._json(f"{self._client.GRAPH_URL}/sites/{host}:{path}", params={"$select": "id,webUrl,sharepointIds"})
            except ChatGraphError as exc:
                found = copy(await self._closed_site(urlsplit(f"https://{host}{path}"), path.split("/")[1:], exc) or exc)
            self._site_drives[key] = found
        found = self._site_drives[key]
        if isinstance(found, ChatGraphError):
            raise copy(found)
        return found

    async def _sites_of_owner(self, host, short_name, error):
        """The OneDrive sites of the accounts ``/:x:/p/<short name>/`` can mean: the sign-in name before the "@" with
        every special character as "_", as SharePoint builds a personal site's name. The file's own id decides which."""
        fold = lambda name: re.sub(r"[^a-z0-9]", "_", name.lower())
        start = re.match(r"[a-z0-9]*", short_name.lower())[0]
        if start and (host, fold(short_name)) not in self._owner_sites:
            sites = []
            async for page in self._pages("/users", params={"$filter": f"startsWith(userPrincipalName,'{start}')",
                                                            "$select": "id,userPrincipalName", "$top": "999"}):
                for user in page:
                    if fold(str(user.get("userPrincipalName")).partition("@")[0]) != fold(short_name):
                        continue
                    try:
                        drive = await self._json(f"{self._client.GRAPH_URL}/users/{_component(user['id'])}/drive",
                                                 params={"$select": "webUrl"})
                        home = urlsplit(drive.get("webUrl") or "")
                        if home.hostname == host:
                            sites.append(await self._verified_share_site(host, "/".join(home.path.split("/")[:3]), error))
                    except ChatGraphError as exc:
                        if exc.status_code != 404 or getattr(exc, "retry_after", None):
                            raise
                        # no OneDrive
            self._owner_sites[host, fold(short_name)] = sites
        return self._owner_sites.get((host, fold(short_name)), [])

    async def _moved_file(self, parsed, file_id, error):
        """A direct link spells a path, which a rename or a move inside the site breaks. Its attachment id in Teams is the
        file's own id (chatMessage docs: the GUID in the driveItem's eTag), so every library of the site is asked for it.
        Missing only when neither is there; a question Microsoft did not answer leaves it open."""
        try:
            segments, _ = library_target(parsed)
        except ValueError:
            segments = []
        segments = segments or sharing_site(parsed)
        guid = _guid(file_id)
        if not segments or not guid:
            raise error
        try:
            return await self._resolve_by_path(parsed, segments[:2], guid, _absent_file())
        except ChatGraphError as exc:
            if exc.status_code == 404 and not getattr(exc, "retry_after", None):
                raise error from None
            raise

    async def find_stored_file(self, link, drive_id, etag, error: ChatGraphError) -> dict:
        """An earlier backup stored the file, and Graph answers 404 for the item id it had (``error``). An item id
        belongs to its library, so a move to another library of the site ends it. The stored eTag carries the file's
        own id: ask every library of the site for that one. No certificate needed, whatever the link looks like."""
        guid = _guid(etag.strip('"').partition(",")[0]) if isinstance(etag, str) else None
        if not guid:
            raise error
        try:
            library = await self._json(f"{self._client.GRAPH_URL}/drives/{_component(drive_id)}",
                                       params={"$select": "sharePointIds"})
        except ChatGraphError as exc:
            if exc.status_code != 404 or getattr(exc, "retry_after", None):
                raise
            library = {}   # deleted after the move, or with its site: the link still names the site
        ids = library.get("sharePointIds") or {}
        site = urlsplit(ids.get("siteUrl") or "")
        if not site.hostname:
            try:
                parsed = urlsplit(_target(link, stage="reference"))
            except ChatGraphError:
                raise error from None
            return await self._moved_file(parsed, guid, error)
        try:
            return await self._resolve_by_path(
                site, [unquote(part) for part in site.path.split("/") if part], guid, _absent_file(),
                verified_site={"id": f"{site.hostname},{ids.get('siteId')},{ids.get('webId')}"})
        except ChatGraphError as exc:
            if exc.status_code == 404 and not getattr(exc, "retry_after", None):
                raise error from None
            raise

    async def recover_first_share(self, link, file_id, error: ChatGraphError) -> dict:
        """No saved file ID. The link did not lead to the file: look for the file itself, by its own id. SharePoint
        names it for a sharing link; a direct link's attachment id is it. The name proves nothing: files get renamed."""
        details = getattr(error, "target_diagnostics", None) or {}
        status = error.status_code
        if isinstance(error, ChatFileLookupIncomplete) and details.get("lookup_stage") == "library_match":
            status = details.get("lookup_status")
        rejected_share = getattr(error, "share_lookup", False) and (error.status_code == 400 or _reference_denied(error))
        missing = status == 404 and getattr(error, "code", None) in ("itemNotFound", "notFound")
        if (not (rejected_share or missing or isinstance(error, GraphFileNotListed)) or getattr(error, "retry_after", None)
                or not isinstance(link, str) or len(link) > 4096):
            raise error
        link = _target(_teams_file_link(link.strip(" ")), stage="reference")
        nested = embedded_share_url(graph_file_path(link) or "")
        if nested:
            link = _target(nested, stage="reference")
        parsed = urlsplit(link)
        if not is_sharing_link(parsed):
            return await self._moved_file(parsed, file_id, error)
        if missing and loop_file(parsed) and not self._client._load_sharepoint_cert():
            raise error   # asked for by the id in the link, in every library of its site (_recover_share); no other way to look
        segments = sharing_site(parsed)
        if segments is None:
            # Nobody asked for the file: never "missing". A 400 keeps Microsoft's own codes, and stays open as it is.
            raise error if error.status_code == 400 else ChatFileLookupIncomplete("sharing_form", error)
        await self._context()
        host = parsed.hostname
        final = error.status_code != 400   # a 404 below is the file's verdict, but a 400 may be our own request
        sites = []
        try:
            sites = [await self._verified_share_site(host, "".join("/" + part for part in segments), error)]
        except ChatGraphError as exc:
            if exc.status_code != 404 or getattr(exc, "retry_after", None):
                raise
            if re.match("/:[^/]+/p/", parsed.path, re.I):
                # /:x:/p/john/ carries a short name, the site is /personal/john_contoso_com: this 404 says nothing.
                final, sites = False, await self._sites_of_owner(host, segments[1], error)
            if not sites:
                if final:
                    raise   # the link spells its site, and the site is gone
                raise ChatFileLookupIncomplete("sharing_site", exc) from None
        if not self._client._load_sharepoint_cert():
            # No app holds a certificate: nobody asked where the file is, and it may well exist (dev tenant
            # 2026-12-22: 16 of 16 did). Never a verdict; the reason names what is missing.
            failure = ChatFileLookupIncomplete("sharing_certificate", error)
            failure.code = "sharePointCertificateNotConfigured"
            raise failure
        origin = sites[0]["webUrl"].rstrip("/")   # any site answers: the token carries the id
        try:
            result = await self._sharepoint_lookup_client()._sharepoint_rest_json(
                host, origin + "/_api/web/GetSharingLinkData(@url)",
                params={"@url": "'" + link.replace("'", "''") + "'"}, stage="sharing_link",
                budget=_sharepoint_quick_budget, timeout=20)
        except ProviderReadError as exc:
            failure = ChatFileLookupIncomplete("sharing_link", exc)
            failure.retry_after = exc.retry_after
            raise failure from None
        except httpx.HTTPError:
            failure = ChatFileLookupIncomplete("sharing_auth", error)
            failure.code = "sharePointTokenUnavailable"   # ours: the certificate is not accepted for its app
            raise failure from None
        await self._context()
        guid = sharing_guid(result)
        if not guid:
            raise ChatFileLookupIncomplete("sharing_identity", error)
        # SharePoint names a deleted file too. Graph's 404 for that id in every library of the site is then the
        # file's verdict, as a 404 path is for a direct library link, whether the share answered 403 or 404.
        for site in sites:
            try:
                item = await self._resolve_by_path(parsed, urlsplit(site["webUrl"].rstrip("/")).path.split("/")[1:],
                                                   guid, _absent_file(), verified_site=site)
                break
            except ChatGraphError as exc:
                if final or exc.status_code != 404 or getattr(exc, "retry_after", None):
                    raise
                missed = exc
        else:
            raise ChatFileLookupIncomplete("sharing_document", missed)
        listed = item.get("listItem")
        ids = listed.get("sharepointIds") if isinstance(listed, dict) else None
        if (not isinstance(ids, dict) or not ids.get("listId") or not item.get("eTag")
                or item.get("remoteItem") is not None or not isinstance(item.get("file"), dict)
                or str(ids.get("listItemUniqueId")).lower() != guid
                or any(ids.get(k) != site["sharepointIds"][k] for k in ("tenantId", "siteId", "webId"))):
            raise ChatFileLookupIncomplete("sharing_identity", error)
        self._file_identity(item)
        return item

    def _sharepoint_lookup_client(self):
        """SharePoint REST takes only the certificate app's token. A chat pinned to another pool app still
        asks for the sharing-link metadata (file GUID) as that app, in this job's tenant only, admitted and
        paced under that app's SharePoint key. Every Graph read, the file's included, stays on the pinned app."""
        app = self._client._sharepoint_app_id()
        if app == self._initial_app:
            return self._client
        lookup = getattr(self, "_sp_lookup", None)
        if lookup is None:
            # No Graph secret: this client only ever mints the certificate's SharePoint token.
            lookup = self._sp_lookup = _PinnedGraphClient(app, None, self._initial_tenant)
        return lookup

    async def recover_library_share(self, web: str, response: httpx.Response) -> dict | None:
        """Reuse a failed single or batch response without issuing the same share GET again."""
        try:
            error = ChatGraphError.from_response(response, stage="metadata")
            item = await self._recover_share(_target(web, stage="reference"), error, None)
            self._file_identity(item)
            return item
        except ChatGraphError:
            # The legacy API returns None for an unresolved item. Do not cache this miss.
            return None

    async def _recover_share(self, source_url, error, rejection):
        if getattr(error, "retry_after", None):
            raise error
        if error.status_code not in (400, 403, 404) and not error.can_check_locked_file:
            raise error
        parsed = urlsplit(source_url)
        # A short URL host such as 1drv.ms is not a SharePoint site. Probing
        # /sites/1drv.ms can itself produce a misleading 400 invalidRequest.
        if not parsed.hostname.endswith((".sharepoint.com", ".sharepoint.us")):
            raise _route_end(error, "storage_host")
        try:
            segments, guid = library_target(parsed)
        except ValueError:
            # An unreadable selector cannot establish that a file was deleted.
            if error.status_code == 404:
                raise ChatFileLookupIncomplete("viewer_selector", error) from None
            raise _route_end(error, "viewer_selector") from None
        loop = None if segments else loop_file(parsed)
        if loop:
            segments, guid = loop   # the link carries its file's own id: no certificate is needed to look for it
        elif not segments and (site := sharing_site(parsed)) and (error.status_code == 423 or site[0].lower() == "contentstorage"):
            # Which file is locked or refused is unknown, but not in which site. A container (Loop) is asked at once: when
            # it is closed, it is the reason for any answer to a link into it, and what the next runs ask for.
            segments = site
        if error.status_code == 404 and not segments:
            raise error
        # A 423 already establishes a lock. Do not infer a foreign tenant
        # from an additional host probe or convert this lock to a missing file.
        if error.status_code != 423 and await self._foreign_host(parsed.hostname):
            external = ChatGraphError("Graph file is held by another tenant", status_code=403)
            external.code = EXTERNAL_TENANT_FILE
            raise external from None
        try:
            return await self._resolve_by_path(parsed, segments, guid, _absent_file() if loop else error)
        except ChatGraphError as failure:
            if failure is error and _reference_denied(error) and error.status_code == 400 and not is_sharing_link(parsed):
                await self._refuse_page(source_url, error)
            raise failure.after_alternate(error) from None

    async def _refuse_page(self, source_url, error):
        """400 for a link: the address exists but holds no file, or our request was wrong. Proof is Microsoft's own
        answer to the same link: a list of the site without a drive, its page library, or the site itself."""
        source_url = source_url.rstrip("/")
        if not urlsplit(source_url).path and self._foreign_hosts.get(urlsplit(source_url).hostname) is False:
            raise GraphSourceRefused("sharepoint_site", error)   # _foreign_host just read the root site
        share = self._client.GRAPH_URL + _share_path(source_url).removesuffix("/driveItem")
        reason = None
        try:
            found = await self._json(share + "/list", params={"$select": "webUrl,list", "$expand": "drive($select=id)"})
            listed = found.get("list")
            template = listed.get("template") if isinstance(listed, dict) else None
            if template == "webPageLibrary":
                reason = "sharepoint_page"
            elif template and not found.get("drive"):
                reason = "sharepoint_list"
        except ChatGraphError as exc:
            if getattr(exc, "retry_after", None) or exc.status_code not in (400, 403, 404):
                raise
            if exc.status_code == 400:
                try:
                    site = await self._json(share + "/site", params={"$select": "webUrl"})
                except ChatGraphError as failure:
                    if getattr(failure, "retry_after", None) or failure.status_code not in (400, 403, 404):
                        raise
                else:   # /site also names the site around any other address
                    path = lambda url: unquote(urlsplit(url).path).rstrip("/").lower()
                    if path(site.get("webUrl") or "") == path(source_url):
                        reason = "sharepoint_site"
        if reason:
            raise GraphSourceRefused(reason, error)

    async def _closed_site(self, parsed, segments, exc):
        """The whole site refuses us, or None: it is locked (423), or it is another app's container (SharePoint
        Embedded: only apps an administrator granted access may open it, live 2026-12-22: 403 on every route)."""
        site = f"https://{parsed.hostname}/" + "/".join(quote(part, safe="") for part in segments[:2])
        area = segments[0].lower() if segments else None
        if getattr(exc, "retry_after", None):
            return None
        if exc.status_code == 403 and area == "contentstorage" and getattr(exc, "code", None) == "accessDenied":
            return GraphSourceRefused("loop_component", exc, site=site)
        if exc.status_code != 423:
            return None
        if area != "personal":
            return GraphSourceRefused("site_locked", exc, site=site, settled=False)
        try:
            state, owner = await self._onedrive_owner(segments[1])
        except ChatGraphError:
            state = owner = None   # the directory was not readable: nothing is known about the owner
        reason = "onedrive_owner_left" if state else "onedrive_locked"
        return GraphSourceRefused(reason, exc, site=site, sub_reason=state, owner=owner, settled=bool(state))

    async def _onedrive_owner(self, personal):
        """(why the owner is gone or None, sign-in name or None) of ``/personal/<personal>``: the sign-in name with every
        special character as "_". The address only leads to the account; the directory's answer is the proof."""
        fold = lambda name: re.sub(r"[^a-z0-9]", "_", str(name).lower())
        start = re.match(r"[a-z0-9]*", personal.lower())[0]
        if not start:
            return None, None
        async for page in self._pages("/users", params={"$filter": f"startsWith(userPrincipalName,'{start}')",
                "$select": "id,userPrincipalName,accountEnabled,assignedPlans", "$top": "999"}):
            for user in page:
                name = user.get("userPrincipalName")
                if fold(name) != fold(personal):
                    continue
                plans = user.get("assignedPlans")
                if user.get("accountEnabled") is False:
                    return "disabled", name
                if isinstance(plans, list) and not any(plan.get("service") == "SharePoint" and
                        plan.get("capabilityStatus") in ("Enabled", "Warning") for plan in plans if isinstance(plan, dict)):
                    return "unlicensed", name
                return None, name
        if self._deleted_users is None:
            try:
                self._deleted_users = [user async for page in self._pages("/directory/deletedItems/microsoft.graph.user",
                    params={"$select": "id,userPrincipalName", "$top": "999"}) for user in page]
            except ChatGraphError as exc:
                if getattr(exc, "retry_after", None) or exc.status_code not in (400, 403, 404):
                    raise
                self._deleted_users = []   # not readable for this app; the account is missing either way
        for user in self._deleted_users:   # Microsoft puts the id in front of a deleted user's sign-in name
            name = re.sub("^" + str(user.get("id")).replace("-", ""), "", str(user.get("userPrincipalName")), flags=re.I)
            if fold(name) == fold(personal):
                return "deleted", name
        return "no_account", None

    async def site_opened(self, site: str):
        """One request for a site recorded as closed: None while Microsoft still refuses it, else the time it
        answered (also when it is gone: its files get a new answer). Any other failure is raised: unknown."""
        parsed = urlsplit(site)
        try:
            if container_of(parsed.path):
                await self._container(parsed.hostname, parsed.path)
            else:
                await self._json(f"{self._client.GRAPH_URL}/sites/{parsed.hostname}:{parsed.path}", params={"$select": "id"})
        except ChatGraphError as exc:
            if exc.status_code in (403, 423) and not getattr(exc, "retry_after", None):
                return None
            if exc.status_code != 404:
                raise
        return datetime.now(timezone.utc)

    async def _foreign_host(self, host) -> bool:
        """Graph answers /sites/{host} with 400 invalidRequest for any host outside the app's
        tenancy (a file another tenant shared into the chat). Only that answer is proof:
        200 or an error (throttling, outage) keeps the normal dead-link handling."""
        if host not in self._foreign_hosts:
            try:
                await self._json(f"{self._client.GRAPH_URL}/sites/{_component(host)}")
                self._foreign_hosts[host] = False
            except ChatGraphError as exc:
                if getattr(exc, "retry_after", None):
                    raise
                if exc.status_code != 400 or not _reference_denied(exc):
                    return False
                self._foreign_hosts[host] = True
        return self._foreign_hosts[host]

    async def _list_libraries(self, key, parsed, segments, verified_site, container=None):
        """The libraries of a site into _site_drives, or Microsoft's answer that there are none to look in."""
        site_path = "/".join(quote(part, safe="") for part in segments[:2])
        site = None
        try:
            site = verified_site or await (self._container(parsed.hostname, container) if container else
                                           self._json(f"{self._client.GRAPH_URL}/sites/{parsed.hostname}:/{site_path}"))
            libraries = {}
            async for page in self._pages(f"/sites/{_component(site.get('id'))}/drives",
                                          params={"$select": "id,webUrl,system"}):   # system: also hidden ones
                for drive in page:
                    location = urlsplit(drive.get("webUrl") or "")
                    if location.hostname == parsed.hostname:
                        path = tuple(unquote(part).lower() for part in location.path.split("/") if part)
                        if path[-1:] == ("sitepages",):
                            self._page_libraries.add(drive["id"])
                        elif "system" in drive:
                            continue
                        libraries[path] = drive["id"]
        except ChatGraphError as exc:
            closed = await self._closed_site(parsed, segments, exc)
            if closed is not None:
                self._site_drives[key] = closed
                raise copy(closed) from None
            if exc.status_code not in (403, 404) or getattr(exc, "retry_after", None):
                raise  # Preserve throttling/outage instead of reporting a missing share.
            if site is not None and exc.status_code == 404:
                # The site exists. A failure listing its drives, even on a
                # later page, says nothing about the file or the other drives.
                raise ChatFileLookupIncomplete("library_list", exc) from None
            # Keep safe provider fields without retaining a traceback, credentials
            # or any attachment-specific diagnostics from a subsequent raise.
            self._site_drives[key] = copy(exc)
        else:
            self._site_drives[key] = libraries

    async def _resolve_by_path(self, parsed, segments, guid, denied: ChatGraphError, *, verified_site=None) -> dict:
        """Resolve a failed share through the verified libraries of its owning site."""
        if not segments and verified_site is None:
            raise _route_end(denied, "no_library_path")
        # A direct link's site is its first two segments; a verified site may lie deeper or be the root.
        key = (parsed.hostname, *(segments[:2] if verified_site is None else segments))
        container = container_of("/" + "/".join(segments))
        if container:   # its libraries too are asked for once in this run, whatever the answer (_container): one link at a time
            async with self._asking.setdefault(key, asyncio.Lock()):
                if key not in self._site_drives:
                    try:
                        await self._list_libraries(key, parsed, segments, verified_site, container)
                    except ChatGraphError as exc:
                        self._site_drives[key] = copy(exc)
            if isinstance(self._site_drives[key], ChatGraphError):
                raise copy(self._site_drives[key])
        elif key not in self._site_drives:
            await self._list_libraries(key, parsed, segments, verified_site)
        drives = self._site_drives[key]
        if isinstance(drives, ChatGraphError):
            if drives.status_code == 404 or denied.status_code == 404 or isinstance(drives, GraphSourceRefused):
                raise copy(drives)
            raise _route_end(denied, "library_list")
        if guid:
            return await self._document_by_guid(drives, segments, guid, denied)
        for size in range(len(segments) - 1, 2, -1):
            drive = drives.get(tuple(part.lower() for part in segments[:size]))   # SharePoint paths ignore case
            if isinstance(drive, str) and drive:
                item = await self._library_file(drive, segments[size:], denied)
                if drive in self._page_libraries:
                    raise GraphSourceRefused("sharepoint_page", denied)
                return item
        if denied.status_code == 404:
            raise ChatFileLookupIncomplete("library_match", denied)
        raise _route_end(denied, "library_match")

    async def _document_by_guid(self, drives, site, guid, denied):
        """Office viewers carry a GUID and site, but no reliable filename or library."""
        prefix = tuple(part.lower() for part in site)
        failure = None
        for path, drive in drives.items():
            if path[:len(prefix)] != prefix or not isinstance(drive, str) or not drive or drive in self._page_libraries:
                continue
            route = item_metadata_path("/drives/" + quote(drive, safe="!"), guid)
            try:
                item = await self._json(self._client.GRAPH_URL + route)
            except ChatGraphError as exc:
                if not _reference_denied_or_missing(exc):
                    raise
                # Another site library can still contain the document. Keep
                # a refusal over a later miss if no library returns the file.
                if failure is None or failure.status_code == 404:
                    failure = exc
                continue
            if not matches_file_reference(route, item):
                raise ChatGraphError("Graph document identity changed")
            return item
        if failure is None:
            raise ChatFileLookupIncomplete("library_match", denied)
        raise failure if failure.status_code != 404 else denied

    async def _library_file(self, drive, parts, share_error):
        root = f"/drives/{quote(drive, safe='!')}/root"
        path = "/".join(quote(part, safe="") for part in parts)
        route = f"{root}:/{path}"
        try:
            item = await self._json(self._client.GRAPH_URL + route)
        except ChatGraphError as exc:
            # A denied share or path alone cannot distinguish a permission gap
            # from a stale link. Never turn a failed folder probe into a deletion.
            if not (_reference_denied_or_missing(share_error) and _reference_denied_or_missing(exc)):
                raise
            path_error = exc
        else:
            if not matches_file_reference(route, item) or item.get("remoteItem") is not None:
                raise ChatGraphError("Graph library file identity changed")
            return item
        directory = root if len(parts) == 1 else f"{root}:/{path.rsplit('/', 1)[0]}:"
        try:
            async for row in self._folder_entries(directory):
                if row["name"].casefold() == parts[-1].casefold():
                    if (self._file_identity(row)[0] != drive or not isinstance(row.get("file"), dict)
                            or row.get("remoteItem") is not None):
                        raise ChatGraphError("Graph folder entry does not identify an owned file")
                    return row
        except ChatGraphError as exc:
            if exc.status_code in (404, 410) and not getattr(exc, "retry_after", None):
                raise path_error from None
            raise
        if path_error.status_code == 404:
            raise path_error
        raise GraphFileNotListed(share_error, path_error)

    async def _folder_entries(self, directory):
        """Bound the additional work per broken reference. A cap cannot certify absence."""
        params = {"$select": "id,name,file,parentReference,size,eTag,cTag,webUrl,remoteItem", "$top": "200"}
        async for page in self._pages(f"{directory}/children", params=params, max_pages=5):
            for row in page:
                if not isinstance(row.get("name"), str) or not row["name"]:
                    raise ChatGraphError("Graph folder entry has no name")
                yield row

    async def refresh_file(self, drive_id: str, item_id: str) -> dict:
        item = await self._json(f"{self._client.GRAPH_URL}/drives/{_component(drive_id)}/items/{_component(item_id)}")
        if self._file_identity(item) != (drive_id, item_id):
            raise ChatGraphError("Graph file identity changed")
        return item

    @asynccontextmanager
    async def _stream(self, url: str, *, graph: bool, expected_size: int | None = None, server_retries: int = _RETRIES):
        from shared.provider_runtime import ProviderTurnDeferred, wait_held_deferral
        token = await self._context()
        client = await self._client._get_shared_http()
        headers = {"Accept-Encoding": "identity"}
        if graph:
            headers["Authorization"] = f"Bearer {token}"
            headers["ConsistencyLevel"] = "eventual"
        redirects = 0
        attempt = auth_retries = 0
        yielded = False
        while True:
            _content_target(url, graph=graph)
            if graph:
                headers["Authorization"] = f"Bearer {await self._context()}"
            try:
                await self._pace(url)
                async with self._downloads, client.stream("GET", url, headers=headers, follow_redirects=False) as response:
                    chat_trace.response(response, "content" if graph else "download")
                    await self._context()
                    if response.status_code in (301, 302, 303, 307, 308):
                        url = _content_target(url, graph=graph, response=response, redirects=redirects)
                        # Graph credentials must never accompany a storage request or resume.
                        graph, headers = False, {"Accept-Encoding": "identity"}
                        redirects += 1
                        continue
                    expired = False
                    if graph and response.status_code == 401:
                        await response.aread()  # small error body; aiter_bytes below replays it
                        expired = auth_retries < _auth_retry_budget(response)
                    if expired:
                        retry_response = None
                    elif response.status_code in (429, 500, 502, 503, 504) and attempt < _retries(response.status_code, server_retries):
                        # Close this response before waiting and retrying.
                        retry_response = response
                    else:
                        retry_response = None
                        if response.status_code != 200:
                            # Error bodies may contain signed URLs; retain only safe fields.
                            error_bytes = bytearray()
                            async for chunk in response.aiter_bytes(4096):
                                error_bytes.extend(chunk)
                                if len(error_bytes) > 16384:
                                    error_bytes.clear()
                                    break
                            safe_response = httpx.Response(response.status_code,
                                headers=response.headers, content=bytes(error_bytes), request=response.request)
                            failure = ChatGraphError.from_response(safe_response, stage="content")
                            failure.graph_response = graph
                            raise failure
                        if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                            raise ChatGraphError("unexpected capture content encoding")
                        length = _content_length(response)
                        if length is not None and expected_size is not None and length != expected_size:
                            raise ChatContentLengthChanged("capture content length changed")
                        expected = expected_size if expected_size is not None else length
                        # A dropped file download continues from the bytes already handed out (the
                        # caller spools them), for the same version only: If-Range ETag, and only a
                        # 206 with exactly the remaining range is accepted. Hosted $value is small.
                        etag = response.headers.get("ETag")
                        resumable = not graph and expected is not None and bool(etag)
                        final_url = url

                        async def chunks():
                            total, current, resumes = 0, response, 0
                            async with AsyncExitStack() as resumed:
                                while True:
                                    try:
                                        if current is None:
                                            current = await resumed.enter_async_context(client.stream("GET", final_url,
                                                headers={**headers, "Range": f"bytes={total}-", "If-Range": etag},
                                                follow_redirects=False))
                                            chat_trace.response(current, "resume")
                                            if (current.status_code != 206 or current.headers.get("Content-Range")
                                                    != f"bytes {total}-{expected - 1}/{expected}"
                                                    or current.headers.get("Content-Encoding", "identity").lower() != "identity"):
                                                raise ChatGraphError("capture content resume refused")
                                        async for chunk in current.aiter_bytes(chunk_size=65536):
                                            total += len(chunk)
                                            if expected is not None and total > expected:
                                                raise ChatGraphError("capture content length exceeded")
                                            yield chunk
                                        break
                                    except httpx.HTTPError:
                                        if not resumable or total >= expected or resumes >= _RETRIES:
                                            raise ChatContentInterrupted("capture content stream interrupted") from None
                                    await resumed.aclose()
                                    await self._pause(None, resumes)
                                    resumes, current = resumes + 1, None
                                    await self._pace(final_url)
                            if expected is not None and total != expected:
                                raise ChatGraphError("capture content length incomplete")
                            await self._context()

                        iterator = chunks()
                        yielded = True
                        try:
                            yield iterator, expected, response.headers.get("Content-Type", "application/octet-stream")
                        finally:
                            await iterator.aclose()
                        return
                if expired:
                    auth_retries += 1
                    await self._expired_token_retry()
                    continue
                await self._pause(retry_response, attempt)
                attempt += 1
            except ProviderTurnDeferred as deferred:
                # Before the body is handed out: under provider_hold_turn_scope wait it out and send again.
                if yielded:
                    raise
                await wait_held_deferral(deferred)
            except httpx.HTTPError:
                # Before the body is handed out (no free connection, connect/reset): try again.
                if yielded or attempt >= _RETRIES:
                    raise ChatGraphError("capture content request failed") from None
                await self._pause(None, attempt)
                attempt += 1

    @asynccontextmanager
    async def open_file(self, drive_item: dict):
        size = drive_item.get("size")
        if size is not None and (type(size) is not int or size < 0):
            raise ChatGraphError("invalid Graph file content length")
        async with AsyncExitStack() as stack:
            opened = await self._open_file_stream(stack, drive_item, size)
            # Never retry a downstream failure or append fresh bytes to a partial stream.
            yield opened

    async def _open_file_stream(self, stack, drive_item, size):
        rejected = None
        url = drive_item.get("@microsoft.graph.downloadUrl")
        if isinstance(url, str) and url:
            try:
                return await stack.enter_async_context(self._stream(url, graph=False, expected_size=size))
            except ChatGraphError as exc:
                if not _retry_by_content(exc, drive_item):
                    raise
                rejected = exc
        drive_id, item_id = self._file_identity(drive_item)
        path = f"/drives/{_component(drive_id)}/items/{_component(item_id)}/content"
        try:
            return await stack.enter_async_context(self._stream(
                self._client.GRAPH_URL + path, graph=True, expected_size=size))
        except ChatGraphError as failure:
            # Only a known file version can safely use a share as an alternate byte source.
            recoverable = _reference_denied_or_missing(failure) or getattr(failure, "code", None) == UNTRUSTED_TARGET
            if not (recoverable and drive_item.get("webUrl")
                    and isinstance(drive_item.get("eTag"), str) and drive_item["eTag"] and size is not None):
                raise failure.after_alternate(rejected) from None
            primary = failure
        try:
            return await stack.enter_async_context(self._share_stream(drive_item, size, primary, rejected))
        except ChatGraphError as failure:
            if failure.status_code in (404, 410):
                raise primary.after_alternate(rejected) from None
            raise failure.after_alternate(rejected) from None

    async def _verify_share_version(self, endpoint, expected):
        try:
            current = await self._json(endpoint)
        except ChatGraphError as error:
            if error.status_code in (404, 410):
                raise ChatGraphError("Graph share version could not be verified") from None
            raise
        if (self._file_identity(current) != self._file_identity(expected)
                or current.get("eTag") != expected["eTag"] or current.get("size") != expected.get("size")):
            raise ChatGraphError("Graph share identifies a different file version")

    @asynccontextmanager
    async def _share_stream(self, item, size, primary, rejected):
        """Read the documented share content route only for a pinned file. Check it again at EOF."""
        # This is an alternate for a real file. A non-storage webUrl cannot
        # change that file into an ordinary external web card.
        link, rejection = _graph_reference(item["webUrl"])
        path = file_reference_path(link) if rejection is None else _share_path(link)
        if not path.startswith("/shares/"):
            # Repeating the same drive request cannot establish two independent denials.
            raise primary
        endpoint = self._client.GRAPH_URL + path
        await self._verify_share_version(endpoint, item)
        async with AsyncExitStack() as stream:
            try:
                opened = await stream.enter_async_context(self._stream(
                    endpoint + "/content", graph=True, expected_size=size))
            except ChatGraphError as failure:
                # A storage redirect, local refusal, lock, challenge or single 403 is inconclusive.
                if (_graph_denial(primary) and _graph_denial(failure)
                        and (rejected is None or _reference_denied(rejected))):
                    raise GraphContentDenied(failure) from None
                raise
            # Validate only after a successful read. An interrupted stream or
            # cancellation must propagate without another network call.
            finished = False
            try:
                yield opened
                finished = True
            finally:
                if finished:
                    await self._verify_share_version(endpoint, item)

    @asynccontextmanager
    async def open_hosted(self, chat_id: str, message_id: str, hcid: str):
        path = f"/chats/{_component(chat_id)}/messages/{_component(message_id)}/hostedContents/{_component(hcid)}/$value"
        # Real tenant: every /views/video item answered 500 on every try (57/57) while images and
        # audio downloaded; one request records it unavailable instead of ~17 s of retries.
        retries = 0 if _hosted_view(hcid) == "video" else _RETRIES
        async with self._stream(self._client.GRAPH_URL + path, graph=True, server_retries=retries) as opened:
            yield opened


@asynccontextmanager
async def pinned_chat_source(base_client: GraphClient, *, principal_id: str):
    """Own a fresh credential/pool context, without changing the cached client."""
    client = _PinnedGraphClient(base_client.client_id, base_client.client_secret, base_client.tenant_id)
    source = StrictChatGraphSource(client, principal_id=principal_id)
    try:
        await source._context()
        yield source
    finally:
        source._closed = True
        source._resource_buckets.clear()
        await client.aclose()
        if getattr(source, "_sp_lookup", None) is not None:
            await source._sp_lookup.aclose()
