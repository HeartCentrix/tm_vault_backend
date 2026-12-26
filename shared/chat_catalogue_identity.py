"""Pure chat catalogue identities and validated capture records.

Fingerprints describe observations, not Graph visibility or persisted durability.
Publication must independently verify fenced, persisted evidence and object state.
"""
from __future__ import annotations

import base64
import binascii
from collections.abc import Iterable, Mapping
from dataclasses import InitVar, asdict, dataclass, field
from datetime import datetime, timedelta
import hashlib
import json
import re
from types import MappingProxyType
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from uuid import UUID

from shared.exclusion_side import UNCLASSIFIED, exclusion_side
from shared.graph_file_reference import loop_card_link


_CHILD_TYPES = {"CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"}
# Only worker-owned root fields; underscore-prefixed Graph extensions are data.
_WORKER_FIELDS = {"_chat_folder_path", "_full_folder_path", "_skip_content_fetch",
                  "_capture_attempt_id", "_capture_generation"}
_DOWNLOAD_FIELDS = {"@microsoft.graph.downloadUrl", "downloadUrl", "download_url"}
_URL_FIELDS = {"contentUrl", "content_url", "thumbnailUrl", "thumbnail_url"}
_AUTH_QUERY_MARKERS = {"sig", "signature", "access_token", "authkey", "tempauth",
                       "x-amz-signature", "x-goog-signature"}
_CAPTURE_QUERY_MARKERS = _AUTH_QUERY_MARKERS | {"token", "id_token", "refresh_token"}
_AUTH_QUERY_FIELDS = {"se", "st", "sp", "sv", "sr", "si", "sip", "spr", "expires",
                      "skoid", "sktid", "skt", "ske", "sks", "skv", "sdd"}


def _text(value: str, name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a nonempty string")


def _uuid(value: UUID, name: str) -> None:
    if not isinstance(value, UUID):
        raise TypeError(f"{name} must be a UUID")


def _count(value: int, name: str) -> None:
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer")


def _sha256(value: str, name: str) -> None:
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise ValueError(f"{name} must be a lowercase SHA-256 hex digest")


def _utc(value: datetime, name: str) -> None:
    if not isinstance(value, datetime) or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be timezone-aware UTC")


def _interval(started_at: datetime, finished_at: datetime) -> None:
    _utc(started_at, "started_at")
    _utc(finished_at, "finished_at")
    if finished_at < started_at:
        raise ValueError("finished_at precedes started_at")


def _without_signed_parameters(value: str, markers) -> str:
    if not value:
        return value
    query = parse_qsl(value, keep_blank_values=True)
    if not any(name.lower() in markers for name, _ in query):
        return value
    retained = [(name, val) for name, val in query if name.lower() not in markers
                and name.lower() not in _AUTH_QUERY_FIELDS and not name.lower().startswith(("x-amz-", "x-goog-"))]
    return urlencode(sorted(retained))


def _without_url_credentials(value: str, *, from_source: bool) -> str | None:
    # Stored versions must continue to hash exactly as written. Apply stronger
    # filtering only to new Graph metadata, never during restore or verification.
    if from_source and re.search(r"[\x00-\x1f\x7f\\]", value):
        return None
    try:
        parsed = urlsplit(value)
    except ValueError:
        if from_source:
            return None  # The original attachment still reaches the validator.
        raise
    netloc, fragment = parsed.netloc, parsed.fragment
    query = _without_signed_parameters(parsed.query, _CAPTURE_QUERY_MARKERS if from_source else _AUTH_QUERY_MARKERS)
    if from_source:
        netloc = netloc.rsplit("@", 1)[-1]
        route, sep, params = fragment.partition("?")
        fragment = _without_signed_parameters(route, _CAPTURE_QUERY_MARKERS)
        if sep and (params := _without_signed_parameters(params, _CAPTURE_QUERY_MARKERS)):
            fragment += "?" + params
    if (netloc, query, fragment) == (parsed.netloc, parsed.query, parsed.fragment):
        return value
    return urlunsplit(parsed._replace(netloc=netloc, query=query, fragment=fragment))


def _json_mapping(value: Mapping, *, root: bool, from_source: bool) -> dict[str, Any]:
    result = {}
    for key, child in value.items():
        if not isinstance(key, str):
            raise TypeError("JSON object keys must be strings")
        if key in _DOWNLOAD_FIELDS or (root and key in _WORKER_FIELDS):
            continue
        if key in _URL_FIELDS and isinstance(child, str):
            child = _without_url_credentials(child, from_source=from_source)
        result[key] = _json_value(child, from_source=from_source)
    return result


def _json_value(value: Any, *, from_source: bool = False) -> Any:
    if isinstance(value, Mapping):
        return _json_mapping(value, root=False, from_source=from_source)
    if isinstance(value, (list, tuple)):
        return [_json_value(child, from_source=from_source) for child in value]
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    raise TypeError("payload must contain JSON values")


def _payload(payload: Mapping[str, Any], *, from_source: bool = False) -> dict[str, Any]:
    if not isinstance(payload, Mapping):
        raise TypeError("payload must be a JSON object")
    value = _json_mapping(payload, root=True, from_source=from_source)
    # Reject NaN/Infinity as well as non-JSON objects before capturing them.
    json.dumps(value, allow_nan=False)
    return value



def validate_observation_hash_version(version: int) -> int:
    if type(version) is not int or version not in (1, 2):
        raise ValueError("unsupported chat observation hash version")
    return version


def observation_payload(payload: Mapping[str, Any], version: int) -> dict[str, Any]:
    """Normalize only observation sets; stored payload identities stay unchanged."""
    validate_observation_hash_version(version)
    value = _payload(payload)
    if version == 1:
        return value

    def ordered(children, fields):
        if not isinstance(children, list):
            raise ValueError("invalid observation child set")
        members = {}
        for child in children:
            if not isinstance(child, dict) or any(not isinstance(child.get(k), str) or not child[k] for k in fields):
                raise ValueError("invalid observation child identity")
            key = tuple(child[k] for k in fields)
            if key in members and members[key] != child:
                raise ValueError("conflicting observation child identity")
            members[key] = child
        return [members[key] for key in sorted(members)]

    if "hostedContents" in value:
        value["hostedContents"] = ordered(value["hostedContents"], ("id",))
    def strip_enrichment(identities):
        # Graph adds or drops identity enrichment (tenantId null/value/absent,
        # displayName) between reads; the identity is the id + identity type.
        if isinstance(identities, dict):
            for identity in identities.values():
                if isinstance(identity, dict):
                    identity.pop("tenantId", None)
                    identity.pop("displayName", None)

    reactions = value.get("reactions")
    if isinstance(reactions, list):
        # Reaction identity is type/time/user id; displayName is presentation.
        for reaction in reactions:
            if isinstance(reaction, dict):
                reaction.pop("displayName", None)
                strip_enrichment(reaction.get("user"))
    mentions = value.get("mentions")
    if isinstance(mentions, list):
        # Mention identity is id/mentionText/mentioned id; the body carries the text.
        for mention in mentions:
            if isinstance(mention, dict):
                strip_enrichment(mention.get("mentioned"))
    manifest = value.get("chat_catalogue_expected_children")
    if isinstance(manifest, dict) and "items" in manifest:
        manifest["items"] = ordered(manifest["items"], ("item_type", "graph_id"))
    return value


def observation_semantic(item, version: int) -> str:
    content = item.content
    source = ([content.source_drive_id, content.source_item_id, content.source_etag,
               content.source_ctag, content.sha256, content.size] if content else None)
    return _digest([observation_payload(item.payload, version), source])


def _freeze_json(value: Any) -> Any:
    if isinstance(value, dict):
        return MappingProxyType({key: _freeze_json(child) for key, child in value.items()})
    if isinstance(value, list):
        return tuple(_freeze_json(child) for child in value)
    return value


def _json(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf-8")


def _digest(value: Any) -> str:
    return hashlib.sha256(_json(value)).hexdigest()


class InventoryDigest:
    """``source_inventory_fingerprint`` and the representation hash of an inventory, fed one entry
    at a time in logical-key order, so validating a chat never holds the chat."""

    def __init__(self, authentication_context_sha256: str, observation_hash_version: int):
        self.count = 0
        self._source = hashlib.sha256(b"[" + _json(f"chat-source-inventory-v{observation_hash_version}") + b"," +
                                      _json(authentication_context_sha256) + b",[")
        self._representation = hashlib.sha256(b"[")

    def add(self, logical_key: str, semantic: str, version_sha256: str) -> None:
        separator = b"," if self.count else b""
        self._source.update(separator + _json([logical_key, semantic]))
        self._representation.update(separator + _json([logical_key, version_sha256]))
        self.count += 1

    def hexdigests(self) -> tuple[str, str]:
        source, representation = self._source.copy(), self._representation.copy()
        source.update(b"]]")
        representation.update(b"]")
        return source.hexdigest(), representation.hexdigest()


def qualified_chat_item_key(chat_id: str, item_type: str, graph_id: str,
                            parent_graph_id: str | None = None) -> str:
    """Hash raw chat/type/item/parent identity without delimiter ambiguity."""
    for name, value in (("chat_id", chat_id), ("item_type", item_type), ("graph_id", graph_id)):
        _text(value, name)
    if parent_graph_id is not None or item_type in _CHILD_TYPES:
        _text(parent_graph_id, "parent_graph_id")
    return _digest([chat_id, item_type, graph_id, parent_graph_id])


def canonical_payload_sha256(payload: Mapping[str, Any]) -> str:
    """Hash source JSON while retaining metadata and excluding known controls."""
    return _digest(_payload(payload))


@dataclass(frozen=True)
class ChatCaptureScope:
    snapshot_id: UUID
    resource_id: UUID
    tenant_id: UUID
    chat_id: str
    principal_id: str
    permission_scope_hash: str
    backend_id: UUID
    partition_id: UUID | None = None
    snapshot_lease_token: int | None = None
    job_lease_token: int | None = None
    partition_lease_token: int | None = None

    def __post_init__(self) -> None:
        for name in ("snapshot_id", "resource_id", "tenant_id", "backend_id"):
            _uuid(getattr(self, name), name)
        if self.partition_id is not None:
            _uuid(self.partition_id, "partition_id")
        for name in ("snapshot_lease_token", "job_lease_token", "partition_lease_token"):
            if getattr(self, name) is not None:
                _count(getattr(self, name), name)
        for name in ("chat_id", "principal_id", "permission_scope_hash"):
            _text(getattr(self, name), name)


@dataclass(frozen=True)
class CaptureLease:
    attempt_id: UUID
    generation: int
    expires_at: datetime
    staged_inventory_id: UUID
    observation_hash_version: int = 1

    def __post_init__(self) -> None:
        validate_observation_hash_version(self.observation_hash_version)
        _uuid(self.attempt_id, "attempt_id")
        _uuid(self.staged_inventory_id, "staged_inventory_id")
        _count(self.generation, "generation")
        _utc(self.expires_at, "expires_at")


@dataclass(frozen=True)
class ChatContentDescriptor:
    object_id: UUID | None
    backend_id: UUID | None
    container: str | None
    path: str | None
    sha256: str
    size: int
    encryption_key_id: str | None
    backup_version: int | None
    inline_b64: str | None
    source_drive_id: str | None
    source_item_id: str | None
    source_etag: str | None
    source_ctag: str | None

    def __post_init__(self) -> None:
        _sha256(self.sha256, "sha256")
        _count(self.size, "size")
        if (self.object_id is None) == (self.inline_b64 is None):
            raise ValueError("content requires exactly one object or inline representation")
        if self.backend_id is not None:
            _uuid(self.backend_id, "backend_id")
        if self.object_id is not None:
            _uuid(self.object_id, "object_id")
            _uuid(self.backend_id, "backend_id")
            _text(self.container, "container")
            _text(self.path, "path")
            if urlsplit(self.path).scheme or "?" in self.path or "?" in self.container:
                raise ValueError("content location must not be a download URL")
        else:
            if self.container is not None or self.path is not None:
                raise ValueError("inline content cannot have a container or path")
            try:
                raw = base64.b64decode(self.inline_b64, validate=True)
            except (binascii.Error, ValueError, TypeError) as exc:
                raise ValueError("inline content must be valid base64") from exc
            if len(raw) != self.size or hashlib.sha256(raw).hexdigest() != self.sha256:
                raise ValueError("inline content does not match its size and checksum")
        if (self.source_drive_id is None) != (self.source_item_id is None):
            raise ValueError("source file identity requires both drive and item IDs")
        for name in ("encryption_key_id", "source_drive_id", "source_item_id", "source_etag", "source_ctag"):
            if getattr(self, name) is not None:
                _text(getattr(self, name), name)
        if self.backup_version is not None:
            _count(self.backup_version, "backup_version")


@dataclass(frozen=True)
class CapturedChatItem:
    item_type: str
    graph_id: str
    parent_graph_id: str | None
    payload: Mapping[str, Any]
    content: ChatContentDescriptor | None
    from_source: InitVar[bool] = field(default=False)

    def __post_init__(self, from_source: bool) -> None:
        qualified_chat_item_key("validation", self.item_type, self.graph_id, self.parent_graph_id)
        object.__setattr__(self, "payload", _freeze_json(_payload(self.payload, from_source=from_source)))
        if self.content is not None and not isinstance(self.content, ChatContentDescriptor):
            raise TypeError("content must be a ChatContentDescriptor")
        requires_binary = self.item_type == "CHAT_HOSTED_CONTENT" or (
            self.item_type == "CHAT_ATTACHMENT" and not metadata_only_attachment(self.payload))
        if requires_binary and self.content is None and self.payload.get(SOURCE_UNAVAILABLE_FIELD) is not True:
            raise ValueError("required binary content has no content descriptor")


@dataclass(frozen=True)
class CaptureEvidence:
    enumeration_complete: bool
    reconciliation_complete: bool
    membership_sha256: str
    reconciliation_sha256: str
    conflicting_observations: int
    required_content_count: int
    durable_content_count: int
    unresolved_required_count: int
    started_at: datetime
    finished_at: datetime
    observation_hash_version: int = 1

    def __post_init__(self) -> None:
        validate_observation_hash_version(self.observation_hash_version)
        for name in ("enumeration_complete", "reconciliation_complete"):
            if type(getattr(self, name)) is not bool:
                raise TypeError(f"{name} must be a boolean")
        for name in ("membership_sha256", "reconciliation_sha256"):
            _sha256(getattr(self, name), name)
        for name in ("conflicting_observations", "required_content_count", "durable_content_count", "unresolved_required_count"):
            _count(getattr(self, name), name)
        _interval(self.started_at, self.finished_at)

    @property
    def satisfies_completeness_conditions(self) -> bool:
        """Necessary reported conditions; never substitutes for repository checks."""
        return (self.enumeration_complete and self.reconciliation_complete and
                self.membership_sha256 == self.reconciliation_sha256 and
                self.conflicting_observations == 0 and self.unresolved_required_count == 0 and
                self.required_content_count == self.durable_content_count)


@dataclass(frozen=True)
class CaptureResult:
    outcome: str
    inventory_id: UUID | None
    reused: bool
    item_count: int
    logical_bytes: int
    uploaded_bytes: int
    started_at: datetime
    finished_at: datetime
    failure_reason: str | None

    def __post_init__(self) -> None:
        if self.outcome not in {"complete", "partial", "failed"}:
            raise ValueError("unknown capture outcome")
        if type(self.reused) is not bool:
            raise TypeError("reused must be a boolean")
        for name in ("item_count", "logical_bytes", "uploaded_bytes"):
            _count(getattr(self, name), name)
        _interval(self.started_at, self.finished_at)
        if self.inventory_id is not None:
            _uuid(self.inventory_id, "inventory_id")
        if self.outcome == "complete":
            if self.inventory_id is None or self.failure_reason is not None:
                raise ValueError("complete capture requires an inventory and no failure reason")
        else:
            _text(self.failure_reason, "failure_reason")
            if self.reused:
                raise ValueError("only a complete capture can reuse an inventory")
            if self.outcome == "partial" and (self.inventory_id is None or self.item_count == 0):
                raise ValueError("partial capture requires an inventory with captured items")
            if self.outcome == "failed" and (self.inventory_id is not None or self.item_count != 0):
                raise ValueError("failed capture cannot claim a captured inventory")


@dataclass(frozen=True)
class StageResult:
    staged_items: int
    new_versions: int

    def __post_init__(self) -> None:
        _count(self.staged_items, "staged_items")
        _count(self.new_versions, "new_versions")
        if self.new_versions > self.staged_items:
            raise ValueError("new_versions exceeds successfully staged_items")


# Marks a byte-less child record whose bytes Microsoft itself could not serve (gone, or a
# persistent server error) although the listing named it. Coverage treats it as captured
# metadata, not a missing required binary: PARTIAL is reserved for our own failures.
SOURCE_UNAVAILABLE_FIELD = "chat_catalogue_source_unavailable"
SOURCE_EXCLUSION_FIELD = "chat_catalogue_source_exclusion"
# File names (and chats) shown per reason of an exclusion; the counts beside them are complete.
EXCLUSION_EXAMPLES = 5
# One text per kind of exclusion, "|" between the fields, in the per-chat counts (unavailable_reasons). A build before
# the page-link fix stored the first four only; a shorter key just lacks the others.
EXCLUSION_LABEL = ("reason", "http_status", "code", "host", "sub_reason", "inner_code", "site", "owner")

_CLOSED = ("so Microsoft serves no file from it to anyone. {} Every backup asks once whether it is open again and "
           "then saves the file by itself.")
_ASKED_AGAIN = "asked for again when its message is edited, at the chat's weekly check, and in a full backup you request."
_EXCLUSION_REASONS = {
    "external_reference": "Microsoft Graph could not resolve this web reference as a file.",
    "external_tenant": "The reference targets a site outside this app's accessible tenant.",
    "malware": "Microsoft reported malware and blocked the download.",
    "not_found": "Microsoft 365 returned no file at the requested location.",
    "app_content_denied": "The app read the file metadata. Graph denied both the drive and share downloads for this app.",
    "not_listed": "Graph refused the share and path. The app could read the folder but the file was not listed.",
    "picture_gone": "The message still names this picture or recording, but Microsoft no longer has it.",
    "no_reference_url": "Microsoft listed this file reference without a link to the file.",
    "sharepoint_page": "The link opens a SharePoint page, not a file. The link is kept; pages belong to the backup of their site.",
    "sharepoint_list": "The link opens a SharePoint list, not a file. The link is kept; lists belong to the backup of their site.",
    "sharepoint_site": "The link opens a SharePoint site, not a file. The link is kept.",
    "loop_component": "This Loop component is not backed up. It is stored in a Loop workspace container, and Microsoft requires a "
                      "tenant administrator to grant the backup app guest access to Loop containers before any app can read it.",
    "loop_kept": "The saved version of this Loop component is kept. Its Loop workspace container refuses the backup app now, so a newer "
                 "version, if there is one, is not backed up. It is " + _ASKED_AGAIN,
    "loop_unanswered": "The message keeps the link to this Loop component. Its file was asked for and Microsoft has not given it yet. It is "
                       + _ASKED_AGAIN,
    "onedrive_owner_left": "The OneDrive that holds this file is locked and its owner {}, " + _CLOSED.format(
        "An administrator can restore or license the account, or reactivate the OneDrive."),
    "onedrive_locked": "The OneDrive that holds this file is locked or archived, " + _CLOSED.format(
        "An administrator can unlock or reactivate it."),
    "site_locked": "The SharePoint site that holds this file is locked or archived, " + _CLOSED.format(
        "An administrator can unlock or reactivate it."),
    "stored_copy_lost": "The saved copy of this file is missing or damaged in the backup storage, and Microsoft 365 does not give "
                        "the file out again. It is " + _ASKED_AGAIN,
    "repeated_refusal": "Microsoft refused this file the same way on every backup for at least two days. It is " + _ASKED_AGAIN,
}


_OWNER_LEFT = {"deleted": "was deleted from the directory", "no_account": "has no account in the directory any more",
               "disabled": "has a disabled account", "unlicensed": "has no licence with OneDrive"}


def exclusion_text(info) -> str:
    """The sentence a customer reads for a recorded exclusion, "" for an unknown one."""
    reason = info.get("reason")
    if not isinstance(reason, str) or reason not in _EXCLUSION_REASONS:
        return ""
    if reason == "not_found" and info.get("link_readings"):   # asked for by its own id too, in every library of the site
        return "The file is not at the linked location (deleted, or moved to another site)."
    status = str(info.get("http_status") or "")
    if reason == "repeated_refusal" and exclusion_side(reason, int(status) if status.isdigit() else None) == UNCLASSIFIED:
        return ("Microsoft gave the same answer on every backup for at least two days; the cause is not proven. "
                "The file is " + _ASKED_AGAIN)
    text = _EXCLUSION_REASONS[reason]
    return text.format(_OWNER_LEFT.get(info.get("sub_reason"), "has left")) if reason == "onedrive_owner_left" else text


def source_reference_url(payload):
    """Text for an authorized export, never a download target. Also sanitize older stored metadata."""
    raw = payload.get("contentUrl") or payload.get("content_url") or loop_card_link(payload)
    if not isinstance(raw, str):
        return None
    cleaned = _without_url_credentials(raw, from_source=True)
    if not cleaned or not cleaned.isprintable():
        return None
    parsed = urlsplit(cleaned)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.netloc.endswith(":")
            or not re.fullmatch(r"[a-z0-9.-]{1,253}", parsed.hostname)):
        return None
    try:
        if parsed.port not in (None, 443):
            return None
    except ValueError:
        return None
    # Keep document selectors, never grants, redirects or fragments from untrusted links.
    allowed = {"web", "view", "id", "sourcedoc", "rootfolder", "d", "file", "resid"}
    fields = [(k, v) for k, v in parse_qsl(parsed.query) if k.lower() in allowed]
    return urlunsplit(parsed._replace(query=urlencode(fields), fragment=""))


def _exclusion_note(payload):
    info = payload.get(SOURCE_EXCLUSION_FIELD)
    if not isinstance(info, Mapping):
        return ""
    text = exclusion_text(info)
    if not text:
        return ""
    status, code = info.get("http_status"), info.get("code")
    detail = f" HTTP {status}" if type(status) is int and 400 <= status <= 599 else ""
    if isinstance(code, str) and re.fullmatch(r"[A-Za-z0-9._-]{1,64}", code):
        detail += f" {code}"
    return f"{text}{detail}\n"


def source_unavailable_note(payload):
    """Placeholder text for a child the capture recorded as never captured (SOURCE_UNAVAILABLE_FIELD),
    else None. Captured bytes later missing or corrupt in storage never qualify: they must fail loudly."""
    if not isinstance(payload, Mapping) or payload.get(SOURCE_UNAVAILABLE_FIELD) is not True or payload.get("resolved"):
        return None
    size = payload.get("size")
    link = source_reference_url(payload)
    reference = f"Source link (requires access and may have expired): {link}\n" if link else ""
    return ("Attachment unavailable: not captured at backup time (metadata only, no file bytes)\n"
            f"{_exclusion_note(payload)}"
            f"name: {payload.get('name') or 'unknown'}\n"
            f"size: {f'{size} bytes' if isinstance(size, int) and size > 0 else 'unknown'}\n"
            f"{reference}")


# Reply/forward/meeting pointers and Teams tabs (Planner, OneNote, ...) carry no file bytes.
POINTER_ATTACHMENT_TYPES = frozenset({"messageReference", "forwardedMessageReference", "meetingReference", "tabReference"})


def metadata_only_attachment(payload) -> bool:
    """No file bytes to fetch: a card or pointer, or (Graph: content and contentUrl are mutually exclusive)
    any attachment that is not a file reference and names no URL. Its data is inline in the payload."""
    content_type = payload.get("contentType", payload.get("content_type", ""))
    if isinstance(content_type, str) and (
            content_type.startswith("application/vnd.microsoft.card") or content_type in POINTER_ATTACHMENT_TYPES):
        return True
    url = payload.get("contentUrl", payload.get("content_url"))
    return content_type not in ("reference", "fileAttachment") and not (isinstance(url, str) and url.strip())



def authentication_context_fingerprint(scope: ChatCaptureScope) -> str:
    """Identify recorded credentials/target context; this proves no visibility."""
    return _digest(["chat-auth-context-v1", str(scope.tenant_id), scope.chat_id,
                    scope.principal_id, scope.permission_scope_hash])


def canonical_version_fingerprint(*, tenant_id: UUID, chat_id: str,
                                  item: CapturedChatItem) -> str:
    """Identify an exact captured version, including its immutable representation."""
    _uuid(tenant_id, "tenant_id")
    descriptor = asdict(item.content) if item.content else None
    if descriptor is not None:
        for name in ("object_id", "backend_id"):
            if descriptor[name] is not None:
                descriptor[name] = str(descriptor[name])
    return _digest(["chat-item-version-v1", str(tenant_id),
                    qualified_chat_item_key(chat_id, item.item_type, item.graph_id, item.parent_graph_id),
                    _payload(item.payload), descriptor])


def source_inventory_fingerprint(*, scope: ChatCaptureScope,
                                 items: Iterable[CapturedChatItem], observation_hash_version: int = 1) -> str:
    """Hash observed source membership and versions, independently of storage.

    Identical observations deduplicate. Conflicts require reconciliation instead
    of selecting an arbitrary observation. A hash alone certifies no completeness.
    """
    validate_observation_hash_version(observation_hash_version)
    observations = {}
    for item in items:
        key = qualified_chat_item_key(scope.chat_id, item.item_type, item.graph_id, item.parent_graph_id)
        semantic = observation_semantic(item, observation_hash_version)
        if key in observations and observations[key] != semantic:
            raise ValueError("conflicting observations for one logical chat item")
        observations[key] = semantic
    return inventory_fingerprint(scope=scope, observations=observations, observation_hash_version=observation_hash_version)


def inventory_fingerprint(*, scope: ChatCaptureScope, observations: dict, observation_hash_version: int = 1) -> str:
    """source_inventory_fingerprint of {logical key: observation_semantic}, for callers that stream items."""
    validate_observation_hash_version(observation_hash_version)
    return _digest([f"chat-source-inventory-v{observation_hash_version}", authentication_context_fingerprint(scope),
                    sorted(observations.items())])
