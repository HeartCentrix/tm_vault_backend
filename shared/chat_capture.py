"""Bounded full chat reconciliation into immutable, fenced catalogue captures."""
from __future__ import annotations

import asyncio
import copy
import functools
from collections import Counter, OrderedDict
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import os
import traceback
import re
import sqlite3
import tempfile
import time
from types import SimpleNamespace
from typing import NamedTuple
from uuid import UUID
from weakref import WeakKeyDictionary

from sqlalchemy import Text, and_, any_, bindparam, delete, exists, func, or_, select, text
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.exc import SQLAlchemyError

from shared import chat_catalogue as catalogue, chat_trace, provider_error, resource_progress
from shared.chat_catalogue_identity import (
    SOURCE_EXCLUSION_FIELD, SOURCE_UNAVAILABLE_FIELD, source_reference_url,
    CaptureEvidence, CaptureResult, CapturedChatItem, ChatContentDescriptor,
    _digest, _payload, authentication_context_fingerprint, canonical_version_fingerprint, metadata_only_attachment,
    qualified_chat_item_key, observation_semantic, validate_observation_hash_version,
)
from shared.chat_capture_graph import (
    EXTERNAL_LINK, EXTERNAL_TENANT_FILE, UNTRUSTED_TARGET, source_unavailable, ChatContentInterrupted, ChatContentLengthChanged,
    ChatFileLookupIncomplete, ChatGraphError, GraphContentDenied, GraphFileNotListed, GraphSourceRefused, MALWARE_DETECTED,
    StrictChatGraphSource, _hosted_view,
    effective_capture_scope_hash, pinned_chat_source,
)
from shared.graph_file_reference import hash_readings, loop_app_target, loop_card_link
from shared.chat_capture_storage import (ChatStorageCaptureError, backed_up_onedrive_version, content_lost, link_onedrive_content,
    prove_content_lost, require_catalogue_write_encryption, restore_lost_content, same_content_object, shared_content_descriptor,
    upload_capture_content, verify_catalogue_content)
from shared.chat_content_stream import spool_chat_content
from shared.db_retry import run_catalogue_transaction
from shared.lease import run_bounded
from shared.provider_read import _identifier
from shared.models import ChatBlobObject, ChatCaptureAttempt, ChatInventory, ChatInventoryItem, ChatItemVersion, SnapshotChatInventory, SnapshotItem

logger = logging.getLogger(__name__)


class ChatSourceMovement(RuntimeError):
    """The same source membership/version could not be reconciled."""


_HOSTED_CONTENT_REFERENCE = re.compile(r"/messages/[^/\"'<>\s]+/hostedContents/[^/\"'<>\s]+/\$value")


def message_references_hosted_content(message) -> bool:
    """Graph addresses hosted content only by its ``$value`` URL (inline image
    ``src``, card/code-snippet ``contentUrl``); a message without that URL has
    nothing to list, so the per-message ``/hostedContents`` request is skipped."""
    return bool(_HOSTED_CONTENT_REFERENCE.search(json.dumps(message, default=str)))


def _file_exclusion(error, url=None):
    """Stable evidence for a saved reference. Never persist a response body or signed URL. ``link_readings``
    (how many ways the link was read) marks a missing file asked for under its link and under its own id; without
    it, it is asked for again (hash_link_debt)."""
    code = getattr(error, "code", None)
    reason = {EXTERNAL_LINK: "external_reference", EXTERNAL_TENANT_FILE: "external_tenant",
              MALWARE_DETECTED: "malware"}.get(code, "not_found")
    if code in (EXTERNAL_LINK, EXTERNAL_TENANT_FILE):
        return {"reason": reason}   # never asked of Graph / another tenant's: no answer of ours to record
    evidence = {"reason": reason, "http_status": error.status_code, "code": _identifier(code)}
    if isinstance(error, GraphSourceRefused):
        return {**evidence, "reason": error.reason, **{field: value for field, value in (
            ("inner_code", _identifier(error.inner_code)), ("sub_reason", error.sub_reason), ("site", error.site),
            ("owner", error.owner)) if value}}
    if isinstance(error, GraphContentDenied):
        evidence.update(reason="app_content_denied", routes=["drive_item_content", "share_content"])
    if isinstance(error, GraphFileNotListed):
        evidence.update(reason="not_listed", share_status=error.share_status, share_code=error.share_code)
    if evidence["reason"] in ("not_found", "not_listed"):
        evidence["link_readings"] = len(hash_readings(url))
    return evidence


def _attachment_link(payload):
    """Where Microsoft says the attachment's file is: its link, or the one inside a Loop card."""
    return payload.get("contentUrl") or loop_card_link(payload)


def _inline_card(payload):
    """A card or pointer that is all there is. A Loop card stays a card, for builds that kept it alone too, but it has a file."""
    return metadata_only_attachment(payload) and loop_card_link(payload) is None


def _content_type_label(value):
    """A Graph contentType as a bounded log label; anything else is 'other' (content is never logged)."""
    if value is None:
        return None
    return value if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9.+/_-]{1,100}", value) else "other"


class ChatObservationLedger:
    """Disk-backed hash ordering; retain no whole-chat payload list in memory."""

    def __init__(self, scope, observation_hash_version=1):
        self.observation_hash_version = validate_observation_hash_version(observation_hash_version)
        self.scope = scope
        self.external_references = 0
        self.exclusions = Counter()
        self._has_file_locks = False
        handle = tempfile.NamedTemporaryFile(prefix="chat-observation-", suffix=".sqlite", delete=False)
        self.path = handle.name
        handle.close()
        self.db = sqlite3.connect(self.path)
        self.db.execute("CREATE TABLE observed (pass INTEGER, key TEXT, semantic TEXT, binary INTEGER, item_type TEXT, "
                        "graph_id TEXT, parent_graph_id TEXT, file_payload TEXT, PRIMARY KEY(pass,key))")
        self.db.execute("CREATE TABLE expected (pass INTEGER, key TEXT, required INTEGER, evidence TEXT, PRIMARY KEY(pass,key))")
        self.db.execute("CREATE TABLE failures (pass INTEGER, phase TEXT, error_type TEXT, status INTEGER, graph_id TEXT, parent_graph_id TEXT, provider_code TEXT, provider_inner_code TEXT, provider_request_id TEXT, target_diagnostics TEXT, "
                        "content_type TEXT, link TEXT, settled_as TEXT, rule TEXT, provider_error TEXT)")
        self.shapes = Counter()   # attachment class x outcome of the first pass (attachment_shapes)
        self.db.execute("CREATE TABLE source_messages (pass INTEGER, message_id TEXT, source_sha256 TEXT NOT NULL, created TEXT, "
                        "PRIMARY KEY(pass,message_id))")
        # Pass-2 resume counts (count_from) walk one cursor step of messages, then their items.
        self.db.execute("CREATE INDEX source_messages_created ON source_messages (pass, created)")
        self.db.execute("CREATE INDEX observed_message ON observed (pass, parent_graph_id, graph_id)")

    def __enter__(self):
        return self

    def _label(self):
        snapshot_id = getattr(self.scope, "snapshot_id", None)
        if snapshot_id is None:
            return resource_progress.label()
        return f"{resource_progress.label(snapshot=False)} snapshot={snapshot_id}"

    def __exit__(self, *exc):
        self.db.close()
        os.unlink(self.path)
        if self.external_references:
            logger.info("chat_external_references count=%d %s", self.external_references, resource_progress.label())

        for (reason, status, code), count in self.exclusions.items():
            logger.info("chat_source_exclusion source=microsoft_365 reason=%s http_status=%s code=%s observations=%d bytes_saved=false %s",
                        reason, status, code, count, self._label())

    def expect(self, observation, item_type, graph_id, parent_graph_id, *, required):
        key = qualified_chat_item_key(self.scope.chat_id, item_type, graph_id, parent_graph_id)
        self.db.execute("INSERT INTO expected VALUES (?,?,?,NULL) ON CONFLICT(pass,key) DO UPDATE SET required=MAX(required,excluded.required)",
                        (observation, key, int(required)))

    def observe_message(self, observation, message, created=None):
        # Overlapping pages need one observation per message, independently in each pass.
        identifier = message.get("id")
        if not isinstance(identifier, str) or not identifier:
            raise ValueError("source message identity is missing")
        source = hashlib.sha256(json.dumps(message, sort_keys=True, separators=(",", ":"),
            ensure_ascii=False, allow_nan=False).encode()).hexdigest()
        previous = self.db.execute("SELECT source_sha256 FROM source_messages WHERE pass=? AND message_id=?",
            (observation, identifier)).fetchone()
        if previous is not None and previous[0] == source:
            return False
        # A refreshed signed URL needs normal verification, not a forced reconciliation.
        self.db.execute("INSERT OR REPLACE INTO source_messages VALUES (?,?,?,?)", (observation, identifier, source,
                        _instant(created) if created is not None else None))
        return True

    def record(self, observation, item):
        key = qualified_chat_item_key(self.scope.chat_id, item.item_type, item.graph_id, item.parent_graph_id)
        content = item.content
        semantic = observation_semantic(item, self.observation_hash_version)
        old = self.db.execute("SELECT semantic FROM observed WHERE pass=? AND key=?", (observation, key)).fetchone()
        if old:
            if old[0] != semantic:
                raise ChatSourceMovement("conflicting source versions during enumeration")
            return False
        payload = (json.dumps(_payload(item.payload), sort_keys=True, separators=(",", ":"))
                   if item.item_type == "CHAT_ATTACHMENT" else None)
        self.db.execute("INSERT INTO observed VALUES (?,?,?,?,?,?,?,?)", (observation, key, semantic, int(content is not None),
                        item.item_type, item.graph_id, item.parent_graph_id, payload))
        return True

    def fingerprint(self, observation):
        digest = hashlib.sha256()
        prefix = json.dumps([f"chat-source-inventory-v{self.observation_hash_version}", authentication_context_fingerprint(self.scope)], separators=(",", ":"))
        digest.update((prefix[:-1] + ",[").encode())
        separator = b""
        for key, semantic in self.db.execute("SELECT key,semantic FROM observed WHERE pass=? ORDER BY key", (observation,)):
            digest.update(separator)
            digest.update(json.dumps([key, semantic], separators=(",", ":")).encode())
            separator = b","
        digest.update(b"]]")
        return digest.hexdigest()

    def mirror(self, source, target):
        """Copy one pass's observations to another (single-pass reuse of a verified state)."""
        for table in ("observed", "expected"):
            self.db.execute(f"DELETE FROM {table} WHERE pass=?", (target,))
        self.db.execute("INSERT INTO observed SELECT ?, key, semantic, binary, item_type, graph_id, parent_graph_id, file_payload "
                        "FROM observed WHERE pass=?", (target, source))
        self.db.execute("INSERT INTO expected SELECT ?, key, required, evidence FROM expected WHERE pass=?", (target, source))

    def reset(self, observation):
        for table in ("observed", "expected"):
            self.db.execute(f"DELETE FROM {table} WHERE pass=?", (observation,))

    def unchecked(self, observation, after):
        """[(rowid, key, semantic)] recorded after ``after`` (a rowid), in recording order."""
        return self.db.execute("SELECT rowid, key, semantic FROM observed WHERE pass=? AND rowid>? ORDER BY rowid",
                               (observation, after)).fetchall()

    def count_from(self, observation, boundary, upper=None):
        """Items (messages and their children) of messages created at or after ``boundary`` (and
        before ``upper``): one cursor step, through the indexes, not the whole pass."""
        # The message rows and the child rows separately: SQLite uses no index for COALESCE(parent, id)=id.
        step = "FROM source_messages m JOIN observed o ON o.pass=m.pass AND {} WHERE m.pass=:p AND m.created>=:b AND m.created<:u"
        return self.db.execute(f"SELECT (SELECT COUNT(*) {step.format('o.parent_graph_id=m.message_id')}) + "
            f"(SELECT COUNT(*) {step.format('o.parent_graph_id IS NULL AND o.graph_id=m.message_id')})",
            {"p": observation, "b": _instant(boundary), "u": _instant(upper) if upper is not None else "9999"}).fetchone()[0]

    def changed_files(self, limit=20):
        """The two passes saw the same items and differ only in file attachments (a file edited while
        the chat was read): [(key, graph_id, parent_graph_id, payload, second-pass semantic)], else None."""
        differs = self.db.execute("""SELECT a.key, b.item_type, b.graph_id, b.parent_graph_id, b.file_payload, b.semantic
            FROM observed a JOIN observed b ON b.pass=1 AND b.key=a.key WHERE a.pass=0 AND a.semantic<>b.semantic""").fetchall()
        missing = sum(self.db.execute(query).fetchone()[0] for query in (
            "SELECT COUNT(*) FROM observed a LEFT JOIN observed b ON b.pass=1 AND b.key=a.key WHERE a.pass=0 AND b.key IS NULL",
            "SELECT COUNT(*) FROM observed b LEFT JOIN observed a ON a.pass=0 AND a.key=b.key WHERE b.pass=1 AND a.key IS NULL"))
        if (missing or not differs or len(differs) > limit
                or any(row[1] != "CHAT_ATTACHMENT" or not row[4] for row in differs)):
            return None
        return [(key, graph_id, parent, json.loads(payload), semantic) for key, _, graph_id, parent, payload, semantic in differs]

    def adopt(self, key, semantic):
        """Pass 1's entry takes the version both pass 2 and a fresh re-fetch observed."""
        self.db.execute("UPDATE observed SET semantic=? WHERE pass=0 AND key=?", (semantic, key))

    def item_count(self, observation):
        return self.db.execute("SELECT COUNT(*) FROM observed WHERE pass=?", (observation,)).fetchone()[0]

    def required_count(self, observation):
        return self.db.execute("SELECT COUNT(*) FROM expected WHERE pass=? AND required=1", (observation,)).fetchone()[0]

    def durable_count(self, observation):
        return self.db.execute("SELECT COUNT(*) FROM observed WHERE pass=? AND binary=1", (observation,)).fetchone()[0]

    def _retain_lock(self, error, graph_id, parent_id):
        wait = getattr(error, "retry_after", None)
        if not wait or wait <= 0:
            return
        if not self._has_file_locks:
            self.db.execute("CREATE TABLE locks (parent TEXT, child TEXT, until REAL, PRIMARY KEY(parent, child))")
            self._has_file_locks = True
        self.db.execute("INSERT OR REPLACE INTO locks VALUES (?,?,?)", (parent_id, graph_id, time.monotonic() + wait))

    def lock_active(self, graph_id, parent_id):
        """Do not repeat the first pass's locked request while Retry-After is active."""
        return self._has_file_locks and self.db.execute(
            "SELECT 1 FROM locks WHERE parent=? AND child=? AND until>?",
            (parent_id, graph_id, time.monotonic())).fetchone() is not None

    def failure(self, observation, phase, error, graph_id=None, parent_id=None, content_type=None, url=None, name=None,
                settled_as=None):
        # Exception text can contain signed URLs. Retain only typed diagnostics.
        status = getattr(error, "status_code", None)
        if type(status) is not int:
            status = None
        if phase == "CHAT_ATTACHMENT" and status == 423 and settled_as is None:
            self._retain_lock(error, graph_id, parent_id)
        target = getattr(error, "target_diagnostics", None) if isinstance(error, ChatGraphError) else None
        # The attachment's contentType label (never its content) says which shape was rejected.
        details = (f" content_type={_content_type_label(content_type)} url_shape={chat_trace.url_shape(url)}"
                   if phase == "CHAT_ATTACHMENT" else "")
        if target:
            details += "".join(f" {field}={value}" for field, value in target.items())
            if phase == "CHAT_ATTACHMENT" and graph_id:
                # A source ID can itself be a URL. Never inject it into a log line.
                graph_id = _identifier(graph_id) or "sha256:" + hashlib.sha256(graph_id.encode()).hexdigest()
                details += f" attachment_id={graph_id}"
        attachment = phase == "CHAT_ATTACHMENT"
        # "repeated_refusal" settles without a proven cause: its full answer is kept like an open file's.
        noted = None if settled_as not in (None, "repeated_refusal") else provider_error.note(
            error, phase.lower(), snapshot=getattr(self.scope, "snapshot_id", None), chat=getattr(self.scope, "chat_id", None),
            item=graph_id, parent=parent_id)
        self.db.execute("INSERT INTO failures VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (observation, phase, type(error).__name__, status, graph_id, parent_id,
             _identifier(getattr(error, "code", None)), _identifier(getattr(error, "inner_code", None)),
             _identifier(getattr(error, "request_id", None)), json.dumps(target) if target else None,
             _content_type_label(content_type) if attachment else None,
             chat_trace.link_key(url, name) if attachment else None, settled_as,
             chat_trace.label((target or {}).get("rejection_rule")), noted))
        # ChatGraphError messages are fixed adapter strings (no URLs); other exception text is not logged.
        reason = str(error)[:80] if isinstance(error, ChatGraphError) and status is None else None
        # An unexpected error's frames (file:line:function only, never its text) locate the bug.
        frames = None if isinstance(error, ChatGraphError) else " < ".join(
            f"{os.path.basename(f.filename)}:{f.lineno}:{f.name}" for f in reversed(traceback.extract_tb(getattr(error, "__traceback__", None))[-8:]))
        resource_progress.error(f"chat {phase}: {type(error).__name__} status={status}")
        logger.warning("chat_capture_failure observation=%s phase=%s error=%s status=%s code=%s inner_code=%s request_id=%s reason=%s frames=%s%s %s",
                       observation, phase, type(error).__name__, status,
                       _identifier(getattr(error, "code", None)), _identifier(getattr(error, "inner_code", None)),
                       _identifier(getattr(error, "request_id", None)), reason,
                       frames, details, self._label())

    def record_binary_failure(self, observation, kind, child, parent_id, error, stats, pending, repeated=None):
        """Only a settled source absence may replace a required binary with metadata. ``repeated``: evidence that
        Microsoft answered the same way on earlier runs (``_repeated_refusal``), or the record that stands (``_kept_record``)."""
        graph_id = child["id"]
        settled = _settles_now(error, kind, child)
        # Microsoft listed a file reference with no link (and no earlier capture knows its file): nothing to fetch.
        no_url = (kind == "CHAT_ATTACHMENT" and getattr(error, "code", None) == UNTRUSTED_TARGET
                  and (getattr(error, "target_diagnostics", None) or {}).get("rejection_rule") == "missing_url")
        evidence = None
        if no_url:
            settled, evidence = True, {"reason": "no_reference_url"}
            self.exclusions["no_reference_url", None, None] += 1
        elif repeated is not None:
            settled, evidence = True, repeated
            self.exclusions[evidence.get("reason"), evidence.get("http_status"), evidence.get("code")] += 1
            # Still recorded as this run's failure: the next run counts it, a success ends the streak.
            self.failure(observation, kind, error, graph_id, parent_id, content_type=child.get("contentType"),
                         url=child.get("contentUrl"), name=child.get("name"), settled_as=evidence.get("reason") or "kept")
        elif settled and kind == "CHAT_ATTACHMENT":
            evidence = _file_exclusion(error, child.get("contentUrl"))
            code = evidence.get("code")
            if code not in ("accessDenied", "invalidRequest", "notAllowed", MALWARE_DETECTED, "itemNotFound", "notFound", None):
                code = "other"
            self.exclusions[evidence["reason"], evidence.get("http_status"), code] += 1
            if evidence["reason"] == "external_reference":
                self.external_references += 1
        else:
            self.failure(observation, kind, error, graph_id, parent_id, content_type=child.get("contentType"),
                         url=child.get("contentUrl"), name=child.get("name"))
        if not settled:
            stats.unresolved += 1
            return False
        self.unavailable(observation, kind, graph_id, parent_id, evidence)
        captured = _unavailable_child(kind, child, parent_id, evidence)
        if self.record(observation, captured) and observation == 0:
            pending.append(captured)
        return True

    def unavailable(self, observation, item_type, graph_id, parent_graph_id, evidence=None):
        """Microsoft could not serve this listed child's bytes: not a required binary."""
        key = qualified_chat_item_key(self.scope.chat_id, item_type, graph_id, parent_graph_id)
        data = json.dumps(dict(evidence)) if evidence else None
        self.db.execute("UPDATE expected SET required=0,evidence=? WHERE pass=? AND key=?", (data, observation, key))

    def first_pass_evidence(self, kind, graph_id, parent_id):
        key = qualified_chat_item_key(self.scope.chat_id, kind, graph_id, parent_id)
        row = self.db.execute("SELECT evidence FROM expected WHERE pass=0 AND key=?", (key,)).fetchone()
        return json.loads(row[0]) if row and row[0] else None

    def unavailable_in_first_pass(self, item_type, graph_id, parent_graph_id):
        key = qualified_chat_item_key(self.scope.chat_id, item_type, graph_id, parent_graph_id)
        return self.db.execute("SELECT 1 FROM expected WHERE pass=0 AND key=? AND required=0", (key,)).fetchone() is not None

    def failure_details(self, limit=50):
        """The first ``limit`` failures, files still open and answered by Microsoft first: the next run's refusal
        streak and the diagnostics need them, and settled files and local rejections can number thousands."""
        names = ("observation", "phase", "error_type", "status_code", "graph_id", "parent_graph_id",
                 "provider_code", "provider_inner_code", "provider_request_id")
        extra = ("content_type", "link", "settled_as")
        return [dict(zip(names, row)) | {k: v for k, v in zip(extra, row[10:13]) if v is not None}
                | (json.loads(row[9]) if row[9] else {}) | provider_error.ref(row[14])
                for row in self.db.execute("SELECT * FROM failures ORDER BY settled_as IS NOT NULL, "
                    "status IS NULL AND COALESCE(target_diagnostics, '') NOT LIKE '%\"lookup_status\": 4%', rowid LIMIT ?", (limit,))]

    def failure_summary(self, kept=50, groups=30):
        """Every failure of the attempt, grouped (failure_details keeps only ``kept`` rows): {total, kept,
        groups: the ``groups`` largest [{phase, status_code, provider_code, provider_inner_code, error_type,
        rejection_rule, content_type, link, count}], groups_folded: how many smaller groups are not listed}."""
        names = ("phase", "status_code", "provider_code", "provider_inner_code", "error_type", "rejection_rule",
                 "content_type", "link", "count")
        rows = self.db.execute("SELECT phase, status, provider_code, provider_inner_code, error_type, rule, content_type, link, "
                               "count(*) FROM failures GROUP BY 1,2,3,4,5,6,7,8 ORDER BY 9 DESC, 2, 3").fetchall()
        total = sum(row[-1] for row in rows)
        return {"total": total, "kept": min(total, kept), "groups": [dict(zip(names, row)) for row in rows[:groups]],
                "groups_folded": max(len(rows) - groups, 0)}

    def shape(self, child, outcome):
        """Count one first-pass attachment by contentType, link presence, outcome and link class."""
        url = child.get("contentUrl")
        key = (f"{_content_type_label(child.get('contentType'))}|url={int(bool(url))}|content={int(child.get('content') not in (None, ''))}"
               f"|{outcome}|{chat_trace.link_key(url, child.get('name')) or '' if url else ''}")
        self.shapes[key] += 1

    def attachment_shapes(self, limit=40):
        """attachment_shapes of the attempt: the ``limit`` largest classes, ``folded`` counts the rest."""
        top = self.shapes.most_common()
        shapes = dict(top[:limit])
        if len(top) > limit:
            shapes["folded"] = sum(count for _, count in top[limit:])
        return shapes

    def difference_details(self):
        queries = {
            "only_first": "SELECT a.key FROM observed a LEFT JOIN observed b ON b.pass=1 AND b.key=a.key WHERE a.pass=0 AND b.key IS NULL",
            "only_second": "SELECT b.key FROM observed b LEFT JOIN observed a ON a.pass=0 AND a.key=b.key WHERE b.pass=1 AND a.key IS NULL",
            "changed": "SELECT a.key FROM observed a JOIN observed b ON b.pass=1 AND b.key=a.key WHERE a.pass=0 AND a.semantic<>b.semantic",
        }
        result = {"observation_hash_version": self.observation_hash_version, "sample_keys": []}
        for kind, query in queries.items():
            result[kind] = self.db.execute("SELECT COUNT(*) FROM (" + query + ")").fetchone()[0]
            remaining = 20 - len(result["sample_keys"])
            result["sample_keys"].extend({"kind": kind, "logical_key": row[0]} for row in
                self.db.execute(query + " LIMIT ?", (remaining,)))
        return result


@dataclass
class _Pass:
    complete: bool = False
    unresolved: int = 0
    conflicts: int = 0
    pages: int = 0
    messages: int = 0
    hosted_lists: int = 0
    duplicate_messages: int = 0
    verified_binary: int = 0
    stage_s: float = 0.0
    hosted_reused: int = 0


class _CaptureLeaseKeeper:
    interval = 30   # seconds between capture lease renewals

    def __init__(self, factory, lease):
        self.factory, self.lease, self.failure = factory, lease, None

    def check(self):
        if self.failure is not None:
            if isinstance(self.failure, catalogue.ChatCatalogueWorkLeaseMoved):
                raise self.failure
            raise catalogue.ChatCatalogueConflict("capture lease renewal failed") from self.failure

    async def run(self):
        try:
            while True:
                await asyncio.sleep(self.interval)
                async with self.factory.begin() as session:
                    self.lease = await catalogue.renew_capture(session, lease=self.lease)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.failure = exc

    async def guard(self, chunks):
        try:
            self.check()
            async for chunk in chunks:
                self.check()
                yield chunk
            self.check()
        finally:
            close = getattr(chunks, "aclose", None)
            if close:
                await close()


def stable_attachment_identity(attachment):
    """Graph mints a new ``id`` for card/reference attachments on every read, which
    made two identical observations look like source movement. Their identity is
    their content; file attachments keep the Graph id their download needs."""
    if not metadata_only_attachment(attachment):
        return attachment["id"]
    body = {k: v for k, v in attachment.items() if k != "id"}
    return "card:" + hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()[:40]


_ATTACHMENT_REFERENCE = re.compile(r"""(<attachment\s+id\s*=\s*["'])([^"']+)(["'])""", re.IGNORECASE)


def stable_attachment_references(message):
    """Give attachments their content-derived identity and follow it in the body.

    Identities are computed per attachment: Graph can hand two references
    (messageReference + forwardedMessageReference) the same rotating id with
    different content. The body token cannot tell those apart, so it maps to the
    smallest canonical id deterministically, independent of attachment order."""
    native = message.get("attachments")
    if not isinstance(native, list) or not native:
        return message
    if any(not isinstance(a, dict) or not isinstance(a.get("id"), str) or not a["id"] for a in native):
        return message
    stable = [stable_attachment_identity(a) for a in native]
    candidates = {}
    for attachment, new in zip(native, stable):
        if new != attachment["id"]:
            candidates.setdefault(attachment["id"], []).append(new)
    if not candidates:
        return message
    out = {**message, "attachments": [{**a, "id": new} for a, new in zip(native, stable)]}
    mapping = {old: min(news) for old, news in candidates.items()}
    body = message.get("body")
    content = body.get("content") if isinstance(body, dict) else None
    if isinstance(content, str) and content:
        out["body"] = {**body, "content": _ATTACHMENT_REFERENCE.sub(
            lambda m: m.group(1) + mapping.get(m.group(2), m.group(2)) + m.group(3), content)}
    return out


def _file_source(item):
    parent = item.get("parentReference")
    drive, identifier = (parent.get("driveId") if isinstance(parent, dict) else None), item.get("id")
    if not isinstance(drive, str) or not drive or not isinstance(identifier, str) or not identifier:
        raise RuntimeError("required file identity unavailable")
    tags = []
    for field in ("eTag", "cTag"):
        value = item.get(field)
        if value is not None and (not isinstance(value, str) or not value):
            raise RuntimeError("required file version unavailable")
        tags.append(value)
    return dict(source_drive_id=drive, source_item_id=identifier, source_etag=tags[0], source_ctag=tags[1])


async def _stage(factory, keeper, items):
    keeper.check()
    for start in range(0, len(items), 200):
        async def operation(session):
            await catalogue.stage_versions(session, lease=keeper.lease, items=items[start:start + 200])
        await run_catalogue_transaction(factory, operation)


async def _remove_staged_item(factory, keeper, scope, key):
    async def operation(session):
        await catalogue.renew_capture(session, lease=keeper.lease)
        version = await session.scalar(select(ChatInventoryItem.version_id).where(
            ChatInventoryItem.inventory_id == keeper.lease.staged_inventory_id, ChatInventoryItem.logical_key == key))
        await session.execute(delete(SnapshotItem).where(SnapshotItem.snapshot_id == scope.snapshot_id,
            SnapshotItem.external_id == key, SnapshotItem.chat_version_id == version))
        await session.execute(delete(ChatInventoryItem).where(ChatInventoryItem.inventory_id == keeper.lease.staged_inventory_id,
            ChatInventoryItem.logical_key == key))
    await run_catalogue_transaction(factory, operation)


async def _retained(*, scope, keeper, factory, storage, item_type, graph_id, parent_id,
                    payload, source, checksum=None, size=None, stage=False, lost=None):
    """``lost``: takes the id of the object that held these bytes, when no other has them and it lost them."""
    key = qualified_chat_item_key(scope.chat_id, item_type, graph_id, parent_id)
    if checksum is None and not (source.get("source_etag") or source.get("source_ctag")):
        return None
    async def find(session):
        # Published PARTIAL inventories hold LIVE, verified objects too; without them a
        # chat with one unavailable file re-uploaded every healthy binary each run.
        complete_candidate = ChatInventory.state.in_(("COMPLETE", "PARTIAL"))
        if checksum is None:
            # Fast tag-only reuse stays in the same observed visibility scope.
            # Cross-context reuse requires this capture's actual source bytes.
            complete_candidate = and_(complete_candidate,
                ChatInventory.authentication_context_sha256 == authentication_context_fingerprint(scope))
        # Earlier attempts of this same snapshot/chat (reconciliation restarts) staged
        # verified LIVE objects; re-uploading them doubled restart cost.
        earlier_attempt = and_(ChatInventory.capture_attempt_id.in_(select(ChatCaptureAttempt.id).where(
                ChatCaptureAttempt.snapshot_id == scope.snapshot_id, ChatCaptureAttempt.chat_id == scope.chat_id)),
            ChatInventory.authentication_context_sha256 == authentication_context_fingerprint(scope))
        retained_membership = exists(select(ChatInventoryItem.logical_key).join(
            ChatInventory, ChatInventory.id == ChatInventoryItem.inventory_id).where(
                ChatInventoryItem.version_id == ChatItemVersion.id,
                or_(ChatInventory.id == keeper.lease.staged_inventory_id, complete_candidate, earlier_attempt)))
        query = select(ChatItemVersion).where(ChatItemVersion.tenant_id == scope.tenant_id,
            ChatItemVersion.chat_id == scope.chat_id, ChatItemVersion.logical_key == key, retained_membership,
            ~content_lost(ChatItemVersion.object_id))
        for field, value in source.items():
            # A byte checksum can validate content despite a changed metadata tag.
            if checksum is not None and field in {"source_etag", "source_ctag"}:
                continue
            expression = ChatItemVersion.content[field].as_string()
            query = query.where(expression.is_(None) if value is None else expression == value)
        if checksum is not None:
            query = query.where(ChatItemVersion.content["sha256"].as_string() == checksum)
        version = await session.scalar(query.order_by(ChatItemVersion.created_at.desc()).limit(1))
        if version is None:
            if checksum is None:
                return None
            # These verified bytes may already be stored for another chat or message of this
            # tenant (one file shared in many chats): link that object, never a second copy.
            encrypted = await require_catalogue_write_encryption(session, storage.get_store_by_id(str(scope.backend_id)))
            shared, gone = (await session.execute(same_content_object(scope, checksum, size, encrypted=encrypted,
                                                                      or_lost=True))).first() or (None, None)
            if gone and lost is not None:
                lost.append(shared.id)
            if shared is None or gone:
                return None
            content, old_payload = shared_content_descriptor(shared, source), {}
        else:
            old = catalogue._captured(version)
            if old.content is None or canonical_version_fingerprint(tenant_id=scope.tenant_id, chat_id=scope.chat_id, item=old) != version.version_sha256:
                raise catalogue.ChatCatalogueIntegrityError("retained captured content identity differs")
            content, old_payload = replace(old.content, **source), old.payload
            if content.backend_id is not None and content.backend_id != scope.backend_id:
                return None
            if content.object_id is not None:
                # GC claims objects FOR UPDATE; a retiring object is not reusable.
                state = await session.scalar(select(ChatBlobObject.state).where(
                    ChatBlobObject.id == content.object_id).with_for_update())
                if state != "LIVE":
                    return None
        item_payload = dict(payload)
        if not item_payload.get("captured_content_type") and old_payload.get("captured_content_type"):
            item_payload["captured_content_type"] = old_payload["captured_content_type"]
        item = CapturedChatItem(item_type, graph_id, parent_id, item_payload, content, from_source=True)
        if stage:
            # This transaction acquires ownership before external storage probes.
            await catalogue.stage_versions(session, lease=keeper.lease, items=[item])
        return item
    item = await run_catalogue_transaction(factory, find)
    if item is None:
        return None
    try:
        await verify_catalogue_content(storage, item.content, factory)
    except Exception as exc:
        if stage:
            await _remove_staged_item(factory, keeper, scope, key)
        if not isinstance(exc, ChatStorageCaptureError) or not await prove_content_lost(factory, storage, item.content.object_id):
            raise
        # The storage has lost these bytes: another stored copy, else (None) the file is fetched again.
        return await _retained(scope=scope, keeper=keeper, factory=factory, storage=storage, item_type=item_type, graph_id=graph_id,
            parent_id=parent_id, payload=payload, source=source, checksum=checksum, size=size, stage=stage, lost=lost)
    return item


def _hosted_marker(message):
    """Version tag for hosted content: Graph gives hostedContents no etag, but they only
    change with their message, whose etag/lastModifiedDateTime move on every edit."""
    etag, modified = message.get("etag"), message.get("lastModifiedDateTime")
    if not (isinstance(etag, str) and etag) and not (isinstance(modified, str) and modified):
        return None
    return "chat-message:" + hashlib.sha256(json.dumps([message.get("id"), etag, modified],
                                                        separators=(",", ":")).encode()).hexdigest()


async def _known_file(factory, scope, graph_id, parent_id):
    """(drive id, item id, eTag) an earlier capture of this attachment downloaded, or None."""
    async def find(session):
        return (await session.execute(select(ChatItemVersion.content).where(
            ChatItemVersion.tenant_id == scope.tenant_id, ChatItemVersion.chat_id == scope.chat_id,
            ChatItemVersion.item_type == "CHAT_ATTACHMENT", func.md5(ChatItemVersion.graph_id) == hashlib.md5(graph_id.encode()).hexdigest(),
            ChatItemVersion.graph_id == graph_id, ChatItemVersion.parent_graph_id == parent_id,
            ChatItemVersion.object_id.is_not(None))
            .order_by(ChatItemVersion.created_at.desc()).limit(1))).scalar()
    content = await run_catalogue_transaction(factory, find)
    known = (content.get("source_drive_id"), content.get("source_item_id")) if isinstance(content, dict) else (None,)
    return (*known, content.get("source_etag")) if all(isinstance(part, str) and part for part in known) else None


def _definite_answer(status, details, code):
    """The status Microsoft answered for a file or for the lookup that ended the search, or None: nobody answered (no
    status, a throttle, a server error, an expired sign-in), or our certificate is missing or not accepted."""
    if status == 423:
        return status   # locked, wherever the search went after it
    answers = [value for value in (status, (details or {}).get("lookup_status")) if type(value) is int]
    if (not answers or code in ("sharePointCertificateNotConfigured", "sharePointTokenUnavailable")
            or any(not 400 <= value < 500 or value in (401, 408, 425, 429) for value in answers)):
        return None
    return answers[0]


def _settles_now(error, kind, child):
    """This answer alone is a verdict on the file. One that says to look elsewhere needs the link to go with it."""
    return _source_unavailable(error, kind, child["id"]) and not (
        isinstance(error, (GraphFileNotListed, GraphContentDenied)) and not source_reference_url(child))


def _any_verdict(error, child):
    """Whether Microsoft answered about this file at all: it is not there, or it is refused, whoever could change that."""
    return _settles_now(error, "CHAT_ATTACHMENT", child) or isinstance(error, GraphSourceRefused) or (
        not getattr(error, "retry_after", None)
        and _definite_answer(error.status_code, getattr(error, "target_diagnostics", None), None) is not None)


def _earlier_captures(scope):
    """This user's captures of the chat in other backups."""
    return (ChatCaptureAttempt.tenant_id == scope.tenant_id, ChatCaptureAttempt.chat_id == scope.chat_id,
            ChatCaptureAttempt.resource_id == scope.resource_id, ChatCaptureAttempt.snapshot_id != scope.snapshot_id,
            ChatCaptureAttempt.state.in_(("PUBLISHED", "PARTIAL")))


async def _repeated_refusal(factory, scope, graph_id, parent_id, error):
    """Evidence that Microsoft gave this attachment the same definite answer (_definite_answer: a 4xx without
    Retry-After, whatever it means) on PROVIDER_PERSISTENT_RUNS consecutive runs of this resource (default 3, this one
    included; 0 = off) spanning PROVIDER_PERSISTENT_HOURS (default 48), else None. One file nobody can resolve must not
    keep a user PARTIAL for ever; the record names the answer, not a cause, and the file is still asked for (_kept_record).
    The runs are earlier attempts' persisted capture_errors, newest first; a run without this failure
    (a success, another status or code) ends the streak. Keyed on the attachment's Graph id, which is stable for
    files."""
    code = _identifier(getattr(error, "code", None))
    status = _definite_answer(getattr(error, "status_code", None), getattr(error, "target_diagnostics", None), code)
    if not isinstance(error, ChatGraphError) or status is None or getattr(error, "retry_after", None):
        return None
    try:
        runs, hours = int(os.getenv("PROVIDER_PERSISTENT_RUNS") or 3), float(os.getenv("PROVIDER_PERSISTENT_HOURS") or 48)
    except ValueError:
        runs, hours = 3, 48.0
    if runs <= 0:
        return None
    # failure() logs a non-label id by digest; match either form.
    ids = {graph_id, _identifier(graph_id) or "sha256:" + hashlib.sha256(graph_id.encode()).hexdigest()}

    def failed(history):
        return any(isinstance(event, dict) and any(
            isinstance(e, dict) and e.get("phase") == "CHAT_ATTACHMENT" and e.get("graph_id") in ids
            and e.get("parent_graph_id") == parent_id and e.get("provider_code") in (None, code)
            and _definite_answer(e.get("status_code"), e, e.get("provider_code")) == status
            for e in event.get("capture_errors") or ()) for event in history or ())

    async def find(session):
        return (await session.execute(select(ChatCaptureAttempt.snapshot_id, ChatCaptureAttempt.created_at,
                ChatCaptureAttempt.evidence_history).where(*_earlier_captures(scope))
            .order_by(ChatCaptureAttempt.created_at.desc()).limit(100))).all()
    if isinstance(error, GraphSourceRefused):
        evidence = _file_exclusion(error)
    else:
        inner = _identifier(getattr(error, "inner_code", None))
        evidence = {"reason": "repeated_refusal", "http_status": status, "code": code,
                    **({"inner_code": inner} if inner else {})}
    try:
        rows = await run_catalogue_transaction(factory, find)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning("chat_refusal_history_unreadable chat=%s error=%s", scope.chat_id, type(exc).__name__)
        return None   # stays unresolved: read again next run
    seen, streak, first = set(), 1, None
    for snapshot_id, created, history in rows:
        if snapshot_id in seen:
            continue   # the newest published attempt of each run decides
        seen.add(snapshot_id)
        if not failed(history):
            break
        streak, first = streak + 1, created
    if streak < runs or first is None or datetime.now(timezone.utc) - first < timedelta(hours=hours):
        return None
    logger.info("chat_refusal_persistent chat=%s status=%s code=%s runs=%s since=%s", scope.chat_id, status, code, streak, first.isoformat(timespec="seconds"))
    return evidence


async def _last_record(factory, scope, child, parent_id, error):
    """How the backups have this attachment, as a row (payload, content, object_id, lost): as this user's last capture has it,
    else as the newest backup that does. None: not recorded before, or the error is no answer about a file."""
    if not isinstance(error, ChatGraphError) or getattr(error, "code", None) == EXTERNAL_LINK:
        return None
    graph_id = child["id"]

    async def find(session):
        fields = select(ChatItemVersion.payload, ChatItemVersion.content, ChatItemVersion.object_id,
                        content_lost(ChatItemVersion.object_id).label("lost"))
        last = select(ChatCaptureAttempt.staged_inventory_id).where(*_earlier_captures(scope)).order_by(
            ChatCaptureAttempt.created_at.desc()).limit(1).scalar_subquery()
        return (await session.execute(fields.join(ChatInventoryItem, ChatInventoryItem.version_id == ChatItemVersion.id).where(
            ChatInventoryItem.inventory_id == last, ChatInventoryItem.logical_key == qualified_chat_item_key(
                scope.chat_id, "CHAT_ATTACHMENT", graph_id, parent_id)))).first() or (await session.execute(fields
            .outerjoin(ChatInventoryItem, ChatInventoryItem.version_id == ChatItemVersion.id)
            .outerjoin(SnapshotChatInventory, SnapshotChatInventory.inventory_id == ChatInventoryItem.inventory_id).where(
            ChatItemVersion.tenant_id == scope.tenant_id, ChatItemVersion.chat_id == scope.chat_id,
            ChatItemVersion.item_type == "CHAT_ATTACHMENT", func.md5(ChatItemVersion.graph_id) == hashlib.md5(graph_id.encode()).hexdigest(),
            ChatItemVersion.graph_id == graph_id, ChatItemVersion.parent_graph_id == parent_id).group_by(ChatItemVersion.id)
            .order_by(func.greatest(ChatItemVersion.created_at, func.max(SnapshotChatInventory.finished_at)).desc()).limit(1))).first()
    return await run_catalogue_transaction(factory, find)


async def _stored_copy(row, child, parent_id, error, *, scope, keeper, factory, storage):
    """(the file as it is stored, or None: Microsoft's refusal is the record; the row that then still counts). It is kept when
    the refusal takes nothing from it: a Loop container is open to some apps of the pool and closed to others, so it refused
    the app this run asks as and said nothing about the file. Bytes proven lost are looked for once more before the file is
    given up."""
    if row is None or row.object_id is None or not (
            _any_verdict(error, child) if row.lost else isinstance(error, GraphSourceRefused) and error.reason == "loop_component"):
        return None, row
    if row.lost and await prove_content_lost(factory, storage, row.object_id):
        return None, row
    payload = {**child, **{field: row.payload[field] for field in ("captured_content_type", "captured_name") if field in row.payload}}
    if not row.lost:   # kept and named: whether the file changed since is unknown while the container refuses us
        payload[SOURCE_EXCLUSION_FIELD] = {"reason": "loop_kept", "http_status": error.status_code, "code": _identifier(error.code)}
    source = {field: row.content.get(field) for field in ("source_drive_id", "source_item_id", "source_etag", "source_ctag")}
    kept = await _retained(scope=scope, keeper=keeper, factory=factory, storage=storage, item_type="CHAT_ATTACHMENT",
                           graph_id=child["id"], parent_id=parent_id, payload=payload, source=source)
    logger.info("chat_stored_copy_kept chat=%s status=%s kept=%s", scope.chat_id, error.status_code, kept is not None)
    return kept, None   # not kept: stored for another reader of the chat only, and nothing is lost


async def _kept_record(row, child, error):
    """The exclusion a file already has, or None: not recorded before, or the last backup has its bytes. Only the file
    itself changes a record: whatever Microsoft says instead when it is asked again, about the link or the download, the
    record stands and the file is no gap of this run. (A fault of ours, such as storage, is one: the next run asks again.)
    Two notes on hash_link_debt, which asks outside the weekly check: a record a build up to 731bba0e wrote on the link
    alone still takes Microsoft's verdict, and ``asked_again`` (the answer) ends its asking, for such a file and for one
    that its reopened site refuses."""
    link = _attachment_link(child)
    if row is not None and row.lost and _any_verdict(error, child):
        # Stored once, gone from the backup storage, and Microsoft hands out no file for it. From now on it is asked for as
        # every recorded file (its message edited, the weekly check, a full backup), and on every run if its site is closed.
        return {**_file_exclusion(error, link), "reason": "stored_copy_lost"}
    if row is None or row.object_id is not None or (
            (row.payload or {}).get(SOURCE_UNAVAILABLE_FIELD) is not True and loop_card_link(child) is None):
        return None
    record = dict(row.payload.get(SOURCE_EXCLUSION_FIELD) or {})
    link_only = record.get("reason", "not_found") in ("not_found", "not_listed") and not record.keys() & {"link_readings", "asked_again"}
    # A Loop file an older build never asked for: Microsoft's first verdict is its record. Until there is one the chat stays
    # as complete as that build left it, and the note says so.
    never_asked = record.get("reason") in (None, "external_reference", "loop_unanswered") and bool(
        loop_card_link(child) or loop_app_target(link))
    settles, refused = _settles_now(error, "CHAT_ATTACHMENT", child), isinstance(error, GraphSourceRefused)
    if settles or refused:
        verdict = _file_exclusion(error, link)
        # A refusal nobody could explain, and now its cause: with the closed container in it every run asks (closed_sites_answering).
        explained = record.get("reason") == "repeated_refusal" and verdict["reason"] == "loop_component"
        if link_only or explained or never_asked or verdict == record:
            return None if settles else verdict   # None: recorded as on a first backup
    details, code = getattr(error, "target_diagnostics", None) or {}, _identifier(getattr(error, "code", None))
    if never_asked:
        status = next((value for value in (error.status_code, details.get("lookup_status")) if type(value) is int), None)
        return {"reason": "loop_unanswered", "http_status": status, "code": code}
    # These answers to a link come after its site was asked, and answered (_recover_share).
    reopened = "site" in record and not refused and "asked_again" not in record and error.status_code in (None, 400, 403, 404)
    if (link_only or reopened) and not getattr(error, "retry_after", None) and _definite_answer(error.status_code, details, code):
        record["asked_again"] = {field: value for field, value in (
            ("stage", details.get("lookup_stage") or details.get("rejection_rule")), ("lookup_status", details.get("lookup_status")),
            ("http_status", error.status_code), ("code", code)) if value is not None}
    return record


async def _resolve_attachment(factory, scope, source_client, graph_id, parent_id, payload):
    """Resolve the current reference first. A rejected or stale link can still have
    a verified drive/item ID for this exact tenant, chat, message and attachment."""
    link = _attachment_link(payload)
    try:
        return await source_client.resolve_file(link)
    except ChatGraphError as exc:
        code = getattr(exc, "code", None)
        can_lookup = (isinstance(exc, ChatFileLookupIncomplete) or code == UNTRUSTED_TARGET
                      or exc.can_check_locked_file or exc.status_code in (400, 403, 404))
        if (code == EXTERNAL_TENANT_FILE or not can_lookup or getattr(exc, "retry_after", None)
                or isinstance(exc, GraphSourceRefused)):
            raise
        known = await _known_file(factory, scope, graph_id, parent_id)
        if known is None:
            # Not a type test: an incremental reads the feed's messages through a wrapper (_FeedMessages), and a type
            # test sent every new file of a changed chat past this lookup, its 404 recorded as "not found".
            if hasattr(source_client, "recover_first_share"):
                return await source_client.recover_first_share(link, graph_id, exc)
            raise
        drive_id, item_id, etag = known
        try:
            try:
                return await source_client.refresh_file(drive_id, item_id)
            except ChatGraphError as gone:
                if gone.status_code != 404 or getattr(gone, "retry_after", None):
                    raise
                return await source_client.find_stored_file(link, drive_id, etag, gone)
        except ChatGraphError as failure:
            raise failure.after_alternate(exc) from None


async def _binary(*, scope, keeper, factory, storage, source_client, item_type,
                  graph_id, parent_id, payload, stage, file_versions=None, hosted_marker=None, file_inflight=None,
                  deferred=None):
    file = item_type == "CHAT_ATTACHMENT"
    raw = await _resolve_attachment(factory, scope, source_client, graph_id, parent_id, payload) if file else None
    payload = dict(payload)
    if file and metadata_only_attachment(payload) and not str(raw.get("name")).lower().endswith((".loop", ".fluid")):
        # The address in a card is whatever its sender wrote. Microsoft names another file: nothing a Loop card shows.
        error = ChatGraphError("a Loop card names another file")
        error.code = EXTERNAL_LINK
        raise error
    if file and isinstance(raw.get("file"), dict) and isinstance(raw["file"].get("mimeType"), str):
        payload["captured_content_type"] = raw["file"]["mimeType"]
    if file and isinstance(raw.get("name"), str) and raw["name"] != payload.get("name"):
        payload["captured_name"] = raw["name"]   # renamed since it was sent; ``name`` stays what the chat shows
    source = _file_source(raw) if file else dict(source_drive_id=None, source_item_id=None, source_etag=hosted_marker, source_ctag=None)
    cache_key = tuple(source.items()) if file and (source['source_etag'] or source['source_ctag']) else None
    # The same exact file version attached to several messages downloads once, also when
    # those messages are captured in parallel: later ones wait for the first, then reuse it.
    owned = None
    if file_inflight is not None and cache_key is not None:
        while cache_key in file_inflight:
            await file_inflight[cache_key].wait()
        if file_versions is None or cache_key not in file_versions:
            owned = file_inflight[cache_key] = asyncio.Event()
    try:
        return await _binary_capture(scope=scope, keeper=keeper, factory=factory, storage=storage,
            source_client=source_client, item_type=item_type, graph_id=graph_id, parent_id=parent_id,
            payload=payload, stage=stage, file_versions=file_versions, file=file, raw=raw, source=source,
            cache_key=cache_key, deferred=deferred)
    finally:
        if owned is not None:
            file_inflight.pop(cache_key, None)
            owned.set()


async def _binary_capture(*, scope, keeper, factory, storage, source_client, item_type, graph_id, parent_id,
                          payload, stage, file_versions, file, raw, source, cache_key, deferred=None):
    # Reused children go to the caller's batch (``deferred``): each staging locks the capture's
    # inventory row, so one transaction per child queued 8 parallel children on it (Railway
    # 2026-11-05: 4.8 s median per child, 5.8 min for one edit in a 1,369-message chat).
    # stage_versions re-checks every object under lock, so a batch never links a retired one.
    defer = stage and deferred is not None
    if file_versions is not None and cache_key in file_versions:
        content, content_type = file_versions[cache_key]
        file_versions.move_to_end(cache_key)
        keeper.check()
        await verify_catalogue_content(storage, content, factory)
        if content_type:
            payload.setdefault('captured_content_type', content_type)
        captured = CapturedChatItem(item_type, graph_id, parent_id, payload, content, from_source=True)
        if defer:
            deferred.append(captured)
        elif stage:
            await _stage(factory, keeper, [captured])
        return captured

    def remember(captured):
        # Only pinned, verified exact file versions; hosted content has no version tag.
        if (file_versions is not None and cache_key is not None and captured.content is not None
                and captured.content.object_id not in (None, UUID(int=0))):
            file_versions[cache_key] = (captured.content, captured.payload.get('captured_content_type'))
            file_versions.move_to_end(cache_key)
            if len(file_versions) > 128:
                file_versions.popitem(last=False)
        return captured

    marks, started = {}, time.monotonic()
    last = [started]
    def mark(name):
        now = time.monotonic(); marks[name] = round((now - last[0]) * 1000); last[0] = now
    def report(item):
        total = round((time.monotonic() - started) * 1000)
        if total >= 1000:
            logger.info("chat_binary_timing attempt_id=%s type=%s size=%s total_ms=%s %s", keeper.lease.attempt_id, item_type,
                        item.content.size if item.content else None, total, " ".join(f"{k}_ms={v}" for k, v in marks.items()))
        return remember(item)
    retained = await _retained(scope=scope, keeper=keeper, factory=factory, storage=storage,
        item_type=item_type, graph_id=graph_id, parent_id=parent_id, payload=payload, source=source,
        stage=stage and not defer)
    mark("retained_lookup")
    if retained is not None:
        if defer:
            deferred.append(retained)
        return report(retained)

    async def reused(spooled):
        """These bytes already stored (retained, put back where they were lost, or a OneDrive file linked), staged; else None."""
        lost = []
        retained = await _retained(scope=scope, keeper=keeper, factory=factory, storage=storage,
            item_type=item_type, graph_id=graph_id, parent_id=parent_id, payload=payload,
            source=source, checksum=spooled.sha256, size=spooled.size, stage=stage and not defer, lost=lost)
        mark("retained_checksum")
        if retained is not None:
            if defer:
                deferred.append(retained)
            return report(retained)
        if not stage:
            return None
        if lost and not hasattr(spooled, "path"):
            return None   # known from the OneDrive backup alone: downloaded, to be put back
        content = await restore_lost_content(object_id=lost[0], scope=scope, lease=keeper.lease, spooled=spooled, storage=storage,
                                             session_factory=factory, **source) if lost else None
        if content is None:
            # Bytes already stored as a OneDrive file of this tenant are linked, not copied.
            content = await link_onedrive_content(scope=scope, lease=keeper.lease,
                spooled=spooled, storage=storage, session_factory=factory, **source)
        mark("onedrive_link")
        if content is None:
            return None
        item = CapturedChatItem(item_type, graph_id, parent_id, payload, content, from_source=True)
        await _stage(factory, keeper, [item])
        mark("stage")
        return report(item)

    from shared.config import settings
    if file and stage and settings.CHAT_ATTACHMENT_SKIP_DOWNLOAD_ENABLED:
        # The OneDrive backup holds this exact driveItem version: link it without downloading.
        # Any doubt (no row, other version, no hash, lookup error, link refused) downloads.
        backed_up = await backed_up_onedrive_version(scope=scope, drive_item=raw, session_factory=factory)
        mark("onedrive_version_lookup")
        if backed_up is not None and (item := await reused(backed_up)) is not None:
            return item
    async with AsyncExitStack() as spools:
        # A connection dropped mid-body (hosted $value cannot resume) is read again from byte 0:
        # one reset must not leave the chat PARTIAL (rehearsal 2026-12-06).
        for tries_left in reversed(range(3)):
            opened = source_client.open_file(raw) if file else source_client.open_hosted(scope.chat_id, parent_id, graph_id)
            try:
                async with opened as (chunks, expected_size, content_type):
                    if isinstance(content_type, str) and content_type:
                        payload.setdefault("captured_content_type", content_type)
                    spooled = await spools.enter_async_context(
                        spool_chat_content(keeper.guard(chunks), expected_size=expected_size))
                break
            except ChatContentInterrupted:
                if not tries_left:
                    raise
            except ChatContentLengthChanged as exc:
                # Edited between resolve and download: movement, like an edit seen by the refresh
                # below, so the capture restarts with the new version (rehearsal f96e548).
                if file:
                    raise ChatSourceMovement("required file changed before download") from exc
                raise
        mark("download")
        # Verified EOF closes the provider response before refresh/upload work.
        if file:
            refreshed = await source_client.refresh_file(source["source_drive_id"], source["source_item_id"])
            if _file_source(refreshed) != source:
                raise ChatSourceMovement("required file changed during download")
            mark("refresh")
        if (item := await reused(spooled)) is not None:
            return item
        if stage:
            content = await upload_capture_content(scope=scope, lease=keeper.lease,
                spooled=spooled, storage=storage, session_factory=factory, **source)
            mark("upload")
        else:
            # Reconciliation hashes semantic bytes; this location is never
            # persisted, uploaded or used for reads.
            content = ChatContentDescriptor(UUID(int=0), scope.backend_id, "observation", "observation",
                spooled.sha256, spooled.size, None, 1, None, **source)
        item = CapturedChatItem(item_type, graph_id, parent_id, payload, content, from_source=True)
        if stage:
            await _stage(factory, keeper, [item])
            mark("stage")
        return report(item)

def _unavailable_child(kind, child, parent_id, evidence):
    payload = {**child, SOURCE_UNAVAILABLE_FIELD: True}
    payload.pop(SOURCE_EXCLUSION_FIELD, None)
    if evidence:
        payload[SOURCE_EXCLUSION_FIELD] = evidence
    return CapturedChatItem(kind, child["id"], parent_id, payload, None, from_source=True)


def _source_unavailable(exc, kind=None, graph_id=None) -> bool:
    """See ``source_unavailable``: only Graph errors qualify."""
    if isinstance(exc, (GraphFileNotListed, GraphContentDenied)):
        return kind == "CHAT_ATTACHMENT"
    if isinstance(exc, GraphSourceRefused):
        return kind == "CHAT_ATTACHMENT" and exc.settled
    if getattr(exc, "retry_after", None):
        return False
    return isinstance(exc, ChatGraphError) and source_unavailable(
        getattr(exc, "status_code", None), getattr(exc, "code", None), kind, graph_id)


def _without_home_tenant(message: dict, home_tenant) -> dict:
    """Graph reports a same-tenant reacting/mentioned user's tenantId as the home tenant on one
    read and omits it on the next, and swaps a reaction's displayName label between wordings.
    Store neither, so those flips are not new message versions. Any other tenant's id is real
    cross-tenant identity and is kept; exports render reactions from reactionType."""
    home = home_tenant.lower() if isinstance(home_tenant, str) and home_tenant else None
    for field, path in (("reactions", ("user", "user")), ("mentions", ("mentioned", "user"))):
        entries = message.get(field)
        if not isinstance(entries, list):
            continue
        entries = copy.deepcopy(entries)
        for entry in entries:
            if field == "reactions" and isinstance(entry, dict):
                entry.pop("displayName", None)
            identity = entry
            for key in path:
                identity = identity.get(key) if isinstance(identity, dict) else None
            if isinstance(identity, dict) and "tenantId" in identity:
                tenant = identity["tenantId"]
                if tenant is None or (home is not None and str(tenant).lower() == home):
                    del identity["tenantId"]
        message[field] = entries
    return message


_STOPS_CAPTURE = (asyncio.CancelledError, ChatSourceMovement, catalogue.ChatCatalogueConflict,
                  catalogue.ChatCatalogueIntegrityError, SQLAlchemyError)


class _BinaryPool:
    """A chat's files and hosted contents captured at most `limit` at a time (Railway 2026-11-04:
    one after another, 101 binaries took ~1,091 s of a 1,374 s capture). Bytes spool to disk,
    so memory stays bounded by the limit. An error that stops a capture cancels the rest and
    reaches the pass unchanged; staging still serialises on the attempt row lock."""

    def __init__(self, limit):
        self.slots, self.tasks = asyncio.Semaphore(max(1, limit)), set()

    def _raise_finished(self):
        for task in [t for t in self.tasks if t.done()]:
            self.tasks.discard(task)
            if task.cancelled():
                raise asyncio.CancelledError()
            if task.exception() is not None:
                raise task.exception()

    async def submit(self, coro):
        try:
            self._raise_finished()
            await self.slots.acquire()
            self._raise_finished()
        except BaseException:
            coro.close()
            raise

        async def run():
            try:
                await coro
            finally:
                self.slots.release()
        self.tasks.add(asyncio.create_task(run()))

    async def drain(self):
        while self.tasks:
            await asyncio.wait(self.tasks, return_when=asyncio.FIRST_COMPLETED)
            self._raise_finished()

    async def cancel(self):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self.tasks.clear()


async def _observe(*, scope, keeper, factory, storage, source, ledger, observation,
                   exclude_message=None, folder_path=None, before=None, cutoff=None, advance=None, before_children=None):
    stats = _Pass()
    file_versions, file_inflight = OrderedDict(), {}
    home_tenant = getattr(source, "home_tenant_id", None)
    # ponytail: per-chat cap only; a worker can hold CHAT_CAPTURE_CONCURRENCY x this many files in flight
    # (8 x 8 = 64 on Railway, streamed via disk). Add a process-wide cap if disk or memory gets tight.
    pool = _BinaryPool(int(os.getenv("CHAT_BINARY_CONCURRENCY", "8")))
    pending = []

    async def flush(at_least=1):
        if len(pending) >= at_least:
            batch = pending[:]
            del pending[:]
            await _stage(factory, keeper, batch)

    async def capture_binary(kind, child, identifier, marker, recorded=None):
        shape = ledger.shape if kind == "CHAT_ATTACHMENT" and observation == 0 else (lambda *_: None)
        if kind == "CHAT_ATTACHMENT" and ledger.lock_active(child["id"], identifier):
            stats.unresolved += 1
            shape(child, "locked")
            return
        with chat_trace.reference(scope.snapshot_id, scope.chat_id, identifier, child["id"], _attachment_link(child)) as trace:
            try:
                captured = await _binary(scope=scope, keeper=keeper, factory=factory, storage=storage,
                    source_client=source, item_type=kind, graph_id=child["id"], parent_id=identifier,
                    payload=child, stage=observation == 0, file_versions=file_versions,
                    hosted_marker=marker if kind == "CHAT_HOSTED_CONTENT" else None, file_inflight=file_inflight,
                    deferred=pending)
                if ledger.record(observation, captured):
                    stats.verified_binary += 1
                shape(child, "captured")
            except _STOPS_CAPTURE:
                raise
            except Exception as exc:
                repeated = captured = None
                if kind == "CHAT_ATTACHMENT":
                    row = await _last_record(factory, scope, child, identifier, exc)
                    try:
                        captured, row = await _stored_copy(row, child, identifier, exc, scope=scope, keeper=keeper, factory=factory, storage=storage)
                    except _STOPS_CAPTURE:
                        raise
                    except Exception as unknown:   # the storage did not say: this file stays open
                        exc, row = unknown, None
                    if captured is not None:
                        if ledger.record(observation, captured):
                            stats.verified_binary += 1
                            if observation == 0:
                                pending.append(captured)
                        shape(child, "captured")
                        return
                    if observation == 0:   # pass 2 asks for no file pass 1 recorded: pass 1 has the bytes of any other, or left it open
                        repeated = await _kept_record(row, child, exc)
                    if repeated is None and not _settles_now(exc, kind, child):
                        repeated = await _repeated_refusal(factory, scope, child["id"], identifier, exc)
                elif _settles_now(exc, kind, child) and exc.status_code in (404, 410):
                    # A record stands as it is, also one of an older build without a reason (recorded == {}): a chat
                    # nobody touched must not count as changed because the reason is new or worded differently.
                    repeated = (recorded or None) if recorded is not None else {
                        "reason": "picture_gone", "http_status": exc.status_code, "code": _identifier(getattr(exc, "code", None))}
                settled = ledger.record_binary_failure(observation, kind, child, identifier, exc, stats, pending, repeated)
                trace["end"] = "metadata_only" if settled else "unresolved"
                shape(child, "settled" if settled else "unresolved")

    try:
        await _observe_pages(scope=scope, keeper=keeper, factory=factory, source=source, ledger=ledger,
            observation=observation, exclude_message=exclude_message, folder_path=folder_path,
            stats=stats, home_tenant=home_tenant, pool=pool, pending=pending, flush=flush,
            capture_binary=capture_binary, before=before, cutoff=cutoff, advance=advance, before_children=before_children)
    finally:
        await pool.cancel()
    return stats


async def _prefetched(pages):
    """One page of lookahead: the next Graph page is fetched while this one is staged and verified
    (pass 1 of a 3,955-message chat waited on staging before asking for each next page)."""
    iterator = pages.__aiter__()
    following = asyncio.ensure_future(iterator.__anext__())
    try:
        while True:
            try:
                page = await following
            except StopAsyncIteration:
                return
            following = asyncio.ensure_future(iterator.__anext__())
            yield page
    finally:
        if not following.done():
            following.cancel()
            await asyncio.wait([following])
        if not following.cancelled():
            following.exception()   # a lookahead failure after the consumer stopped is not raised
        close = getattr(iterator, "aclose", None)
        if close is not None:
            with suppress(Exception):
                await close()


async def _known_hosted(factory, scope, messages):
    """Stored hosted-content lists of published message versions identical to these Graph messages (same
    id, etag and lastModifiedDateTime, children complete). Hosted images only change with their message,
    so these need no hostedContents request (a 3,955-message chat listed 77 per pass at 1 request/s)."""
    wanted = {m["id"]: (m.get("etag"), m.get("lastModifiedDateTime")) for m in messages
              if isinstance(m.get("id"), str) and m.get("etag") and m.get("lastModifiedDateTime")}
    if not wanted:
        return {}

    async def find(session):
        return (await session.execute(select(ChatItemVersion.graph_id, ChatItemVersion.payload).where(
            ChatItemVersion.tenant_id == scope.tenant_id, ChatItemVersion.chat_id == scope.chat_id,
            ChatItemVersion.item_type == "TEAMS_CHAT_MESSAGE",
            func.md5(ChatItemVersion.graph_id).in_([hashlib.md5(i.encode()).hexdigest() for i in wanted]),
            ChatItemVersion.graph_id.in_(list(wanted)),
            # Only lists an earlier published backup verified: pass 2 must still observe what pass 1 staged.
            exists(select(ChatInventoryItem.version_id).join(ChatInventory, ChatInventory.id == ChatInventoryItem.inventory_id)
                   .where(ChatInventoryItem.version_id == ChatItemVersion.id, ChatInventory.state.in_(("COMPLETE", "PARTIAL")))))
            .order_by(ChatItemVersion.created_at.desc()))).all()
    found = {}
    for graph_id, payload in await run_catalogue_transaction(factory, find):
        if graph_id in found or not isinstance(payload, dict):
            continue
        hosted = payload.get("hostedContents")
        complete = (payload.get("chat_catalogue_expected_children") or {}).get("complete") is True
        if complete and isinstance(hosted, list) and (payload.get("etag"), payload.get("lastModifiedDateTime")) == wanted[graph_id]:
            found[graph_id] = hosted
    return found


async def _known_unavailable(factory, scope) -> dict:
    """{(graph id, parent id): stored reason, or {}} of this chat's hosted contents already recorded unavailable
    (byte-less), as the newest record has it. For a video that is final: a re-read records it unavailable again without a
    request (Railway 2026-11-06: every re-read of a 1:1 chat fetched a call recording's /views/video, which Microsoft never
    serves; the recording itself is backed up from the organizer's OneDrive). A new hosted id is fetched.
    Only videos: older builds also recorded an image's 500 unavailable, so other items are asked again."""
    payload = func.cast(ChatItemVersion.payload, JSONB)

    async def find(session):
        return (await session.execute(select(ChatItemVersion.graph_id, ChatItemVersion.parent_graph_id, payload[SOURCE_EXCLUSION_FIELD]).where(
            ChatItemVersion.tenant_id == scope.tenant_id, ChatItemVersion.chat_id == scope.chat_id,
            ChatItemVersion.item_type == "CHAT_HOSTED_CONTENT", ChatItemVersion.object_id.is_(None),
            payload[SOURCE_UNAVAILABLE_FIELD].astext == "true").order_by(ChatItemVersion.created_at))).all()
    return {(g, p): reason or {} for g, p, reason in await run_catalogue_transaction(factory, find)}


async def _observe_pages(*, scope, keeper, factory, source, ledger, observation, exclude_message, folder_path,
                         stats, home_tenant, pool, pending, flush, capture_binary, before=None, cutoff=None, advance=None,
                         before_children=None):
    """``before``: list only messages created before it (newer ones were read in earlier turns).
    ``cutoff``: messages created after it belong to the next backup. ``advance(boundary)``: called
    once every message created at or after ``boundary`` is staged (pass 1) or observed (pass 2) with
    its children; it returns whether the saved cursor moved. ``before_children(prepared)``: awaited before
    a page's children are read."""
    gone = None   # read once, at the chat's first hosted content
    frozen, advance_at = False, 0.0
    listing = (source.iter_message_pages(scope.chat_id, before=before) if before is not None
               else source.iter_message_pages(scope.chat_id))
    try:
        async for page in _prefetched(listing):
            keeper.check()
            prepared, parents = [], []
            known = await _known_hosted(factory, scope, [raw for raw in page if isinstance(raw, dict)
                                                           and message_references_hosted_content(raw)])
            created = [_when(raw.get("createdDateTime")) if isinstance(raw, dict) and raw.get("createdDateTime") else None
                       for raw in page]
            try:
                for raw, when in zip(page, created):
                    # Graph ignores the filter outside its one supported ordering: skip newer rows here too.
                    if when is not None and ((before is not None and when >= before) or (cutoff is not None and when > cutoff)):
                        continue
                    parent = _without_home_tenant(stable_attachment_references(dict(raw)), home_tenant)
                    if exclude_message is not None and exclude_message({**parent, "_chat_folder_path": folder_path}):
                        continue
                    if not ledger.observe_message(observation, raw, created=when):
                        stats.duplicate_messages += 1
                        continue
                    identifier = parent.get("id")
                    native = parent.get("attachments") or []
                    valid = isinstance(native, list) and all(isinstance(a, dict) and isinstance(a.get("id"), str) and a["id"] for a in native)
                    attachments = native if valid else []
                    if not valid:
                        stats.unresolved += 1
                    hosted, hosted_complete = [], True
                    if identifier in known:
                        hosted = copy.deepcopy(known[identifier])
                        stats.hosted_reused += 1
                    elif message_references_hosted_content(raw):
                        try:
                            stats.hosted_lists += 1
                            async for child in source.iter_hosted_contents(scope.chat_id, identifier):
                                hosted.append(child)
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:
                            ledger.failure(observation, "hosted_list", exc, identifier)
                            hosted_complete, stats.unresolved = False, stats.unresolved + 1
                    parent["hostedContents"] = hosted
                    manifest = []
                    for kind, values in (("CHAT_ATTACHMENT", attachments), ("CHAT_HOSTED_CONTENT", hosted)):
                        for child in values:
                            required = kind == "CHAT_HOSTED_CONTENT" or not metadata_only_attachment(child)
                            manifest.append({"item_type": kind, "graph_id": child["id"], "requires_content": required})
                            # A Loop card's file counts for the bytes, never in the manifest: older rows have the card alone.
                            ledger.expect(observation, kind, child["id"], identifier, required=required or not _inline_card(child))
                    parent["chat_catalogue_expected_children"] = {"complete": hosted_complete and valid, "items": manifest}
                    parent_item = CapturedChatItem("TEAMS_CHAT_MESSAGE", identifier, None, parent, None, from_source=True)
                    if ledger.record(observation, parent_item) and observation == 0:
                        parents.append(parent_item)
                    prepared.append((identifier, attachments, hosted, _hosted_marker(parent)))
                    stats.messages += 1
            finally:
                # Parent rows must already exist before any child upload/link;
                # interruption then leaves a readable partial message inventory.
                # Earlier pages' reused children ride along: one staging per page.
                batch = parents + pending[:]
                del pending[:]
                if batch:
                    began = time.monotonic()
                    await _stage(factory, keeper, batch)
                    stats.stage_s += time.monotonic() - began
            if before_children is not None and prepared:
                await before_children(prepared)
            for identifier, attachments, hosted, marker in prepared:
                for kind, values in (("CHAT_ATTACHMENT", attachments), ("CHAT_HOSTED_CONTENT", hosted)):
                    for child in values:
                        if kind == "CHAT_HOSTED_CONTENT" and observation == 0 and gone is None:
                            gone = await _known_unavailable(factory, scope)
                        recorded = (gone or {}).get((child["id"], identifier)) if kind == "CHAT_HOSTED_CONTENT" else None
                        if kind == "CHAT_ATTACHMENT" and _inline_card(child):
                            if observation == 0:
                                ledger.shape(child, "inline")
                            captured = CapturedChatItem(kind, child["id"], identifier, child, None, from_source=True)
                            if ledger.record(observation, captured) and observation == 0:
                                pending.append(captured)
                        elif ((observation and ledger.unavailable_in_first_pass(kind, child["id"], identifier))
                              or (recorded is not None and _hosted_view(child["id"]) == "video")):
                            # Pass 2 re-observes membership; bytes Microsoft could not serve in
                            # pass 1 (or in an earlier capture, for hosted content) are not fetched again.
                            evidence = ledger.first_pass_evidence(kind, child["id"], identifier) or recorded
                            ledger.unavailable(observation, kind, child["id"], identifier, evidence)
                            captured = _unavailable_child(kind, child, identifier, evidence)
                            if ledger.record(observation, captured) and observation == 0:
                                pending.append(captured)
                        else:
                            await pool.submit(capture_binary(kind, child, identifier, marker, recorded))
                        await flush(200)
            stats.pages += 1
            resource_progress.progress("chat messages")
            if advance is not None and page:
                frozen = frozen or None in created or bool(stats.unresolved)
                if not frozen and time.monotonic() >= advance_at:
                    # ponytail: drains the binary pool at each cursor move (every CHAT_RESUME_CHECKPOINT_S);
                    # track per-page tasks if that stall ever shows in chat throughput.
                    await pool.drain()
                    await flush()
                    frozen = bool(stats.unresolved)
                    # Only a save that moved the cursor waits out the interval: a resumed listing's first page
                    # can hold just the message at the cursor, and short turns would then never save again.
                    if not frozen and await advance(min(created).replace(microsecond=0) + timedelta(seconds=1)):
                        advance_at = time.monotonic() + float(os.getenv("CHAT_RESUME_CHECKPOINT_S", "60"))
            logger.info(
                "chat_capture_progress attempt_id=%s observation=%s pages=%s messages_observed=%s "
                "hosted_enumerations=%s duplicate_messages_skipped=%s verified_binary=%s unresolved=%s stage_s=%.1f hosted_reused=%s",
                keeper.lease.attempt_id, observation + 1, stats.pages, stats.messages,
                stats.hosted_lists, stats.duplicate_messages, stats.verified_binary, stats.unresolved, stats.stage_s, stats.hosted_reused)
        await pool.drain()
        await flush()
        stats.complete = True
    except _STOPS_CAPTURE:
        raise
    except Exception as exc:
        ledger.failure(observation, "message_enumeration", exc)
        stats.unresolved += 1
        # Children already started still land (as before, when they ran inline).
        await pool.drain()
        await flush()


def _second_pass_resume_enabled():
    """CHAT_CAPTURE_RESUME_SECOND_PASS (with CHAT_CAPTURE_RESUME): pass 2 keeps a cursor too. On by default:
    the 2026-12-04 probe confirmed the `createdDateTime lt` listing, and without it a pass 2 cut short by
    Teams cooldowns re-lists from the newest message every turn and never finishes. `false` is the kill switch."""
    return os.getenv("CHAT_CAPTURE_RESUME_SECOND_PASS", "true").strip().lower() in ("1", "true", "yes", "on")


def _single_pass_enabled():
    return os.getenv("CHAT_SINGLE_PASS_UNCHANGED", "true").strip().lower() not in ("0", "false", "no", "off")


async def _verified_state(factory, scope, fingerprint, observation_hash_version):
    async def find(session):
        return await session.scalar(select(ChatInventory.id).where(
            ChatInventory.tenant_id == scope.tenant_id, ChatInventory.chat_id == scope.chat_id,
            ChatInventory.authentication_context_sha256 == authentication_context_fingerprint(scope),
            ChatInventory.observation_hash_version == observation_hash_version,
            ChatInventory.membership_sha256 == fingerprint, ChatInventory.state == "COMPLETE").limit(1))
    return await run_catalogue_transaction(factory, find) is not None


async def _discard_attempt(session, lease, scope, reason):
    """Drop an unpublished attempt's snapshot links so a fresh attempt can stage the chat."""
    if await session.get(SnapshotChatInventory, (scope.snapshot_id, scope.chat_id)) is not None:
        raise catalogue.ChatCatalogueConflict("terminal inventory cannot restart")
    await catalogue.drop_attempt_links(session, scope.snapshot_id, lease.staged_inventory_id)
    attempt = await session.get(ChatCaptureAttempt, lease.attempt_id)
    attempt.state, attempt.failure_reason = "FAILED", reason


async def _rebuild_first_pass(factory, ledger, inventory_id):
    """An adopted capture's pass 1 spans several turns: all its staged rows are pass 1's observation,
    recorded as a live pass records them, so publish validates exactly what pass 2 is compared with.
    One streamed read of the chat's rows per adopted attempt, not per turn."""
    async def load(session):
        ledger.reset(0)
        unavailable = []
        rows = await session.stream_scalars(select(ChatItemVersion).join(ChatInventoryItem,
            ChatInventoryItem.version_id == ChatItemVersion.id).where(ChatInventoryItem.inventory_id == inventory_id)
            .execution_options(yield_per=1000))
        async for version in rows:
            item = catalogue._captured(version)
            ledger.record(0, item)
            if item.item_type in catalogue._MESSAGE_TYPES:
                for entry in (item.payload.get("chat_catalogue_expected_children") or {}).get("items") or ():
                    ledger.expect(0, entry["item_type"], entry["graph_id"], item.graph_id, required=entry["requires_content"])
            elif item.content is not None:
                ledger.expect(0, item.item_type, item.graph_id, item.parent_graph_id, required=True)
            elif item.payload.get(SOURCE_UNAVAILABLE_FIELD) is True:
                unavailable.append((item.item_type, item.graph_id, item.parent_graph_id,
                                    item.payload.get(SOURCE_EXCLUSION_FIELD)))
        for child in unavailable:
            ledger.unavailable(0, *child)
    await run_catalogue_transaction(factory, load)


async def _matches_staged(factory, ledger, inventory_id, rows):
    """Each (key, semantic) equals the staged row of that key: a pass 2 spread over several turns is
    proven against what pass 1 staged. One keyed read per 500 rows."""
    for start in range(0, len(rows), 500):
        batch = dict(rows[start:start + 500])

        async def load(session, keys=list(batch)):
            return (await session.execute(select(ChatInventoryItem.logical_key, ChatItemVersion)
                .join(ChatItemVersion, ChatItemVersion.id == ChatInventoryItem.version_id)
                .where(ChatInventoryItem.inventory_id == inventory_id, ChatInventoryItem.logical_key.in_(keys)))).all()
        staged = {key: observation_semantic(catalogue._captured(version), ledger.observation_hash_version)
                  for key, version in await run_catalogue_transaction(factory, load)}
        if staged != batch:
            return False
    return True


async def _staged_count(factory, inventory_id):
    async def count(session):
        return await session.scalar(select(func.count()).select_from(ChatInventoryItem)
                                    .where(ChatInventoryItem.inventory_id == inventory_id))
    return await run_catalogue_transaction(factory, count)


async def _first_pass_unavailable(factory, ledger, scope, inventory_id, prepared):
    """This page's children that pass 1 (an earlier turn) recorded unavailable, from their staged rows:
    a resumed pass 2 does not ask Microsoft again for bytes it could not serve."""
    children = {qualified_chat_item_key(scope.chat_id, kind, child["id"], identifier): (kind, child["id"], identifier)
                for identifier, attachments, hosted, _ in prepared
                for kind, values in (("CHAT_ATTACHMENT", attachments), ("CHAT_HOSTED_CONTENT", hosted)) for child in values}
    if not children:
        return

    async def find(session):
        return (await session.execute(select(ChatInventoryItem.logical_key, ChatItemVersion.payload)
            .join(ChatItemVersion, ChatItemVersion.id == ChatInventoryItem.version_id)
            .where(ChatInventoryItem.inventory_id == inventory_id, ChatInventoryItem.logical_key.in_(list(children)),
                   ChatItemVersion.object_id.is_(None)))).all()
    for key, payload in await run_catalogue_transaction(factory, find):
        if isinstance(payload, dict) and payload.get(SOURCE_UNAVAILABLE_FIELD) is True:
            ledger.expect(0, *children[key], required=False)
            ledger.unavailable(0, *children[key], payload.get(SOURCE_EXCLUSION_FIELD))


async def _restart(factory, keeper, scope):
    async def operation(session):
        await catalogue.renew_capture(session, lease=keeper.lease)
        await _discard_attempt(session, keeper.lease, scope, "source changed during bounded reconciliation")
    await run_catalogue_transaction(factory, operation)


SHARED_CAPTURE_BUSY = object()


def _recorded_filter(attempt):
    for entry in attempt.evidence_history or []:
        if isinstance(entry, dict) and "source_filter_sha256" in entry:
            return entry["source_filter_sha256"]
    return None


def _instant(value):
    """A comparable UTC text form of an aware datetime."""
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")


def _when(value):
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _observed_times(attempt):
    """(when the attempt's data was read from Microsoft, when the last full capture of it ran).
    A copy keeps the original reading time: changes after it must still be seen."""
    for entry in attempt.evidence_history or []:
        if isinstance(entry, dict) and entry.get("source_observed_at"):
            observed = _when(entry["source_observed_at"])
            return observed, _when(entry.get("full_observed_at")) or observed
    started = _when((attempt.evidence or {}).get("started_at")) if attempt.evidence else None
    return started, started


def _reconcile_due(chat_id, full, cursor, now):
    """Whether the chat's full check (CHAT_INCREMENTAL_RECONCILE_HOURS, default 168) is due: always while a
    sliced check is under way (``cursor``), else once the chat's own point in the period has passed since
    its last full check ``full`` (never later than one period). The point is a hash of the chat id, so all
    members agree and a user's chats no longer all come due in the same run."""
    period = float(os.getenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "168")) * 3600
    if cursor is not None or period <= 0:
        return True
    phase = int.from_bytes(hashlib.sha256(chat_id.encode()).digest()[:8], "big") / 2 ** 64 * period
    return (now.timestamp() + phase) // period > (full.timestamp() + phase) // period


def _sweep_state(attempt):
    """(cursor, start) of the attempt's sliced full check under way, from the same provenance entry as
    _observed_times; (None, None) when none is."""
    for entry in attempt.evidence_history or []:
        if isinstance(entry, dict) and entry.get("source_observed_at"):
            return _when(entry["reconcile_cursor"]) if entry.get("reconcile_cursor") else None, \
                _when(entry["reconcile_started_at"]) if entry.get("reconcile_started_at") else None
    return None, None


def _inventory_rows(inventory_id, *columns):
    """An inventory's rows as plain columns (no ORM identity map, nothing kept per row)."""
    return (select(ChatInventoryItem.logical_key, ChatItemVersion.item_type, ChatItemVersion.graph_id,
                   ChatItemVersion.parent_graph_id, *columns)
            .join(ChatItemVersion, ChatItemVersion.id == ChatInventoryItem.version_id)
            .where(ChatInventoryItem.inventory_id == inventory_id))


def _group(item):
    """A message's group is its own graph id; a child's is its parent message's (catalogue._GROUP)."""
    return item.graph_id if item.item_type in catalogue._MESSAGE_TYPES else item.parent_graph_id


def _inventory_page(inventory_id, after, messages):
    kind = ChatItemVersion.item_type.in_(catalogue._MESSAGE_TYPES)
    return (select(ChatInventoryItem.logical_key, ChatItemVersion).join(ChatItemVersion,
        ChatItemVersion.id == ChatInventoryItem.version_id).where(ChatInventoryItem.inventory_id == inventory_id,
        ChatInventoryItem.logical_key > after, kind if messages else ~kind).order_by(ChatInventoryItem.logical_key))


async def _hidden_messages(session_factory, inventory_id, exclude_message, folder_path) -> list:
    """Graph ids of ``inventory_id``'s messages ``exclude_message`` hides from this member, streamed:
    the donor's payloads are never all in memory (~8.8 KB per item)."""
    # ponytail: the hidden ids themselves are O(hidden messages) short strings; a visible-history
    # boundary (createdDateTime) pushed into SQL would make this O(1) memory if it ever matters.
    async def scan(session):
        hidden = []
        rows = await session.stream(_inventory_page(inventory_id, "", True).execution_options(yield_per=25))
        async for _, version in rows:
            if exclude_message({**catalogue._captured(version).payload, "_chat_folder_path": folder_path}):
                hidden.append(version.graph_id)
        return hidden
    return await run_catalogue_transaction(session_factory, scan)


async def _stage_copy(session_factory, holder, inventory_id, excluded) -> int:
    """Stage ``inventory_id``'s entries outside the ``excluded`` message groups, one page of 200 read and
    staged per transaction (messages first: a child's link needs its parent's staged row). Returns the
    number staged. ``holder.lease`` is renewed on every page."""
    excluded, staged = set(excluded), 0
    for messages in (True, False):
        after = ""
        while after is not None:
            async def page(session, after=after):
                holder.lease = await catalogue.renew_capture(session, lease=holder.lease)
                rows = (await session.execute(_inventory_page(inventory_id, after, messages).limit(200))).all()
                batch = [item for item in (catalogue._captured(version) for _, version in rows) if _group(item) not in excluded]
                if batch:
                    await catalogue.stage_versions(session, lease=holder.lease, items=batch)
                return (rows[-1][0] if len(rows) == 200 else None), len(batch)
            after, count = await run_catalogue_transaction(session_factory, page)
            staged += count

    async def held(session):
        return await session.get(ChatInventory, inventory_id) is not None
    # An inventory and its entries are deleted together: still there now, so every page read all of it.
    if not await run_catalogue_transaction(session_factory, held):
        raise catalogue.ChatCatalogueIntegrityError("copied inventory was deleted while it was staged")
    return staged


async def _publish_copy(*, scope, session_factory, inventory_id, folder_path, exclude_message, scope_filter_hash,
                        provenance, label, source_snapshot_id=None):
    """Publish this member's inventory from the already-captured inventory ``inventory_id`` (another
    member's capture or its own unchanged one), re-applying its visibility. The normal staging locks
    every object and rejects retired ones; the catalogue's own validation is checked before publishing.
    Any mismatch discards the attempt and returns None so the caller captures from Graph.
    ``source_snapshot_id``, a publication holding these items' rows, lets the database copy them instead
    of re-staging every row; staging (streamed, a page at a time) remains the fallback."""
    from shared.config import settings
    version = settings.CHAT_OBSERVATION_HASH_VERSION
    hidden = await _hidden_messages(session_factory, inventory_id, exclude_message, folder_path) if exclude_message else []
    started = datetime.now(timezone.utc)

    async def begin(session):
        lease = await catalogue.begin_capture(session, scope=scope, folder_path=folder_path,
                                              observation_hash_version=version)
        attempt = await session.get(ChatCaptureAttempt, lease.attempt_id)
        attempt.evidence_history = [*([{"source_filter_sha256": scope_filter_hash}] if scope_filter_hash is not None else []),
                                    provenance]
        return lease

    holder = SimpleNamespace(lease=await run_catalogue_transaction(session_factory, begin))
    try:
        copied = None
        if source_snapshot_id is not None:
            async def bulk(session):
                holder.lease = await catalogue.renew_capture(session, lease=holder.lease)
                return await catalogue.copy_versions(session, lease=holder.lease, inventory_id=inventory_id,
                    source_snapshot_id=source_snapshot_id, excluded_groups=hidden)
            copied = await run_catalogue_transaction(session_factory, bulk)
        # A database copy took exactly the donor's entries; a re-staged one must hold every item it staged.
        count = None if copied is not None else await _stage_copy(session_factory, holder, inventory_id, hidden)
    except catalogue.ChatCatalogueIntegrityError:
        return await _reject(scope, session_factory, holder.lease, label, provenance)
    return await _publish_staged(scope=scope, session_factory=session_factory, lease=holder.lease, count=count,
                                 started=started, label=label, provenance=provenance)


async def _reject(scope, session_factory, lease, label, provenance, verdict="rejected"):
    async def discard(session):
        await _discard_attempt(session, lease, scope, f"{label} {verdict}")
    await run_catalogue_transaction(session_factory, discard)
    logger.warning("%s_%s chat=%s provenance=%s", label, verdict, scope.chat_id, provenance)
    return None


async def _publish_staged(*, scope, session_factory, lease, count, started, label, provenance):
    """Publish a capture copied from published ones when the catalogue's single validation of the staged
    rows agrees (child coverage, required = durable content and, when given, ``count`` items); else
    discard it (None)."""
    async def finish(session):
        return await catalogue.publish_inventory(session, lease=lease, copy_evidence=(started, count))

    try:
        result = await run_catalogue_transaction(session_factory, finish)
    except catalogue.ChatCatalogueIntegrityError:
        result = None
    if result is None:
        return await _reject(scope, session_factory, lease, label, provenance)
    logger.info("%s attempt_id=%s chat=%s items=%s", label, lease.attempt_id, scope.chat_id, result.item_count)
    return result


async def derive_shared_chat(*, scope, session_factory, covers, folder_path=None,
                             exclude_message=None, scope_filter_hash=None):
    """Build this member's inventory from another member's COMPLETE capture of the chat whose
    data was read after this member's backup run started (a copy counts by its original read
    time), so a run of any length shares its captures and never borrows an earlier run's.

    Messages, hosted contents and files are read through app-level routes, so every member's
    capture of a chat sees the same source; only the visible-history boundary differs, and it
    is re-applied here. ``covers(principal_id, recorded_filter_hash)`` says whether that
    member's capture holds everything this member sees. Returns SHARED_CAPTURE_BUSY while a
    covering member is capturing the chat, None when there is no usable donor (the caller
    captures from Graph), else the published CaptureResult.
    """
    from shared.config import settings
    from shared.models import Job, Snapshot
    version = settings.CHAT_OBSERVATION_HASH_VERSION

    async def find(session):
        snapshot = await session.get(Snapshot, scope.snapshot_id)
        job = await session.get(Job, snapshot.job_id) if snapshot.job_id else None
        started = _when((job.created_at if job else None) or snapshot.started_at)
        now = await session.scalar(select(func.clock_timestamp()))
        rows = (await session.execute(select(ChatCaptureAttempt, ChatInventory).outerjoin(
            ChatInventory, ChatInventory.id == ChatCaptureAttempt.staged_inventory_id).where(
            ChatCaptureAttempt.tenant_id == scope.tenant_id, ChatCaptureAttempt.chat_id == scope.chat_id,
            ChatCaptureAttempt.principal_id != scope.principal_id,
            ChatCaptureAttempt.created_at >= started)
            .order_by(ChatCaptureAttempt.created_at.desc()))).all()
        busy = False
        for attempt, inventory in rows:
            if not covers(attempt.principal_id, _recorded_filter(attempt)):
                continue
            observed, full = _observed_times(attempt)
            if (attempt.state == "PUBLISHED" and inventory is not None and inventory.state == "COMPLETE"
                    and inventory.observation_hash_version == version and observed and observed >= started):
                return attempt, observed, full
            busy = busy or (attempt.state in catalogue._ACTIVE and attempt.expires_at > now)
        return SHARED_CAPTURE_BUSY if busy else None

    found = await run_catalogue_transaction(session_factory, find)
    if found is None or found is SHARED_CAPTURE_BUSY:
        return found
    donor, observed, full = found
    return await _publish_copy(scope=scope, session_factory=session_factory, inventory_id=donor.staged_inventory_id,
        folder_path=folder_path, exclude_message=exclude_message, scope_filter_hash=scope_filter_hash,
        label="chat_shared_capture_derived", source_snapshot_id=donor.snapshot_id, provenance={"derived_from_attempt": str(donor.id), "derived_from_principal": donor.principal_id,
                    "source_observed_at": observed.isoformat() if observed else None,
                    "full_observed_at": full.isoformat() if full else None, **_sweep_provenance(*_sweep_state(donor))})


async def _changes_already_read(session_factory, candidates) -> set:
    """``candidates``: chat id -> (inventory id, newest message change). The chats whose inventory already
    holds a message version modified exactly then. Callers ask only for changes made before that read
    started, inside the safety margin: nothing is newer, so that read saw the chat as it is now.
    Railway 2026-11-05 #8: an edit 4 minutes before a read re-read the 3,955-message chat next run."""
    if not candidates:
        return set()
    chats = list(candidates)

    async def find(session):
        return set((await session.scalars(text("""
            SELECT c.chat FROM unnest(CAST(:chats AS text[]), CAST(:inventories AS uuid[]), CAST(:changes AS timestamptz[]))
                AS c(chat, inventory, changed)
            WHERE EXISTS (SELECT 1 FROM chat_inventory_items ii JOIN chat_item_versions v ON v.id = ii.version_id
                WHERE ii.inventory_id = c.inventory AND v.item_type = ANY(CAST(:types AS text[]))
                  AND CASE WHEN v.payload::jsonb->>'lastModifiedDateTime' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T'
                           THEN (v.payload::jsonb->>'lastModifiedDateTime')::timestamptz END = c.changed)"""),
            {"chats": chats, "inventories": [str(candidates[c][0]) for c in chats],
             "changes": [candidates[c][1] for c in chats], "types": list(catalogue._MESSAGE_TYPES)})).all())
    return await run_catalogue_transaction(session_factory, find)


class AskAgain(NamedTuple):
    """The files recorded without bytes that this run asks for again."""
    links: bool = True   # recorded missing on their link alone by a build up to 731bba0e
    sites: tuple = ()    # recorded with a closed site (GraphSourceRefused.site) that answers again
    lost: bool = False   # stored, and their bytes proven lost since (chat_capture_storage.lost_content_known)

    def __bool__(self):
        return bool(self.links or self.sites or self.lost)


_HASH_LINK_DEBT = f"""
    SELECT DISTINCT ci.chat_id, v.parent_graph_id
      FROM chat_inventories ci
      CROSS JOIN LATERAL (
          SELECT id, logical_key, graph_id, parent_graph_id, payload FROM chat_item_versions
           WHERE tenant_id = ci.tenant_id AND chat_id = ci.chat_id AND item_type = 'CHAT_ATTACHMENT'
             AND object_id IS NULL OFFSET 0) v
      JOIN chat_inventory_items ii ON ii.inventory_id = ci.id AND ii.logical_key = v.logical_key AND ii.version_id = v.id
     WHERE ci.id IN ({{inventories}}) AND COALESCE((ci.evidence ->> 'unavailable_item_count')::bigint, 1) > 0
       AND v.payload ->> '{SOURCE_UNAVAILABLE_FIELD}' = 'true'
       AND v.payload -> '{SOURCE_EXCLUSION_FIELD}' -> 'asked_again' IS NULL
       AND (v.payload -> '{SOURCE_EXCLUSION_FIELD}' ->> 'site' = ANY(CAST(:sites AS text[])) OR :links
            AND (v.payload ->> 'contentUrl' LIKE '%#%'
                 OR v.graph_id ~* '^[0-9a-f]{{{{8}}}}(-[0-9a-f]{{{{4}}}}){{{{3}}}}-[0-9a-f]{{{{12}}}}$')
            AND COALESCE(v.payload -> '{SOURCE_EXCLUSION_FIELD}' ->> 'reason', 'not_found') IN ('not_found', 'not_listed')
            AND v.payload -> '{SOURCE_EXCLUSION_FIELD}' ->> 'link_readings' IS NULL)"""


# From the few lost objects through the primary and object-id indexes: nothing grows with the chats or their history.
_LOST_DEBT = """
    SELECT DISTINCT v.chat_id, v.parent_graph_id
      FROM chat_catalogue_pins p JOIN chat_item_versions v ON v.object_id = p.object_id
      JOIN chat_inventories ci ON ci.id IN ({inventories}) AND ci.tenant_id = v.tenant_id AND ci.chat_id = v.chat_id
      JOIN chat_inventory_items ii ON ii.inventory_id = ci.id AND ii.logical_key = v.logical_key AND ii.version_id = v.id
     WHERE p.owner_kind = 'lost'"""


async def hash_link_debt(session_factory, again, *, inventory_id=None, snapshot_id=None) -> dict:
    """{chat id: message ids} of files a build up to 731bba0e recorded missing on their link alone (cut at a raw "#",
    or never looked for by the file's own id), in one inventory or in every chat of a backup. Asked for again once:
    the new record has the bytes or link_readings. One index range per chat that has any file without bytes, and
    only until a run begun by this build completes (chat_hash_links). ``again``: also the files of closed sites that
    answer again (AskAgain.sites), whenever one does, and those whose stored bytes are lost (AskAgain.lost)."""
    chosen = ":id" if inventory_id else "SELECT inventory_id FROM snapshot_chat_inventories WHERE snapshot_id = :id"
    debt = {}

    async def find(session):
        known = {"id": inventory_id or snapshot_id}
        owed = (await session.execute(text(_HASH_LINK_DEBT.format(inventories=chosen)), {
            **known, "links": again.links, "sites": list(again.sites)})).all() if again.links or again.sites else []
        return owed + ((await session.execute(text(_LOST_DEBT.format(inventories=chosen)), known)).all() if again.lost else [])
    for chat_id, message_id in await run_catalogue_transaction(session_factory, find):
        debt.setdefault(chat_id, set()).add(message_id)
    return debt


async def closed_sites_answering(session_factory, source, prior_snapshot_id, run_key, tenant_id) -> tuple:
    """The sites the prior backup recorded files as closed with (source_exclusion_totals) that Microsoft serves again:
    unlocked, reactivated, access granted, or gone. One request per site, app and run, shared by the backups of every user read
    as that app: an administrator opens a Loop container for one app, not for the pool."""
    from shared.models import Snapshot
    async with session_factory() as session:
        extra = (await session.get(Snapshot, prior_snapshot_id)).extra_data or {}
    totals = ((extra.get("chat_catalogue_scopes") or {}).get("resource") or {}).get("source_exclusion_totals") or ()
    sites = sorted({entry["site"] for entry in totals if entry.get("site")})
    if not sites:
        return ()
    answers = await _shared_latest_changes(f"{run_key}|{getattr(source, '_initial_app', '')}", tenant_id, sites, source.site_opened)
    return tuple(site for site in sites if answers[site])


async def _hash_link_messages(session_factory, source, scope, inventory_id, again, known=()):
    """(messages holding such files, read one by one; ids Microsoft no longer has), or None: so many that
    reading the chat is cheaper. ``known``: messages the caller re-reads anyway."""
    debt = (await hash_link_debt(session_factory, again, inventory_id=inventory_id)).get(scope.chat_id, set()) - set(known)
    if len(debt) > 50:   # 1 request/s per message, as in _reconcile_slice
        return None
    found = {message_id: await source.get_message(scope.chat_id, message_id) for message_id in sorted(debt)}
    return ([{**message, "chatId": scope.chat_id} for message in found.values() if message is not None],
            {message_id for message_id, message in found.items() if message is None})


async def reuse_unchanged_chat(*, scope, graph_client, session_factory, folder_path=None,
                               exclude_message=None, scope_filter_hash=None, frozen=False, hash_links=False):
    """Incremental: a chat with no message modified since this member's last COMPLETE capture of
    the same scope reuses that capture instead of re-reading every page (one Graph request).

    Kill switch CHAT_INCREMENTAL_REUSE=false (on by default). A full capture still runs when the
    chat changed, when the scope (principal, permissions, visibility filter) differs, or when the
    last full capture is older than CHAT_INCREMENTAL_RECONCILE_HOURS (default 168: a daily SLA still reuses; weekly full read), which also
    covers changes a modification time may not reflect (e.g. linked-file edits). Returns None
    whenever the caller should capture from Graph. ``frozen``: the member's view no longer changes
    (a former member): that capture is reused whatever changed in the chat since. ``hash_links``: a
    capture with a file to ask for again (hash_link_debt) is left to reconcile_unchanged_chat.
    """
    if os.getenv("CHAT_INCREMENTAL_REUSE", "true").strip().lower() not in ("1", "true", "yes", "on"):
        return None
    from shared.config import settings
    version = settings.CHAT_OBSERVATION_HASH_VERSION
    overlap = timedelta(minutes=float(os.getenv("CHAT_INCREMENTAL_OVERLAP_MIN", "15")))
    found = await run_catalogue_transaction(session_factory, lambda session: _own_complete_capture(session, scope, version))
    if found is None:
        return None
    attempt, inventory = found
    observed, full = _observed_times(attempt)
    attempt_id, inventory_id, source_snapshot_id, source_evidence = attempt.id, inventory.id, attempt.snapshot_id, attempt.evidence
    if observed is None or full is None or (not frozen and _reconcile_due(
            scope.chat_id, full, _sweep_state(attempt)[0], datetime.now(timezone.utc))):
        return None
    if hash_links and await hash_link_debt(session_factory, hash_links, inventory_id=inventory_id):
        return None
    latest = None
    try:
        if not frozen:
            chat_trace.count("probes")
            async with _source(graph_client, scope.principal_id) as source:
                latest = await source.latest_message_change(scope.chat_id)
    except ChatGraphError as exc:
        logger.warning("chat_incremental_check_failed chat=%s status=%s", scope.chat_id, getattr(exc, "status_code", None))
        return None
    if latest is not None and latest > observed - overlap and not (
            latest <= observed and await _changes_already_read(session_factory, {scope.chat_id: (inventory_id, latest)})):
        chat_trace.probe_overruled(scope.chat_id, latest, observed, overlap)
        return None
    provenance = {"reused_unchanged_from_attempt": str(attempt_id), "source_observed_at": observed.isoformat(),
                  "full_observed_at": full.isoformat(), "latest_message_change": latest.isoformat() if latest else None}
    linked = await _link_unchanged(scope=scope, session_factory=session_factory, folder_path=folder_path,
        inventory_id=inventory_id, source_snapshot_id=source_snapshot_id, source_evidence=source_evidence,
        history=[*([{"source_filter_sha256": scope_filter_hash}] if scope_filter_hash is not None else []), provenance])
    if linked is not None:
        return linked
    return await _publish_copy(scope=scope, session_factory=session_factory, inventory_id=inventory_id, folder_path=folder_path,
        exclude_message=exclude_message, scope_filter_hash=scope_filter_hash, label="chat_incremental_reused",
        provenance=provenance)


async def _own_complete_capture(session, scope, version):
    """(attempt, inventory) of this member's newest COMPLETE capture of the same scope in another backup."""
    return (await session.execute(select(ChatCaptureAttempt, ChatInventory).join(
        ChatInventory, ChatInventory.id == ChatCaptureAttempt.staged_inventory_id).where(
        ChatCaptureAttempt.tenant_id == scope.tenant_id, ChatCaptureAttempt.chat_id == scope.chat_id,
        ChatCaptureAttempt.principal_id == scope.principal_id, ChatCaptureAttempt.state == "PUBLISHED",
        ChatCaptureAttempt.snapshot_id != scope.snapshot_id, ChatInventory.state == "COMPLETE",
        ChatInventory.authentication_context_sha256 == authentication_context_fingerprint(scope),
        ChatInventory.observation_hash_version == version)
        .order_by(ChatCaptureAttempt.created_at.desc()).limit(1))).first()


def _changed_only_enabled():
    return os.getenv("CHAT_CHANGED_ONLY_READ", "true").strip().lower() not in ("0", "false", "no", "off")


class _FeedMessages:
    """The source, except that the chat's messages are the delta feed's records (pages of 50):
    hosted contents and files of those messages go through the normal per-message capture."""

    def __init__(self, source, messages):
        self._source, self._messages = source, messages

    def __getattr__(self, name):
        return getattr(self._source, name)

    async def iter_message_pages(self, chat_id):
        for start in range(0, len(self._messages), 50):
            yield copy.deepcopy(self._messages[start:start + 50])


def _feed_messages(chat_id, records):
    """{message id: newest record} when every record is a plain message of this chat that a full read
    would list the same way; else (None, reason). Replies, system events (member changes...) and
    @removed tombstones cannot be placed: a full read decides what they mean."""
    from shared.chat_catalogue_entry import _graph_time
    newest = {}
    for record in records or ():
        if not isinstance(record, dict) or "@removed" in record:
            return None, "removed_record"
        identifier, modified = record.get("id"), _graph_time(record.get("lastModifiedDateTime"))
        if record.get("chatId") != chat_id or not isinstance(identifier, str) or not identifier or modified is None:
            return None, "unplaced_record"
        if record.get("replyToId") or record.get("messageType", "message") != "message":
            return None, "reply_or_system_event"
        if identifier not in newest or modified >= newest[identifier][0]:
            newest[identifier] = (modified, record)
    if not newest:
        return None, "no_feed_records"
    return newest, None


async def capture_changed_only(*, scope, source, records, since_snapshot_id, session_factory, storage,
                               folder_path=None, exclude_message=None, scope_filter_hash=None, hash_links=False):
    """A chat the delta feed reports changed, rebuilt from this member's COMPLETE capture published in
    ``since_snapshot_id`` (the backup whose run started the feed's cursor) with the feed's records
    (full chatMessage payloads) in place of the messages they name: only those messages' hosted
    contents and files are read, every other message keeps its captured version (a 1,369-message
    chat re-read ~28 pages for one edit). Kill switch CHAT_CHANGED_ONLY_READ=false.

    None (the caller reads the whole chat) on any doubt: records it cannot place, no prior capture
    there with the same scope/principal/authentication/observation version, the weekly
    CHAT_INCREMENTAL_RECONCILE_HOURS full check due without a sliced listing (CHAT_RECONCILE_SLICE_PAGES=0;
    otherwise one slice of it rides along, reconcile_unchanged_chat), the chat's own list of its changes
    refused, too long or with a row that cannot be placed, or a capture that does not verify complete."""
    def fallback(reason):
        logger.info("chat_changed_only_fallback chat=%s reason=%s", scope.chat_id, reason)
        return None
    if not _changed_only_enabled():
        return None
    if records is None:
        return fallback("feed_records_unavailable")
    newest, reason = _feed_messages(scope.chat_id, records)
    if newest is None:
        return fallback(reason)
    from shared.config import settings
    from shared.snapshot_reuse import items_snapshot_id
    version = settings.CHAT_OBSERVATION_HASH_VERSION

    async def find(session):
        snapshot = await items_snapshot_id(session, since_snapshot_id)
        return (await session.execute(select(ChatCaptureAttempt, ChatInventory)
            .join(ChatInventory, ChatInventory.id == ChatCaptureAttempt.staged_inventory_id)
            .join(SnapshotChatInventory, and_(SnapshotChatInventory.snapshot_id == ChatCaptureAttempt.snapshot_id,
                                              SnapshotChatInventory.capture_attempt_id == ChatCaptureAttempt.id))
            .where(ChatCaptureAttempt.snapshot_id == snapshot, ChatCaptureAttempt.chat_id == scope.chat_id,
                   ChatCaptureAttempt.state == "PUBLISHED", ChatInventory.state == "COMPLETE",
                   SnapshotChatInventory.coverage_status == "COMPLETE"))).first()

    found = await run_catalogue_transaction(session_factory, find) if since_snapshot_id else None
    if found is None:
        return fallback("no_prior_complete_capture")
    attempt, inventory = found
    observed, full = _observed_times(attempt)
    if (attempt.principal_id != scope.principal_id or inventory.observation_hash_version != version
            or inventory.authentication_context_sha256 != authentication_context_fingerprint(scope)
            or _recorded_filter(attempt) != scope_filter_hash):
        return fallback("scope_changed")
    cursor, cycle = _sweep_state(attempt)
    sweeping = observed is not None and full is not None and _reconcile_due(
        scope.chat_id, full, cursor, datetime.now(timezone.utc))
    if observed is None or full is None or (sweeping and not _sliceable(source)):
        return fallback("reconcile_due")
    checked_at = datetime.now(timezone.utc)
    # The feed resumed by its token never names an edit, delete or reaction of a message older than the feed
    # (measured 2026-12-22), and the user may keep chatting during the run: everything modified since this
    # capture was read comes from the chat's own list, newest first (one request per 50), instead of the whole
    # chat (Railway 2026-11-06: a ~4,000-message 1:1 was re-read page by page for 3+ minutes). Never more
    # pages than the chat itself has, 100 at most in memory.
    pages = int(os.getenv("CHAT_CHANGED_ONLY_GAP_PAGES", "4"))
    if pages <= 0 or not hasattr(source, "messages_modified_after"):
        return fallback("changes_not_listed")
    overlap = timedelta(minutes=float(os.getenv("CHAT_INCREMENTAL_OVERLAP_MIN", "15")))
    try:
        listed = await source.messages_modified_after(scope.chat_id, observed - overlap,
            max_pages=min(100, max(pages, (inventory.item_count or 0) // 50)))
    except ChatGraphError as exc:
        return fallback(f"changes_failed_{getattr(exc, 'status_code', None)}")
    if listed is None:
        return fallback("changes_too_many")
    from shared.chat_catalogue_entry import _graph_time
    for record in listed:   # as a full read lists them, system events (calls...) included
        identifier, modified = record.get("id"), _graph_time(record.get("lastModifiedDateTime"))
        if not isinstance(identifier, str) or not identifier or record.get("replyToId"):
            return fallback("unplaced_record")
        if identifier not in newest or modified >= newest[identifier][0]:
            newest[identifier] = (modified, record)

    label = "chat_changed_only_capture"
    records, removed = [record for _, record in newest.values()], set()
    if hash_links:
        try:
            owed = await _hash_link_messages(session_factory, source, scope, inventory.id, hash_links, newest)
        except ChatGraphError as exc:
            logger.info("chat_hash_link_postponed chat=%s status=%s", scope.chat_id, getattr(exc, "status_code", None))
            owed = [], set()   # still owed; the change itself is captured
        if owed is None:
            return fallback("hash_link_many")
        records, removed = [*records, *owed[0]], owed[1]
    if sweeping:
        # The full check is due: one slice of it rides along (_sweep), inside the capture budget.
        async with capture_budget():
            result, reason, reused = await _sweep(scope=scope, source=source, storage=storage,
                session_factory=session_factory, version=version, attempt=attempt, inventory=inventory, feed=records,
                provenance={"changed_only_from_attempt": str(attempt.id), "changed_messages": len(newest),
                            "source_observed_at": checked_at.isoformat()},
                full=full, cursor=cursor, cycle=cycle, checked_at=checked_at, folder_path=folder_path,
                exclude_message=exclude_message, scope_filter_hash=scope_filter_hash, label=label)
    else:
        result, reason, reused = await _rebuild(scope=scope, source=source, storage=storage,
            session_factory=session_factory, version=version, attempt=attempt, inventory=inventory,
            prior=(), records=records, removed=removed,   # prior is read only to link (the sweep)
            provenance={"changed_only_from_attempt": str(attempt.id), "changed_messages": len(newest),
                        "source_observed_at": checked_at.isoformat(), "full_observed_at": full.isoformat()},
            folder_path=folder_path, exclude_message=exclude_message, scope_filter_hash=scope_filter_hash, label=label)
    if result is None:
        return fallback(reason)
    deleted = sum(1 for _, record in newest.values() if record.get("deletedDateTime"))
    logger.info("chat_changed_only_capture chat=%s changed=%s deleted=%s reused=%s",
                scope.chat_id, len(newest) - deleted, deleted, reused)
    return result


_HOSTED_ID = re.compile(r"/hostedContents/([^/\"'<>\s\\]+)/\$value")
# Before Teams existed: a sweep from here holds the chat's whole history.
_EXPORT_EPOCH = datetime(2016, 1, 1, tzinfo=timezone.utc)


def export_fallback_enabled():
    return os.getenv("CHAT_EXPORT_FALLBACK_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")


def export_records(rows, after):
    """A chat's export rows as a full read would list them: one per message (the newest
    lastModifiedDateTime wins), newest created first; with ``after``, only those modified after it."""
    from shared.chat_catalogue_entry import _graph_time
    newest = {}
    for row in rows:
        modified = _graph_time(row.get("lastModifiedDateTime"))
        if modified is None or (after is not None and modified <= after):
            continue
        if row["id"] not in newest or modified >= newest[row["id"]][0]:
            newest[row["id"]] = (modified, row)
    return sorted((row for _, row in newest.values()), key=lambda row: row.get("createdDateTime") or "", reverse=True)


class _ExportMessages(_FeedMessages):
    """A refused chat's export rows. Its inline images (hostedContents) answer 403 like its messages: the ids
    a message names are kept as source-unavailable children, not a failed chat."""

    async def iter_hosted_contents(self, chat_id, message_id):
        try:
            listed = [item async for item in self._source.iter_hosted_contents(chat_id, message_id)]
        except ChatGraphError as exc:
            if exc.status_code not in (403, 404, 410):
                raise
            message = next((m for m in self._messages if m.get("id") == message_id), {})
            listed = [{"id": hcid} for hcid in dict.fromkeys(_HOSTED_ID.findall(json.dumps(message)))]
        for item in listed:
            yield item

    @asynccontextmanager
    async def open_hosted(self, chat_id, message_id, hcid):
        try:
            async with self._source.open_hosted(chat_id, message_id, hcid) as opened:
                yield opened
        except ChatGraphError as exc:
            if exc.status_code == 403:
                exc.code = EXTERNAL_TENANT_FILE   # content of a conversation Microsoft refuses us: unavailable
            raise


async def capture_from_export(**kwargs) -> tuple[dict, set]:
    """_capture_from_export holding the turn: once begun, a sweep or capture handed back mid-way starts over
    from nothing next turn (26k rows on a throttled tenant never fit one turn), so provider deferrals are
    slept out in place (provider_hold_turn_scope, bounded by GRAPH_MAX_CUMULATIVE_WAIT_SECONDS)."""
    from shared.provider_runtime import provider_hold_turn_scope
    async with provider_hold_turn_scope():
        return await _capture_from_export(**kwargs)


async def _capture_from_export(*, scopes, source, session_factory, storage, folders, filters, swept=None,
                               window=None) -> tuple[dict, set]:
    """({chat id: result}, ids of chats with no prior capture whose whole-history sweep held no rows) for chats
    whose direct read Microsoft refused (403), from ONE sweep of the principal's Teams export (getAllMessages,
    shared by all of them). A chat this member captured COMPLETE before takes
    only the rows modified since that read (less CHAT_INCREMENTAL_OVERLAP_MIN) in place of those messages and
    keeps every other one: the export keeps deleted messages ~21 days, so absence is never deletion. Without
    a prior capture the whole history is swept. A chat without rows is left out of the results; with no prior
    capture it is in the second set (the sweep, _EXPORT_EPOCH..now, finished: an error raises).
    ``swept``: {chat id: time} for chats without a capture whose earlier sweep up to that time was empty:
    only what changed since is swept (the caller decides when the whole history is due again).
    ``window`` (a dict) receives this sweep's since/until."""
    from shared.config import settings
    version = settings.CHAT_OBSERVATION_HASH_VERSION
    overlap = timedelta(minutes=float(os.getenv("CHAT_INCREMENTAL_OVERLAP_MIN", "15")))
    priors = {}
    for cid, scope in scopes.items():
        found = await run_catalogue_transaction(session_factory,
            lambda session, scope=scope: _own_complete_capture(session, scope, version))
        observed = _observed_times(found[0])[0] if found else None
        priors[cid] = (found, observed - overlap if observed else (swept or {}).get(cid))
    # A chat with neither a capture nor an earlier empty sweep sweeps the user's whole export (pages grow with history).
    until = datetime.now(timezone.utc)
    since = min(after or _EXPORT_EPOCH for _, after in priors.values())
    began = time.monotonic()
    rows = await source.export_messages(since, until, set(scopes))
    if window is not None:
        window.update(since=since, until=until, s=round(time.monotonic() - began, 1),
                      rows=sum(len(v) for v in rows.values()), chats=len(scopes))
    results, empty = {}, set()
    for cid, scope in scopes.items():
        (found, after), (exclude, filter_hash) = priors[cid], filters[cid]
        records = export_records(rows.get(cid) or (), after)
        provenance = {"source": "export_fallback", "export_rows": len(records),
                      "source_observed_at": until.isoformat(), "full_observed_at": until.isoformat()}
        history = [*([{"source_filter_sha256": filter_hash}] if filter_hash is not None else []), provenance]
        if found and not records:
            attempt, inventory = found
            result = await _link_unchanged(scope=scope, session_factory=session_factory, folder_path=folders[cid],
                inventory_id=inventory.id, source_snapshot_id=attempt.snapshot_id, source_evidence=attempt.evidence,
                history=history) or await _publish_copy(scope=scope, session_factory=session_factory,
                inventory_id=inventory.id, folder_path=folders[cid], exclude_message=exclude,
                scope_filter_hash=filter_hash, label="chat_export_fallback_reused", provenance=provenance)
        elif records:
            result, reason, _ = await _rebuild(scope=scope, source=_ExportMessages(source, records), storage=storage,
                session_factory=session_factory, version=version, attempt=found[0] if found else None,
                inventory=found[1] if found else None, prior=(), records=records, removed=set(),
                provenance=provenance, folder_path=folders[cid], exclude_message=exclude,
                scope_filter_hash=filter_hash, label="chat_export_fallback")
            if result is None:
                logger.warning("chat_export_fallback_failed chat=%s reason=%s", cid, reason)
        else:
            result = None
            empty.add(cid)
        logger.info("chat_export_fallback chat=%s rows=%s prior=%s outcome=%s", cid, len(records),
                    bool(found), result.outcome if result else None)
        if result is not None:
            results[cid] = result
    return results, empty


def _sliceable(source):
    return int(os.getenv("CHAT_RECONCILE_SLICE_PAGES", "100")) > 0 and hasattr(source, "message_slice")


async def _prior_rows(session_factory, inventory_id, *, created=False):
    """A COMPLETE inventory's rows as narrow columns (no payloads), with each message's createdDateTime
    when ``created`` (that reads every payload: json is detoasted and parsed, O(chat); see _sweep)."""
    columns = [ChatInventoryItem.version_id]
    if created:
        columns.append(ChatItemVersion.payload["createdDateTime"].as_string().label("created"))

    async def load(session):
        return (await session.execute(_inventory_rows(inventory_id, *columns))).all()
    return await run_catalogue_transaction(session_factory, load)


def _sweep_provenance(cursor, cycle):
    return {"reconcile_cursor": cursor.isoformat() if cursor else None,
            "reconcile_started_at": cycle.isoformat() if cursor and cycle else None}


async def _rebuild(*, scope, source, storage, session_factory, version, attempt, inventory, prior, records, removed,
                   provenance, folder_path, exclude_message, scope_filter_hash, label, link=False):
    """Publish this member's chat as its COMPLETE ``inventory`` (published by ``attempt``; ``prior``: its
    rows, _prior_rows) with ``records`` (full chatMessage payloads) re-read in place of the messages they
    name and the ``removed`` messages dropped: only those messages' hosted contents and files are read,
    every other row is copied inside the database. ``link``: when what was re-read equals the prior rows
    and nothing was removed, the inventory itself is published (nothing copied or re-hashed).
    (result, None, rows reused) or (None, reason, None): the caller then reads the whole chat."""
    from shared.provider_runtime import ProviderTurnDeferred
    replaced = {record["id"] for record in records} | removed
    mine = lambda row: (row.graph_id if row.item_type in catalogue._MESSAGE_TYPES else row.parent_graph_id) in replaced
    started = datetime.now(timezone.utc)

    async def begin(session):
        lease = await catalogue.begin_capture(session, scope=scope, folder_path=folder_path, observation_hash_version=version)
        record = await session.get(ChatCaptureAttempt, lease.attempt_id)
        record.evidence_history = [*([{"source_filter_sha256": scope_filter_hash}] if scope_filter_hash is not None else []),
                                   provenance]
        return lease
    keeper = _CaptureLeaseKeeper(session_factory, await run_catalogue_transaction(session_factory, begin))
    renewer = asyncio.create_task(keeper.run())
    try:
        with ChatObservationLedger(scope, observation_hash_version=version) as ledger:
            stats = await _observe(scope=scope, keeper=keeper, factory=session_factory, storage=storage,
                source=_FeedMessages(source, records), ledger=ledger,
                observation=0, exclude_message=exclude_message, folder_path=folder_path)
        if not stats.complete or stats.unresolved:
            await _reject(scope, session_factory, keeper.lease, label, provenance)
            return None, "changed_messages_incomplete", None
        if link and not removed:
            async def staged(session):
                return set((await session.execute(select(ChatInventoryItem.logical_key, ChatInventoryItem.version_id)
                    .where(ChatInventoryItem.inventory_id == keeper.lease.staged_inventory_id))).all())
            if await run_catalogue_transaction(session_factory, staged) == {(r.logical_key, r.version_id) for r in prior if mine(r)}:
                result = await _link_staged(scope=scope, session_factory=session_factory, keeper=keeper,
                                            attempt=attempt, inventory=inventory)
                if result is not None:
                    logger.info("%s_linked attempt_id=%s chat=%s items=%s", label, keeper.lease.attempt_id,
                                scope.chat_id, result.item_count)
                    return result, None, len(prior)
                # The earlier publication no longer holds the rows: copy them as for a change.
        # Every other message and its children: selected and copied inside the database.
        async def bulk(session):
            keeper.lease = await catalogue.renew_capture(session, lease=keeper.lease)
            return await catalogue.copy_versions(session, lease=keeper.lease, inventory_id=inventory.id,
                                                 source_snapshot_id=attempt.snapshot_id, excluded_groups=sorted(replaced))
        # ponytail: copies all S unchanged rows per changed run (storage grows with runs x chat size under
        # 10-year retention); the ceiling is delta inventories (parent pointer + tombstones), open scale item.
        # No ``attempt``: ``records`` are the whole chat (capture_from_export without a prior capture).
        reused = 0 if attempt is None else await run_catalogue_transaction(session_factory, bulk)
        if reused is None:
            keeper.check()
            reused = await _stage_copy(session_factory, keeper, inventory.id, replaced)
        keeper.check()
        result = await _publish_staged(scope=scope, session_factory=session_factory, lease=keeper.lease, count=None,
                                       started=started, label=label, provenance=provenance)
    except (asyncio.CancelledError, ProviderTurnDeferred):
        # A capture deadline, a handed-back turn or shutdown: free the fence (bounded) so a later attempt can start.
        # "interrupted", not "rejected": the next turn retries it (only a rejection waits for the next backup).
        with suppress(Exception, asyncio.CancelledError):
            await run_bounded(_reject(scope, session_factory, keeper.lease, label, provenance, "interrupted"),
                              timeout_s=10)
        raise
    except catalogue.ChatCatalogueConflict:
        raise
    except Exception as exc:
        # Source movement, a staging integrity refusal, a Graph error: the full read decides.
        with suppress(Exception):
            await _reject(scope, session_factory, keeper.lease, label, provenance)
        return None, f"capture_failed_{type(exc).__name__}", None
    finally:
        renewer.cancel()
        with suppress(asyncio.CancelledError):
            await renewer
    if result is None:
        return None, "verification_rejected", None
    return result, None, reused


async def _link_staged(*, scope, session_factory, keeper, attempt, inventory):
    """Publish ``inventory`` (published by ``attempt``) for this capture after all, dropping what it staged."""
    # ponytail: like reuse_unchanged_chat's link this still copies the chat's S snapshot rows in SQL
    # (compacted away at finish when the run has an overlay), every due run of a chat mid-sweep: per cycle
    # S x ceil(P/N) rows (see _sweep); the ceiling is a per-chat overlay link (with delta inventories).
    now = datetime.now(timezone.utc).isoformat()

    async def link(session):
        keeper.lease = await catalogue.renew_capture(session, lease=keeper.lease)
        staged = exists(select(ChatInventoryItem.logical_key).where(
            ChatInventoryItem.inventory_id == keeper.lease.staged_inventory_id,
            ChatInventoryItem.logical_key == SnapshotItem.external_id,
            ChatInventoryItem.version_id == SnapshotItem.chat_version_id))
        await session.execute(delete(SnapshotItem).where(SnapshotItem.snapshot_id == scope.snapshot_id, staged))
        result = await catalogue.publish_unchanged_inventory(session, lease=keeper.lease, inventory_id=inventory.id,
            source_snapshot_id=attempt.snapshot_id, evidence={**(attempt.evidence or {}), "started_at": now, "finished_at": now},
            history=[])
        if result is None:
            # Roll the dropped links back: the staged rows stay usable.
            raise catalogue.ChatCatalogueIntegrityError("earlier publication no longer holds the inventory")
        return result
    try:
        return await run_catalogue_transaction(session_factory, link) if attempt.evidence else None
    except catalogue.ChatCatalogueIntegrityError:
        return None


async def _reconcile_slice(scope, source, prior, cursor):
    """One slice of the rolling full check: (records to re-read, messages removed, next cursor: None when
    the listing ended), or a fallback reason. Its window is [next cursor, cursor) in whole seconds: every
    message created in it was listed (newest first). A prior message of the window the listing left out
    is asked for alone: 404 drops it, a message is re-read, any other answer falls back."""
    from shared.chat_catalogue_entry import _graph_time
    listed, ended = await source.message_slice(scope.chat_id, cursor, max_pages=int(os.getenv("CHAT_RECONCILE_SLICE_PAGES", "100")))
    times = [_graph_time(message.get("createdDateTime")) for message in listed]
    if None in times:
        return "slice_unplaced_message"
    lower = None if ended or not listed else min(times).replace(microsecond=0) + timedelta(seconds=1)
    if not ended and (lower is None or (cursor is not None and lower >= cursor)):
        return "slice_no_progress"
    inside = lambda when: (lower is None or when >= lower) and (cursor is None or when < cursor)
    records = {message["id"]: message for message, when in zip(listed, times) if inside(when)}
    missing = []
    for row in prior:
        if row.item_type not in catalogue._MESSAGE_TYPES or row.graph_id in records:
            continue
        when = _graph_time(row.created)
        if when is None:
            return "prior_unplaced_message"
        if inside(when):
            missing.append(row)
    if len(missing) > 50:
        # A listing this far off (or a mass deletion) is for the full read, not 1 request/s per message.
        return "slice_many_missing"
    removed = set()
    for row in missing:
        found = await source.get_message(scope.chat_id, row.graph_id)
        if found is None:
            removed.add(row.graph_id)
        elif found.get("id") != row.graph_id or found.get("chatId", scope.chat_id) != scope.chat_id:
            return "slice_message_mismatch"
        else:
            records[row.graph_id] = {**found, "chatId": scope.chat_id}
    return list(records.values()), removed, lower


async def _sweep(*, scope, source, storage, session_factory, version, attempt, inventory, feed, provenance, full, cursor,
                 cycle, checked_at, folder_path, exclude_message, scope_filter_hash, label):
    """The due full check, one slice per run instead of every page: the slice's window (_reconcile_slice) is
    re-read with ``feed`` (records of messages the feed changed; for one message the newer record wins)
    and the rest is kept from ``inventory`` (_rebuild; linked when nothing changed). The cursor rides in
    the provenance; when the listing ends the cycle's start becomes the last full check. Graph per run is
    the slice's pages plus its files, whatever the chat's size; a chat of P pages is fully checked every
    ceil(P / CHAT_RECONCILE_SLICE_PAGES) due runs. (result, None, reused) or (None, reason, None)."""
    # ponytail: the DATABASE side is still O(chat) per due run: _prior_rows parses every message payload
    # (json, detoasted) for createdDateTime, and the publish copies the chat's S snapshot rows (quiet window,
    # _link_staged) or S inventory + snapshot rows (changed window, _rebuild). A chat of P pages stays due
    # ceil(P/N) runs in a row, so a cycle costs ~S*P/N rows: quadratic in chat size (TM's biggest chat at 10x:
    # ~75 due runs a cycle, i.e. always mid-sweep). Upgrade path: delta inventories (parent pointer + window
    # rows, the CHATPATH3 item) with a per-chat overlay link, and message created time in an indexed column.
    # Knob: CHAT_RECONCILE_SLICE_PAGES (bigger = fewer due runs a cycle, more Graph a run; 0 = whole read).
    from shared.chat_catalogue_entry import _graph_time
    prior = await _prior_rows(session_factory, inventory.id, created=True)
    try:
        sliced = await _reconcile_slice(scope, source, prior, cursor)
    except Exception as exc:
        # A listing or lookup that fails: the full read decides.
        sliced = f"slice_failed_{type(exc).__name__}_{getattr(exc, 'status_code', None)}"
    if isinstance(sliced, str):
        return None, sliced, None
    window, removed, following = sliced
    records = {record["id"]: record for record in window}
    for record in feed or ():
        mine = records.get(record["id"])
        if mine is None or (_graph_time(record.get("lastModifiedDateTime")) or checked_at) >= (
                _graph_time(mine.get("lastModifiedDateTime")) or checked_at):
            records[record["id"]] = record
    start = cycle if cursor is not None and cycle is not None else checked_at
    provenance = {**provenance, "reconcile_window": len(window), "reconcile_removed": len(removed),
                  "full_observed_at": (full if following is not None else start).isoformat(),
                  **_sweep_provenance(following, start)}
    result, reason, reused = await _rebuild(scope=scope, source=source, storage=storage, session_factory=session_factory,
        version=version, attempt=attempt, inventory=inventory, prior=prior, records=list(records.values()),
        removed=removed, provenance=provenance, folder_path=folder_path, exclude_message=exclude_message,
        scope_filter_hash=scope_filter_hash, label=label, link=not feed)
    logger.info("chat_reconcile_slice chat=%s window=%s removed=%s ended=%s published=%s reason=%s",
                scope.chat_id, len(window), len(removed), following is None, result is not None, reason)
    return result, reason, reused


async def reconcile_unchanged_chat(*, scope, source, storage, session_factory, folder_path=None,
                                   exclude_message=None, scope_filter_hash=None, hash_links=False, frozen=False):
    """The due full check of a chat that shows no change (reuse_unchanged_chat declines a due chat): one
    slice of at most CHAT_RECONCILE_SLICE_PAGES pages (default 100; 0 reads the whole chat as before) of
    the rolling check (_sweep), from this member's last COMPLETE capture of the same scope, inside the
    capture budget. Same kill switch and one-request change check as reuse_unchanged_chat. None (the
    caller reads the whole chat) when the check is not due, the chat changed, or on any doubt.
    ``hash_links``: the messages of files to ask for again (hash_link_debt) are re-read, due or not;
    ``frozen`` (a former member, see reuse_unchanged_chat): only those, whatever changed in the chat since."""
    if os.getenv("CHAT_INCREMENTAL_REUSE", "true").strip().lower() not in ("1", "true", "yes", "on") or not _sliceable(source):
        return None
    from shared.config import settings
    version = settings.CHAT_OBSERVATION_HASH_VERSION
    overlap = timedelta(minutes=float(os.getenv("CHAT_INCREMENTAL_OVERLAP_MIN", "15")))
    found = await run_catalogue_transaction(session_factory, lambda session: _own_complete_capture(session, scope, version))
    if found is None:
        return None
    attempt, inventory = found
    observed, full = _observed_times(attempt)
    cursor, cycle = _sweep_state(attempt)
    checked_at = datetime.now(timezone.utc)
    if observed is None or full is None or _recorded_filter(attempt) != scope_filter_hash:
        return None
    due = not frozen and _reconcile_due(scope.chat_id, full, cursor, checked_at)
    if not due and not (hash_links and await hash_link_debt(session_factory, hash_links, inventory_id=inventory.id)):
        return None
    try:
        latest = None if frozen else await source.latest_message_change(scope.chat_id)
    except ChatGraphError:
        return None
    if latest is not None and latest > observed - overlap and not (
            latest <= observed and await _changes_already_read(session_factory, {scope.chat_id: (inventory.id, latest)})):
        return None
    provenance = {"reconciled_from_attempt": str(attempt.id), "source_observed_at": observed.isoformat(),
                  "latest_message_change": latest.isoformat() if latest else None}
    async with capture_budget():
        # What the chat already has stands when asking again fails: its files stay owed, its status stays COMPLETE.
        stands = functools.partial(reuse_unchanged_chat, scope=scope, graph_client=source, session_factory=session_factory,
            folder_path=folder_path, exclude_message=exclude_message, scope_filter_hash=scope_filter_hash, frozen=frozen)
        try:
            owed = await _hash_link_messages(session_factory, source, scope, inventory.id, hash_links) if hash_links else ([], set())
        except ChatGraphError as exc:
            logger.info("chat_hash_link_postponed chat=%s status=%s", scope.chat_id, getattr(exc, "status_code", None))
            if not due:
                return await stands()
            owed = [], set()
        if owed is None or (frozen and owed[1]):
            return None   # a former member keeps what they have, also when the message or the chat is gone
        if due:
            result, reason, _ = await _sweep(scope=scope, source=source, storage=storage, session_factory=session_factory,
                version=version, attempt=attempt, inventory=inventory, feed=owed[0], provenance=provenance,
                full=full, cursor=cursor, cycle=cycle, checked_at=checked_at, folder_path=folder_path,
                exclude_message=exclude_message, scope_filter_hash=scope_filter_hash, label="chat_reconcile_capture")
        else:
            result, reason, _ = await _rebuild(scope=scope, source=source, storage=storage, session_factory=session_factory,
                version=version, attempt=attempt, inventory=inventory, prior=(), records=owed[0], removed=owed[1],
                provenance={**provenance, **_sweep_provenance(cursor, cycle), "full_observed_at": full.isoformat(),
                            "hash_link_messages": len(owed[0])},
                folder_path=folder_path, exclude_message=exclude_message, scope_filter_hash=scope_filter_hash,
                label="chat_hash_link_capture")
            if result is None:
                logger.info("chat_hash_link_postponed chat=%s reason=%s", scope.chat_id, reason)
                return await stands()
    if result is None:
        logger.info("chat_reconcile_fallback chat=%s reason=%s", scope.chat_id, reason)
    return result


_PROBE_TTL_S = 6 * 3600   # one key per chat per run; outlives any run


def _probe_key(run_key: str, tenant_id: str, chat_id: str) -> str:
    return "chat:probe:" + hashlib.sha256(f"{run_key}|{tenant_id}|{chat_id}".encode()).hexdigest()[:32]


async def _shared_latest_changes(run_key, tenant_id, chat_ids, probe) -> dict:
    """Newest message change per chat (None: no messages, False: the check failed), checked once per
    chat per run for every member and worker through the shared Redis. Teams allows 1 request/s per
    chat, so a group chat with hundreds of members must not be checked once per member. A new run
    checks again; a failed check is never shared; without Redis each member checks."""
    from shared.graph_rate_limiter import graph_rate_limiter
    keys = {cid: _probe_key(str(run_key), str(tenant_id), cid) for cid in chat_ids}
    redis, cached = None, {}
    try:
        redis = await graph_rate_limiter.redis()
        if redis is not None and keys:
            cached = {cid: v for cid, v in zip(keys, await redis.mget(list(keys.values()))) if v is not None}
    except Exception as exc:
        logger.warning("chat_probe_share_unavailable error=%s", type(exc).__name__)
        redis, cached = None, {}
    found = {cid: None if v == "none" else datetime.fromisoformat(v) for cid, v in cached.items()}
    missing = [cid for cid in chat_ids if cid not in found]
    slots = asyncio.Semaphore(8)

    async def check(chat_id):
        async with slots:
            try:
                return await probe(chat_id)
            except ChatGraphError:
                return False
    found.update(zip(missing, await asyncio.gather(*(check(cid) for cid in missing))))
    chat_trace.count("probes", len(missing))
    chat_trace.count("probes_shared", len(cached))
    fresh = {keys[cid]: "none" if found[cid] is None else found[cid].isoformat()
             for cid in missing if found[cid] is not False}
    if redis is not None and fresh:
        try:
            async with redis.pipeline(transaction=False) as pipe:
                for key, value in fresh.items():
                    pipe.set(key, value, ex=_PROBE_TTL_S, nx=True)
                await pipe.execute()
        except Exception as exc:
            logger.warning("chat_probe_share_unavailable error=%s", type(exc).__name__)
    logger.info("chat_probe_shared checked=%s reused=%s", len(missing), len(cached))
    return found


async def _sweep_changed_chats(changed_since, principal_id, now, overlap, observed_times):
    """Chats changed since the earliest reading (minus the overlap and CHAT_ALLMESSAGES_SWEEP_MARGIN_MIN),
    or None: no sweep, or it failed and every chat takes its own check."""
    if changed_since is None:
        return None
    since = min(observed_times) - overlap - timedelta(minutes=float(os.getenv("CHAT_ALLMESSAGES_SWEEP_MARGIN_MIN", "10")))
    changed, pages, messages, failed = None, 0, 0, False
    try:
        changed, pages, messages = await changed_since(since, now)
    except Exception as exc:
        failed = type(exc).__name__
    logger.info("chat_allmessages_sweep user=%s since=%s pages=%s msgs=%s changed_chats=%s fallback=%s",
                principal_id, since.isoformat(), pages, messages, len(changed) if changed is not None else None, failed)
    return changed


async def link_unchanged_chats(*, scopes, folders, filter_hashes, session_factory, source_snapshot_id,
                               latest_change, whole_snapshot=False, external_chats=None, changed_since=None) -> set:
    """Publish, in one step, every chat of ``scopes`` that the principal's delta feed showed unchanged
    since ``source_snapshot_id`` (whose run started the feed's cursor) from its COMPLETE publication
    there. Same scope, observation version, weekly full-read deadline and one-request change check
    (``latest_change``) as reuse_unchanged_chat: the feed alone missed an edit of a 13-hour-old group
    message (Railway 2026-11-05). Chats that do not qualify are left for the per-chat path. Returns
    the chat ids published. The change check of each chat is shared by every member of the run
    (_shared_latest_changes). ``whole_snapshot``: ``scopes`` are every chat of this backup; when all of
    them link and match the source backup exactly, the backup points at it instead (_point_at_source).
    ``changed_since(since, until)``: one per-user sweep naming the chats with a message modified since the
    earliest reading of these chats. Positive hints are checked first. Silence never proves coverage."""
    if not scopes:
        return set()
    from shared.snapshot_reuse import items_snapshot_id
    source_snapshot_id = await run_catalogue_transaction(session_factory,
        lambda session: items_snapshot_id(session, source_snapshot_id))
    from shared.config import settings
    version = settings.CHAT_OBSERVATION_HASH_VERSION
    overlap = timedelta(minutes=float(os.getenv("CHAT_INCREMENTAL_OVERLAP_MIN", "15")))

    async def find(session):
        return (await session.execute(select(ChatCaptureAttempt, ChatInventory)
            .join(ChatInventory, ChatInventory.id == ChatCaptureAttempt.staged_inventory_id)
            .join(SnapshotChatInventory, and_(SnapshotChatInventory.snapshot_id == ChatCaptureAttempt.snapshot_id,
                                              SnapshotChatInventory.capture_attempt_id == ChatCaptureAttempt.id))
            .where(ChatCaptureAttempt.snapshot_id == source_snapshot_id, ChatCaptureAttempt.chat_id == any_(bindparam(None, list(scopes), type_=ARRAY(Text))),
                   ChatCaptureAttempt.state == "PUBLISHED", ChatInventory.state == "COMPLETE",
                   ChatInventory.observation_hash_version == version,
                   SnapshotChatInventory.coverage_status == "COMPLETE"))).all()
    from shared.models import Snapshot
    any_scope = next(iter(scopes.values()))

    async def run_of(session):
        return await session.scalar(select(Snapshot.job_id).where(Snapshot.id == any_scope.snapshot_id))
    now = datetime.now(timezone.utc)
    eligible = []
    for attempt, inventory in await run_catalogue_transaction(session_factory, find):
        scope = scopes[attempt.chat_id]
        observed, full = _observed_times(attempt)
        if (attempt.principal_id != scope.principal_id or not attempt.evidence or observed is None or full is None
                or _reconcile_due(attempt.chat_id, full, _sweep_state(attempt)[0], now)
                or inventory.authentication_context_sha256 != authentication_context_fingerprint(scope)):
            continue
        eligible.append((attempt, inventory, observed, full))

    run_key = await run_catalogue_transaction(session_factory, run_of) or any_scope.snapshot_id
    to_check = [attempt.chat_id for attempt, *_ in eligible]
    swept = await _sweep_changed_chats(changed_since, any_scope.principal_id, now, overlap,
                                       [observed for _, _, observed, _ in eligible]) if eligible else None
    if swept:
        to_check.sort(key=lambda cid: cid not in swept)
    latest = await _shared_latest_changes(run_key, any_scope.tenant_id, to_check, latest_change)
    already_read = await _changes_already_read(session_factory, {
        attempt.chat_id: (inventory.id, latest[attempt.chat_id]) for attempt, inventory, observed, _ in eligible
        if latest[attempt.chat_id] and observed - overlap < latest[attempt.chat_id] <= observed})
    links = {}
    for attempt, inventory, observed, full in eligible:
        changed_at = latest[attempt.chat_id]
        if changed_at is False or (changed_at is not None and changed_at > observed - overlap
                                   and attempt.chat_id not in already_read):
            if changed_at:
                chat_trace.probe_overruled(attempt.chat_id, changed_at, observed, overlap)
            continue
        provenance = {"reused_unchanged_from_attempt": str(attempt.id), "source_observed_at": observed.isoformat(),
                      "full_observed_at": full.isoformat(), "delta_unchanged_since_snapshot": str(source_snapshot_id),
                      "latest_message_change": changed_at.isoformat() if changed_at else None}
        recorded = filter_hashes.get(attempt.chat_id)
        links[attempt.chat_id] = (inventory.id, {**attempt.evidence, "started_at": now.isoformat(), "finished_at": now.isoformat()},
                                  [*([{"source_filter_sha256": recorded}] if recorded is not None else []), provenance])

    if whole_snapshot and links and len(links) == len(scopes) and os.getenv(
            "CHAT_UNCHANGED_REUSE_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off"):
        async def point(session):
            return await _point_at_source(session, scopes=scopes, links=links, folders=folders,
                                          source_snapshot_id=source_snapshot_id, external_chats=external_chats or set())
        try:
            pointed = await catalogue.run_chat_publication(session_factory, point, "chat_link_source")
        except catalogue.ChatPublicationSlow:
            pointed = False   # rolled back: link the chats instead
        if pointed:
            logger.info("chat_unchanged_backup_reused snapshot=%s source=%s chats=%s",
                        next(iter(scopes.values())).snapshot_id, source_snapshot_id, len(scopes))
            return set(scopes)
    linked = await _publish_links(scopes=scopes, links=links, folders=folders, session_factory=session_factory,
        source_snapshot_id=source_snapshot_id, rows={attempt.chat_id: inventory.item_count
                                                     for attempt, inventory, *_ in eligible})
    logger.info("chat_delta_bulk_linked chats=%s eligible=%s checked_changed=%s candidates=%s",
                len(linked), len(links), len(eligible) - len(links), len(scopes))
    return linked


def _link_chunks(links, rows):
    """``links`` in transactions of at most CHAT_LINK_CHUNK_ROWS copied rows (one larger chat alone) and 500 chats."""
    limit = max(1, int(float(os.getenv("CHAT_LINK_CHUNK_ROWS", "50000"))))
    chunk, size = {}, 0
    for cid, link in links.items():
        if chunk and (size + rows.get(cid, 0) > limit or len(chunk) >= 500):
            yield chunk
            chunk, size = {}, 0
        chunk[cid], size = link, size + rows.get(cid, 0)
    if chunk:
        yield chunk


async def _publish_links(*, scopes, links, folders, session_factory, source_snapshot_id, rows) -> set:
    """Publish ``links`` (chat id -> inventory, evidence, history): first as one overlay of the source's base
    (no rows copied, O(chats) writes), else copied in transactions of bounded rows, each committed and logged
    (run_chat_publication reports progress after each). A retry continues: publish_unchanged_inventories skips
    chats this snapshot already holds. A statement past its bound (ChatPublicationSlow) stops linking; the chats
    left take the per-chat path, one small transaction each, so they complete instead of retrying the bulk
    statement. A busy lock (ChatPublicationBusy) defers the turn; committed chunks stay published."""
    if not links:
        return set()
    snapshot_id = next(iter(scopes.values())).snapshot_id
    linked, pending, started = set(), dict(links), time.monotonic()

    def publish(chunk, only):
        async def run(session):
            return await catalogue.publish_unchanged_inventories(session, scopes=scopes, links=chunk, folders=folders,
                                                                 source_snapshot_id=source_snapshot_id, only=only)
        return run
    try:
        if catalogue.chat_overlay_enabled():
            try:
                built = await catalogue.run_chat_publication(session_factory, publish(pending, "overlay"),
                                                             "chat_link_overlay")
            except catalogue.ChatPublicationSlow:
                built = None   # rolled back: copy in bounded transactions
            logger.info("chat_link_overlay snapshot=%s chats=%s built=%s elapsed_ms=%d", snapshot_id, len(pending),
                        built is not None, (time.monotonic() - started) * 1000)
            if built is not None:
                return built
        for number, chunk in enumerate(_link_chunks(pending, rows), 1):
            began = time.monotonic()
            try:
                linked |= await catalogue.run_chat_publication(session_factory, publish(chunk, "copy"), "chat_link_copy")
            except catalogue.ChatPublicationSlow:
                logger.warning("chat_link_fallback snapshot=%s phase=copy sqlstate=57014 linked=%s left=%s",
                               snapshot_id, len(linked), len(set(links) - linked))
                return linked
            logger.info("chat_link_chunk snapshot=%s chunk=%s chats=%s rows=%s linked=%s of=%s elapsed_ms=%d",
                        snapshot_id, number, len(chunk), sum(rows.get(cid, 0) for cid in chunk), len(linked),
                        len(links), (time.monotonic() - began) * 1000)
    except catalogue.ChatCatalogueWorkLeaseMoved:
        raise   # busy or ownership moved: the turn defers; committed chunks stay published
    except (catalogue.ChatCatalogueIntegrityError, catalogue.ChatCatalogueConflict) as exc:
        logger.warning("chat_delta_bulk_link_rejected chats=%s reason=%s", len(links) - len(linked), exc)
    return linked


async def _point_at_source(session, *, scopes, links, folders, source_snapshot_id, external_chats):
    """Point this backup at ``source_snapshot_id`` when it would be an exact copy: the source is a
    COMPLETED chat backup holding exactly these chats, each with the inventory being linked and the same
    folder, the same chats hosted in other tenants, and this backup holds nothing yet. Every unchanged
    incremental copied each chat's rows (203,780 rows for 10 users per run)."""
    from shared.models import Snapshot, SnapshotStatus
    from shared.snapshot_reuse import point_at
    first = next(iter(scopes.values()))
    parents = await catalogue._lock_scope(session, first)
    await catalogue._eligible(session, first, parents)
    source = await session.get(Snapshot, source_snapshot_id)
    record = ((source.extra_data or {}).get("chat_catalogue_scopes") or {}).get("resource") or {} if source else {}
    if (source is None or source.status != SnapshotStatus.COMPLETED or source.resource_id != first.resource_id
            or (source.extra_data or {}).get("chat_inventory_format") != 1 or (source.extra_data or {}).get("cancelled_at")
            or not record.get("complete") or set(record.get("external_tenant_chats") or ()) != set(external_chats)):
        return False
    held = {row.chat_id: (row.inventory_id, row.folder_path) for row in (await session.execute(
        select(SnapshotChatInventory.chat_id, SnapshotChatInventory.inventory_id, ChatCaptureAttempt.folder_path)
        .join(ChatCaptureAttempt, ChatCaptureAttempt.id == SnapshotChatInventory.capture_attempt_id)
        .where(SnapshotChatInventory.snapshot_id == source_snapshot_id))).all()}
    if held != {cid: (links[cid][0], folders.get(cid)) for cid in scopes}:
        return False
    if await session.scalar(select(func.count()).select_from(SnapshotChatInventory)
                            .where(SnapshotChatInventory.snapshot_id == first.snapshot_id)):
        return False
    return await point_at(session, target_snapshot_id=first.snapshot_id, prior_snapshot_id=source_snapshot_id,
                          marker="chat_reused_prior")


async def _link_unchanged(*, scope, session_factory, folder_path, inventory_id, source_snapshot_id, source_evidence, history):
    """Publish an unchanged chat by linking its COMPLETE inventory (catalogue.publish_unchanged_inventory).
    None when that is not possible; the caller then re-stages the items."""
    from shared.config import settings
    if not source_evidence or source_snapshot_id is None:
        return None
    version = settings.CHAT_OBSERVATION_HASH_VERSION

    async def begin(session):
        return await catalogue.begin_capture(session, scope=scope, folder_path=folder_path,
                                             observation_hash_version=version)
    lease = await run_catalogue_transaction(session_factory, begin)
    now = datetime.now(timezone.utc).isoformat()
    evidence = {**source_evidence, "started_at": now, "finished_at": now}

    async def link(session):
        return await catalogue.publish_unchanged_inventory(session, lease=lease, inventory_id=inventory_id,
            source_snapshot_id=source_snapshot_id, evidence=evidence, history=history)
    try:
        result = await run_catalogue_transaction(session_factory, link)
    except catalogue.ChatCatalogueIntegrityError:
        result = None
    if result is None:
        async def discard(session):
            await _discard_attempt(session, lease, scope, "chat_incremental_linked rejected")
        await run_catalogue_transaction(session_factory, discard)
        return None
    logger.info("chat_incremental_linked attempt_id=%s chat=%s items=%s", lease.attempt_id, scope.chat_id, result.item_count)
    return result


@asynccontextmanager
async def _source(client, principal_id):
    if isinstance(client, StrictChatGraphSource):
        if client.principal_id != principal_id:
            raise ValueError("source principal differs from capture scope")
        yield client
    else:
        async with pinned_chat_source(client, principal_id=principal_id) as opened:
            yield opened


_CAPTURE_SLOTS = WeakKeyDictionary()


async def _refetch_changed_files(*, scope, keeper, factory, storage, source, ledger, observation_hash_version) -> bool:
    """Only file attachments differ between the passes (a file edited while the chat was read): fetch
    those files again instead of the whole chat (Railway 2026-11-05: one .xlsx edit re-read a
    3,955-message chat, 12.5 min). True only when every re-fetch matches what pass 2 saw."""
    changed = ledger.changed_files()
    if not changed or any(_inline_card(payload) for _, _, _, payload, _ in changed):
        return False
    try:
        for key, graph_id, parent_id, payload, seen in changed:
            await _remove_staged_item(factory, keeper, scope, key)
            with chat_trace.reference(scope.snapshot_id, scope.chat_id, parent_id, graph_id, payload.get("contentUrl")):
                captured = await _binary(scope=scope, keeper=keeper, factory=factory, storage=storage, source_client=source,
                    item_type="CHAT_ATTACHMENT", graph_id=graph_id, parent_id=parent_id, payload=payload, stage=True)
            semantic = observation_semantic(captured, observation_hash_version)
            if semantic != seen:
                return False
            ledger.adopt(key, semantic)
    except _STOPS_CAPTURE:
        raise
    except Exception as exc:
        logger.warning("chat_file_refetch_failed attempt_id=%s chat=%s error=%s", keeper.lease.attempt_id, scope.chat_id, type(exc).__name__)
        return False
    logger.info("chat_file_movement_refetched attempt_id=%s chat=%s files=%s", keeper.lease.attempt_id, scope.chat_id, len(changed))
    return ledger.fingerprint(0) == ledger.fingerprint(1)


@asynccontextmanager
async def capture_budget():
    """What reading a chat's pages runs inside: the capture deadline, one of CHAT_CAPTURE_CONCURRENCY
    capture slots and the provider live-wait scope. An exhausted deadline raises ProviderBudgetExhausted."""
    from shared.provider_runtime import provider_live_wait_scope, current_unit, ProviderBudgetExhausted
    loop = asyncio.get_running_loop()
    if loop not in _CAPTURE_SLOTS:
        capacity = int(os.getenv('CHAT_CAPTURE_CONCURRENCY', '8'))
        if not 1 <= capacity <= 64:
            raise ValueError('chat capture concurrency must be between 1 and 64')
        _CAPTURE_SLOTS[loop] = asyncio.Semaphore(capacity)
    unit, deadline = current_unit(), None
    try:
        # The budget starts once a slot is held: time queued behind other chats is not this chat's.
        async with _CAPTURE_SLOTS[loop]:
            # Without a provider unit (PROVIDER_WORK_ENABLED=false) the chat gets one budget per run;
            # a fixed 1,800 s cut TM's 361 MB chat off every cycle (finding D).
            remaining = (max(0, (unit.deadline_at - datetime.now(timezone.utc)).total_seconds()) if unit
                         else float(os.getenv('CHAT_CAPTURE_DEADLINE_S', '7200')))
            deadline = asyncio.timeout(remaining)
            async with deadline, provider_live_wait_scope(remaining=None if unit else remaining):
                if unit:
                    unit.timer = deadline
                try:
                    yield
                finally:
                    if unit:
                        unit.timer = None
    except TimeoutError:
        if deadline is None or not deadline.expired():
            raise
        raise ProviderBudgetExhausted('chat capture original deadline exhausted') from None


async def capture_chat_inventory(*, scope, graph_client, storage, session_factory,
                                 folder_path=None, exclude_message=None, scope_filter_hash=None) -> CaptureResult:
    """Bound open chat ledgers and preserve their iterators across local waits."""
    async with capture_budget():
        return await _capture_chat_inventory(scope=scope, graph_client=graph_client, storage=storage,
            session_factory=session_factory, folder_path=folder_path,
            exclude_message=exclude_message, scope_filter_hash=scope_filter_hash)


async def _capture_chat_inventory(*, scope, graph_client, storage, session_factory,
                                 folder_path=None, exclude_message=None, scope_filter_hash=None) -> CaptureResult:
    """Capture one target's observed chat coverage, with two bounded reconciliations."""
    from shared.config import settings
    observation_version = settings.CHAT_OBSERVATION_HASH_VERSION
    from shared.provider_runtime import current_unit, current_execution, ProviderTurnDeferred, checkpoint_unit
    unit = current_unit()
    started = unit.created_at if unit else datetime.now(timezone.utc)
    if exclude_message is not None and not scope_filter_hash:
        raise ValueError("source exclusions require a stable configured filter hash")
    # Resume (finding D[6]): pass 1 records a createdDateTime cursor in the chat's provider unit; a later
    # turn re-fences the same attempt and lists only older messages. Pass 2 is a full listing compared
    # with every staged row, or (CHAT_CAPTURE_RESUME_SECOND_PASS) keeps a cursor too and proves each
    # item and the total against the staged rows. Messages created after the unit began belong to the
    # next backup (evidence started_at is the unit's start), so a capture spread over many turns is
    # not restarted by every new message.
    resume = catalogue.resume_enabled() and unit is not None
    second_resume = resume and _second_pass_resume_enabled()
    saved = ((unit.checkpoint or {}).get("chat_resume") or {}) if resume else {}
    cutoff = started if resume else None
    async with _source(graph_client, scope.principal_id) as source:
        if effective_capture_scope_hash(source.permission_scope_hash, scope_filter_hash) != scope.permission_scope_hash:
            raise ValueError("capture scope differs from pinned source configuration")
        for retry in range(unit.reconciliations if unit else 0, 3):
            async def begin(session, saved=saved):
                if saved.get("v") == 1:
                    lease = await catalogue.resume_capture(session, scope=scope, attempt_id=UUID(saved["attempt"]),
                        observation_hash_version=observation_version)
                    if lease is not None:
                        return lease, True
                lease = await catalogue.begin_capture(session, scope=scope, folder_path=folder_path,
                    observation_hash_version=observation_version)
                if scope_filter_hash is not None:
                    attempt = await session.get(ChatCaptureAttempt, lease.attempt_id)
                    attempt.evidence_history = [{"source_filter_sha256": scope_filter_hash}]
                return lease, False
            lease, adopted = await run_catalogue_transaction(session_factory, begin)
            resumed = saved if adopted else {}
            saved = {}
            keeper = _CaptureLeaseKeeper(session_factory, lease)
            renewer = asyncio.create_task(keeper.run())
            pass_two = resumed.get("pass") == 1
            # Part B: a pass 2 that began in an earlier turn is proven against the staged rows themselves.
            verify = pass_two and second_resume
            cursor = [datetime.fromisoformat(resumed["before"]) if resumed.get("before") and not pass_two else None]
            second_cursor = {"before": datetime.fromisoformat(resumed["before"]) if verify and resumed.get("before") else None,
                             "base": int(resumed.get("matched") or 0) if verify else 0, "checked": 0, "equal": True}
            second_cursor["matched"] = second_cursor["base"]

            async def save(state):
                try:
                    await checkpoint_unit(state="PENDING", extend=True, checkpoint={"chat_resume": {
                        "v": 1, "attempt": str(keeper.lease.attempt_id), **state}})
                except Exception as exc:
                    # The cursor only lags: the next turn re-lists from the last saved one.
                    logger.warning("chat_resume_checkpoint_failed attempt_id=%s error=%s", keeper.lease.attempt_id, type(exc).__name__)

            async def advance(boundary):
                if cursor[0] is None or boundary < cursor[0]:
                    cursor[0] = boundary
                    await save({"pass": 0, "before": boundary.isoformat()})
                    return True
                return False

            async def checked():
                """Every pass-2 item so far equals its staged row."""
                rows = ledger.unchecked(1, second_cursor["checked"])
                if rows and second_cursor["equal"]:
                    second_cursor["equal"] = await _matches_staged(session_factory, ledger, lease.staged_inventory_id,
                                                                   [(key, semantic) for _, key, semantic in rows])
                    second_cursor["checked"] = rows[-1][0]
                return second_cursor["equal"]

            async def advance_second(boundary):
                # matched: the items of messages created at or after the cursor, each equal to its staged
                # row. This turn lists only older messages, so earlier turns' count carries over.
                # Cursors only move back and every message at or after one is already recorded, so each
                # move adds the items of [new cursor, old cursor) to the running count.
                if (second_cursor["before"] is None or boundary < second_cursor["before"]) and await checked():
                    second_cursor["matched"] += ledger.count_from(1, boundary, second_cursor["before"])
                    second_cursor["before"] = boundary
                    await save({"pass": 1, "before": boundary.isoformat(), "matched": second_cursor["matched"]})
                    return True
                return False
            try:
                with ChatObservationLedger(scope, observation_hash_version=lease.observation_hash_version) as ledger:
                    first, second = _Pass(), _Pass()
                    movement, movement_reason = False, "observation fingerprints differ"
                    try:
                        if pass_two:
                            first = _Pass(complete=True)   # pass 1 finished in an earlier turn
                        else:
                            first = await _observe(scope=scope, keeper=keeper, factory=session_factory, storage=storage,
                                source=source, ledger=ledger, observation=0, exclude_message=exclude_message,
                                folder_path=folder_path, before=cursor[0] if adopted else None, cutoff=cutoff,
                                advance=advance if resume else None)
                        if adopted and not verify:
                            await _rebuild_first_pass(session_factory, ledger, keeper.lease.staged_inventory_id)
                        if resume and first.complete and not first.unresolved and not pass_two:
                            await save({"pass": 1})
                        if not first.complete:
                            pass   # pass 1 did not finish: the attempt cannot verify, a second listing is wasted
                        elif (not verify and first.complete and not first.unresolved and _single_pass_enabled() and
                                await _verified_state(session_factory, scope, ledger.fingerprint(0), lease.observation_hash_version)):
                            # Pass 1 reproduced a state two passes already verified COMPLETE:
                            # that is a consistent observation, so the second listing is skipped.
                            ledger.mirror(0, 1)
                            second = _Pass(complete=True, pages=first.pages, messages=first.messages)
                            logger.info("chat_single_pass_reuse attempt_id=%s chat=%s messages=%s",
                                        lease.attempt_id, scope.chat_id, first.messages)
                        else:
                            second = await _observe(scope=scope, keeper=keeper, factory=session_factory, storage=storage,
                                source=source, ledger=ledger, observation=1, exclude_message=exclude_message,
                                folder_path=folder_path, cutoff=cutoff, before=second_cursor["before"],
                                advance=advance_second if second_resume else None,
                                before_children=(lambda prepared: _first_pass_unavailable(session_factory, ledger, scope,
                                    lease.staged_inventory_id, prepared)) if verify else None)
                        if verify:
                            # Every pass-2 item equals its staged row, and those of earlier turns (matched)
                            # plus this turn's are as many as the staged rows: the two sets are equal.
                            settled = second.complete and not second.unresolved
                            proven = settled and await checked() and (second_cursor["base"] + ledger.item_count(1)
                                == await _staged_count(session_factory, lease.staged_inventory_id))
                            movement = settled and not proven
                            if movement:
                                movement_reason = "resumed second pass differs from the staged rows"
                            else:
                                await _rebuild_first_pass(session_factory, ledger, lease.staged_inventory_id)
                                if proven:
                                    ledger.mirror(0, 1)
                        else:
                            movement = (first.complete and second.complete and not first.unresolved and not second.unresolved and
                                        ledger.fingerprint(0) != ledger.fingerprint(1))
                        if movement and not verify:
                            movement = not await _refetch_changed_files(scope=scope, keeper=keeper, factory=session_factory,
                                storage=storage, source=source, ledger=ledger, observation_hash_version=lease.observation_hash_version)
                    except (ChatSourceMovement, catalogue.ChatStagedVersionChanged) as exc:
                        # A resumed attempt re-reads messages it staged in an earlier turn: a new version is movement.
                        if not isinstance(exc, ChatSourceMovement) and not adopted:
                            raise
                        movement, first.conflicts, movement_reason = True, 1, str(exc)
                    if movement:
                        mismatch = {**ledger.difference_details(), "movement_reason": movement_reason}
                        logger.warning("chat_source_movement snapshot=%s attempt_id=%s chat=%s retry=%s reason=%s only_first=%s only_second=%s changed=%s",
                                       scope.snapshot_id, lease.attempt_id, scope.chat_id, retry, movement_reason,
                                       mismatch.get("only_first"), mismatch.get("only_second"), mismatch.get("changed"))
                        async def save_mismatch(session, mismatch=mismatch):
                            attempt, _ = await catalogue._attempt(session, keeper.lease)
                            attempt.evidence_history = [*(attempt.evidence_history or []), {"observation_mismatch": mismatch}]
                        await run_catalogue_transaction(session_factory, save_mismatch)
                    if movement and retry < 2:
                        await _restart(session_factory, keeper, scope)
                        await checkpoint_unit(state="PENDING", reconciliations=1, checkpoint={} if resume else None)
                        continue
                    evidence = CaptureEvidence(first.complete, second.complete,
                        ledger.fingerprint(0), ledger.fingerprint(1), first.conflicts + int(movement),
                        ledger.required_count(0), ledger.durable_count(0),
                        first.unresolved + second.unresolved, started, datetime.now(timezone.utc),
                        observation_hash_version=lease.observation_hash_version)
                    keeper.check()
                    failure_details = ledger.failure_details()
                    # Durable diagnostics (TM 2026-12-22: worker logs rotate): every failure grouped, and the
                    # attachment classes of the read (the working links of a chat with failing ones).
                    diagnostics = {**({"capture_errors": failure_details, "capture_error_groups": ledger.failure_summary()}
                                      if failure_details else {}),
                                   **({"attachment_shapes": shapes} if (shapes := ledger.attachment_shapes()) else {})}
                    async def finish(session):
                        await catalogue.record_capture_evidence(session, lease=keeper.lease, evidence=evidence)
                        if diagnostics:
                            attempt = await session.get(ChatCaptureAttempt, keeper.lease.attempt_id)
                            attempt.evidence_history = [*(attempt.evidence_history or []), diagnostics]
                        return await catalogue.publish_inventory(session, lease=keeper.lease)
                    return await run_catalogue_transaction(session_factory, finish)
            except ProviderTurnDeferred as deferred:
                execution = current_execution()
                due = deferred.next_eligible_at

                async def suspend(session):
                    await catalogue.suspend_capture(session, lease=keeper.lease, claim=execution.claim,
                        unit_key=unit.key, next_eligible_at=due)
                await run_catalogue_transaction(session_factory, suspend)
                raise
            except asyncio.CancelledError:
                execution = current_execution()
                if execution is not None and unit is not None:
                    async def suspend_cancelled(session):
                        due = execution.deferred.next_eligible_at if execution.deferred else datetime.now(timezone.utc)
                        await catalogue.suspend_capture(session, lease=keeper.lease, claim=execution.claim,
                            unit_key=unit.key, next_eligible_at=due)
                    # Bound DB cleanup and preserve the first cancellation on repeated shutdown signals.
                    with suppress(Exception, asyncio.CancelledError):
                        await run_bounded(run_catalogue_transaction(session_factory, suspend_cancelled), timeout_s=10)
                    raise
                async def abort(session):
                    await catalogue.abort_capture(session, lease=keeper.lease, reason="capture cancelled before verification")
                with suppress(Exception, asyncio.CancelledError):
                    await run_bounded(run_catalogue_transaction(session_factory, abort), timeout_s=10)
                raise
            finally:
                renewer.cancel()
                with suppress(asyncio.CancelledError):
                    await renewer
    raise RuntimeError("bounded chat reconciliation exhausted")
