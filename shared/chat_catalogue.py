"""Fenced chat catalogue transactions; callers own sessions and commits.

Lock order is shared job/snapshot/resource eligibility, exclusive attempt and
inventory, then object UUID. Different chats can stage under the same job.
These functions perform database work only. Source enumeration, upload receipts,
read pins and physical deletion belong to their respective adapters/lifecycles.

Before staging a parent, capture persists ``chat_catalogue_expected_children``
in its payload: ``{"complete": true, "items": [{"item_type": "CHAT_ATTACHMENT"
| "CHAT_HOSTED_CONTENT", "graph_id": "raw-id", "requires_content": true}]}``.
The complete manifest includes explicit empty enumeration; native attachments
and hostedContents metadata are also checked. This internal field is not public
Graph data and is removed from detached DTOs.
"""
from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import os
import time
from types import SimpleNamespace
from uuid import UUID, uuid4

from sqlalchemy import Text, and_, any_, bindparam, case, cast, delete, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID as PGUUID, insert
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from shared import chat_trace
from shared.database import _EFFECTIVE_ITEMS
from shared.chat_catalogue_identity import (
    EXCLUSION_EXAMPLES, EXCLUSION_LABEL, SOURCE_EXCLUSION_FIELD, SOURCE_UNAVAILABLE_FIELD,
    CaptureEvidence, CaptureLease, CaptureResult, CapturedChatItem, InventoryDigest,
    ChatCaptureScope, ChatContentDescriptor, StageResult,
    _digest, _payload, authentication_context_fingerprint,
    canonical_payload_sha256, canonical_version_fingerprint, metadata_only_attachment,
    qualified_chat_item_key, observation_semantic, validate_observation_hash_version,
)
from shared.models import (
    ChatBlobObject, ChatCaptureAttempt, ChatInventory, ChatInventoryItem,
    ChatItemVersion, Job, JobStatus, Resource, ResourceType, Snapshot, SnapshotChatInventory,
    SnapshotItem, SnapshotPartition, SnapshotStatus,
)


logger = logging.getLogger(__name__)


class ChatCatalogueConflict(RuntimeError):
    """Capture no longer owns an eligible snapshot/chat fence."""


class ChatCatalogueWorkLeaseMoved(ChatCatalogueConflict):
    """Caller lost ownership; it must not settle a replacement worker's run."""


class ChatPublicationBusy(ChatCatalogueWorkLeaseMoved):
    """The provider must yield its turn without settling this unpublished snapshot."""


class ChatPublicationSlow(ChatPublicationBusy):
    """A publication statement passed CHAT_PUBLICATION_STATEMENT_TIMEOUT_S (57014) and rolled back. Callers
    with a smaller path take it; anywhere else it defers the turn like a busy lock."""


def _publication_bound_ms() -> int:
    return max(1, int(_env_float("CHAT_PUBLICATION_STATEMENT_TIMEOUT_S", 120.0) * 1000))


async def run_chat_publication(session_factory, operation, phase):
    """Bound lock waits (5 s) and each statement (CHAT_PUBLICATION_STATEMENT_TIMEOUT_S, default 120 s) of a
    bulk publication. Callers keep each transaction to a bounded number of rows; the statement bound turns a
    plan gone wrong into a counted retry or a fallback, never a silent hour (customer stall 2026-12-16). No JIT:
    these are index probes under a large estimate, and compiling them took 0.5 s of a 0.6 s copy of 4,000 rows
    (more on a busy server, inside the bound)."""
    from shared import resource_progress
    from shared.db_retry import first_db_sqlstate, run_catalogue_transaction
    from shared.provider_work import current_claim

    claim = current_claim()
    if claim is None:
        return await run_catalogue_transaction(session_factory, operation)
    bound = f"{_publication_bound_ms()}ms"

    async def publish(session):
        # Transaction-local, preserving a stricter operator setting. Never apply to Graph I/O.
        await session.execute(text("""
            SELECT CASE WHEN current_setting('lock_timeout')::interval NOT BETWEEN
                             interval '1 millisecond' AND interval '5 seconds'
                        THEN set_config('lock_timeout', '5s', true) END,
                   CASE WHEN current_setting('statement_timeout')::interval NOT BETWEEN
                             interval '1 millisecond' AND CAST(CAST(:bound AS text) AS interval)
                        THEN set_config('statement_timeout', CAST(:bound AS text), true) END,
                   set_config('jit', 'off', true)
        """), {"bound": bound})
        return await operation(session)

    started = time.monotonic()
    resource_progress.progress(step=phase)
    try:
        return await run_catalogue_transaction(session_factory, publish)
    except SQLAlchemyError as exc:
        state = first_db_sqlstate(exc)
        if state not in ("55P03", "57014"):
            raise
        # Transaction has rolled back. Never log bound values, URLs or the driver exception.
        logger.warning("chat_db_busy snapshot=%s phase=%s sqlstate=%s elapsed_ms=%d",
                       claim.snapshot_id, phase, state, (time.monotonic() - started) * 1000)
        if state == "57014":
            raise ChatPublicationSlow(f"{phase} statement exceeded {bound} (57014)") from exc
        raise ChatPublicationBusy(f"{phase} lock unavailable (55P03)") from exc
    finally:
        resource_progress.progress(step=phase)


class ChatCatalogueIntegrityError(RuntimeError):
    """Persisted catalogue, source evidence or physical links disagree."""


class ChatStagedVersionChanged(ChatCatalogueIntegrityError):
    """A key this attempt already staged came back as another version (the source moved)."""


RESUMABLE = "resumable"


def resume_enabled() -> bool:
    """CHAT_CAPTURE_RESUME: a suspended chat capture keeps its staged rows and the next turn continues
    it. On by default since a real-tenant probe (2026-12-04, 135/135 checks) showed `createdDateTime lt` lists
    exactly the same messages in order. `false` is the kill switch."""
    return os.getenv("CHAT_CAPTURE_RESUME", "true").strip().lower() in ("1", "true", "yes", "on")


async def drop_attempt_links(session, snapshot_id, inventory_id) -> None:
    """Delete an unpublished inventory's snapshot links by exact type, key and version, 1,000 per
    statement, through the (snapshot_id, item_type, external_id) index. The old semi-join scanned
    every link of the user's snapshot (200,000 rows of 40 chats) to drop one 5,000-row chat."""
    after = ""
    while True:
        rows = (await session.execute(select(ChatItemVersion.item_type, ChatInventoryItem.logical_key,
            ChatInventoryItem.version_id).join(ChatItemVersion, ChatItemVersion.id == ChatInventoryItem.version_id)
            .where(ChatInventoryItem.inventory_id == inventory_id, ChatInventoryItem.logical_key > after)
            .order_by(ChatInventoryItem.logical_key).limit(1000))).all()
        if not rows:
            return
        types, keys, versions = (list(column) for column in zip(*rows))
        await session.execute(text("""DELETE FROM snapshot_items si
            USING unnest(CAST(:types AS text[]), CAST(:keys AS text[]), CAST(:versions AS uuid[])) AS k(item_type, external_id, version_id)
            WHERE si.snapshot_id = :snapshot AND si.item_type = k.item_type AND si.external_id = k.external_id
              AND si.chat_version_id = k.version_id"""),
            {"types": types, "keys": keys, "versions": versions, "snapshot": snapshot_id})
        after = keys[-1]


async def drop_unresumed_captures(session, snapshot_id, partition_id) -> None:
    """The leaf is finishing: suspended captures no turn continued (the chat left the list, failed
    or ran out of budget) lose their kept rows, as suspension did before resume existed."""
    attempts = (await session.scalars(select(ChatCaptureAttempt).where(
        ChatCaptureAttempt.snapshot_id == snapshot_id, ChatCaptureAttempt.partition_id.is_not_distinct_from(partition_id),
        ChatCaptureAttempt.state == "SUPERSEDED", ChatCaptureAttempt.failure_reason == RESUMABLE)
        .order_by(ChatCaptureAttempt.id).with_for_update())).all()
    for attempt in attempts:
        await drop_attempt_links(session, snapshot_id, attempt.staged_inventory_id)
        attempt.failure_reason = "resume_dropped"
    await session.flush()


_ACTIVE = {"CREATED", "ENUMERATING", "CONTENT_PENDING", "VERIFYING", "READY"}
_TERMINAL = {"PUBLISHED", "PARTIAL"}
_MESSAGE_TYPES = {"TEAMS_CHAT_MESSAGE", "TEAMS_MESSAGE", "TEAMS_MESSAGE_REPLY"}
_CHILD_TYPES = {"CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"}
_OBJECT_FIELDS = ("backend_id", "container", "path", "sha256", "size", "encryption_key_id", "backup_version")


def _scope(attempt):
    if attempt.snapshot_id is None:
        raise ChatCatalogueConflict("capture snapshot was deleted")
    return ChatCaptureScope(attempt.snapshot_id, attempt.resource_id, attempt.tenant_id,
        attempt.chat_id, attempt.principal_id, attempt.permission_scope_hash,
        attempt.backend_id, attempt.partition_id, snapshot_lease_token=attempt.snapshot_lease_token,
        job_lease_token=attempt.job_lease_token, partition_lease_token=attempt.partition_lease_token)


async def _locked(session, model, *conditions, shared=False):
    # shared=True is validation only: FOR KEY SHARE lets progress/lease UPDATEs on
    # the parent rows flow while cancellation (FOR UPDATE) still waits for us.
    return await session.scalar(select(model).where(*conditions).with_for_update(read=shared, key_share=shared)
                                .execution_options(populate_existing=True))


async def _lock_scope(session, scope):
    job_id = await session.scalar(select(Snapshot.job_id).where(Snapshot.id == scope.snapshot_id))
    job = await _locked(session, Job, Job.id == job_id, shared=True) if job_id else None
    snapshot = await _locked(session, Snapshot, Snapshot.id == scope.snapshot_id, shared=True)
    resource = await _locked(session, Resource, Resource.id == scope.resource_id, shared=True)
    return job, snapshot, resource


async def _eligible(session, scope, parents):
    job, snapshot, resource = parents
    metadata = (resource.extra_data or {}) if resource is not None else {}
    # USER_CHATS resources normally carry Graph user_id; older records use the
    # resource external_id directly. Neither target can come from caller scope.
    principal = metadata.get("user_id") or (resource.external_id if resource is not None else None)
    if (snapshot is None or resource is None or job is None or
        snapshot.resource_id != scope.resource_id or resource.tenant_id != scope.tenant_id or
        resource.type != ResourceType.USER_CHATS or principal != scope.principal_id or
        metadata.get("chat_inventory_format") != 1 or snapshot.job_id != job.id or
        snapshot.backend_id != scope.backend_id or job.tenant_id != scope.tenant_id or
        job.status not in {JobStatus.RUNNING, JobStatus.RETRYING} or
        snapshot.status != SnapshotStatus.IN_PROGRESS or
        (snapshot.extra_data or {}).get("chat_inventory_format") != 1 or
        resource.archived_at is not None or resource.deletion_queued_at is not None or
        str(getattr(resource.status, "value", resource.status)) == "PENDING_DELETION"):
        raise ChatCatalogueConflict("snapshot, job or capture scope is no longer eligible")
    if scope.partition_id is None:
        if ((scope.job_lease_token is not None and int(job.lease_token or 0) != scope.job_lease_token) or
                (scope.snapshot_lease_token is not None and int(snapshot.lease_token or 0) != scope.snapshot_lease_token)):
            raise ChatCatalogueWorkLeaseMoved("capture parent work lease fence changed")
    if scope.partition_id is not None:
        partition = await _locked(session, SnapshotPartition, SnapshotPartition.id == scope.partition_id, shared=True)
        if (partition is None or partition.snapshot_id != scope.snapshot_id or
            partition.tenant_id != scope.tenant_id or partition.resource_id != scope.resource_id or
            partition.status != "IN_PROGRESS" or
            # Membership in SQL: the shard's id list never crosses the wire per chat.
            not await session.scalar(select(func.coalesce(cast(SnapshotPartition.payload, JSONB)["chat_ids"]
                .contains([scope.chat_id]), False)).where(SnapshotPartition.id == scope.partition_id)) or
            (scope.partition_lease_token is not None and int(partition.lease_token or 0) != scope.partition_lease_token)):
            raise ChatCatalogueWorkLeaseMoved("capture partition is no longer eligible")


async def _attempt(session, lease, *, terminal_ok=False):
    hint = await session.get(ChatCaptureAttempt, lease.attempt_id)
    if hint is None:
        raise ChatCatalogueConflict("capture attempt is missing")
    scope = _scope(hint)
    parents = await _lock_scope(session, scope)
    attempt = await _locked(session, ChatCaptureAttempt, ChatCaptureAttempt.id == lease.attempt_id)
    if attempt is None or attempt.generation != lease.generation:
        raise ChatCatalogueWorkLeaseMoved("capture fence was superseded")
    if terminal_ok and attempt.state in _TERMINAL:
        return attempt, scope
    now = await session.scalar(select(func.clock_timestamp()))
    if (attempt.state not in _ACTIVE or attempt.staged_inventory_id != lease.staged_inventory_id or
        attempt.expires_at <= now):
        raise ChatCatalogueWorkLeaseMoved("capture fence is expired or terminal")
    await _eligible(session, scope, parents)
    if attempt.authentication_context_sha256 != authentication_context_fingerprint(scope):
        raise ChatCatalogueIntegrityError("capture authentication context changed")
    return attempt, scope


async def _latest_attempt(session, scope):
    """Lock this snapshot/chat fence for a creator: eligible parents, no publication, latest attempt."""
    # Serialize only competing creators for this exact snapshot/chat fence.
    lock_key = int(_digest([str(scope.snapshot_id), scope.chat_id])[:16], 16)
    if lock_key >= 2 ** 63:
        lock_key -= 2 ** 64
    await session.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": lock_key})
    parents = await _lock_scope(session, scope)
    await _eligible(session, scope, parents)
    previous = await session.scalar(select(ChatCaptureAttempt).where(
        ChatCaptureAttempt.snapshot_id == scope.snapshot_id, ChatCaptureAttempt.chat_id == scope.chat_id)
        .order_by(ChatCaptureAttempt.generation.desc()).limit(1).with_for_update()
        .execution_options(populate_existing=True))
    # After the lock: a publish that held it may just have made this chat terminal.
    if await session.get(SnapshotChatInventory, (scope.snapshot_id, scope.chat_id)):
        raise ChatCatalogueConflict("snapshot chat inventory is already terminal")
    return parents, previous


async def _fence_tokens(session, scope, parents):
    # Partition ownership is independent of a coordinator's parent lease.
    partition = await session.get(SnapshotPartition, scope.partition_id) if scope.partition_id else None
    if partition is not None:
        return dict(snapshot_lease_token=None, job_lease_token=None, partition_lease_token=int(partition.lease_token or 0))
    return dict(snapshot_lease_token=int(parents[1].lease_token or 0), job_lease_token=int(parents[0].lease_token or 0),
                partition_lease_token=None)


async def resume_capture(session, *, scope: ChatCaptureScope, attempt_id, observation_hash_version: int) -> CaptureLease | None:
    """Re-fence the suspended capture ``attempt_id`` in place (generation + 1, this turn's lease tokens)
    so its staged rows carry over; every older lease then fails the generation check. None unless it
    is this chat's latest capture, suspended (or left active by an earlier turn), with the same scope;
    the caller then begins a fresh capture, which drops the kept rows."""
    parents, attempt = await _latest_attempt(session, scope)
    if attempt is None or attempt.id != attempt_id:
        return None
    now = await session.scalar(select(func.clock_timestamp()))
    tokens = await _fence_tokens(session, scope, parents)
    if attempt.state in _ACTIVE:
        # A writer of an earlier turn that died before suspending; a live one of this turn keeps it.
        if attempt.expires_at > now and all(getattr(attempt, name) == value for name, value in tokens.items()):
            raise ChatCatalogueConflict("snapshot chat already has an active capture")
    elif (attempt.state, attempt.failure_reason) != ("SUPERSEDED", RESUMABLE):
        return None
    inventory = await _locked(session, ChatInventory, ChatInventory.id == attempt.staged_inventory_id)
    if (inventory is None or inventory.state != "STAGING" or inventory.capture_attempt_id != attempt.id
            or inventory.observation_hash_version != observation_hash_version
            or (attempt.resource_id, attempt.tenant_id, attempt.principal_id, attempt.permission_scope_hash,
                attempt.authentication_context_sha256, attempt.backend_id, attempt.partition_id)
            != (scope.resource_id, scope.tenant_id, scope.principal_id, scope.permission_scope_hash,
                authentication_context_fingerprint(scope), scope.backend_id, scope.partition_id)):
        return None
    for name, value in tokens.items():
        setattr(attempt, name, value)
    attempt.generation += 1
    attempt.state, attempt.failure_reason, attempt.evidence = "ENUMERATING", None, None
    attempt.expires_at = now + timedelta(minutes=5)
    attempt.evidence_history = [*(attempt.evidence_history or []), {"resumed_generation": attempt.generation}]
    await session.flush()
    return CaptureLease(attempt.id, attempt.generation, attempt.expires_at, inventory.id, observation_hash_version)


async def begin_capture(session, *, scope: ChatCaptureScope, folder_path: str | None = None,
                        observation_hash_version: int = 1) -> CaptureLease:
    validate_observation_hash_version(observation_hash_version)
    if folder_path is None:
        folder_path = f"chats/{scope.chat_id}"
    if not isinstance(folder_path, str) or not folder_path.strip():
        raise ValueError("folder_path must be a nonempty string")
    parents, previous = await _latest_attempt(session, scope)
    now = await session.scalar(select(func.clock_timestamp()))
    tokens = await _fence_tokens(session, scope, parents)
    if previous and previous.state in _ACTIVE:
        # Alive only under the lease that began it (as resume_capture; no token: an older build's, until it expires).
        # What a stopped worker or a turn that gave up left open held the chat's next turns for five minutes each.
        if previous.expires_at > now and all(value is None or getattr(previous, name) in (None, value)
                                             for name, value in tokens.items()):
            raise ChatCatalogueConflict("snapshot chat already has an active capture")
        previous.state = "SUPERSEDED"
        # A crashed writer may have committed provisional links. Replace only
        # its unpublished inventory's exact key/version pairs, never another chat.
        await drop_attempt_links(session, scope.snapshot_id, previous.staged_inventory_id)
    elif previous and previous.state == "SUPERSEDED" and previous.failure_reason == RESUMABLE:
        # A suspended capture this caller does not continue: its kept rows go.
        previous.failure_reason = "resume_dropped"
        await drop_attempt_links(session, scope.snapshot_id, previous.staged_inventory_id)
    attempt_id, inventory_id = uuid4(), uuid4()
    generation = previous.generation + 1 if previous else 1
    expires = now + timedelta(minutes=5)
    auth = authentication_context_fingerprint(scope)
    session.add(ChatCaptureAttempt(id=attempt_id, snapshot_id=scope.snapshot_id,
        resource_id=scope.resource_id, tenant_id=scope.tenant_id, chat_id=scope.chat_id, folder_path=folder_path,
        principal_id=scope.principal_id, permission_scope_hash=scope.permission_scope_hash,
        authentication_context_sha256=auth, backend_id=scope.backend_id, partition_id=scope.partition_id,
        **tokens, generation=generation, expires_at=expires, staged_inventory_id=inventory_id))
    await session.flush()
    session.add(ChatInventory(id=inventory_id, capture_attempt_id=attempt_id, tenant_id=scope.tenant_id,
                              chat_id=scope.chat_id, authentication_context_sha256=auth,
                              observation_hash_version=observation_hash_version))
    await session.flush()
    return CaptureLease(attempt_id, generation, expires, inventory_id, observation_hash_version)


async def _extend(session, attempt, lease_seconds=300):
    # The attempt row lock taken on entry is the fence: a stage or copy that outlived the lease while
    # holding it commits a live lease, or the keeper's next renew and the publish throw the capture away.
    attempt.expires_at = await session.scalar(select(func.clock_timestamp())) + timedelta(seconds=lease_seconds)


async def renew_capture(session, *, lease: CaptureLease, lease_seconds: int = 300) -> CaptureLease:
    """Extend a live fence in a short DB transaction between external I/O calls."""
    if type(lease_seconds) is not int or lease_seconds <= 0:
        raise ValueError("lease_seconds must be a positive integer")
    attempt, _ = await _attempt(session, lease)
    await _extend(session, attempt, lease_seconds)
    await session.flush()
    inventory = await session.get(ChatInventory, attempt.staged_inventory_id)
    return CaptureLease(attempt.id, attempt.generation, attempt.expires_at, attempt.staged_inventory_id,
                        inventory.observation_hash_version)


def _descriptor_json(content):
    if content is None:
        return None
    values = asdict(content)
    for name in ("object_id", "backend_id"):
        if values[name] is not None:
            values[name] = str(values[name])
    return values


def _captured(version):
    content = dict(version.content) if version.content is not None else None
    if content is not None:
        for name in ("object_id", "backend_id"):
            if content[name] is not None:
                content[name] = UUID(content[name])
        content = ChatContentDescriptor(**content)
    return CapturedChatItem(version.item_type, version.graph_id, version.parent_graph_id, version.payload, content)


def _object_matches(obj, content, scope):
    return (obj.tenant_id == scope.tenant_id and obj.backend_id == scope.backend_id and
            all(getattr(obj, name) == getattr(content, name) for name in _OBJECT_FIELDS))


def _logical_size(item):
    if item.content is not None:
        return item.content.size
    return len(json.dumps(_payload(item.payload), sort_keys=True, separators=(",", ":"),
                          ensure_ascii=False, allow_nan=False).encode("utf-8"))


async def _objects(session, items, scope):
    descriptors = {}
    for item in items:
        content = item.content
        if content and content.object_id:
            if content.object_id in descriptors and any(getattr(descriptors[content.object_id], name) != getattr(content, name)
                                                       for name in _OBJECT_FIELDS):
                raise ChatCatalogueIntegrityError("one object has conflicting content descriptors")
            descriptors[content.object_id] = content
    if not descriptors:
        return {}
    rows = list((await session.scalars(select(ChatBlobObject).where(ChatBlobObject.id.in_(descriptors))
        .order_by(ChatBlobObject.id).with_for_update().execution_options(populate_existing=True))).all())
    objects = {obj.id: obj for obj in rows}
    if set(objects) != set(descriptors):
        raise ChatCatalogueIntegrityError("required catalogue object is missing")
    for object_id, content in descriptors.items():
        obj = objects[object_id]
        if not _object_matches(obj, content, scope) or obj.state in {"DELETING", "DELETED"}:
            raise ChatCatalogueIntegrityError("required catalogue object is retired or its descriptor differs")
    return objects


def _parent_key(scope, item, parents, *, allow_missing=False):
    if item.parent_graph_id is None:
        return scope.chat_id
    keys = parents.get(item.parent_graph_id, set())
    if not keys and allow_missing:
        return qualified_chat_item_key(scope.chat_id, "TEAMS_CHAT_MESSAGE", item.parent_graph_id)
    if len(keys) != 1:
        raise ChatCatalogueIntegrityError("child has a missing or ambiguous captured parent message")
    return next(iter(keys))


def _parents(scope, items):
    result = {}
    for item in items:
        if item.item_type in _MESSAGE_TYPES:
            result.setdefault(item.graph_id, set()).add(qualified_chat_item_key(
                scope.chat_id, item.item_type, item.graph_id, item.parent_graph_id))
    return result


async def stage_versions(session, *, lease: CaptureLease, items: list[CapturedChatItem]) -> StageResult:
    if len(items) > 200:
        raise ValueError("stage_versions accepts at most 200 descriptors")
    attempt, scope = await _attempt(session, lease)
    inventory = await _locked(session, ChatInventory, ChatInventory.id == lease.staged_inventory_id)
    if inventory is None or inventory.state != "STAGING":
        raise ChatCatalogueConflict("capture inventory is no longer staging")
    keyed = {}
    for item in items:
        key = qualified_chat_item_key(scope.chat_id, item.item_type, item.graph_id, item.parent_graph_id)
        version_hash = canonical_version_fingerprint(tenant_id=scope.tenant_id, chat_id=scope.chat_id, item=item)
        if key in keyed and keyed[key][0] != version_hash:
            raise ChatCatalogueIntegrityError("conflicting versions in one staging batch")
        keyed[key] = (version_hash, item)
    await _objects(session, items, scope)
    if not keyed:
        return StageResult(0, 0)
    # Hash lookup precedes payload construction/transmission for unchanged versions. (key, hash)
    # pairs probe uq_chat_item_version exactly; the hash alone read every version of the chat per page.
    # KEY SHARE: a version found unreferenced (a rejected attempt's) is one the collector may delete; it
    # skips locked rows, so the version outlives this insert (fresh-1 2026-12-05: FK violation).
    version_keys = text("SELECT v.id, v.version_sha256 FROM unnest(CAST(:keys AS text[]), CAST(:hashes AS text[])) AS p(k, h) "
        "JOIN chat_item_versions v ON v.tenant_id = CAST(:tenant AS uuid) AND v.chat_id = :chat "
        "AND v.logical_key = p.k AND v.version_sha256 = p.h FOR KEY SHARE OF v")
    pairs = {"keys": list(keyed), "hashes": [v[0] for v in keyed.values()], "tenant": str(scope.tenant_id), "chat": scope.chat_id}
    versions = (await session.execute(version_keys, pairs)).all()
    by_hash = {v.version_sha256: v for v in versions}
    missing = []
    for key, (version_hash, item) in sorted(keyed.items()):
        if version_hash not in by_hash:
            missing.append(dict(id=uuid4(), tenant_id=scope.tenant_id, chat_id=scope.chat_id,
                logical_key=key, item_type=item.item_type, graph_id=item.graph_id, parent_graph_id=item.parent_graph_id,
                payload_sha256=canonical_payload_sha256(item.payload), version_sha256=version_hash,
                payload=_payload(item.payload), content=_descriptor_json(item.content),
                object_id=item.content.object_id if item.content else None))
    new_versions = 0
    if missing:
        inserted = (await session.execute(insert(ChatItemVersion).values(missing)
            .on_conflict_do_nothing(constraint="uq_chat_item_version").returning(ChatItemVersion.id))).all()
        new_versions = len(inserted)
        versions = (await session.execute(version_keys, pairs)).all()
        by_hash = {v.version_sha256: v for v in versions}
    existing_entries = dict((await session.execute(select(ChatInventoryItem.logical_key, ChatInventoryItem.version_id)
        .where(ChatInventoryItem.inventory_id == inventory.id, ChatInventoryItem.logical_key.in_(keyed)))).all())
    existing_links = {r.external_id: r for r in (await session.scalars(select(SnapshotItem).where(
        SnapshotItem.snapshot_id == scope.snapshot_id, SnapshotItem.external_id.in_(keyed)))).all()}
    # Fixed-width candidates use the parent lookup index; exact IDs remain authoritative.
    parent_ids = {item.parent_graph_id for item in items if item.parent_graph_id is not None}
    prior_parents = (await session.execute(select(ChatItemVersion.graph_id, ChatItemVersion.item_type,
        ChatItemVersion.parent_graph_id).join(ChatInventoryItem,
        ChatInventoryItem.version_id == ChatItemVersion.id).where(ChatInventoryItem.inventory_id == inventory.id,
        ChatItemVersion.tenant_id == scope.tenant_id, ChatItemVersion.chat_id == scope.chat_id,
        func.md5(ChatItemVersion.graph_id).in_([hashlib.md5(identifier.encode()).hexdigest() for identifier in parent_ids]),
        ChatItemVersion.graph_id.in_(parent_ids), ChatItemVersion.item_type.in_(_MESSAGE_TYPES)))).all() if parent_ids else []
    parents = _parents(scope, [*items, *prior_parents])
    entries, links = [], []
    for key, (version_hash, item) in sorted(keyed.items()):
        version = by_hash[version_hash]
        if key in existing_entries and existing_entries[key] != version.id:
            raise ChatStagedVersionChanged("staged logical item already has a different version")
        old_link = existing_links.get(key)
        if old_link is not None and (old_link.chat_version_id != version.id or old_link.item_type != item.item_type):
            raise ChatCatalogueIntegrityError("snapshot link already has a different version")
        if (key in existing_entries) != (old_link is not None):
            raise ChatCatalogueIntegrityError("staged entry and snapshot link disagree")
        if key in existing_entries:
            old_link.parent_external_id = _parent_key(scope, item, parents, allow_missing=True)
            continue
        entries.append(dict(inventory_id=inventory.id, logical_key=key, version_id=version.id))
        content = item.content
        if item.item_type in _MESSAGE_TYPES:
            body = item.payload.get("body")
            text_content = body.get("content") if isinstance(body, Mapping) else None
            name = text_content[:120] if isinstance(text_content, str) and text_content else item.graph_id
        else:
            name = item.payload.get("name") or item.payload.get("captured_name") or item.graph_id   # a Loop card has no name
        links.append(dict(id=uuid4(), snapshot_id=scope.snapshot_id, tenant_id=scope.tenant_id,
            external_id=key, parent_external_id=_parent_key(scope, item, parents, allow_missing=True),
            item_type=item.item_type, name=str(name)[:255], folder_path=attempt.folder_path,
            content_hash=content.sha256 if content else None, content_checksum=content.sha256 if content else None,
            content_size=_logical_size(item), blob_path=content.path if content else None,
            encryption_key_id=content.encryption_key_id if content else None,
            backup_version=content.backup_version if content else 1,
            backend_id=content.backend_id if content and content.backend_id else scope.backend_id,
            chat_version_id=version.id, metadata={"chat_id": scope.chat_id}))
    if entries:
        await session.execute(insert(ChatInventoryItem).values(entries))
        await session.execute(insert(SnapshotItem.__table__).values(links))
    attempt.state = "ENUMERATING"
    await _extend(session, attempt)
    return StageResult(len(entries), new_versions)


# A message's group is its own graph id; a child's is its parent message's.
_GROUP = "CASE WHEN v.item_type = ANY(CAST(:messages AS text[])) THEN v.graph_id ELSE v.parent_graph_id END"


async def copy_versions(session, *, lease: CaptureLease, inventory_id, source_snapshot_id, excluded_groups=()) -> int | None:
    """Stage the entries of published inventory ``inventory_id`` outside ``excluded_groups`` (message graph
    ids: those messages and their children) into this capture inside the database: its entries, and its
    rows in ``source_snapshot_id`` with this capture's folder and default backend. Copying the edited
    3,955-message chat to a second member re-staged it 200 rows per transaction (~25 transactions, ~1
    min; Railway 2026-11-05). Returns the number copied, or None, with nothing written, unless every
    copied entry had its row; publishing still validates the staged rows (``_staged``). Entries already
    staged must belong to excluded groups."""
    attempt, scope = await _attempt(session, lease)
    inventory = await _locked(session, ChatInventory, ChatInventory.id == lease.staged_inventory_id)
    if inventory is None or inventory.state != "STAGING":
        raise ChatCatalogueConflict("capture inventory is no longer staging")
    # The entries are selected here, not listed by the caller: a deleted source would copy nothing and
    # publish an empty chat. KEY SHARE keeps GC (FOR UPDATE SKIP LOCKED) off it until commit.
    if await session.scalar(select(ChatInventory.id).where(ChatInventory.id == inventory_id)
                            .with_for_update(read=True, key_share=True)) is None:
        await _extend(session, attempt)
        return None
    params = {"staged": inventory.id, "inventory": inventory_id, "groups": list(excluded_groups),
              "messages": sorted(_MESSAGE_TYPES), "snapshot": scope.snapshot_id, "folder": attempt.folder_path,
              "backend": scope.backend_id, "source": str(source_snapshot_id)}
    nested = await session.begin_nested()
    entries = (await session.execute(text(f"""
        INSERT INTO chat_inventory_items (inventory_id, logical_key, version_id)
        SELECT :staged, ii.logical_key, ii.version_id FROM chat_inventory_items ii JOIN chat_item_versions v ON v.id = ii.version_id
        WHERE ii.inventory_id = :inventory AND {_GROUP} <> ALL(CAST(:groups AS text[]))"""), params)).rowcount
    links = (await session.execute(text(f"""
        INSERT INTO snapshot_items (id, snapshot_id, tenant_id, external_id, parent_external_id, item_type, name,
            folder_path, content_hash, content_checksum, content_size, blob_path, encryption_key_id, backup_version,
            metadata, is_deleted, backend_id, chat_version_id, created_at)
        SELECT gen_random_uuid(), :snapshot, si.tenant_id, si.external_id, si.parent_external_id, si.item_type, si.name,
            :folder, si.content_hash, si.content_checksum, si.content_size, si.blob_path, si.encryption_key_id,
            si.backup_version, si.metadata, si.is_deleted, COALESCE((v.content->>'backend_id')::uuid, :backend),
            si.chat_version_id, now() AT TIME ZONE 'utc'
        FROM chat_inventory_items ii JOIN chat_item_versions v ON v.id = ii.version_id {_SOURCE_ROW}
        WHERE ii.inventory_id = :staged AND {_GROUP} <> ALL(CAST(:groups AS text[]))"""), params)).rowcount
    if entries != links:
        await nested.rollback()
        await _extend(session, attempt)
        return None
    await nested.commit()
    attempt.state = "ENUMERATING"
    await _extend(session, attempt)
    return entries


def _evidence_json(evidence):
    values = asdict(evidence)
    for name in ("started_at", "finished_at"):
        values[name] = values[name].isoformat()
    return values


_GENERIC_INCOMPLETE = "source coverage, reconciliation or durable content is incomplete"
_CHILD_PHASES = {"CHAT_ATTACHMENT": "attachments", "CHAT_HOSTED_CONTENT": "hosted contents", "hosted_list": "hosted contents"}


def incomplete_reason(evidence, history, *, gaps=(), required=0, durable=0, source_hash=None) -> str:
    """Why a capture is not COMPLETE, from its evidence and recorded capture errors (TM finding 06), e.g.
    "attachments unresolved: 2 (403 accessDenied ×2); changed during capture (1 conflicts)". Each part's
    label (text before ':' or '(') is what ``incomplete_summary`` counts."""
    from collections import Counter
    from shared.chat_capture_graph import source_unavailable
    if evidence is None:
        return "capture evidence missing"
    errors = {}
    for entry in history or []:
        for error in (entry.get("capture_errors") or []) if isinstance(entry, dict) else []:
            if isinstance(error, dict):
                errors.setdefault((error.get("phase"), error.get("graph_id"), error.get("parent_graph_id")), error)

    def why(found):
        labels = Counter(" ".join(str(v) for v in (e.get("status_code"), e.get("provider_code")) if v)
                         or str(e.get("error_type") or "error") for e in found)
        return ", ".join(label if n == 1 else f"{label} ×{n}" for label, n in labels.most_common())
    parts = []
    if not (evidence.enumeration_complete and evidence.reconciliation_complete):
        listing = [e for (phase, _, _), e in errors.items() if phase == "message_enumeration"]
        parts.append("message enumeration incomplete" + (f" ({why(listing)})" if listing else ""))
    elif evidence.conflicting_observations or (evidence.membership_sha256 != evidence.reconciliation_sha256
                                               and not evidence.unresolved_required_count):
        # An unresolved child is missing from one pass's fingerprint, so the passes differ without any change.
        parts.append(f"changed during capture ({evidence.conflicting_observations} conflicts)")
    for name in dict.fromkeys(_CHILD_PHASES.values()):
        # A settled file keeps its failure for the next run's count, but nothing of it is open.
        found = [e for (phase, graph_id, _), e in errors.items() if _CHILD_PHASES.get(phase) == name and not e.get("settled_as")
                 and not source_unavailable(e.get("status_code"), e.get("provider_code"), phase, graph_id)]
        if found:
            parts.append(f"{name} unresolved: {len(found)} ({why(found)})")
    if not parts:
        # Only when nothing above explains it: an unresolved child is also a gap and a missing content row.
        if evidence.unresolved_required_count:
            parts.append(f"items unresolved: {evidence.unresolved_required_count}")
        if gaps:
            parts.append(f"validation gaps: {len(gaps)}")
        if required != durable:
            parts.append(f"content not stored: {required - durable} of {required}")
    if not parts:
        # TM finding 05: the capture's own counts were clean, so what it read and what was stored disagree.
        read, kept = evidence.required_content_count, evidence.durable_content_count
        if read != kept:
            parts.append(f"content not stored: {read - kept} of {read}")
        elif source_hash is not None and evidence.membership_sha256 != source_hash:
            parts.append("stored rows differ from the capture")
        elif (read, kept) != (required, durable):
            parts.append(f"stored content differs from the capture ({read} read, {durable} stored)")
    return "; ".join(parts) or _GENERIC_INCOMPLETE


def incomplete_summary(reasons: dict, planned: int) -> str:
    """"3 of 612 chats incomplete: 8 attachments unresolved, 1 changed during capture" from {chat id: reason}: a part that
    says how many ("attachments unresolved: 8 (...)") counts those, any other its chats."""
    import re
    from collections import Counter
    labels = Counter()
    for reason in reasons.values():
        parts = {}
        for part in (reason or _GENERIC_INCOMPLETE).split("; "):
            label, many = re.fullmatch(r"([^:(]*)(?:: (\d+)\b)?.*", part, re.S).groups()
            parts.setdefault(label.strip(), int(many or 1))
        labels.update(parts)
    return f"{len(reasons)} of {planned} chats incomplete: " + ", ".join(f"{n} {label}" for label, n in labels.most_common())


def _evidence(value):
    if value is None:
        return None
    values = dict(value)
    for name in ("started_at", "finished_at"):
        values[name] = datetime.fromisoformat(values[name])
    return CaptureEvidence(**values)


async def record_capture_evidence(session, *, lease: CaptureLease, evidence: CaptureEvidence) -> None:
    attempt, _ = await _attempt(session, lease)
    inventory = await session.get(ChatInventory, attempt.staged_inventory_id)
    if evidence.observation_hash_version != inventory.observation_hash_version:
        raise ChatCatalogueIntegrityError("observation evidence version differs from inventory")
    attempt.evidence = _evidence_json(evidence)
    attempt.evidence_history = [*(attempt.evidence_history or []), attempt.evidence]
    attempt.state = "VERIFYING"
    await session.flush()


def _narrow_children(children):
    # Coverage needs child IDs and classifications (type, and whether a URL names a file), never body/card bytes.
    return ([{"id": child.get("id"), "contentType": child.get("contentType", ""), "contentUrl": child.get("contentUrl")}
             if isinstance(child, Mapping) else None
             for child in children] if isinstance(children, (tuple, list)) else None)


def _json_field(value, default):
    # ``payload -> field`` as text: SQL NULL when the key is absent, 'null' when it holds JSON null.
    return default if value is None else json.loads(value)


async def _check_reply_parents(session, inventory, scope, replies):
    """``replies``: (parent graph id, link parent) of messages that have a parent message, which sits
    in another message group: one indexed probe of the inventory's messages per batch."""
    ids = sorted({graph_id for graph_id, _ in replies})
    parents = {}
    for graph_id, key in (await session.execute(select(ChatItemVersion.graph_id, ChatInventoryItem.logical_key).join(
            ChatInventoryItem, ChatInventoryItem.version_id == ChatItemVersion.id).where(
            ChatInventoryItem.inventory_id == inventory.id, ChatItemVersion.tenant_id == scope.tenant_id,
            ChatItemVersion.chat_id == scope.chat_id,
            func.md5(ChatItemVersion.graph_id).in_([hashlib.md5(identifier.encode()).hexdigest() for identifier in ids]),
            ChatItemVersion.graph_id.in_(ids), ChatItemVersion.item_type.in_(_MESSAGE_TYPES)))).all():
        parents.setdefault(graph_id, set()).add(key)
    for graph_id, link_parent in replies:
        keys = parents.get(graph_id, set())
        if len(keys) != 1:
            raise ChatCatalogueIntegrityError("child has a missing or ambiguous captured parent message")
        if link_parent != next(iter(keys)):
            raise ChatCatalogueIntegrityError("snapshot link parent, type, visibility or logical size differs")


async def _staged(session, inventory, scope):
    """Validate the staged inventory against its versions, objects, snapshot links and child manifests
    in two streams: logical-key order for the fingerprints, then message groups (a message and its
    children) for parents and coverage. Memory is a batch plus one group, never the chat."""
    # ponytail: still one O(chat) pass of CPU and DB reads per changed chat, holding the attempt and
    # object locks (~30-75 min at 200x). O(changed) needs observation_hash_version 3 (order-independent
    # per-entry sums cached per version, a migration) so a publish reads only what changed.
    hash_version = validate_observation_hash_version(inventory.observation_hash_version)
    object_ids = select(ChatItemVersion.object_id).join(ChatInventoryItem,
        ChatInventoryItem.version_id == ChatItemVersion.id).where(
        ChatInventoryItem.inventory_id == inventory.id, ChatItemVersion.object_id.is_not(None))
    # Lock the narrow object records in one deterministic order; only their upload total leaves the database.
    locked = select(ChatBlobObject.capture_attempt_id, ChatBlobObject.state, ChatBlobObject.uploaded_bytes).where(
        ChatBlobObject.id.in_(object_ids)).order_by(ChatBlobObject.id).with_for_update().subquery()
    uploaded = int(await session.scalar(select(func.coalesce(func.sum(locked.c.uploaded_bytes).filter(and_(
        locked.c.capture_attempt_id == inventory.capture_attempt_id, locked.c.state == "LIVE")), 0))))
    statement = select(ChatInventoryItem.logical_key, ChatItemVersion, ChatBlobObject,
        SnapshotItem.id.label("link_id"), SnapshotItem.chat_version_id.label("link_version"),
        SnapshotItem.tenant_id.label("link_tenant"), SnapshotItem.item_type.label("link_type"),
        SnapshotItem.is_deleted.label("link_deleted"),
        SnapshotItem.content_size.label("link_size"), SnapshotItem.extra_data.label("link_metadata")) \
        .join(ChatItemVersion, ChatItemVersion.id == ChatInventoryItem.version_id) \
        .outerjoin(ChatBlobObject, ChatBlobObject.id == ChatItemVersion.object_id) \
        .outerjoin(SnapshotItem, and_(SnapshotItem.snapshot_id == scope.snapshot_id,
            SnapshotItem.external_id == ChatInventoryItem.logical_key)) \
        .where(ChatInventoryItem.inventory_id == inventory.id).order_by(ChatInventoryItem.logical_key)
    rows = await session.stream(statement.execution_options(yield_per=25, populate_existing=True))
    digest = InventoryDigest(authentication_context_fingerprint(scope), hash_version)
    logical_bytes = durable = primary_item_count = unavailable_item_count = item_required = with_content = 0
    unavailable_reasons, unavailable_names, unavailable_examples = {}, [], {}
    previous = None
    async for row in rows:
        key, version, obj = row[0], row[1], row[2]
        item = _captured(version)
        if (version.tenant_id != scope.tenant_id or version.chat_id != scope.chat_id or
            key != version.logical_key or key != qualified_chat_item_key(scope.chat_id, item.item_type, item.graph_id, item.parent_graph_id) or
            version.version_sha256 != canonical_version_fingerprint(tenant_id=scope.tenant_id, chat_id=scope.chat_id, item=item) or
            version.payload_sha256 != canonical_payload_sha256(item.payload) or
            version.object_id != (item.content.object_id if item.content else None)):
            raise ChatCatalogueIntegrityError("inventory version identity or canonical hash differs")
        if previous is not None and key < previous:
            # The fingerprints hash entries in Python string order: a collation that disagrees fails loudly.
            raise ChatCatalogueIntegrityError("inventory keys did not stream in fingerprint order")
        if key == previous or row.link_id is None or row.link_version != version.id or row.link_tenant != scope.tenant_id:
            raise ChatCatalogueIntegrityError("snapshot/chat links do not exactly match staged logical keys and versions")
        previous = key
        size = _logical_size(item)
        if (row.link_type != item.item_type or row.link_deleted or row.link_size != size or
                (row.link_metadata or {}).get("chat_id") != scope.chat_id):
            raise ChatCatalogueIntegrityError("snapshot link parent, type, visibility or logical size differs")
        content = item.content
        if content and content.object_id and (obj is None or not _object_matches(obj, content, scope) or
                                              obj.state in {"DELETING", "DELETED"}):
            raise ChatCatalogueIntegrityError("required catalogue object is retired or its descriptor differs")
        durable += int(content is not None and (content.object_id is None or obj.state == "LIVE"))
        with_content += int(content is not None)
        item_required += int(item.item_type in _CHILD_TYPES and (
            content is not None or item.item_type == "CHAT_HOSTED_CONTENT" or not metadata_only_attachment(item.payload))
            and item.payload.get(SOURCE_UNAVAILABLE_FIELD) is not True)
        digest.add(key, observation_semantic(item, hash_version), version.version_sha256)
        logical_bytes += size
        primary_item_count += int(item.item_type not in _CHILD_TYPES)
        # Settlement's source_unavailable_items (was SQL: object_id IS NULL AND payload->>field = 'true').
        flag = item.payload.get(SOURCE_UNAVAILABLE_FIELD) if isinstance(item.payload, Mapping) else None
        kept = version.object_id is not None and SOURCE_EXCLUSION_FIELD in (item.payload or {})   # saved earlier, refused now
        if kept or version.object_id is None and (flag is True or flag == "true"):
            unavailable_item_count += 1
            # Why, for the customer's view of the backup: EXCLUSION_LABEL's fields -> count, a few file names.
            info = item.payload.get(SOURCE_EXCLUSION_FIELD)
            info = info if isinstance(info, Mapping) else {}
            url = item.payload.get("contentUrl")
            host = (chat_trace.url_shape(url) or "").partition(":")[0] if url else ""
            why = "|".join(str({**info, "host": host}.get(k) or "") for k in EXCLUSION_LABEL).rstrip("|")
            why += "|" * (3 - why.count("|"))   # the first four fields always, the others when known
            unavailable_reasons[why] = unavailable_reasons.get(why, 0) + 1
            if isinstance(item.payload.get("name"), str):
                for names in (unavailable_names, unavailable_examples.setdefault(why, [])):
                    if len(names) < EXCLUSION_EXAMPLES:
                        names.append(item.payload["name"][:200])
    await rows.close()
    # Only this chat's keys: counting every row of the snapshot made each chat of a FULL run O(snapshot).
    # EXISTS keeps the ownership test a per-row primary-key probe (an OR across an outer join planned a
    # parallel hash join over every chat version and exhausted shared memory, Railway 2026-11-04).
    owned_by_chat = select(ChatItemVersion.id).where(ChatItemVersion.id == SnapshotItem.chat_version_id,
        ChatItemVersion.chat_id == scope.chat_id).exists()
    chat_keys = select(ChatItemVersion.logical_key).where(ChatItemVersion.tenant_id == scope.tenant_id,
        ChatItemVersion.chat_id == scope.chat_id).distinct()
    count = await session.scalar(select(func.count()).select_from(SnapshotItem).where(
        SnapshotItem.snapshot_id == scope.snapshot_id, SnapshotItem.external_id.in_(chat_keys),
        or_(SnapshotItem.extra_data["chat_id"].as_string() == scope.chat_id, owned_by_chat)))
    if count != digest.count:
        raise ChatCatalogueIntegrityError("snapshot/chat links do not exactly match staged logical keys and versions")
    # Parents and child coverage, one message group at a time: a child's key embeds its parent's graph
    # id, so expected, actual and required children never cross groups.
    group = case((ChatItemVersion.item_type.in_(_MESSAGE_TYPES), ChatItemVersion.graph_id),
                 else_=ChatItemVersion.parent_graph_id)
    fields = ("chat_catalogue_expected_children", "attachments", "hostedContents", SOURCE_UNAVAILABLE_FIELD)
    statement = select(ChatInventoryItem.logical_key, ChatItemVersion.item_type, ChatItemVersion.graph_id,
        ChatItemVersion.parent_graph_id, ChatItemVersion.content, SnapshotItem.parent_external_id, group,
        *(cast(ChatItemVersion.payload[name], Text) for name in fields)) \
        .join(ChatItemVersion, ChatItemVersion.id == ChatInventoryItem.version_id) \
        .join(SnapshotItem, and_(SnapshotItem.snapshot_id == scope.snapshot_id,
            SnapshotItem.external_id == ChatInventoryItem.logical_key)) \
        .where(ChatInventoryItem.inventory_id == inventory.id).order_by(group, ChatInventoryItem.logical_key)
    rows = await session.stream(statement.execution_options(yield_per=200))
    manifest_gaps, missing, unmanifested, replies = [], [], [], []
    required = seen = 0

    async def check(members):
        nonlocal required, replies
        parents = {}
        for item in members:
            if item.item_type in _MESSAGE_TYPES:
                parents.setdefault(item.graph_id, set()).add(item.key)
        for item in members:
            if item.parent_graph_id is None:
                if item.link_parent != scope.chat_id:
                    raise ChatCatalogueIntegrityError("snapshot link parent, type, visibility or logical size differs")
            elif item.item_type in _MESSAGE_TYPES:
                replies.append((item.parent_graph_id, item.link_parent))
            elif item.link_parent != _parent_key(scope, item, parents):
                raise ChatCatalogueIntegrityError("snapshot link parent, type, visibility or logical size differs")
        if len(replies) >= 1000:
            await _check_reply_parents(session, inventory, scope, replies)
            replies = []
        count, gaps, absent, extra = _coverage(scope, members)
        required += count
        manifest_gaps.extend(gaps)
        missing.extend(absent)
        unmanifested.extend(extra)

    members, current = [], None
    async for row in rows:
        key, item_type, graph_id, parent_graph_id, content, link_parent, group_key, manifest, attachments, hosted, unavailable = row
        seen += 1
        if members and group_key != current:
            await check(members)
            members = []
        current = group_key
        payload = {}
        if item_type in _MESSAGE_TYPES:
            payload["chat_catalogue_expected_children"] = _json_field(manifest, None)
            payload["attachments"] = _narrow_children(_json_field(attachments, ()))
            payload["hostedContents"] = _narrow_children(_json_field(hosted, ()))
        elif _json_field(unavailable, None) is True:
            payload[SOURCE_UNAVAILABLE_FIELD] = True
        members.append(SimpleNamespace(key=key, item_type=item_type, graph_id=graph_id, parent_graph_id=parent_graph_id,
            payload=payload, content=True if content is not None else None, link_parent=link_parent))
    await rows.close()
    if members:
        await check(members)
    if replies:
        await _check_reply_parents(session, inventory, scope, replies)
    if seen != digest.count:
        raise ChatCatalogueIntegrityError("snapshot/chat links do not exactly match staged logical keys and versions")
    # The same order as one pass over the chat: each parent's manifest gaps in key order, then every
    # missing and every unmanifested child.
    gaps = [gap for _, gap in sorted(manifest_gaps, key=lambda entry: entry[0])]
    gaps += [{"kind": "missing_child", "logical_key": key} for key in sorted(missing)]
    gaps += [{"kind": "unmanifested_child", "logical_key": key} for key in sorted(unmanifested)]
    source_hash, representation_hash = digest.hexdigests()
    return SimpleNamespace(item_count=digest.count, logical_bytes=logical_bytes, primary_item_count=primary_item_count,
        unavailable_item_count=unavailable_item_count, unavailable_reasons=unavailable_reasons,
        unavailable_names=unavailable_names, unavailable_examples=unavailable_examples,
        source_hash=source_hash, representation_hash=representation_hash, durable=durable, required=required, gaps=gaps,
        item_required=item_required, with_content=with_content, uploaded=uploaded)


def _result(attempt, association, inventory, uploaded_bytes=None):
    if uploaded_bytes is None:
        uploaded_bytes = association.uploaded_bytes
    return CaptureResult(association.coverage_status.lower(), inventory.id, attempt.reused_inventory,
        inventory.item_count, inventory.logical_bytes, uploaded_bytes,
        association.started_at, association.finished_at, association.failure_reason)


def _coverage(scope, items):
    """Child coverage of one message group: (required count, (parent key, gap) per manifest gap,
    missing child keys, unmanifested child keys)."""
    actual = {item.key: item for item in items if item.item_type in _CHILD_TYPES}
    expected, gaps = {}, []

    def expect(parent, kind, graph_id, required):
        if kind not in {"CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"} or not isinstance(graph_id, str) or not graph_id.strip() or type(required) is not bool:
            gaps.append((parent.key, {"kind": "invalid_child_manifest", "parent_graph_id": parent.graph_id}))
            return
        key = qualified_chat_item_key(scope.chat_id, kind, graph_id, parent.graph_id)
        if key in expected and expected[key] != required:
            gaps.append((parent.key, {"kind": "conflicting_child_manifest", "logical_key": key}))
        expected[key] = expected.get(key, False) or required

    for parent in items:
        if parent.item_type not in _MESSAGE_TYPES:
            continue
        manifest = parent.payload.get("chat_catalogue_expected_children")
        if not isinstance(manifest, Mapping) or manifest.get("complete") is not True or not isinstance(manifest.get("items"), (tuple, list)):
            gaps.append((parent.key, {"kind": "incomplete_child_manifest", "parent_graph_id": parent.graph_id}))
        else:
            for entry in manifest["items"]:
                if not isinstance(entry, Mapping):
                    gaps.append((parent.key, {"kind": "invalid_child_manifest", "parent_graph_id": parent.graph_id}))
                    continue
                expect(parent, entry.get("item_type"), entry.get("graph_id"), entry.get("requires_content"))
        for field, kind in (("attachments", "CHAT_ATTACHMENT"), ("hostedContents", "CHAT_HOSTED_CONTENT")):
            children = parent.payload.get(field, ())
            if not isinstance(children, (tuple, list)):
                gaps.append((parent.key, {"kind": "invalid_child_manifest", "parent_graph_id": parent.graph_id}))
                continue
            for child in children:
                if not isinstance(child, Mapping):
                    gaps.append((parent.key, {"kind": "invalid_child_manifest", "parent_graph_id": parent.graph_id}))
                    continue
                expect(parent, kind, child.get("id"), kind == "CHAT_HOSTED_CONTENT" or not metadata_only_attachment(child))
    unavailable = {key for key, item in actual.items() if item.content is None and
                   isinstance(item.payload, Mapping) and item.payload.get(SOURCE_UNAVAILABLE_FIELD) is True}
    required_keys = {key for key, required in expected.items() if required and key not in unavailable}
    required_keys.update(item.key for item in items if item.content is not None)
    return len(required_keys), gaps, set(expected) - set(actual), set(actual) - set(expected)


def _counters(staged):
    """Per-inventory counts settlement sums one row per chat instead of re-reading every message."""
    counters = {"primary_item_count": staged.primary_item_count, "unavailable_item_count": staged.unavailable_item_count}
    if staged.unavailable_reasons:
        counters.update(unavailable_reasons=staged.unavailable_reasons, unavailable_names=staged.unavailable_names,
                        unavailable_examples=staged.unavailable_examples)
    return counters


async def publish_inventory(session, *, lease: CaptureLease, copy_evidence=None) -> CaptureResult:
    """Validate the staged inventory once and publish it. Entry into ``_attempt`` inside the lease is the
    fence: the attempt row stays locked to commit, so a rival begin_capture, the keeper and GC wait or
    skip it, and a publish outliving the lease still finishes. ``copy_evidence`` = (started_at, expected
    item count or None) publishes a capture copied from already published ones (member copy, reuse,
    changed-only): its evidence is this validation, and a gap, count or content mismatch raises
    ChatCatalogueIntegrityError."""
    attempt, scope = await _attempt(session, lease, terminal_ok=True)
    association = await session.get(SnapshotChatInventory, (scope.snapshot_id, scope.chat_id))
    if association is not None:
        if association.capture_attempt_id != attempt.id or attempt.state not in _TERMINAL:
            raise ChatCatalogueConflict("snapshot chat already has another terminal capture")
        inventory = await session.get(ChatInventory, association.inventory_id)
        return _result(attempt, association, inventory)
    if attempt.state in _TERMINAL:
        raise ChatCatalogueIntegrityError("terminal capture has no snapshot association")
    inventory = await _locked(session, ChatInventory, ChatInventory.id == attempt.staged_inventory_id)
    if (inventory is None or inventory.state != "STAGING" or inventory.capture_attempt_id != attempt.id or
        inventory.tenant_id != scope.tenant_id or inventory.chat_id != scope.chat_id or
        inventory.authentication_context_sha256 != authentication_context_fingerprint(scope)):
        raise ChatCatalogueIntegrityError("staged inventory scope differs")
    clock = time.monotonic()
    staged = await _staged(session, inventory, scope)
    source_hash, representation_hash = staged.source_hash, staged.representation_hash
    now = await session.scalar(select(func.clock_timestamp()))
    if copy_evidence is not None:
        started, count = copy_evidence
        if (staged.gaps or (count is not None and count != staged.item_count) or
                (staged.required, staged.durable) != (staged.item_required, staged.with_content)):
            raise ChatCatalogueIntegrityError("copied capture does not verify complete")
        # max(): the worker's clock may run ahead of the database's.
        attempt.evidence = _evidence_json(CaptureEvidence(True, True, source_hash, source_hash, 0, staged.required,
            staged.durable, 0, started, max(started, now), observation_hash_version=inventory.observation_hash_version))
        attempt.evidence_history = [*(attempt.evidence_history or []), attempt.evidence]
        attempt.state = "VERIFYING"
    evidence = _evidence(attempt.evidence)
    if evidence is not None and evidence.observation_hash_version != inventory.observation_hash_version:
        raise ChatCatalogueIntegrityError("observation evidence version differs from inventory")
    durable, required, gaps = staged.durable, staged.required, staged.gaps
    complete = (not attempt.failure_reason and evidence is not None and evidence.satisfies_completeness_conditions and
                evidence.membership_sha256 == source_hash and evidence.required_content_count == required and
                evidence.durable_content_count == durable and required == durable and not gaps)
    started = evidence.started_at if evidence else attempt.created_at
    finished = evidence.finished_at if evidence else now
    reason = None if complete else attempt.failure_reason or incomplete_reason(
        evidence, attempt.evidence_history, gaps=gaps, required=required, durable=durable, source_hash=source_hash)
    # Logged once decided: a refused chat's FAILED publish read like a save (Azure rehearsal 2026-12-04).
    logger.info("chat_publish_validated snapshot=%s attempt_id=%s chat=%s items=%s seconds=%.1f outcome=%s reason=%s",
                scope.snapshot_id, attempt.id, scope.chat_id, staged.item_count, time.monotonic() - clock,
                "published" if complete else "partial" if staged.item_count else "failed", reason)
    if not complete and not staged.item_count:
        attempt.state, attempt.failure_reason = "FAILED", reason
        await session.flush()
        return CaptureResult("failed", None, False, 0, 0, 0, started, finished, reason)
    inventory.membership_sha256 = source_hash
    inventory.representation_sha256 = representation_hash
    inventory.item_count = staged.item_count
    inventory.logical_bytes = staged.logical_bytes
    inventory.evidence = {**(attempt.evidence or {}), "validation_gaps": gaps,
        "persisted_required_content_count": required, "persisted_durable_content_count": durable,
        "persisted_membership_sha256": source_hash, **_counters(staged)}
    inventory.failure_reason = reason
    await session.flush()
    chosen = inventory
    if complete:
        identity = (ChatInventory.tenant_id == scope.tenant_id, ChatInventory.chat_id == scope.chat_id,
            ChatInventory.authentication_context_sha256 == authentication_context_fingerprint(scope),
            ChatInventory.observation_hash_version == inventory.observation_hash_version,
            ChatInventory.membership_sha256 == source_hash, ChatInventory.representation_sha256 == representation_hash,
            ChatInventory.state == "COMPLETE")
        chosen = await _locked(session, ChatInventory, *identity)
        if chosen is None:
            try:
                async with session.begin_nested():
                    await session.execute(update(ChatInventory).where(ChatInventory.id == inventory.id).values(state="COMPLETE"))
                chosen = inventory
            except IntegrityError as exc:
                if "uq_chat_complete_inventory" not in str(exc.orig):
                    raise
                chosen = await _locked(session, ChatInventory, *identity)
                if chosen is None:
                    raise ChatCatalogueIntegrityError("complete inventory conflict has no winner") from exc
        if chosen.id != inventory.id:
            total, same = (await session.execute(text(
                "SELECT count(*), count(s.logical_key) FROM chat_inventory_items c LEFT JOIN chat_inventory_items s "
                "ON s.inventory_id = :staged AND s.logical_key = c.logical_key AND s.version_id = c.version_id "
                "WHERE c.inventory_id = :chosen"), {"staged": inventory.id, "chosen": chosen.id})).one()
            if not total == same == staged.item_count:
                raise ChatCatalogueIntegrityError("reusable inventory membership differs")
            if any((chosen.evidence or {}).get(key) != value for key, value in _counters(staged).items()):
                chosen.evidence = {**(chosen.evidence or {}), **_counters(staged)}
            attempt.reused_inventory = True
            attempt.staged_inventory_id = chosen.id
            await session.flush()
            await session.execute(delete(ChatInventory).where(ChatInventory.id == inventory.id))
    else:
        inventory.state = "PARTIAL"
    association = SnapshotChatInventory(snapshot_id=scope.snapshot_id, chat_id=scope.chat_id,
        tenant_id=scope.tenant_id, inventory_id=chosen.id, capture_attempt_id=attempt.id,
        coverage_status="COMPLETE" if complete else "PARTIAL", started_at=started, finished_at=finished, failure_reason=reason)
    session.add(association)
    attempt.state = "PUBLISHED" if complete else "PARTIAL"
    attempt.failure_reason = reason
    uploaded = staged.uploaded
    association.uploaded_bytes = uploaded
    await session.flush()
    return _result(attempt, association, chosen, uploaded)


async def publish_unchanged_inventory(session, *, lease: CaptureLease, inventory_id, source_snapshot_id,
                                      evidence: dict, history: list) -> CaptureResult | None:
    """Publish this capture as the scope's unchanged COMPLETE inventory, copying the snapshot rows its
    earlier publication wrote inside the database (no payload round trip, no re-hash). Re-staging an
    unchanged chat cost a median 5.8 s (Railway 2026-11-05: 1,115 chats, most of a 25-minute
    incremental). Returns None, with nothing written, unless that publication still holds exactly
    the inventory's rows."""
    attempt, scope = await _attempt(session, lease)
    try:
        observed = _evidence(evidence)
    except (KeyError, TypeError, ValueError):
        observed = None
    inventory = await _locked(session, ChatInventory, ChatInventory.id == inventory_id, shared=True)
    if (observed is None or inventory is None or inventory.state != "COMPLETE" or inventory.tenant_id != scope.tenant_id or
            inventory.chat_id != scope.chat_id or
            inventory.authentication_context_sha256 != authentication_context_fingerprint(scope)):
        return None
    nested = await session.begin_nested()
    copied = (await session.execute(text("""
        INSERT INTO snapshot_items (id, snapshot_id, tenant_id, external_id, parent_external_id, item_type, name,
            folder_path, content_hash, content_checksum, content_size, blob_path, encryption_key_id, backup_version,
            metadata, is_deleted, backend_id, chat_version_id, created_at)
        SELECT gen_random_uuid(), :snapshot, si.tenant_id, si.external_id, si.parent_external_id, si.item_type, si.name,
            :folder, si.content_hash, si.content_checksum, si.content_size, si.blob_path, si.encryption_key_id,
            si.backup_version, si.metadata, si.is_deleted, si.backend_id, si.chat_version_id, now() AT TIME ZONE 'utc'
        FROM chat_inventory_items ii """ + _SOURCE_ROW + """
        WHERE ii.inventory_id = :inventory"""),
        {"snapshot": scope.snapshot_id, "folder": attempt.folder_path, "inventory": inventory.id,
         "source": str(source_snapshot_id)})).rowcount
    if copied != inventory.item_count:
        await nested.rollback()
        return None
    await nested.commit()
    staged_id = attempt.staged_inventory_id
    attempt.evidence, attempt.evidence_history = evidence, [*(attempt.evidence_history or []), *history, evidence]
    attempt.reused_inventory, attempt.staged_inventory_id = True, inventory.id
    await session.flush()
    await session.execute(delete(ChatInventory).where(ChatInventory.id == staged_id))
    association = SnapshotChatInventory(snapshot_id=scope.snapshot_id, chat_id=scope.chat_id,
        tenant_id=scope.tenant_id, inventory_id=inventory.id, capture_attempt_id=attempt.id, coverage_status="COMPLETE",
        started_at=observed.started_at, finished_at=observed.finished_at, failure_reason=None,
        uploaded_bytes=0)
    session.add(association)
    attempt.state = "PUBLISHED"
    await session.flush()
    return _result(attempt, association, inventory, 0)


def chat_overlay_enabled(env=None) -> bool:
    """``CHAT_OVERLAY_ENABLED`` = 0/false/no/off copies every unchanged chat's rows forward as before.
    Every catalogue reader goes through snapshot_items_effective / shared.snapshot_reuse.chat_rows."""
    flag = str((os.environ if env is None else env).get("CHAT_OVERLAY_ENABLED", "") or "").strip().lower()
    return flag not in ("0", "false", "no", "off")


def chat_overlay_diff_rule() -> bool:
    """CHAT_OVERLAY_DIFF_RULE (P2.1, off by default): decide on the source's compacted diff before writing,
    only on a clean catalogue base, and build an overlay on runs that link nothing (no cursor, every chat
    changed or due). Off: the post-write ratio over whole changed chats, and zero-link runs copy."""
    return os.getenv("CHAT_OVERLAY_DIFF_RULE", "false").strip().lower() in ("1", "true", "yes", "on")


def _env_float(name, default):
    try:
        return float(os.environ.get(name) or default)
    except ValueError:
        return default


_CHAT_ROW_TYPES = ["TEAMS_CHAT_MESSAGE", "CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"]
# The ``source`` snapshot's row of inventory entry ``ii`` (through snapshot_items_effective). The OFFSET 0 fence
# is load-bearing: it keeps this a per-entry index probe of (snapshot_id, external_id). As a plain join the
# planner read the whole source set, and copy_versions re-read it once per key (40k rows: 50 keys, 573 ms).
# The version is compared outside the fence, so the probe cannot use ix_snapshot_items_chat_version_id
# (every retained copy of the version: grows with history).
# snapshot_items_effective's query with its overlay checks fenced too (shared.archive_capture.POINT_PRIOR_ITEMS):
# without statistics the planner read every row the source overlay owns, once per entry.
_SOURCE_ROW = ("JOIN LATERAL (SELECT si.* FROM ("
               + _EFFECTIVE_ITEMS.format(snapshot="CAST(:source AS uuid)", fence=" OFFSET 0")
               + ") si WHERE si.external_id = ii.logical_key OFFSET 0) si ON si.chat_version_id = ii.version_id ")
# The linked chats (``c``: inventory, this snapshot's folder) and their inventory entries (``ii``). The
# OFFSET 0 fence keeps ``ii`` a primary-key range read per linked chat. As a plain join, stale statistics let
# the planner read every inventory ever published and probe the source once per entry before joining the
# chats (customer stall 2026-12-16; 670k entries x 6,278 chats: 377 s for one statement in a test schema).
_LINKED = ("FROM unnest(CAST(:inventories AS uuid[]), CAST(:folders AS text[])) AS c(inventory_id, folder) "
           "CROSS JOIN LATERAL (SELECT ii.logical_key, ii.version_id FROM chat_inventory_items ii "
           "WHERE ii.inventory_id = c.inventory_id OFFSET 0) ii ")
_COPY_LINKED = ("""INSERT INTO snapshot_items (id, snapshot_id, tenant_id, external_id, parent_external_id, item_type,
        name, folder_path, content_hash, content_checksum, content_size, blob_path, encryption_key_id, backup_version,
        metadata, is_deleted, backend_id, chat_version_id, created_at)
    SELECT gen_random_uuid(), :snapshot, si.tenant_id, si.external_id, si.parent_external_id, si.item_type, si.name,
        c.folder, si.content_hash, si.content_checksum, si.content_size, si.blob_path, si.encryption_key_id,
        si.backup_version, si.metadata, si.is_deleted, si.backend_id, si.chat_version_id, now() AT TIME ZONE 'utc' """
    + _LINKED)
# The base row an entry of a linked chat inherits: same key, version and folder. OFFSET 0 fence, as in
# _SOURCE_ROW: one (snapshot_id, external_id) probe per entry, never a scan of the base's rows.
_INHERITED = ("(SELECT 1 FROM (SELECT b.chat_version_id, b.folder_path FROM snapshot_items b WHERE b.snapshot_id = :base "
              "AND b.external_id = ii.logical_key OFFSET 0) b WHERE b.chat_version_id = ii.version_id AND b.folder_path = c.folder)")
# The base's chat rows: one per entry of each published chat's inventory.
_BASE_ROWS = ("(SELECT COALESCE(sum(ci.item_count), 0) FROM snapshot_chat_inventories b JOIN chat_inventories ci "
              "ON ci.id = b.inventory_id WHERE b.snapshot_id = :base)")
# Rows of types the overlay function would not inherit, found by four index probes of (snapshot_id, item_type)
# around the chat types rather than by reading the base's range.
_OTHER_TYPES = " OR ".join(f"EXISTS (SELECT 1 FROM snapshot_items WHERE snapshot_id = :base AND {gap})" for gap in (
    "item_type < 'CHAT_ATTACHMENT'", "item_type > 'CHAT_ATTACHMENT' AND item_type < 'CHAT_HOSTED_CONTENT'",
    "item_type > 'CHAT_HOSTED_CONTENT' AND item_type < 'TEAMS_CHAT_MESSAGE'", "item_type > 'TEAMS_CHAT_MESSAGE'"))


async def _overlay_unchanged(session, params, expected) -> bool:
    """Make the in-progress snapshot an overlay of the full base behind ``params['source']`` (itself, or
    the base of the overlay it is) instead of copying the linked chats' rows: a chat published in the base with
    the same inventory and folder is inherited whole; any other linked chat (changed since the base, renamed
    folder) inherits the entries the base holds and copies the rest; every other row of the base's chats is
    recorded as a removal, so snapshot_items_effective() equals the full copy. Work is O(linked chats + base
    chats + rows of chats changed since the base), never O(rows). Same compaction rules as mail
    (shared.mail_overlay): base COMPLETED/PARTIAL, one level, at most CHAT_OVERLAY_MAX_AGE_DAYS old,
    own + removed rows at most CHAT_OVERLAY_MAX_RATIO x the base's chat rows. False, with nothing
    written, when the caller must copy (an already-overlaid snapshot of a resumed turn copies too).
    ponytail: both fallbacks make the caller copy every linked chat's rows in one statement, O(chat set):
    the age cap once a week per resource that changed (that copy is retained for the retention period), and the
    ratio once own + removed (changes since the base, whole changed chats counted) pass that share of the base,
    so at most 1/ratio x the change work it follows. The age cap is load-bearing: it bounds the per-entry
    re-match of chats changed since the base (paid every run) and the overlays retention rebases, O(rows) each,
    when the base expires. The weekly full read (CHAT_INCREMENTAL_RECONCILE_HOURS) is O(chat set) a week too.
    Dropping the weekly copy needs per-chat or multi-level bases, shared with mail/SharePoint/archive overlays."""
    p = dict(params, active=sorted(_ACTIVE), snapshot=str(params["snapshot"]), source=str(params["source"]))
    target = (await session.execute(text(
        "SELECT created_at FROM snapshots WHERE id = :snapshot AND status = 'IN_PROGRESS' "
        "AND reuse_of_snapshot_id IS NULL AND overlay_base_id IS NULL AND extra_data->>'cancelled_at' IS NULL "
        "FOR NO KEY UPDATE"), p)).first()
    source = (await session.execute(text("SELECT id, overlay_base_id, resource_id FROM snapshots WHERE id = :source"),
                                    p)).first()
    if target is None or source is None:
        return False
    p["base"] = str(source.overlay_base_id or source.id)
    # KEY SHARE: retention's DELETE of the base waits for this transaction, then sees the dependent.
    base = (await session.execute(text(
        "SELECT created_at, extra_data->>'chat_inventory_format' AS format FROM snapshots "
        "WHERE id = :base AND status IN ('COMPLETED', 'PARTIAL') "
        "AND reuse_of_snapshot_id IS NULL AND overlay_base_id IS NULL AND extra_data->>'cancelled_at' IS NULL "
        "FOR KEY SHARE"), p)).first()
    max_age = _env_float("CHAT_OVERLAY_MAX_AGE_DAYS", 7.0)
    if base is None or (target.created_at - base.created_at).total_seconds() > max_age * 86400:
        return False
    # Every base row must be a published chat's (which publish checks): a base capture still ACTIVE, or one
    # suspended and never resumed (CHAT_CAPTURE_RESUME), may hold staged rows no association owns, which an
    # overlay would inherit. Only a copy is exact then.
    if await session.scalar(text("SELECT EXISTS (SELECT 1 FROM chat_capture_attempts WHERE snapshot_id = :base "
                                 "AND (state = ANY(CAST(:active AS text[])) OR (state = 'SUPERSEDED' "
                                 "AND failure_reason = 'resumable')))"), p) or await session.scalar(text(
                                 "SELECT " + _OTHER_TYPES), p):
        return False
    ratio, diff_rule = _env_float("CHAT_OVERLAY_MAX_RATIO", 0.25), chat_overlay_diff_rule()
    if diff_rule:
        # A legacy base has no associations, so no removal would hide its rows. Every row must be an
        # association's (Σ item_count, by the uq index): counted once per base, when it is the source; a later
        # overlay's source was built on this base by the same check. Then the decision is the source's own
        # compacted diff against the base, O(that diff), before anything is written.
        # ponytail: an overlay source built before the flag vouches for its base unchecked (as today); such
        # bases age out within CHAT_OVERLAY_MAX_AGE_DAYS. A per-base marker would close it if ever needed.
        base_rows = int(await session.scalar(text("SELECT " + _BASE_ROWS), p))
        if base.format != "1" or not base_rows:
            return False
        if p["base"] == str(source.id):
            prior_diff = 0
            if await session.scalar(text("SELECT count(*) FROM snapshot_items WHERE snapshot_id = :base"), p) != base_rows:
                logger.info("chat_overlay_base_mismatch snapshot=%s base=%s base_rows=%s", p["snapshot"], p["base"], base_rows)
                return False
        else:
            prior_diff = await session.scalar(text(
                "SELECT (SELECT count(*) FROM snapshot_items WHERE snapshot_id = :source) "
                "+ (SELECT count(*) FROM snapshot_overlay_removals WHERE snapshot_id = :source)"), p)
        if prior_diff > ratio * base_rows:
            logger.info("chat_overlay_diff_declined snapshot=%s base=%s prior_diff=%s base_rows=%s",
                        p["snapshot"], p["base"], prior_diff, base_rows)
            return False
    nested = await session.begin_nested()
    await session.execute(text("UPDATE snapshots SET overlay_base_id = :base WHERE id = :snapshot"), p)
    # A linked chat whose base association has the same inventory and folder is inherited whole, without
    # touching its rows (the base holds exactly them; _point_at_source relies on the same rule).
    whole_rows = (await session.execute(text(
        "SELECT c.chat_id, c.inventory_id, ci.item_count FROM unnest(CAST(:chats AS text[]), CAST(:inventories AS uuid[]), "
        "CAST(:folders AS text[])) AS c(chat_id, inventory_id, folder) "
        "JOIN snapshot_chat_inventories b ON b.snapshot_id = :base AND b.chat_id = c.chat_id AND b.inventory_id = c.inventory_id "
        "JOIN chat_capture_attempts a ON a.id = b.capture_attempt_id AND a.folder_path = c.folder "
        "JOIN chat_inventories ci ON ci.id = c.inventory_id"), p)).all()
    whole = {chat: count for chat, _, count in whole_rows}
    # Any other linked chat (changed since the base, renamed folder) is matched per entry: an entry the base
    # holds (same key, version, folder) is inherited, any other is copied. Whole-chat copying re-wrote every
    # message of a chat changed once since the base on every later run (Railway 2026-11-06: 4,084 identical
    # rows + 4,084 removals on a no-change run).
    rest = [i for i, chat in enumerate(p["chats"]) if chat not in whole]
    q = dict(p, whole=[chat for chat, _, _ in whole_rows], whole_ids=[iid for _, iid, _ in whole_rows],
             **{key: [p[key][i] for i in rest] for key in ("chats", "inventories", "folders")})
    inherited = await session.scalar(text("SELECT count(*) " + _LINKED + "WHERE EXISTS " + _INHERITED), q)
    copied = (await session.execute(text(_COPY_LINKED + _SOURCE_ROW + "WHERE NOT EXISTS " + _INHERITED), q)).rowcount
    if sum(whole.values()) + inherited + copied != expected:
        await nested.rollback()
        raise ChatCatalogueIntegrityError("unchanged chats' earlier rows differ from their inventories")
    inherited += sum(whole.values())
    # Removed: the rows of every other base chat (changed, out of scope, linked per entry) that no linked entry
    # inherits. Recorded even beside an own row: the own row wins, compaction drops an identical pair, and a
    # superseded capture's deleted rows can never uncover the base's.
    removed = (await session.execute(text(
        "INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id) "
        # Subtract the exact inherited associations in one set operation. With stale
        # statistics a correlated anti-join rescanned thousands of IDs per base chat.
        # Only the remaining associations can touch individual items.
        "SELECT :snapshot, b.item_type, b.external_id FROM (SELECT ba.chat_id, ba.inventory_id "
        "  FROM snapshot_chat_inventories ba WHERE ba.snapshot_id = :base "
        "  EXCEPT SELECT * FROM unnest(CAST(:whole AS text[]), CAST(:whole_ids AS uuid[]))) ba "
        # OFFSET 0, as in _LINKED: one primary-key range read per remaining base chat, never every inventory.
        "CROSS JOIN LATERAL (SELECT bi.logical_key, bi.version_id FROM chat_inventory_items bi "
        "  WHERE bi.inventory_id = ba.inventory_id OFFSET 0) bi "
        "JOIN LATERAL (SELECT b.item_type, b.external_id, b.chat_version_id, b.folder_path FROM snapshot_items b "
        "  WHERE b.snapshot_id = :base AND b.external_id = bi.logical_key OFFSET 0) b ON b.chat_version_id = bi.version_id "
        "LEFT JOIN unnest(CAST(:chats AS text[]), CAST(:inventories AS uuid[]), CAST(:folders AS text[])) "
        "  AS c(chat_id, inventory_id, folder) ON c.chat_id = ba.chat_id "
        "WHERE NOT (c.folder IS NOT DISTINCT FROM b.folder_path AND EXISTS (SELECT 1 FROM chat_inventory_items ci "
        "  WHERE ci.inventory_id = c.inventory_id AND ci.logical_key = b.external_id AND ci.version_id = b.chat_version_id)) "
        "ON CONFLICT DO NOTHING"), q)).rowcount
    own, base_rows = (await session.execute(text(
        "SELECT (SELECT count(*) FROM snapshot_items WHERE snapshot_id = :snapshot), "
        + _BASE_ROWS), p)).one()
    if not diff_rule and own + removed > ratio * int(base_rows):
        await nested.rollback()
        logger.info("chat_overlay_compaction snapshot=%s base=%s own=%s removed=%s base_rows=%s",
                    p["snapshot"], p["base"], own, removed, base_rows)
        return False
    await session.execute(text(
        "UPDATE snapshots SET extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) || jsonb_build_object("
        "'chat_overlay_base', CAST(:base AS text), 'chat_overlay_prior', CAST(:source AS text)))::json "
        "WHERE id = :snapshot"), p)
    await nested.commit()
    logger.info("chat_overlay_built snapshot=%s base=%s inherited=%s copied=%s removed=%s base_rows=%s",
                p["snapshot"], p["base"], inherited, copied, removed, base_rows)
    return True


async def compact_chat_overlay(session, snapshot_id) -> int:
    """Chats captured after the overlay was built (changed this run) were removed from the base whole and
    staged whole. Drop each staged row the base holds identically, and its removal, so it is inherited:
    the overlay keeps only what changed. snapshot_items_effective() is the same before and after.
    Idempotent. ponytail: the staging write is still O(changed chat) once, on the day it changes;
    skipping it needs the overlay decision before staging."""
    base = await session.scalar(text("SELECT overlay_base_id FROM snapshots WHERE id = :s"), {"s": snapshot_id})
    if base is None:
        return 0
    dropped = (await session.execute(text(
        "WITH dup AS (DELETE FROM snapshot_items own "
        "  WHERE own.snapshot_id = :s AND own.item_type = ANY(CAST(:types AS text[])) "
        # OFFSET 0: one base probe per own row, never a join over every base row.
        "    AND EXISTS (SELECT 1 FROM snapshot_items b WHERE b.snapshot_id = :base AND b.item_type = own.item_type "
        "    AND b.external_id = own.external_id "
        "    AND b.chat_version_id IS NOT DISTINCT FROM own.chat_version_id AND b.folder_path IS NOT DISTINCT FROM own.folder_path "
        "    AND b.blob_path IS NOT DISTINCT FROM own.blob_path AND b.parent_external_id IS NOT DISTINCT FROM own.parent_external_id "
        "    AND b.is_deleted IS NOT DISTINCT FROM own.is_deleted AND b.backend_id IS NOT DISTINCT FROM own.backend_id OFFSET 0) "
        "  RETURNING own.item_type, own.external_id) "
        "DELETE FROM snapshot_overlay_removals r USING dup "
        "WHERE r.snapshot_id = :s AND r.item_type = dup.item_type AND r.external_id = dup.external_id"),
        {"s": str(snapshot_id), "base": str(base), "types": _CHAT_ROW_TYPES})).rowcount
    if chat_overlay_diff_rule():
        # What the point keeps against its base (O(diff) counts): the changed rows per run, which sizes the base age.
        own, removals, base_rows = (await session.execute(text(
            "SELECT (SELECT count(*) FROM snapshot_items WHERE snapshot_id = :s), "
            "(SELECT count(*) FROM snapshot_overlay_removals WHERE snapshot_id = :s), " + _BASE_ROWS),
            {"s": str(snapshot_id), "base": str(base)})).one()
        logger.info("chat_overlay_compacted snapshot=%s base=%s own=%s removals=%s base_rows=%s",
                    snapshot_id, base, own, removals, base_rows)
    return dropped


async def publish_unchanged_inventories(session, *, scopes, links, folders, source_snapshot_id, only=None) -> set | None:
    """Publish many chats of one snapshot as their unchanged COMPLETE inventories in one transaction:
    attempts and associations as multi-row inserts, rows copied from their publication in
    ``source_snapshot_id`` with one statement. The per-user delta feed showed these chats unchanged;
    one by one, 1,107 linked chats took 6-12 min per user (Railway 2026-11-05). ``links``: chat id ->
    (inventory id, evidence, history). Returns the published chat ids; chats already attempted in
    this snapshot or whose inventory no longer matches are left out for the per-chat path.
    ``only="overlay"``: build the overlay or write nothing and return None; ``only="copy"``: copy the rows
    (the caller bounds ``links`` per transaction); default: the overlay, else the copy."""
    if not links:
        return set()
    first = scopes[next(iter(links))]
    parents = await _lock_scope(session, first)
    await _eligible(session, first, parents)
    job, snapshot, _ = parents
    wanted = list(links)
    # One array parameter each: asyncpg caps a statement at 32,767 parameters (scale check CHATPATH).
    chats = bindparam(None, wanted, type_=ARRAY(Text))
    taken = set((await session.scalars(select(ChatCaptureAttempt.chat_id).where(
        ChatCaptureAttempt.snapshot_id == first.snapshot_id, ChatCaptureAttempt.chat_id == any_(chats)))).all())
    taken |= set((await session.scalars(select(SnapshotChatInventory.chat_id).where(
        SnapshotChatInventory.snapshot_id == first.snapshot_id, SnapshotChatInventory.chat_id == any_(chats)))).all())
    inventories = {inventory.id: inventory for inventory in (await session.scalars(select(ChatInventory).where(
        ChatInventory.id == any_(bindparam(None, list({links[cid][0] for cid in wanted}), type_=ARRAY(PGUUID(as_uuid=True)))))
        .with_for_update(read=True, key_share=True))).all()}
    now = await session.scalar(select(func.clock_timestamp()))
    attempts, associations, chosen, expected = [], [], [], 0
    for cid in wanted:
        scope, (inventory_id, evidence, history) = scopes[cid], links[cid]
        inventory = inventories.get(inventory_id)
        try:
            observed = _evidence(evidence)
        except (KeyError, TypeError, ValueError):
            observed = None
        if (cid in taken or observed is None or inventory is None or inventory.state != "COMPLETE" or
                inventory.chat_id != cid or inventory.tenant_id != scope.tenant_id or scope.partition_id is not None or
                scope.snapshot_id != first.snapshot_id or
                inventory.authentication_context_sha256 != authentication_context_fingerprint(scope)):
            continue
        attempt_id = uuid4()
        attempts.append(dict(id=attempt_id, snapshot_id=scope.snapshot_id, resource_id=scope.resource_id,
            tenant_id=scope.tenant_id, chat_id=cid, folder_path=folders[cid], principal_id=scope.principal_id,
            permission_scope_hash=scope.permission_scope_hash,
            authentication_context_sha256=inventory.authentication_context_sha256, backend_id=scope.backend_id,
            partition_id=None, snapshot_lease_token=int(snapshot.lease_token or 0),
            job_lease_token=int(job.lease_token or 0), partition_lease_token=None, generation=1, state="PUBLISHED",
            expires_at=now + timedelta(minutes=5), staged_inventory_id=inventory.id, evidence=evidence,
            evidence_history=[*history, evidence], failure_reason=None, reused_inventory=True))
        associations.append(dict(snapshot_id=scope.snapshot_id, chat_id=cid, tenant_id=scope.tenant_id,
            inventory_id=inventory.id, capture_attempt_id=attempt_id, coverage_status="COMPLETE",
            started_at=observed.started_at, finished_at=observed.finished_at, failure_reason=None, uploaded_bytes=0))
        chosen.append((cid, inventory.id, folders[cid]))
        expected += inventory.item_count
    if not chosen:
        return set()
    nested = await session.begin_nested() if only == "overlay" else None
    for start in range(0, len(attempts), 500):  # ~22 binds a row; Postgres allows 32,767 per statement
        await session.execute(insert(ChatCaptureAttempt.__table__).values(attempts[start:start + 500]))
        await session.execute(insert(SnapshotChatInventory.__table__).values(associations[start:start + 500]))
    params = {"snapshot": first.snapshot_id, "source": str(source_snapshot_id), "chats": [cid for cid, _, _ in chosen],
              "inventories": [inventory_id for _, inventory_id, _ in chosen],
              "folders": [folder for _, _, folder in chosen]}
    if only != "copy" and chat_overlay_enabled() and await _overlay_unchanged(session, params, expected):
        if nested is not None:
            await nested.commit()
        return {cid for cid, _, _ in chosen}
    if nested is not None:
        await nested.rollback()
        return None
    copied = (await session.execute(text(_COPY_LINKED + _SOURCE_ROW), params)).rowcount
    if copied != expected:
        raise ChatCatalogueIntegrityError("unchanged chats' earlier rows differ from their inventories")
    return {cid for cid, _, _ in chosen}


async def suspend_capture(session, *, lease, claim, unit_key, next_eligible_at):
    """Supersede only this unpublished attempt and retain its pending receipt."""
    from shared import provider_work
    from shared.models import ProviderWorkUnit
    await provider_work._owned(session, claim)
    attempt, scope = await _attempt(session, lease)
    if (attempt.snapshot_id != claim.snapshot_id or attempt.partition_id != claim.partition_id
            or await session.get(SnapshotChatInventory, (attempt.snapshot_id, attempt.chat_id))):
        raise ChatCatalogueConflict("published or unrelated capture cannot suspend")
    if resume_enabled():
        # O(1): the staged rows stay for the next turn's resume_capture (finding D[11]: deleting a
        # large chat's rows outlasted the 10 s cancel cleanup). begin_capture or the leaf's finish
        # drop them when no turn continues this capture.
        reason = RESUMABLE
    else:
        await drop_attempt_links(session, attempt.snapshot_id, attempt.staged_inventory_id)
        reason = 'provider_deferred'
    unit = await provider_work.record_unit_checkpoint(session, claim, unit_key=unit_key, kind='chat')
    unit.next_eligible_at = next_eligible_at
    unit.error = {'code': 'provider_deferred', 'capture_attempt_id': str(attempt.id)}
    attempt.state, attempt.failure_reason = 'SUPERSEDED', reason
    attempt.evidence_history = [*(attempt.evidence_history or []),
        {'provider_deferred': True, 'next_eligible_at': next_eligible_at.isoformat()}]
    await session.flush()


async def abort_capture(session, *, lease: CaptureLease, reason: str) -> None:
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("abort reason is required")
    attempt, _ = await _attempt(session, lease)
    attempt.failure_reason = reason
    await session.flush()
    await publish_inventory(session, lease=lease)


async def materialize_chat_items(session, items: list) -> list:
    """Return detached item-shaped objects; never mutate tracked ORM rows."""
    ids = {item.chat_version_id for item in items if item.chat_version_id is not None}
    versions = {v.id: v for v in (await session.scalars(select(ChatItemVersion).where(ChatItemVersion.id.in_(ids)))).all()} if ids else {}
    snapshot_ids = {item.snapshot_id for item in items}
    snapshots = {s.id: s for s in (await session.scalars(select(Snapshot).where(Snapshot.id.in_(snapshot_ids)))).all()} if snapshot_ids else {}
    object_ids = {v.object_id for v in versions.values() if v.object_id is not None}
    objects = {obj.id: obj for obj in (await session.scalars(select(ChatBlobObject).where(ChatBlobObject.id.in_(object_ids)))).all()} if object_ids else {}
    result = []
    for item in items:
        values = {prop.key: getattr(item, prop.key) for prop in SnapshotItem.__mapper__.column_attrs}
        if item.chat_version_id is None:
            if (snapshots[item.snapshot_id].extra_data or {}).get("chat_inventory_format") == 1:
                raise ChatCatalogueIntegrityError("new-format snapshot link has no captured version")
            values["extra_data"] = deepcopy(item.extra_data or {})
        else:
            version = versions.get(item.chat_version_id)
            if version is None or version.tenant_id != item.tenant_id:
                raise ChatCatalogueIntegrityError("snapshot link has no owned captured version")
            captured = _captured(version)
            if canonical_version_fingerprint(tenant_id=version.tenant_id, chat_id=version.chat_id, item=captured) != version.version_sha256:
                raise ChatCatalogueIntegrityError("captured version content differs from its canonical hash")
            if item.external_id != qualified_chat_item_key(version.chat_id, version.item_type, version.graph_id, version.parent_graph_id):
                raise ChatCatalogueIntegrityError("snapshot link identity differs from captured version")
            payload = _payload(captured.payload)
            payload.pop("chat_catalogue_expected_children", None)
            metadata = ({"raw": payload, "chatId": version.chat_id} if version.item_type in _MESSAGE_TYPES
                        else {**payload, "chat_id": version.chat_id, "parent_item_id": version.parent_graph_id,
                            "content_type": payload.get("captured_content_type") or payload.get("contentType") or payload.get("content_type"),
                            "content_url": payload.get("contentUrl", payload.get("content_url")),
                            "resolved": captured.content is not None})
            values.update(external_id=version.graph_id, parent_external_id=version.parent_graph_id or version.chat_id,
                          extra_data=metadata, content_size=_logical_size(captured))
            if captured.content:
                content = captured.content
                if content.object_id is not None:
                    obj = objects.get(content.object_id)
                    if obj is None or obj.state != "LIVE" or not _object_matches(obj, content,
                        SimpleNamespace(tenant_id=item.tenant_id, backend_id=content.backend_id)):
                        raise ChatCatalogueIntegrityError("captured object is missing, retired or inconsistent")
                values.update(content_hash=content.sha256, content_checksum=content.sha256,
                    content_size=content.size, blob_path=content.path,
                    encryption_key_id=content.encryption_key_id, backup_version=content.backup_version,
                    backend_id=content.backend_id or snapshots[item.snapshot_id].backend_id)
                values["extra_data"].update(_descriptor_json(captured.content))
                if content.object_id is not None and objects[content.object_id].source_resource_id is not None:
                    # Linked OneDrive bytes: readers route the shard (open_chat_blob_store).
                    values["extra_data"]["source_resource_id"] = str(objects[content.object_id].source_resource_id)
        result.append(SimpleNamespace(**values))
    return result
