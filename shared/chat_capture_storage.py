"""Explicit-backend catalogue uploads, with durable fenced object ownership."""
from __future__ import annotations

import asyncio
import hashlib
from datetime import timedelta
import inspect
import logging
import os
import time
from types import SimpleNamespace
from uuid import UUID, uuid4

from sqlalchemy import JSON, delete, exists, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError

from shared.chat_catalogue import ChatCatalogueConflict, renew_capture
from shared.chat_catalogue_gc import LOST, SUSPECT, content_lost
from shared.chat_catalogue_identity import ChatContentDescriptor
from shared.models import (ChatBlobObject, ChatCaptureAttempt, ChatCataloguePin, ChatInventoryItem, ChatItemVersion,
                           EncryptionConfig, Job, Snapshot, SnapshotItem, SnapshotStatus)
from shared.db_retry import run_catalogue_transaction


UPLOAD_TIMEOUT_SECONDS = 300
UPLOAD_QUIESCENCE_SECONDS = 300


class ChatStorageCaptureError(RuntimeError):
    """Required content is not verified durable in its selected backend."""


def open_chat_blob_store(storage, backend_id, *, tenant_id=None, source_resource_id=None):
    """The store holding a chat_blob_objects row's bytes. Every chat blob reader opens the
    row's (container, path) through this (tests/shared/test_chat_blob_readers_guarded.py).
    A row linking a stored OneDrive file (source_resource_id) reads that resource's shard,
    where the backup worker wrote it (get_shard_for_resource → shard_for(tenant, resource));
    any other row the backend's default store."""
    store = storage.get_store_by_id(str(backend_id))
    if source_resource_id is None or store is None:
        return store
    if not tenant_id:
        raise ChatStorageCaptureError("linked chat content has no owning tenant to route its shard")
    return store.shard_for(str(tenant_id), str(source_resource_id))


STORAGE_ANSWER_SECONDS = 30   # for one answer about a stored object: the store's own client tries for minutes


async def _mark(session_factory, object_id, kind):
    """Asked about from ``created_at`` on: a suspicion at once, a loss again in a day."""
    again = {"owner_kind": kind, "created_at": func.now() + timedelta(days=1 if kind == LOST else 0)}
    mark = insert(ChatCataloguePin).values(id=object_id, object_id=object_id, owner_id=object_id, generation=0, **again)
    mark = mark.on_conflict_do_nothing() if kind == SUSPECT else mark.on_conflict_do_update(index_elements=["id"], set_=again)
    await run_catalogue_transaction(session_factory, lambda session: session.execute(mark))


async def suspect_content(session_factory, object_id):
    """A download, export or DR copy did not get this object's recorded bytes. Never raises: the reader's own error stands."""
    if object_id is None:
        return
    try:
        await _mark(session_factory, UUID(str(object_id)), SUSPECT)
    except Exception as exc:
        logging.getLogger(__name__).warning("chat_content_suspicion_not_noted object=%s error=%s", object_id, type(exc).__name__)


async def _is_stored(storage, obj):
    store = open_chat_blob_store(storage, obj.backend_id, tenant_id=obj.tenant_id, source_resource_id=obj.source_resource_id)
    # Azure's get_properties answers None to any error; head_blob only when the object is not there.
    shard = getattr(store, "_default_shard", None)
    async with asyncio.timeout(STORAGE_ANSWER_SECONDS):
        return await (shard().head_blob if shard else store.get_properties)(obj.container, obj.path) is not None


async def _is_intact(storage, obj):
    """Whether a stored object still is the recorded bytes, all of them read. A storage that does not answer raises."""
    from shared.crypto.envelope import EnvelopeError
    store = open_chat_blob_store(storage, obj.backend_id, tenant_id=obj.tenant_id, source_resource_id=obj.source_resource_id)
    digest, size = hashlib.sha256(), 0
    try:
        async with asyncio.timeout(STORAGE_ANSWER_SECONDS) as patience:
            async for chunk in store.download_stream(obj.container, obj.path):
                patience.reschedule(asyncio.get_running_loop().time() + STORAGE_ANSWER_SECONDS)
                digest.update(chunk)
                size += len(chunk)
    except EnvelopeError:   # the key was found, the bytes do not open with it
        return False
    return (size, digest.hexdigest()) == (obj.size, obj.sha256)


def _beside(obj, *, after):
    """Up to 4 objects stored next to this one, through the unique index over (backend, container, path)."""
    path = ChatBlobObject.path
    near = select(ChatBlobObject.id, ChatBlobObject.state, ChatBlobObject.source_resource_id, path).where(
        ChatBlobObject.backend_id == obj.backend_id, ChatBlobObject.container == obj.container,
        path > obj.path if after else path < obj.path).order_by(path if after else path.desc()).limit(200).subquery()
    return select(ChatBlobObject).join(near, near.c.id == ChatBlobObject.id).where(near.c.state == "LIVE",
        near.c.source_resource_id.is_not_distinct_from(obj.source_resource_id), ~content_lost(near.c.id)).limit(4)


async def _is_missing(session_factory, storage, obj):
    """Whether this object, and not the whole place, is gone: "no such object" is also what a deleted container, a wrong bucket
    name or a copy that is behind answers, for good content. Another object of the same container must be there."""
    if await _is_stored(storage, obj):
        return False
    async with session_factory() as session:
        others = [other for after in (True, False) for other in await session.scalars(_beside(obj, after=after))]
    for other in others:
        if await _is_stored(storage, other):
            return True
    raise ChatStorageCaptureError(f"none of {len(others) + 1} stored objects of this container is there")


async def prove_content_lost(session_factory, storage, object_id) -> bool:
    """Ask the storage for an object that could not be read, and keep the answer. A storage that gives none raises."""
    async with session_factory() as session:
        obj = await session.get(ChatBlobObject, object_id)
    live = obj is not None and obj.state == "LIVE"
    lost = live and (await _is_missing(session_factory, storage, obj) or not await _is_intact(storage, obj))
    if lost:
        await _mark(session_factory, object_id, LOST)
    else:   # intact, or retired: nobody's loss
        await run_catalogue_transaction(session_factory, lambda session: session.execute(
            delete(ChatCataloguePin).where(ChatCataloguePin.id == object_id, ChatCataloguePin.owner_kind.in_((SUSPECT, LOST)))))
    logging.getLogger(__name__).warning("chat_content_checked object=%s lost=%s size=%s", object_id, lost, getattr(obj, "size", None))
    return lost


async def settle_content_marks(session_factory, storage, *, limit=500, seconds=240):
    """The clean-up pass asks the storages about the objects readers did not get, and once a day about the lost ones, which
    may be back. A storage that does not answer is left alone after one question, until the next pass; the object asked for
    then waits behind the others, so one that cannot be read does not hide them. Backups never wait for any of this."""
    loop = asyncio.get_running_loop()
    deadline, asked = loop.time() + seconds, 0
    due = (ChatCataloguePin.owner_kind.in_((SUSPECT, LOST)), ChatCataloguePin.created_at <= func.clock_timestamp())
    async with session_factory() as session:
        stores = list(await session.scalars(select(ChatBlobObject.backend_id).join(
            ChatCataloguePin, ChatCataloguePin.object_id == ChatBlobObject.id).where(*due)
            .group_by(ChatBlobObject.backend_id).order_by(func.min(ChatCataloguePin.created_at))))
    for backend_id in stores:
        async with session_factory() as session:
            objects = list(await session.scalars(select(ChatCataloguePin.id).join(
                ChatBlobObject, ChatBlobObject.id == ChatCataloguePin.object_id).where(*due, ChatBlobObject.backend_id == backend_id)
                .order_by(ChatCataloguePin.owner_kind.desc(), ChatCataloguePin.created_at, ChatCataloguePin.id).limit(limit - asked)))
        for object_id in objects:
            if loop.time() >= deadline:
                return
            asked += 1
            try:
                async with asyncio.timeout_at(deadline):
                    await prove_content_lost(session_factory, storage, object_id)
            except SQLAlchemyError:
                raise
            except Exception as exc:
                logging.getLogger(__name__).warning("chat_content_not_checked object=%s backend=%s error=%s", object_id, backend_id,
                                                    type(exc).__name__)
                away, late = isinstance(exc, ChatStorageCaptureError), loop.time() >= deadline
                if away or not late or asked == 1:
                    # Its whole container is not there: in an hour. No pass can read a file this large to its end: once a day.
                    wait = timedelta(hours=1) if away else timedelta(days=1 if late else 0)
                    later = update(ChatCataloguePin).where(ChatCataloguePin.id == object_id).values(created_at=func.now() + wait)
                    await run_catalogue_transaction(session_factory, lambda session: session.execute(later))
                if not away:
                    break


async def lost_content_known(session_factory, tenant_id) -> bool:
    """Whether any stored chat content of the tenant is proven lost: read from the few rows of chat_catalogue_pins (leases of
    running readers and these marks), never from the objects or the storage."""
    async with session_factory() as session:
        return bool(await session.scalar(select(exists().where(ChatCataloguePin.owner_kind == LOST,
            ChatBlobObject.id == ChatCataloguePin.object_id, ChatBlobObject.tenant_id == tenant_id))))


def catalogue_container(tenant_id):
    return "chat-catalogue-" + str(tenant_id).replace("-", "")[:8]


def same_content_object(scope, sha256, size, *, encrypted, or_lost=False):
    """This tenant's LIVE catalogue object already holding these exact bytes on the
    capture's backend, and one GC must keep: referenced by a captured version or owned
    by an active capture. Locked FOR UPDATE (GC claims skip locked rows).
    ``or_lost``: (object, whether its bytes are lost), one that lost them only if no other has them."""
    from shared.chat_catalogue_gc import _ACTIVE_CAPTURE
    kept = or_(
        exists().where(ChatItemVersion.object_id == ChatBlobObject.id,
            or_(exists().where(ChatInventoryItem.version_id == ChatItemVersion.id),
                exists().where(SnapshotItem.chat_version_id == ChatItemVersion.id))),
        exists().where(ChatCaptureAttempt.id == ChatBlobObject.capture_attempt_id,
            ChatCaptureAttempt.state.in_(_ACTIVE_CAPTURE), ChatCaptureAttempt.expires_at > func.clock_timestamp()))
    # Catalogue objects and linked OneDrive blobs alike (link_onedrive_content).
    query = select(ChatBlobObject).where(ChatBlobObject.tenant_id == scope.tenant_id,
        ChatBlobObject.sha256 == sha256, ChatBlobObject.size == size,
        ChatBlobObject.backend_id == scope.backend_id, ChatBlobObject.state == "LIVE", kept)
    if encrypted:
        query = query.where(ChatBlobObject.encryption_key_id.is_not(None))
    lost = content_lost(ChatBlobObject.id)
    query = query.add_columns(lost.label("lost")).order_by(lost) if or_lost else query.where(~lost)
    return (query.order_by(ChatBlobObject.created_at, ChatBlobObject.id).limit(1)
            .with_for_update().execution_options(populate_existing=True))


def shared_content_descriptor(obj, source):
    return ChatContentDescriptor(obj.id, obj.backend_id, obj.container, obj.path, obj.sha256, obj.size,
        obj.encryption_key_id, obj.backup_version, None, source["source_drive_id"], source["source_item_id"],
        source["source_etag"], source["source_ctag"])


def _onedrive_holder(scope, sha256, size):
    """A live OneDrive file row of this tenant on the capture's backend holding these bytes.
    Its snapshot finished and was not cancelled: snapshot blob deleters only tear down
    cancelled/in-progress snapshots, and the link transaction holds both rows FOR SHARE."""
    return (select(SnapshotItem.id, SnapshotItem.blob_path, Snapshot.resource_id).join(Snapshot, Snapshot.id == SnapshotItem.snapshot_id)
        .where(SnapshotItem.tenant_id == scope.tenant_id, SnapshotItem.content_checksum == sha256,
               SnapshotItem.content_size == size, SnapshotItem.item_type == "ONEDRIVE_FILE",
               SnapshotItem.backend_id == scope.backend_id, SnapshotItem.blob_path.is_not(None),
               SnapshotItem.is_deleted.is_not(True),
               Snapshot.status.in_([SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL]),
               Snapshot.extra_data["cancelled_at"].as_string().is_(None)))


# Newest row-owning restore points of the attachment's drive checked for its version. Literal
# predicate: the planner proves ix_snapshots_resource_full (0034) from it. No snapshot_items index
# is needed: the item is read by uq_snapshot_items_snap_ext_type (snapshot_id, external_id, item_type).
_BACKED_UP_RESTORE_POINTS = 3
_BACKED_UP_ROWS = text("""
    SELECT si.content_checksum, si.content_size, si.blob_path, si.metadata AS extra_data
    FROM (SELECT s.id FROM snapshots s JOIN resources r ON r.id = s.resource_id
          WHERE r.tenant_id = :tenant AND r.type IN ('ONEDRIVE', 'USER_ONEDRIVE')
            AND r.metadata ->> 'drive_id' = :drive
            AND s.status IN ('COMPLETED','PARTIAL') AND s.reuse_of_snapshot_id IS NULL
            AND s.reuse_chain_root_id IS NULL
          ORDER BY s.created_at DESC LIMIT :points) s
    JOIN snapshot_items si ON si.snapshot_id = s.id AND si.external_id = :item AND si.item_type = 'ONEDRIVE_FILE'
    WHERE si.tenant_id = :tenant AND si.backend_id = :backend AND si.blob_path IS NOT NULL
      AND si.is_deleted IS NOT TRUE AND si.content_checksum IS NOT NULL""").columns(extra_data=JSON)


async def _backed_up_onedrive_rows(session_factory, scope, drive_id, item_id):
    async def find(session):
        return (await session.execute(_BACKED_UP_ROWS, {"tenant": scope.tenant_id, "drive": drive_id,
            "item": item_id, "backend": scope.backend_id, "points": _BACKED_UP_RESTORE_POINTS})).all()
    return await run_catalogue_transaction(session_factory, find)


def _quick_xor(item):
    hashes = ((item.get("file") or {}).get("hashes") or {}) if isinstance(item, dict) else {}
    return hashes.get("quickXorHash") if isinstance(hashes, dict) else None


async def backed_up_onedrive_version(*, scope, drive_item, session_factory):
    """(sha256, size) of this attachment's driveItem version as the OneDrive backup stored it,
    or None (then download as before). The version must be the one the backup worker proved
    before and after streaming (onedrive_download_source, file_receipt_matches: same id,
    drive, size, cTag, else eTag) and the quickXorHash must be present and equal on both.
    Only the drive's newest row-owning restore points are checked; any error is a miss."""
    from shared.backup_checkpoint import file_receipt_matches
    drive_id = (drive_item.get("parentReference") or {}).get("driveId")
    item_id, quick_xor = drive_item.get("id"), _quick_xor(drive_item)
    if not drive_id or not item_id or not quick_xor:
        return None
    try:
        rows = await _backed_up_onedrive_rows(session_factory, scope, drive_id, item_id)
    except Exception as exc:
        logging.getLogger(__name__).info("chat_onedrive_version_lookup_failed error=%s", type(exc).__name__)
        return None
    for row in rows:
        source = (row.extra_data or {}).get("onedrive_download_source")
        if (isinstance(source, dict) and _quick_xor(source) == quick_xor
                and file_receipt_matches(source=source, current=drive_item, drive_id=drive_id,
                                         blob_path=row.blob_path, content_size=row.content_size)):
            return SimpleNamespace(sha256=row.content_checksum, size=int(row.content_size))
    return None


async def _catalogue_write_key_id(tenant_id):
    """The key a new catalogue object of this tenant would be sealed with (None: plaintext)."""
    from shared.crypto import runtime
    if not runtime.is_write_enabled():
        return None
    key_id, _ = await runtime._dek_manager.active_dek(str(tenant_id))
    return str(UUID(bytes=key_id))


async def _never_expires(store, container, path):
    """No bucket lifecycle rule may expire or archive this key: a chat can outlive OneDrive's
    retention. Unknown answers refuse the link."""
    from botocore.exceptions import ClientError
    bucket, key = store._bucket(container), store._key(container, path)
    async with store._client_ctx() as client:
        try:
            rules = (await client.get_bucket_lifecycle_configuration(Bucket=bucket)).get("Rules", [])
        except ClientError as exc:
            return exc.response.get("Error", {}).get("Code") in {"NoSuchLifecycleConfiguration", "NotImplemented"}
    for rule in rules:
        if rule.get("Status") != "Enabled":
            continue
        archive = any(t.get("StorageClass") in {"GLACIER", "DEEP_ARCHIVE", "GLACIER_IR"} for t in rule.get("Transitions", []))
        if not (rule.get("Expiration") or archive):
            continue
        prefix = (rule.get("Filter") or {}).get("Prefix", rule.get("Prefix"))
        if prefix is None or key.startswith(prefix):
            return False
    return True


async def link_onedrive_content(*, scope, lease, spooled, storage, session_factory,
                                source_drive_id=None, source_item_id=None,
                                source_etag=None, source_ctag=None):
    """Descriptor of a stored OneDrive file holding exactly the bytes this capture downloaded,
    or None (then upload as usual). Linked only on Seaweed (Azure containers carry age
    expiry rules), under the same key a catalogue write would use, when the OneDrive row
    recorded this capture's sha256 and size. Per attachment: one lifecycle read and one
    37-byte header read (plaintext: one HEAD), no download. Every snapshot blob deleter keeps
    a path a live chat row links (shared.blob_gc.chat_referenced_paths); chat GC deletes the
    bytes only once no snapshot row references them either (chat_catalogue_gc)."""
    source = dict(source_drive_id=source_drive_id, source_item_id=source_item_id,
                  source_etag=source_etag, source_ctag=source_ctag)
    store = storage.get_store_by_id(str(scope.backend_id))
    if store.kind != "seaweedfs" or str(store.backend_id) != str(scope.backend_id):
        return None
    async def find(session):
        await require_catalogue_write_encryption(session, store)
        return (await session.execute(_onedrive_holder(scope, spooled.sha256, spooled.size).limit(1))).first()
    holder = await run_catalogue_transaction(session_factory, find)
    if holder is None:
        return None
    from shared.azure_storage import azure_storage_manager
    container, path = azure_storage_manager.get_container_name(str(scope.tenant_id), "files"), holder.blob_path
    # The backup worker wrote the file via get_shard_for_resource (restore reads it via
    # get_shard_for_item): store.shard_for(tenant, resource). The row records the resource, so
    # every chat reader opens that same shard (open_chat_blob_store).
    shard = open_chat_blob_store(storage, scope.backend_id, tenant_id=scope.tenant_id,
                                 source_resource_id=holder.resource_id)
    try:
        if not await _never_expires(shard, container, path):
            return None
        key_id, frame_version = await _stored_encryption(shard, container, path)
        if key_id != await _catalogue_write_key_id(scope.tenant_id):
            return None
        # The bytes are the row's: the backup worker recorded content_checksum/content_size from
        # the stream it uploaded (upload_result content_sha256), the holder matched them, and the
        # header read above found the object under the expected key. Plaintext: its length too.
        if key_id is None:
            props = await shard.get_properties(container, path)
            if props is None or props.size != spooled.size:
                return None
    except Exception as exc:  # any probe failure: upload as usual
        logging.getLogger(__name__).info("chat_onedrive_link_probe_failed path=%s error=%s",
                                         path, type(exc).__name__)
        return None
    async def link(session):
        await renew_capture(session, lease=lease)
        await session.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                              {"key": f"chat-blob:{scope.tenant_id}:{spooled.sha256}"})
        held = await session.scalar(_onedrive_holder(scope, spooled.sha256, spooled.size)
            .where(SnapshotItem.id == holder.id, SnapshotItem.blob_path == path)
            .with_for_update(read=True))
        if held is None:
            return None
        shared = await session.scalar(same_content_object(scope, spooled.sha256, spooled.size,
                                                          encrypted=key_id is not None))
        if shared is not None:
            return shared_content_descriptor(shared, source)
        obj = await session.scalar(select(ChatBlobObject).where(ChatBlobObject.backend_id == scope.backend_id,
            ChatBlobObject.container == container, ChatBlobObject.path == path)
            .with_for_update().execution_options(populate_existing=True))
        if obj is None:
            obj = ChatBlobObject(id=uuid4(), tenant_id=scope.tenant_id, backend_id=scope.backend_id,
                container=container, path=path, sha256=spooled.sha256, size=spooled.size)
            session.add(obj)
        elif (obj.tenant_id != scope.tenant_id or obj.sha256 != spooled.sha256 or obj.size != spooled.size
              or obj.state not in {"LIVE", "DELETED"} or await session.scalar(select(content_lost(obj.id)))
              or (obj.source_resource_id is not None and obj.source_resource_id != holder.resource_id)):
            return None
        # Released or orphaned: this capture owns it until its version is staged.
        obj.state, obj.deleted_at, obj.capture_attempt_id = "LIVE", None, lease.attempt_id
        obj.source_resource_id = holder.resource_id
        obj.encryption_key_id, obj.backup_version, obj.uploaded_bytes = key_id, frame_version, spooled.size
        await session.flush()
        return ChatContentDescriptor(obj.id, scope.backend_id, container, path, spooled.sha256,
            spooled.size, key_id, frame_version, None, **source)
    return await run_catalogue_transaction(session_factory, link)


async def restore_lost_content(*, object_id, scope, lease, spooled, storage, session_factory, **source):
    """Descriptor of the object ``object_id``, which lost exactly the bytes this capture downloaded, with those bytes put back
    to its own place: every backup that names it, older ones too, can be read again, and its mark goes. None: that place does
    not take them (locked or immutable, sealed with another key than new objects) or the bytes belong to the OneDrive backup
    (link_onedrive_content): the file is stored as any new one, and the mark stays. Two captures may do this at once: a store
    replaces an object as a whole, both write the same bytes, and the mark goes only after they were read back."""
    store = storage.get_store_by_id(str(scope.backend_id))

    async def take(session):
        await renew_capture(session, lease=lease)
        await require_catalogue_write_encryption(session, store)
        obj = await session.scalar(select(ChatBlobObject).where(ChatBlobObject.id == object_id, ChatBlobObject.state == "LIVE",
            ChatBlobObject.path.startswith("chat-catalogue/v1/")).with_for_update().execution_options(populate_existing=True))
        if obj is not None:
            obj.capture_attempt_id = lease.attempt_id   # the clean-up leaves it alone until its version is staged
        return obj, await session.scalar(select(content_lost(object_id)))

    async def found_again(session):
        await renew_capture(session, lease=lease)
        await session.execute(delete(ChatCataloguePin).where(ChatCataloguePin.id == object_id, ChatCataloguePin.owner_kind == LOST))
    try:
        (obj, lost), sealed = await run_catalogue_transaction(session_factory, take), store.kind == "seaweedfs"
        if obj is not None and not lost:
            return shared_content_descriptor(obj, source)   # another capture was faster
        if obj is None or obj.encryption_key_id != (await _catalogue_write_key_id(scope.tenant_id) if sealed else None):
            return None
        metadata = {"tenant_id": str(scope.tenant_id), "sha256": spooled.sha256,
                    "plaintext_size": str(spooled.size), "chat_catalogue_format": "1"}
        await asyncio.wait_for(store.upload_from_file(obj.container, obj.path, spooled.path, spooled.size, metadata=metadata,
            overwrite=True, **({"tenant_id": str(scope.tenant_id)} if sealed else {})), UPLOAD_TIMEOUT_SECONDS)
        if (await _stored_encryption(store, obj.container, obj.path) != (obj.encryption_key_id, obj.backup_version)
                or not await _is_intact(storage, obj)):
            raise ChatStorageCaptureError("the lost object's place does not hold the bytes written to it")
        await run_catalogue_transaction(session_factory, found_again)
    except (ChatCatalogueConflict, SQLAlchemyError):
        raise
    except Exception as exc:
        logging.getLogger(__name__).warning("chat_content_not_put_back object=%s error=%s", object_id, type(exc).__name__)
        return None
    logging.getLogger(__name__).info("chat_content_put_back object=%s size=%s", object_id, obj.size)
    return shared_content_descriptor(obj, source)


async def _retry_pause(attempt):
    await asyncio.sleep(2 ** attempt)


async def _stored_encryption(store, container, path, *, encryption_required=False):
    if store.kind != "seaweedfs":
        # AzureBlobStore uses backend-native SSE; TMVE is a Seaweed transform.
        return None, 1
    from shared.crypto import envelope, runtime
    async with store._client_ctx() as client:
        response = await client.get_object(Bucket=store._bucket(container),
            Key=store._key(container, path), Range="bytes=0-36")
        body = response["Body"]
        try:
            header = await body.read(37)
        finally:
            closed = body.close()
            if inspect.isawaitable(closed):
                await closed
    if envelope.is_encrypted(header):
        return str(UUID(bytes=envelope.read_key_id(header))), int(header[4])
    if encryption_required or runtime.is_write_enabled():
        raise ChatStorageCaptureError("required encrypted catalogue object was stored without its envelope")
    return None, 1


async def verify_catalogue_content(storage, content, session_factory=None):
    """Probe the exact recorded store; ownership must already protect content. Linked
    OneDrive bytes (not a catalogue path) are read through their row's shard."""
    if content.object_id is None:
        return
    tenant_id = source_resource_id = None
    if not content.path.startswith("chat-catalogue/v1/"):
        if session_factory is None:
            raise ChatStorageCaptureError("linked chat content needs its row to route its shard")
        async with session_factory() as session:
            row = await session.get(ChatBlobObject, content.object_id)
        if row is None:
            raise ChatStorageCaptureError("retained catalogue content is unavailable or changed length")
        tenant_id, source_resource_id = row.tenant_id, row.source_resource_id
    store = open_chat_blob_store(storage, content.backend_id, tenant_id=tenant_id,
                                 source_resource_id=source_resource_id)
    props = await store.get_properties(content.container, content.path)
    if props is None or (content.encryption_key_id is None and props.size != content.size):
        raise ChatStorageCaptureError("retained catalogue content is unavailable or changed length")


async def require_catalogue_write_encryption(session, store) -> bool:
    """Capture requested new-write policy before an upload, not a runtime fallback."""
    if store.kind != "seaweedfs":
        return False
    from shared.crypto import runtime
    config = await session.get(EncryptionConfig, "singleton")
    required = bool(config.enabled) if config is not None else os.getenv(
        "BACKUP_ENCRYPTION_ENABLED", "false").strip().lower() in {"true", "1", "yes", "on"}
    if required and not runtime.is_write_enabled():
        raise ChatStorageCaptureError("configured encryption runtime is unavailable")
    return required


async def upload_catalogue_export_artifact(*, session_factory, job_id, shard, container,
                                           path, filename, size, metadata=None):
    """Upload a ZIP on its recorded base backend with the job tenant's crypto."""
    from shared.azure_storage import upload_blob_with_retry_from_file, _StoreFacade
    from shared.chat_catalogue import ChatCatalogueIntegrityError
    backend_id = getattr(shard, "backend_id", None)
    if not backend_id:
        raise ChatCatalogueIntegrityError("catalogue export target backend is unavailable")
    store = getattr(shard, "_store", None)
    if store is not None:
        from shared.storage.router import router
        # Default facades can contain a default/default shard clone;
        # the recorded artifact route and downloader use the base store.
        store = router.get_store_by_id(str(backend_id))
        shard = _StoreFacade(store)
    if getattr(store, "kind", None) != "seaweedfs":
        result = await upload_blob_with_retry_from_file(container, path, filename,
            shard=shard, file_size=size, metadata=metadata)
        return {**result, "backend_id": str(backend_id)}
    async with session_factory.begin() as session:
        required = await require_catalogue_write_encryption(session, store)
        tenant_id = await session.scalar(select(Job.tenant_id).where(Job.id == UUID(str(job_id))))
        if tenant_id is None:
            raise ChatCatalogueIntegrityError("catalogue export target has no owned tenant for encryption")
    await store.ensure_container(container)
    info = await store.upload_from_file(container, path, filename, size,
        metadata={**(metadata or {}), "tenant_id": str(tenant_id), "plaintext_size": str(size)},
        overwrite=False, tenant_id=str(tenant_id))
    if (str(info.backend_id), info.container, info.path) != (str(store.backend_id), container, path):
        raise ChatCatalogueIntegrityError("catalogue export upload receipt differs from its selected target")
    key_id, _ = await _stored_encryption(store, container, path, encryption_required=required)
    return {"success": True, "backend_id": str(info.backend_id), "encryption_key_id": key_id}


async def upload_capture_content(*, scope, lease, spooled, storage, session_factory,
                                 source_drive_id=None, source_item_id=None,
                                 source_etag=None, source_ctag=None):
    """Each uncertain upload retry gets a fresh unpublished object generation."""
    source = dict(source_drive_id=source_drive_id, source_item_id=source_item_id,
                  source_etag=source_etag, source_ctag=source_ctag)
    store = storage.get_store_by_id(str(scope.backend_id))
    if str(store.backend_id) != str(scope.backend_id):
        raise ChatStorageCaptureError("selected catalogue backend differs from capture scope")
    container = catalogue_container(scope.tenant_id)
    phases, clock = {}, time.monotonic()
    def phase(name):
        nonlocal clock
        now = time.monotonic(); phases[name] = round((now - clock) * 1000); clock = now
    await store.ensure_container(container)
    phase("ensure_container")
    for retry in range(3):
        object_id = uuid4()
        path = f"chat-catalogue/v1/{scope.tenant_id}/{object_id}"
        async def reserve(session):
            await renew_capture(session, lease=lease)
            required = await require_catalogue_write_encryption(session, store)
            now = await session.scalar(select(func.clock_timestamp()))
            deadline = now + timedelta(seconds=UPLOAD_TIMEOUT_SECONDS)
            session.add(ChatBlobObject(id=object_id, tenant_id=scope.tenant_id,
                backend_id=scope.backend_id, container=container, path=path,
                sha256=spooled.sha256, size=spooled.size, state="STAGING",
                capture_attempt_id=lease.attempt_id, upload_deadline=deadline,
                quiescent_after=deadline + timedelta(seconds=UPLOAD_QUIESCENCE_SECONDS)))
            return required
        encryption_required = await run_catalogue_transaction(session_factory, reserve)
        phase("reserve")
        try:
            metadata = {"tenant_id": str(scope.tenant_id), "sha256": spooled.sha256,
                        "plaintext_size": str(spooled.size), "chat_catalogue_format": "1"}
            kwargs = {"metadata": metadata, "overwrite": False}
            if store.kind == "seaweedfs":
                # This keyword activates the existing TMVE stream transform.
                kwargs["tenant_id"] = str(scope.tenant_id)
            info = await asyncio.wait_for(store.upload_from_file(
                container, path, spooled.path, spooled.size, **kwargs), UPLOAD_TIMEOUT_SECONDS)
            phase("upload")
            if (str(info.backend_id), info.container, info.path) != (str(scope.backend_id), container, path):
                raise ChatStorageCaptureError("upload receipt differs from the owned object location")
            key_id, frame_version = await _stored_encryption(store, container, path,
                encryption_required=encryption_required)
            phase("stored_encryption")
            descriptor = ChatContentDescriptor(object_id, scope.backend_id, container,
                path, spooled.sha256, spooled.size, key_id, frame_version, None,
                source_drive_id, source_item_id, source_etag, source_ctag)
            await verify_catalogue_content(storage, descriptor)
            phase("verify")
            if key_id is not None:
                from shared.crypto import runtime
                if runtime.verify_readback_enabled():
                    import hashlib
                    digest, size = hashlib.sha256(), 0
                    async for chunk in store.download_stream(container, path):
                        digest.update(chunk)
                        size += len(chunk)
                    if size != spooled.size or digest.hexdigest() != spooled.sha256:
                        raise ChatStorageCaptureError("encrypted catalogue readback did not match captured bytes")
            async def make_live(session):
                await renew_capture(session, lease=lease)
                # Concurrent captures of the same bytes serialise here, so one becomes LIVE.
                await session.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                                      {"key": f"chat-blob:{scope.tenant_id}:{spooled.sha256}"})
                obj = await session.scalar(select(ChatBlobObject).where(ChatBlobObject.id == object_id)
                    .with_for_update().execution_options(populate_existing=True))
                now = await session.scalar(select(func.clock_timestamp()))
                if obj is None or obj.state != "STAGING" or obj.capture_attempt_id != lease.attempt_id or now > obj.upload_deadline:
                    raise ChatCatalogueConflict("catalogue upload generation is no longer publishable")
                shared = await session.scalar(same_content_object(scope, spooled.sha256, spooled.size,
                                                                  encrypted=key_id is not None))
                if shared is not None:
                    # Ours stays STAGING; GC removes it after the upload quiescence window.
                    return shared_content_descriptor(shared, source)
                obj.encryption_key_id, obj.backup_version = key_id, frame_version
                obj.uploaded_bytes = spooled.size
                obj.state = "LIVE"
                return descriptor
            stored = await run_catalogue_transaction(session_factory, make_live)
            phase("make_live")
            if sum(phases.values()) >= 1000:
                logging.getLogger(__name__).info("chat_upload_timing size=%s %s", spooled.size,
                                                 " ".join(f"{k}_ms={v}" for k, v in phases.items()))
            return stored
        except (asyncio.CancelledError, ChatCatalogueConflict, SQLAlchemyError):
            raise
        except Exception:
            # Retain the owned STAGING generation and quiescence window. An
            # uncertain remote write may still finish after local cancellation.
            if retry == 2:
                raise ChatStorageCaptureError("catalogue upload could not establish durable content") from None
            await _retry_pause(retry)
    raise ChatStorageCaptureError("catalogue upload retries exhausted")
