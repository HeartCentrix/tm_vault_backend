"""Archive previews: stored archive items made readable from their own blob, without Microsoft.

Backup stores an archive item as the opaque blob Exchange exported. shared/archive_fts.py reads that blob; this module
writes the result onto the item's ``ARCHIVE_ITEM`` row (``extra_data.raw``, the Graph shape of normal mail) and stores its
files as sibling ``ARCHIVE_ATTACHMENT`` rows, so that preview, search and export treat it as mail. Earlier builds copied
the blob into a temporary folder of the user's own mailbox and read it back there; nothing here talks to a mailbox.

Asked for by a person only: ``enrich_page`` and ``enrich_snapshot`` when somebody opens an archive (enrichment-worker),
``enrich_selected`` when somebody exports from it (restore-worker). A blob the parser cannot read keeps its row as it is,
marked (``_give_up``): no preview, named in an export, restorable.
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import tempfile
import uuid as _uuid
from typing import Any, Dict, List

from sqlalchemy import Integer, cast, delete as _sa_delete, func, or_, select, text

from shared import archive_enrich as ae
from shared.json_projection import readable_json
from shared.models import Resource, ResourceType, Snapshot, SnapshotItem

ARCHIVE_ITEM_TYPE = "ARCHIVE_ITEM"
ARCHIVE_ATTACHMENT_TYPE = "ARCHIVE_ATTACHMENT"
ARCHIVE_WORKLOAD = "archive"
CONCURRENCY = 4                         # items converted at once
LARGE = 8 * 1024 * 1024                 # of these only one: the blob is held in memory, its large files on disk
BATCH = 200                             # rows read at once
NUDGE_MAX = 1000                        # rows one request names: a page


def delete_archive_attachments_stmt(snapshot_id, parent_external_id):
    """Idempotency: drop any prior ARCHIVE_ATTACHMENT siblings of this parent
    before re-inserting, so a forced re-enrich never duplicates them. Parent
    link lives in ``extra_data.parent_item_id`` (generic JSON column 'metadata';
    ``.as_string()`` emits ``->>`` — NOT ``.astext``, which JSON lacks)."""
    return _sa_delete(SnapshotItem).where(
        SnapshotItem.snapshot_id == snapshot_id,
        SnapshotItem.item_type == ARCHIVE_ATTACHMENT_TYPE,
        readable_json(SnapshotItem.extra_data)["parent_item_id"].as_string() == str(parent_external_id),
    )


def pending_rows_stmt(snapshot_id, *, after="", limit=BATCH):
    """The next items of a snapshot that need_enrichment, in the order of (snapshot_id, item_type, external_id)."""
    from shared.archive_fts import PARSER_VERSION
    ed = readable_json(SnapshotItem.extra_data)
    status = ed["enrich_status"].as_string()
    return (select(SnapshotItem)
            .where(SnapshotItem.snapshot_id == snapshot_id, SnapshotItem.item_type == ARCHIVE_ITEM_TYPE,
                   SnapshotItem.external_id > after, SnapshotItem.is_deleted.is_not(True),
                   or_(status.is_(None), status.notin_([ae.ENRICHED, ae.PROCESSING])),
                   func.coalesce(cast(ed["fts_version"].as_string(), Integer), 0) < PARSER_VERSION)
            .order_by(SnapshotItem.external_id).limit(limit))


async def nudge_enrichment(session, items, publish) -> List[str]:
    """Publish ``enrich.priority`` once per DISTINCT resource among the browsed ``items`` that
    still has ARCHIVE_ITEM rows to convert, naming those rows (``itemIds``, at most NUDGE_MAX): the
    enrichment-worker does them first.

    ``publish(routing_key, message, priority=...)`` is injected (``message_bus.
    publish`` in prod; a fake in tests). Read-only over the DB, idempotent, and
    it MUST never raise — a nudge failure must not break a browse.
    Returns the sorted resource ids actually nudged (for logging/tests).

    ARCHIVE_ENRICH_NUDGE_ENABLED=false (a deployment with no enrichment-worker, e.g. TM)
    publishes nothing: an unconsumed enrich.priority queue only grows."""
    if os.getenv("ARCHIVE_ENRICH_NUDGE_ENABLED", "true").lower() not in ("true", "1", "yes"):
        return []
    snap_to_rid: Dict[Any, Any] = {}
    want: Dict[Any, List[str]] = {}  # resource id -> its rows to convert, first-seen order
    for it in items or []:
        if getattr(it, "item_type", None) != ARCHIVE_ITEM_TYPE:
            continue
        if not ae.needs_enrichment(getattr(it, "extra_data", None) or {}):
            continue
        sid = getattr(it, "snapshot_id", None)
        if sid is None:
            continue
        if sid not in snap_to_rid:
            try:
                snap = await session.get(Snapshot, sid)
            except Exception:  # noqa: BLE001 - a nudge must never break the caller
                snap = None
            snap_to_rid[sid] = getattr(snap, "resource_id", None) if snap else None
        rid = snap_to_rid[sid]
        if rid is not None:
            want.setdefault(rid, []).append(str(getattr(it, "id", "")))
    nudged: List[str] = []
    for rid, ids in want.items():
        try:
            await publish(
                "enrich.priority",
                {"resourceId": str(rid), "restoreType": "ARCHIVE_ENRICH", "itemIds": ids[:NUDGE_MAX]},
                priority=9,
            )
            nudged.append(str(rid))
        except Exception as e:  # noqa: BLE001 - a nudge must never break the caller
            print(f"[archive_enrich] nudge skipped for {rid} (non-fatal): "
                  f"{type(e).__name__}: {e}")
    return sorted(nudged)


# ── one item ───────────────────────────────────────────────────────────────
def _attachment_row(parent, plan, blob_path) -> SnapshotItem:
    """A file of an archive item, as EMAIL_ATTACHMENT rows are for mail."""
    return SnapshotItem(
        id=_uuid.uuid4(), snapshot_id=parent.snapshot_id, tenant_id=parent.tenant_id,
        external_id=f"{parent.external_id}::{plan['att_id']}", parent_external_id=parent.external_id,
        item_type=ARCHIVE_ATTACHMENT_TYPE, name=plan["name"], folder_path=parent.folder_path,
        content_hash=plan["content_hash"], content_checksum=plan["content_hash"], content_size=plan["size"],
        blob_path=blob_path, backend_id=parent.backend_id,
        extra_data={"parent_item_id": parent.external_id, "attachment_kind": "fileAttachment",
                    "content_type": plan["content_type"], "is_inline": plan["is_inline"], "content_id": plan["content_id"]})


async def _store_file(shard, row, plan) -> str:
    """Where the file's bytes are now: an equal file of the tenant is not stored twice."""
    from shared.azure_storage import azure_storage_manager as manager, upload_blob_with_dedup, upload_blob_with_dedup_from_file
    container = manager.get_container_name(str(row.tenant_id), ARCHIVE_WORKLOAD)
    # By content: two Graph ids joined are longer than one path segment may be in SeaweedFS.
    path = manager.build_blob_path(str(row.tenant_id), str(row.resource_id), str(row.snapshot_id), f"att_{plan['content_hash'][:40]}")
    if plan.get("path"):
        result = await upload_blob_with_dedup_from_file(row.tenant_id, plan["content_hash"], container, path, plan["path"], shard,
                                                        file_size=plan["size"], max_retries=3)
    else:
        result = await upload_blob_with_dedup(row.tenant_id, plan["content_hash"], container, path, plan["data"], shard, max_retries=3)
    if not (result or {}).get("success"):
        raise RuntimeError("a file of the archive item could not be stored")
    return result.get("blob_path") or path


async def _locked(session, row):
    """The stored row, or None when it is gone or not the one that was read."""
    now = await session.get(SnapshotItem, row.id, with_for_update=True)
    return now if now is not None and not now.is_deleted and now.blob_path == row.blob_path else None


async def _publish(session_factory, row, parsed, files):
    """The preview and its files in one transaction. (name, extra_data) as stored."""
    async with session_factory() as s:
        stored = await _locked(s, row)
        if stored is None:
            return None
        if not (stored.extra_data or {}).get("raw"):     # else somebody was first: its files are in use already
            await s.execute(delete_archive_attachments_stmt(stored.snapshot_id, stored.external_id))
            for plan, path in files:
                s.add(_attachment_row(stored, plan, path))
            kept = {k: v for k, v in (stored.extra_data or {}).items() if k not in ("fts_failed", "fts_version")}
            stored.extra_data, stored.name = {**kept, **parsed.patch}, parsed.name
        result = stored.name, dict(stored.extra_data)
        await s.commit()
        return result


async def _give_up(session_factory, row, reason) -> None:
    """Remembered until PARSER_VERSION grows, so that opening the archive does not read the blob again and again."""
    from shared.archive_fts import PARSER_VERSION
    async with session_factory() as s:
        stored = await _locked(s, row)
        if stored is not None and not (stored.extra_data or {}).get("raw"):
            stored.extra_data = {**(stored.extra_data or {}), "enrich_status": ae.FAILED, "fts_failed": reason, "fts_version": PARSER_VERSION}
            await s.commit()


async def convert(row, *, session_factory, names, worker_id="enrich"):
    """(name, extra_data) as stored; None: no preview (now, or with this parser). Raises when storage or the database fail:
    the row is as before, and the next request tries again. ``names``: Exchange's internal addresses met so far -> SMTP."""
    from shared import archive_fts
    from shared.azure_storage import azure_storage_manager as manager, with_item_resource
    shard = manager.get_shard_for_item(await with_item_resource(row))
    blob = await shard.download_blob(manager.get_container_name(str(row.tenant_id), ARCHIVE_WORKLOAD), row.blob_path) if row.blob_path else None
    if not blob:
        print(f"[{worker_id}] [ARCHIVE_PREVIEW] item {row.id}: its stored copy could not be read")
        return None
    with tempfile.TemporaryDirectory(prefix="tmvault-archive-") as directory:
        try:
            parsed = await asyncio.to_thread(archive_fts.enrich_from_blob, blob, spill_dir=directory, dn_cache=names)
        except archive_fts.FtsParseError as exc:
            damaged = bool(row.content_hash) and hashlib.sha256(blob).hexdigest() != row.content_hash
            # Reason and size only: the detail may quote the item.
            print(f"[{worker_id}] [ARCHIVE_PREVIEW] item {row.id}: no preview, {exc.reason}, {len(blob)} bytes"
                  + (", not the bytes that were backed up" if damaged else ""))
            if not damaged:
                await _give_up(session_factory, row, exc.reason)
            return None
        del blob
        files = [(plan, await _store_file(shard, row, plan)) for plan in parsed.attachments]
        return await _publish(session_factory, row, parsed, files)


async def convert_rows(rows, *, session_factory, worker_id="enrich", on_converted=None, names=None) -> Dict[Any, tuple]:
    """{row id: (name, extra_data)} of the rows that are readable now. One bad row never stops the others."""
    slots, large, names, done = asyncio.Semaphore(CONCURRENCY), asyncio.Semaphore(1), {} if names is None else names, {}

    async def one(row):
        async with (large if (row.content_size or 0) > LARGE else slots):
            try:
                result = await convert(row, session_factory=session_factory, names=names, worker_id=worker_id)
            except Exception as exc:  # noqa: BLE001
                print(f"[{worker_id}] [ARCHIVE_PREVIEW] item {row.id}: {type(exc).__name__}: {exc}")
                return
            if result is not None:
                done[row.id] = result
                if on_converted is not None:
                    await on_converted()
    await asyncio.gather(*(one(row) for row in rows))
    return done


# ── somebody opened an archive ─────────────────────────────────────────────
async def enrich_page(session_factory, resource_id, item_ids=None, *, worker_id="enrich") -> tuple:
    """Convert the items somebody looks at. (how many, the snapshots they are in: enrich_snapshot does the rest).
    Without ``item_ids`` (a request of an earlier build): nothing yet, and all snapshots of the archive."""
    async with session_factory() as s:
        if not item_ids:
            return 0, list((await s.scalars(select(Snapshot.id).where(Snapshot.resource_id == resource_id)
                                            .order_by(Snapshot.created_at.desc()))).all())
        rows = list((await s.scalars(select(SnapshotItem).join(Snapshot, Snapshot.id == SnapshotItem.snapshot_id).where(
            SnapshotItem.id.in_([_uuid.UUID(str(i)) for i in item_ids]), Snapshot.resource_id == resource_id,
            SnapshotItem.item_type == ARCHIVE_ITEM_TYPE))).all())
        s.expunge_all()
    rows = [row for row in rows if ae.needs_enrichment(row.extra_data)]
    done = await convert_rows(rows, session_factory=session_factory, worker_id=worker_id)
    return len(done), list(dict.fromkeys(row.snapshot_id for row in rows))


async def enrich_snapshot(session_factory, snapshot_id, *, worker_id="enrich") -> int:
    """Convert what is left of one snapshot, so that the archive sorts by date and is searched as a whole. Once per item:
    a snapshot without such items costs one read of its rows, and nobody asks for it (nudge_enrichment)."""
    after, count, names = "", 0, {}
    while True:
        async with session_factory() as s:
            rows = list((await s.scalars(pending_rows_stmt(snapshot_id, after=after))).all())
            s.expunge_all()
        if not rows:
            return count
        count += len(await convert_rows(rows, session_factory=session_factory, worker_id=worker_id, names=names))
        after = rows[-1].external_id


# ── what earlier builds left behind ────────────────────────────────────────
async def preview_copies_among(session, mail_resource, messages) -> set:
    """Ids of the ``messages`` (Recoverable Items of a mailbox) that are deleted copies of archive mail made by an earlier
    build to read it. Their mark: that build stored the copy as Exchange showed it, so its Message-ID and the second it was
    made are on the archive item of the same user. The user's own mail of the same Message-ID was made at another time.
    Asked only about mail that was made an hour or more after it was received. Bounded: the rows of a big converted archive
    take long to read, then the statement ends and the caller keeps everything."""
    from datetime import datetime, timedelta

    def late(m):
        try:
            made, received = (datetime.fromisoformat(m[k]) for k in ("createdDateTime", "receivedDateTime"))
            return bool(m.get("internetMessageId")) and made - received >= timedelta(hours=1)
        except (KeyError, TypeError, ValueError):
            return False
    asked: Dict[tuple, set] = {}
    for m in filter(late, messages):
        asked.setdefault((m["internetMessageId"], m["createdDateTime"]), set()).add(str(m["id"]))
    owner = getattr(mail_resource, "parent_resource_id", None)
    if not asked or owner is None:
        return set()
    await session.execute(text("SET LOCAL statement_timeout = '60s'"))
    ed = readable_json(SnapshotItem.extra_data)
    message_id, made = (ed[("raw", k)].as_string() for k in ("internetMessageId", "createdDateTime"))
    found = await session.execute(
        select(message_id, made).join(Snapshot, Snapshot.id == SnapshotItem.snapshot_id).join(Resource, Resource.id == Snapshot.resource_id)
        .where(Resource.parent_resource_id == owner, Resource.type == ResourceType.USER_ARCHIVE,
               SnapshotItem.item_type == ARCHIVE_ITEM_TYPE, ed["enrich_status"].as_string() == ae.ENRICHED,
               ed["enrich_source"].as_string().is_(None), message_id.in_({i for i, _ in asked})))
    return set().union(*(asked.get(tuple(row), ()) for row in found))


# ── somebody exports from an archive ───────────────────────────────────────
async def enrich_selected(items, *, session_factory, worker_id="export", on_converted=None) -> int:
    """Convert the ARCHIVE_ITEM rows of ``items`` that have no message yet, an earlier failure included, and set it on them
    as committed values (the caller's session stays clean). Never raises: what stays without is the export's to name."""
    from sqlalchemy.orm.attributes import set_committed_value
    rows = [it for it in items or [] if getattr(it, "item_type", None) == ARCHIVE_ITEM_TYPE and not (it.extra_data or {}).get("raw")]
    done = await convert_rows(rows, session_factory=session_factory, worker_id=worker_id, on_converted=on_converted)
    for it in rows:
        if it.id in done:
            name, extra = done[it.id]
            set_committed_value(it, "name", name)
            set_committed_value(it, "extra_data", extra)
    if len(done) < len(rows):
        print(f"[{worker_id}] [ARCHIVE_EXPORT] {len(rows) - len(done)}/{len(rows)} archive items could not be converted; they are listed as failed")
    return len(done)
