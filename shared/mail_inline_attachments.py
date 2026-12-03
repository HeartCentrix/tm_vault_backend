"""Move a mail carry-forward prior's inline attachment bytes to blob storage, in place.

Attachments <=256 KB used to be stored in ``snapshot_items.metadata.inline_b64``, and every changed
mailbox's carry-forward copied every prior row, bytes included (Railway 2026-11-06 incremental #1:
Rohit 7,085 rows, 247 MB inline, 245 s of copy). Before a carry copies its prior, that prior's
inline EMAIL_ATTACHMENT rows are uploaded with the capture path's content-hash dedup and rewritten
to exactly what a blob-backed attachment row holds; every other metadata key is kept. ``content_size``,
``external_id`` and ``created_at`` never change, so snapshot totals and the protected-size ledger
(identity = external_id, size = content_size) are untouched.

The carry copies the prior's effective inventory (``snapshot_items_effective``): with mail overlays that
is the overlay's own rows plus the base rows it neither owns nor hides, and those base rows keep the
base's snapshot_id. Each row moves under its own snapshot; rows the overlay hides are not touched.

Bounded batches, each its own transaction. Idempotent and resumable: a row is rewritten only while it
is still inline, a failed upload leaves it inline (the copy still carries it, as before) and the next
carry retries it. A row whose stored json PostgreSQL's json operators reject (a ``\\u0000`` escape, which
the json column accepts) stays inline without stopping the rest. Racing runs agree: the blob path is a
function of the row's snapshot and the content hash, and rows are locked in id order before the
conditional update.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from shared.db_retry import first_db_sqlstate
from shared.mail_snapshot_reuse import MAIL_PRIOR_SNAPSHOT_SQL

_INLINE = "COALESCE(si.metadata->>'inline_b64', '') <> ''"


async def externalize_prior_mail_attachments(factory, *, tenant_id, resource_id, target_snapshot_id,
                                             current_job_id, shard, container, batch_rows=32) -> int:
    """Externalize the inline attachments the mail carry will copy into ``target_snapshot_id``: the
    effective inventory of MAIL_PRIOR_SNAPSHOT_SQL, the carry's own source. Returns rows moved."""
    from shared.azure_storage import azure_storage_manager, upload_blob_with_dedup

    # Rows at or under MAIL_ATTACHMENT_INLINE_MAX_BYTES are what the operator chose to keep inline.
    keep = int(os.getenv("MAIL_ATTACHMENT_INLINE_MAX_BYTES", "0"))
    dedup_min = int(os.getenv("BLOB_DEDUP_MIN_SIZE_BYTES", "1024"))
    async with factory() as session:
        prior = (await session.execute(text(
            "SELECT p.id, p.created_at, b.id AS base_id, b.created_at AS base_created_at FROM snapshots p "
            "LEFT JOIN snapshots b ON b.id = p.overlay_base_id WHERE p.id = " + MAIL_PRIOR_SNAPSHOT_SQL),
            {"rid": str(resource_id), "tsid": str(target_snapshot_id),
             "jid": str(current_job_id) if current_job_id else None})).first()
        if prior is None:
            return 0
        # What the carry copies: the prior's effective inventory (an overlay's base rows included).
        # Inline rows have no blob_path; this never reads (detoasts) a blob row's metadata, so an
        # already-externalized prior costs index scans of its and its base's attachment rows. Each
        # batch re-checks inline_b64 itself.
        ids = [row[0] for row in await session.execute(text(
            "SELECT si.id FROM snapshot_items_effective(CAST(:sid AS uuid)) si "
            "WHERE si.item_type = 'EMAIL_ATTACHMENT' AND si.blob_path IS NULL "
            "AND COALESCE(si.content_size, 0) > :keep ORDER BY si.id"), {"sid": str(prior.id), "keep": keep})]
    stamps = {sid: at.strftime("%Y%m%dT%H%M%S") for sid, at in
              ((prior.id, prior.created_at), (prior.base_id, prior.base_created_at)) if sid}
    paths: dict = {}  # (snapshot, content hash) -> blob path, or None when its upload failed this run

    async def upload(key, data):
        sid, digest = key
        path = azure_storage_manager.build_blob_path(
            str(tenant_id), str(resource_id), str(sid), f"att_{digest[:40]}", timestamp=stamps[sid])
        try:
            result = await upload_blob_with_dedup(tenant_id, digest, container, path, data, shard,
                                                  max_retries=3, min_size_bytes=dedup_min)
        except Exception as exc:
            print(f"[MAIL-EXTERNALIZE] upload {digest[:12]} failed: {type(exc).__name__}: {exc}")
            result = None
        paths[key] = (result or {}).get("blob_path", path) if (result or {}).get("success") else None

    async def move(chunk):
        """One batch: returns (rows moved, every upload failed)."""
        async with factory() as session:
            # Fenced: json operators run on this batch's rows only, never on a neighbour a scan passes.
            rows = (await session.execute(text(
                "WITH picked AS MATERIALIZED (SELECT si.id, si.snapshot_id, si.metadata FROM snapshot_items si "
                "  WHERE si.id = ANY(CAST(:ids AS uuid[]))) "
                "SELECT si.id, si.snapshot_id, si.metadata->>'inline_b64' FROM picked si WHERE " + _INLINE),
                {"ids": [str(i) for i in chunk]})).all()
        contents = {}
        for item_id, sid, encoded in rows:
            try:
                data = base64.b64decode(encoded)
            except Exception:
                continue  # left inline; the copy carries it as before
            contents[item_id] = ((sid, hashlib.sha256(data).hexdigest()), data)
        pending = {key: data for key, data in contents.values() if key not in paths}
        await asyncio.gather(*(upload(key, data) for key, data in pending.items()))
        done = [{"id": str(item_id), "sid": str(key[0]), "blob_path": paths[key], "sha": key[1]}
                for item_id, (key, _) in contents.items() if paths.get(key)]
        return (await _rewrite(factory, done, shard) if done else 0), bool(pending) and not any(
            paths[key] for key in pending)

    async def move_rows_apart(chunk):
        """move(), but a data error (sqlstate class 22: json PostgreSQL cannot read) is retried row by row,
        so only the bad row stays inline. Anything else still stops the run."""
        try:
            return await move(chunk)
        except DBAPIError as exc:
            code = first_db_sqlstate(exc) or ""
            if not code.startswith("22"):
                raise
            if len(chunk) == 1:
                print(f"[MAIL-EXTERNALIZE] item {chunk[0]} left inline (sqlstate {code})")
                return 0, False
            results = [await move_rows_apart([one]) for one in chunk]
            return sum(n for n, _ in results), all(outage for _, outage in results)

    moved = 0
    for start in range(0, len(ids), batch_rows):
        count, outage = await move_rows_apart(ids[start:start + batch_rows])
        moved += count
        if outage:
            print(f"[MAIL-EXTERNALIZE] snapshot {prior.id}: every upload in a batch failed; "
                  f"stopping, the next carry resumes")
            break
    return moved


async def _rewrite(factory, done, shard) -> int:
    """Point still-inline rows at their blob, as a capture-time blob attachment row looks; each row
    under its own snapshot_id. Locked in id order, then re-checked on the locked (latest) version."""
    async with factory.begin() as session:
        result = await session.execute(text(
            "WITH x AS (SELECT * FROM jsonb_to_recordset(CAST(:rows AS jsonb)) "
            "  AS x(id uuid, sid uuid, blob_path text, sha text)), "
            "locked AS MATERIALIZED (SELECT si.id, si.metadata FROM snapshot_items si "
            "  JOIN x ON si.snapshot_id = x.sid AND si.id = x.id ORDER BY si.id FOR UPDATE OF si), "
            "live AS (SELECT si.id FROM locked si WHERE " + _INLINE + ") "
            "UPDATE snapshot_items si SET blob_path = x.blob_path, content_hash = x.sha, "
            "  content_checksum = x.sha, encryption_key_id = NULL, "
            "  backend_id = COALESCE(CAST(:backend AS uuid), si.backend_id), "
            "  metadata = (si.metadata::jsonb - 'inline_b64')::json "
            "FROM live, x WHERE si.snapshot_id = x.sid AND si.id = live.id AND si.id = x.id"),
            {"rows": json.dumps(done),
             "backend": str(shard.backend_id) if getattr(shard, "backend_id", None) else None})
        return result.rowcount or 0
