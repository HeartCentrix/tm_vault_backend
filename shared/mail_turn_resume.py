"""A paused USER_MAIL turn resumes the folders it already stored instead of reading them again.

Mail cursors publish only when the snapshot settles, so before this every resumed turn of a
mailbox's first backup re-read every folder from scratch (test VM 2026-12-05: 10 min for 5,467
messages per turn, then a throttle pause, then the same 10 min again). Each folder an earlier turn
of the SAME snapshot drained and persisted in full is recorded here with its cursor; a resumed turn
reports it exactly as that turn did (same cursor, same fresh/resumed origin) and re-queues only its
messages still waiting for attachments. A folder whose rows are no longer all there is read again.
"""
from __future__ import annotations

import json

from sqlalchemy import text

from shared.copy_executor import nul_safe_metadata


async def record_folder_drained(session, snapshot_id, folder_id, *, token, rows, fresh):
    """Folder ``folder_id`` was drained in full and its ``rows`` messages are stored in the
    in-progress snapshot; ``fresh`` = read from scratch (no cursor, or its cursor was evicted)."""
    await session.execute(text(
        "UPDATE snapshots SET extra_data = jsonb_set(COALESCE(extra_data::jsonb, '{}'::jsonb), "
        "'{mail_drained_folders}', COALESCE(extra_data::jsonb->'mail_drained_folders', '{}'::jsonb) "
        "|| jsonb_build_object(CAST(:fid AS text), CAST(:v AS jsonb)), true)::json "
        "WHERE id = CAST(:sid AS uuid) AND status = 'IN_PROGRESS'"),
        {"sid": str(snapshot_id), "fid": str(folder_id),
         "v": json.dumps({"token": token, "rows": int(rows), "fresh": bool(fresh)})})


async def folders_drained_earlier(session, snapshot_id, folder_paths) -> dict:
    """``{folder_id: record}`` for the planned folders (``folder_paths``: id -> path) an earlier turn
    of this in-progress snapshot stored in full, when at least that many rows still carry the path."""
    rec = await session.scalar(text(
        "SELECT extra_data::jsonb->'mail_drained_folders' FROM snapshots "
        "WHERE id = CAST(:sid AS uuid) AND status = 'IN_PROGRESS'"), {"sid": str(snapshot_id)})
    if isinstance(rec, str):
        rec = json.loads(rec)
    rec = {f: r for f, r in (rec or {}).items()
           if f in folder_paths and isinstance(r, dict) and r.get("token")}
    if not rec:
        return {}
    counts = dict((await session.execute(text(
        "SELECT folder_path, count(*) FROM snapshot_items WHERE snapshot_id = CAST(:sid AS uuid) "
        "AND item_type = 'EMAIL' AND folder_path = ANY(CAST(:paths AS TEXT[])) GROUP BY folder_path"),
        {"sid": str(snapshot_id), "paths": sorted({folder_paths[f] or "" for f in rec})})).all())
    return {f: r for f, r in rec.items() if counts.get(folder_paths[f] or "", 0) >= int(r.get("rows") or 0)}


async def messages_awaiting_attachments(session, snapshot_id, paths) -> list:
    """Raw messages this snapshot stored under ``paths`` that need attachment work (declared
    attachments or inline cid: images) and own no attachment row yet."""
    m = nul_safe_metadata("e")
    rows = await session.scalars(text(
        f"SELECT {m}->'raw' FROM snapshot_items e WHERE e.snapshot_id = CAST(:sid AS uuid) "
        "AND e.item_type = 'EMAIL' AND e.folder_path = ANY(CAST(:paths AS TEXT[])) "
        f"AND (({m}->'raw'->>'hasAttachments') = 'true' OR strpos(lower({m}->'raw'->'body'->>'content'), 'cid:') > 0) "
        "AND NOT EXISTS (SELECT 1 FROM snapshot_items a WHERE a.snapshot_id = e.snapshot_id "
        "AND a.item_type = 'EMAIL_ATTACHMENT' "
        "AND COALESCE(a.parent_external_id, split_part(a.external_id, '::', 1)) = e.external_id)"),
        {"sid": str(snapshot_id), "paths": sorted({p or "" for p in paths})})
    return [r for r in rows if isinstance(r, dict)]
