"""A paused USER_MAIL turn resumes the folders it already stored instead of reading them again.

Mail cursors publish only when the snapshot settles, so before this every resumed turn of a
mailbox's first backup re-read every folder from scratch (test VM 2026-12-05: 10 min for 5,467
messages per turn, then a throttle pause, then the same 10 min again). Each folder an earlier turn
of the SAME snapshot drained and persisted in full is recorded here with its cursor; a resumed turn
reports it exactly as that turn did (same cursor, same fresh/resumed origin) and re-queues only its
messages still waiting for attachments. A folder whose rows are no longer all there is read again.
A folder paused part way records the next page to read (record_folder_page) the same way.
"""
from __future__ import annotations

import json

from sqlalchemy import text

from shared.copy_executor import nul_safe_metadata


async def _record(session, snapshot_id, key, folder_id, value):
    await session.execute(text(
        "UPDATE snapshots SET extra_data = jsonb_set(COALESCE(extra_data::jsonb, '{}'::jsonb), "
        "ARRAY[CAST(:key AS text)], COALESCE(extra_data::jsonb->CAST(:key AS text), '{}'::jsonb) "
        "|| jsonb_build_object(CAST(:fid AS text), CAST(:v AS jsonb)), true)::json "
        "WHERE id = CAST(:sid AS uuid) AND status = 'IN_PROGRESS'"),
        {"sid": str(snapshot_id), "key": key, "fid": str(folder_id), "v": json.dumps(value)})


async def _earlier(session, snapshot_id, key, field, folder_paths) -> dict:
    rec = await session.scalar(text(
        "SELECT extra_data::jsonb->CAST(:key AS text) FROM snapshots "
        "WHERE id = CAST(:sid AS uuid) AND status = 'IN_PROGRESS'"), {"sid": str(snapshot_id), "key": key})
    if isinstance(rec, str):
        rec = json.loads(rec)
    rec = {f: r for f, r in (rec or {}).items()
           if f in folder_paths and isinstance(r, dict) and r.get(field)}
    if not rec:
        return {}
    counts = dict((await session.execute(text(
        "SELECT folder_path, count(*) FROM snapshot_items WHERE snapshot_id = CAST(:sid AS uuid) "
        "AND item_type = 'EMAIL' AND folder_path = ANY(CAST(:paths AS TEXT[])) GROUP BY folder_path"),
        {"sid": str(snapshot_id), "paths": sorted({folder_paths[f] or "" for f in rec})})).all())
    return {f: r for f, r in rec.items() if counts.get(folder_paths[f] or "", 0) >= int(r.get("rows") or 0)}


async def record_folder_drained(session, snapshot_id, folder_id, *, token, rows, fresh):
    """Folder ``folder_id`` was drained in full and its ``rows`` messages are stored in the
    in-progress snapshot; ``fresh`` = read from scratch (no cursor, or its cursor was evicted)."""
    await _record(session, snapshot_id, "mail_drained_folders", folder_id,
                  {"token": token, "rows": int(rows), "fresh": bool(fresh)})


async def folders_drained_earlier(session, snapshot_id, folder_paths) -> dict:
    """``{folder_id: record}`` for the planned folders (``folder_paths``: id -> path) an earlier turn
    of this in-progress snapshot stored in full, when at least that many rows still carry the path."""
    return await _earlier(session, snapshot_id, "mail_drained_folders", "token", folder_paths)


async def record_folder_page(session, snapshot_id, folder_id, *, next_link, rows, fresh):
    """Part of folder ``folder_id`` is stored: its first ``rows`` messages, every page before
    ``next_link`` (the delta walk's nextLink). A turn paused inside the folder resumes there instead
    of reading the folder from its start (shared inbox, tmv-a 2026-12-10: 220k messages re-read)."""
    await _record(session, snapshot_id, "mail_folder_pages", folder_id,
                  {"next": next_link, "rows": int(rows), "fresh": bool(fresh)})


async def folder_pages_earlier(session, snapshot_id, folder_paths) -> dict:
    """``{folder_id: {next, rows, fresh}}``: where an earlier turn of this in-progress snapshot stopped
    inside a planned folder, while at least ``rows`` rows still carry the folder's path."""
    return await _earlier(session, snapshot_id, "mail_folder_pages", "next", folder_paths)


async def messages_awaiting_attachments(session, snapshot_id, paths) -> list:
    """Raw messages this snapshot stored under ``paths`` that need attachment work (declared
    attachments or inline cid: images) and own no attachment row yet."""
    m = nul_safe_metadata("e")
    rows = await session.scalars(text(
        f"SELECT {m}->'raw' FROM snapshot_items e WHERE e.snapshot_id = CAST(:sid AS uuid) "
        "AND e.item_type = 'EMAIL' AND e.folder_path = ANY(CAST(:paths AS TEXT[])) "
        f"AND (({m}->'raw'->>'hasAttachments') = 'true' OR {m}->'raw'->>'_tmvAttachmentHint' IS NOT NULL OR strpos(lower({m}->'raw'->'body'->>'content'), 'cid:') > 0) "
        f"AND ({m}->>'attachments_skipped') IS NULL "
        "AND NOT EXISTS (SELECT 1 FROM snapshot_items a WHERE a.snapshot_id = e.snapshot_id "
        "AND a.item_type = 'EMAIL_ATTACHMENT' "
        "AND COALESCE(a.parent_external_id, split_part(a.external_id, '::', 1)) = e.external_id)"),
        {"sid": str(snapshot_id), "paths": sorted({p or "" for p in paths})})
    return [r for r in rows if isinstance(r, dict)]


async def _queue_attachment_recheck(session, snapshot_id, ids):
    """One follow-up per skipped message revision, even when the reason changes.

    Compare just this batch against the planned source and its overlay base. The
    per-folder queue and skip markers commit together, including across shards.
    """
    current, previous = nul_safe_metadata("e"), nul_safe_metadata("old")
    await session.execute(text(f"""
        WITH skipped AS (
            SELECT DISTINCT {current}->'raw'->>'parentFolderId' AS fid
            FROM snapshots s JOIN snapshot_items e ON e.snapshot_id = s.id
            LEFT JOIN snapshots p ON p.resource_id = s.resource_id
                AND p.id = CAST(s.extra_data->'mail_attachment_recheck'->>'source' AS uuid)
            WHERE s.id = CAST(:sid AS uuid) AND s.status = 'IN_PROGRESS'
              AND s.extra_data->'mail_attachment_recheck' IS NOT NULL
              AND e.item_type = 'EMAIL' AND e.external_id = ANY(CAST(:ids AS text[]))
              AND NOT EXISTS (
                  SELECT 1 FROM snapshot_items old
                  WHERE old.snapshot_id IN (p.id, p.overlay_base_id)
                    AND old.item_type = 'EMAIL' AND old.external_id = e.external_id
                    AND (old.snapshot_id = p.id OR (
                        NOT EXISTS (SELECT 1 FROM snapshot_overlay_removals r
                                    WHERE r.snapshot_id=p.id AND r.item_type='EMAIL' AND r.external_id=e.external_id)
                        AND NOT EXISTS (SELECT 1 FROM snapshot_items own
                                        WHERE own.snapshot_id=p.id AND own.item_type='EMAIL' AND own.external_id=e.external_id)))
                    AND {previous}->>'attachments_skipped' IS NOT NULL
                    AND {previous}->'raw'->>'parentFolderId' = {current}->'raw'->>'parentFolderId'
                    AND {previous}->'raw'->>'changeKey' IS NOT DISTINCT FROM {current}->'raw'->>'changeKey'
              )
        ), pending AS (
            SELECT jsonb_object_agg(fid, true) AS folders FROM skipped WHERE fid IS NOT NULL
        )
        UPDATE snapshots s SET extra_data = jsonb_set(s.extra_data::jsonb,
            '{{mail_attachment_recheck,due}}',
            COALESCE(s.extra_data::jsonb->'mail_attachment_recheck'->'due', '{{}}'::jsonb)
                || pending.folders, true)::json
        FROM pending WHERE s.id = CAST(:sid AS uuid) AND pending.folders IS NOT NULL
    """), {"sid": str(snapshot_id), "ids": ids})


async def skip_message_attachments(session, snapshot_id, reasons) -> dict:
    """``reasons``: {message id: why} for messages whose attachments cannot be fetched (deleted since
    they were listed, or their cid: images are in no MIME part). Their EMAIL row in this snapshot gets
    ``attachments_skipped`` = why. A later turn skips these messages. The next USER_MAIL
    backup rechecks affected folders once. The snapshot retains ``mail_attachments_skipped``
    counts even if Microsoft still cannot supply the files. Returns {why: newly marked}."""
    from shared.mail_overlay import _COPY_COLUMNS
    ids = sorted(str(i) for i in reasons if i)
    if not ids:
        return {}
    p = {"sid": str(snapshot_id), "ids": ids, "why": [reasons[i] for i in ids]}
    # An overlay inherits the row from its base (the heal path): own a copy so the mark is in its inventory.
    await session.execute(text(
        f"INSERT INTO snapshot_items (id, snapshot_id, {_COPY_COLUMNS}, created_at) "
        f"SELECT gen_random_uuid(), CAST(:sid AS uuid), {', '.join('e.' + c for c in _COPY_COLUMNS.split(', '))}, NOW() "
        "FROM snapshot_items_effective(CAST(:sid AS uuid)) e WHERE e.item_type = 'EMAIL' "
        "AND e.external_id = ANY(CAST(:ids AS TEXT[])) AND e.snapshot_id <> CAST(:sid AS uuid) "
        "ON CONFLICT DO NOTHING"), p)
    # Text, not jsonb: a body holding a \u0000 escape cannot be cast to jsonb.
    m = nul_safe_metadata("e")
    marked = (await session.scalars(text(
        "UPDATE snapshot_items e SET metadata = CASE "
        "  WHEN e.metadata IS NULL OR json_typeof(e.metadata) <> 'object' OR e.metadata::text ~ '^\\s*\\{\\s*\\}\\s*$' "
        "  THEN json_build_object('attachments_skipped', s.why) "
        "  ELSE (rtrim(json_build_object('attachments_skipped', s.why)::text, '}') || ', ' "
        "        || substr(ltrim(e.metadata::text), 2))::json END "
        "FROM unnest(CAST(:ids AS TEXT[]), CAST(:why AS TEXT[])) AS s(id, why) "
        "WHERE e.snapshot_id = CAST(:sid AS uuid) AND e.item_type = 'EMAIL' AND e.external_id = s.id "
        f"AND ({m}->>'attachments_skipped') IS NULL RETURNING s.why"), p)).all()
    # An idempotent retry can update zero rows. Distinguish an already
    # recorded skip from a missing parent before committing this batch.
    if len(marked) != len(ids) and await messages_attachments_skipped(session, snapshot_id, ids) != set(ids):
        raise RuntimeError("mail attachment skip receipt missing")
    if marked:
        await _queue_attachment_recheck(session, snapshot_id, ids)
    counts: dict = {}
    for why in marked:
        counts[why] = counts.get(why, 0) + 1
    for why, n in counts.items():
        await session.execute(text(
            "UPDATE snapshots SET extra_data = jsonb_set(COALESCE(extra_data::jsonb, '{}'::jsonb), "
            "'{mail_attachments_skipped}', COALESCE(extra_data::jsonb->'mail_attachments_skipped', '{}'::jsonb) "
            "|| jsonb_build_object(CAST(:why AS text), "
            "   COALESCE((extra_data::jsonb->'mail_attachments_skipped'->>CAST(:why AS text))::int, 0) + :n), true)::json "
            "WHERE id = CAST(:sid AS uuid)"), {"sid": str(snapshot_id), "why": why, "n": n})
    return counts


async def messages_attachments_skipped(session, snapshot_id, ids) -> set:
    """Those of ``ids`` whose attachments this snapshot gave up on (skip_message_attachments)."""
    ids = sorted({str(i) for i in ids or () if i})
    if not ids:
        return set()
    m = nul_safe_metadata("e")
    rows = await session.scalars(text(
        "SELECT e.external_id FROM snapshot_items e WHERE e.snapshot_id = CAST(:sid AS uuid) "
        "AND e.item_type = 'EMAIL' AND e.external_id = ANY(CAST(:ids AS TEXT[])) "
        f"AND ({m}->>'attachments_skipped') IS NOT NULL"), {"sid": str(snapshot_id), "ids": ids})
    return set(rows)
