"""A paused USER_MAIL turn resumes the folders it already stored instead of reading them again.

Mail cursors publish only when the snapshot settles, so before this every resumed turn of a
mailbox's first backup re-read every folder from scratch (test VM 2026-12-05: 10 min for 5,467
messages per turn, then a throttle pause, then the same 10 min again). Each folder an earlier turn
of the SAME snapshot drained and persisted in full is recorded here with its cursor; a resumed turn
reports it exactly as that turn did (same cursor, same fresh/resumed origin) and re-queues only its
messages still waiting for attachments. A folder whose rows are no longer all there is read again.
A folder paused part way records the next page to read (record_folder_page) the same way.

A folder whose read saw deletions is read again until the deletions are in the restore point: the carry that leaves
them out is done (mail_read_is_over), or a part of the mailbox noted them for it. From then on nothing is read
again: a change found later would meet the carried rows, or undo a deletion. The turn that finishes the run then
needs that folder's cursor too, so it is recorded beside the others (``deletions``).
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


async def record_folder_drained(session, snapshot_id, folder_id, *, token, rows, fresh, deletions=False):
    """Folder ``folder_id`` was drained in full and its ``rows`` messages are stored in the
    in-progress snapshot; ``fresh`` = read from scratch (no cursor, or its cursor was evicted).
    ``deletions``: the read saw some, a key of its own (older builds must not take it for a finished folder)."""
    await _record(session, snapshot_id, "mail_drained_with_deletions" if deletions else "mail_drained_folders", folder_id,
                  {"token": token, "rows": int(rows), "fresh": bool(fresh)})


async def folders_drained_earlier(session, snapshot_id, folder_paths, *, read_is_over=False) -> dict:
    """``{folder_id: record}`` for the planned folders (``folder_paths``: id -> path) an earlier turn
    of this in-progress snapshot stored in full, when at least that many rows still carry the path.
    ``read_is_over``: also the folders whose read saw deletions (they are in the restore point by now)."""
    found = await _earlier(session, snapshot_id, "mail_drained_folders", "token", folder_paths)
    if read_is_over:
        found = {**await _earlier(session, snapshot_id, "mail_drained_with_deletions", "token", folder_paths), **found}
    return found


def mail_read_is_over(snapshot) -> bool:
    """An earlier turn of this run already carried the unchanged mail into ``snapshot`` (as loaded when this turn
    started): an overlay, a pointer, or a full copy, which sets the mark in its own transaction. A full copy of a build
    without the mark shows by the Recovery stamp it inherited; a run that began without cursors carries nothing."""
    extra = getattr(snapshot, "extra_data", None) or {}
    return bool(getattr(snapshot, "overlay_base_id", None) or getattr(snapshot, "reuse_of_snapshot_id", None)
                or extra.get("mail_carried")
                or (getattr(snapshot, "inventory_stamp", None) == 1
                    and (extra.get("mail_bootstrap_origin") or {}).get("cursor_free") is not True))


async def cursors_moved_by_an_open_turn(session, snapshot_id) -> set:
    """Folder keys whose saved cursor is younger than this in-progress snapshot. Cursors move when a turn is done; a
    worker of an older build moved them while it read, and kept the deletions it saw in memory."""
    return set(await session.scalars(text(
        "SELECT d.folder_id FROM snapshots s JOIN mail_folder_delta d ON d.resource_id = s.resource_id "
        "WHERE s.id = CAST(:sid AS uuid) AND d.updated_at > s.created_at"), {"sid": str(snapshot_id)}))


async def cursors_a_failed_run_moved(session, resource_id, current_snapshot_id):
    """``(runs that FAILED since the mailbox's last good one, folder keys whose cursor was saved since the first of
    them began)``. No restore point holds what those runs read, so these folders are read from the start. A mailbox in
    parts gives its cursors back when it is closed. Failed runs before the last good one: shared/mail_rebaseline.py."""
    runs = (await session.execute(text("""
        SELECT f.id, f.created_at FROM snapshots f
         WHERE f.resource_id = CAST(:rid AS uuid) AND f.id IS DISTINCT FROM CAST(:current AS uuid) AND f.status = 'FAILED'
           AND NOT (COALESCE(f.extra_data::jsonb, '{}'::jsonb) ? 'mail_cursors_checked')
           AND NOT EXISTS (SELECT 1 FROM snapshot_partitions p WHERE p.snapshot_id = f.id)
           AND NOT EXISTS (SELECT 1 FROM snapshots u WHERE u.resource_id = f.resource_id AND u.created_at > f.created_at
                AND u.status IN ('COMPLETED', 'PARTIAL') AND COALESCE(u.extra_data->>'skipped_concurrent', '') <> 'true')"""),
        {"rid": str(resource_id), "current": current_snapshot_id})).all()
    keys = set(await session.scalars(text(
        "SELECT folder_id FROM mail_folder_delta WHERE resource_id = CAST(:rid AS uuid) AND updated_at >= :since"),
        {"rid": str(resource_id), "since": min(r.created_at for r in runs)})) if runs else set()
    return [r.id for r in runs], keys


async def failed_runs_checked(session, snapshot_ids) -> None:
    """Their cursors are right: the nightly re-baseline need not list the mailbox again because of them."""
    await session.execute(text(
        "UPDATE snapshots SET extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) "
        "|| jsonb_build_object('mail_cursors_checked', true))::json WHERE id = ANY(CAST(:ids AS uuid[]))"),
        {"ids": [str(i) for i in snapshot_ids]})


async def drop_mail_rows(session, snapshot_id, ids) -> None:
    """Messages this run stored and then found deleted, with their attachments."""
    await session.execute(text("""
        DELETE FROM snapshot_items
        WHERE snapshot_id = :sid
          AND (
            (item_type = 'EMAIL' AND external_id = ANY(:ids))
            OR (item_type = 'EMAIL_ATTACHMENT' AND
                COALESCE(parent_external_id, split_part(external_id, '::', 1)) = ANY(:ids))
          )
    """), {"sid": snapshot_id, "ids": sorted(ids)})


async def drop_mail_rows_not_listed(session, snapshot_id, folder_id, folder_path, listed) -> int:
    """A later turn read a folder again from the run's own cursor, all of it (``listed``: the messages it was given).
    A message an earlier turn stored there that is not among them came and went in between: Microsoft does not name
    a deletion of something this cursor never gave (asked 2026-12-25)."""
    stored = await session.scalars(text(
        "SELECT external_id FROM snapshot_items WHERE snapshot_id = CAST(:sid AS uuid) AND item_type = 'EMAIL' "
        "AND folder_path = :path"), {"sid": str(snapshot_id), "path": folder_path or ""})
    unlisted = set(stored) - set(listed)
    if not unlisted:
        return 0
    m = nul_safe_metadata("e")
    # Two folders can have one path: a folder "A/B", and "B" in "A". Recoverable Items can have it too.
    gone = set(await session.scalars(text(
        "SELECT e.external_id FROM snapshot_items e WHERE e.snapshot_id = CAST(:sid AS uuid) AND e.item_type = 'EMAIL' "
        f"AND e.external_id = ANY(CAST(:ids AS text[])) AND {m}->'raw'->>'parentFolderId' = :fid "
        f"AND COALESCE({m}->>'source_mailbox', 'primary') = 'primary'"),
        {"sid": str(snapshot_id), "ids": sorted(unlisted), "fid": str(folder_id)}))
    if gone:
        from shared.provider_work import _owned, current_claim
        if (claim := current_claim()) is not None:
            await _owned(session, claim)    # a worker that was away must not delete what its successor stored
        await drop_mail_rows(session, snapshot_id, gone)
    return len(gone)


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
    """Union new skip receipts across shards, only for the next USER_MAIL snapshot."""
    m = nul_safe_metadata("e")
    await session.execute(text(f"""
        WITH pending AS (
            SELECT jsonb_object_agg(e.external_id, {m}->'raw'->>'parentFolderId') AS messages
            FROM snapshot_items e
            WHERE e.snapshot_id = CAST(:sid AS uuid) AND e.item_type = 'EMAIL'
              AND e.external_id = ANY(CAST(:ids AS text[]))
              AND {m}->>'attachments_skipped' IS NOT NULL
              AND {m}->'raw'->>'parentFolderId' IS NOT NULL
        )
        UPDATE snapshots s SET extra_data = jsonb_set(s.extra_data::jsonb,
            '{{mail_attachment_recheck,due}}',
            COALESCE(s.extra_data::jsonb->'mail_attachment_recheck'->'due', '{{}}'::jsonb)
                || pending.messages, true)::json
        FROM pending WHERE s.id = CAST(:sid AS uuid) AND s.status = 'IN_PROGRESS'
          AND s.extra_data->'mail_attachment_recheck'->'messages' IS NOT NULL
          AND pending.messages IS NOT NULL
    """), {"sid": str(snapshot_id), "ids": ids})


async def skip_message_attachments(session, snapshot_id, reasons, errors=None) -> dict:
    """``reasons``: {message id: why} for messages whose attachments cannot be fetched (deleted since
    they were listed, or their cid: images are in no MIME part). Their EMAIL row in this snapshot gets
    ``attachments_skipped`` = why. A later turn skips these messages. The next USER_MAIL
    backup rechecks the affected messages once per run until recovered. The snapshot retains ``mail_attachments_skipped``
    counts even if Microsoft still cannot supply the files. ``errors``: {message id: provider_error record id} of an
    unproven cause, kept beside the reason. Returns {why: newly marked}."""
    from shared.mail_overlay import _COPY_COLUMNS
    ids = sorted(str(i) for i in reasons if i)
    if not ids:
        return {}
    p = {"sid": str(snapshot_id), "ids": ids, "why": [reasons[i] for i in ids], "err": [(errors or {}).get(i) for i in ids]}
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
        "  THEN json_strip_nulls(json_build_object('attachments_skipped', s.why, 'providerError', s.err)) "
        "  ELSE (rtrim(json_strip_nulls(json_build_object('attachments_skipped', s.why, 'providerError', s.err))::text, '}') || ', ' "
        "        || substr(ltrim(e.metadata::text), 2))::json END "
        "FROM unnest(CAST(:ids AS TEXT[]), CAST(:why AS TEXT[]), CAST(:err AS TEXT[])) AS s(id, why, err) "
        "WHERE e.snapshot_id = CAST(:sid AS uuid) AND e.item_type = 'EMAIL' AND e.external_id = s.id "
        f"AND ({m}->>'attachments_skipped') IS NULL RETURNING s.why"), p)).all()
    # An idempotent retry can update zero rows. Distinguish an already
    # recorded skip from a missing parent before committing this batch.
    # A message an earlier backup has a gap of need not be in this one: gone from the mailbox, or, in a mailbox in
    # parts, not carried yet. Nothing to mark then, and what was not read keeps its gap (PARTIAL) for the next backup.
    if len(marked) != len(ids):
        missing = set(ids) - await messages_attachments_skipped(session, snapshot_id, ids)
        if any(reasons[i] not in ("message_deleted", "attachments_not_read") for i in missing):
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
