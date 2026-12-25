"""The cursors of a cancelled run.

Cancel deletes what a running backup stored. Mail folders, site libraries, Teams channels and group posts move their
cursors while the run still goes on, so the next backup would ask only for newer changes and the deleted ones would be in
no backup. ``give_cursors_back`` forgets every cursor the run may have moved, in the transaction that cancels it: the next
backup reads there from the start again. ``may_move_cursor`` keeps a worker that has not noticed the cancel from moving
one afterwards. (OneDrive, contacts and calendar cursors move only with a finished run; an archive and the chat catalogue
compare with the last backup itself.)"""
from __future__ import annotations

import json
import re

from sqlalchemy import text

# extra_data.cancel_phase of a snapshot whose cursors were given back when it was cancelled. One without it (cancelled by
# an older build, or noticed by the worker first) gets that from the scheduler's sweep, before its rows are deleted.
CURSORS_GIVEN_BACK = "cursors_given_back"

# FOR SHARE: a cancel of this snapshot waits until the caller's cursor write is committed, and then takes it back.
_MAY_MOVE = text("""
    SELECT s.status::text <> 'PENDING_DELETION' AND s.extra_data->>'cancelled_at' IS NULL
       AND (s.status::text IN ('COMPLETED', 'PARTIAL') OR COALESCE(j.status::text, '') NOT IN ('CANCELLED', 'CANCELLING'))
      FROM snapshots s LEFT JOIN jobs j ON j.id = s.job_id
     WHERE s.id = CAST(:sid AS uuid) FOR SHARE OF s""")

# ``began``: five minutes early, for the clocks of worker and database. Too early costs one full read, too late loses data.
_RUN = """run AS (
    SELECT s.id, s.resource_id, LEAST(s.started_at, s.created_at) AS started,
           ((LEAST(s.started_at, s.created_at) - INTERVAL '5 minutes') AT TIME ZONE 'UTC')::timestamp AS began
      FROM snapshots s WHERE s.id = ANY(CAST(:ids AS uuid[])))"""

_MAIL = f"""WITH {_RUN}, gone AS (
    DELETE FROM mail_folder_delta d USING run WHERE d.resource_id = run.resource_id AND d.updated_at >= run.began
    RETURNING d.resource_id, d.folder_id)
DELETE FROM mail_folder_fingerprint f USING gone WHERE f.resource_id = gone.resource_id AND f.folder_id = gone.folder_id"""

_SITES = f"""WITH {_RUN}
DELETE FROM sharepoint_drive_delta d USING run WHERE d.resource_id = run.resource_id AND d.updated_at >= run.began
   AND d.drive_id NOT LIKE 'permissions:%'"""   # no cursor: it names this run, which makes the next one list the library in full

# A run writes its own start less the worker's _CHANNEL_SINCE_SLACK (10 minutes) for each channel it has read. A full run
# that could not read every thread's replies leaves that mark, but not the lists of such threads.
_CHANNELS = f"""WITH {_RUN}, moved AS (
    SELECT r.id, array_agg(c.key) AS channels FROM run JOIN resources r ON r.id = run.resource_id,
           jsonb_each_text(COALESCE(NULLIF(r.metadata::jsonb->'channel_modified_since', 'null'), '{{}}')) c
     WHERE c.value >= to_char(date_trunc('second', run.started - INTERVAL '10 minutes'), 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
        OR ((r.metadata::jsonb->'channel_reply_retry' ? c.key OR r.metadata::jsonb->'channel_reply_inaccessible' ? c.key)
            AND EXISTS (SELECT 1 FROM snapshot_items i WHERE i.snapshot_id = run.id))
     GROUP BY r.id)
UPDATE resources r SET metadata = (r.metadata::jsonb || jsonb_build_object(
       'channel_modified_since', (r.metadata::jsonb->'channel_modified_since') - moved.channels,
       'channel_delta_tokens', COALESCE(NULLIF(r.metadata::jsonb->'channel_delta_tokens', 'null'), '{{}}') - moved.channels))::json
  FROM moved WHERE r.id = moved.id"""

# Keys of resources.metadata without a time of their own, and the items whose presence shows that the run moved them
# (none named: any item). The first are copies of the two tables above, read for a folder or library without a row: they
# go in any case, which costs nothing where there is a row.
_UNDATED = f"""WITH {_RUN}
UPDATE resources r SET metadata = (r.metadata::jsonb - CAST(:keys AS text[]))::json FROM run
 WHERE r.id = run.resource_id AND r.metadata::jsonb ?| CAST(:keys AS text[])
   AND (CAST(:types AS text[]) IS NULL OR EXISTS (
        SELECT 1 FROM snapshot_items i WHERE i.snapshot_id = run.id
           AND (CAST(:types AS text[]) = '{{}}' OR i.item_type = ANY(CAST(:types AS text[])))))"""
_UNDATED_CURSORS = (
    (["mail_delta_tokens_by_folder", "mail_folder_fingerprints", "mail_folder_baseline_at", "drive_delta_tokens_by_site"], None),
    (["delta_token", "mail_delta_token", "calendar_delta_token", "calendar_subcalendar_fetched_at", "chat_delta_tokens"], []),
    (["group_mailbox_watermark", "group_mailbox_attachments_from"],
     ["GROUP_MAILBOX_THREAD", "GROUP_MAILBOX_POST", "GROUP_MAILBOX_ATTACHMENT"]),
)

# resources.metadata is json, which stores a zero byte or half a surrogate pair; jsonb, used above, refuses the document.
# A whole pair (every emoji) is fine and stays in the database: documents can be large.
_UNREADABLE = text(r"""
    SELECT r.id, r.metadata::text FROM resources r
     WHERE r.id IN (SELECT s.resource_id FROM snapshots s WHERE s.id = ANY(CAST(:ids AS uuid[])))
       AND r.metadata::text ~ '\\u(0000|[dD][89a-fA-F])'
       AND regexp_replace(r.metadata::text, '\\u[dD][89abAB]..\\u[dD][c-fC-F]..', '', 'g') ~ '\\u(0000|[dD][89a-fA-F])'
     ORDER BY r.id FOR UPDATE""")
_ZERO_BYTE = re.compile(r"(?<!\\)((?:\\\\)*)\\u0000")

# The older chat writer's cursors belong to the chat, not to the run, and move whatever happens to it. While the failed run
# exists the next one reads past them (backup-worker _CHAT_GAP_SQL); this is for when it is gone.
_CHATS = text("""
    WITH chats AS (
        SELECT DISTINCT r.tenant_id, i.parent_external_id AS chat_id
          FROM snapshots s JOIN resources r ON r.id = s.resource_id
          JOIN snapshot_items i ON i.snapshot_id = s.id AND i.item_type = 'TEAMS_CHAT_MESSAGE'
         WHERE s.id = ANY(CAST(:ids AS uuid[])) AND COALESCE(s.extra_data->>'chat_inventory_format', '') <> '1')
    UPDATE chat_threads t SET drain_cursor = NULL, last_drained_at = NULL
      FROM chats WHERE t.tenant_id = chats.tenant_id AND t.chat_id = chats.chat_id""")


async def may_move_cursor(session, snapshot_id) -> bool:
    """Whether this run may still move a cursor: not once it is cancelled or being deleted. Holds a cancel off until the
    caller's transaction ends."""
    return bool(await session.scalar(_MAY_MOVE, {"sid": str(snapshot_id)}))


async def give_cursors_back(session, snapshot_ids) -> None:
    """Forget the cursors these runs may have moved. The caller has just taken the runs out of IN_PROGRESS, uncommitted."""
    ids = [str(s) for s in snapshot_ids]
    if not ids:
        return
    for rid, stored in (await session.execute(_UNREADABLE, {"ids": ids})).all():
        clean = _ZERO_BYTE.sub(r"\1", json.dumps(json.loads(stored), ensure_ascii=False)).encode(errors="ignore").decode()
        if json.loads(clean) != json.loads(stored):
            await session.execute(text("UPDATE resources SET metadata = CAST(:clean AS json) WHERE id = :rid"),
                                  {"clean": clean, "rid": rid})
    for statement in (_MAIL, _SITES, _CHANNELS):
        await session.execute(text(statement), {"ids": ids})
    for keys, types in _UNDATED_CURSORS:
        await session.execute(text(_UNDATED), {"ids": ids, "keys": keys, "types": types})


async def forget_chat_cursors(session, snapshot_ids) -> None:
    """Before the rows of these runs are deleted: the next backup of anyone in their chats reads those from the start."""
    if snapshot_ids:
        await session.execute(_CHATS, {"ids": [str(s) for s in snapshot_ids]})
