-- TM finding G: repair ONE affected chat set found by g_find_affected_chat_sets.sql.
-- WRITES chat_threads.drain_cursor. Run on the clone first. Ends with ROLLBACK: read the
-- counts it prints, then change the last line to COMMIT and run it again.
--
-- What it does: for every chat that the unusable run captured messages for, and whose
-- messages are missing from the latest good snapshot, it moves the chat's shared read
-- position back to the start of the good snapshot before the unusable run (minus 5 minutes).
-- The next backup of the chat set then reads those chats again from Microsoft (messages,
-- attachments and hosted contents) and its restore point is complete. Nothing is deleted.
-- Other members of the same chats also re-read them once; that is extra reading, not a risk.
--
-- Usage (values from the g_find_affected_chat_sets.sql output row):
--   psql "$DATABASE_URL" -v unusable_snapshot_id=... -v latest_good_id=... -f g_repair_chat_set.sql
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL statement_timeout = '30min';
SET LOCAL timezone = 'UTC';  -- snapshot times are stored as UTC

CREATE TEMP TABLE g_repair ON COMMIT DROP AS
WITH target AS (
    SELECT s.id, s.resource_id, s.created_at, r.tenant_id
      FROM snapshots s JOIN resources r ON r.id = s.resource_id
     WHERE s.id = :'unusable_snapshot_id' AND r.type::text = 'USER_CHATS'
), rewind AS (
    SELECT (SELECT COALESCE(p.started_at, p.created_at) - interval '5 minutes'
              FROM snapshots p, target t
             WHERE p.resource_id = t.resource_id AND p.created_at < t.created_at
               AND p.status::text IN ('COMPLETED','PARTIAL')
               AND p.extra_data->>'cancelled_at' IS NULL
               -- The old stale sweep set COMPLETED on dead non-partitioned runs: their rows are a delta.
               AND NOT (p.status::text = 'COMPLETED' AND COALESCE(p.extra_data->>'stale_sweep','false') = 'true'
                        AND NOT EXISTS (SELECT 1 FROM snapshot_partitions sp WHERE sp.snapshot_id = p.id))
               AND COALESCE(p.extra_data->>'copy_required_failed','false') <> 'true'
               AND COALESCE(p.extra_data->>'chat_carry_forward_failed','false') <> 'true'
               -- Older code erased this flag when a sibling shard's copy finished cleanly; the abandoned
               -- workflow or its FAILED/CANCELLED task is still there. A PARTIAL workflow alone may
               -- only have lost source files, which does not make the run unusable.
               AND NOT EXISTS (SELECT 1 FROM copy_workflows cw WHERE cw.target_snapshot_id = p.id
                     AND (cw.state = 'FAILED' OR EXISTS (SELECT 1 FROM copy_work_tasks ct
                          WHERE ct.workflow_id = cw.id AND ct.capture_attempt = cw.capture_attempt
                            AND ct.state IN ('FAILED','CANCELLED'))))
             ORDER BY p.created_at DESC LIMIT 1) AS since
), missing_chats AS (
    SELECT DISTINCT si.parent_external_id AS chat_id
      FROM snapshot_items si, target t
     WHERE si.snapshot_id = t.id AND si.item_type = 'TEAMS_CHAT_MESSAGE'
       AND NOT EXISTS (SELECT 1 FROM snapshot_items g
                        WHERE g.snapshot_id = :'latest_good_id'
                          AND g.external_id = si.external_id AND g.item_type = si.item_type)
)
SELECT ct.id AS thread_id, ct.chat_id, ct.drain_cursor AS old_cursor,
       -- NULL when there is no earlier good snapshot: the chat is then read from the start.
       to_char((SELECT since FROM rewind)::timestamptz AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS new_cursor
  FROM chat_threads ct, target t
 WHERE ct.tenant_id = t.tenant_id AND ct.chat_id IN (SELECT chat_id FROM missing_chats);

SELECT count(*) AS chats_to_rewind,
       count(*) FILTER (WHERE new_cursor IS NULL) AS chats_read_from_start
  FROM g_repair;

UPDATE chat_threads ct
   SET drain_cursor = g.new_cursor, updated_at = now()
  FROM g_repair g
 WHERE ct.id = g.thread_id
   AND (g.new_cursor IS NULL OR ct.drain_cursor IS NULL
        OR ct.drain_cursor LIKE 'http%' OR ct.drain_cursor > g.new_cursor);

-- Change to COMMIT once the counts above look right.
ROLLBACK;
