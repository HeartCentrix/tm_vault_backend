-- TM finding G: which chat sets have messages that a failed (or abandoned) run captured but
-- that are missing from the chat set's latest good restore point.
-- READ-ONLY. Runs on the 5b00dad schema, on the new build's schema and on production (0006).
--
-- Usage:  psql "$DATABASE_URL" -f g_find_affected_chat_sets.sql > g_before.txt 2>&1   (g_after.txt after the repair)
--
-- A run is "unusable" when it is FAILED, still IN_PROGRESS while a newer run exists, cancelled,
-- or its required copy failed (the same rule the backup worker uses before it trusts a run).
-- One row per unusable run that was followed by a good run: how many of its chat messages,
-- attachments and hosted contents the latest good snapshot lacks, how many chats miss messages
-- and how many miss only attachments or hosted contents. The TOTAL row sums them; it is 0 once
-- every row is repaired. Output: ids and counts only.
\set ON_ERROR_STOP on
\timing on
BEGIN READ ONLY;
SET LOCAL statement_timeout = '30min';
SET LOCAL timezone = 'UTC';  -- snapshot times are stored as UTC

-- Older code (5b00dad) erased copy_required_failed when a sibling shard's copy finished cleanly;
-- the abandoned workflow or its FAILED/CANCELLED task is still there (copy_workflow.begin_resume's
-- rule). A PARTIAL workflow alone may only have lost source files. Production (0006) has no copy
-- workflows, so the check is left out there.
SELECT CASE WHEN to_regclass('copy_workflows') IS NULL THEN 'true' ELSE $sql$
       NOT EXISTS (SELECT 1 FROM copy_workflows cw WHERE cw.target_snapshot_id = s.id
                    AND (cw.state = 'FAILED' OR EXISTS (SELECT 1 FROM copy_work_tasks ct
                         WHERE ct.workflow_id = cw.id AND ct.capture_attempt = cw.capture_attempt
                           AND ct.state IN ('FAILED','CANCELLED'))))$sql$ END AS copy_not_failed \gset

WITH attempts AS (
    SELECT s.id, s.resource_id, r.tenant_id, s.status::text AS status, s.created_at,
           s.status::text IN ('COMPLETED','PARTIAL')
           AND s.extra_data->>'cancelled_at' IS NULL
           -- The old stale sweep set COMPLETED on dead non-partitioned runs: their rows are a delta
           -- (migration 0030 flags these copy_required_failed; this covers a database without it).
           AND NOT (s.status::text = 'COMPLETED' AND COALESCE(s.extra_data->>'stale_sweep','false') = 'true'
                    AND NOT EXISTS (SELECT 1 FROM snapshot_partitions sp WHERE sp.snapshot_id = s.id))
           AND COALESCE(s.extra_data->>'copy_required_failed','false') <> 'true'
           AND COALESCE(s.extra_data->>'chat_carry_forward_failed','false') <> 'true'
           AND :copy_not_failed AS usable
      FROM snapshots s JOIN resources r ON r.id = s.resource_id
     WHERE r.type::text = 'USER_CHATS'
       AND s.status::text NOT IN ('SKIPPED','PENDING_DELETION')
       AND COALESCE(s.extra_data->>'skipped_concurrent','false') <> 'true'
), unusable AS (
    SELECT a.* FROM attempts a
     WHERE NOT a.usable
       AND EXISTS (SELECT 1 FROM attempts later
                    WHERE later.resource_id = a.resource_id AND later.usable AND later.created_at > a.created_at)
), latest_good AS (
    SELECT DISTINCT ON (resource_id) resource_id, id AS latest_good_id, created_at AS latest_good_at
      FROM attempts WHERE usable ORDER BY resource_id, created_at DESC
), missing AS (
    SELECT u.tenant_id, u.resource_id, u.id, u.status, u.created_at, lg.latest_good_id, lg.latest_good_at,
           si.item_type,
           -- Attachments and hosted contents point at their message; the message row names the chat.
           CASE WHEN si.item_type = 'TEAMS_CHAT_MESSAGE' THEN si.parent_external_id
                ELSE COALESCE((SELECT m.parent_external_id FROM snapshot_items m
                                WHERE m.snapshot_id IN (u.id, lg.latest_good_id)
                                  AND m.external_id = si.parent_external_id
                                  AND m.item_type = 'TEAMS_CHAT_MESSAGE' LIMIT 1),
                              si.metadata->>'chat_id') END AS chat_id
      FROM unusable u
      JOIN latest_good lg ON lg.resource_id = u.resource_id
      JOIN snapshot_items si ON si.snapshot_id = u.id
       AND si.item_type IN ('TEAMS_CHAT_MESSAGE','CHAT_ATTACHMENT','CHAT_HOSTED_CONTENT')
     WHERE NOT EXISTS (SELECT 1 FROM snapshot_items g
                        WHERE g.snapshot_id = lg.latest_good_id
                          AND g.external_id = si.external_id AND g.item_type = si.item_type)
)
SELECT tenant_id, resource_id, id AS unusable_snapshot_id,
       CASE WHEN GROUPING(id) = 1 THEN 'TOTAL' ELSE status END AS status, created_at,
       latest_good_id, latest_good_at,
       count(*) FILTER (WHERE item_type = 'TEAMS_CHAT_MESSAGE') AS messages_missing,
       count(*) FILTER (WHERE item_type = 'CHAT_ATTACHMENT') AS attachments_missing,
       count(*) FILTER (WHERE item_type = 'CHAT_HOSTED_CONTENT') AS hosted_contents_missing,
       count(DISTINCT chat_id) FILTER (WHERE item_type = 'TEAMS_CHAT_MESSAGE') AS chats_missing_messages,
       count(DISTINCT chat_id) - count(DISTINCT chat_id) FILTER (WHERE item_type = 'TEAMS_CHAT_MESSAGE')
           AS chats_missing_only_files
  FROM missing
 GROUP BY GROUPING SETS ((tenant_id, resource_id, id, status, created_at, latest_good_id, latest_good_at), ())
 ORDER BY GROUPING(id), messages_missing DESC;

ROLLBACK;
