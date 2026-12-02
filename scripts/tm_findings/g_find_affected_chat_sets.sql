-- TM finding G: which chat sets have messages that a failed (or abandoned) run captured but
-- that are missing from the chat set's latest good restore point.
-- READ-ONLY. Run on the CLONE first; it is also safe on production (it only reads).
--
-- Usage:  psql "$DATABASE_URL" -f g_find_affected_chat_sets.sql > g_affected.txt 2>&1
--
-- A run is "unusable" when it is FAILED, still IN_PROGRESS while a newer run exists, cancelled,
-- or its required copy failed. For each unusable run that was followed by a good run, this
-- lists how many of its chat messages, attachments and hosted contents are absent from the
-- chat set's latest good snapshot. Send us the output; it contains ids and counts only.
\set ON_ERROR_STOP on
\timing on
BEGIN READ ONLY;
SET LOCAL statement_timeout = '30min';
SET LOCAL timezone = 'UTC';  -- snapshot times are stored as UTC

WITH attempts AS (
    SELECT s.id, s.resource_id, r.tenant_id, s.status::text AS status, s.created_at,
           COALESCE(s.started_at, s.created_at) AS began,
           s.status::text IN ('COMPLETED','PARTIAL')
           AND s.extra_data->>'cancelled_at' IS NULL
           -- The old stale sweep set COMPLETED on dead non-partitioned runs: their rows are a delta.
           AND NOT (s.status::text = 'COMPLETED' AND COALESCE(s.extra_data->>'stale_sweep','false') = 'true'
                    AND NOT EXISTS (SELECT 1 FROM snapshot_partitions sp WHERE sp.snapshot_id = s.id))
           AND COALESCE(s.extra_data->>'copy_required_failed','false') <> 'true'
           AND COALESCE(s.extra_data->>'chat_carry_forward_failed','false') <> 'true'
           -- Older code erased this flag when a sibling shard's copy finished cleanly; the abandoned
           -- workflow or its FAILED/CANCELLED task is still there. A PARTIAL workflow alone may
           -- only have lost source files, which does not make the run unusable.
           AND NOT EXISTS (SELECT 1 FROM copy_workflows cw WHERE cw.target_snapshot_id = s.id
                 AND (cw.state = 'FAILED' OR EXISTS (SELECT 1 FROM copy_work_tasks ct
                      WHERE ct.workflow_id = cw.id AND ct.capture_attempt = cw.capture_attempt
                        AND ct.state IN ('FAILED','CANCELLED')))) AS usable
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
), before_good AS (
    SELECT u.id AS unusable_id,
           (SELECT p.began FROM attempts p
             WHERE p.resource_id = u.resource_id AND p.usable AND p.created_at < u.created_at
             ORDER BY p.created_at DESC LIMIT 1) AS rewind_from
      FROM unusable u
)
SELECT u.tenant_id, u.resource_id, u.id AS unusable_snapshot_id, u.status, u.created_at,
       lg.latest_good_id, lg.latest_good_at, bg.rewind_from,
       count(*) FILTER (WHERE si.item_type = 'TEAMS_CHAT_MESSAGE') AS messages_missing,
       count(*) FILTER (WHERE si.item_type = 'CHAT_ATTACHMENT') AS attachments_missing,
       count(*) FILTER (WHERE si.item_type = 'CHAT_HOSTED_CONTENT') AS hosted_contents_missing,
       count(DISTINCT si.parent_external_id) FILTER (WHERE si.item_type = 'TEAMS_CHAT_MESSAGE') AS chats_affected
  FROM unusable u
  JOIN latest_good lg ON lg.resource_id = u.resource_id
  JOIN before_good bg ON bg.unusable_id = u.id
  JOIN snapshot_items si ON si.snapshot_id = u.id
   AND si.item_type IN ('TEAMS_CHAT_MESSAGE','CHAT_ATTACHMENT','CHAT_HOSTED_CONTENT')
 WHERE NOT EXISTS (SELECT 1 FROM snapshot_items g
                    WHERE g.snapshot_id = lg.latest_good_id
                      AND g.external_id = si.external_id AND g.item_type = si.item_type)
 GROUP BY u.tenant_id, u.resource_id, u.id, u.status, u.created_at, lg.latest_good_id, lg.latest_good_at, bg.rewind_from
 ORDER BY messages_missing DESC;

ROLLBACK;
