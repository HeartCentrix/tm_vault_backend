-- TM finding F: backups left IN_PROGRESS with no live worker.
-- READ-ONLY. Runs on the 5b00dad schema and newer (the clone), not on 0006. Output: ids, states and counts only.
--
-- Stuck means: IN_PROGRESS, and its lease expired more than 15 minutes ago (or it has no lease
-- and wrote no row for 2 hours), and no live work holds it: no provider work or shard with a
-- live lease (or provider work suspended until later), and no live catalogue chat capture
-- (the catalogue writes no snapshot_items rows, so "no new rows" says nothing about it).
--
-- Run g_find_affected_chat_sets.sql and g_repair_chat_set.sql FIRST: cancelling a job lets the
-- scheduler delete its snapshot. Then cancel each job listed here through the API, which also
-- cancels its copy and provider work:  POST /api/v1/jobs/{job_id}/cancel
-- Do not edit these rows by hand.
--
-- Usage:  psql "$DATABASE_URL" -f f_list_stuck_backups.sql > f_stuck.txt 2>&1
\set ON_ERROR_STOP on
BEGIN READ ONLY;
SET LOCAL statement_timeout = '30min';
SET LOCAL timezone = 'UTC';  -- snapshot times are stored as UTC

SELECT s.id AS snapshot_id, s.resource_id, r.type::text AS resource_type, s.job_id,
       j.status::text AS job_status, s.started_at, s.lease_expires_at,
       (SELECT max(si.created_at) FROM snapshot_items si WHERE si.snapshot_id = s.id) AS last_row_at,
       (SELECT count(*) FROM snapshot_items si WHERE si.snapshot_id = s.id) AS rows_captured,
       (SELECT string_agg(DISTINCT cw.state, ',') FROM copy_workflows cw WHERE cw.target_snapshot_id = s.id) AS copy_workflow_states,
       (SELECT string_agg(DISTINCT pw.state, ',') FROM provider_work pw WHERE pw.snapshot_id = s.id) AS provider_work_states,
       (SELECT string_agg(DISTINCT sp.status, ',') FROM snapshot_partitions sp WHERE sp.snapshot_id = s.id) AS shard_states
  FROM snapshots s
  JOIN resources r ON r.id = s.resource_id
  LEFT JOIN jobs j ON j.id = s.job_id
 WHERE s.status::text = 'IN_PROGRESS'
   AND (s.lease_expires_at < now() - interval '15 minutes'
        OR (s.lease_expires_at IS NULL
            AND COALESCE((SELECT max(si.created_at) FROM snapshot_items si WHERE si.snapshot_id = s.id),
                         s.started_at, s.created_at) < now() - interval '2 hours'))
   AND NOT EXISTS (SELECT 1 FROM provider_work pw
                    WHERE pw.snapshot_id = s.id AND pw.state IN ('DRAINING','WAITING','RESUMING')
                      AND (pw.lease_expires_at > now() OR (pw.state = 'WAITING' AND pw.next_eligible_at > now())))
   AND NOT EXISTS (SELECT 1 FROM snapshot_partitions sp
                    WHERE sp.snapshot_id = s.id AND sp.status = 'IN_PROGRESS' AND sp.lease_expires_at > now())
   AND NOT EXISTS (SELECT 1 FROM chat_capture_attempts ca
                    WHERE ca.snapshot_id = s.id AND ca.expires_at > now()
                      AND ca.state IN ('CREATED','ENUMERATING','CONTENT_PENDING','VERIFYING','READY'))
 ORDER BY s.started_at;

ROLLBACK;
