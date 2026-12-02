-- TM finding F: backups left IN_PROGRESS by a failed copy source lookup on the previous build.
-- READ-ONLY. Lists snapshots that are IN_PROGRESS with no new rows for 2 hours, with their job
-- and copy workflow state. Send us the output (ids, states and counts only).
--
-- To clear one: cancel its job through the API, which also cancels its copy work:
--   POST /api/v1/jobs/{job_id}/cancel
-- Do not edit these rows by hand. After the cancel, the next backup of that resource reads its
-- chats again from its last good snapshot (finding G fix), so nothing the stuck run captured is lost.
--
-- Usage:  psql "$DATABASE_URL" -f f_list_stuck_backups.sql > f_stuck.txt 2>&1
\set ON_ERROR_STOP on
BEGIN READ ONLY;
SET LOCAL statement_timeout = '30min';
SET LOCAL timezone = 'UTC';

SELECT s.id AS snapshot_id, s.resource_id, r.type::text AS resource_type, s.job_id,
       j.status::text AS job_status, s.started_at,
       (SELECT max(si.created_at) FROM snapshot_items si WHERE si.snapshot_id = s.id) AS last_row_at,
       (SELECT count(*) FROM snapshot_items si WHERE si.snapshot_id = s.id) AS rows_captured,
       (SELECT string_agg(DISTINCT cw.state, ',') FROM copy_workflows cw WHERE cw.target_snapshot_id = s.id) AS copy_workflow_states,
       (SELECT string_agg(DISTINCT sp.status, ',') FROM snapshot_partitions sp WHERE sp.snapshot_id = s.id) AS shard_states
  FROM snapshots s
  JOIN resources r ON r.id = s.resource_id
  LEFT JOIN jobs j ON j.id = s.job_id
 WHERE s.status::text = 'IN_PROGRESS'
   AND COALESCE((SELECT max(si.created_at) FROM snapshot_items si WHERE si.snapshot_id = s.id), s.started_at, s.created_at)
       < now() - interval '2 hours'
 ORDER BY s.started_at;

ROLLBACK;
