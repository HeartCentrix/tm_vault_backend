-- Old stale-sweep restore points are never a prior (alembic 0030), for Railway where alembic
-- does not run. The old scheduler sweep set COMPLETED on dead non-partitioned runs
-- (extra_data.stale_sweep); their rows are a delta. This flags them copy_required_failed,
-- which every prior lookup skips; status is unchanged. Apply with the release. Idempotent.

UPDATE snapshots s
   SET extra_data = (COALESCE(s.extra_data::jsonb, '{}'::jsonb)
       || '{"copy_required_failed": true, "stale_sweep_unsealed": true}'::jsonb)::json
 WHERE s.status = 'COMPLETED'
   AND COALESCE(json_extract_path_text(s.extra_data, 'stale_sweep'), 'false') = 'true'
   AND COALESCE(json_extract_path_text(s.extra_data, 'copy_required_failed'), 'false') <> 'true'
   AND NOT EXISTS (SELECT 1 FROM snapshot_partitions sp WHERE sp.snapshot_id = s.id);

-- Rollback:
-- UPDATE snapshots SET extra_data = (extra_data::jsonb - 'copy_required_failed' - 'stale_sweep_unsealed')::json
--  WHERE COALESCE(json_extract_path_text(extra_data, 'stale_sweep_unsealed'), 'false') = 'true';
