-- TM scale indexes (alembic 0032, 0034, 0035) and the SLA chats default (0036), for Railway where
-- alembic does not run. Same names and definitions as the migrations
-- (tests/shared/test_scale_indexes_script.py keeps them equal). Apply before or with the release.
--
-- Run outside a transaction (no -1 / --single-transaction: CONCURRENTLY refuses a transaction block):
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f scripts/2026_12_03_scale_indexes.sql
--
-- CONCURRENTLY: no write lock, but each build waits for transactions already open on its table.
-- An interrupted build leaves an INVALID index that IF NOT EXISTS would keep; the last query lists
-- any. For each: DROP INDEX CONCURRENTLY <name>; then re-run this script. Idempotent.

SET statement_timeout = 0;

-- 0032 Recovery list
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_resources_recovery_list ON resources (tenant_id, display_name, id) WHERE parent_resource_id IS NULL AND status <> 'ARCHIVED';
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_snapshots_restore_points ON snapshots (resource_id) WHERE status IN ('COMPLETED', 'PARTIAL');

-- 0034 history lookups and foreign keys
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_snapshots_resource_prior ON snapshots (resource_id, completed_at) WHERE status IN ('COMPLETED','PARTIAL') AND (item_count > 0 OR bytes_total > 0);
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_snapshots_resource_full ON snapshots (resource_id, created_at) WHERE status IN ('COMPLETED','PARTIAL') AND reuse_of_snapshot_id IS NULL AND reuse_chain_root_id IS NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_archive_item_receipt ON archive_item_work (receipt_item_id) WHERE receipt_item_id IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_archive_item_copy_task ON archive_item_work (copy_task_id) WHERE copy_task_id IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_chat_capture_attempts_chat ON chat_capture_attempts (tenant_id, chat_id, created_at);
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_chat_capture_attempts_staged_inventory ON chat_capture_attempts (staged_inventory_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_snapshot_chat_inventories_attempt ON snapshot_chat_inventories (capture_attempt_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_copy_task_resource_live ON copy_work_tasks (resource_queue_key) WHERE state IN ('READY','RUNNING');

-- 0035 work-history prune
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_copy_workflow_prunable ON copy_workflows (completed_at) WHERE state = 'COMPLETED' AND NOT parent_settle_pending;

-- 0036 SLA chats default on. Catalog-only, but ALTER TABLE briefly takes ACCESS EXCLUSIVE; the
-- timeout keeps it from queueing behind a long transaction. Re-run if it times out.
SET lock_timeout = '10s';
ALTER TABLE sla_policies ALTER COLUMN backup_teams_chats SET DEFAULT true;
RESET lock_timeout;

-- Must return no rows.
SELECT indexrelid::regclass AS invalid_index FROM pg_index WHERE NOT indisvalid;

-- Rollback (after rolling the code back):
-- ALTER TABLE sla_policies ALTER COLUMN backup_teams_chats SET DEFAULT false;
-- DROP INDEX CONCURRENTLY IF EXISTS <each index above>;
