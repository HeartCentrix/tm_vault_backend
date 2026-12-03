-- Recovery anchor stamp (alembic 0039), for Railway where alembic does not run. Same column, index
-- name and definition as the migration (tests/shared/test_scale_indexes_script.py keeps them equal).
-- Apply BEFORE the release: services refuse to start until every model column exists.
--
-- Run outside a transaction (no -1 / --single-transaction: CONCURRENTLY refuses a transaction block):
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f scripts/2026_12_04_inventory_stamp.sql
--
-- ADD COLUMN without a default is catalog-only but briefly takes ACCESS EXCLUSIVE; the timeout keeps
-- it from queueing behind a long transaction. Re-run if it times out. Idempotent.

SET statement_timeout = 0;
SET lock_timeout = '10s';
ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS inventory_stamp SMALLINT;
RESET lock_timeout;

CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_snapshots_inventory_stamp ON snapshots (resource_id, created_at) WHERE inventory_stamp IS NOT NULL;

-- Must return no rows. An interrupted build leaves an INVALID index that IF NOT EXISTS would keep:
-- DROP INDEX CONCURRENTLY ix_snapshots_inventory_stamp; then re-run this script.
SELECT indexrelid::regclass AS invalid_index FROM pg_index WHERE NOT indisvalid;

-- Rollback (after rolling the code back; losing stamps only makes Recovery reads slower):
-- DROP INDEX CONCURRENTLY IF EXISTS ix_snapshots_inventory_stamp;
-- ALTER TABLE snapshots DROP COLUMN IF EXISTS inventory_stamp;
