-- Chat catalogue / copy-work column server defaults (alembic 0043), for Railway where alembic does not run.
-- Same statements as the migration (tests/shared/test_scale_indexes_script.py keeps them equal).
-- Catalog-only, no rewrite, existing rows untouched; each ALTER needs a brief ACCESS EXCLUSIVE lock,
-- so a 10 s lock_timeout makes it fail fast (just re-run) instead of queueing behind a long backup.
-- Idempotent: a database that already has the defaults is unchanged.
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f scripts/2026_12_04_chat_catalogue_server_defaults.sql

SET lock_timeout = '10s';
ALTER TABLE chat_blob_objects ALTER COLUMN deletion_attempts SET DEFAULT 0, ALTER COLUMN state SET DEFAULT 'STAGING', ALTER COLUMN uploaded_bytes SET DEFAULT 0;
ALTER TABLE chat_capture_attempts ALTER COLUMN evidence_history SET DEFAULT '[]'::json, ALTER COLUMN reused_inventory SET DEFAULT false, ALTER COLUMN state SET DEFAULT 'CREATED';
ALTER TABLE chat_inventories ALTER COLUMN item_count SET DEFAULT 0, ALTER COLUMN logical_bytes SET DEFAULT 0, ALTER COLUMN state SET DEFAULT 'STAGING';
ALTER TABLE snapshot_chat_inventories ALTER COLUMN uploaded_bytes SET DEFAULT 0;
ALTER TABLE copy_work_tasks ALTER COLUMN capture_attempt SET DEFAULT 0, ALTER COLUMN execution_s SET DEFAULT 0;
ALTER TABLE copy_workflows ALTER COLUMN capture_attempt SET DEFAULT 0;

-- Rollback: none needed (every lineage that ran 0011 already had these defaults).
