-- Chat attachment content index (alembic 0040), for Railway where alembic does not run. Same index
-- name and definition as the migration (tests/shared/test_scale_indexes_script.py keeps them equal).
-- Apply before or with the release: without it, each new chat attachment scans chat_blob_objects.
--
-- Run outside a transaction (no -1 / --single-transaction: CONCURRENTLY refuses a transaction block):
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f scripts/2026_12_04_chat_blob_content_index.sql

SET statement_timeout = 0;
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_chat_blob_objects_content ON chat_blob_objects (tenant_id, sha256);

-- Must return no rows. An interrupted build leaves an INVALID index that IF NOT EXISTS would keep:
-- DROP INDEX CONCURRENTLY ix_chat_blob_objects_content; then re-run this script.
SELECT indexrelid::regclass AS invalid_index FROM pg_index WHERE NOT indisvalid;

-- Rollback (after rolling the code back):
-- DROP INDEX CONCURRENTLY IF EXISTS ix_chat_blob_objects_content;
