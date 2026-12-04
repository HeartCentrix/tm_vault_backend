-- Chat blobs linked to OneDrive files name their resource (alembic 0042), for Railway where alembic
-- does not run. Same column as the migration (tests/shared/test_scale_indexes_script.py keeps them
-- equal). Apply BEFORE the release: services refuse to start until every model column exists.
--
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f scripts/2026_12_04_chat_blob_source_resource.sql
--
-- ADD COLUMN without a default is catalog-only but briefly takes ACCESS EXCLUSIVE; the timeout keeps
-- it from queueing behind a long transaction. Re-run if it times out. Idempotent.

SET lock_timeout = '10s';
ALTER TABLE chat_blob_objects ADD COLUMN IF NOT EXISTS source_resource_id UUID;
RESET lock_timeout;

-- Rollback (after rolling the code back):
-- ALTER TABLE chat_blob_objects DROP COLUMN IF EXISTS source_resource_id;
