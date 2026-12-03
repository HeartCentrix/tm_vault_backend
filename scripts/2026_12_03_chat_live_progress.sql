-- Chat live progress counts each published chat once (alembic 0033), for Railway where alembic does
-- not run. Apply BEFORE deploying the code: services verify every model column at startup.
-- Nullable, no default: catalog-only, but ALTER TABLE briefly takes ACCESS EXCLUSIVE; the timeout
-- keeps it from queueing behind a long transaction. Re-run if it times out. Idempotent.

SET lock_timeout = '10s';
ALTER TABLE snapshot_chat_inventories ADD COLUMN IF NOT EXISTS live_new_items BIGINT;

-- Rollback (after rolling the code back):
-- ALTER TABLE snapshot_chat_inventories DROP COLUMN IF EXISTS live_new_items;
