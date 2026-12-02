-- TM finding G: repair ONE affected chat set found by g_find_affected_chat_sets.sql.
-- Run it on the new build's schema, and BEFORE cancelling stuck jobs: the scheduler deletes a
-- cancelled run's snapshot together with the rows this script copies from.
--
-- WRITES the latest good snapshot only: it copies in every chat message, attachment and hosted
-- content row of the unusable run that the latest good snapshot lacks (new row id, same pointers
-- to the same stored message bodies and files), then adds them to that snapshot's item_count and
-- bytes_total. No Microsoft call, no read position (cursor) change, nothing deleted. The
-- protected-size total follows by itself (database trigger). Running it twice copies nothing more.
-- Refuses a latest good snapshot in catalogue format: catalogue chats are not stored as these rows.
--
-- Ends with ROLLBACK: read the counts it prints, change the last line to COMMIT, run it again.
--
-- Usage (values from one g_find_affected_chat_sets.sql output row):
--   psql "$DATABASE_URL" -v unusable_snapshot_id=... -v latest_good_id=... -f g_repair_chat_set.sql
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL statement_timeout = '30min';

SELECT set_config('tm.unusable', :'unusable_snapshot_id', true) AS unusable_snapshot_id,
       set_config('tm.good', :'latest_good_id', true) AS latest_good_id;

DO $$
DECLARE u snapshots%ROWTYPE; g snapshots%ROWTYPE;
BEGIN
    SELECT * INTO u FROM snapshots WHERE id = current_setting('tm.unusable')::uuid;
    SELECT * INTO g FROM snapshots WHERE id = current_setting('tm.good')::uuid FOR UPDATE;
    IF u.id IS NULL OR g.id IS NULL THEN
        RAISE EXCEPTION 'REFUSED: snapshot not found';
    END IF;
    IF u.resource_id <> g.resource_id OR g.created_at <= u.created_at
       OR NOT EXISTS (SELECT 1 FROM resources r WHERE r.id = g.resource_id AND r.type::text = 'USER_CHATS') THEN
        RAISE EXCEPTION 'REFUSED: not a pair from g_find_affected_chat_sets.sql (same USER_CHATS resource, latest good newer)';
    END IF;
    IF g.extra_data->>'chat_inventory_format' = '1' THEN
        RAISE EXCEPTION 'REFUSED: latest good snapshot % is catalogue format (chat_inventory_format=1); send us this message', g.id;
    END IF;
END $$;

WITH added AS (
    INSERT INTO snapshot_items (id, snapshot_id, tenant_id, item_type, external_id, parent_external_id, name,
                                folder_path, content_hash, content_checksum, content_size, blob_path,
                                encryption_key_id, backup_version, metadata, is_deleted, indexed_at, backend_id,
                                chat_version_id, created_at)
    SELECT gen_random_uuid(), CAST(:'latest_good_id' AS uuid), si.tenant_id, si.item_type, si.external_id,
           si.parent_external_id, si.name, si.folder_path, si.content_hash, si.content_checksum, si.content_size,
           si.blob_path, si.encryption_key_id, si.backup_version, si.metadata, si.is_deleted, si.indexed_at,
           si.backend_id, si.chat_version_id, si.created_at
      FROM snapshot_items si
     WHERE si.snapshot_id = CAST(:'unusable_snapshot_id' AS uuid)
       AND si.item_type IN ('TEAMS_CHAT_MESSAGE','CHAT_ATTACHMENT','CHAT_HOSTED_CONTENT')
       AND NOT EXISTS (SELECT 1 FROM snapshot_items g
                        WHERE g.snapshot_id = CAST(:'latest_good_id' AS uuid)
                          AND g.external_id = si.external_id AND g.item_type = si.item_type)
    ON CONFLICT (snapshot_id, external_id, item_type) DO NOTHING
    RETURNING item_type, content_size
), counted AS (
    -- Same bookkeeping as retention's fold of rows into a kept snapshot.
    UPDATE snapshots
       SET item_count = COALESCE(item_count, 0) + (SELECT count(*) FROM added),
           bytes_total = COALESCE(bytes_total, 0) + (SELECT COALESCE(sum(content_size), 0) FROM added)
     WHERE id = CAST(:'latest_good_id' AS uuid)
    RETURNING item_count, bytes_total
)
SELECT count(*) FILTER (WHERE a.item_type = 'TEAMS_CHAT_MESSAGE') AS messages_added,
       count(*) FILTER (WHERE a.item_type = 'CHAT_ATTACHMENT') AS attachments_added,
       count(*) FILTER (WHERE a.item_type = 'CHAT_HOSTED_CONTENT') AS hosted_contents_added,
       COALESCE(sum(a.content_size), 0) AS bytes_added,
       (SELECT item_count FROM counted), (SELECT bytes_total FROM counted)
  FROM added a;

-- Change to COMMIT once the counts above look right.
ROLLBACK;
