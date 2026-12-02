-- TM finding F: query plan of the chat attachment source lookup (LEGACY_CHAT_ATTACHMENTS).
-- READ-ONLY. Run on the CLONE with psql. The transaction is READ ONLY and is rolled back.
-- It is the exact read the backup worker runs when it pins attachment sources for one chat
-- (shared/copy_executor.py pin_intent_sources), generated from the release code.
--
-- Fill in the three values. Use the chat set and chat from your finding F case 2
-- (the chat with 37,475 messages); section 0 helps find them.
--   tid  = tenant id
--   tsid = the target snapshot id of that run (any IN_PROGRESS or recent USER_CHATS snapshot
--          of that user also works; the plan is what we need)
--   cid  = the Graph chat id
--
-- Usage:  psql "$DATABASE_URL" -v tid=... -v tsid=... -v cid='19:...' -f f_attachment_lookup_explain.sql > f_explain.txt 2>&1
\set ON_ERROR_STOP on
\timing on

-- 0. Helper (optional): the largest chats by stored messages, to pick cid.
SELECT ct.chat_id, ct.tenant_id, count(*) AS messages
  FROM chat_thread_messages ctm JOIN chat_threads ct ON ct.id = ctm.chat_thread_id
 GROUP BY ct.chat_id, ct.tenant_id ORDER BY messages DESC LIMIT 10;

-- 1. Server and table facts.
SELECT version();
SHOW shared_buffers; SHOW effective_cache_size; SHOW work_mem; SHOW random_page_cost; SHOW max_parallel_workers_per_gather;
SELECT relname, n_live_tup, pg_size_pretty(pg_relation_size(relid)) AS table_size,
       pg_size_pretty(pg_indexes_size(relid)) AS index_size, last_analyze, last_autoanalyze
  FROM pg_stat_user_tables WHERE relname IN ('snapshot_items','snapshots','chat_threads','chat_thread_messages','copy_work_items');
SELECT indexrelname, pg_size_pretty(pg_relation_size(indexrelid)) AS size, idx_scan
  FROM pg_stat_user_indexes WHERE relname = 'snapshot_items' ORDER BY indexrelname;
\d+ snapshot_items

-- 2. The lookup, twice: first run is cold cache, second is warm (TM saw >120 s, then 22 ms).
BEGIN READ ONLY;
SET LOCAL statement_timeout = '20min';
EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS)

WITH RECURSIVE target_scope AS MATERIALIZED (
    SELECT s.id FROM snapshots s JOIN resources r ON r.id = s.resource_id
     WHERE s.id = :'tsid' AND r.tenant_id = :'tid'
), message_ids AS MATERIALIZED (
    SELECT DISTINCT m.message_external_id
      FROM chat_threads t JOIN chat_thread_messages m ON m.chat_thread_id = t.id
     WHERE t.tenant_id = :'tid' AND t.chat_id = :'cid'
), candidates AS NOT MATERIALIZED (
    SELECT src.id, src.snapshot_id, src.external_id, src.item_type,
           src.parent_external_id AS message_id, src.created_at
      FROM message_ids mids
      JOIN snapshot_items src ON src.parent_external_id = mids.message_external_id
      JOIN snapshots owner_s ON owner_s.id = src.snapshot_id
      JOIN resources owner_r ON owner_r.id = owner_s.resource_id
     WHERE owner_r.tenant_id = :'tid'
       AND (src.tenant_id = :'tid' OR src.tenant_id IS NULL)
       AND src.snapshot_id <> :'tsid'
       AND src.item_type IN ('CHAT_ATTACHMENT', 'CHAT_HOSTED_CONTENT')
       AND EXISTS (SELECT 1 FROM target_scope)
       AND NOT EXISTS (
           SELECT 1 FROM snapshot_items dst
            WHERE dst.snapshot_id = :'tsid' AND dst.external_id = src.external_id
              AND dst.item_type = src.item_type
       )
    UNION ALL
    SELECT src.id, src.snapshot_id, src.external_id, src.item_type,
           split_part(src.external_id, '::', 1) AS message_id, src.created_at
      FROM message_ids mids
      JOIN snapshot_items src ON split_part(src.external_id, '::', 1) = mids.message_external_id
      JOIN snapshots owner_s ON owner_s.id = src.snapshot_id
      JOIN resources owner_r ON owner_r.id = owner_s.resource_id
     WHERE owner_r.tenant_id = :'tid'
       AND (src.tenant_id = :'tid' OR src.tenant_id IS NULL)
       AND src.snapshot_id <> :'tsid'
       AND src.item_type IN ('CHAT_ATTACHMENT', 'CHAT_HOSTED_CONTENT')
       AND src.parent_external_id IS NULL
       AND EXISTS (SELECT 1 FROM target_scope)
       AND NOT EXISTS (
           SELECT 1 FROM snapshot_items dst
            WHERE dst.snapshot_id = :'tsid' AND dst.external_id = src.external_id
              AND dst.item_type = src.item_type
       )
), ranked AS MATERIALIZED (
    SELECT c.*, row_number() OVER (
        PARTITION BY external_id, item_type
        ORDER BY created_at DESC NULLS LAST, id DESC
    ) AS candidate_rank
      FROM candidates c
), heads AS MATERIALIZED (
    SELECT r.*, COALESCE(
    NULLIF(src.metadata->>'chat_id', ''), NULLIF(src.metadata->>'chatId', ''),
    (SELECT CASE WHEN min(msg.parent_external_id) = max(msg.parent_external_id)
                 THEN min(msg.parent_external_id) END
       FROM snapshot_items msg
      WHERE msg.snapshot_id = r.snapshot_id AND msg.external_id = r.message_id
        AND msg.item_type IN ('TEAMS_CHAT_MESSAGE', 'TEAMS_MESSAGE', 'TEAMS_MESSAGE_REPLY'))
) AS source_chat_id
      FROM ranked r JOIN snapshot_items src ON src.id = r.id
     WHERE r.candidate_rank = 1
), fallback AS (
    SELECT * FROM heads WHERE source_chat_id IS NOT NULL AND source_chat_id <> :'cid'
    UNION ALL
    SELECT r.*, COALESCE(
    NULLIF(src.metadata->>'chat_id', ''), NULLIF(src.metadata->>'chatId', ''),
    (SELECT CASE WHEN min(msg.parent_external_id) = max(msg.parent_external_id)
                 THEN min(msg.parent_external_id) END
       FROM snapshot_items msg
      WHERE msg.snapshot_id = r.snapshot_id AND msg.external_id = r.message_id
        AND msg.item_type IN ('TEAMS_CHAT_MESSAGE', 'TEAMS_MESSAGE', 'TEAMS_MESSAGE_REPLY'))
) AS source_chat_id
      FROM fallback previous
      JOIN ranked r ON r.external_id = previous.external_id
                   AND r.item_type = previous.item_type
                   AND r.candidate_rank = previous.candidate_rank + 1
      JOIN snapshot_items src ON src.id = r.id
     WHERE previous.source_chat_id IS NOT NULL AND previous.source_chat_id <> :'cid'
), inspected AS MATERIALIZED (
    SELECT * FROM heads
    UNION ALL
    SELECT * FROM fallback WHERE candidate_rank > 1
), chosen AS MATERIALIZED (
    SELECT id, external_id, item_type, message_id
      FROM inspected WHERE source_chat_id = :'cid'
)
,
            source_choice AS (SELECT NULL::uuid AS id),
            selected AS MATERIALIZED (
                SELECT src.snapshot_id AS source_snapshot_id, 0 AS phase,
                       (to_jsonb(src) || jsonb_build_object('parent_external_id', c.message_id)) AS payload
                  FROM chosen c JOIN snapshot_items src ON src.id=c.id
            )
            
SELECT DISTINCT snapshot_id AS id FROM candidates ORDER BY snapshot_id LIMIT 4097;
ROLLBACK;
BEGIN READ ONLY;
SET LOCAL statement_timeout = '20min';
EXPLAIN (ANALYZE, BUFFERS)

WITH RECURSIVE target_scope AS MATERIALIZED (
    SELECT s.id FROM snapshots s JOIN resources r ON r.id = s.resource_id
     WHERE s.id = :'tsid' AND r.tenant_id = :'tid'
), message_ids AS MATERIALIZED (
    SELECT DISTINCT m.message_external_id
      FROM chat_threads t JOIN chat_thread_messages m ON m.chat_thread_id = t.id
     WHERE t.tenant_id = :'tid' AND t.chat_id = :'cid'
), candidates AS NOT MATERIALIZED (
    SELECT src.id, src.snapshot_id, src.external_id, src.item_type,
           src.parent_external_id AS message_id, src.created_at
      FROM message_ids mids
      JOIN snapshot_items src ON src.parent_external_id = mids.message_external_id
      JOIN snapshots owner_s ON owner_s.id = src.snapshot_id
      JOIN resources owner_r ON owner_r.id = owner_s.resource_id
     WHERE owner_r.tenant_id = :'tid'
       AND (src.tenant_id = :'tid' OR src.tenant_id IS NULL)
       AND src.snapshot_id <> :'tsid'
       AND src.item_type IN ('CHAT_ATTACHMENT', 'CHAT_HOSTED_CONTENT')
       AND EXISTS (SELECT 1 FROM target_scope)
       AND NOT EXISTS (
           SELECT 1 FROM snapshot_items dst
            WHERE dst.snapshot_id = :'tsid' AND dst.external_id = src.external_id
              AND dst.item_type = src.item_type
       )
    UNION ALL
    SELECT src.id, src.snapshot_id, src.external_id, src.item_type,
           split_part(src.external_id, '::', 1) AS message_id, src.created_at
      FROM message_ids mids
      JOIN snapshot_items src ON split_part(src.external_id, '::', 1) = mids.message_external_id
      JOIN snapshots owner_s ON owner_s.id = src.snapshot_id
      JOIN resources owner_r ON owner_r.id = owner_s.resource_id
     WHERE owner_r.tenant_id = :'tid'
       AND (src.tenant_id = :'tid' OR src.tenant_id IS NULL)
       AND src.snapshot_id <> :'tsid'
       AND src.item_type IN ('CHAT_ATTACHMENT', 'CHAT_HOSTED_CONTENT')
       AND src.parent_external_id IS NULL
       AND EXISTS (SELECT 1 FROM target_scope)
       AND NOT EXISTS (
           SELECT 1 FROM snapshot_items dst
            WHERE dst.snapshot_id = :'tsid' AND dst.external_id = src.external_id
              AND dst.item_type = src.item_type
       )
), ranked AS MATERIALIZED (
    SELECT c.*, row_number() OVER (
        PARTITION BY external_id, item_type
        ORDER BY created_at DESC NULLS LAST, id DESC
    ) AS candidate_rank
      FROM candidates c
), heads AS MATERIALIZED (
    SELECT r.*, COALESCE(
    NULLIF(src.metadata->>'chat_id', ''), NULLIF(src.metadata->>'chatId', ''),
    (SELECT CASE WHEN min(msg.parent_external_id) = max(msg.parent_external_id)
                 THEN min(msg.parent_external_id) END
       FROM snapshot_items msg
      WHERE msg.snapshot_id = r.snapshot_id AND msg.external_id = r.message_id
        AND msg.item_type IN ('TEAMS_CHAT_MESSAGE', 'TEAMS_MESSAGE', 'TEAMS_MESSAGE_REPLY'))
) AS source_chat_id
      FROM ranked r JOIN snapshot_items src ON src.id = r.id
     WHERE r.candidate_rank = 1
), fallback AS (
    SELECT * FROM heads WHERE source_chat_id IS NOT NULL AND source_chat_id <> :'cid'
    UNION ALL
    SELECT r.*, COALESCE(
    NULLIF(src.metadata->>'chat_id', ''), NULLIF(src.metadata->>'chatId', ''),
    (SELECT CASE WHEN min(msg.parent_external_id) = max(msg.parent_external_id)
                 THEN min(msg.parent_external_id) END
       FROM snapshot_items msg
      WHERE msg.snapshot_id = r.snapshot_id AND msg.external_id = r.message_id
        AND msg.item_type IN ('TEAMS_CHAT_MESSAGE', 'TEAMS_MESSAGE', 'TEAMS_MESSAGE_REPLY'))
) AS source_chat_id
      FROM fallback previous
      JOIN ranked r ON r.external_id = previous.external_id
                   AND r.item_type = previous.item_type
                   AND r.candidate_rank = previous.candidate_rank + 1
      JOIN snapshot_items src ON src.id = r.id
     WHERE previous.source_chat_id IS NOT NULL AND previous.source_chat_id <> :'cid'
), inspected AS MATERIALIZED (
    SELECT * FROM heads
    UNION ALL
    SELECT * FROM fallback WHERE candidate_rank > 1
), chosen AS MATERIALIZED (
    SELECT id, external_id, item_type, message_id
      FROM inspected WHERE source_chat_id = :'cid'
)
,
            source_choice AS (SELECT NULL::uuid AS id),
            selected AS MATERIALIZED (
                SELECT src.snapshot_id AS source_snapshot_id, 0 AS phase,
                       (to_jsonb(src) || jsonb_build_object('parent_external_id', c.message_id)) AS payload
                  FROM chosen c JOIN snapshot_items src ON src.id=c.id
            )
            
SELECT DISTINCT snapshot_id AS id FROM candidates ORDER BY snapshot_id LIMIT 4097;
ROLLBACK;
