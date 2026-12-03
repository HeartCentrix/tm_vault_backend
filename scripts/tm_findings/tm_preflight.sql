-- TM preflight: the settings that decide how the new build writes chats.
-- READ-ONLY. Runs on the 5b00dad schema, on the new build's schema and on production (0006).
-- Output: ids, flags and counts only.
--
-- Usage:  psql "$DATABASE_URL" -f tm_preflight.sql > preflight.txt 2>&1
\set ON_ERROR_STOP on
BEGIN READ ONLY;
SET LOCAL statement_timeout = '10min';

SELECT current_setting('server_version') AS postgres_version;

-- Tenant switches. With both on, the DR copy of each legacy chat file gets a legal hold;
-- catalogue chats get none. Nothing in the product sets legal_hold_enabled: it is set by hand.
SELECT id AS tenant_id, COALESCE(extra_data->>'legal_hold_enabled', 'false') AS legal_hold_enabled,
       dr_region_enabled
  FROM tenants ORDER BY created_at;

-- SLA policies with legal hold, immutability or a customer key, and how many USER_CHATS
-- resources use each. The old build kept these resources on the legacy chat writer; the new
-- build moves them to the catalogue writer (one full chat capture each, on the first run).
SELECT p.id AS policy_id, p.tenant_id, p.legal_hold_enabled, p.immutability_mode, p.encryption_mode,
       count(r.id) AS user_chats_resources
  FROM sla_policies p
  LEFT JOIN resources r ON r.sla_policy_id = p.id AND r.type::text = 'USER_CHATS'
 WHERE p.legal_hold_enabled
    OR lower(COALESCE(p.immutability_mode, 'None')) <> 'none'
    OR upper(COALESCE(p.encryption_mode, 'VAULT_MANAGED')) = 'CUSTOMER_KEY'
 GROUP BY p.id, p.tenant_id, p.legal_hold_enabled, p.immutability_mode, p.encryption_mode
 ORDER BY user_chats_resources DESC, p.id;

-- USER_CHATS resources already on the catalogue format vs still legacy.
SELECT CASE WHEN metadata->>'chat_inventory_format' = '1' THEN 'catalogue (1)' ELSE 'legacy' END AS chat_format,
       count(*) AS user_chats_resources
  FROM resources WHERE type::text = 'USER_CHATS'
 GROUP BY 1 ORDER BY 1;

ROLLBACK;
