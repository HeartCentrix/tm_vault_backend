"""Per-item retention in PostgreSQL. No storage object is deleted here.

Candidates are computed from the effective view so a carried attachment ages
with the message visible at that point. The caller separates overlays from a
changing base before writing. Sparse workloads use redacted deletion markers
to keep a surviving older version from resurfacing in the recovery union.
"""
from sqlalchemy import text


def valid_item_rule(policy):
    days = policy.item_retention_days
    return (type(days) is int and 0 < days <= 36500
            and policy.item_retention_basis in ("ITEM_DATE", "SNAPSHOT"))


# Only trust explicit source timestamps. In particular, created_at on the
# snapshot_items row is ingestion time. Missing or malformed dates stay put.
_CANDIDATES = """
WITH inventory AS MATERIALIZED (
    SELECT i.id, i.item_type, i.external_id, i.parent_external_id, i.created_at,
           CASE
             WHEN i.item_type IN ('EMAIL', 'ARCHIVE_ITEM') THEN
               COALESCE(i.metadata #>> '{raw,receivedDateTime}', i.metadata->>'received',
                        i.metadata->>'receivedDateTime', i.metadata #>> '{raw,sentDateTime}')
             WHEN i.item_type IN ('FILE','ONEDRIVE_FILE','SHAREPOINT_FILE','FILE_VERSION') THEN
               COALESCE(i.metadata->>'source_modified', i.metadata->>'modified_at',
                        i.metadata #>> '{raw,lastModifiedDateTime}', i.metadata->>'lastModifiedDateTime')
             ELSE COALESCE(i.metadata #>> '{raw,lastModifiedDateTime}',
                           i.metadata #>> '{raw,createdDateTime}', i.metadata->>'last_modified',
                           i.metadata->>'lastModifiedDateTime', i.metadata->>'createdDateTime')
           END AS stamp
      FROM snapshot_items_effective(:sid) i
     WHERE i.tenant_id = :tenant AND i.is_deleted IS NOT TRUE
       AND (CAST(:window AS uuid[]) IS NULL OR (
           i.snapshot_id = :sid AND i.item_type = ANY(CAST(:sparse AS text[]))
           AND NOT EXISTS (SELECT 1 FROM snapshot_items later
                            WHERE later.snapshot_id = ANY(CAST(:window AS uuid[]))
                              AND later.external_id = i.external_id)))
), expired AS (
    SELECT * FROM inventory i
     WHERE i.item_type NOT IN ('EMAIL_ATTACHMENT','ARCHIVE_ATTACHMENT','CHAT_ATTACHMENT','CHAT_HOSTED_CONTENT')
       AND CASE WHEN :by_snapshot THEN TRUE
                WHEN stamp ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$'
                     AND pg_input_is_valid(stamp, 'timestamp with time zone')
                THEN (stamp::timestamptz AT TIME ZONE 'UTC') < CAST(:cutoff AS timestamp)
                ELSE FALSE END
       -- A recent incremental may still rely on an old unchanged row.
       AND (i.item_type <> ALL(CAST(:sparse AS text[])) OR NOT :by_snapshot
            OR CAST(:first_recent AS timestamp) IS NULL OR EXISTS (
                SELECT 1 FROM snapshots s JOIN snapshot_items newer ON newer.snapshot_id = s.id
                 WHERE s.resource_id = :resource AND s.status::text IN ('COMPLETED','PARTIAL')
                   AND s.created_at <= :first_recent AND newer.external_id = i.external_id
                   AND newer.item_type = i.item_type AND newer.created_at > i.created_at
            ))
), candidates AS (
    SELECT id FROM expired
    UNION ALL
    SELECT child.id FROM inventory child
     WHERE child.item_type IN ('EMAIL_ATTACHMENT','ARCHIVE_ATTACHMENT','CHAT_ATTACHMENT','CHAT_HOSTED_CONTENT')
       AND EXISTS (
         SELECT 1 FROM expired p
          WHERE p.external_id = COALESCE(child.parent_external_id, split_part(child.external_id, '::', 1))
            AND p.item_type = CASE child.item_type
                WHEN 'EMAIL_ATTACHMENT' THEN 'EMAIL'
                WHEN 'ARCHIVE_ATTACHMENT' THEN 'ARCHIVE_ITEM'
                ELSE 'TEAMS_CHAT_MESSAGE' END
       )
)
"""

_APPLY = """
, markers AS (
    UPDATE snapshot_items i SET is_deleted = TRUE, name = '', metadata = '{}'::json,
           content_size = 0, blob_path = NULL, content_hash = NULL, content_checksum = NULL,
           encryption_key_id = NULL, indexed_at = NULL, folder_path = NULL, parent_external_id = NULL
      FROM candidates c WHERE i.id = c.id AND i.snapshot_id = :sid
       AND i.item_type = ANY(CAST(:sparse AS text[])) RETURNING i.id
), removed AS (
    DELETE FROM snapshot_items i USING candidates c WHERE i.id = c.id AND i.snapshot_id = :sid
       AND i.item_type <> ALL(CAST(:sparse AS text[])) RETURNING i.id
)
SELECT (SELECT count(*) FROM markers) + (SELECT count(*) FROM removed)
"""


async def expire_items(session, *, sid, resource, cutoff, by_snapshot, first_recent, sparse, apply,
                       fold_window=None):
    sql = _CANDIDATES + (_APPLY if apply else "SELECT count(*) FROM candidates")
    return await session.scalar(text(sql), {
        "sid": sid, "tenant": resource.tenant_id, "resource": resource.id,
        "cutoff": cutoff, "by_snapshot": by_snapshot, "first_recent": first_recent,
        "sparse": list(sparse), "window": fold_window,
    })
