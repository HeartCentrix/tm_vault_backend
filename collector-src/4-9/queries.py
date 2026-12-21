"""Restricted projections for the December 15 report."""

ARCHIVE_RETAINED_FAILURES = """, recorded AS (
  SELECT p.tag,'after cleanup' AS origin,j.obj->>0 AS phase,j.obj->>2 AS kind,NULL::text AS http,1 AS n
  FROM pilot p CROSS JOIN LATERAL json_array_elements(CASE
    WHEN json_typeof(p.info->'archive_capture'->'failed_folders')='array'
    THEN p.info->'archive_capture'->'failed_folders' ELSE '[]'::json END) AS j(obj)
  UNION ALL
  SELECT p.tag,'publication' AS origin,NULL,j.obj->>'kind',j.obj->>'status',
         CASE WHEN j.obj->>'count' ~ '^[0-9]{1,9}$' THEN (j.obj->>'count')::int END
  FROM pilot p CROSS JOIN LATERAL json_array_elements(CASE
    WHEN json_typeof(p.info->'archive_failure_breakdown'->'folders')='array'
    THEN p.info->'archive_failure_breakdown'->'folders' ELSE '[]'::json END) AS j(obj)
)
-- These two sources may cover the same gap. Compare them, do not add them.
SELECT tag,origin,CASE WHEN phase IN ('root','items','children','membership') THEN phase ELSE 'unrecorded' END AS scope,
       CASE WHEN kind IN ('count_shortfall','count_metadata_unavailable','count_changed_during_repair',
         'required_folder_not_covered','access_denied','not_found','count_reconciliation_pending') THEN kind ELSE 'other' END AS gap,
       CASE WHEN http ~ '^[1-5][0-9]{2}$' THEN http END AS http_status,sum(n) AS affected_scopes
FROM recorded GROUP BY 1,2,3,4,5 ORDER BY 1,2,3,4,5"""

ARCHIVE_GAP_EXAMPLES = """, signals AS (
  SELECT p.tag,p.resource_id,f.phase,f.gap_kind,ltrim(f.display_path,'/') AS path,f.page_ordinal,f.terminal_page,
         f.logical_attempts,f.error_count,f.declared_count,f.observed_count,f.restart_count,
         f.evidence->'error'->>'status' AS http,f.evidence->'error'->>'code' AS code,
         f.evidence->'count_reconciliation'->>'stable' AS stable
  FROM pilot p JOIN archive_folder_work f ON f.snapshot_id=p.id AND f.capture_generation=p.gen
  WHERE p.tag IN ('C1-archive','C2-archive','C3-archive','D1-archive','D2-archive','D3-archive') AND f.phase IN ('items','children','root')
    AND f.state<>'excluded' AND (f.gap_kind IS NOT NULL OR f.state='unresolved' OR f.error_count>0)
  UNION ALL
  SELECT p.tag,p.resource_id,x.obj->>0,x.obj->>2,ltrim(x.obj->>1,'/'),NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL
  FROM pilot p CROSS JOIN LATERAL json_array_elements(CASE
    WHEN json_typeof(p.info->'archive_capture'->'failed_folders')='array'
    THEN p.info->'archive_capture'->'failed_folders' ELSE '[]'::json END) x(obj)
  WHERE p.tag IN ('C1-archive','C2-archive','C3-archive','D1-archive','D2-archive','D3-archive')
  UNION ALL
  SELECT p.tag,p.resource_id,NULL,x.obj->>'kind',ltrim(y.path,'/'),NULL,NULL,NULL,NULL,NULL,NULL,NULL,x.obj->>'status',NULL,NULL
  FROM pilot p CROSS JOIN LATERAL json_array_elements(CASE
    WHEN json_typeof(p.info->'archive_failure_breakdown'->'folders')='array'
    THEN p.info->'archive_failure_breakdown'->'folders' ELSE '[]'::json END) x(obj)
  CROSS JOIN LATERAL json_array_elements_text(CASE WHEN json_typeof(x.obj->'paths')='array'
    THEN x.obj->'paths' ELSE '[]'::json END) y(path)
  WHERE p.tag IN ('C1-archive','C2-archive','C3-archive','D1-archive','D2-archive','D3-archive')
), ranked AS (
  SELECT *,dense_rank() OVER (ORDER BY resource_id,md5(path)) AS path_group,
         bool_or(http='404') OVER (PARTITION BY tag,path) AS same_run_404,
         bool_or(gap_kind='count_shortfall') OVER (PARTITION BY tag,path) AS same_run_short
  FROM signals WHERE path IS NOT NULL AND path<>''
)
SELECT DISTINCT tag,path_group,CASE WHEN phase IN ('items','children','root') THEN phase ELSE 'unrecorded' END AS phase,
       CASE WHEN gap_kind IN ('count_shortfall','count_metadata_unavailable','count_changed_during_repair',
            'required_folder_not_covered','access_denied','not_found','enumeration_failed') THEN gap_kind ELSE 'other' END AS gap,
       CASE WHEN http ~ '^[1-5][0-9]{2}$' THEN http END AS http_status,
       CASE WHEN code IN ('itemNotFound','ErrorItemNotFound','ErrorFolderNotFound','notFound','accessDenied',
                 'ErrorAccessDenied','generalException','invalidRequest','TooManyRequests') THEN code
            WHEN code IS NOT NULL THEN 'other' END AS provider,
       path ILIKE '%calendar%' AS calendar_hint,(path ILIKE '%import%' OR path ILIKE '%Term - % - Archive%') AS import_hint,
       same_run_404 AND same_run_short AS short_and_404_on_same_path, page_ordinal,terminal_page,
       logical_attempts,error_count,declared_count,observed_count,restart_count,stable='true' AS stable_count
FROM ranked ORDER BY 1,2,3,4,5 LIMIT 501"""

CHAT_AFFECTED = """, affected AS (
    SELECT p.tag, c.chat_id, a.evidence_history
    FROM pilot p JOIN snapshot_chat_inventories c ON c.snapshot_id=p.id AND c.tenant_id=p.tenant_id
    JOIN chat_capture_attempts a ON a.id=c.capture_attempt_id
        AND a.snapshot_id=c.snapshot_id AND a.tenant_id=c.tenant_id AND a.chat_id=c.chat_id
    WHERE c.coverage_status='PARTIAL'
      AND c.failure_reason LIKE '%attachments unresolved:%'
), history AS (
    SELECT a.tag,a.chat_id, h.ord, h.obj->'capture_errors' AS errors
    FROM affected a
    CROSS JOIN LATERAL json_array_elements(a.evidence_history) WITH ORDINALITY AS h(obj,ord)
    WHERE json_typeof(h.obj->'capture_errors')='array'
), first_error AS (
    -- Match incomplete_reason in the release. Keep first recorded error per chat, message and attachment.
    SELECT DISTINCT ON (h.tag,h.chat_id,e.obj->>'parent_graph_id',e.obj->>'graph_id')
      h.tag,h.chat_id, e.obj->>'status_code' AS status, e.obj->>'provider_code' AS code, e.obj->>'error_type' AS kind
    FROM history h CROSS JOIN LATERAL json_array_elements(h.errors) WITH ORDINALITY AS e(obj,ord)
    WHERE e.obj->>'phase'='CHAT_ATTACHMENT'
    ORDER BY h.tag,h.chat_id,e.obj->>'parent_graph_id',e.obj->>'graph_id',h.ord,e.ord
), classified AS (
    SELECT tag,chat_id,
      CASE WHEN status IN ('404','410','423','500') OR code IN ('externalTenantFile','untrustedTarget')
             OR (status='403' AND code='malwareDetected') THEN 'separate unavailable marker'
           ELSE 'unresolved reason' END AS classification,
      CASE WHEN status ~ '^[1-5][0-9]{2}$' THEN status ELSE 'none' END AS http,
      CASE WHEN code IN ('accessDenied','invalidRequest','itemNotFound','notAllowed','notFound','resourceLocked',
                         'externalTenantFile','untrustedTarget','malwareDetected','generalException','throttledRequest',
                         'tooManyRequests','serviceNotAvailable','unauthenticated','InvalidAuthenticationToken')
             THEN code WHEN code IS NULL THEN 'none' ELSE 'other' END AS provider,
      CASE WHEN kind IN ('ChatGraphError','ChatStorageCaptureError','ChatContentInterrupted','ChatContentLengthChanged','TimeoutError',
                        'ReadTimeout','ConnectTimeout','OSError','RuntimeError','ValueError','ClientError',
                        'ReadError','HTTPStatusError','RemoteProtocolError','ConnectionError')
           THEN kind ELSE 'other' END AS error_class
    FROM first_error
)
SELECT tag,classification,http,provider,error_class,count(DISTINCT chat_id) AS chats,count(*) AS attachment_refs
FROM classified GROUP BY 1,2,3,4,5 ORDER BY 1,2 DESC,6 DESC,3,4,5"""

CHAT_COVERAGE = """SELECT p.tag,
       sum((s.obj->>'planned_chats')::bigint) AS planned,
       sum((s.obj->>'incomplete_chat_count')::bigint) AS incomplete,
       max((s.obj->>'source_unavailable_items')::bigint) AS peak_recorded_unavailable,
       sum((s.obj->>'inaccessible_chat_count')::bigint) AS inaccessible
FROM pilot p CROSS JOIN LATERAL json_each(CASE WHEN json_typeof(p.info->'chat_catalogue_scopes')='object'
 THEN p.info->'chat_catalogue_scopes' ELSE '{}'::json END) s(key,obj)
GROUP BY 1 ORDER BY 1"""

CHAT_PROGRESS = """SELECT statement_timestamp() AS sampled_utc,left(s.tag,1) AS pilot,s.started_at,s.status,c.associations,c.complete_chats,
       c.partial_chats,c.file_gaps,c.moving_chats,a.attempts,a.unfinished,a.expired,a.reused,a.failed,a.superseded,a.latest_attempt
FROM pilot s
LEFT JOIN LATERAL (
 SELECT count(*) AS associations,count(*) FILTER (WHERE coverage_status='COMPLETE') AS complete_chats,
    count(*) FILTER (WHERE coverage_status='PARTIAL') AS partial_chats,
    count(*) FILTER (WHERE failure_reason LIKE '%attachments unresolved:%') AS file_gaps,
    count(*) FILTER (WHERE failure_reason LIKE '%changed during capture%') AS moving_chats
 FROM snapshot_chat_inventories WHERE snapshot_id=s.id AND tenant_id=s.tenant_id
) c ON true
LEFT JOIN LATERAL (
 SELECT count(*) AS attempts,max(created_at) AS latest_attempt,
    count(*) FILTER (WHERE state IN ('CREATED','ENUMERATING','CONTENT_PENDING','VERIFYING','READY')) AS unfinished,
    count(*) FILTER (WHERE state IN ('CREATED','ENUMERATING','CONTENT_PENDING','VERIFYING','READY')
                       AND expires_at<statement_timestamp()) AS expired,
    count(*) FILTER (WHERE reused_inventory) AS reused,count(*) FILTER (WHERE state='FAILED') AS failed,
    count(*) FILTER (WHERE state='SUPERSEDED') AS superseded
 FROM chat_capture_attempts WHERE snapshot_id=s.id AND tenant_id=s.tenant_id
) a ON true
WHERE s.kind='USER_CHATS' ORDER BY 2,3"""

FOLDER_PROGRESS = """SELECT statement_timestamp() AS sampled_utc,left(s.tag,1) AS pilot,s.started_at,s.status,
   count(f.scope_key) AS scope_rows,count(*) FILTER (WHERE f.state='complete') AS complete_scopes,
   count(*) FILTER (WHERE f.state IN ('pending','reading')) AS open_scopes,
   count(*) FILTER (WHERE f.state='unresolved') AS unresolved_scopes,
   count(*) FILTER (WHERE f.not_before>statement_timestamp()) AS deferred_scopes,
   sum(f.page_ordinal) AS pages,sum(f.observed_count) FILTER (WHERE f.phase='items') AS item_observations,
   sum(f.restart_count) AS restarts,sum(f.error_count) AS errors,
   count(*) FILTER (WHERE f.gap_kind='count_shortfall') AS shortfalls,
   count(*) FILTER (WHERE f.gap_kind='count_metadata_unavailable') AS missing_counts
FROM pilot s LEFT JOIN archive_folder_work f ON f.snapshot_id=s.id
 AND f.capture_generation=s.gen
 AND f.phase NOT IN ('membership','receipt') AND f.state<>'excluded'
WHERE s.kind='USER_ARCHIVE' GROUP BY 2,3,4,s.id ORDER BY 2,3"""

PROVIDER_TURNS = """SELECT statement_timestamp() AS sampled_utc,left(s.tag,1) AS pilot,s.kind,s.started_at,w.generation,w.state,
       w.parent_settle_pending,
       CASE WHEN w.last_reason IN ('copy_handoff','provider_budget_exhausted','parent_generation_changed',
          'provider_turn_stalled','throttle','congestion','checkpoint','busy','deferred') THEN w.last_reason
          WHEN w.last_reason IS NULL THEN 'none' ELSE 'other' END AS reason_group,
       count(*) AS work_rows,
       min(w.next_eligible_at) FILTER (WHERE w.state='WAITING') AS next_eligible_utc,
       max(w.lease_expires_at) FILTER (WHERE w.state IN ('DRAINING','RESUMING')) AS lease_expiry_utc
FROM pilot s JOIN provider_work w ON w.snapshot_id=s.id AND w.tenant_id=s.tenant_id
GROUP BY 2,3,4,5,6,7,8 ORDER BY 2,5,6"""

ARCHIVE_RECEIPTS = """SELECT statement_timestamp() AS sampled_utc,left(s.tag,1) AS pilot,s.started_at,tallies.*
FROM pilot s CROSS JOIN LATERAL (
 SELECT count(*) AS observations,count(*) FILTER (WHERE i.state='stored') AS stored,
    count(i.receipt_item_id) AS receipt_pointers,count(*) FILTER (WHERE i.state='copy_pending') AS awaiting_copy,
    count(*) FILTER (WHERE i.state='export_pending') AS awaiting_export,count(*) FILTER (WHERE i.state='failed') AS failed,
    count(*) FILTER (WHERE i.state NOT IN ('stored','copy_pending','export_pending','failed')) AS other_states
FROM archive_item_work i
JOIN archive_folder_work f ON f.snapshot_id=i.snapshot_id AND f.capture_generation=i.capture_generation
  AND f.scope_key=i.scope_key AND f.scope_generation=i.scope_generation AND f.state<>'excluded'
WHERE i.snapshot_id=s.id AND i.capture_generation=s.gen
) tallies
WHERE s.kind='USER_ARCHIVE' AND left(s.tag,1) IN ('A','F') AND tallies.observations>0
ORDER BY 2,3"""

MAIL_CALENDAR = """SELECT s.pilot,s.kind,s.status,s.started_at,s.completed_at,s.item_count,s.unsettled,s.job_status,s.requeue_count,
       CASE WHEN s.kind='USER_CALENDAR' THEN (s.extra_data->>'degraded_reason') ILIKE '%calendar event%not captured%' END AS calendar_attachment_gap,
       CASE WHEN s.kind='USER_CALENDAR' THEN (s.extra_data->>'degraded_reason') ILIKE '%HTTP 404%' END AS calendar_http_404,
       CASE WHEN s.kind='USER_CALENDAR' THEN (s.extra_data->>'degraded_reason') ILIKE '%HTTP 403%' END AS calendar_http_403,
       CASE WHEN m.key IN ('attachment_list_empty','attachment_list_404','cid_not_in_mime','source_gone_404','mime_refused_400','mime_refused_403') THEN m.key
            WHEN m.key IS NULL THEN 'no skip counter' ELSE 'other' END AS skip_category,
       CASE WHEN m.value ~ '^[0-9]{1,12}$' THEN m.value::bigint END AS newly_marked_messages
FROM relevant s LEFT JOIN LATERAL json_each_text(CASE WHEN json_typeof(s.extra_data->'mail_attachments_skipped')='object'
  THEN s.extra_data->'mail_attachments_skipped' ELSE '{}'::json END) m(key,value) ON true
ORDER BY 1,2,4,8"""

FOLDER_RECHECKS = """
, reviewed AS (
 SELECT p.tag,p.resource_id,f.phase,f.display_path,f.state,f.gap_kind,f.terminal_page,
 f.declared_count,f.observed_count,f.restart_count,f.evidence->'count_reconciliation' AS proof,
 f.evidence->>'response_base' AS reply,f.evidence->'error'->>'status' AS http,
 f.evidence->>'hidden_children' AS hidden,f.evidence->>'unlisted_system_children' AS system_child
 FROM pilot p JOIN archive_folder_work f ON f.snapshot_id=p.id AND f.capture_generation=p.gen
 WHERE f.phase IN ('items','root','children') AND f.state<>'excluded'
 AND (f.gap_kind IS NOT NULL OR f.state='unresolved' OR f.error_count>0
 OR f.evidence->'count_reconciliation' IS NOT NULL OR f.evidence->>'hidden_children' IS NOT NULL)
)
SELECT tag,phase,dense_rank() OVER (ORDER BY resource_id,md5(display_path)) AS path_group,
 display_path ILIKE '%calendar%' AS calendar_hint,display_path ILIKE '%Term - % - Archive%' AS imported_tree,
 terminal_page,declared_count,observed_count,restart_count,
 CASE WHEN gap_kind IN ('count_shortfall','count_metadata_unavailable','count_changed_during_repair','count_reconciliation_exhausted')
 THEN gap_kind WHEN gap_kind IS NULL THEN 'none' ELSE 'other' END AS gap,
 CASE WHEN http ~ '^[1-5][0-9]{2}$' THEN http END AS http,
 CASE WHEN hidden ~ '^[0-9]{1,10}$' THEN hidden::bigint END AS hidden_count,
 system_child IS NOT NULL AS unlisted_child,
 CASE WHEN proof->>'original_count' ~ '^[0-9]{1,12}$' THEN (proof->>'original_count')::bigint END AS original_count,
 CASE WHEN proof->>'refreshed_count' ~ '^[0-9]{1,12}$' THEN (proof->>'refreshed_count')::bigint END AS refreshed_count,
 CASE WHEN proof->>'final_count' ~ '^[0-9]{1,12}$' THEN (proof->>'final_count')::bigint END AS final_count,
 proof->>'metadata_unavailable'='true' AS metadata_unavailable,proof->>'stable'='true' AS stable,
 proof->>'after_done'='true' AS final_read_done,
 proof->>'final_route'=proof->>'refreshed_route' AND proof->>'final_route'=reply AS same_route
 FROM reviewed ORDER BY (state='unresolved') DESC,tag,3 LIMIT 501"""
