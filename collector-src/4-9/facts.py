"""Durable facts from the database. Worker logs rotate (TM 2026-12-21: 18 of 20 streams had lost their oldest
lines), so every open chat/archive question is answered from what the backend keeps in PostgreSQL:

  A  chat attachment failures per distinct attachment, and the working links of the same chats (control group)
  B  chats Microsoft refuses (403/404 on messages): who tried, Microsoft's answer, export sweep, last direct read
  C  chat run accounting per user per cycle (every turn: phases, paths, checks, waits, feed position)
  D  feed reliability: changes the per-chat check found that the delta feed did not report
  E  archive gap folders per run and across runs; ANALYZE / classify timings
  G  sizing: chats per user, shared-chat overlap, messages, per-type durations, new items per cycle
  H  group threads, posts and post attachments stored per run, and the storage backend in use
  checklist  per user: what still keeps chats PARTIAL in the newest finished run, and how it ends (START-HERE)

Works on backend 731bba0e (fields it does not keep are reported as "not_recorded_by_this_build") and on 016ed26c, 4b24f41d and
de18e14b, which keep chat_turns, capture_error_groups, attachment_shapes, archive_folder_diagnostics, archive_sql and what a chat run
settled (source_exclusion_totals). Read-only, bounded, one psql client (review.q). Never exported: message
text, file or folder names, URLs, user names, tokens. Chats appear as chat-<12 hex> keys (same as the log sections).
"""

import json
import re
import statistics
import time
from collections import Counter, defaultdict
from urllib.parse import unquote

import db_read
import incident
import ours
import review

NOT_RECORDED = "not_recorded_by_this_build"
LINK = re.compile(r"([a-z0-9.-]{0,253}|other)\|(share-link|personal|sites|teams|layouts|other)\|(\d{1,4})\|([hqfpbdsnx]{0,9})\|"
                  r"(<100|100-249|250-399|400\+)\|([a-z0-9]{0,8})")
FLAGS = {"h": "not_http", "q": "has_query", "f": "has_fragment", "p": "has_percent_encoding", "b": "broken_percent_encoding",
         "d": "double_encoded", "s": "has_space_or_control_char", "n": "has_non_ascii", "x": "has_special_chars"}
PROBE = []   # failing links with their address, for link_probe only: never part of any output
REFUSED_NOW = None   # {user: {chat id: (how the run recorded it, what the Teams export gave)}}, for chat_probe only: never part of any output
WHO = {}             # {user: Graph user id and tenant id}, for the opt-in checks only: never part of any output
UUIDS = incident.UUID
HASH16 = re.compile(r"[0-9a-f]{16}")
ISO = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:[+-]\d\d:\d\d|Z)?")


# --------------------------------------------------------------------------- sanitizers

def chat(value):
    return review.chat_key(value) if isinstance(value, str) and value else None


def chat16(value):
    """A product-side 16-hex chat hash (sha256 prefix) as the collector's chat key."""
    return "chat-" + value[:12] if isinstance(value, str) and HASH16.fullmatch(value) else None


def label(value):
    if value is None:
        return None
    value = str(value)
    return value if re.fullmatch(r"[A-Za-z0-9_.:+/-]{1,100}", value) and ours.text(value) == value and not UUIDS.search(value) else "other"


def phrase(value):
    """A fixed product diagnostic phrase (e.g. 'count proof id differs'); anything else is withheld."""
    return ours.phrases(value) if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_., ()/-]{1,120}", value) else None if value is None else "other"


def when(value):
    return value if isinstance(value, str) and ISO.fullmatch(value) else None


def num(value):
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (int, float)):
        return value
    try:
        return float(value) if "." in str(value) else int(value)
    except (TypeError, ValueError):
        return None


def link(value):
    """A stored link key as fields. Of the address only the family: whose SharePoint it is does not show."""
    m = LINK.fullmatch(value or "")
    if not m:
        return None
    family = review.host_family(m[1])
    return {"host_class": family, "path_shape": m[2],
            "path_depth": int(m[3]), "url_length": m[5], "file_ext": extension(m[6]), **{name: letter in m[4] for letter, name in FLAGS.items()}}


EXTENSIONS = frozenset("""docx doc docm dotx xlsx xls xlsm xlsb csv pptx ppt pptm ppsx pdf txt rtf md png jpg jpeg gif bmp heic svg webp tif tiff mp4 mov avi wmv m4a mp3 wav zip 7z rar msg eml pst ics vsdx vsd
one onepkg mpp html htm xml json yaml aspx loop fluid whiteboard url lnk exe msi dwg dxf rvt skp psd ai indd eps bak tmp dat log none""".split())


def extension(value):
    """The kind of a file by its ending. What follows the last dot can also be a part of a name: only known endings are kept."""
    return None if not value else value if value in EXTENSIONS else "other"


DEFAULT_LIBRARY = ("shared documents", "documents")


def place(url):
    """Which container a link points into, as a fixed class (never a name), its last part, and anonymous keys of the site
    and of a library that is not a default one. ``site_path`` stays in memory (link_probe asks Graph for it)."""
    out = {"container": "no_link" if not url else "not_http", "leaf": None, "library": None, "site": None, "site_kind": None, "site_path": None}
    m = re.match(r"\s*https?://([^/?#]+)([^?#]*)", url or "", re.I)
    if not m:
        return out
    host, raw = m[1].lower(), [p for p in m[2].split("/") if p]
    if ".sharepoint" not in host:
        return dict(out, container="not_sharepoint")
    sharing = len(raw) > 1 and re.fullmatch(r":[a-z]:", raw[0], re.I)
    if sharing and raw[1].lower() == "r":
        raw, sharing = raw[2:], None
    if sharing:
        area = {"s": "sites", "p": "personal", "t": "teams"}.get(raw[1].lower())
        site = [area, raw[2]] if area and len(raw) > 2 else raw[2:4] if raw[1].lower() == "g" else []
    else:
        site = raw[:2] if raw and raw[0].lower() in ("sites", "teams", "personal", "contentstorage") else []
    rest = [] if sharing else [unquote(p).lower() for p in raw[len(site):]]
    ext = re.search(r"\.([a-z0-9]{1,8})$", rest[-1]) if rest else None
    out["leaf"] = extension(ext[1]) if ext else "none"
    area = site[0].lower() if site else None
    if len(site) == 2 or not site:
        out["site_path"] = "/" + "/".join(site)
        out["site"] = "site-" + review.anon(host + unquote(out["site_path"]).lower())[2:]
        out["site_kind"] = "personal OneDrive" if area == "personal" else "Loop or embedded container" if area == "contentstorage" else "site"
    out["container"] = ("sharing_link" if sharing else "_layouts" if "_layouts" in rest else "contentstorage" if area == "contentstorage" else
                        ("site_root" if site else "tenant_root") if not rest else "default_library" if rest[0] in DEFAULT_LIBRARY else
                        "SitePages" if "sitepages" in rest else "Lists" if "lists" in rest else "other_library")
    if out["container"] == "other_library":
        out["library"] = "lib-" + review.anon(out["site"] + "/" + rest[0])[2:10]
    return out


def rid(value):
    return incident.request_id(value, incident.MASK) if isinstance(value, str) else None


def users_sql(mapping):
    return ",".join("('%s','%s'::uuid)" % (p, parent) for p, parent in sorted(mapping.items()))


def scope(mapping, tenant, since, kinds):
    return """WITH u(pilot,parent) AS (VALUES {users}),
    snaps AS MATERIALIZED (SELECT u.pilot,r.type::text AS kind,s.id,s.created_at,r.tenant_id FROM u JOIN resources r
        ON r.parent_resource_id=u.parent AND r.tenant_id='{tenant}'::uuid AND r.type::text IN ({kinds})
        JOIN snapshots s ON s.resource_id=r.id
        WHERE s.started_at>={since} OR s.completed_at>={since} OR s.status::text='IN_PROGRESS') """.format(
        users=users_sql(mapping), tenant=tenant, since=review.lit(since), kinds=",".join("'%s'" % k for k in kinds))


# --------------------------------------------------------------------------- queries

SNAPSHOTS = """SELECT n.pilot,n.kind,n.id::text AS sid,s.status::text AS status,s.type::text AS run_type,s.created_at,s.started_at,
  s.completed_at,round(extract(epoch FROM coalesce(s.completed_at,statement_timestamp() AT TIME ZONE 'UTC')-s.started_at)::numeric) AS wall_s,
  s.item_count,s.new_item_count,s.bytes_added,
  s.extra_data->'chat_turns' AS turns,s.extra_data->>'chat_turns_dropped' AS turns_dropped,
  json_build_object('planned',c->'planned_chats','completed',c->'completed_chats','incomplete',c->'incomplete_chats',
    'inaccessible',c->'inaccessible_chats','external',c->'external_tenant_chats','export_fallback',c->'export_fallback_chats',
    'export_empty',c->'export_fallback_empty','export_sweep',c->'export_sweep','unavailable_items',c->'source_unavailable_items',
    'exclusions',(SELECT json_agg(json_build_object('chat_id',x->>'chat_id','reasons',x->'reasons'))
                  FROM json_array_elements(CASE WHEN json_typeof(c->'source_exclusion_chats')='array' THEN c->'source_exclusion_chats' ELSE '[]'::json END) x),
    'settled',(SELECT json_agg(json_build_object('reason',x->>'reason','status',x->>'http_status','code',x->>'code','sub_reason',x->>'sub_reason',
                 'files',x->'files','chats',x->'chats','first_seen',x->>'first_seen','times_asked',x->'times_asked'))
               FROM json_array_elements(CASE WHEN json_typeof(c->'source_exclusion_totals')='array' THEN c->'source_exclusion_totals' ELSE '[]'::json END) x),
    'started_at',c->'started_at','finished_at',c->'finished_at','complete',c->'complete') AS chat_scope,
  s.extra_data->'archive_folder_diagnostics' AS archive_folders,s.extra_data->'archive_sql' AS archive_sql,
  (SELECT json_object_agg(g.key,json_build_object('count',g.value->'count','status',g.value->'status','code',g.value->'code',
     'missing',g.value->'missing','delta',g.value->'delta')) FROM json_each(CASE WHEN json_typeof(s.extra_data->'archive_provider_gaps')='object'
     THEN s.extra_data->'archive_provider_gaps' ELSE '{}'::json END) g) AS archive_gaps,
  s.extra_data->>'archive_statement_timeouts' AS statement_timeouts,
  coalesce(s.extra_data->>'failure_reason',s.extra_data->>'degraded_reason') AS reason
  FROM snaps n JOIN snapshots s ON s.id=n.id
  CROSS JOIN LATERAL (SELECT s.extra_data->'chat_catalogue_scopes'->'resource' AS c) sc
  ORDER BY n.pilot,n.kind,s.created_at LIMIT 601"""

# Every saved capture error of the window's chat attempts, grouped by attachment. A link Microsoft answered only during
# the lookup has no status_code: its answer is lookup_status at lookup_stage. Local rejections, which Microsoft never
# answered, are grouped by class (their ids rotate on every read).
FAILURES = """, att AS MATERIALIZED (SELECT n.pilot,n.id AS sid,a.chat_id,a.created_at,a.evidence_history FROM snaps n
    JOIN chat_capture_attempts a ON a.snapshot_id=n.id WHERE NOT a.reused_inventory
      AND a.evidence_history::text LIKE '%"capture_errors"%' LIMIT 40001),
  e AS (SELECT t.pilot,t.sid,t.chat_id,t.created_at,x.obj,
      coalesce(x.obj->>'status_code',x.obj->>'lookup_status',x.obj->>'lookup_stage') IS NOT NULL AS answered FROM att t
    CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(t.evidence_history)='array' THEN t.evidence_history ELSE '[]'::json END) h(obj)
    CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(h.obj->'capture_errors')='array' THEN h.obj->'capture_errors' ELSE '[]'::json END) x(obj))
  SELECT e.chat_id,e.obj->>'phase' AS phase,
    CASE WHEN e.answered THEN e.obj->>'graph_id' END AS att,CASE WHEN e.answered THEN e.obj->>'parent_graph_id' END AS msg,
    e.obj->>'status_code' AS status,e.obj->>'provider_code' AS code,e.obj->>'provider_inner_code' AS inner_code,
    e.obj->>'error_type' AS error_type,e.obj->>'rejection_rule' AS rule,e.obj->>'target_stage' AS stage,
    e.obj->>'lookup_status' AS lookup_status,e.obj->>'lookup_stage' AS lookup_stage,e.obj->>'settled_as' AS settled_as,
    CASE WHEN NOT e.answered THEN e.obj->>'content_type' END AS rejected_type,
    max(e.obj->>'content_type') AS content_type,max(e.obj->>'link') AS link,
    count(*) AS rows,count(DISTINCT e.sid) AS cycles,min(e.created_at) AS first_seen,max(e.created_at) AS last_seen,
    array_agg(DISTINCT e.pilot) AS pilots,(array_agg(DISTINCT e.obj->>'provider_request_id')
      FILTER (WHERE e.obj->>'provider_request_id' IS NOT NULL))[1:3] AS request_ids
  FROM e GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14 ORDER BY rows DESC LIMIT 3001"""

# Diagnostics backend only: every failure grouped per attempt (also those beyond the 50 kept rows) and the attachment
# classes (contentType|url|content|outcome|host|shape|depth|flags|length|ext; chats only for settled links with a #).
SHAPES = """, att AS MATERIALIZED (SELECT n.pilot,a.chat_id,a.evidence_history FROM snaps n JOIN chat_capture_attempts a ON a.snapshot_id=n.id
    WHERE NOT a.reused_inventory AND a.evidence_history::text ~ '"(attachment_shapes|capture_error_groups)"' LIMIT 40001),
  h AS (SELECT t.pilot,t.chat_id,x.obj FROM att t CROSS JOIN LATERAL json_array_elements(
    CASE WHEN json_typeof(t.evidence_history)='array' THEN t.evidence_history ELSE '[]'::json END) x(obj))
  SELECT 'shape' AS kind,h.pilot,h.obj->'capture_errors' IS NOT NULL AS failing_chat,s.key AS key,sum((s.value::text)::bigint) AS n,
    NULL::bigint AS kept,NULL::bigint AS folded,
    CASE WHEN split_part(s.key,'|',4)='settled' AND split_part(s.key,'|',8) LIKE '%f%' THEN array_agg(DISTINCT h.chat_id::text) END AS chats
  FROM h CROSS JOIN LATERAL json_each(CASE WHEN json_typeof(h.obj->'attachment_shapes')='object' THEN h.obj->'attachment_shapes' ELSE '{}'::json END) s
  GROUP BY h.pilot,h.obj->'capture_errors' IS NOT NULL,s.key
  UNION ALL SELECT 'errors',h.pilot,true,NULL,sum((h.obj->'capture_error_groups'->>'total')::bigint),
    sum((h.obj->'capture_error_groups'->>'kept')::bigint),sum((h.obj->'capture_error_groups'->>'groups_folded')::bigint),NULL::text[]
  FROM h WHERE h.obj->'capture_error_groups' IS NOT NULL GROUP BY h.pilot LIMIT 3001"""

# Old builds: the reference links stored in the window's message versions of the chats with a failing attachment
# (SQL of 2026-12-22, bounded to 50 chats; to versions stored in the window when the whole history takes too long).
# Shape only: the address is classified in memory (place) and never written.
VERSION_LINKS = """WITH c(tenant_id,chat_id) AS (VALUES {chats}),
  v AS (SELECT DISTINCT ON (v.chat_id,v.graph_id,x.value->>'id') v.chat_id,x.value AS a FROM c
    JOIN chat_item_versions v ON v.tenant_id=c.tenant_id AND v.chat_id=c.chat_id
    CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(v.payload->'attachments')='array' THEN v.payload->'attachments' ELSE '[]'::json END) x
    WHERE v.item_type NOT IN ('CHAT_ATTACHMENT','CHAT_HOSTED_CONTENT') {window}
    ORDER BY v.chat_id,v.graph_id,x.value->>'id',v.created_at DESC)
  SELECT v.chat_id,u,v.a->>'id' AS att,left(v.a->>'contentType',100) AS content_type,(v.a->>'contentUrl') IS NOT NULL AS has_url,
    (v.a->>'content') IS NOT NULL AS has_content,
    lower(substring(u from '^https?://([^/?#]+)')) AS host,
    CASE WHEN u IS NULL THEN NULL WHEN u ~* '^https?://[^/]+/:[a-z]:/' THEN 'share-link' WHEN u ~* '^https?://[^/]+/personal/' THEN 'personal'
      WHEN u ~* '^https?://[^/]+/sites/' THEN 'sites' WHEN u ~* '^https?://[^/]+/teams/' THEN 'teams' WHEN u ~* '_layouts' THEN 'layouts'
      ELSE 'other' END AS path_shape,
    greatest(array_length(string_to_array(split_part(split_part(u,'?',1),'#',1),'/'),1)-3,0) AS path_depth,
    (u !~* '^https?://') AS not_http,(u LIKE '%?%') AS has_query,(u LIKE '%#%') AS has_fragment,(u LIKE '%\\%%') AS has_percent_encoding,
    (u ~ '%([^0-9A-Fa-f]|[0-9A-Fa-f]([^0-9A-Fa-f]|$)|$)') AS broken_percent_encoding,(u ~* '%25[0-9a-f]{{2}}') AS double_encoded,
    (u ~ '[\\x01-\\x20]') AS has_space_or_control_char,(u ~ '[^\\x01-\\x7F]') AS has_non_ascii,
    (u ~ '[+&''"<>{{}}|\\\\^`\\[\\]]') AS has_special_chars,
    CASE WHEN u IS NULL THEN NULL WHEN length(u)<100 THEN '<100' WHEN length(u)<250 THEN '100-249' WHEN length(u)<400 THEN '250-399'
      ELSE '400+' END AS url_length,lower(substring(v.a->>'name' from '\\.([A-Za-z0-9]{{1,8}})$')) AS file_ext
  FROM v CROSS JOIN LATERAL (SELECT v.a->>'contentUrl' AS u) q LIMIT 5001"""

# The link of every failing attachment, from the newest stored version of its message (index lookup per message).
FAILED_LINKS = """WITH f(chat_id,msg,att) AS (VALUES {rows})
  SELECT f.chat_id,f.msg,f.att,q.a->>'contentUrl' AS u,lower(substring(q.a->>'name' from '\\.([A-Za-z0-9]{{1,8}})$')) AS name_ext
  FROM f CROSS JOIN LATERAL (SELECT x.value AS a FROM chat_item_versions v
    CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(v.payload->'attachments')='array' THEN v.payload->'attachments' ELSE '[]'::json END) x
    WHERE v.tenant_id='{tenant}'::uuid AND v.chat_id=f.chat_id AND md5(v.graph_id)=md5(f.msg) AND v.graph_id=f.msg
      AND v.item_type NOT IN ('CHAT_ATTACHMENT','CHAT_HOSTED_CONTENT') AND x.value->>'id'=f.att ORDER BY v.created_at DESC LIMIT 1) q LIMIT 1001"""

# Each group's largest run (the one that stored its threads) and the window's newest runs.
GROUPS = """WITH g AS (SELECT r.id FROM resources r WHERE r.tenant_id='{tenant}'::uuid AND r.type::text='M365_GROUP'),
  big AS (SELECT DISTINCT ON (s.resource_id) s.id FROM g JOIN snapshots s ON s.resource_id=g.id
    WHERE s.status::text IN ('COMPLETED','PARTIAL') ORDER BY s.resource_id,s.item_count DESC NULLS LAST),
  recent AS (SELECT s.id FROM g JOIN snapshots s ON s.resource_id=g.id WHERE s.started_at>={since} ORDER BY s.started_at DESC LIMIT {n}),
  pick AS MATERIALIZED (SELECT id FROM recent UNION (SELECT id FROM big LIMIT {n}))
  SELECT s.resource_id::text AS grp,s.id::text AS sid,s.status::text AS status,s.type::text AS run_type,s.started_at,
    coalesce(s.extra_data->>'failure_reason',s.extra_data->>'degraded_reason') AS reason,i.threads,i.posts,i.attachments
  FROM pick p JOIN snapshots s ON s.id=p.id CROSS JOIN LATERAL (
    SELECT count(*) FILTER(WHERE x.item_type='GROUP_MAILBOX_THREAD') AS threads,count(*) FILTER(WHERE x.item_type='GROUP_MAILBOX_POST') AS posts,
      count(*) FILTER(WHERE x.item_type='GROUP_MAILBOX_ATTACHMENT') AS attachments FROM snapshot_items x
    WHERE x.snapshot_id=s.id AND x.item_type IN ('GROUP_MAILBOX_THREAD','GROUP_MAILBOX_POST','GROUP_MAILBOX_ATTACHMENT')) i
  ORDER BY s.started_at DESC LIMIT 601"""

STORAGE = """SELECT b.kind,b.is_enabled AS enabled,b.id=(SELECT c.active_backend_id FROM system_config c ORDER BY c.id LIMIT 1) AS active
  FROM storage_backends b ORDER BY 3 DESC NULLS LAST,1 LIMIT 20"""

REFUSED = """, att AS MATERIALIZED (SELECT n.pilot,n.id AS sid,n.tenant_id,a.chat_id,a.created_at,a.evidence_history FROM snaps n
    JOIN chat_capture_attempts a ON a.snapshot_id=n.id WHERE NOT a.reused_inventory
      AND a.evidence_history::text LIKE '%"capture_errors"%' LIMIT 40001),
  e AS (SELECT t.*,x.obj FROM att t
    CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(t.evidence_history)='array' THEN t.evidence_history ELSE '[]'::json END) h(obj)
    CROSS JOIN LATERAL json_array_elements(CASE WHEN json_typeof(h.obj->'capture_errors')='array' THEN h.obj->'capture_errors' ELSE '[]'::json END) x(obj)
    WHERE x.obj->>'phase'='message_enumeration'),
  g AS (SELECT e.tenant_id,e.chat_id,e.obj->>'status_code' AS status,e.obj->>'provider_code' AS code,e.obj->>'provider_inner_code' AS inner_code,
    array_agg(DISTINCT e.pilot) AS pilots,count(DISTINCT e.sid) AS cycles,min(e.created_at) AS first_seen,max(e.created_at) AS last_seen,
    (array_agg(DISTINCT e.obj->>'provider_request_id') FILTER (WHERE e.obj->>'provider_request_id' IS NOT NULL))[1:3] AS request_ids
    FROM e GROUP BY 1,2,3,4,5 LIMIT 1001)
  SELECT g.chat_id,g.status,g.code,g.inner_code,g.pilots,g.cycles,g.first_seen,g.last_seen,g.request_ids,t.chat_type,
    (SELECT max(a.created_at) FROM chat_capture_attempts a WHERE a.tenant_id=g.tenant_id AND a.chat_id=g.chat_id
      AND a.state='PUBLISHED' AND a.evidence_history::text NOT LIKE '%"export_fallback"%'
      AND a.evidence_history::text NOT LIKE '%message_enumeration%') AS last_direct_read
  FROM g LEFT JOIN chat_threads t ON t.tenant_id=g.tenant_id AND t.chat_id=g.chat_id LIMIT 1001"""

ARCHIVE_ROWS = """SELECT n.pilot,n.id::text AS sid,left(f.scope_key,16) AS scope,f.phase,f.state,f.gap_kind,f.declared_count AS declared,
  f.observed_count AS observed,f.terminal_page,f.restart_count,f.error_count,
  length(coalesce(f.display_path,''))-length(replace(coalesce(f.display_path,''),'/','')) AS depth,
  f.evidence->'error'->>'status' AS http_status,f.evidence->'error'->>'code' AS code,f.evidence->'error'->>'inner_code' AS inner_code,
  f.evidence->'error'->>'type' AS error_type,f.evidence->>'missing_reads' AS missing_reads,(f.evidence->>'explicit_route')::boolean AS explicit_route,
  (f.evidence->>'request_base') IS NOT NULL AND f.evidence->>'request_base'<>f.base_url AS parent_route_differs,
  f.evidence->'count_reconciliation'->>'metadata_status' AS metadata_status,f.evidence->'count_reconciliation'->>'metadata_code' AS metadata_code,
  f.evidence->'count_reconciliation'->>'metadata_inner_code' AS metadata_inner_code,
  f.evidence->'count_reconciliation'->>'metadata_error_type' AS metadata_error_type,
  f.evidence->'count_reconciliation'->>'metadata_validation' AS metadata_validation,
  f.evidence->'delta_repair'->>'outcome' AS delta_outcome,f.evidence->'delta_repair'->>'reason' AS delta_reason,
  f.evidence->'delta_repair'->>'code' AS delta_code,f.evidence->'folder_shape'->>'folder_type' AS folder_type,
  f.evidence->'folder_shape'->>'well_known_name' AS well_known_name,(f.evidence->'folder_shape'->>'hidden')::boolean AS hidden
  FROM snaps n JOIN archive_folder_work f ON f.snapshot_id=n.id
  WHERE f.phase NOT IN ('receipt','membership') AND f.state<>'excluded' AND (f.state<>'complete' OR NOT f.terminal_page
    OR (f.evidence->'count_reconciliation' IS NOT NULL AND coalesce(f.evidence->'count_reconciliation'->>'stable','false')<>'true'))
  ORDER BY n.created_at DESC LIMIT 1201"""

SIZING = """, latest AS (SELECT DISTINCT ON (n.pilot) n.pilot,n.id FROM snaps n JOIN snapshots s ON s.id=n.id
    WHERE s.status::text IN ('COMPLETED','PARTIAL') ORDER BY n.pilot,s.created_at DESC)
  SELECT l.pilot,count(*) AS chats,sum(ci.item_count) AS items,array_agg(left(md5(c.chat_id),12)) AS keys
  FROM latest l JOIN snapshot_chat_inventories c ON c.snapshot_id=l.id LEFT JOIN chat_inventories ci ON ci.id=c.inventory_id
  GROUP BY 1 LIMIT 20"""

WHO_SQL = """SELECT r.id::text AS id,r.external_id AS uid,t.external_tenant_id::text AS tid FROM resources r JOIN tenants t ON t.id=r.tenant_id WHERE r.id IN ({ids})"""

TENANT = """SELECT r.type::text AS kind,count(*) AS resources FROM resources r WHERE r.tenant_id='{tenant}'::uuid GROUP BY 1 LIMIT 200"""


# --------------------------------------------------------------------------- collection

def collect(since, mapping, tenant):
    """All facts sections. Each query is independent; a failed one is reported with its status."""
    if not mapping or not tenant:
        return {"status": "no_pilot_anchor"}
    out = {"status": "ok", "queries": {}}
    left = [db_read.LONG_READS]

    def ask(sql, seconds, heavy):
        """5 s for a light query. A heavy one gets up to 60 s, all of them together LONG_READS (read only, 100 ms locks)."""
        limit = int(min(60, left[0])) if heavy and left[0] >= 10 else 5
        began = time.monotonic()
        r = review.q(sql, seconds, limit)
        left[0] -= time.monotonic() - began if heavy else 0
        return r

    def run(name, sql, seconds=12, per_user=None, heavy=False, smaller=None):
        r = ask(sql, seconds, heavy or per_user)
        if r["status"] in ("statement_timeout", "client_timeout") and smaller:
            r = ask(smaller, seconds, True)
            if r["status"] == "ok":
                r["status"] = "ok_smaller_window"
        if r["status"] in ("statement_timeout", "client_timeout") and per_user and len(mapping) > 1:
            # Too much for one statement: one user at a time.
            rows, states = [], []
            for pilot in sorted(mapping):
                part = ask(per_user({pilot: mapping[pilot]}), seconds, True)
                states.append(part["status"])
                rows += part["rows"]
            r = {"status": "ok_per_user" if all(x == "ok" for x in states) else "partial_per_user:" + ",".join(states),
                 "rows": rows}
        out["queries"][name] = r["status"]
        return r["rows"] if r["status"].startswith(("ok", "partial")) else None

    chat_scope = scope(mapping, tenant, since, ("USER_CHATS",))
    def chats_of(part):
        return lambda m: scope(m, tenant, since, ("USER_CHATS",)) + part
    both = scope(mapping, tenant, since, ("USER_CHATS", "USER_ARCHIVE"))
    snaps = run("snapshots", both + SNAPSHOTS, 15)
    failures = run("attachment_failures", chat_scope + FAILURES, 15, chats_of(FAILURES))
    # Read now, used by the opt-in checks at the end: by then the database budget may be spent.
    who = {x["id"]: x for x in run("graph_ids", WHO_SQL.format(ids=",".join("'%s'::uuid" % parent for parent in sorted(mapping.values()))), 8) or []}
    WHO.clear()
    WHO.update({pilot: {"uid": who[parent]["uid"], "tid": who[parent]["tid"]} for pilot, parent in mapping.items()
                if parent in who and who[parent].get("uid") and who[parent].get("tid")})
    versions = links = None
    text = lambda v: "'" + str(v).replace("'", "''") + "'"
    failing = [r for r in failures or [] if r.get("phase") == "CHAT_ATTACHMENT" and answered(r) and r.get("msg") and r.get("att")
               and ";" not in r["chat_id"] + r["msg"] + r["att"]]
    if failing:
        # No build keeps the container a link points into: read it from the stored message.
        rows = sorted({(r["chat_id"], r["msg"], r["att"]) for r in failing})[:1000]
        links = run("failed_links", FAILED_LINKS.format(tenant=tenant, rows=",".join("(%s)" % ",".join(map(text, r)) for r in rows)), 15, heavy=True)
        values = ",".join("('%s'::uuid,%s)" % (tenant, text(c)) for c in sorted({r["chat_id"] for r in failing})[:50])
        versions = run("version_links", VERSION_LINKS.format(chats=values, window=""), 15, heavy=True,
                       smaller=VERSION_LINKS.format(chats=values, window="AND v.created_at>=" + review.lit(since)))
    shapes = run("attachment_shapes", chat_scope + SHAPES, 15, chats_of(SHAPES))
    refused = run("refused_chats", chat_scope + REFUSED, 15, chats_of(REFUSED))
    folders = run("archive_folder_rows", scope(mapping, tenant, since, ("USER_ARCHIVE",)) + ARCHIVE_ROWS, 15)
    sizing = run("sizing", chat_scope + SIZING, 12)
    tenant_rows = run("tenant_resources", TENANT.format(tenant=tenant), 8)
    groups = run("group_posts", GROUPS.format(tenant=tenant, since=review.lit(since), n=150), 15, heavy=True,
                 smaller=GROUPS.format(tenant=tenant, since=review.lit(since), n=15))
    storage = run("storage_backends", STORAGE, 8)
    return analyse(snaps, failures, shapes, refused, folders, sizing, tenant_rows, versions, out, links=links, groups=groups, storage=storage)


def analyse(snaps, failures, shapes, refused, folders, sizing, tenant_rows, versions, out, *, links=None, groups=None, storage=None):
    by_sid = {}
    for row in snaps or []:
        row["snapshot"] = review.anon(row.pop("sid"))
        by_sid[row["snapshot"]] = row
    out["build"] = {"chat_turns": any(r.get("turns") for r in snaps or []),
                    "attachment_shapes": bool(shapes),
                    "failure_link_class": any(r.get("link") for r in failures or []) or any(r.get("turns") for r in snaps or []),
                    "archive_folder_diagnostics": archive_record(snaps or []),
                    "archive_sql": any(r.get("archive_sql") for r in snaps or [])}
    chat_snaps = [r for r in snaps or [] if r["kind"] == "USER_CHATS"]
    places = {(x["chat_id"], x["msg"], x["att"]): {**place(x.get("u")), "name_has_extension": bool(x.get("name_ext"))} for x in links or []}
    urls = {(x["chat_id"], x["msg"], x["att"]): x["u"] for x in links or [] if x.get("u")}
    PROBE[:] = [{"attachment": attachment_key(r), "status": num(r["status"] if r.get("status") is not None else r.get("lookup_status")),
                 "url": urls[key], "container": places[key]["container"], "site_path": places[key]["site_path"]}
                for r in failures or [] if (key := (r["chat_id"], r.get("msg"), r.get("att"))) in urls and answered(r) and not r.get("settled_as")]
    out["A_attachment_failures"] = attachments(failures, shapes, versions, out["build"], still_incomplete(chat_snaps), places)
    out["open_chats"] = open_chats(chat_snaps, failures, places)
    out["C_chat_cycles"], feed = cycles([r for r in snaps or [] if r["kind"] == "USER_CHATS"])
    out["B_refused_chats"] = refused_chats(refused, chat_snaps)
    global REFUSED_NOW
    REFUSED_NOW = {user: chats for user, (chats, _) in refused_record(chat_snaps).items() if chats} if any(
        (r.get("chat_scope") or {}).get("planned") is not None for r in newest_finished(chat_snaps).values()) else None
    out["D_feed"] = feed
    out["E_archive"] = archive([r for r in snaps or [] if r["kind"] == "USER_ARCHIVE"], folders)
    out["G_sizing"] = sizing_facts(snaps, sizing, tenant_rows)
    out["H_group_posts"] = group_posts(groups, storage)
    return out


def attachment_key(r):
    return review.anon(str(r.get("msg")) + "|" + str(r.get("att")))


def newest_finished(chat_snaps):
    out = {}
    for r in sorted(chat_snaps, key=lambda r: str(r.get("created_at"))):
        if r.get("status") in ("COMPLETED", "PARTIAL"):
            out[r["pilot"]] = r
    return out


def open_chats(chat_snaps, failures, places):
    """Per user, the chats that keep the newest finished run PARTIAL, each with the errors its newest attempt saved."""
    newest = {}
    for r in failures or []:
        newest[r["chat_id"]] = max(newest.get(r["chat_id"], ""), str(r.get("last_seen")))
    causes_of = defaultdict(list)
    for r in failures or []:
        if str(r.get("last_seen")) == newest[r["chat_id"]] and not r.get("settled_as"):
            at = places.get((r["chat_id"], r.get("msg"), r.get("att"))) or {}
            causes_of[r["chat_id"]].append({
                "attachment": attachment_key(r) if r.get("att") else None, "phase": label(r.get("phase")),
                "status": num(r["status"] if r.get("status") is not None else r.get("lookup_status")), "code": label(r.get("code")),
                "inner_code": label(r.get("inner_code")), "lookup_stage": label(r.get("lookup_stage")), "error_type": label(r.get("error_type")),
                "rule": label(r.get("rule")), "container": at.get("container"), "leaf": at.get("leaf")})
    out = {}
    for user, r in newest_finished(chat_snaps).items():
        listed = (r.get("chat_scope") or {}).get("incomplete")
        out[user] = {"snapshot": r["snapshot"], "status": r["status"], "started": r.get("started_at"),
                     # Only a build with the fixes for cards, locked files, links and refused chats keeps its turns.
                     "run_of_a_build_with_the_fixes": bool(r.get("turns")), "settled": settled_totals(r),
                     "chats": NOT_RECORDED if listed is None and r["status"] == "PARTIAL" else
                     {chat(x["chat_id"]): {"reason": review.reason_class(x.get("reason")), "causes": causes_of.get(x["chat_id"], [])}
                      for x in listed or [] if isinstance(x, dict) and x.get("chat_id")}}
    return out


def settled_totals(run):
    """What the run recorded as settled, per reason: [{what, status, code, files, chats ...}]. The build's fixed reason words only."""
    out = []
    for x in (run.get("chat_scope") or {}).get("settled") or []:
        if isinstance(x, dict):
            status, sub = num(x.get("status")), x.get("sub_reason") if x.get("sub_reason") in OWNER else None
            out.append({"what": SETTLED.get(x.get("reason"), "another reason") + (" (%s)" % ", ".join(str(v) for v in (status, sub) if v) if status or sub else ""),
                        "reason": x["reason"] if x.get("reason") in SETTLED else "other", "status": status, "files": num(x.get("files")) or 0, "chats": num(x.get("chats")) or 0,
                        "first_seen": when(x.get("first_seen")), "times_asked": num(x.get("times_asked"))})
    return out


def group_posts(groups, storage):
    """Whether group posts are stored at all: a run with threads and no post is the known storage fault, not an empty group."""
    backends = "query_failed" if storage is None else [{"kind": label(b.get("kind")), "active": b.get("active"), "enabled": b.get("enabled")} for b in storage]
    if groups is None:
        return {"status": "query_failed", "storage_backends": backends}
    runs = [{"group": review.anon(g["grp"]), "snapshot": review.anon(g["sid"]), "status": label(g.get("status")), "run_type": label(g.get("run_type")),
             "started": g.get("started_at"), "reason": review.reason_class(g.get("reason")),
             **{k: g.get(k) or 0 for k in ("threads", "posts", "attachments")}} for g in groups]
    return {"status": "ok", "storage_backends": backends, "runs": runs[:300], "row_limit_reached": len(runs) > 600,
            "totals": {"runs": len(runs), "groups": len({r["group"] for r in runs}), "runs_with_threads": sum(r["threads"] > 0 for r in runs),
                       "runs_with_threads_without_posts": sum(r["threads"] > 0 and not r["posts"] for r in runs),
                       **{k: sum(r[k] for r in runs) for k in ("threads", "posts", "attachments")}},
            "note": "the window's newest runs plus each group's largest run; a post counts once per run that stored it"}


def archive_record(snaps):
    """Whether the archive runs of the window kept gap-folder facts. Without a gap the new build writes none, so its other
    records (archive_sql, chat_turns) tell it from a build that lacks them."""
    kept = [r["archive_folders"] for r in snaps if r.get("archive_folders")]
    if kept:
        return "recorded (%d gap folder rows)" % sum(num(d.get("total")) or len(d.get("folders") or []) for d in kept)
    if any(r.get("archive_sql") for r in snaps):
        return "recorded (no gap folder in the window)"
    return "no archive run of this build in the window" if any(r.get("turns") for r in snaps) else NOT_RECORDED


def still_incomplete(chat_snaps):
    """{user: chats incomplete in the user's newest finished run}; None when a PARTIAL run kept no list."""
    out = {}
    for r in sorted(chat_snaps, key=lambda r: str(r.get("created_at"))):
        if r.get("status") in ("COMPLETED", "PARTIAL"):
            listed = (r.get("chat_scope") or {}).get("incomplete")
            out[r["pilot"]] = (None if listed is None and r["status"] == "PARTIAL" else
                               {chat(x.get("chat_id")) for x in listed or [] if isinstance(x, dict)})
    return out


def answered(r):
    """Microsoft answered for this attachment: on the file, or only during the lookup (status_code stays null)."""
    return any(r.get(k) is not None for k in ("status", "lookup_status", "lookup_stage"))


def is_settled(row):
    return row["settled"] not in ("no", NOT_RECORDED)


def side(row):
    if row["answered_by"] == "lookup":
        return "unproven: our lookup stopped before the file was answered"
    return "ours-or-Microsoft (400: our request until proven)" if row["status"] == 400 else "Microsoft"


def link_class(value):
    if not isinstance(value, dict):
        return value or "none"
    return "%s %s fragment=%s" % (value["path_shape"], value["host_class"], "yes" if value["has_fragment"] else "no")


def link_places(rows, versions, failed_ids):
    """Failing links and the working links of the same chats, by container x last part x answer."""
    groups = defaultdict(lambda: (set(), set()))
    for x in rows:
        if x["container"]:
            key = ("failed" if not is_settled(x) else "settled", x["container"], x["library"], x["leaf"], x["name_has_extension"], x["status"], x["code"], x["inner_code"])
            groups[key][0].add((x["chat"], x["attachment"]))
            groups[key][1].add(x["chat"])
    for v in versions or []:
        if v.get("content_type") == "reference" and v.get("u") and (v["chat_id"], v.get("att")) not in failed_ids:
            at = place(v["u"])
            key = ("worked", at["container"], None, at["leaf"], bool(v.get("file_ext")), None, None, None)
            groups[key][0].add((v["chat_id"], v.get("att")))
            groups[key][1].add(v["chat_id"])
    names = ("outcome", "container", "library", "leaf", "name_has_extension", "status", "code", "inner_code")
    return sorted(({**dict(zip(names, key)), "leaf": label(key[3]), "files": len(files), "chats": len(chats)} for key, (files, chats) in groups.items()),
                  key=lambda r: (r["outcome"], -r["files"]))[:300]


def locked_sites(rows):
    """Files answered 423, by the OneDrive or site that holds them: a few locked OneDrives explain many files."""
    sites = defaultdict(list)
    for x in rows:
        if x["status"] == 423:
            sites[x["site"] or "unknown"].append(x)
    by_site = [{"site": key, "kind": items[0]["site_kind"], "files": len({(x["chat"], x["attachment"]) for x in items}), "chats": len({x["chat"] for x in items}),
                "users": sorted({u for x in items for u in x["users"]}), "codes": sorted({"%s/%s" % (x["code"], x["inner_code"]) for x in items}),
                "settled": all(is_settled(x) and x["settled"] != NOT_RECORDED for x in items),
                "first_seen": min(str(x["first_seen"]) for x in items), "last_seen": max(str(x["last_seen"]) for x in items)} for key, items in sites.items()]
    return {"files": sum(s["files"] for s in by_site), "sites": len(by_site), "by_site": sorted(by_site, key=lambda s: -s["files"])[:100]}


def causes(rows, still):
    """One entry per lookup stage x Microsoft answer x link class, and whom it keeps PARTIAL in the newest finished run."""
    groups = defaultdict(list)
    for x in rows:
        groups[(x["lookup_stage"], x["status"], x["code"], x["inner_code"], link_class(x["link"]), x["container"], x["settled"], side(x))].append(x)
    out = []
    for (stage, status, code, inner, cls, container, settled, who), items in groups.items():
        members = {(u, x["chat"]) for x in items for u in x["users"]}
        users = sorted({u for u, _ in members})
        now = {(u, c) for u, c in members if c in (still.get(u) or ())} if not is_settled(items[0]) else set()
        out.append({"lookup_stage": stage, "status": status, "code": code, "inner_code": inner, "link_class": cls, "container": container,
                    "settled": settled, "side": who, "files": len({(x["chat"], x["attachment"]) for x in items}),
                    "chats": len({x["chat"] for x in items}), "chat_keys": sorted({x["chat"] for x in items})[:50], "users": users,
                    "max_cycles": max(x["cycles"] for x in items), "last_seen": max(str(x["last_seen"]) for x in items),
                    "partial_now": NOT_RECORDED if all(still.get(u) is None for u in users) else
                    {"users": sorted({u for u, _ in now}), "chats": len({c for _, c in now})}})
    out.sort(key=lambda c: (is_settled(c), -len(c["partial_now"]["users"]) if isinstance(c["partial_now"], dict) else 0, -c["files"]))
    return out


def certificate_lookup(failures, rows):
    """Files left unknown because the app reading the chat does not hold the SharePoint certificate."""
    if not any(r.get("lookup_stage") for r in failures) and any(r.get("error_type") == "ChatFileLookupIncomplete" for r in failures):
        return NOT_RECORDED
    hit = [x for x in rows if (x["lookup_stage"] == "sharing_certificate" or x["code"] in NO_CERTIFICATE) and not is_settled(x)]
    return {"files": len({(x["chat"], x["attachment"]) for x in hit}), "chats": len({x["chat"] for x in hit}),
            "users": sorted({u for x in hit for u in x["users"]})}


def raw_hash(shapes, build):
    """SharePoint links with a # part that were settled as missing: a raw # in a file name cuts the path there."""
    if shapes is None:
        return "query_failed"
    if not shapes and not build["chat_turns"]:
        return NOT_RECORDED
    reads, chats, users = 0, set(), set()
    for s in shapes:
        parts = (s.get("key") or "").split("|", 4)
        value = link(parts[4]) if len(parts) > 4 and parts[3] == "settled" else None
        if value and value["has_fragment"] and value["host_class"].startswith("*.sharepoint"):
            reads += s["n"]
            users.add(s["pilot"])
            chats |= {chat(c) for c in s.get("chats") or []}
    return {"reads": reads, "chats": len(chats), "chat_keys": sorted(chats)[:50], "users": sorted(users)}


def attachments(failures, shapes, versions, build, still, places=None):
    if failures is None:
        return {"status": "query_failed"}
    rows, rejected = [], Counter()
    failed_ids = {(r["chat_id"], r.get("att")) for r in failures if answered(r)}
    for r in failures:
        if r.get("phase") != "CHAT_ATTACHMENT":
            continue
        if not answered(r):
            rejected[(label(r.get("error_type")), label(r.get("code")), label(r.get("rule")), label(r.get("content_type")) or NOT_RECORDED,
                      chat(r["chat_id"]))] += r["rows"]
            continue
        # A window can span an upgrade: rows of the older build carry no class even when newer rows do.
        classed = build["failure_link_class"] and bool(r.get("content_type") or r.get("link"))
        at = (places or {}).get((r["chat_id"], r.get("msg"), r.get("att"))) or {}
        rows.append({"chat": chat(r["chat_id"]), "attachment": attachment_key(r),
                     **{k: at.get(k) for k in ("container", "library", "leaf", "site", "site_kind", "name_has_extension")},
                     "status": num(r.get("lookup_status") if r.get("status") is None else r["status"]),
                     "answered_by": "lookup" if r.get("status") is None else "file", "lookup_stage": label(r.get("lookup_stage")),
                     "code": label(r.get("code")), "inner_code": label(r.get("inner_code")),
                     "request_ids": [x for x in (rid(v) for v in r.get("request_ids") or []) if x],
                     "content_type": label(r.get("content_type")) if classed else NOT_RECORDED,
                     "link": link(r.get("link")) if classed else NOT_RECORDED,
                     "our_rule": label(r.get("rule")), "stage": label(r.get("stage")), "error_type": label(r.get("error_type")),
                     "rows": r["rows"], "cycles": r["cycles"], "first_seen": r.get("first_seen"), "last_seen": r.get("last_seen"),
                     "users": sorted(r.get("pilots") or []),
                     "settled": label(r.get("settled_as")) or ("no" if classed else NOT_RECORDED)})
    rows.sort(key=lambda x: (-x["cycles"], x["status"] or 0))
    by_answer, by_user = defaultdict(set), defaultdict(lambda: defaultdict(set))
    for x in rows:
        answer = "%s %s/%s" % (x["status"], x["code"], x["inner_code"])
        by_answer[answer].add((x["chat"], x["attachment"]))
        for u in x["users"]:
            by_user[u]["%s%s [%s]%s" % (answer, " at " + x["lookup_stage"] if x["lookup_stage"] else "", side(x),
                                        " settled" if is_settled(x) else "")].add((x["chat"], x["attachment"]))
    result = {"distinct_failing_attachments": len({(x["chat"], x["attachment"]) for x in rows}),
        "by_status_code": dict(Counter({k: len(v) for k, v in by_answer.items()}).most_common()),
        "link_places": link_places(rows, versions, failed_ids), "locked_sites": locked_sites(rows),
        "causes": causes(rows, still), "by_user": {u: {k: len(v) for k, v in d.items()} for u, d in by_user.items()},
        "certificate_lookup_not_performed": certificate_lookup(failures, rows), "raw_hash_recorded_missing": raw_hash(shapes, build),
        "row_limit_reached": len(failures) > 3000, "attachments": rows[:500],
        "local_rejections": [{"error_type": k[0], "code": k[1], "rule": k[2], "content_type": k[3], "chat": k[4], "rows": n}
                             for k, n in rejected.most_common(200)],
        "note": "rows = saved failure rows (2 per attempt: both passes); cycles = backups in the window that saved it; answered_by "
                "lookup = Microsoft answered a step before the file (lookup_stage), so status is not a verdict on the file"}
    if shapes:
        control, totals = Counter(), {}
        for s in shapes:
            if s["kind"] == "errors":
                totals[s["pilot"]] = {"failures": s["n"], "kept_rows": s["kept"], "groups_not_listed": s["folded"]}
                continue
            parts = (s.get("key") or "").split("|", 4)
            if len(parts) < 4:
                continue
            control[(s["pilot"], bool(s["failing_chat"]), label(parts[0]), parts[1], parts[2], label(parts[3]),
                     json.dumps(link(parts[4]) if len(parts) > 4 and parts[4] else None, sort_keys=True))] += s["n"]
        result["attachment_classes"] = [{"user": k[0], "chat_has_failures": k[1], "content_type": k[2], "url": k[3] == "url=1",
                                         "inline_content": k[4] == "content=1", "outcome": k[5], "link": json.loads(k[6]), "count": n}
                                        for k, n in control.most_common(400)]
        result["failures_per_user_all_rows"] = totals
        result["control_group_source"] = "attachment_shapes recorded by the capture (every attachment of every read)"
    elif versions is not None:
        result["attachment_classes"] = [{"chat": chat(v["chat_id"]), "content_type": label(v.get("content_type")),
            "url": v.get("has_url"), "inline_content": v.get("has_content"),
            "outcome": "failed" if (v["chat_id"], v.get("att")) in failed_ids else "stored",
            "link": None if not v.get("host") and not v.get("path_shape") else {
                "host_class": review.host_family(v.get("host")), "file_ext": extension(v.get("file_ext")),
                **{k: v.get(k) for k in ("path_shape", "path_depth", "url_length", *FLAGS.values())}}}
            for v in versions[:2000]]
        result["control_group_source"] = ("stored message versions of up to 50 chats with a failing attachment (this build keeps no "
                                          "attachment classes)")
    else:
        result["attachment_classes"] = NOT_RECORDED
    return result


def _turn_sum(turns):
    phases, paths, total = Counter(), Counter(), Counter()
    for t in turns:
        for k, v in (t.get("phases") or {}).items():
            phases[label(k)] += num(v) or 0
        for k, v in (t.get("paths") or {}).items():
            paths[label(k)] += num(v) or 0
        for k in ("requests", "retry_after_s", "pace_s", "admission_s", "probes", "probes_shared", "probe_changed",
                  "feed_missed", "linked", "s"):
            total[k] += num(t.get(k)) or 0
    return phases, paths, total


def cycles(chat_snaps):
    rows, feed_rows, later = [], [], defaultdict(set)
    ordered = sorted(chat_snaps, key=lambda r: (r["pilot"], str(r.get("created_at"))))
    for r in ordered:
        for t in r.get("turns") or []:
            for h in ((t.get("feed") or {}).get("changed_hashes") or []):
                later[(r["pilot"], chat16(h))].add(str(r.get("created_at")))
    previous = {}
    for r in ordered:
        sc = r.get("chat_scope") or {}
        prior = previous.get(r["pilot"])
        retry_reasons = Counter(review.template(x.get("reason")) for x in (prior or {}).get("incomplete") or [] if isinstance(x, dict))
        turns = r.get("turns") or []
        row = {"user": r["pilot"], "snapshot": r["snapshot"], "status": r.get("status"), "run_type": r.get("run_type"),
               "started": r.get("started_at"), "wall_s": num(r.get("wall_s")), "new_items": r.get("new_item_count"),
               "chats": num(sc.get("planned")), "completed_chats": num(sc.get("completed")),
               "incomplete_chats": len(sc.get("incomplete") or []),
               "incomplete_reasons": dict(Counter(review.template((x or {}).get("reason")) for x in sc.get("incomplete") or [] if isinstance(x, dict))),
               "retried_from_previous_partial": sum(retry_reasons.values()) if prior and prior.get("status") == "PARTIAL" else 0,
               "retry_reasons": dict(retry_reasons) if prior and prior.get("status") == "PARTIAL" else {},
               "reason": review.reason_class(r.get("reason"))}
        if turns:
            phases, paths, total = _turn_sum(turns)
            first = turns[0]
            cursor_at = (first.get("feed") or {}).get("cursor_at")
            row.update(turns=len(turns), turns_not_kept=num(r.get("turns_dropped")) or 0,
                       turn_ends=dict(Counter(label(t.get("end")) for t in turns)),
                       phases_s={k: round(v, 1) for k, v in phases.items()}, paths=dict(paths),
                       bulk_linked=total["linked"], direct_checks=total["probes"], direct_checks_shared=total["probes_shared"],
                       checks_found_change=total["probe_changed"], requests=total["requests"],
                       microsoft_retry_after_s=round(total["retry_after_s"], 1), our_pacing_wait_s=round(total["pace_s"], 1),
                       our_admission_wait_s=round(total["admission_s"], 1),
                       feed_mode=label((first.get("feed") or {}).get("mode")), feed_changed=num((first.get("feed") or {}).get("changed")),
                       cursor_from=when(cursor_at), cursor_age_h=_hours(cursor_at, first.get("at")),
                       cursor_promoted=any(t.get("cursor_promoted") for t in turns),
                       per_turn=[{"end": label(t.get("end")), "s": num(t.get("s")),
                                  "phases_s": {label(k): num(v) for k, v in (t.get("phases") or {}).items()},
                                  "processed": num(t.get("processed")), "paths": {label(k): num(v) for k, v in (t.get("paths") or {}).items()}}
                                 for t in turns[-12:]])
            for t in turns:
                for s in t.get("feed_missed_samples") or []:
                    key = chat16(s.get("chat"))
                    reported_later = sorted(x for x in later.get((r["pilot"], key), ()) if x > str(r.get("created_at")))
                    feed_rows.append({"user": r["pilot"], "snapshot": r["snapshot"], "chat": key,
                                      "changed_at": when(s.get("changed_at")), "observed_at": when(s.get("observed_at")),
                                      "feed_mode": label((t.get("feed") or {}).get("mode")),
                                      "feed_position_age_h": _hours((t.get("feed") or {}).get("cursor_at"), t.get("at")),
                                      "a_later_feed_reported_it": bool(reported_later)})
        else:
            row["turns"] = NOT_RECORDED
        previous[r["pilot"]] = {"status": r.get("status"), "incomplete": sc.get("incomplete")}
        rows.append(row)
    recorded = any(r.get("turns") for r in chat_snaps)
    feed = {"misses": feed_rows[:500], "misses_total": sum(1 for _ in feed_rows),
            "per_cycle": [{"user": r["user"], "snapshot": r["snapshot"], "feed_mode": r.get("feed_mode"),
                           "checks": r.get("direct_checks"), "checks_found_change": r.get("checks_found_change"),
                           "feed_missed": sum(1 for f in feed_rows if f["snapshot"] == r["snapshot"])}
                          for r in rows if isinstance(r.get("turns"), int)],
            "rule": "a miss = the delta feed (resumed from its saved position) did not name a chat whose newest change, found "
                    "by the per-chat check, is older than the round less the overlap window",
            "same_window_comparison": "not made: the backend runs one feed per user per run; comparing a fresh window feed "
                                      "would cost an extra Graph round per user"} if recorded else {"status": NOT_RECORDED}
    return {"cycles": rows}, feed


def _hours(a, b):
    import datetime as dt
    try:
        x, y = (dt.datetime.fromisoformat(str(v).replace("Z", "+00:00")) for v in (a, b))
        x, y = (v if v.tzinfo else v.replace(tzinfo=dt.timezone.utc) for v in (x, y))
        return round((y - x).total_seconds() / 3600, 2)
    except (TypeError, ValueError):
        return None


def refused_record(chat_snaps):
    """{user: ({chat id: (record, export)}, chats read through the export)} from the record of each newest finished run. Only this counts every
    refused chat: one listed under another organization is settled before an attempt is saved."""
    out = {}
    for user, r in newest_finished(chat_snaps).items():
        sc, chats = r.get("chat_scope") or {}, {}
        ids = lambda rows: [x.get("chat_id") for x in rows or [] if isinstance(x, dict) and x.get("chat_id")]
        nothing = {*(sc.get("export_empty") or []), *ids(sc.get("inaccessible"))}
        for record, listed in (("keeps_run_partial", ids(x for x in sc.get("incomplete") or [] if isinstance(x, dict) and re.search(
                                   r"message enumeration incomplete \([^)]*\b(403|404|410)\b", x.get("reason") or ""))),
                               ("export_empty", ids(sc.get("inaccessible"))), ("other_organization", sc.get("external") or [])):
            chats.update({c: (record, "nothing" if c in nothing else "not_recorded") for c in listed})
        out[user] = chats, len(sc.get("export_fallback") or [])
    return out


def refused_chats(refused, chat_snaps):
    if refused is None:
        return {"status": "query_failed"}
    turns_info, sweeps, external = {}, [], set()
    for r in chat_snaps:
        sc = r.get("chat_scope") or {}
        external |= {chat(c) for c in sc.get("external") or []}
        sweep = sc.get("export_sweep") or {}
        for t in r.get("turns") or []:
            for x in t.get("refused_chats") or []:
                turns_info[chat16(x.get("chat"))] = {"chat_type": label(x.get("type")), "hosted_elsewhere": x.get("elsewhere"),
                                                     "export_rows": num(x.get("export_rows"))}
            if t.get("export"):
                e = t["export"]
                sweeps.append({"user": r["pilot"], "snapshot": r["snapshot"], "since": when(e.get("since")),
                               "until": when(e.get("until")), "seconds": num(e.get("s")), "rows": num(e.get("rows")),
                               "chats": num(e.get("chats")), "empty_chats": num(e.get("empty")),
                               "whole_history": str(e.get("since") or "").startswith("2016")})
        if not any(t.get("export") for t in r.get("turns") or []) and (sweep or sc.get("export_empty") is not None):
            sweeps.append({"user": r["pilot"], "snapshot": r["snapshot"], "until": when(sweep.get("until")),
                           "whole_history_at": when(sweep.get("full_at")), "empty_chats": len(sweep.get("empty") or sc.get("export_empty") or []),
                           "seconds": NOT_RECORDED, "rows": NOT_RECORDED})
    rows = []
    for x in refused:
        key = chat(x["chat_id"])
        info = turns_info.get(key) or {}
        rows.append({"chat": key, "status": num(x.get("status")), "code": label(x.get("code")), "inner_code": label(x.get("inner_code")),
                     "chat_type": label(x.get("chat_type")) or info.get("chat_type"),
                     "hosted": ("other_organization" if info.get("hosted_elsewhere") or key in external else
                                "this_organization" if info.get("hosted_elsewhere") is False else "unknown_on_this_build"),
                     "users_tried": sorted(x.get("pilots") or []), "cycles": x.get("cycles"), "first_seen": x.get("first_seen"),
                     "last_seen": x.get("last_seen"), "request_ids": [y for y in (rid(v) for v in x.get("request_ids") or []) if y],
                     "last_successful_direct_read": x.get("last_direct_read"),
                     "export_rows_last_turn": info.get("export_rows", NOT_RECORDED)})
    by_user, record = {}, refused_record(chat_snaps)
    for user, r in newest_finished(chat_snaps).items():
        kinds = Counter(how for how, _ in record[user][0].values())
        mine, sc = [x for x in rows if user in x["users_tried"]], r.get("chat_scope") or {}
        asked = Counter()
        for x in mine:
            asked[x["chat"]] += num(x["cycles"]) or 0
        by_user[user] = {"newest_run_record": {"refused": sum(kinds.values()), **{k: kinds[k] for k in ("other_organization", "export_empty", "keeps_run_partial")},
                                               "read_through_teams_export": record[user][1]},
                         "refused_chats": len(asked), "backups_that_asked_each_chat": {"min": min(asked.values(), default=0), "max": max(asked.values(), default=0)},
                         "answers": dict(Counter("%s %s/%s" % (x["status"], x["code"], x["inner_code"]) for x in mine).most_common()),
                         "newest_run_read_through_teams_export": len(sc.get("export_fallback") or []),
                         "newest_run_teams_export_empty": len({*(sc.get("export_empty") or []), *(
                             x.get("chat_id") for x in sc.get("inaccessible") or [] if isinstance(x, dict))})}
    return {"chats": rows[:1000], "distinct": len(rows), "by_user": by_user,
            "note": "newest_run_record is complete for that run; refused_chats, chats and answers come from saved attempts and miss chats of other organizations",
            "by_answer": dict(Counter("%s %s/%s %s" % (r["status"], r["code"], r["inner_code"], r["hosted"]) for r in rows).most_common()),
            "by_chat_type": dict(Counter(r["chat_type"] for r in rows).most_common()), "export_sweeps": sweeps[:500]}


def archive(arch_snaps, folder_rows):
    runs, folders = [], defaultdict(lambda: {"cycles": set(), "kinds": Counter(), "answers": Counter()})
    for r in arch_snaps:
        diag = r.get("archive_folders") or {}
        runs.append({"user": r["pilot"], "snapshot": r["snapshot"], "status": r.get("status"), "wall_s": num(r.get("wall_s")),
                     "reason": review.reason_class(r.get("reason")), "recorded_gaps": r.get("archive_gaps") or {},
                     "gap_folders": num(diag.get("total")) if diag else (NOT_RECORDED if not r.get("archive_sql") else 0),
                     "statement_timeouts": num(r.get("statement_timeouts")) or 0,
                     "sql": [{"op": label(x.get("op")), "s": num(x.get("s")), "result": label(x.get("result")),
                              "pages": num(x.get("pages")), "items": num(x.get("items")), "at": when(x.get("at"))}
                             for x in r.get("archive_sql") or []] or NOT_RECORDED})
        for f in diag.get("folders") or []:
            _fold(folders, r, f, f.get("recorded_as"))
    source = "archive_folder_diagnostics (kept on the snapshot)"
    if not any(r.get("archive_folders") for r in arch_snaps):
        source = "archive_folder_work census rows still present (pruned once a run settles; older runs may be missing)"
        anon = {}
        for f in folder_rows or []:
            sid = anon.setdefault(f["sid"], review.anon(f["sid"]))
            _fold(folders, {"pilot": f["pilot"], "snapshot": sid}, {**f, "gap": f.get("gap_kind")}, None)
    out = []
    for (user, scope_key), v in folders.items():
        f = v["last"]
        out.append({"user": user, "folder": "f-" + review.anon(scope_key)[:12], "cycles": len(v["cycles"]),
                    "phase": label(f.get("phase")), "folder_class": label(f.get("folder_type")), "well_known": label(f.get("well_known_name")),
                    "hidden": f.get("hidden"), "depth": num(f.get("depth")), "declared": num(f.get("declared")), "listed": num(f.get("observed")),
                    "gap": label(f.get("gap")), "recorded_as": dict(v["kinds"]),
                    "reads": dict(v["answers"]), "missing_reads": num(f.get("missing_reads")),
                    "metadata_check": {k: (phrase if k == "metadata_validation" else label)(f.get(k)) for k in (
                        "metadata_status", "metadata_code", "metadata_inner_code", "metadata_error_type", "metadata_validation")},
                    "delta": {k: label(f.get(k)) for k in ("delta_outcome", "delta_reason", "delta_code")},
                    "parent_route_differs": f.get("parent_route_differs"), "explicit_route": f.get("explicit_route"),
                    "settled": bool(v["kinds"])})
    out.sort(key=lambda x: (x["user"], -x["cycles"]))
    return {"runs": runs, "gap_folders": out[:600], "gap_folders_total": len(out), "source": source}


def _fold(folders, run, f, recorded_as):
    key = (run["pilot"], (f.get("scope") or "")[:16])
    v = folders[key]
    v["cycles"].add(run["snapshot"])
    if recorded_as:
        v["kinds"][label(recorded_as)] += 1
    v["answers"]["%s %s/%s" % (f.get("http_status"), label(f.get("code")), label(f.get("inner_code")))] += 1
    v["last"] = f


def sizing_facts(snaps, sizing, tenant_rows):
    per_user = {}
    shared = Counter()
    for s in sizing or []:
        per_user[s["pilot"]] = {"chats_latest_backup": s["chats"], "chat_items_latest_backup": num(s.get("items"))}
        shared.update(set(s.get("keys") or []))
    for r in snaps or []:   # chats the user's latest run listed (also when no inventory is published)
        if r["kind"] == "USER_CHATS" and (r.get("chat_scope") or {}).get("planned") is not None:
            per_user.setdefault(r["pilot"], {})["chats_listed_latest_run"] = num(r["chat_scope"]["planned"])
    total = sum(v.get("chats_latest_backup") or 0 for v in per_user.values())
    durations = defaultdict(list)
    for r in snaps or []:
        if r.get("status") in ("COMPLETED", "PARTIAL") and r.get("wall_s") is not None:
            durations[(r["pilot"], r["kind"], r.get("run_type"))].append(r)
    runs = [{"user": u, "kind": k, "run_type": t, "runs": len(v), "median_wall_s": statistics.median(num(x["wall_s"]) for x in v),
             "max_wall_s": max(num(x["wall_s"]) for x in v),
             "median_new_items": statistics.median(num(x.get("new_item_count")) or 0 for x in v),
             "median_bytes_added": statistics.median(num(x.get("bytes_added")) or 0 for x in v)}
            for (u, k, t), v in sorted(durations.items())]
    return {"per_user": per_user, "distinct_chats_across_users": len(shared), "chat_memberships_across_users": total,
            "shared_chat_overlap_ratio": round(total / len(shared), 3) if shared else None,
            "chats_in_2plus_users": sum(1 for n in shared.values() if n > 1),
            "runs_by_type": runs, "tenant_resources": {r["kind"]: r["resources"] for r in tenant_rows or []},
            "note": "per-type durations from the chat and archive runs here; review_database.pilot_runs has every type"}


# --------------------------------------------------------------------------- START-HERE

NEXT = "expected to settle with the next build"
ADMIN = "chat expected to settle with the next build, the file itself needs an administrator"
UNKNOWN = "unknown"
# On a build that has the fixes nothing waits for a next build. How an open file ends there:
WAITS = "settles by itself after the same answer from Microsoft on 3 backups over 2 days"
ASKS = "the next backup asks again"
CERTIFICATE = "an administrator has to add or check the backup app's certificate for SharePoint"
NO_CERTIFICATE = ("sharePointCertificateNotConfigured", "sharePointTokenUnavailable")
SETTLED = {"sharepoint_page": "link to a SharePoint page, not a file", "sharepoint_list": "link to a SharePoint list, not a file", "sharepoint_site": "link to a SharePoint site, not a file",
           "no_reference_url": "card without a link", "onedrive_owner_left": "file in the locked OneDrive of someone who left", "onedrive_locked": "file in a locked OneDrive",
           "site_locked": "file on a locked SharePoint site", "loop_component": "Loop component the backup app has no access to", "repeated_refusal": "the same answer from Microsoft for two days",
           "not_found": "file deleted or moved", "not_listed": "file deleted or moved, its folder does not list it", "app_content_denied": "file Microsoft shows but does not hand out",
           "external_reference": "link to a web page", "external_tenant": "link to a file of another organization", "malware": "file blocked by Microsoft as malware"}
OWNER = ("deleted", "no_account", "disabled", "unlicensed")
PAGES = {"SitePages": "page", "Lists": "list", "site_root": "site", "tenant_root": "site"}
PROVEN = {"sharepoint_page": "page", "sharepoint_list": "list", "sharepoint_site": "site"}


def settle(cause, proof):
    """(what keeps the chat open, how it ends). ``proof`` is what Microsoft answered to link_probe for this file, or None.
    A page link counts as settled by its address alone only while nobody asked: the next build needs the same proof."""
    status, container = cause["status"], cause["container"]
    if proof == "resolves_now":
        return "file answers now, was %s %s" % (status, cause["code"]), NEXT
    if proof in PROVEN:
        return "link to a SharePoint %s, not a file (%s), proven by Microsoft's answer" % (PROVEN[proof], status), NEXT
    if status == 400 and container in PAGES and proof in (None, "no_answer"):
        return "link to a SharePoint %s, not a file (400), by its address" % PAGES[container], NEXT
    known = proof if proof and proof != "no_answer" else ""
    if status == 423 and not known.startswith("file_locked"):
        return "file in a locked OneDrive or site (423)%s%s" % (", " + known if known else "", ": settles after 48 hours of the same answer"
                                                                if known in ("onedrive_locked/owner_active", "site_locked") else ""), ADMIN
    if status == 403 and container == "contentstorage" and known in ("", "loop_component"):
        return "Loop component in a container Microsoft does not open to the backup app (403)", ADMIN
    if cause["lookup_stage"] == "sharing_certificate":
        return "file lookup not finished: certificate app not used (lookup_stage sharing_certificate)", NEXT
    if cause["rule"] == "missing_url":
        return "card without a link", NEXT
    return "%s %s %s/%s%s%s" % (cause["phase"], status or cause["error_type"], cause["code"], cause["inner_code"],
                                " at " + cause["lookup_stage"] if cause["lookup_stage"] else "", (", link into " + container if container else "")
                                + (", asked again: " + known if known else "")), UNKNOWN


def settle_now(cause, proof):
    """settle(), for a file that a build with the fixes left open: what it is, and what ends it there."""
    what, status = settle(cause, proof)[0], cause["status"]
    if cause["code"] in NO_CERTIFICATE or cause["lookup_stage"] == "sharing_certificate":
        return what, CERTIFICATE
    if proof == "resolves_now" or not isinstance(status, int) or status in (401, 408, 425, 429) or status >= 500:
        return what, ASKS if cause["rule"] != "missing_url" else UNKNOWN      # a card without a link should have settled
    return what, WAITS


def settled_part(f, user, run, now):
    """What a run of a build with the fixes settled, and what is open: the counterpart of the older build's expectations."""
    ends = Counter(now.values())
    kinds = (((f.get("B_refused_chats") or {}).get("by_user") or {}).get(user) or {}).get("newest_run_record") or {}
    return {"run_of_a_build_with_the_fixes": True, "settled": run["settled"], "settled_files": sum(x["files"] for x in run["settled"]), "settles_by_itself": ends[WAITS],
            "asked_again": ends[ASKS], "needs_admin": ends[CERTIFICATE], "unknown": ends[UNKNOWN],
            "refused_chats_settled": (kinds.get("other_organization") or 0) + (kinds.get("export_empty") or 0), "refused_chats_open": kinds.get("keeps_run_partial") or 0}


def checklist(f, probe, fixed=False):
    """Per user: every reason that keeps chats PARTIAL in the newest finished run, with counts, and how each ends. ``fixed``: the build that
    runs now has the fixes. A run of such a build says what it settled; a run from before the update is judged by what the next run will do."""
    proofs, users = (probe or {}).get("proofs") or {}, {}
    for user, run in sorted((f.get("open_chats") or {}).items()):
        if not isinstance(run["chats"], dict):
            users[user] = {"open_chats": NOT_RECORDED, "status": run["status"], "started": run["started"], "left": []}
            continue
        groups, ends, new = defaultdict(lambda: (set(), set())), Counter(), run.get("run_of_a_build_with_the_fixes")
        how_it_ends, now = settle_now if new else settle, {}
        for key, c in run["chats"].items():
            found = [(how_it_ends(x, proofs.get(x["attachment"])), x["attachment"]) for x in c["causes"]] or [
                (("no saved cause: %s" % c["reason"], ASKS if new else UNKNOWN), None)]
            for what, attachment in found:
                groups[what][0].update({(key, attachment)} if attachment else ())
                groups[what][1].add(key)
            how = {what[1] for what, _ in found}
            now[key] = next((x for x in (UNKNOWN, CERTIFICATE, ASKS, WAITS) if x in how), None)
            ends[UNKNOWN if UNKNOWN in how else ADMIN if ADMIN in how else NEXT] += 1
        users[user] = {"open_chats": len(run["chats"]), "next_build": ends[NEXT], "needs_admin": ends[ADMIN], "unknown": ends[UNKNOWN],
                       "status": run["status"], "started": run["started"], "left": sorted((
                           {"what": what, "outcome": how, "files": len(files), "chats": len(chats)} for (what, how), (files, chats) in groups.items()),
                           key=lambda r: (r["outcome"], -r["chats"], r["what"]))}
        if new:
            users[user].pop("next_build")
            users[user].update(settled_part(f, user, run, now))
        elif fixed:
            users[user]["older_than_the_update"] = True
            for r in users[user]["left"]:
                r["outcome"] = r["outcome"].replace("next build", "next run")
    return {"users": users}


def new_build_lines(user, u):
    """A user whose newest run is one of a build with the fixes: what settled, what is open."""
    out = ["User %s: %s, started %s: %s files settled, %s" % (user, u["status"], str(u["started"])[:19], format(u["settled_files"], ","),
                                                              "%d chats still open" % u["open_chats"] if u["open_chats"] else "nothing open")]
    out += ["  settled: %d files in %d chats: %s" % (x["files"], x["chats"], x["what"]) for x in u["settled"][:12]]
    if len(u["settled"]) > 12:
        out.append("  +%d more settled reasons in db_facts.json checklist" % (len(u["settled"]) - 12))
    if u["refused_chats_settled"] or u["refused_chats_open"]:
        out.append("  refused chats: %d settled, %d still keep the run PARTIAL" % (u["refused_chats_settled"], u["refused_chats_open"]))
    return out + ["  open: %d files in %d chats: %s -> %s" % (r["files"], r["chats"], r["what"], r["outcome"]) for r in u["left"][:12]] + (
        ["  +%d more open reasons in db_facts.json checklist" % (len(u["left"]) - 12)] if len(u["left"]) > 12 else [])


def checklist_lines(sheet):
    out = ["What still keeps chats PARTIAL (each user's newest finished run; a chat with several reasons counts under each)"]
    for user, u in sheet["users"].items():
        if u.get("run_of_a_build_with_the_fixes"):
            out += new_build_lines(user, u)
            continue
        if not u["open_chats"]:
            out.append("User %s: nothing open (%s, started %s)" % (user, u["status"], str(u["started"])[:19]))
            continue
        if u["open_chats"] == NOT_RECORDED:
            out.append("User %s: %s, list of open chats %s" % (user, u["status"], NOT_RECORDED))
            continue
        out.append("User %s: %d chats open (%s, started %s%s) = %d expected to settle with the next %s + %d expected to settle, but a file in them "
                   "needs an administrator + %d unknown" % (user, u["open_chats"], u["status"], str(u["started"])[:19], ", older than the update" if u.get("older_than_the_update") else "",
                                                            u["next_build"], "run" if u.get("older_than_the_update") else "build", u["needs_admin"], u["unknown"]))
        out += ["  %d files in %d chats: %s -> %s" % (r["files"], r["chats"], r["what"], r["outcome"]) for r in u["left"][:12]]
        if len(u["left"]) > 12:
            out.append("  +%d more reasons in db_facts.json checklist" % (len(u["left"]) - 12))
    return out if sheet["users"] else out + ["  no finished chat run of a pilot user in the window"]


def alert_lines(f):
    """First lines of the first page when a database read is missing: silence there would read as 'nothing found'."""
    if not isinstance(f, dict) or f.get("status") != "ok":
        failed = "all database facts (%s)" % (f or {}).get("status")
    else:
        failed = ", ".join("%s (%s)" % kv for kv in sorted(f.get("queries", {}).items()) if not kv[1].startswith("ok"))
    return [] if not failed else [
        "!!! INCOMPLETE: the database did not answer in time or at all for: " + failed,
        "!!! Counts below that depend on it are missing, not zero. Please ask TM Vault support for the SQL file and send its output with this ZIP.", ""]


def place_lines(att):
    out, worked = [], Counter()
    for r in att.get("link_places") or []:
        if r["outcome"] == "worked":
            worked[(r["container"], r["leaf"])] += r["files"]
    failing = [r for r in att.get("link_places") or [] if r["outcome"] == "failed"]
    if failing:
        out.append("Where the failing links point (container / last part of the address; last number: links of the same kind that worked in these chats)")
    for r in failing[:15]:
        out.append("  %s / %s: %s %s/%s, name %s extension: %d files in %d chats, worked: %d" % (
            r["library"] and "%s %s" % (r["container"], r["library"]) or r["container"], r["leaf"], r["status"], r["code"], r["inner_code"],
            "with" if r["name_has_extension"] else "without", r["files"], r["chats"], worked[(r["container"], r["leaf"])]))
    locked = att.get("locked_sites") or {}
    if locked.get("files"):
        out.append("Locked (423): %d files in %d OneDrives or sites" % (locked["files"], locked["sites"]))
        out += ["  %s %s: %d files in %d chats, first %s, last %s" % (s["site"], s["kind"] or "", s["files"], s["chats"], s["first_seen"], s["last_seen"])
                for s in locked["by_site"][:10]]
    return out


def group_line(g):
    backend = g.get("storage_backends")
    storage = backend if isinstance(backend, str) else ",".join(str(b["kind"]) for b in backend or [] if b["active"]) or "unknown"
    if g.get("status") != "ok":
        return "Group posts: %s, storage=%s" % (g.get("status"), storage)
    t = g["totals"]
    return "Group posts: %d threads, %d posts, %d attachments in %d runs of %d groups, storage=%s%s" % (
        t["threads"], t["posts"], t["attachments"], t["runs"], t["groups"], storage,
        " -> NO POST STORED in %d of %d runs with threads" % (t["runs_with_threads_without_posts"], t["runs_with_threads"]) if t["runs_with_threads_without_posts"] else
        "" if t["runs"] else " (no group backup run found)")


def attachment_lines(att):
    """Why chat files stay unfinished, one line per cause, then the two known product limits."""
    if att.get("status"):
        return ["Chat files not saved: %s" % att["status"]]
    out = ["Chat files not saved: %d distinct with an answer from Microsoft%s (one line per lookup stage x answer x link class)" % (
        att["distinct_failing_attachments"], ", 3,000-row limit reached" if att["row_limit_reached"] else "")]
    for c in att["causes"][:15]:
        now = c["partial_now"]
        out.append("  %s%s %s/%s, link %s%s: %d files in %d chats of %d users, up to %d backups; %s [%s]" % (
            "stopped at %s, " % c["lookup_stage"] if c["lookup_stage"] else "", c["status"] or "no HTTP status", c["code"], c["inner_code"],
            c["link_class"], " into " + c["container"] if c["container"] else "", c["files"], c["chats"], len(c["users"]), c["max_cycles"],
            "settled as " + c["settled"] if is_settled(c) else "PARTIAL now: " + (
                "%d users / %d chats" % (len(now["users"]), now["chats"]) if isinstance(now, dict) else now), c["side"]))
    if len(att["causes"]) > 15:
        out.append("  +%d more causes in db_facts.json A causes" % (len(att["causes"]) - 15))
    cert, raw = att["certificate_lookup_not_performed"], att["raw_hash_recorded_missing"]
    out.append("  certificate-app lookup not performed: " + (cert if isinstance(cert, str) else "none" if not cert["files"] else
               "%d files in %d chats of %d users left unknown at lookup_stage=sharing_certificate" % (
                   cert["files"], cert["chats"], len(cert["users"]))))
    out.append("  possible raw # in file name recorded as missing: " + (raw if isinstance(raw, str) else
               "none in the chats read by this build" if not raw["reads"] else
               "%d reads in %d chats of %d users (settled SharePoint link with a # part)" % (raw["reads"], raw["chats"], len(raw["users"]))))
    return out


def verdict_lines(f, pilot_runs):
    """One block per pilot user and workload: status of the window's runs and the remaining blockers by cause."""
    if not isinstance(f, dict) or f.get("status") != "ok":
        return ["Per-user verdict unavailable: database facts %s." % (f or {}).get("status")]
    lines = ["Per-user verdict (database facts; db_facts.json has every field; covers every run in the window, logs not needed)",
             "  build records: " + ", ".join("%s=%s" % kv for kv in f["build"].items())]
    att = f.get("A_attachment_failures") or {}
    lines += attachment_lines(att) + place_lines(att) + [group_line(f.get("H_group_posts") or {})]
    by_user_att = defaultdict(Counter, {u: Counter(v) for u, v in (att.get("by_user") or {}).items()})
    ref = defaultdict(Counter)
    for c in (f.get("B_refused_chats") or {}).get("chats") or []:
        for u in c["users_tried"]:
            ref[u]["%s %s/%s %s [Microsoft]" % (c["status"], c["code"], c["inner_code"], c["hosted"])] += 1
    cyc = defaultdict(list)
    for c in (f.get("C_chat_cycles") or {}).get("cycles") or []:
        cyc[c["user"]].append(c)
    arch = defaultdict(list)
    for a in (f.get("E_archive") or {}).get("runs") or []:
        arch[a["user"]].append(a)
    folders = defaultdict(Counter)
    for g in (f.get("E_archive") or {}).get("gap_folders") or []:
        side = "recorded as Microsoft's" if g["settled"] else (
            "Microsoft (404 every read)" if "404" in " ".join(g["reads"]) else "unproven (ours until the count check is explained)")
        folders[g["user"]]["%s gap=%s class=%s parent_route_differs=%s [%s]" % (g["phase"], g["gap"], g["folder_class"],
                                                                               g["parent_route_differs"], side)] += 1
    other = defaultdict(Counter)
    for r in pilot_runs or []:
        if r.get("kind") not in ("USER_CHATS", "USER_ARCHIVE"):
            other[r.get("pilot")][(r.get("kind"), r.get("status"))] += 1
    for user in sorted(set(cyc) | set(arch) | set(other)):
        lines.append("")
        lines.append("User " + user)
        runs = cyc.get(user) or []
        if runs:
            status = Counter(r["status"] for r in runs)
            walls = [r["wall_s"] for r in runs if r.get("wall_s")]
            lines.append("  chats    runs %s  wall_s %s..%s  chats=%s" % (dict(status), min(walls, default="-"), max(walls, default="-"),
                                                                          runs[-1].get("chats")))
            last = runs[-1]
            if isinstance(last.get("turns"), int):
                lines.append("           last: turns=%s paths=%s checks=%s found_change=%s requests=%s MS_retry_after_s=%s our_pacing_s=%s "
                             "feed=%s cursor_age_h=%s promoted=%s" % (last["turns"], last["paths"], last["direct_checks"],
                             last["checks_found_change"], last["requests"], last["microsoft_retry_after_s"], last["our_pacing_wait_s"],
                             last["feed_mode"], last["cursor_age_h"], last["cursor_promoted"]))
            reasons = Counter()
            for r in runs:
                reasons.update(r.get("incomplete_reasons") or {})
            for reason, n in reasons.most_common(4):
                lines.append("           incomplete chats (summed over runs): %d x %s" % (n, reason))
            for k, n in by_user_att[user].most_common(6):
                lines.append("           attachment %s: %d distinct" % (k, n))
            for k, n in ref[user].most_common(4):
                lines.append("           refused chat %s: %d chats" % (k, n))
            swept = ((f.get("B_refused_chats") or {}).get("by_user") or {}).get(user) or {}
            whole = swept.get("newest_run_record") or {}
            if whole.get("refused") or whole.get("read_through_teams_export"):
                lines.append("           refused chats in the newest finished run: %d (complete, from the run's record) = %d other organization + %d not listed as other "
                             "organization, Teams export empty + %d keeping the run PARTIAL; %d more read through the Teams export" % (
                                 whole["refused"], whole["other_organization"], whole["export_empty"], whole["keeps_run_partial"], whole["read_through_teams_export"]))
            if swept.get("refused_chats"):
                lines.append("           refused chats with a saved attempt: %d, each asked in %d to %d backups of the window; newest run, through the user's Teams export: "
                             "%d returned messages, %d empty" % (swept["refused_chats"], *swept["backups_that_asked_each_chat"].values(),
                                                                 swept["newest_run_read_through_teams_export"], swept["newest_run_teams_export_empty"]))
        runs = arch.get(user) or []
        if runs:
            status = Counter(r["status"] for r in runs)
            lines.append("  archive  runs %s  statement_timeouts=%d" % (dict(status), sum(r["statement_timeouts"] for r in runs)))
            for k, n in folders[user].most_common(6):
                lines.append("           folder %s: %d" % (k, n))
        if other.get(user):
            lines.append("  other    " + ", ".join("%s %s x%d" % (k[0], k[1], n) for k, n in sorted(other[user].items(), key=str)))
    misses = (f.get("D_feed") or {}).get("misses_total")
    lines.append("")
    lines.append("Feed misses (changes the per-chat check found that the resumed delta feed did not report): %s" % (
        misses if misses is not None else NOT_RECORDED))
    return lines
