"""Match the exact report snapshots once, then read each independent source."""

import collections
import db_read
import stalls
import incident as i
import queries as q
from worker_summary import ALIASES

LIVE = ("A4-archive", "F-archive", "C4-chats")
CHAT = (
    "C1-chats",
    "C2-chats",
    "C3-chats",
    "A-chats",
    "B-chats",
    "D-chats",
    "E-chats",
    "F-chats",
    "C4-chats",
)
FOLDERS = tuple(t for t in ALIASES.values() if t[0] in "CD" and t.endswith("archive"))
ARCHIVE = ("F-archive", "A4-archive", "A3-archive", "A2-archive", "A1-archive")
NARROW = ("statement_timeout", "client_timeout", "lock_timeout")


def subset(ids, tags):
    return {k: v for k, v in ids.items() if v in tags}


def identify():
    i.TENANT = None
    checks = {}
    status = db_read.schema()
    if status != "ok":
        return {}, {"schema": status}, status
    hits = []

    def lookup(pairs):
        # Literal primary-key bounds. Stop at the second hit and never cast the indexed column.
        parts = []
        for prefix, tag in pairs:
            kind = "USER_CHATS" if tag.endswith(("chats", "stall")) else "USER_ARCHIVE"
            date_column = "coalesce(s.started_at,s.created_at)" if tag.endswith("-stall") else "s.started_at"
            cutoff = "2026-12-16 21:41" if tag.endswith("-stall") else "2026-12-15 14:28"
            parts.append(f"""(SELECT '{tag}' AS tag,s.id,r.tenant_id
              FROM snapshots s JOIN resources r ON r.id=s.resource_id
              WHERE s.id BETWEEN '{prefix}-0000-0000-0000-000000000000'::uuid AND '{prefix}-ffff-ffff-ffff-ffffffffffff'::uuid
              AND {date_column}>=TIMESTAMP '2026-12-13' AND {date_column}<TIMESTAMP '{cutoff}'
              AND r.type::text='{kind}' AND current_setting('transaction_read_only')='on'
              ORDER BY s.id LIMIT 2)""")
        probe = i.select(
            "SELECT /* report anchor */ * FROM (" + " UNION ALL ".join(parts) + ") candidates",
            private=True,
        )
        if probe["status"] in NARROW and len(pairs) > 1:
            mid = len(pairs) // 2
            checks["split_lookups"] = checks.get("split_lookups", 0) + 1
            lookup(pairs[:mid])
            lookup(pairs[mid:])
            return
        for pref, tag in pairs:
            matches = [
                r
                for r in probe["rows"]
                if r["tag"] == tag
                and i.UUID.fullmatch(r["id"])
                and r["id"].startswith(pref + "-")
                and i.UUID.fullmatch(r["tenant_id"] or "")
            ]
            checks[tag] = (
                probe["status"]
                if probe["status"] != "ok"
                else "missing"
                if not matches
                else "ambiguous"
                if len(matches) > 1
                else "ok"
            )
            hits.extend(matches)

    entries = list(stalls.REPORT.items()) + sorted(ALIASES.items(), key=lambda p: p[1] not in ("A3-archive", "F-archive", "C3-chats"))
    for pos in range(0, len(entries), 4):
        lookup(entries[pos : pos + 4])
        if checks[entries[pos][1]] in (
            "permission_denied",
            "connection_unavailable",
            "table_unavailable",
            "psql_unavailable",
        ):
            break
    tenants = {r["tenant_id"] for r in hits}
    if len(tenants) != 1:
        return {}, checks, "mixed_tenants" if tenants else "no_report_anchor"
    ids = {r["id"]: r["tag"] for r in hits if checks[r["tag"]] == "ok"}
    if not ids:
        return {}, checks, "no_unique_report_match"
    i.TENANT = tenants.pop()
    return ids, checks, "ok"


SIBLINGS = """ , owners AS (
 SELECT DISTINCT left(p.tag,1) AS pilot,p.tenant_id,r.parent_resource_id
 FROM pilot p JOIN resources r ON r.id=p.resource_id AND r.tenant_id=p.tenant_id
 WHERE r.parent_resource_id IS NOT NULL
), people AS (
 SELECT pilot,tenant_id,min(parent_resource_id::text)::uuid AS parent_resource_id
 FROM owners GROUP BY 1,2 HAVING count(*)=1
), siblings AS (
 SELECT u.pilot,r.tenant_id,r.type::text AS kind,r.id,r.display_name,r.external_id
 FROM people u JOIN resources r ON r.tenant_id=u.tenant_id AND r.parent_resource_id=u.parent_resource_id
 WHERE r.type::text='USER_MAIL' OR (u.pilot='F' AND r.type::text='USER_CALENDAR')
) """
MAIL = r""" , relevant AS (
 SELECT r.pilot,r.kind,s.id,s.status,s.started_at,s.completed_at,s.item_count,j.status AS job_status,s.requeue_count,
 replace(s.extra_data::text,'\u0000','\ufffd')::json AS extra_data,
 (SELECT count(*) FROM provider_work w WHERE w.tenant_id=r.tenant_id AND w.snapshot_id=s.id AND w.parent_settle_pending) AS unsettled
 FROM siblings r JOIN snapshots s ON s.resource_id=r.id LEFT JOIN jobs j ON j.id=s.job_id AND j.tenant_id=r.tenant_id
 WHERE s.started_at>=TIMESTAMP '2026-12-13' AND s.started_at<TIMESTAMP '2026-12-15 14:28'
 AND coalesce(s.completed_at,TIMESTAMP '2026-12-15 14:28')>=TIMESTAMP '2026-12-14 20:00'
) """


def resolve(ids, checks):
    labels = collections.defaultdict(set)

    def add(tag, result):
        rows = result["rows"]
        checks[tag] = (
            result["status"]
            if result["status"] != "ok"
            else "missing"
            if not rows
            else "ambiguous"
            if len(rows) > 1
            else "ok"
        )
        if checks[tag] == "ok":
            sid = rows[0]["id"]
            if i.UUID.fullmatch(sid) and sid not in ids and tag in i.SAFE_TAGS:
                ids[sid] = tag
            else:
                checks[tag] = "ambiguous"

    for prior, tag in [("A3-archive", "A4-archive"), ("C3-chats", "C4-chats")]:
        prev = subset(ids, [prior])
        if prev:
            add(
                tag,
                i.select(
                    i.scope(prev)
                    + """ SELECT s.id FROM pilot p JOIN snapshots s ON s.resource_id=p.resource_id
             WHERE s.id<>p.id AND s.started_at>=p.completed_at AND s.started_at<TIMESTAMP '2026-12-15 14:28'
             AND (s.completed_at IS NULL OR s.completed_at>=TIMESTAMP '2026-12-15 14:27') LIMIT 2""",
                    private=True,
                ),
            )
    chats = subset(ids, CHAT)
    if chats:
        prefix = i.scope(chats) + SIBLINGS
        records = i.select(
            prefix
            + """SELECT r.pilot,r.kind,s.id FROM siblings r JOIN snapshots s ON s.resource_id=r.id
          WHERE s.started_at>=TIMESTAMP '2026-12-13' AND s.started_at<TIMESTAMP '2026-12-15 14:28'
          AND ((r.kind='USER_MAIL' AND s.completed_at>=TIMESTAMP '2026-12-14 20:14' AND s.completed_at<TIMESTAMP '2026-12-14 20:19')
          OR (r.kind='USER_CALENDAR' AND s.completed_at>=TIMESTAMP '2026-12-14 20:30' AND s.completed_at<TIMESTAMP '2026-12-14 20:35'))""",
            private=True,
        )
        for pilot in "ABCDEF":
            for kind in ["USER_MAIL", "USER_CALENDAR"] if pilot == "F" else ["USER_MAIL"]:
                add(
                    pilot + ("-mail" if kind == "USER_MAIL" else "-calendar"),
                    {
                        "status": records["status"],
                        "rows": [r for r in records["rows"] if r["pilot"] == pilot and r["kind"] == kind],
                    },
                )
        sample = i.select(
            prefix
            + """SELECT pilot,md5(coalesce(nullif(display_name,''),external_id)) AS key1,
         md5(coalesce(nullif(display_name,''),id::text)) AS key2 FROM siblings WHERE kind='USER_MAIL'
         UNION ALL SELECT left(tag,1),md5('chat:'||resource_id::text),md5('chat:'||resource_id::text) FROM pilot""",
            private=True,
        )
        checks["log_keys"] = sample["status"]
        for r in sample["rows"]:
            if r["pilot"] in list("ABCDEF"):
                for field in ("key1", "key2"):
                    labels[r[field]].add(r["pilot"])
    return {key: next(iter(v)) for key, v in labels.items() if len(v) == 1}


def aliases(ids, checks):
    assigned = {k: v for k, v in ALIASES.items() if checks.get(v) != "ambiguous"}
    for sid, tag in ids.items():
        prefix = sid[:8]
        if sum(k.startswith(prefix) for k in ids) > 1 or assigned.get(prefix, tag) != tag:
            assigned.pop(prefix, None)
            checks["log prefix " + tag] = "ambiguous"
        else:
            assigned[prefix] = tag
    return assigned


def read(ids, sql):
    if not ids:
        return {"status": "no_match", "rows": []}
    block = i.select(i.scope(ids) + sql)
    if block["status"] in NARROW and len(ids) > 1:
        # Retain successful snapshots when one resource is too expensive.
        results = []
        for sid, tag in ids.items():
            probe = i.select(i.scope({sid: tag}) + sql)
            results.append((tag, probe))
            if sum(p["status"] in NARROW for _, p in results) >= 2:
                break
        return {
            "status": "split_ok"
            if len(results) == len(ids) and all(p["status"] == "ok" for _, p in results)
            else "partial_split",
            "parts": {tag: p["status"] for tag, p in results},
            "rows": [row for _, p in results for row in p["rows"]],
        }
    return block


SNAPS = """SELECT statement_timestamp() AS sampled_utc,p.tag,p.kind,p.status,p.type AS run_type,
  p.started_at,p.completed_at,p.item_count,p.bytes_total,p.requeue_count,p.lease_expires_at,p.overlay_base_id IS NOT NULL AS overlay,
  p.gen IS NOT NULL AS retained_generation,p.info->'archive_terminal_receipt' IS NOT NULL AS published,
  p.info->>'failure_reason' ILIKE '%statement%' AS statement_failure,
  p.info->>'failure_reason' ILIKE '%without progress%' AS idle_failure
  FROM pilot p ORDER BY 2"""


def sample(ids):
    live = subset(ids, LIVE)
    results = {
        "snapshots": read(live, SNAPS),
        "turns": read(live, q.PROVIDER_TURNS),
        "folder_progress": read(subset(live, ARCHIVE), q.FOLDER_PROGRESS),
        "chat_progress": read(subset(live, ["C4-chats"]), q.CHAT_PROGRESS),
    }
    for tag in LIVE[:2]:
        results[tag] = read(subset(live, [tag]), q.ARCHIVE_RECEIPTS)
    return results


def details(ids):
    chats = subset(ids, CHAT)
    gaps = subset(ids, FOLDERS)
    archives = subset(ids, ARCHIVE)
    result = {}
    for key, group, sql in [
        ("snapshots", ids, SNAPS),
        ("jobs", ids, i.CHECKS["jobs"]),
        ("mail_calendar", chats, SIBLINGS + MAIL + q.MAIL_CALENDAR),
        ("archive_retained_failures", gaps, q.ARCHIVE_RETAINED_FAILURES),
        ("archive_gap_examples", gaps, q.ARCHIVE_GAP_EXAMPLES),
        ("folder_rechecks", gaps, q.FOLDER_RECHECKS),
        ("chat_coverage", chats, q.CHAT_COVERAGE),
        ("chat_affected", chats, q.CHAT_AFFECTED),
        ("publication", archives, i.CHECKS["publication"]),
        ("archive_gap_causes", gaps, i.CHECKS["archive_gap_causes"]),
        ("repair", dict(gaps, **archives), i.CHECKS["repair"]),
        ("chat_times", chats, i.CHECKS["chat_times"]),
        ("chat_movement", chats, i.CHECKS["chat_movement"]),
        ("calendar", subset(ids, ["F-calendar"]), i.CHECKS["calendar"]),
        ("job_log", ids, i.CHECKS["job_log"]),
        ("copies", archives, i.CHECKS["copies"]),
        ("receipt_check", archives, i.CHECKS["receipt_check"]),
    ]:
        item = result[key] = read(group, sql)
        if key in ("jobs", "archive_gap_examples", "folder_rechecks") and len(item["rows"]) >= 501:
            item["status"] = "limit_reached"
    return result
