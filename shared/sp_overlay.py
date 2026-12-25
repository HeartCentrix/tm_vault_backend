"""A SharePoint site incremental becomes an OVERLAY of a full base snapshot instead of copying every
unchanged list row forward (same scheme as shared.mail_overlay, docs/mail-overlay-snapshots.md).

During the run a carried list (backup_sharepoint _copy_forward_sp_list_rows) is only noted. At the end
build_sp_overlay copies the prior overlay's own rows of the carried lists; every other row stays in the
base. It hides each base row the full copy would not have held, drops own rows identical to their base
row, and checks the compaction caps; any failure copies the carried lists in full instead.
Railway 2026-11-06: a no-change incremental of 19 sites wrote 5,763 identical list rows.

Library files (item_type FILE) stay sparse: they are not overlay types.
"""
from __future__ import annotations

import asyncio
import os
from typing import Optional

from sqlalchemy import text
from shared.database import _EFFECTIVE_ITEMS
from shared.json_projection import BASE_METADATA_SQL, _metadata_sql
from shared.mail_overlay import _COPY_COLUMNS

SP_OVERLAY_TYPES = ("SHAREPOINT_LIST", "SHAREPOINT_FILE", "SHAREPOINT_FOLDER", "SHAREPOINT_LIST_ITEM")
_TYPES = "('" + "', '".join(SP_OVERLAY_TYPES) + "')"

# The full snapshot an overlay of :prior would sit on: the prior's own base, or the prior itself.
BASE_OF_PRIOR = ("(SELECT COALESCE(t.overlay_base_id, t.id) FROM snapshots s "
                 "JOIN snapshots t ON t.id = COALESCE(s.reuse_chain_root_id, s.id) WHERE s.id = CAST(:prior AS uuid))")

# What :prior shows, each base row checked by its full key. Filtered on metadata, a site looks like one row to
# Postgres, and through snapshot_items_effective() it then read all own rows of the prior for each row of the base.
PRIOR_ROWS = "(" + _EFFECTIVE_ITEMS.format(snapshot="CAST(:prior AS uuid)", fence=" OFFSET 0") + ")"

# The id is a subselect, as in shared.mail_overlay: Postgres has no statistics of an open snapshot. Given its id as a
# value, it takes it for one row and reads all of its rows for each row of the base.
_TARGET = "(SELECT CAST(:tsid AS uuid))"
_OWNED = """EXISTS (SELECT 1 FROM snapshot_items own WHERE own.snapshot_id = """ + _TARGET + """
    AND own.item_type = {a}.item_type AND own.external_id = {a}.external_id OFFSET 0)"""

# The carried rows of the prior, of all lists in one statement: one for each list read the whole prior each time.
_LIST_KEY = "({m}->>'site_id') || ' ' || ({m}->>'list_id')".format(m=_metadata_sql("src.metadata"))
_IS_LIST_ROW = _metadata_sql("src.metadata") + "->>'source' = 'sp_rest'"
_COPY_CARRIED = (
    f"INSERT INTO snapshot_items (id, snapshot_id, {_COPY_COLUMNS}, created_at) SELECT gen_random_uuid(), CAST(:tsid AS uuid), "
    f"{', '.join('src.' + c for c in _COPY_COLUMNS.split(', '))}, now() AT TIME ZONE 'utc' FROM {{rows}} src WHERE {_IS_LIST_ROW} "
    f"AND {_LIST_KEY} = ANY(CAST(:inherited AS text[])) AND (src.external_id = ANY(CAST(:skip AS text[]))) IS NOT TRUE "
    "ON CONFLICT (snapshot_id, external_id, item_type) DO NOTHING")
_ROOT_OF_PRIOR = "(SELECT COALESCE(s.reuse_chain_root_id, s.id) FROM snapshots s WHERE s.id = CAST(:prior AS uuid))"
_OWN_ROWS = f"(SELECT * FROM snapshot_items WHERE snapshot_id = {_ROOT_OF_PRIOR} AND {_ROOT_OF_PRIOR} <> CAST(:base AS uuid))"

# Columns that make an own row the same captured item as its base row.
_SAME = ("parent_external_id", "name", "folder_path", "content_hash", "content_checksum", "content_size",
         "blob_path", "encryption_key_id", "is_deleted", "backend_id")


def sp_overlay_enabled(env=None) -> bool:
    """``SHAREPOINT_OVERLAY_ENABLED`` = 0/false/no/off copies every carried list forward as before."""
    flag = str((os.environ if env is None else env).get("SHAREPOINT_OVERLAY_ENABLED", "") or "").strip().lower()
    return flag not in ("0", "false", "no", "off")


def sp_overlay_plan() -> Optional[dict]:
    """Per-run state the carry fills (prior, base, rows per list, carried lists, rows read again); None = full copy."""
    return {"inherited": set(), "skip": set(), "lock": asyncio.Lock()} if sp_overlay_enabled() else None


async def note_carried(session_scope, plan, prior, site_id, list_id, skip) -> Optional[int]:
    """Note a carried list for the end of the run and return how many of its rows are carried, or None if ``prior`` is
    not the plan's. The first list of the run reads how many rows each list of the prior has, for all of them."""
    async with plan["lock"]:
        if "prior" not in plan:
            async with session_scope() as session:
                base = await session.scalar(text(f"SELECT {BASE_OF_PRIOR}"), {"prior": str(prior)})
                rows = (await session.execute(text(
                    f"SELECT {_LIST_KEY}, count(*) FROM {PRIOR_ROWS} src WHERE {_IS_LIST_ROW} GROUP BY 1"), {"prior": str(prior)})).all()
            if base is None:
                return None
            plan.update(prior=str(prior), base=str(base), rows=dict(map(tuple, rows)))
    if plan["prior"] != str(prior):
        return None
    plan["inherited"].add(f"{site_id} {list_id}")
    plan["skip"].update(skip)
    return max(0, plan["rows"].get(f"{site_id} {list_id}", 0) - len(set(skip)))


async def copy_carried_lists(session_scope, target_snapshot_id, plan) -> None:
    """The full copy: every row the prior shows of the carried lists, except those read again."""
    async with session_scope() as session:
        await session.execute(text(_COPY_CARRIED.format(rows=PRIOR_ROWS)), {
            "tsid": str(target_snapshot_id), "prior": plan["prior"], "inherited": sorted(plan["inherited"]), "skip": sorted(plan["skip"])})
        await session.commit()


def _env_float(name, default):
    try:
        return float(os.environ.get(name) or default)
    except ValueError:
        return default


async def build_sp_overlay(session, *, target_snapshot_id, prior, base, inherited, skip):
    """Make ``target_snapshot_id`` an overlay of ``base``. ``inherited`` = {"site list"} carried from
    ``prior`` except the ``skip`` row ids. Returns ``(result, reason)``; never commits (the caller
    commits a result and rolls back a None)."""
    p = {"tsid": str(target_snapshot_id), "prior": str(prior), "base": str(base),
         "inherited": sorted(inherited), "skip": sorted(skip)}
    target = (await session.execute(text(
        "SELECT created_at FROM snapshots WHERE id = CAST(:tsid AS uuid) AND status = 'IN_PROGRESS' "
        "AND reuse_of_snapshot_id IS NULL AND (overlay_base_id IS NULL OR overlay_base_id = CAST(:base AS uuid)) "
        "AND extra_data->>'cancelled_at' IS NULL FOR NO KEY UPDATE"), p)).first()
    if target is None:
        return None, "target is not an in-progress snapshot of this base"
    if str(await session.scalar(text(f"SELECT {BASE_OF_PRIOR}"), p)) != p["base"]:
        return None, f"prior {prior} no longer sits on base {base}"
    # KEY SHARE: retention's DELETE of the base waits for this transaction, then sees the dependent.
    base_row = (await session.execute(text(
        "SELECT created_at FROM snapshots WHERE id = CAST(:base AS uuid) AND status IN ('COMPLETED', 'PARTIAL') "
        "AND extra_data->>'cancelled_at' IS NULL FOR KEY SHARE"), p)).first()
    if base_row is None:
        return None, f"base {base} is not a restorable snapshot"
    max_age = _env_float("SHAREPOINT_OVERLAY_MAX_AGE_DAYS", 7.0)
    if (target.created_at - base_row.created_at).total_seconds() > max_age * 86400:
        return None, f"base {base} is older than {max_age:g} days (compaction)"

    await session.execute(text("UPDATE snapshots SET overlay_base_id = CAST(:base AS uuid) "
                               "WHERE id = CAST(:tsid AS uuid)"), p)
    # A retried run of the same snapshot recomputes what it hides.
    await session.execute(text("DELETE FROM snapshot_overlay_removals WHERE snapshot_id = CAST(:tsid AS uuid)"), p)
    await session.execute(text(_COPY_CARRIED.format(rows=_OWN_ROWS)), p)
    # Hide every base row the full copy would not hold: it holds this run's own rows plus, of a carried
    # list, the prior's rows not read again (_copy_forward_sp_list_rows).
    await session.execute(text(
        "INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id) "
        "SELECT CAST(:tsid AS uuid), b.item_type, b.external_id FROM snapshot_items b "
        f"WHERE b.snapshot_id = CAST(:base AS uuid) AND b.item_type IN {_TYPES} AND NOT " + _OWNED.format(a="b") +
        f" AND NOT ({BASE_METADATA_SQL}->>'source' = 'sp_rest'"
        f"          AND (COALESCE({BASE_METADATA_SQL}->>'site_id', '') || ' ' || COALESCE({BASE_METADATA_SQL}->>'list_id', ''))"
        "              = ANY(CAST(:inherited AS text[]))"
        # IS NOT TRUE, not NOT: Postgres 14 compares with each id of a NOT ... ANY list in turn.
        "          AND (b.external_id = ANY(CAST(:skip AS text[]))) IS NOT TRUE"
        f"          AND EXISTS (SELECT 1 FROM {PRIOR_ROWS} e WHERE e.id = b.id OFFSET 0))"
        " ON CONFLICT DO NOTHING"), p)
    # An own row identical to its base row adds nothing: the base row shows through (no removal above).
    same = " AND ".join(f"o.{c} IS NOT DISTINCT FROM b.{c}" for c in _SAME)
    await session.execute(text(
        "DELETE FROM snapshot_items o USING snapshot_items b "
        f"WHERE o.snapshot_id = {_TARGET} AND o.item_type IN {_TYPES} "
        "AND b.snapshot_id = CAST(:base AS uuid) AND b.item_type = o.item_type AND b.external_id = o.external_id "
        # Never compare lossy projections for deduplication. Prefer retaining
        # an extra row if the JSON spelling differs and jsonb cannot read it.
        f"AND {same} AND CASE WHEN strpos(o.metadata::text, chr(92)||'u0000') > 0 "
        "OR strpos(b.metadata::text, chr(92)||'u0000') > 0 "
        "THEN o.metadata::text IS NOT DISTINCT FROM b.metadata::text "
        "ELSE o.metadata::jsonb IS NOT DISTINCT FROM b.metadata::jsonb END"), p)

    sizes = (await session.execute(text(
        f"SELECT (SELECT count(*) FROM snapshot_items WHERE snapshot_id = CAST(:tsid AS uuid) AND item_type IN {_TYPES}) AS own, "
        "       (SELECT count(*) FROM snapshot_overlay_removals WHERE snapshot_id = CAST(:tsid AS uuid)) AS removed, "
        f"      (SELECT count(*) FROM snapshot_items WHERE snapshot_id = CAST(:base AS uuid) AND item_type IN {_TYPES}) AS base_rows"),
        p)).one()
    ratio = _env_float("SHAREPOINT_OVERLAY_MAX_RATIO", 0.25)
    if sizes.own + sizes.removed > ratio * sizes.base_rows:
        return None, (f"{sizes.own} own + {sizes.removed} removed rows exceed {ratio:g} x "
                      f"{sizes.base_rows} base rows (compaction)")
    await session.execute(text(
        "UPDATE snapshots SET extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) || jsonb_build_object("
        "'sp_overlay_base', CAST(:base AS text), 'overlay_prior', CAST(:prior AS text)))::json "
        "WHERE id = CAST(:tsid AS uuid)"), p)
    return {"own": sizes.own, "removed": sizes.removed, "base_rows": sizes.base_rows, "base": p["base"]}, "overlay"


async def try_sp_overlay(session_scope, target_snapshot_id, plan) -> Optional[dict]:
    """Build the overlay in one transaction; None (after logging why) means the caller copies the
    carried lists in full. An error never fails the backup, it only costs the full copy."""
    try:
        async with session_scope() as session:
            result, reason = await build_sp_overlay(
                session, target_snapshot_id=target_snapshot_id, prior=plan["prior"], base=plan["base"],
                inherited=plan["inherited"], skip=plan["skip"])
            if result is None:
                await session.rollback()
            else:
                await session.commit()
    except Exception as exc:
        result, reason = None, f"overlay build failed: {type(exc).__name__}: {exc}"
    if result is None:
        print(f"[SP-OVERLAY] full copy into snapshot {target_snapshot_id} — {reason}")
    else:
        print(f"[SP-OVERLAY] snapshot {target_snapshot_id} overlays base {result['base']} — {result['own']} own rows, "
              f"{result['removed']} removed, {result['base_rows']} base rows inherited")
    return result
