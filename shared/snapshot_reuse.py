"""Snapshot-reuse chain helpers.

A "reuse" snapshot owns zero ``snapshot_items`` rows; it points (via
``reuse_of_snapshot_id``) at the immediately-prior stable snapshot of
the same resource, and (via ``reuse_chain_root_id``) at the terminal
full snapshot whose rows actually represent the inventory.

Every reader of ``snapshot_items`` must resolve through
``resolve_snapshot_items_target`` before issuing the query, so the
chain is transparent to callers. For pre-deploy snapshots and every
full (non-reuse) snapshot, both columns are NULL and the resolver
returns ``snapshot_id`` unchanged — behaviour is identical to today.

Design: docs/superpowers/specs/2026-05-15-snapshot-reuse-pointer-design.md
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Optional, Union

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


UUIDLike = Union[str, uuid.UUID]


class SnapshotNotFound(Exception):
    """Raised when a resolver is asked about a snapshot id that no
    longer exists. Callers should surface 404 to the operator rather
    than silently returning an empty row set — empty inventories are a
    legitimate state for first backups, so distinguishing missing from
    empty is load-bearing for the Recovery UI."""


@dataclass(frozen=True)
class SnapshotReuseInfo:
    """Resolver result. ``target_id`` is what the caller should query
    against ``snapshot_items`` (and any other per-snapshot detail
    tables that own rows for the inventory). ``is_reuse`` lets the
    caller distinguish "this snapshot wrote its own rows" from "this
    snapshot reuses an ancestor's rows" for log lines / metrics.
    """
    target_id: uuid.UUID
    is_reuse: bool
    chain_depth: int  # 0 for a full snapshot, ≥1 for a reuse


async def resolve_snapshot_items_target(
    session: AsyncSession,
    snapshot_id: UUIDLike,
) -> SnapshotReuseInfo:
    """Return the snapshot id whose ``snapshot_items`` rows represent
    the inventory for ``snapshot_id``.

    Implementation: one indexed PK lookup. The chain root id is
    denormalised (``reuse_chain_root_id``) so this is *not* a recursive
    walk. Full snapshots have NULL ``reuse_chain_root_id`` and resolve
    to themselves.

    Raises ``SnapshotNotFound`` if the row doesn't exist. Callers that
    legitimately query stale ids (e.g. just-cancelled snapshots) must
    catch and translate.
    """
    sid = _coerce_uuid(snapshot_id)
    row = (await session.execute(text("""
        SELECT id,
               reuse_of_snapshot_id,
               reuse_chain_root_id
          FROM snapshots
         WHERE id = :sid
    """), {"sid": str(sid)})).first()
    if row is None:
        raise SnapshotNotFound(str(sid))
    if row.reuse_chain_root_id is None:
        return SnapshotReuseInfo(
            target_id=_coerce_uuid(row.id),
            is_reuse=False,
            chain_depth=0,
        )
    # The chain_depth field is informational; we only need a single
    # extra row read to compute it for log/telemetry contexts that
    # care, so query when asked. Most read sites won't inspect it.
    depth = await _measure_chain_depth(session, sid)
    return SnapshotReuseInfo(
        target_id=_coerce_uuid(row.reuse_chain_root_id),
        is_reuse=True,
        chain_depth=depth,
    )


async def resolve_many(
    session: AsyncSession,
    snapshot_ids: list[UUIDLike],
) -> dict[uuid.UUID, uuid.UUID]:
    """Bulk variant: returns ``{snapshot_id: target_id}`` for every
    input id. One query for the lot — used by the Recovery grid + the
    Activity per-resource panel which already fan out across N
    snapshots. Missing ids are silently dropped from the result; the
    caller is expected to compare keys against its input set when that
    distinction matters.
    """
    if not snapshot_ids:
        return {}
    ids_str = [str(_coerce_uuid(s)) for s in snapshot_ids]
    rows = (await session.execute(text("""
        SELECT id,
               COALESCE(reuse_chain_root_id, id) AS target_id
          FROM snapshots
         WHERE id = ANY(CAST(:sids AS UUID[]))
    """), {"sids": ids_str})).all()
    return {
        _coerce_uuid(r.id): _coerce_uuid(r.target_id)
        for r in rows
    }


async def _measure_chain_depth(
    session: AsyncSession,
    snapshot_id: uuid.UUID,
) -> int:
    """Recursive CTE over the reuse chain. Bounded by
    ``SNAPSHOT_REUSE_MAX_CHAIN_DEPTH`` (set by the settle path so a
    runaway chain can never form); we still cap at 1024 here so a
    misconfigured deployment can't hang a read.
    """
    row = (await session.execute(text("""
        WITH RECURSIVE chain AS (
            SELECT id, reuse_of_snapshot_id, 0 AS depth
              FROM snapshots
             WHERE id = :sid
            UNION ALL
            SELECT s.id, s.reuse_of_snapshot_id, c.depth + 1
              FROM snapshots s
              JOIN chain c ON s.id = c.reuse_of_snapshot_id
             WHERE c.depth < 1024
        )
        SELECT MAX(depth) AS depth FROM chain
    """), {"sid": str(snapshot_id)})).first()
    return int(row.depth or 0) if row else 0


def _coerce_uuid(value: UUIDLike) -> uuid.UUID:
    if isinstance(value, uuid.UUID):
        return value
    return uuid.UUID(str(value))


async def chat_rows(session: AsyncSession, snapshot_ids, chat_id=None):
    """``(entity, scope)`` for reading the snapshot_items rows of ``snapshot_ids`` (already resolved to
    the snapshots that hold rows). Full snapshots: ``(SnapshotItem, snapshot_id IN ids)``, today's plan.
    When any is an overlay: an aliased SnapshotItem over snapshot_items_effective(), every row labelled
    with the snapshot it was asked for (a chat overlay's inherited chats are its base's rows, which
    readers matching rows to snapshot_chat_inventories or to the requested scope must see as its own).
    Read only: rows of the alias are never flushed (populate_existing keeps labels per query).
    ``chat_id`` (overlays only) limits every branch of the effective set to that chat's version ids, so a
    one-chat page probes ix_snapshot_items_chat_version_id (the index the plain path's version join
    uses) instead of scanning and anti-joining the whole effective chat set. Callers still filter the
    chat themselves; full snapshots ignore it."""
    from sqlalchemy import any_, bindparam, literal, select, union_all
    from sqlalchemy.dialects.postgresql import ARRAY, UUID as PGUUID
    from sqlalchemy.orm import aliased
    from shared.models import SnapshotItem
    ids = [_coerce_uuid(s) for s in snapshot_ids]
    overlays = set((await session.execute(text(
        "SELECT s.id FROM snapshots s JOIN snapshots t ON t.id = COALESCE(s.reuse_chain_root_id, s.id) "
        "WHERE s.id = ANY(CAST(:ids AS uuid[])) AND t.overlay_base_id IS NOT NULL"),
        {"ids": [str(i) for i in ids]})).scalars().all()) if ids else set()
    if not overlays:
        return SnapshotItem, SnapshotItem.snapshot_id.in_(ids)
    versions = None
    if chat_id is not None:
        # A literal array (not a subquery) so the planner pushes it into each UNION ALL branch.
        versions = list((await session.execute(text(
            "SELECT v.id FROM chat_item_versions v WHERE v.chat_id = :c AND v.tenant_id IN ("
            "SELECT r.tenant_id FROM snapshots s JOIN resources r ON r.id = s.resource_id "
            "WHERE s.id = ANY(CAST(:ids AS uuid[])))"),
            {"c": chat_id, "ids": [str(i) for i in ids]})).scalars().all())
    columns = [c for c in SnapshotItem.__table__.columns]
    parts = []
    for sid in ids:
        source = func_effective(sid)
        part = select(*[(literal(sid, PGUUID(as_uuid=True)) if c.name == "snapshot_id" else source.c[c.name]).label(c.name)
                        for c in columns])
        if versions is not None:
            part = part.where(source.c.chat_version_id == any_(
                bindparam(None, versions, type_=ARRAY(PGUUID(as_uuid=True)))))
        parts.append(part)
    rows = (union_all(*parts) if len(parts) > 1 else parts[0]).subquery()   # anonymous: two chat_rows entities may share a statement
    entity = aliased(SnapshotItem, rows, adapt_on_names=True)
    return entity, entity.snapshot_id.in_(ids)


def func_effective(snapshot_id):
    from sqlalchemy import column, func
    from shared.models import SnapshotItem
    # Typed columns: readers apply JSON operators (extra_data["chat_id"]) to the alias.
    return func.snapshot_items_effective(snapshot_id).table_valued(
        *[column(c.name, c.type) for c in SnapshotItem.__table__.columns]).alias()


__all__ = [
    "SnapshotReuseInfo",
    "SnapshotNotFound",
    "resolve_snapshot_items_target",
    "resolve_many",
    "items_scope",
    "items_scope_any",
    "item_in_snapshot",
    "chat_rows",
]


async def items_scope(session: AsyncSession, snapshot_id: UUIDLike):
    """WHERE clause on ``SnapshotItem`` selecting ``snapshot_id``'s inventory. A full snapshot (or a
    pointer to one) keeps today's ``snapshot_id = target`` plan; an overlay, or a pointer to one,
    selects ``snapshot_items_effective`` (base + own rows, docs/mail-overlay-snapshots.md).
    Raises ``SnapshotNotFound``."""
    from sqlalchemy import func, select
    from shared.models import SnapshotItem
    sid = _coerce_uuid(snapshot_id)
    row = (await session.execute(text("""
        SELECT t.id AS target_id, t.overlay_base_id
          FROM snapshots s JOIN snapshots t ON t.id = COALESCE(s.reuse_chain_root_id, s.id)
         WHERE s.id = :sid
    """), {"sid": str(sid)})).first()
    if row is None:
        raise SnapshotNotFound(str(sid))
    target = _coerce_uuid(row.target_id)
    if row.overlay_base_id is None:
        return SnapshotItem.snapshot_id == target
    effective = func.snapshot_items_effective(target).table_valued("id")
    return SnapshotItem.id.in_(select(effective.c.id))


async def inventory_totals(session: AsyncSession, snapshot_id: UUIDLike, child_types) -> tuple:
    """(item count without ``child_types``, bytes) of ``snapshot_id``'s inventory. A pointer has its
    root's totals (``point_at`` copies them; a full or overlay root stamped them from this same count at
    its own finalize, and retention restates them when it re-homes rows): counting the root's rows again
    cost O(history) on a run that changed nothing. Anything else is counted; an unknown id counts its own rows."""
    from sqlalchemy import func, select
    from shared.models import SnapshotItem
    sid = _coerce_uuid(snapshot_id)
    root = (await session.execute(text(
        "SELECT t.item_count, t.bytes_total FROM snapshots s JOIN snapshots t ON t.id = s.reuse_chain_root_id "
        "WHERE s.id = :sid"), {"sid": str(sid)})).first()
    if root is not None:
        return int(root[0] or 0), int(root[1] or 0)
    overlay = await session.scalar(text("SELECT overlay_base_id FROM snapshots WHERE id = :sid AND extra_data->>'mail_overlay_base' IS NOT NULL"),
                                   {"sid": str(sid)})
    if overlay is not None:
        from shared.mail_overlay import mail_totals
        return await mail_totals(session, sid, overlay, child_types)
    try:
        scope = await items_scope(session, sid)
    except SnapshotNotFound:
        scope = SnapshotItem.snapshot_id == sid
    row = (await session.execute(select(
        func.count(SnapshotItem.id).filter(~SnapshotItem.item_type.in_(child_types)),
        func.coalesce(func.sum(SnapshotItem.content_size), 0)).where(scope))).one()
    return int(row[0] or 0), int(row[1] or 0)


async def items_scope_any(session: AsyncSession, snapshot_ids):
    """``items_scope`` OR-ed over several snapshots; an unknown id selects nothing."""
    from sqlalchemy import false, or_
    scopes = []
    for sid in snapshot_ids:
        try:
            scopes.append(await items_scope(session, sid))
        except (SnapshotNotFound, ValueError, TypeError, AttributeError):
            continue
    return or_(*scopes) if scopes else false()


async def item_in_snapshot(session: AsyncSession, item_id: UUIDLike, snapshot_id: UUIDLike) -> bool:
    """True when the row ``item_id`` is part of ``snapshot_id``'s inventory - its own row, the
    row of the full snapshot a pointer names, or a base row an overlay inherits."""
    try:
        iid, sid = _coerce_uuid(item_id), _coerce_uuid(snapshot_id)
    except (ValueError, TypeError, AttributeError):
        return False
    return bool(await session.scalar(text(
        "SELECT EXISTS (SELECT 1 FROM snapshot_items_effective(CAST(:sid AS uuid)) e WHERE e.id = CAST(:iid AS uuid))"),
        {"sid": str(sid), "iid": str(iid)}))


# Recovery browse's cross-resource swap (snapshot-service _swap_resource): a tab of these types opened on
# a point of ANOTHER of the user's resources (the ENTRA_USER parent or a Tier-2 sibling) reads the user's
# Tier-2 child of the type instead, every run of it, no time cap. Keys = the item types each browse
# endpoint lists (mail + its attachments, archive, OneDrive, calendar, contacts).
BROWSE_CHILD_TYPE = {
    "EMAIL": "USER_MAIL", "EMAIL_ATTACHMENT": "USER_MAIL", "ARCHIVE_ITEM": "USER_ARCHIVE",
    "FILE": "USER_ONEDRIVE", "ONEDRIVE_FILE": "USER_ONEDRIVE", "FILE_VERSION": "USER_ONEDRIVE",
    "CALENDAR_EVENT": "USER_CALENDAR", "USER_CONTACT": "USER_CONTACTS", "CONTACT": "USER_CONTACTS",
}


async def _browse_resource(session: AsyncSession, sid: uuid.UUID, item_type: str):
    """(resource id, swapped) Recovery browse reads ``item_type`` from at point ``sid``, or None for an
    unknown point. Mirrors snapshot-service _swap_resource; same tenant only."""
    x = (await session.execute(text(
        "SELECT r.id, r.type::text AS type, r.parent_resource_id, r.tenant_id FROM snapshots x "
        "JOIN resources r ON r.id = x.resource_id WHERE x.id = :s"), {"s": str(sid)})).first()
    if x is None:
        return None
    child = BROWSE_CHILD_TYPE.get(item_type)
    parent = x.id if x.type == "ENTRA_USER" else x.parent_resource_id
    if child is None or x.type == child or parent is None:
        return x.id, False
    sibling = (await session.execute(text(
        "SELECT id FROM resources WHERE parent_resource_id = :p AND type::text = :t AND tenant_id = :tn"),
        {"p": str(parent), "t": child, "tn": str(x.tenant_id)})).scalars().all()
    return (sibling[0], True) if len(sibling) == 1 else (x.id, False)


async def item_in_point_union(session: AsyncSession, item_id: UUIDLike, snapshot_id: UUIDLike) -> bool:
    """True when Recovery's browse of restore point ``snapshot_id`` shows the row ``item_id``: the newest
    live row of its item (newest-wins as _paged_latest_items) in the point's rows - the anchor read for
    the mail / archive families (restore_point), otherwise the union of the same resource's settled
    snapshots up to the point (an unchanged item of an incremental point lives in an earlier snapshot).
    A point of another of the user's resources reads the user's Tier-2 child of the item's type, every
    run (BROWSE_CHILD_TYPE, as browse swaps). Any other resource, a later run of the same resource, an
    edited, removed or deleted item: False. Chats keep the exact snapshot (their browse reads the
    captured inventory, not a union)."""
    try:
        iid, sid = _coerce_uuid(item_id), _coerce_uuid(snapshot_id)
    except (ValueError, TypeError, AttributeError):
        return False
    item = (await session.execute(text("SELECT item_type, external_id FROM snapshot_items WHERE id = :i"),
                                  {"i": str(iid)})).first()
    if item is None or item.item_type in CHAT_FAMILY_TYPES + ("CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"):
        return False
    browse = await _browse_resource(session, sid, item.item_type)
    if browse is None:
        return False
    rid, swap = browse
    params = {"iid": str(iid), "sid": str(sid), "ty": item.item_type, "ext": item.external_id,
              "rid": str(rid), "swap": swap}
    point = await restore_point(session, sid, [item.item_type], resource_id=rid)
    if point is not None:
        source = point_rows_sql(point, other=False)
        params.update(point_params(point))
    else:
        # A swap reads every settled run of the child, no cap (_resolve_sibling_snapshot_ids).
        source = ("SELECT u.* FROM snapshots x JOIN snapshots n ON n.resource_id = CAST(:rid AS uuid) "
                  "AND (CAST(:swap AS boolean) OR n.created_at <= x.created_at) "
                  "AND (n.id = x.id OR n.status NOT IN ('FAILED', 'PENDING_DELETION')) "
                  "JOIN snapshot_items u ON u.snapshot_id = n.id WHERE x.id = CAST(:sid AS uuid)")
    return bool(await session.scalar(text(
        # An overlay at or before the point that hid the item (snapshot_overlay_removals) removed it.
        f"SELECT r.id = CAST(:iid AS uuid) AND r.is_deleted IS NOT TRUE AND NOT EXISTS (SELECT 1 "
        "FROM snapshot_overlay_removals o JOIN snapshots n ON n.id = o.snapshot_id "
        "JOIN snapshots x ON x.id = CAST(:sid AS uuid) JOIN snapshots s ON s.id = r.snapshot_id "
        "WHERE o.item_type = r.item_type AND o.external_id = r.external_id "
        "AND n.resource_id = CAST(:rid AS uuid) "
        "AND n.created_at > s.created_at AND (CAST(:swap AS boolean) OR n.created_at <= x.created_at) "
        "AND n.status NOT IN ('FAILED', 'PENDING_DELETION')) "
        f"FROM ({source}) r "
        "WHERE r.item_type = :ty AND r.external_id = :ext ORDER BY r.created_at DESC, r.id DESC LIMIT 1"), params))


async def items_snapshot_id(session: AsyncSession, snapshot_id: UUIDLike) -> uuid.UUID:
    """``resolve_snapshot_items_target(...).target_id``, or the id itself when the snapshot row is
    gone (callers keep their own not-found handling)."""
    try:
        return (await resolve_snapshot_items_target(session, snapshot_id)).target_id
    except SnapshotNotFound:
        return _coerce_uuid(snapshot_id)


async def point_at(session: AsyncSession, *, target_snapshot_id: UUIDLike, prior_snapshot_id: UUIDLike,
                   marker: str) -> bool:
    """Make ``target`` a reuse snapshot of the full snapshot ``prior``: no rows of its own, the prior's
    totals, nothing new; ``extra_data[marker]`` names the prior. False, with nothing written, when the
    target already owns rows or points elsewhere. The validation trigger requires ``prior`` to be a
    COMPLETED full snapshot of the same resource, started earlier. The pointer inherits the prior's
    Recovery anchor stamp when that stamp is valid (same inventory, nothing new)."""
    row = (await session.execute(text("""
        UPDATE snapshots t SET reuse_of_snapshot_id = p.id, reuse_chain_root_id = p.id,
            item_count = p.item_count, bytes_total = p.bytes_total, new_item_count = 0, bytes_added = 0,
            inventory_stamp = CASE WHEN CAST(:stamp AS boolean) AND """ + inherit_sql("t", "p") + """ THEN 1
                                   ELSE t.inventory_stamp END,
            extra_data = (COALESCE(t.extra_data::jsonb, '{}'::jsonb) || jsonb_build_object(CAST(:marker AS text), p.id::text))::json
        FROM snapshots p
        WHERE t.id = CAST(:target AS UUID) AND p.id = CAST(:prior AS UUID) AND t.reuse_of_snapshot_id IS NULL
          AND NOT EXISTS (SELECT 1 FROM snapshot_items WHERE snapshot_id = t.id)
        RETURNING t.id"""), {"target": str(target_snapshot_id), "prior": str(prior_snapshot_id), "marker": marker,
                             "stamp": inventory_stamp_enabled()})).first()
    return row is not None


async def resolve_snapshot_ids(session: AsyncSession, snapshot_ids) -> list:
    """Each id mapped to the snapshot whose rows it reads (itself, or the full snapshot a reuse snapshot
    names), order kept; unknown or non-UUID ids are kept as given."""
    def parsed(value):
        try:
            return _coerce_uuid(value)
        except (ValueError, TypeError, AttributeError):
            return None
    values = list(snapshot_ids)
    ids = [parsed(value) for value in values]
    known = [str(i) for i in ids if i is not None]
    rows = dict((await session.execute(text(
        "SELECT id, COALESCE(reuse_chain_root_id, id) FROM snapshots WHERE id = ANY(CAST(:ids AS uuid[]))"),
        {"ids": known})).all()) if known else {}
    return [value if i is None else _coerce_uuid(rows.get(i, i)) for value, i in zip(values, ids)]


# ── Recovery anchors (docs: P4 "anchor + tail") ─────────────────────────────────────────────────
#
# snapshots.inventory_stamp says a restore point's own inventory (snapshot_items_effective) holds
# every mail / archive item today's sibling union shows at it, except items a run at or before it saw
# deleted. 1 = inherited from a stamped prior the step copied / overlaid / pointed at, or a first run;
# 2 = a complete enumeration (valid only if the run ends COMPLETED). Stamps are advisory: a missing or
# invalid stamp only makes a read fall back to an older anchor plus the points after it, or to the union.

FAMILY_TYPES = {"mail": ("EMAIL", "EMAIL_ATTACHMENT"), "archive": ("ARCHIVE_ITEM", "ARCHIVE_ATTACHMENT")}
CHAT_FAMILY_TYPES = ("TEAMS_CHAT_MESSAGE", "TEAMS_MESSAGE", "TEAMS_MESSAGE_REPLY")


def anchor_families(env=None) -> set:
    """Families Recovery reads through an anchor: ``RECOVERY_ANCHOR_FAMILIES`` (comma list of mail,
    archive, chat; default all three). Empty = today's union in every reader (rollback switch)."""
    import os
    raw = (os.environ if env is None else env).get("RECOVERY_ANCHOR_FAMILIES", "mail,archive,chat")
    return {t.strip().lower() for t in str(raw).split(",") if t.strip()}


def anchor_item_types(env=None) -> set:
    return {t for name in anchor_families(env) for t in FAMILY_TYPES.get(name, ())}


def inventory_stamp_enabled(env=None) -> bool:
    """``INVENTORY_STAMP_ENABLED`` = 0/false/no/off writes no new stamps (reads still honour old ones)."""
    import os
    flag = str((os.environ if env is None else env).get("INVENTORY_STAMP_ENABLED", "") or "").strip().lower()
    return flag not in ("0", "false", "no", "off")


def _flag(alias, key):
    return f"COALESCE({alias}.extra_data->>'{key}', 'false') <> 'true'"


def usable_sql(a: str) -> str:
    """A settled restore point no prior lookup skips."""
    return (f"({a}.status IN ('COMPLETED', 'PARTIAL') AND {a}.extra_data->>'cancelled_at' IS NULL AND "
            + " AND ".join(_flag(a, k) for k in ("skipped_concurrent", "copy_required_failed",
                                                  "mail_carry_forward_failed", "mail_carry_forward_pending",
                                                  "mail_delta_only")) + ")")


def valid_stamp_sql(a: str) -> str:
    """A stamp a later run may inherit from (VALID_W)."""
    return (f"({usable_sql(a)} AND ({a}.inventory_stamp = 1 OR "
            f"({a}.inventory_stamp = 2 AND {a}.status = 'COMPLETED')))")


def inherit_sql(t: str, p: str) -> str:
    """``t`` may inherit ``p``'s stamp: ``p`` is valid and no delta-only or carry-pending point sits between
    them (its rows are in the union but in neither inventory: the carry skipped it as a prior)."""
    return (f"({valid_stamp_sql(p)} AND NOT EXISTS (SELECT 1 FROM snapshots m WHERE m.resource_id = {p}.resource_id "
            f"AND m.created_at > {p}.created_at AND m.created_at < {t}.created_at "
            f"AND m.status NOT IN ('FAILED', 'PENDING_DELETION') "
            f"AND (NOT {_flag('m', 'mail_delta_only')} OR NOT {_flag('m', 'mail_carry_forward_pending')})))")


async def _stamp(session, sql, params, what):
    """One UPDATE in the caller's transaction, under a savepoint: a failed stamp is logged and only
    costs a slower read later, never the backup."""
    if not inventory_stamp_enabled():
        return
    try:
        async with session.begin_nested():
            await session.execute(text(sql), params)
    except Exception as exc:
        import logging
        logging.getLogger(__name__).warning("inventory stamp (%s) not written: %s: %s", what, type(exc).__name__, exc)


async def stamp_from_prior(session, target_snapshot_id, prior_snapshot_id) -> None:
    """``target`` inherits a stamp from the exact prior its copy / overlay read, if that prior is valid."""
    if not target_snapshot_id or not prior_snapshot_id:
        return
    await _stamp(session, "UPDATE snapshots t SET inventory_stamp = 1 FROM snapshots p "
                 "WHERE t.id = CAST(:t AS uuid) AND p.id = CAST(:p AS uuid) AND p.resource_id = t.resource_id "
                 "AND " + inherit_sql("t", "p"),
                 {"t": str(target_snapshot_id), "p": str(prior_snapshot_id)}, "inherit")


# Nothing earlier the union would read: the run is trivially its own union.
_FIRST_RUN = ("NOT EXISTS (SELECT 1 FROM snapshots e WHERE e.resource_id = t.resource_id AND e.id <> t.id "
              "AND e.created_at <= t.created_at AND e.status NOT IN ('FAILED', 'PENDING_DELETION'))")


async def stamp_origin(session, target_snapshot_id, *, complete: bool) -> None:
    """Where a run enumerated without carrying: 1 for a resource's first run, 2 when ``complete`` (every
    planned folder drained and persisted / a complete census), otherwise nothing."""
    await _stamp(session, f"UPDATE snapshots t SET inventory_stamp = CASE WHEN {_FIRST_RUN} THEN 1 ELSE 2 END "
                 f"WHERE t.id = CAST(:t AS uuid) AND (CAST(:complete AS boolean) OR {_FIRST_RUN})",
                 {"t": str(target_snapshot_id), "complete": bool(complete)}, "origin")


@dataclass(frozen=True)
class RestorePoint:
    """Read restore point X as ``effective(anchor)`` for the family types plus the raw rows of ``tail``
    (the points after the anchor, up to X), both limited to ``fam``."""
    anchor: uuid.UUID
    tail: tuple
    fam: tuple
    resource_id: uuid.UUID


async def restore_point(session, snapshot_id, item_types=None, *, resource_id=None) -> Optional[RestorePoint]:
    """The anchor read of ``snapshot_id`` for the family types among ``item_types`` (None = every type),
    or None: the caller runs today's union. ``resource_id`` other than the snapshot's own is the
    Recovery cross-resource swap (no time cap, as the union)."""
    fam = anchor_item_types()
    fam = sorted(fam if item_types is None else fam & set(item_types))
    if not fam:
        return None
    try:
        sid = _coerce_uuid(snapshot_id)
    except (ValueError, TypeError, AttributeError):
        return None
    x = (await session.execute(text(
        "SELECT id, resource_id, created_at, status::text AS status FROM snapshots WHERE id = :s"),
        {"s": str(sid)})).first()
    if x is None:
        return None
    rid = _coerce_uuid(resource_id) if resource_id is not None else x.resource_id
    swap = rid != x.resource_id
    cap = "" if swap else "AND s.created_at <= :cap "
    params = {"rid": str(rid), "cap": x.created_at}
    # Newest valid stamped point at or before X, newest-first on ix_snapshots_inventory_stamp (literal
    # predicate). A secondary-tier gap or a pointer whose root stopped being usable is never an anchor.
    anchor = (await session.execute(text(
        "SELECT s.id, s.created_at FROM snapshots s LEFT JOIN snapshots r ON r.id = s.reuse_chain_root_id "
        "WHERE s.resource_id = :rid AND s.inventory_stamp IS NOT NULL " + cap
        + "AND " + valid_stamp_sql("s") + " AND " + _flag("s", "mail_secondary_gap")
        + " AND (s.reuse_chain_root_id IS NULL OR " + usable_sql("r") + ") "
        "ORDER BY s.created_at DESC, s.id DESC LIMIT 1"), params)).first()
    if anchor is None:
        return None
    params.update(a=str(anchor.id), a_at=anchor.created_at)
    tail = list((await session.execute(text(
        "SELECT s.id FROM snapshots s WHERE s.resource_id = :rid AND s.created_at >= :a_at "
        "AND s.id <> CAST(:a AS uuid) " + cap + "AND s.status NOT IN ('FAILED', 'PENDING_DELETION') "
        "ORDER BY s.created_at, s.id"), params)).scalars().all())
    # As the union: an explicitly requested FAILED X stays viewable.
    if not swap and x.status == "FAILED" and x.id != anchor.id:
        tail.append(x.id)
    if len(tail) > 50:
        import logging
        logging.getLogger(__name__).info("restore point %s: anchor %s + %d tail points", sid, anchor.id, len(tail))
    return RestorePoint(anchor=anchor.id, tail=tuple(tail), fam=tuple(fam), resource_id=rid)


def point_rows_sql(point: RestorePoint, *, other: bool) -> str:
    """Rows of restore point ``point`` (alias-free SELECT over snapshot_items' columns). Binds
    :p_anchor, :p_fam, :p_tail and, with ``other`` (requested non-family types, today's union),
    :p_sids and :p_other. Callers dedupe (newest per item) and apply their own live rule."""
    parts = ["SELECT e.* FROM snapshot_items_effective(CAST(:p_anchor AS uuid)) e "
             "WHERE e.item_type = ANY(CAST(:p_fam AS text[]))"]
    if point.tail:
        parts.append("SELECT t.* FROM snapshot_items t WHERE t.snapshot_id = ANY(CAST(:p_tail AS uuid[])) "
                     "AND t.item_type = ANY(CAST(:p_fam AS text[]))")
    if other:
        parts.append("SELECT u.* FROM snapshot_items u WHERE u.snapshot_id = ANY(CAST(:p_sids AS uuid[])) "
                     "AND u.item_type = ANY(CAST(:p_other AS text[]))")
    return " UNION ALL ".join(parts)


def point_params(point: RestorePoint, sids=(), other=()) -> dict:
    """The binds of ``point_rows_sql(point, other=bool(other))``."""
    params = {"p_anchor": str(point.anchor), "p_fam": list(point.fam)}
    if point.tail:
        params["p_tail"] = [str(s) for s in point.tail]
    if other:
        params.update(p_sids=[str(s) for s in sids], p_other=list(other))
    return params


def point_entity(point: RestorePoint, sids=(), other=()):
    """ORM twin of ``point_rows_sql``: an aliased SnapshotItem over the point's rows (read only)."""
    from sqlalchemy.orm import aliased
    from shared.models import SnapshotItem
    rows = (text(point_rows_sql(point, other=bool(other))).bindparams(**point_params(point, sids, other))
            .columns(*SnapshotItem.__table__.columns).subquery())
    return aliased(SnapshotItem, rows, adapt_on_names=True)


async def resource_item_types(session, snapshot_ids) -> set:
    """Distinct item types held by ``snapshot_ids`` without reading their rows: a skip scan of the
    (snapshot_id, item_type) index, one probe per snapshot and type.
    ponytail: O(points) probes for untyped (restore) reads; P5's versions table removes it."""
    if not snapshot_ids:
        return set()
    return set((await session.execute(text("""
        WITH RECURSIVE t(sid, ty) AS (
            SELECT s, (SELECT min(i.item_type) FROM snapshot_items i WHERE i.snapshot_id = s)
              FROM unnest(CAST(:sids AS uuid[])) s
          UNION ALL
            SELECT t.sid, (SELECT min(i.item_type) FROM snapshot_items i
                            WHERE i.snapshot_id = t.sid AND i.item_type > t.ty)
              FROM t WHERE t.ty IS NOT NULL)
        SELECT DISTINCT ty FROM t WHERE ty IS NOT NULL"""), {"sids": [str(s) for s in snapshot_ids]})).scalars().all())
