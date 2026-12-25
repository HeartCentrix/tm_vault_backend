"""A changed mailbox's incremental becomes an OVERLAY of a full base snapshot instead of copying
the whole prior inventory forward (docs/mail-overlay-snapshots.md).

The overlay owns this run's fresh rows plus every row changed since the base (the prior overlay's
own rows, filtered exactly as the carry filters them), and records as removals the base rows the
full copy would not have carried. snapshot_items_effective() then reads base + overlay. Rohit,
2026-11-05: one new message copied 7,085 rows forward (245 s of a 464 s run).
"""
from __future__ import annotations

import asyncio
import os
import time
from typing import Optional

from sqlalchemy import text

from shared.backup_settlement import progressed, was_cut_off
from shared.copy_executor import nul_safe_metadata
from shared.database import _EFFECTIVE_ITEMS, CARRY_FORWARD_LOCK_CLASS, carry_forward_bucket
from shared.mail_snapshot_reuse import MAIL_PRIOR_SNAPSHOT_SQL


def mail_overlay_enabled(env=None) -> bool:
    """``MAIL_OVERLAY_ENABLED`` = 0/false/no/off copies every changed mailbox forward as before."""
    flag = str((os.environ if env is None else env).get("MAIL_OVERLAY_ENABLED", "") or "").strip().lower()
    return flag not in ("0", "false", "no", "off")


def _env_float(name, default):
    try:
        return float(os.environ.get(name) or default)
    except ValueError:
        return default


# A row the carry would NOT copy forward this run (alias {a}). Mirrors the EMAIL filter of
# workers/backup-worker _carry_forward_prior_mail_snapshot_items and copy_executor MAIL_CARRY.
# Archive / Recoverable Items messages always have a blob; the tier of any other row needs no look into its body.
_DROPPED = """(({a}.blob_path IS NOT NULL AND COALESCE({m}->>'source_mailbox', 'primary') <> 'primary')
    OR COALESCE({a}.folder_path, '') = ANY(CAST(:excl_paths AS TEXT[]))
    OR {a}.external_id = ANY(CAST(:excl_ids AS TEXT[]))
    OR (:whitelist AND NOT COALESCE(({m}->'raw'->>'parentFolderId') = ANY(CAST(:keep_fids AS TEXT[])), false))
    OR (:exclude_pathless AND COALESCE({a}.folder_path, '') = ''))"""

# Not an archive / recoverable tier message or an attachment of one (alias {a}; parent in the same snapshot).
_PRIMARY_TIER = ("NOT EXISTS (SELECT 1 FROM snapshot_items sec WHERE sec.snapshot_id = {a}.snapshot_id "
                 "AND sec.item_type = 'EMAIL' AND sec.external_id = CASE WHEN {a}.item_type = 'EMAIL' THEN {a}.external_id "
                 "ELSE COALESCE({a}.parent_external_id, split_part({a}.external_id, '::', 1)) END "
                 "AND sec.blob_path IS NOT NULL "
                 "AND COALESCE(" + nul_safe_metadata("sec") + "->>'source_mailbox', 'primary') <> 'primary')")

# OFFSET 0 here and below: probed row by row through the key. The planner has no statistics of rows written a moment ago,
# and as a join it compared every row of the mailbox with every one of them. The snapshot's id as a subselect, for the
# same reason: given the value, it takes a snapshot it does not know for one row, and reads all of it at each probe
# through the index on snapshot_id alone.
_OWNED = """EXISTS (SELECT 1 FROM snapshot_items own WHERE own.snapshot_id = (SELECT CAST(:tsid AS uuid))
    AND own.item_type = {a}.item_type AND own.external_id = {a}.external_id OFFSET 0)"""

_PARENT = "COALESCE({a}.parent_external_id, split_part({a}.external_id, '::', 1))"

# A base attachment whose message the prior overlay does not show.
_PARENT_HIDDEN = f"""(NOT EXISTS (SELECT 1 FROM snapshot_items o WHERE o.snapshot_id = (SELECT CAST(:prior AS uuid))
        AND o.item_type = 'EMAIL' AND o.external_id = {_PARENT.format(a="b")} OFFSET 0)
    AND (EXISTS (SELECT 1 FROM snapshot_overlay_removals r WHERE r.snapshot_id = (SELECT CAST(:prior AS uuid))
            AND r.item_type = 'EMAIL' AND r.external_id = {_PARENT.format(a="b")} OFFSET 0)
        OR NOT EXISTS (SELECT 1 FROM snapshot_items m WHERE m.snapshot_id = (SELECT CAST(:base AS uuid))
            AND m.item_type = 'EMAIL' AND m.external_id = {_PARENT.format(a="b")} OFFSET 0)))"""

_COPY_COLUMNS = ("tenant_id, item_type, external_id, parent_external_id, name, folder_path, content_hash, "
                 "content_checksum, content_size, blob_path, encryption_key_id, backup_version, metadata, "
                 "is_deleted, indexed_at, backend_id, chat_version_id")
_COPY_INTO_TARGET = (
    f"INSERT INTO snapshot_items (id, snapshot_id, {_COPY_COLUMNS}, created_at) "
    f"SELECT gen_random_uuid(), :tsid, {', '.join('src.' + c for c in _COPY_COLUMNS.split(', '))}, NOW() "
    "FROM snapshot_items src WHERE src.snapshot_id = (SELECT CAST(:prior AS uuid)) AND ")


_IN_PIECE = "{a}.external_id > :after AND {a}.external_id <= :upto AND "


async def _pieces(ask, *snapshots, size=1000):
    """The rows of these snapshots in ranges of external id, as many at a time as take a few seconds: a mailbox of any
    size goes through, and the closing step's time limit starts again after each (backup_settlement.progressed)."""
    rows = " UNION ALL ".join(f"(SELECT external_id FROM snapshot_items WHERE snapshot_id = (SELECT CAST(:s{n} AS uuid)) "
                              "AND external_id > :after ORDER BY external_id LIMIT :size)" for n in range(len(snapshots)))
    end = text(f"SELECT max(external_id) FROM (SELECT external_id FROM ({rows}) x ORDER BY external_id LIMIT :size) y")
    after, ids = "", {f"s{n}": str(s) for n, s in enumerate(snapshots)}
    while (upto := await ask(end, {**ids, "after": after, "size": size})) is not None:
        started = time.monotonic()
        yield {"after": after, "upto": upto}
        took, after = time.monotonic() - started, upto
        size = max(100, size // 2) if took > 10 else min(20000, size * 2) if took < 2 else size
        await progressed()


async def build_mail_overlay(session, *, resource_id, target_snapshot_id, current_job_id, excluded_paths=(),
                             tombstoned_ids=(), keep_folder_ids=None, exclude_pathless=False, compact=True):
    """Make ``target_snapshot_id`` an overlay. Returns ``(result, reason)``: ``result`` is a dict
    (carried rows, own rows, removals, base rows, base id) when the overlay was written, else None
    and ``reason`` says why the caller must do the full copy instead. Never commits: the caller
    commits a result and rolls back a None (the threshold check runs after the writes).
    ``compact=False``: overlay even when a full copy is due (compact_mail_overlay makes it from the overlay)."""
    p = {"tsid": str(target_snapshot_id), "rid": str(resource_id),
         "jid": str(current_job_id) if current_job_id else None,
         "excl_paths": sorted({x for x in (excluded_paths or []) if x}),
         "excl_ids": sorted({str(x) for x in (tombstoned_ids or []) if x}),
         "whitelist": keep_folder_ids is not None, "keep_fids": sorted({str(x) for x in (keep_folder_ids or []) if x}),
         "exclude_pathless": bool(exclude_pathless)}
    target = (await session.execute(text(
        "SELECT created_at FROM snapshots WHERE id = CAST(:tsid AS uuid) AND status = 'IN_PROGRESS' "
        "AND reuse_of_snapshot_id IS NULL AND overlay_base_id IS NULL AND extra_data->>'cancelled_at' IS NULL "
        "FOR NO KEY UPDATE"), p)).first()
    if target is None:
        return None, "target is not an in-progress full snapshot"
    prior = (await session.execute(text(
        f"SELECT p.id, p.overlay_base_id FROM snapshots p WHERE p.id = {MAIL_PRIOR_SNAPSHOT_SQL}"), p)).first()
    if prior is None:
        return None, "no prior snapshot to overlay"
    p["prior"], p["base"] = str(prior.id), str(prior.overlay_base_id or prior.id)
    # KEY SHARE: retention's DELETE of the base waits for this transaction, then sees the dependent.
    base = (await session.execute(text(
        "SELECT created_at FROM snapshots WHERE id = CAST(:base AS uuid) AND status IN ('COMPLETED', 'PARTIAL') "
        "AND extra_data->>'cancelled_at' IS NULL FOR KEY SHARE"), p)).first()
    if base is None:
        return None, f"base {p['base']} is not a restorable snapshot"
    max_age = _env_float("MAIL_OVERLAY_MAX_AGE_DAYS", 7.0)
    if compact and (target.created_at - base.created_at).total_seconds() > max_age * 86400:
        return None, f"base {p['base']} is older than {max_age:g} days (compaction)"

    await session.execute(text("UPDATE snapshots SET overlay_base_id = CAST(:base AS uuid) "
                               "WHERE id = CAST(:tsid AS uuid)"), p)
    from_overlay = prior.overlay_base_id is not None
    carried = 0
    if from_overlay:
        # The prior overlay's own messages, filtered as the full copy filters the prior inventory.
        async for piece in _pieces(session.scalar, p["prior"]):
            carried += (await session.execute(text(
                _COPY_INTO_TARGET + _IN_PIECE.format(a="src") + "src.item_type = 'EMAIL' AND NOT "
                + _DROPPED.format(a="src", m=nul_safe_metadata("src")) + " AND NOT " + _OWNED.format(a="src")
                + " ON CONFLICT (snapshot_id, external_id, item_type) DO NOTHING"), {**p, **piece})).rowcount or 0
    # Hide every base row the full copy would not carry: not in the prior's inventory (removed or
    # superseded by the prior overlay's own row), or an email this run's filters drop. A key the
    # target owns needs no removal.
    hide = ("INSERT INTO snapshot_overlay_removals (snapshot_id, item_type, external_id) "
            "SELECT CAST(:tsid AS uuid), b.item_type, b.external_id FROM ")
    mail = "b.item_type IN ('EMAIL', 'EMAIL_ATTACHMENT') AND NOT " + _OWNED.format(a="b")
    in_base = "snapshot_items b WHERE b.snapshot_id = (SELECT CAST(:base AS uuid)) AND "
    superseded = ("snapshot_overlay_removals b WHERE b.snapshot_id = (SELECT CAST(:prior AS uuid)) AND ",
                  "snapshot_items b WHERE b.snapshot_id = (SELECT CAST(:prior AS uuid)) AND EXISTS (SELECT 1 FROM snapshot_items i "
                  "WHERE i.snapshot_id = (SELECT CAST(:base AS uuid)) AND i.item_type = b.item_type AND i.external_id = b.external_id "
                  "OFFSET 0) AND ") if from_overlay else ()
    if p["excl_ids"]:
        await session.execute(text(hide + in_base + mail + " AND b.item_type = 'EMAIL' "
                                   "AND b.external_id = ANY(CAST(:excl_ids AS TEXT[])) ON CONFLICT DO NOTHING"), p)
    # The rest has no key to go by. A base's Archive / Recoverable Items rows are hidden by its first overlay.
    dropped = "(b.item_type = 'EMAIL' AND " + _DROPPED.format(a="b", m=nul_safe_metadata("b")) + ")"
    unkeyed = [dropped] if p["excl_paths"] or p["whitelist"] or p["exclude_pathless"] or not from_overlay else []
    if from_overlay:
        unkeyed.append("(b.item_type = 'EMAIL_ATTACHMENT' AND " + _PARENT_HIDDEN + ")")
    async for piece in _pieces(session.scalar, p["base"]):
        for source in superseded:
            await session.execute(text(hide + source + _IN_PIECE.format(a="b") + mail + " ON CONFLICT DO NOTHING"), {**p, **piece})
        await session.execute(text(hide + in_base + _IN_PIECE.format(a="b") + mail + " AND (" + " OR ".join(unkeyed)
                                   + ") ON CONFLICT DO NOTHING"), {**p, **piece})
    if from_overlay:
        # The prior overlay's own attachments whose message this snapshot still holds.
        async for piece in _pieces(session.scalar, p["prior"]):
            carried += (await session.execute(text(
                _COPY_INTO_TARGET + _IN_PIECE.format(a="src") + "src.item_type = 'EMAIL_ATTACHMENT' AND NOT "
                + _OWNED.format(a="src") + " AND EXISTS (SELECT 1 FROM snapshot_items_effective(CAST(:tsid AS uuid)) e "
                "WHERE e.item_type = 'EMAIL' AND e.external_id = " + _PARENT.format(a="src") + " OFFSET 0)"
                " ON CONFLICT (snapshot_id, external_id, item_type) DO NOTHING"), {**p, **piece})).rowcount or 0

    # Archive / Recoverable Items rows (and their attachments) are re-listed and owned again by every
    # run, overlay or full copy: they are no overlay growth, so they count on neither side.
    sizes = {}
    if compact:
        row = (await session.execute(text(
            "SELECT (SELECT count(*) FROM snapshot_items i WHERE i.snapshot_id = CAST(:tsid AS uuid) "
            "        AND i.item_type IN ('EMAIL', 'EMAIL_ATTACHMENT') AND " + _PRIMARY_TIER.format(a="i") + ") AS own, "
            "       (SELECT count(*) FROM snapshot_overlay_removals WHERE snapshot_id = CAST(:tsid AS uuid)) AS removed, "
            "       (SELECT count(*) FROM snapshot_items i WHERE i.snapshot_id = CAST(:base AS uuid) "
            "        AND i.item_type IN ('EMAIL', 'EMAIL_ATTACHMENT') AND " + _PRIMARY_TIER.format(a="i") + ") AS base_rows"),
            p)).one()
        ratio = _env_float("MAIL_OVERLAY_MAX_RATIO", 0.25)
        if row.own + row.removed > ratio * row.base_rows:
            return None, (f"{row.own} own + {row.removed} removed rows exceed {ratio:g} x "
                          f"{row.base_rows} base rows (compaction)")
        sizes = dict(row._mapping)
    # The Recovery anchor stamp is inherited from the exact prior this overlay was built from (a column:
    # the terminal write replaces extra_data, not it).
    from shared.snapshot_reuse import inherit_sql, inventory_stamp_enabled
    p["stamp"] = inventory_stamp_enabled()
    await session.execute(text(
        "UPDATE snapshots t SET extra_data = (COALESCE(t.extra_data::jsonb, '{}'::jsonb) || jsonb_build_object("
        "'mail_overlay_base', CAST(:base AS text), 'mail_overlay_prior', CAST(:prior AS text)))::json, "
        "inventory_stamp = CASE WHEN CAST(:stamp AS boolean) AND " + inherit_sql("t", "p") + " THEN 1 END "
        "FROM snapshots p WHERE t.id = CAST(:tsid AS uuid) AND p.id = CAST(:prior AS uuid)"), p)
    return {"carried": carried, "base": p["base"], **sizes}, "overlay"


async def try_mail_overlay(session_scope, **kwargs) -> Optional[dict]:
    """Build the overlay in one transaction from ``session_scope()`` (an async context manager
    yielding a session). Returns the build result, or None after logging why the full copy runs;
    an error never fails the backup, it only costs the full copy."""
    try:
        async with session_scope() as session:
            result, reason = await build_mail_overlay(session, **kwargs)
            if result is None:
                await session.rollback()
            else:
                await session.commit()
    except Exception as exc:
        if was_cut_off():
            raise asyncio.CancelledError from exc
        result, reason = None, f"overlay build failed: {type(exc).__name__}: {exc}"
    target, resource = kwargs.get("target_snapshot_id"), kwargs.get("resource_id")
    if result is None:
        print(f"[MAIL-OVERLAY] resource {resource}: full copy into snapshot {target} — {reason}")
    else:
        print(f"[MAIL-OVERLAY] resource {resource}: snapshot {target} overlays base {result['base']} — "
              f"{result.get('own', '?')} own primary-mailbox rows ({result['carried']} carried; archive / Recoverable Items "
              f"rows are counted on their own lines), {result.get('removed', '?')} removed, "
              f"{result.get('base_rows', '?')} base rows inherited")
    return result


_SHOWN = "(" + _EFFECTIVE_ITEMS.format(snapshot="CAST(:tsid AS uuid)", fence=" OFFSET 0") + ")"


async def mail_totals(session, snapshot_id, base_id, child_types) -> tuple:
    """(messages, bytes) of a mail backup, its base included when it is an overlay."""
    count = size = 0
    async for piece in _pieces(session.scalar, *filter(None, (snapshot_id, base_id))):
        row = (await session.execute(text(
            "SELECT count(*) FILTER (WHERE e.item_type <> ALL(CAST(:children AS text[]))), COALESCE(sum(e.content_size), 0) "
            f"FROM {_SHOWN} e WHERE {_IN_PIECE.format(a='e')} true"),
            {"tsid": str(snapshot_id), "children": list(child_types), **piece})).one()
        count, size = count + int(row[0]), size + int(row[1])
    return count, size


async def compact_mail_overlay(session_scope, resource_id, snapshot_id) -> bool:
    """A backup that is still open and whose base is old, or much changed, becomes a full one: it gets a copy of each base
    row it shows, then lets go of the base. Each piece is kept and each state in between is the same backup, so it can
    stop at any time: the next try goes on, or the backup stays an overlay and the next one is due again."""
    p = {"tsid": str(snapshot_id), "age": _env_float("MAIL_OVERLAY_MAX_AGE_DAYS", 7.0) * 86400,
         "ratio": _env_float("MAIL_OVERLAY_MAX_RATIO", 0.25)}
    async with session_scope() as s:
        base, due = (await s.execute(text(
            "SELECT b.id, t.created_at - b.created_at > make_interval(secs => :age) OR CAST(:ratio AS float8) * b.item_count < "
            "(SELECT count(*) FROM snapshot_items i WHERE i.snapshot_id = t.id AND i.item_type = 'EMAIL' AND NOT (i.blob_path IS NOT NULL "
            "AND COALESCE(" + nul_safe_metadata("i") + "->>'source_mailbox', 'primary') <> 'primary')) + (SELECT count(*) FROM snapshot_overlay_removals r WHERE r.snapshot_id = t.id AND r.item_type = 'EMAIL') "
            "FROM snapshots t JOIN snapshots b ON b.id = t.overlay_base_id WHERE t.id = CAST(:tsid AS uuid)"), p)).first() or (None, False)
    if not due:
        return False
    p["base"], started, copied = str(base), time.monotonic(), 0
    # Still open and still on this base (retention can give a base's rows to another backup).
    ours = "id = CAST(:tsid AS uuid) AND status = 'IN_PROGRESS' AND overlay_base_id = CAST(:base AS uuid) AND extra_data->>'cancelled_at' IS NULL"

    async def ask(sql, params):
        async with session_scope() as s:
            return await s.scalar(sql, params)
    # The slots of the other full copies (carry_forward_slot_session) bound this one too, piece by piece.
    slot, waited = {"cls": CARRY_FORWARD_LOCK_CLASS, "bucket": carry_forward_bucket(str(resource_id), lane="giant")}, 0
    async for piece in _pieces(ask, p["base"]):
        while True:
            async with session_scope() as s:
                if await s.scalar(text("SELECT pg_try_advisory_xact_lock(:cls, :bucket)"), slot):
                    if await s.scalar(text(f"SELECT id FROM snapshots WHERE {ours} FOR KEY SHARE"), p) is None:
                        return False
                    copied += (await s.execute(text(
                        f"INSERT INTO snapshot_items (id, snapshot_id, {_COPY_COLUMNS}, created_at) SELECT gen_random_uuid(), "
                        f"CAST(:tsid AS uuid), {', '.join('e.' + c for c in _COPY_COLUMNS.split(', '))}, NOW() FROM {_SHOWN} e "
                        f"WHERE e.snapshot_id = (SELECT CAST(:base AS uuid)) AND {_IN_PIECE.format(a='e')} true "
                        "ON CONFLICT (snapshot_id, external_id, item_type) DO NOTHING"), {**p, **piece})).rowcount or 0
                    await s.commit()
                    break
            waited += 1
            if waited > 60:
                return False
            await asyncio.sleep(1)
            await progressed()
    async with session_scope() as s:
        full = (await s.execute(text(
            "UPDATE snapshots SET overlay_base_id = NULL, extra_data = (extra_data::jsonb - 'mail_overlay_base' - 'mail_overlay_prior' "
            f"|| jsonb_build_object('mail_carried', true))::json WHERE {ours}"), p)).rowcount
        if full:
            await s.execute(text("DELETE FROM snapshot_overlay_removals WHERE snapshot_id = CAST(:tsid AS uuid)"), p)
        await s.commit()
    print(f"[MAIL-OVERLAY] snapshot {snapshot_id}: {copied} rows of base {base} copied in {time.monotonic() - started:.0f} s, "
          f"{'a full backup now' if full else 'still an overlay'}")
    return bool(full)
