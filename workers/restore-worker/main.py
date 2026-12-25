"""Restore Worker - Processes restore jobs from RabbitMQ queues

Handles different restore types:
- In-place restore (restore to original location)
- Cross-user restore (restore to different user/resource)
- Export (download as PST, ZIP, etc.)
"""
import asyncio
import json
import os
import re
import time
import uuid
import zipfile
import io
import base64
import hashlib
import tempfile
from datetime import datetime, timedelta, timezone
from collections import Counter
from typing import Dict, List, Any, Optional, Sequence, Tuple, NamedTuple
from pathlib import Path
from time import monotonic
from contextlib import asynccontextmanager, suppress
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
import aio_pika
from aio_pika import Message, IncomingMessage
import httpx
from azure.storage.blob import BlobServiceClient
from sqlalchemy import select, update, and_, any_, bindparam
from sqlalchemy.dialects.postgresql import ARRAY, UUID as PGUUID
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from shared import provider_error
from shared.audit import internal_audit_headers
from shared.csv_safe import SafeDictWriter  # Check 17: CSV formula-injection
from shared.database import async_session_factory
from shared.models import (
    Resource, Tenant, Job, Snapshot, SnapshotItem,
    ResourceType, JobStatus, JobType, SnapshotStatus
)
from shared.message_bus import message_bus
from shared.config import settings
from shared.mail_raw import attachment_parent, email_blob_reader, load_mail_raw, raw_in_blob
from shared.graph_client import GraphClient
from shared.worker_logging import ensure_worker_stdout_logging
from shared.multi_app_manager import multi_app_manager
from shared.restore_passes import (ThrottlePasses, bind_job, current_job_id, failed_items, item_done, item_failed,
                                   item_noted, item_notes, job_resumed, report_progress, restore_day, restore_key,
                                   resumed_since, with_restore_key)
from shared.power_bi_client import PowerBIClient
from shared.power_platform_client import PowerPlatformClient
from shared.azure_storage import azure_storage_manager, with_item_resource
from mail_restore import MailRestoreEngine, MODE_OVERWRITE, MODE_SEPARATE
from entra_restore import EntraRestoreEngine
from contact_restore import (
    ContactRestoreEngine,
    MODE_OVERWRITE as CONTACT_MODE_OVERWRITE,
    MODE_SEPARATE as CONTACT_MODE_SEPARATE,
    load_contact_photo,
    restore_contact_photo,
)

# This worker logs via print(); shared.* modules log via logging — without a
# handler their INFO lines (carry-forward waits, storage ops) are dropped.
ensure_worker_stdout_logging()

# Snapshot states whose rows must never contribute to a restore or export.
#
# The sibling union below gathers every snapshot of the resource with
# created_at <= the picked one and dedupes by external_id with newest-wins
# DISTINCT ON. Two states poison that dedup:
#
#   FAILED            — the run died mid-upload, so its snapshot_items rows
#                       can point at blobs that were never written.
#   PENDING_DELETION  — the retention sweep has claimed the snapshot and is
#                       deleting its items and blobs right now.
#
# Either kind is often the NEWEST row for an external_id, so it wins the
# dedup and shadows a good older copy — the restore then writes a missing
# or empty file and still reports success. snapshot-service already excludes
# both in _resolve_sibling_snapshot_ids, which this union's own docstring
# claims to mirror; it did not actually filter on status at all.
_SIBLING_EXCLUDED_STATES = (
    SnapshotStatus.FAILED,
    SnapshotStatus.PENDING_DELETION,
)


async def _picked_snapshots(session, picked_uuids, explicit=False):
    """``(picks newest first, superseded pick ids)``: one pick per resource - its newest listed point.
    Each pick reads its resource's whole point (history included), so two listed points of one mailbox
    exported every item twice. With ``explicit`` item ids the older points stay, marked superseded:
    they contribute only the explicitly picked rows (a picked row may live only in an older point).
    Chat-catalogue picks read their exact snapshot (no history) and are all kept."""
    rows = (await session.execute(select(Snapshot).where(Snapshot.id.in_(picked_uuids))
                                  .order_by(Snapshot.created_at.desc(), Snapshot.id.desc()))).scalars().all()
    seen: set = set()
    picked, superseded = [], set()
    for row in rows:
        if (row.extra_data or {}).get("chat_inventory_format") != 1:
            if row.resource_id in seen:
                if not explicit:
                    continue
                superseded.add(row.id)
            seen.add(row.resource_id)
        picked.append(row)
    return picked, superseded


async def _point_read(session, picked):
    """The Recovery anchor read of restore point ``picked`` - the same restore point, row source, dedup key
    and live rule as browse (shared.snapshot_reuse.restore_point) - as ``(entity, key, family types,
    sibling ids)``; None when it has no anchor (today's sibling union)."""
    from sqlalchemy import String, cast, func
    from shared.snapshot_reuse import point_entity, resource_item_types, restore_point
    point = await restore_point(session, picked.id, None)
    if point is None:
        return None
    sibling_ids = list((await session.execute(select(Snapshot.id).where(
        Snapshot.resource_id == picked.resource_id,
        Snapshot.created_at <= picked.created_at,
        Snapshot.status.notin_(_SIBLING_EXCLUDED_STATES),
    ))).scalars().all())
    other = sorted(await resource_item_types(session, sibling_ids) - set(point.fam))
    entity = point_entity(point, sibling_ids, other)
    return entity, func.coalesce(entity.external_id, cast(entity.id, String)), point.fam, sibling_ids


async def _sibling_export_snapshots(session, picked_snapshot_id, needed_resource_types) -> list:
    """Snapshot ids a "Download all" adds for the picked snapshot's sibling resources (same user
    parent) whose type is in ``needed_resource_types``; the picked resource itself is never added.
    One restore point per sibling - its newest usable snapshot, what its Recovery tab shows: each
    pick streams its whole point (history included), so adding older points duplicated every item."""
    from sqlalchemy import or_
    first_snap = await session.get(Snapshot, uuid.UUID(str(picked_snapshot_id)))
    picked_resource = first_snap and await session.get(Resource, first_snap.resource_id)
    if not picked_resource:
        return []
    parent_id = getattr(picked_resource, "parent_resource_id", None) or picked_resource.id
    sibling_rows = (await session.execute(select(Resource).where(
        or_(Resource.parent_resource_id == parent_id, Resource.id == parent_id)))).scalars().all()
    added: list = []
    for sib in sibling_rows:
        sib_type = sib.type.value if hasattr(sib.type, "value") else str(sib.type)
        if sib_type not in needed_resource_types or sib.id == picked_resource.id:
            continue
        newest = (await session.execute(
            select(Snapshot.id).where(Snapshot.resource_id == sib.id,
                                      Snapshot.status.notin_(_SIBLING_EXCLUDED_STATES))
            .order_by(Snapshot.created_at.desc(), Snapshot.id.desc()).limit(1)
        )).scalar()
        if newest is not None:
            added.append(str(newest))
    return added


# Resource types holding each exported item type: what a "Download all" adds from the user's siblings.
_EXPORT_ITEM_RESOURCE_TYPES = {
    "EMAIL": {"USER_MAIL", "MAILBOX", "SHARED_MAILBOX", "ROOM_MAILBOX", "M365_GROUP"},
    "CALENDAR_EVENT": {"USER_CALENDAR", "M365_GROUP"},
    "USER_CONTACT": {"USER_CONTACTS"},
    "ARCHIVE_ITEM": {"USER_ARCHIVE"},
    # Non-PST workloads - files come through verbatim into the zip.
    "ONEDRIVE_FILE": {"USER_ONEDRIVE", "ONEDRIVE"},
    "FILE": {"USER_ONEDRIVE", "ONEDRIVE", "SHAREPOINT_SITE"},
}


async def _with_sibling_export_snapshots(session, snapshot_ids, item_types) -> list:
    """``snapshot_ids`` plus what a "Download all" of ``item_types`` adds: each needed sibling resource
    of the picked one (Mail / Calendar / Contacts / OneDrive are separate resources under one user),
    from its newest usable point (_sibling_export_snapshots). Best-effort: on error, the picks alone."""
    snapshot_ids = [str(s) for s in snapshot_ids]
    needed = set().union(*(_EXPORT_ITEM_RESOURCE_TYPES.get(t, set()) for t in item_types))
    if not snapshot_ids or not needed:
        return snapshot_ids
    try:
        added = await _sibling_export_snapshots(session, snapshot_ids[0], needed)
    except Exception as exc:
        print(f"sibling-resource expansion failed (non-fatal): {exc}", flush=True)
        return snapshot_ids
    added = [s for s in added if s not in snapshot_ids]
    if added:
        print(f"expanded snapshots for cross-workload export: {len(added)} added", flush=True)
    return snapshot_ids + added


async def _export_resource_labels(session, snapshot_ids):
    """``(label by snapshot, snapshot -> resource, label by resource, primary resource id)`` for the
    export's snapshots: one human-readable label (and one PST filename) per resource. Maps every
    snapshot of those resources - a restore point's rows carry older snapshots' ids."""
    by_snapshot: Dict[str, str] = {}
    to_resource: Dict[str, str] = {}
    by_resource: Dict[str, str] = {}
    primary = ""
    rows = (await session.execute(
        select(Snapshot.id, Snapshot.resource_id, Resource.display_name, Resource.email)
        .join(Resource, Resource.id == Snapshot.resource_id)
        .where(Snapshot.resource_id.in_(select(Snapshot.resource_id).where(
            Snapshot.id.in_([uuid.UUID(str(s)) for s in snapshot_ids]))))
    )).all()
    for sid, rid, dn, email in rows:
        raw = (
            (email.split("@")[0] if email else None)
            or (dn.split("—")[-1].strip() if dn and "—" in dn else dn)
            or ""
        )
        label = "".join(ch for ch in (raw or "") if ch.isalnum() or ch in "-_") or str(sid)[:8]
        by_snapshot[str(sid)] = label
        to_resource[str(sid)] = str(rid)
        by_resource[str(rid)] = label
        if not primary and rid:
            primary = str(rid)
    return by_snapshot, to_resource, by_resource, primary


def _point_latest(entity, key, *columns):
    """Newest row per (item type, item) of a point read."""
    return (select(*(columns or (entity,))).order_by(entity.item_type, key, entity.created_at.desc(), entity.id.desc())
            .distinct(entity.item_type, key))


def _point_live(item, fam) -> bool:
    """Browse's live rule: an item whose newest row is a deletion is gone at this point."""
    return not (getattr(item, "is_deleted", False) and (item.item_type in fam or item.item_type in _FILE_TOMBSTONE_TYPES))


def _selection_clause(entity, item_ids, folder_paths):
    """OR of picked ids, folder prefixes and exact folders on ``entity`` (SnapshotItem or a
    chat_rows alias); None when nothing narrows the snapshot."""
    from sqlalchemy import or_
    from shared.folder_resolver import LIKE_ESCAPE, _prefix_and_exact_for
    if not (folder_paths or item_ids):
        return None
    clauses = [entity.id.in_([uuid.UUID(iid) for iid in item_ids])] if item_ids else []
    prefixes, exacts = _prefix_and_exact_for(folder_paths or [])
    # ESCAPE must be declared: the prefix carries escaped LIKE metacharacters from the ticked folder name.
    clauses += [entity.folder_path.like(prefix, escape=LIKE_ESCAPE) for prefix in prefixes]
    if exacts:
        clauses.append(entity.folder_path.in_(exacts))
    return or_(*clauses) if clauses else None


def _archive_unconverted(it) -> bool:
    """ARCHIVE_ITEM not yet converted to MIME (no stored raw): counts toward export progress."""
    return not (getattr(it, "extra_data", None) or {}).get("raw")


class CatalogueExportCancelled(RuntimeError):
    """The operator or another owner already terminalized this export."""


def _catalogue_item(item):
    return getattr(item, "chat_version_id", None) is not None or getattr(item, "_chat_inventory_format", None) == 1

# Per-worker shared semaphores — bound Graph pressure across every
# in-flight contact restore job on this process. Sized off settings so
# operators can tune without a code change.
_CONTACT_GLOBAL_SEM: Optional[asyncio.Semaphore] = None
# user_id -> Semaphore. Lazily seeded so a cold worker doesn't allocate
# 5k semaphores up front; evicted with the module lifetime.
_CONTACT_PER_USER_SEMS: Dict[str, asyncio.Semaphore] = {}


@asynccontextmanager
async def export_slot(sem, job_id, mark, slots):
    """Run an export in one of the worker's ``slots`` export slots. When all are in use the job is
    marked waiting (the UI says so) and logged, instead of sitting at a silent 5% until a slot frees."""
    if not sem.locked():
        async with sem:
            yield
        return
    print(f"[export] job={job_id} waiting for a free download slot ({slots} in use)", flush=True)
    started = monotonic()
    await mark(True)
    try:
        await sem.acquire()
    finally:
        await mark(False)
    try:
        print(f"[export] job={job_id} got a download slot after {monotonic() - started:.0f}s", flush=True)
        yield
    finally:
        sem.release()


def restore_queue_plan(settings) -> list:
    """(queue, prefetch) pairs this worker consumes.

    ITO-10275: job-service routes >HEAVY_RESTORE_THRESHOLD_BYTES (~20 GiB)
    restores and >HEAVY_EXPORT_THRESHOLD_BYTES (~100 GiB) exports to
    HEAVY_EXPORT_QUEUE, but the k8s deploy never ported the compose
    restore-worker-heavy — with no consumer those jobs hang silently. The
    regular worker therefore consumes the heavy queue too, unless
    RESTORE_HEAVY_CONSUME_ENABLED is off (the switch for a future dedicated
    heavy pool). The prefetch is each queue's concurrent-job cap:
    consume_queue sets it as the per-queue channel QoS and runs up to that
    many jobs at once (RESTORE_{URGENT,NORMAL,LOW,HEAVY}_PREFETCH).
    """
    def _n(name, default):
        return max(1, int(os.getenv(name, default)))

    queues = [
        ("restore.urgent", _n("RESTORE_URGENT_PREFETCH", "4")),
        (settings.RESTORE_WORKER_QUEUE, _n("RESTORE_NORMAL_PREFETCH", "4")),
        ("restore.low", _n("RESTORE_LOW_PREFETCH", "2")),
    ]
    if getattr(settings, "RESTORE_HEAVY_CONSUME_ENABLED", True):
        queues.append((settings.HEAVY_EXPORT_QUEUE, _n("RESTORE_HEAVY_PREFETCH", "1")))
    # Order-preserving dedup: RESTORE_WORKER_QUEUE may name any of the
    # fixed queues (a dedicated heavy worker sets it to the heavy queue) —
    # two iterators on one queue just split messages confusingly.
    seen, plan = set(), []
    for q, p in queues:
        if q and q not in seen:
            seen.add(q)
            plan.append((q, p))
    return plan


def _contact_global_sem() -> asyncio.Semaphore:
    global _CONTACT_GLOBAL_SEM
    if _CONTACT_GLOBAL_SEM is None:
        _CONTACT_GLOBAL_SEM = asyncio.Semaphore(settings.CONTACT_RESTORE_GLOBAL_POOL)
    return _CONTACT_GLOBAL_SEM


def _contact_per_user_sem(user_id: str) -> asyncio.Semaphore:
    sem = _CONTACT_PER_USER_SEMS.get(user_id)
    if sem is None:
        sem = asyncio.Semaphore(settings.CONTACT_RESTORE_PER_USER)
        _CONTACT_PER_USER_SEMS[user_id] = sem
    return sem


def _mail_graph_user_id(resource) -> str:
    """Return the Microsoft Graph user id for a mail-bearing resource.

    Tier 1 mailbox rows (MAILBOX / SHARED_MAILBOX / ROOM_MAILBOX) store
    the Graph user id directly in `external_id`.

    Tier 2 USER_MAIL rows append a `:mail` suffix for uniqueness (see
    `graph_client.py:1603` where the row is emitted as
    `{user_external_id}:mail`). The real Graph user id lives in
    `extra_data.user_id` — stripping the `:mail` suffix is the
    defensive fallback if that field is absent."""
    rtype = resource.type.value if hasattr(resource.type, "value") else str(resource.type)
    if rtype == "USER_MAIL":
        meta = resource.extra_data or {}
        uid = meta.get("user_id")
        if uid:
            return str(uid)
        raw = str(resource.external_id or "")
        if raw.endswith(":mail"):
            return raw[: -len(":mail")]
        return raw
    return str(resource.external_id or "")


def _contact_graph_user_id(resource) -> str:
    """Return the Graph user id for a contact-bearing resource.

    Tier 1 mailbox rows carry the Graph user id in `external_id`.

    Tier 2 USER_CONTACTS rows append a `:contacts` suffix (see
    `graph_client.py:1695`) so the row is unique per user. The real
    Graph user id lives in `extra_data.user_id`; stripping the suffix is
    the defensive fallback. Without this, the restore URL becomes
    `/users/<uuid>:contacts/contacts` and Graph returns 404."""
    rtype = resource.type.value if hasattr(resource.type, "value") else str(resource.type)
    if rtype == "USER_CONTACTS":
        meta = resource.extra_data or {}
        uid = meta.get("user_id")
        if uid:
            return str(uid)
        raw = str(resource.external_id or "")
        if raw.endswith(":contacts"):
            return raw[: -len(":contacts")]
        return raw
    return str(resource.external_id or "")


def _calendar_graph_user_id(resource) -> str:
    """Return the Graph user id for a calendar-bearing resource.

    Mirrors `_contact_graph_user_id` / `_mail_graph_user_id`. Tier 2
    USER_CALENDAR rows carry a `:calendar` suffix (see discovery in
    `graph_client.py` `_calendar()`), so a naive `resource.external_id`
    produces `/users/<uuid>:calendar/events` and Graph returns 404. We
    prefer `extra_data.user_id` when present (populated at discovery)
    and strip the suffix as the defensive fallback."""
    rtype = resource.type.value if hasattr(resource.type, "value") else str(resource.type)
    if rtype == "USER_CALENDAR":
        meta = resource.extra_data or {}
        uid = meta.get("user_id")
        if uid:
            return str(uid)
        raw = str(resource.external_id or "")
        if raw.endswith(":calendar"):
            return raw[: -len(":calendar")]
        return raw
    return str(resource.external_id or "")


def _safe_name(name: str) -> str:
    """Sanitize a string for use as a filename inside the ZIP — strip
    path separators and colons, collapse whitespace, cap length."""
    import re
    s = (name or "event").strip()
    s = re.sub(r"[\\/:*?\"<>|]+", "_", s)
    s = re.sub(r"\s+", " ", s).strip() or "event"
    return s[:120]


def _contact_zip_dir(folder: str) -> str:
    """Zip directory for a contact folder_path: one sanitised dir per level of
    a nested folder ("Vendors/Key Accounts")."""
    return "/".join(_safe_name(p) for p in (folder or "").split("/") if p.strip()) or "Contacts"


def _html_escape(value: Any) -> str:
    """Minimal HTML escape for calendar provenance banners.
    We only ship four chars into rendered HTML (name, email, subject,
    timestamp) so avoid pulling in the stdlib html module for this."""
    if value is None:
        return ""
    return (
        str(value)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


# Event fields Graph rejects (server-set or identity-bound) plus two
# fields afi-style restores move from the event envelope into the body:
# `attendees` (so Graph doesn't send meeting invitations to every
# original attendee on restore) and `organizer` (which Graph overrides
# with the target mailbox user — keeping it in the payload triggers
# 403 "ErrorAccessDenied" when the original organizer is someone else).
_EVENT_STRIP_FIELDS = {
    # server-minted / server-managed
    "id", "createdDateTime", "lastModifiedDateTime", "changeKey",
    "iCalUId", "webLink", "onlineMeeting", "transactionId",
    "@odata.etag", "@odata.context",
    # identity-bound — owned by the target user after restore
    "organizer", "isOrganizer", "responseStatus",
    # series relationship — only valid on the original series
    "seriesMasterId", "occurrenceId", "cancelledOccurrences",
    # attendees go into the body banner (afi-parity: no invite storm)
    "attendees",
}


def _afi_transform_event_for_restore(
    raw_event: Dict[str, Any],
    restored_by: str = "TMvault",
) -> Dict[str, Any]:
    """Return a Graph-accepted event payload with a provenance banner
    prepended to ``body.content``.

    Microsoft Graph forces the target mailbox user to be the organizer
    of events created in their own calendar — there is no scope,
    delegate flag, or header that overrides this. Every M365 backup
    vendor (afi.ai, Druva, Spanning, Keepit) handles the round-trip the
    same way: strip the identity-bound fields, strip the attendee list
    (so Graph doesn't silently send meeting invitations to everyone on
    the original invite), and document the original context in the
    event body so the restored row is readable-back.

    This helper reproduces afi.ai's transformation step-for-step:

    * ``organizer`` / ``isOrganizer`` / ``responseStatus`` removed.
    * ``attendees`` removed and re-rendered as a plain-text list inside
      a styled HTML banner at the top of ``body.content``.
    * Server-set fields (``id``, ``iCalUId``, timestamps, etc.)
      removed so Graph re-mints them.
    * ``body.content`` is transformed in place — the result is always
      HTML (contentType="html") because the banner uses markup.
    """
    cleaned: Dict[str, Any] = {}
    for k, v in (raw_event or {}).items():
        if k in _EVENT_STRIP_FIELDS:
            continue
        cleaned[k] = v

    # Compose the banner from the fields we stripped.
    organizer = ((raw_event or {}).get("organizer") or {}).get("emailAddress") or {}
    organizer_name = organizer.get("name") or ""
    organizer_addr = organizer.get("address") or ""
    attendees = (raw_event or {}).get("attendees") or []
    restored_at = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")

    parts: List[str] = [
        '<div style="background:#fff3cd;border-left:4px solid #f0b429;'
        'padding:10px 12px;margin-bottom:10px;font-family:Segoe UI,Arial,'
        'sans-serif;font-size:13px;color:#5a4b00;">'
        f'<div style="font-weight:600;margin-bottom:4px;">'
        f'Restored from {_html_escape(restored_by)} backup'
        '</div>'
    ]
    if organizer_name or organizer_addr:
        parts.append(
            '<div>Originally organized by <strong>'
            f'{_html_escape(organizer_name) or _html_escape(organizer_addr)}'
            '</strong>'
            + (f' &lt;{_html_escape(organizer_addr)}&gt;' if organizer_addr else '')
            + '</div>'
        )
    if attendees:
        rendered_attendees = []
        for a in attendees:
            if not isinstance(a, dict):
                continue
            ea = (a.get("emailAddress") or {})
            name = ea.get("name") or ""
            addr = ea.get("address") or ""
            atype = (a.get("type") or "").lower()  # required | optional | resource
            status = ((a.get("status") or {}).get("response") or "").lower()
            label = f'{_html_escape(name)}' if name else f'{_html_escape(addr)}'
            if addr and name:
                label += f' &lt;{_html_escape(addr)}&gt;'
            meta_bits = []
            if atype and atype != "required":
                meta_bits.append(_html_escape(atype))
            if status and status not in ("none", "notresponded"):
                meta_bits.append(_html_escape(status))
            if meta_bits:
                label += f' <span style="color:#8a6d3b;">({", ".join(meta_bits)})</span>'
            rendered_attendees.append(f'<li>{label}</li>')
        if rendered_attendees:
            parts.append(
                '<div style="margin-top:6px;">Original attendees:</div>'
                '<ul style="margin:4px 0 0 18px;padding:0;">'
                + "".join(rendered_attendees)
                + '</ul>'
            )
    parts.append(
        f'<div style="margin-top:6px;color:#8a6d3b;">Restored {restored_at}. '
        'The target mailbox is now the organizer of this restored copy '
        '(Microsoft Graph constraint).</div>'
    )
    parts.append('</div>')
    banner = "".join(parts)

    original_body = cleaned.get("body") or {}
    if not isinstance(original_body, dict):
        original_body = {}
    original_content = original_body.get("content") or ""
    original_type = (original_body.get("contentType") or "html").lower()
    if original_type == "text":
        # Wrap plain text in <pre> so the banner + original text render
        # consistently in HTML-only Outlook clients.
        original_content_html = f'<pre style="white-space:pre-wrap;">{_html_escape(original_content)}</pre>'
    else:
        original_content_html = original_content
    cleaned["body"] = {
        "contentType": "html",
        "content": banner + original_content_html,
    }
    return cleaned


def _ics_escape(value: str) -> str:
    """Escape commas, semicolons, and newlines per RFC 5545 section 3.3.11."""
    if value is None:
        return ""
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace("\n", "\\n")
        .replace("\r", "")
        .replace(",", "\\,")
        .replace(";", "\\;")
    )


def _ics_datetime(raw: dict) -> str:
    """Graph event start/end payloads look like:
       {'dateTime': '2026-04-19T10:00:00.0000000', 'timeZone': 'UTC'}
    Convert to RFC 5545 form: 20260419T100000Z (if UTC) or the local
    form plus TZID param when timeZone is present."""
    from datetime import datetime
    dt_str = (raw or {}).get("dateTime") or ""
    tz = ((raw or {}).get("timeZone") or "").strip()
    if not dt_str:
        return ""
    # Graph sometimes includes 7-digit fractional seconds — trim to 6.
    if "." in dt_str:
        head, tail = dt_str.split(".", 1)
        tail = tail[:6]
        dt_str = f"{head}.{tail}"
    try:
        dt = datetime.fromisoformat(dt_str)
    except ValueError:
        return dt_str
    compact = dt.strftime("%Y%m%dT%H%M%S")
    if tz.lower() in ("utc", "coordinated universal time", "gmt"):
        return compact + "Z"
    return compact  # consumers interpret per the TZID param on DTSTART


def _series_children_restored_by_master(items, raw_of):
    """Ids of occurrence/exception CALENDAR_EVENT rows whose series master is restored with them.
    The master carries the recurrence and recreates the whole series, so posting its children as
    well would duplicate every meeting (the PST writer already skips children)."""
    masters = {it.external_id for it in items
               if it.item_type == "CALENDAR_EVENT" and (raw_of(it) or {}).get("type") == "seriesMaster"}
    return {it.id for it in items
            if it.item_type == "CALENDAR_EVENT" and (raw_of(it) or {}).get("seriesMasterId") in masters}


def _all_day_in_series_zone(series: dict, payload: dict) -> dict:
    """``payload`` of an all-day series, or of an all-day day of it, with its midnights in the time zone the series repeats
    in. Microsoft answers them as midnight UTC; sent back like that with another zone in the recurrence, every day of the
    series became two or three days long (real tenant, 2026-12-24)."""
    zone = ((series.get("recurrence") or {}).get("range") or {}).get("recurrenceTimeZone")
    if not zone or "://" in zone or not payload.get("isAllDay"):    # tzone://...: a zone only Outlook knows
        return payload
    return {**payload, **{k: {**payload[k], "timeZone": zone} for k in ("start", "end") if payload.get(k)}}


# A time zone somebody made himself. Microsoft hands it out like this and refuses it back (400, real tenant 2026-12-25).
_LOST_ZONE = "tzone://Microsoft/Custom"

# Windows' names (Microsoft 365 uses them) of the zones that changed their clock at any time since 2015, after Unicode's
# windowsZones list. Present names only: the image has no zone files for old ones (Europe/Kiev).
_CLOCK_CHANGING_ZONES = {
    "AUS Eastern Standard Time": "Australia/Sydney", "Alaskan Standard Time": "America/Anchorage", "Alberta Standard Time": "America/Edmonton",
    "Aleutian Standard Time": "America/Adak", "Altai Standard Time": "Asia/Barnaul", "Astrakhan Standard Time": "Europe/Astrakhan",
    "Atlantic Standard Time": "America/Halifax", "Azerbaijan Standard Time": "Asia/Baku", "Azores Standard Time": "Atlantic/Azores",
    "British Columbia Standard Time": "America/Vancouver", "Cen. Australia Standard Time": "Australia/Adelaide",
    "Central Brazilian Standard Time": "America/Cuiaba", "Central Europe Standard Time": "Europe/Budapest",
    "Central European Standard Time": "Europe/Warsaw", "Central Standard Time": "America/Chicago",
    "Central Standard Time (Mexico)": "America/Mexico_City", "Chatham Islands Standard Time": "Pacific/Chatham",
    "Cuba Standard Time": "America/Havana", "E. Europe Standard Time": "Europe/Chisinau", "E. South America Standard Time": "America/Sao_Paulo",
    "Easter Island Standard Time": "Pacific/Easter", "Eastern Standard Time": "America/New_York", "Eastern Standard Time (Mexico)": "America/Cancun",
    "Egypt Standard Time": "Africa/Cairo", "FLE Standard Time": "Europe/Kyiv", "Fiji Standard Time": "Pacific/Fiji",
    "GMT Standard Time": "Europe/London", "GTB Standard Time": "Europe/Bucharest", "Greenland Standard Time": "America/Nuuk",
    "Haiti Standard Time": "America/Port-au-Prince", "Iran Standard Time": "Asia/Tehran", "Israel Standard Time": "Asia/Jerusalem",
    "Jordan Standard Time": "Asia/Amman", "Lord Howe Standard Time": "Australia/Lord_Howe", "Magadan Standard Time": "Asia/Magadan",
    "Magallanes Standard Time": "America/Punta_Arenas", "Manitoba Standard Time": "America/Winnipeg", "Middle East Standard Time": "Asia/Beirut",
    "Montevideo Standard Time": "America/Montevideo", "Morocco Standard Time": "Africa/Casablanca", "Mountain Standard Time": "America/Denver",
    "Mountain Standard Time (Mexico)": "America/Mazatlan", "N. Central Asia Standard Time": "Asia/Novosibirsk",
    "Namibia Standard Time": "Africa/Windhoek", "New Zealand Standard Time": "Pacific/Auckland", "Newfoundland Standard Time": "America/St_Johns",
    "Norfolk Standard Time": "Pacific/Norfolk", "North Korea Standard Time": "Asia/Pyongyang", "Pacific SA Standard Time": "America/Santiago",
    "Pacific Standard Time": "America/Los_Angeles", "Pacific Standard Time (Mexico)": "America/Tijuana", "Paraguay Standard Time": "America/Asuncion",
    "Qyzylorda Standard Time": "Asia/Qyzylorda", "Romance Standard Time": "Europe/Paris", "Saint Pierre Standard Time": "America/Miquelon",
    "Sakhalin Standard Time": "Asia/Sakhalin", "Samoa Standard Time": "Pacific/Apia", "Sao Tome Standard Time": "Africa/Sao_Tome",
    "Saratov Standard Time": "Europe/Saratov", "South Sudan Standard Time": "Africa/Juba", "Sudan Standard Time": "Africa/Khartoum",
    "Syria Standard Time": "Asia/Damascus", "Tasmania Standard Time": "Australia/Hobart", "Tomsk Standard Time": "Asia/Tomsk",
    "Tonga Standard Time": "Pacific/Tongatapu", "Transbaikal Standard Time": "Asia/Chita", "Turkey Standard Time": "Europe/Istanbul",
    "Turks And Caicos Standard Time": "America/Grand_Turk", "US Eastern Standard Time": "America/Indiana/Indianapolis",
    "Ulaanbaatar Standard Time": "Asia/Ulaanbaatar", "Venezuela Standard Time": "America/Caracas", "Volgograd Standard Time": "Europe/Volgograd",
    "W. Europe Standard Time": "Europe/Berlin", "W. Mongolia Standard Time": "Asia/Hovd", "West Bank Standard Time": "Asia/Hebron",
    "Yukon Standard Time": "America/Whitehorse",
}


def _series_zone(event: dict) -> str:
    return ((event.get("recurrence") or {}).get("range") or {}).get("recurrenceTimeZone") or ""


def _zone_that_fits(series: dict, starts: List[dict], zones: List[str]) -> Optional[str]:
    """The first of ``zones`` (Windows names) that explains the days of a series whose own zone is lost: on its first day's
    date, every day at the same time of day, also right before and after a clock change. Without a clock change between
    its days nothing tells the zones apart: None."""
    starts = [series.get("start"), *starts]
    if not all(at and at.get("dateTime") and at.get("timeZone") == "UTC" for at in starts):     # Microsoft's answer to the backup
        return None
    days = [datetime.fromisoformat(at["dateTime"][:19]).replace(tzinfo=timezone.utc) for at in starts]
    for name in zones:
        try:
            zone = ZoneInfo(_CLOCK_CHANGING_ZONES.get(name, name))
        except (ZoneInfoNotFoundError, ValueError, OSError):     # not in the list, or no zone data on this machine
            continue
        local = [day.astimezone(zone) for day in sorted(days)]
        if (len({day.time() for day in local}) == 1 and str(days[0].astimezone(zone).date()) == series["recurrence"]["range"].get("startDate")
                and any(a.utcoffset() != b.utcoffset() and (b - a).days <= 14 for a, b in zip(local, local[1:]))):
            return name
    return None


def _occurrence_day(event: dict) -> Optional[str]:
    """The date a day of a series was first planned for, however it was moved: the end of its occurrenceId."""
    found = re.fullmatch(r"OID\..+\.(\d{4}-\d\d-\d\d)", event.get("occurrenceId") or "", re.S)
    return found[1] if found else None


# What a changed day can have of its own. Attendees are left out as for every restored event: they would be invited.
_CHANGED_DAY_FIELDS = ("subject", "body", "location", "locations", "isAllDay", "showAs", "importance", "sensitivity",
                       "categories", "isReminderOn", "reminderMinutesBeforeStart")


def _changed_day_payload(day: dict, series: dict) -> dict:
    """The PATCH that makes an occurrence of the restored series the changed ``day`` of the backup."""
    payload = _all_day_in_series_zone(series, _afi_transform_event_for_restore(day))
    changes = {k: payload[k] for k in _CHANGED_DAY_FIELDS if k in day and day[k] != series.get(k)}
    if "body" in day and any(day.get(k) != series.get(k) for k in ("attendees", "organizer")):
        changes["body"] = payload["body"]   # its text names who was invited to this day
    return {**changes, "start": payload["start"], "end": payload["end"]}


def _ics_recurrence_rule(event: dict, start_ics: str, start_tz: str) -> Optional[str]:
    """Convert a Graph series pattern and range to one iCalendar recurrence rule."""
    if not start_ics:
        return None
    recurrence = event.get("recurrence") or {}
    pattern = recurrence.get("pattern") or {}
    date_range = recurrence.get("range") or {}
    pattern_type = pattern.get("type")
    frequency = {
        "daily": "DAILY",
        "weekly": "WEEKLY",
        "absoluteMonthly": "MONTHLY",
        "relativeMonthly": "MONTHLY",
        "absoluteYearly": "YEARLY",
        "relativeYearly": "YEARLY",
    }.get(pattern_type)
    interval = pattern.get("interval", 1)
    if not frequency or not isinstance(interval, int) or interval < 1:
        return None

    parts = [f"FREQ={frequency}", f"INTERVAL={interval}"]
    weekdays = dict(zip(
        ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"),
        ("MO", "TU", "WE", "TH", "FR", "SA", "SU"),
    ))
    if pattern_type in ("weekly", "relativeMonthly", "relativeYearly"):
        days = [weekdays.get(day.lower()) for day in pattern.get("daysOfWeek") or []]
        if not days or not all(days):
            return None
        parts.append("BYDAY=" + ",".join(days))
    if pattern_type == "weekly":
        first = (pattern.get("firstDayOfWeek") or "sunday").lower()
        parts.append(f"WKST={weekdays.get(first, 'SU')}")
    elif pattern_type in ("relativeMonthly", "relativeYearly"):
        index = {"first": 1, "second": 2, "third": 3, "fourth": 4, "last": -1}
        position = index.get(pattern.get("index") or "first")
        if position is None:
            return None
        parts.append(f"BYSETPOS={position}")
    elif pattern_type in ("absoluteMonthly", "absoluteYearly"):
        day = pattern.get("dayOfMonth")
        if not isinstance(day, int) or not 1 <= day <= 31:
            return None
        parts.append(f"BYMONTHDAY={day}")
    if frequency == "YEARLY":
        month = pattern.get("month")
        if not isinstance(month, int) or not 1 <= month <= 12:
            return None
        parts.append(f"BYMONTH={month}")

    range_type = date_range.get("type")
    if range_type == "numbered":
        count = date_range.get("numberOfOccurrences")
        if not isinstance(count, int) or count < 1:
            return None
        parts.append(f"COUNT={count}")
    elif range_type == "endDate":
        from datetime import datetime, time, timezone
        from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

        try:
            last_day = datetime.combine(datetime.strptime(date_range["endDate"], "%Y-%m-%d"), time(23, 59, 59))
        except (KeyError, TypeError, ValueError):
            return None
        zone_name = date_range.get("recurrenceTimeZone") or start_tz
        if event.get("isAllDay"):
            parts.append(last_day.strftime("UNTIL=%Y%m%d"))
        elif not start_tz and not start_ics.endswith("Z"):
            parts.append(last_day.strftime("UNTIL=%Y%m%dT%H%M%S"))
        else:
            try:
                zone = timezone.utc if zone_name.lower() in {
                    "", "utc", "gmt", "coordinated universal time",
                } else ZoneInfo(zone_name)
            except (ZoneInfoNotFoundError, ValueError):
                # Graph can supply a Windows zone or a tzone:// URI. COUNT preserves the inclusive
                # wall-date boundary without guessing that zone's UTC offset.
                from dateutil.rrule import rrulestr

                try:
                    first_day = datetime.strptime(date_range["startDate"], "%Y-%m-%d")
                    local_until = last_day.strftime("UNTIL=%Y%m%dT%H%M%S")
                    count = rrulestr(";".join([*parts, local_until]), dtstart=first_day).count()
                except (KeyError, TypeError, ValueError):
                    return None
                if not count:
                    return None
                parts.append(f"COUNT={count}")
            else:
                until = last_day.replace(tzinfo=zone).astimezone(timezone.utc)
                parts.append(until.strftime("UNTIL=%Y%m%dT%H%M%SZ"))
    elif range_type != "noEnd":
        return None
    return "RRULE:" + ";".join(parts)


def _calendar_cancelled_dates(event: dict):
    """Read recurrence wall dates from the captured master's occurrence IDs."""
    from datetime import date

    ids = event.get("cancelledOccurrences")
    if not isinstance(ids, list):
        return None
    if not ids:
        return []
    master_id = event.get("id")
    if not isinstance(master_id, str) or not master_id:
        return None
    prefix = f"OID.{master_id}."
    dates = []
    for occurrence in ids:
        if not isinstance(occurrence, str) or not occurrence.startswith(prefix):
            return None
        suffix = occurrence[len(prefix):]
        try:
            day = date.fromisoformat(suffix)
        except ValueError:
            return None
        if day.isoformat() != suffix:
            return None
        dates.append(day)
    return dates


def _ics_cancelled_occurrences(event: dict, start_ics: str, start_tz: str):
    """Return EXDATE lines only when captured exclusions are complete and representable."""
    days = _calendar_cancelled_dates(event)
    if days is None:
        return None
    # The RRULE repeats DTSTART's wall time, and an OID date belongs to the
    # recurrence zone. A UTC-projected start of a series kept in another zone
    # would drift by an hour across DST, so only expand when the zones match.
    range_zone = (((event.get("recurrence") or {}).get("range") or {}).get("recurrenceTimeZone")
                  or event.get("originalStartTimeZone") or start_tz)
    utc_zones = {"utc", "gmt", "coordinated universal time"}
    if not isinstance(range_zone, str):
        return None
    start_zone, series_zone = start_tz.lower(), range_zone.strip().lower()
    if not start_zone or (start_zone != series_zone and not {start_zone, series_zone} <= utc_zones):
        return None
    if not re.fullmatch(r"\d{8}T\d{6}Z?", start_ics):
        return None

    dates = []
    for day in days:
        if event.get("isAllDay"):
            dates.append(day.strftime("EXDATE;VALUE=DATE:%Y%m%d"))
        else:
            param = "" if start_ics.endswith("Z") else f";TZID={_ics_escape(start_tz)}"
            dates.append(f"EXDATE{param}:{day:%Y%m%d}{start_ics[8:]}")
    return dates


def _ics_moved_exclusion(event: dict, master: dict):
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

    original = event.get("originalStart")
    if not isinstance(original, str):
        return None
    original = _ics_datetime({"dateTime": original, "timeZone": "UTC"})
    if not re.fullmatch(r"\d{8}T\d{6}Z", original):
        return None
    if not master.get("isAllDay"):
        return f"EXDATE:{original}"
    zone_name = (master["start"].get("timeZone") or "").strip()
    try:
        zone = timezone.utc if zone_name.lower() in {"utc", "gmt", "coordinated universal time"} else ZoneInfo(zone_name)
        day = datetime.strptime(original, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).astimezone(zone)
        return day.strftime("EXDATE;VALUE=DATE:%Y%m%d")
    except (ZoneInfoNotFoundError, ValueError):
        return None


def _ics_series_members(items, raw_of):
    """Ordinary occurrences covered by an exported series, and moved originals to exclude."""
    calendar_items = []
    for item in items:
        if item.item_type == "CALENDAR_EVENT":
            event = raw_of(item)
            if isinstance(event, dict):
                calendar_items.append((item, event))
    masters, incomplete = {}, set()
    for item, event in calendar_items:
        if event.get("type") != "seriesMaster":
            continue
        # An inherited master is still complete: canceling an occurrence changes the
        # master's changeKey, so the backup re-captures it at that point.
        start = event.get("start")
        if isinstance(start, dict):
            stamp = _ics_datetime(start)
            zone = (start.get("timeZone") or "").strip()
            if _ics_recurrence_rule(event, stamp, zone) and _ics_cancelled_occurrences(event, stamp, zone) is not None:
                masters[item.external_id] = (item.id, event)

    children, exclusions = [], {}
    for item, event in calendar_items:
        match = masters.get(event.get("seriesMasterId"))
        if match is None:
            continue
        master_id, master = match
        if event.get("type") == "occurrence":
            children.append((item.id, master_id))
        elif event.get("type") == "exception":
            exclusion = _ics_moved_exclusion(event, master)
            if exclusion:
                exclusions.setdefault(master_id, set()).add(exclusion)
            else:
                incomplete.add(master_id)
    for master_id in incomplete:
        exclusions[master_id] = None
    return {child_id for child_id, master_id in children if master_id not in incomplete}, exclusions


def _event_to_ics(event: dict, *, excluded_starts=()) -> str:
    """Serialize a Graph event dict to a minimal VCALENDAR/VEVENT block."""
    if not isinstance(event, dict):
        return ""
    uid = event.get("id") or event.get("iCalUId") or "tmvault-event"
    summary = event.get("subject") or "(no subject)"
    body_preview = ((event.get("body") or {}).get("content") or event.get("bodyPreview") or "")[:2000]
    location = (event.get("location") or {}).get("displayName") or ""
    organizer = (((event.get("organizer") or {}).get("emailAddress") or {}).get("address") or "")
    attendees = []
    for a in (event.get("attendees") or []):
        addr = ((a.get("emailAddress") or {}).get("address") or "").strip()
        if addr:
            attendees.append(addr)
    start_raw = event.get("start") or {}
    end_raw = event.get("end") or {}
    start_ics = _ics_datetime(start_raw)
    end_ics = _ics_datetime(end_raw)
    start_tz = (start_raw.get("timeZone") or "").strip()
    end_tz = (end_raw.get("timeZone") or "").strip()
    lines = [
        "BEGIN:VCALENDAR",
        "VERSION:2.0",
        "PRODID:-//TMvault//Calendar Export//EN",
        "CALSCALE:GREGORIAN",
        "BEGIN:VEVENT",
        f"UID:{_ics_escape(uid)}",
        f"SUMMARY:{_ics_escape(summary)}",
    ]
    if start_ics:
        if event.get("isAllDay"):
            lines.append(f"DTSTART;VALUE=DATE:{start_ics[:8]}")
        elif start_tz and not start_ics.endswith("Z"):
            lines.append(f"DTSTART;TZID={_ics_escape(start_tz)}:{start_ics}")
        else:
            lines.append(f"DTSTART:{start_ics}")
    if end_ics:
        if event.get("isAllDay"):
            lines.append(f"DTEND;VALUE=DATE:{end_ics[:8]}")
        elif end_tz and not end_ics.endswith("Z"):
            lines.append(f"DTEND;TZID={_ics_escape(end_tz)}:{end_ics}")
        else:
            lines.append(f"DTEND:{end_ics}")
    recurrence_rule = _ics_recurrence_rule(event, start_ics, start_tz)
    if recurrence_rule and excluded_starts is not None:
        cancellations = _ics_cancelled_occurrences(event, start_ics, start_tz)
        if cancellations is not None:
            lines.append(recurrence_rule)
            lines.extend(sorted(set(cancellations).union(excluded_starts)))
    if location:
        lines.append(f"LOCATION:{_ics_escape(location)}")
    if organizer:
        lines.append(f"ORGANIZER:mailto:{organizer}")
    for addr in attendees:
        lines.append(f"ATTENDEE:mailto:{addr}")
    if body_preview:
        lines.append(f"DESCRIPTION:{_ics_escape(body_preview)}")
    lines.append("END:VEVENT")
    lines.append("END:VCALENDAR")
    return "\r\n".join(lines) + "\r\n"


def _vcard_escape(value: str) -> str:
    """Escape per RFC 6350 §3.4: comma, semicolon, backslash, newline."""
    if value is None:
        return ""
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace("\n", "\\n")
        .replace("\r", "")
        .replace(",", "\\,")
        .replace(";", "\\;")
    )


def _contact_to_vcard(raw: dict, folder: str = "", photo=None) -> str:
    """vCard 3.0 representation of a Microsoft Graph contact resource.
    Outlook + Google + Apple all import 3.0 reliably; 4.0 has Outlook quirks.
    ``photo`` = ``(bytes, contentType)`` embeds a PHOTO, folded at 75 octets."""
    if not isinstance(raw, dict):
        raw = {}
    lines = ["BEGIN:VCARD", "VERSION:3.0"]

    fn = raw.get("displayName") or (
        (raw.get("emailAddresses") or [{}])[0].get("address") or "(unnamed)"
    )
    lines.append(f"FN:{_vcard_escape(fn)}")

    given = _vcard_escape(raw.get("givenName") or "")
    surname = _vcard_escape(raw.get("surname") or "")
    if given or surname:
        lines.append(f"N:{surname};{given};;;")

    if raw.get("companyName"):
        lines.append(f"ORG:{_vcard_escape(raw['companyName'])}")
    if raw.get("jobTitle"):
        lines.append(f"TITLE:{_vcard_escape(raw['jobTitle'])}")

    for email in raw.get("emailAddresses") or []:
        addr = (email or {}).get("address") if isinstance(email, dict) else None
        if addr:
            lines.append(f"EMAIL;TYPE=INTERNET:{_vcard_escape(addr)}")

    for phone in raw.get("businessPhones") or []:
        if phone:
            lines.append(f"TEL;TYPE=WORK,VOICE:{_vcard_escape(phone)}")
    if raw.get("mobilePhone"):
        lines.append(f"TEL;TYPE=CELL,VOICE:{_vcard_escape(raw['mobilePhone'])}")
    for phone in raw.get("homePhones") or []:
        if phone:
            lines.append(f"TEL;TYPE=HOME,VOICE:{_vcard_escape(phone)}")

    for im in raw.get("imAddresses") or []:
        if im:
            lines.append(f"IMPP:{_vcard_escape(im)}")

    if raw.get("birthday"):
        bday = str(raw["birthday"])[:10].replace("-", "")
        if len(bday) == 8 and bday.isdigit():
            lines.append(f"BDAY:{bday}")

    if raw.get("personalNotes"):
        lines.append(f"NOTE:{_vcard_escape(raw['personalNotes'])}")

    cats = [c for c in (raw.get("categories") or []) if c]
    if cats:
        lines.append("CATEGORIES:" + ",".join(_vcard_escape(c) for c in cats))

    if folder:
        lines.append(f"X-MS-OL-DESIGN:folder={_vcard_escape(folder)}")

    if photo and photo[0]:
        kind = "PNG" if "png" in (photo[1] or "").lower() else "JPEG"
        line = f"PHOTO;ENCODING=b;TYPE={kind}:" + base64.b64encode(photo[0]).decode("ascii")
        # RFC 2425 §5.8.1 folding: CRLF + one space, each physical line <= 75 octets.
        lines.append("\r\n ".join([line[:75]] + [line[i:i + 74] for i in range(75, len(line), 74)]))

    lines.append("END:VCARD")
    return "\r\n".join(lines) + "\r\n"


def _contact_to_csv_row(raw: dict, folder: str) -> dict:
    """Flatten a Graph contact into one CSV row. All values are strings."""
    if not isinstance(raw, dict):
        raw = {}
    emails = ";".join(
        ((e or {}).get("address") or "")
        for e in (raw.get("emailAddresses") or [])
        if isinstance(e, dict) and (e or {}).get("address")
    )
    bday = ""
    if raw.get("birthday"):
        bday = str(raw["birthday"])[:10]
    return {
        "displayName": raw.get("displayName") or "",
        "givenName": raw.get("givenName") or "",
        "surname": raw.get("surname") or "",
        "companyName": raw.get("companyName") or "",
        "jobTitle": raw.get("jobTitle") or "",
        "emails": emails,
        "businessPhones": ";".join(p for p in (raw.get("businessPhones") or []) if p),
        "mobilePhone": raw.get("mobilePhone") or "",
        "homePhones": ";".join(p for p in (raw.get("homePhones") or []) if p),
        "imAddresses": ";".join(p for p in (raw.get("imAddresses") or []) if p),
        "categories": ";".join(c for c in (raw.get("categories") or []) if c),
        "personalNotes": raw.get("personalNotes") or "",
        "birthday": bday,
        "folder": folder or "",
    }


def _event_to_csv_row(event: dict) -> dict:
    """Flatten a Graph event into one CSV row."""
    if not isinstance(event, dict):
        return {}
    attendees = [
        ((a.get("emailAddress") or {}).get("address") or "")
        for a in (event.get("attendees") or [])
    ]
    return {
        "id": event.get("id") or "",
        "subject": event.get("subject") or "",
        "start": (event.get("start") or {}).get("dateTime") or "",
        "end": (event.get("end") or {}).get("dateTime") or "",
        "isAllDay": bool(event.get("isAllDay")),
        "location": (event.get("location") or {}).get("displayName") or "",
        "organizer": ((event.get("organizer") or {}).get("emailAddress") or {}).get("address") or "",
        "attendees": ";".join(a for a in attendees if a),
        "bodyPreview": (event.get("bodyPreview") or "")[:500],
        "webLink": event.get("webLink") or "",
    }


# Restore types whose output is a downloadable artifact rather than a
# write-back into M365. Their success signal is exported_count; for every
# other type it is restored_count.
_EXPORT_RESTORE_TYPES = frozenset({"EXPORT_ZIP", "EXPORT_PST", "DOWNLOAD"})


# List templates whose rows are files: restored through the drive, never POSTed as list items.
_SP_LIBRARY_TEMPLATES = frozenset({
    "documentlibrary", "sitepages", "webpagelibrary", "picturelibrary", "masterpagecatalog",
    "themecatalog", "solutioncatalog", "webtemplatecatalog", "webpartcatalog",
})
# Read-only / system list fields Graph refuses (or that must not be replayed) on a new list item.
_SP_LIST_SYSTEM_FIELDS = frozenset(n.lower() for n in (
    "Id", "Created", "Modified", "Author", "Editor", "Attachments", "FileRef", "FileLeafRef", "FileDirRef",
    "FSObjType", "FileSystemObjectType", "UniqueId", "GUID", "owshiddenversion", "LinkTitle", "LinkTitleNoMenu",
    "LinkTitle2", "Edit", "DocIcon", "ItemChildCount", "FolderChildCount", "AppAuthor", "AppEditor", "Order",
    "MetaInfo", "WorkflowVersion", "ComplianceAssetId", "SelectTitle", "PermMask",
))


def _sp_field_value(facet: str, text: str) -> Any:
    """A FieldValuesAsText string as Graph wants it for the column type; None = not convertible."""
    # ponytail: en-US text only. Rows backed up with fields_raw restore typed values instead
    # (_sp_list_item_typed_fields); this path is for older, text-only rows.
    if facet in ("number", "currency"):
        try:
            return float(re.sub(r"[^\d.\-]", "", text))
        except ValueError:
            return None
    if facet == "boolean":
        return text.strip().lower() in ("yes", "true", "1")
    if facet == "dateTime":
        for fmt, out in (("%m/%d/%Y %I:%M %p", "%Y-%m-%dT%H:%M:%S"), ("%m/%d/%Y", "%Y-%m-%d")):
            try:
                return datetime.strptime(text.strip(), fmt).strftime(out)
            except ValueError:
                pass
        return None
    return text


def _sp_row_sig(fields: Dict[str, Any], keys) -> frozenset:
    """A list row's written values (column keys only, empty ones dropped), equal for what we POSTed and
    what Graph returns for it (numbers come back as float; a multi person / lookup POSTed as
    <Name>LookupId: [ids] comes back as <Name>: [{LookupId, LookupValue, ...}])."""
    def value(k):
        v = fields.get(k)
        many = fields.get(k[:-len("LookupId")]) if k.endswith("LookupId") else None
        if v is None and isinstance(many, list):
            v = [d.get("LookupId") for d in many if isinstance(d, dict)]
        return v

    def norm(v):
        if isinstance(v, list):
            return tuple(sorted(map(norm, v)))
        if isinstance(v, bool) or not isinstance(v, (int, float, str)):
            return repr(v)
        try:
            return repr(float(v))
        except ValueError:
            return v
    return frozenset((k, norm(v)) for k in keys for v in [value(k)] if v not in (None, "", []))


def _sp_rest_norm(v):
    """A hyperlink / managed-metadata value (SharePoint REST and Graph list both as {Url, Description} /
    {Label, TermGuid, WssId} or a list of those) as it compares; None for any other value. Without a
    description the restore sends the url (commas doubled) and SharePoint lists that: no description."""
    if isinstance(v, dict) and v.get("Url"):
        url, desc = str(v["Url"]), str(v.get("Description") or "")
        return ("url", url, "" if desc in (url, url.replace(",", ",,")) else desc)
    terms = v if isinstance(v, list) else [v]
    if terms and all(isinstance(t, dict) and t.get("TermGuid") for t in terms):
        return ("term",) + tuple(sorted(str(t["TermGuid"]).lower() for t in terms))
    return None


_SP_DATE_ONLY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _sp_day_sig(sig: frozenset, date_keys) -> frozenset:
    """``sig`` with each dateTime column reduced to its day: a date-only value as is, a full one rounded to
    the nearest UTC midnight (a site's local midnight is within 12 h of it). Used only for a row that holds
    a date-only value, which Graph hands back as local midnight in UTC."""
    def day(v):
        if isinstance(v, str) and _SP_DATE_ONLY.match(v):
            return ("day", v)
        try:
            return ("day", (_utc_iso(v) + timedelta(hours=12)).date().isoformat())
        except Exception:
            return v
    return frozenset((k, day(v) if k in date_keys else v) for k, v in sig)


def _utc_iso(iso: Optional[str]) -> datetime:
    try:
        at = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
    except ValueError:
        return datetime.min.replace(tzinfo=timezone.utc)
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def _made_since(rows, since) -> bool:
    """Every row was created since the resumed job was queued (whole-second clock: 60 s slack)."""
    return all(_utc_iso(r.get("createdDateTime")) >= since - timedelta(seconds=60) for r in rows)


def _ids_by(rows, key) -> Dict[Any, List[str]]:
    """key(row) -> ids of the rows: each id answers for one restored item (pop it)."""
    out: Dict[Any, List[str]] = {}
    for row in rows:
        out.setdefault(key(row), []).append(row.get("id"))
    return out


def _graph_reason(exc) -> str:
    """Why a Graph call failed: the status and Microsoft's error body (str(HTTPStatusError) has no body)."""
    resp = getattr(exc, "response", None)
    try:
        if resp is not None:
            return f"HTTP {resp.status_code}: {resp.text[:250]}"
    except Exception:
        pass
    return f"{type(exc).__name__}: {exc}"


async def _receipted(receipts, live_ids=None) -> Dict[str, str]:
    """{snapshot item id: Planner / To Do target id} this job already created (and still in ``live_ids``, if given)."""
    if receipts is None:
        return {}
    try:
        rows = await receipts.load()
    except Exception as exc:   # bookkeeping only: fall back to matching by name
        print(f"resumed job: restore receipts unreadable ({type(exc).__name__}: {exc})", flush=True)
        return {}
    return {k: v[1] for k, v in rows.items() if v[0] == "done" and (live_ids is None or v[1] in live_ids)}


# A resumed Planner job waits this long for its in-flight create to show in the listing (it lags minutes).
_PLANNER_INFLIGHT_WAIT_S = 300
_PLANNER_INFLIGHT_POLL_S = 15


async def _inflight(receipts) -> Optional[str]:
    """Snapshot item id of this job's newest 'pending' receipt: Planner creates one item at a time, so it is
    the only create a killed worker can have sent without receipting it (older pending ones failed)."""
    if receipts is None:
        return None
    try:
        rows = await receipts.load()
    except Exception:
        return None
    pending = [(v[2] is not None, v[2], k) for k, v in rows.items() if v[0] == "pending"]
    return max(pending)[2] if pending else None


async def _receipt(receipts, item, target_id, state="done") -> None:
    """Receipt a Planner plan / bucket / task or To Do list this job created (never fails the restore);
    state 'pending' (no target id yet) goes in just before the create."""
    if receipts is None or getattr(item, "id", None) is None or (state == "done" and not target_id):
        return
    try:
        await receipts.mark(str(item.id), state, target_id)
    except Exception as exc:
        print(f"restore receipt for item {item.id} not written ({type(exc).__name__}: {exc})", flush=True)


async def _job_cancelled(job_id) -> bool:
    """Throttle passes stop once the user cancels the job (restore_passes.bind_job)."""
    try:
        async with async_session_factory() as s:
            job = await s.get(Job, job_id)
            return bool(job and getattr(job.status, "name", str(job.status)) in {"CANCELLED", "CANCELLING"})
    except Exception:
        return False


class RestoreOutcome(NamedTuple):
    """Terminal decision for one restore/export job — see
    decide_restore_terminal_status."""
    status: JobStatus
    audit_outcome: str          # SUCCESS | PARTIAL | FAILURE
    audit_action: str           # RESTORE_COMPLETED | RESTORE_FAILED
    error_message: Optional[str]
    done_with_errors: bool
    succeeded: int
    failed: int


_SP_SITE_LOCAL_ID_SKIP = "ids belong to the source site"


def _sp_list_row_partially_restored(skips: List[str]) -> bool:
    # Site-local relationships intentionally do not reuse ambiguous ids on another site.
    return any(not reason.endswith(f"{_SP_SITE_LOCAL_ID_SKIP})") for reason in skips)


def _sp_list_skip_actions(skips: Counter) -> List[str]:
    """The result's manual_actions entry for list column values left out of restored list items."""
    if not skips:
        return []
    return ["SharePoint list items restored without some column values: "
            + "; ".join(f"{col} x{n}" for col, n in sorted(skips.items()))]


def _mail_attachment_failure_actions(n: int) -> List[str]:
    """The result's manual_actions entry for ``n`` mail attachments (or original senders / dates) that
    did not restore."""
    return [f"{n} mail attachment(s), original sender(s) or date(s) could not be restored; their messages were "
            "restored without them and counted as failed."] if n else []


def _links_in_body_actions(n: int) -> List[str]:
    """Not a failure: the user has the link. But the attachment entry is gone, so it is said."""
    return [f"{n} link attachment(s) could not be recreated as attachments; their links are in the text of "
            "the restored mails."] if n else []


def decide_restore_terminal_status(restore_type: str, result: Dict) -> RestoreOutcome:
    """Map a handler's result counts onto the job's terminal state.

    Until 2026-10-14 only the export types could FAIL here (exported == 0);
    every live restore (IN_PLACE / CROSS_USER / CROSS_RESOURCE) was marked
    COMPLETED with audit outcome SUCCESS even when restored_count == 0 and
    every item had failed — `failed` was computed and never read. Rules now,
    for every type:

      succeeded == 0 and (failed > 0 or export) -> FAILED,    audit FAILURE
      succeeded  > 0 and failed > 0             -> PARTIAL,   audit PARTIAL,
                                                   done_with_errors=True
      otherwise                                 -> COMPLETED, audit SUCCESS

    An export that produced nothing stays FAILED even with failed == 0 —
    there is no file to download (the pre-existing rule). A live restore
    with nothing restored AND nothing failed (e.g. only Teams messages,
    all skipped with a manual_actions note) stays COMPLETED: nothing broke.
    PARTIAL is in audit-service's accepted outcome set (_normalize_event).
    """
    is_export = restore_type in _EXPORT_RESTORE_TYPES
    exported = int(result.get("exported_count", 0) or 0)
    if is_export:
        succeeded = exported
    else:
        succeeded = int(result.get("restored_count", exported) or 0)
    failed = int(result.get("failed_count", 0) or 0)
    verb = "exported" if is_export else "restored"

    if succeeded == 0 and (failed > 0 or is_export):
        counts = f"{succeeded} {verb}, {failed} failed"
        err = result.get("error")
        error_message = (
            f"{err} ({counts})" if err
            else f"{'Export' if is_export else 'Restore'} finished with no items {verb} ({counts})"
        )
        return RestoreOutcome(
            JobStatus.FAILED, "FAILURE", "RESTORE_FAILED", error_message, False, succeeded, failed,
        )
    if failed > 0:
        # JobStatus.PARTIAL, not COMPLETED: the activity feed shows it as
        # "Partial" (10 of 11 mails restored read "Completed" before).
        return RestoreOutcome(
            JobStatus.PARTIAL, "PARTIAL", "RESTORE_COMPLETED", None, True, succeeded, failed,
        )
    return RestoreOutcome(
        JobStatus.COMPLETED, "SUCCESS", "RESTORE_COMPLETED", None, False, succeeded, failed,
    )


async def _post_export_notification(url: str, payload: Dict) -> None:
    """POST the export-completed notification to alert-service.

    That route is gated like every other internal route: a user JWT OR the
    X-Internal-Api-Key shared secret (shared.auth_enforcement.require_principal).
    Until 2026-10-14 this POST carried no headers at all, so alert-service
    answered 401 to every notification and, because the caller swallowed the
    response, no export e-mail was ever sent. httpx does not raise on 4xx,
    so a rejected POST is logged here instead of vanishing. Raises on
    transport errors; the caller's try/except keeps the export non-fatal.
    """
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.post(url, headers=internal_audit_headers(), json=payload)
    if resp.status_code >= 300:
        print(
            f"[restore-worker] export-completed notify rejected (non-fatal): "
            f"HTTP {resp.status_code} {resp.text[:200]}",
            flush=True,
        )


# A drive file, calendar event or contact Graph reported deleted is stored as an is_deleted row with no
# blob (ONEDRIVE_RECORD_DELETIONS, SharePoint library tombstones, CALENDAR_/CONTACTS_RECORD_DELETIONS). As
# the newest row of its item it means "deleted by this point": recovery hides it and restore must not
# try to write it.
_FILE_TOMBSTONE_TYPES = ("ONEDRIVE_FILE", "FILE", "CALENDAR_EVENT", "USER_CONTACT", "CONTACT")


def _is_file_tombstone(item) -> bool:
    return bool(getattr(item, "is_deleted", False)) and getattr(item, "item_type", None) in _FILE_TOMBSTONE_TYPES


class TerminalStatePersistFailed(Exception):
    """A restore whose terminal status (either outcome) could not be written. consume_queue
    acks every other outcome; this one is redelivered (resume path) so the
    job cannot sit RUNNING forever -- nothing else reaps RESTORE jobs."""


# Pause before the requeue so a DB outage is not a hot redelivery loop.
_PERSIST_FAILED_REQUEUE_DELAY_S = 30


class RestoreWorker:
    """Main restore worker that processes restore jobs from RabbitMQ queues"""

    # Maps RestoreModal workload checkboxes → item_type values that should pass the filter.
    # When spec.workloads is present, items whose item_type is not in the union of selected
    # workload sets are skipped. Unknown workload names are ignored.
    WORKLOAD_ITEM_TYPES = {
        "Mail": {"EMAIL", "EMAIL_ATTACHMENT"},
        "OneDrive": {"FILE", "ONEDRIVE_FILE", "FILE_VERSION"},
        "Contacts": {"USER_CONTACT"},
        "Calendar": {"CALENDAR_EVENT", "EVENT_ATTACHMENT"},
        "Chats": {"TEAMS_MESSAGE", "TEAMS_MESSAGE_REPLY", "TEAMS_CHAT_MESSAGE"},
        "Archive": {"ARCHIVE_ITEM"},
    }

    def __init__(self):
        self.worker_id = f"restore-worker-{uuid.uuid4().hex[:8]}"
        self.graph_clients: Dict[str, GraphClient] = {}
        self.blob_service_client: Optional[BlobServiceClient] = None
        self.semaphore = asyncio.Semaphore(30)  # Max 30 concurrent restores
        # M1 — cap simultaneous export jobs per worker. Beyond this, additional export
        # messages wait on this semaphore. See docs/superpowers/specs/2026-04-19-mbox-mail-export-design.md §8.
        from shared.config import settings as _s
        self._export_semaphore = asyncio.Semaphore(_s.MAX_CONCURRENT_EXPORTS_PER_WORKER)
        # site_id → default document-library drive id, resolved once per
        # site for the streaming SharePoint restore path (ITO-10282).
        self._sp_default_drive_ids: Dict[str, str] = {}
        # Cap concurrent streaming uploadSessions — the job semaphore
        # above admits 30 items, and 30 parallel multi-GB streams would
        # still pressure the single-replica pod's RAM.
        self._sp_stream_semaphore = asyncio.Semaphore(
            _s.SHAREPOINT_RESTORE_STREAM_CONCURRENCY)

    async def initialize(self):
        """Initialize connections and clients"""
        await message_bus.connect()

        # Initialize Azure Blob Storage
        if settings.AZURE_STORAGE_ACCOUNT_NAME and settings.AZURE_STORAGE_ACCOUNT_KEY:
            connection_string = (
                f"DefaultEndpointsProtocol=https;"
                f"AccountName={settings.AZURE_STORAGE_ACCOUNT_NAME};"
                f"AccountKey={settings.AZURE_STORAGE_ACCOUNT_KEY};"
                f"EndpointSuffix=core.windows.net"
            )
            self.blob_service_client = BlobServiceClient.from_connection_string(connection_string)
            print(f"[{self.worker_id}] Azure Blob Storage initialized")

        print(f"[{self.worker_id}] Restore worker initialized")

        # Bring up Prometheus metrics endpoint (no-op if prometheus_client
        # missing or PST_METRICS_PORT already bound by another process).
        try:
            from shared.pst_metrics import init as _metrics_init
            _metrics_init()
        except Exception as _m_exc:
            print(f"[{self.worker_id}] metrics init skipped: {_m_exc}")

    async def start(self):
        """Start consuming from restore queues"""
        # Wait for RabbitMQ to be ready (retry loop)
        max_retries = 30
        for attempt in range(max_retries):
            try:
                await self.initialize()
                break
            except Exception as e:
                if attempt < max_retries - 1:
                    print(f"[{self.worker_id}] RabbitMQ not ready (attempt {attempt+1}/{max_retries}): {e}")
                    await asyncio.sleep(5)
                else:
                    print(f"[{self.worker_id}] Failed to connect to RabbitMQ after {max_retries} attempts")
                    raise

        from shared.config import settings as _s
        queues = restore_queue_plan(_s)

        tasks = []
        for queue_name, prefetch in queues:
            task = asyncio.create_task(self.consume_queue(queue_name, prefetch))
            tasks.append(task)

        print(f"[{self.worker_id}] Started consuming from {len(queues)} queues")
        await asyncio.gather(*tasks)

    async def consume_queue(self, queue_name: str, prefetch_count: int):
        """Consume messages from a specific queue.

        Uses the explicit iterator context manager — plain `async for msg in queue:`
        can silently fail to register a consumer under aio-pika's RobustQueue,
        leaving messages stuck in the `unacknowledged` state indefinitely.
        """
        if not message_bus.connection or message_bus.connection.is_closed:
            return

        # Own channel per queue so set_qos scopes to this consumer (the shared
        # publish channel is prefetch 50, which let one worker hoard jobs).
        channel = await message_bus.connection.channel()
        await channel.set_qos(prefetch_count=prefetch_count)
        queue = await channel.get_queue(queue_name)
        print(f"[{self.worker_id}] Subscribed to queue '{queue_name}' (prefetch={prefetch_count})", flush=True)

        # Graph-rate-limit priority: restore.urgent → URGENT (2), which
        # makes every Graph call in this restore job jump the per-app
        # token-bucket queue ahead of concurrent backup traffic. Scoped
        # per-message via ContextVar so sibling jobs on other queues
        # keep their own priority.
        from shared.graph_client import graph_priority
        from shared.graph_priority import priority_for_queue
        queue_priority = priority_for_queue(queue_name)

        # Each delivery runs in its own task so a small restore/download is
        # not stuck behind a long one; the semaphore (== prefetch) means we
        # only take a message we can start. A lost terminal write needs redelivery.
        handler_sem = asyncio.Semaphore(max(1, prefetch_count))
        in_flight: "set[asyncio.Task]" = set()

        async def _handle_one(message) -> None:
            try:
                async with message.process(ignore_processed=True, requeue=True):
                    try:
                        body = json.loads(message.body.decode())
                        with graph_priority(queue_priority):
                            await self.process_restore_message(body)
                    except TerminalStatePersistFailed as e:
                        print(f"[{self.worker_id}] {e}; requeueing in "
                              f"{_PERSIST_FAILED_REQUEUE_DELAY_S}s", flush=True)
                        await asyncio.sleep(_PERSIST_FAILED_REQUEUE_DELAY_S)
                        await message.nack(requeue=True)
                    except Exception as e:
                        print(f"[{self.worker_id}] Error processing restore message: {e}", flush=True)
                        import traceback
                        traceback.print_exc()
            finally:
                handler_sem.release()

        try:
            async with queue.iterator() as queue_iter:
                async for message in queue_iter:
                    print(f"[{self.worker_id}] Received message on '{queue_name}' (delivery_tag={message.delivery_tag})", flush=True)
                    await handler_sem.acquire()
                    task = asyncio.create_task(_handle_one(message))
                    in_flight.add(task)
                    task.add_done_callback(in_flight.discard)
        finally:
            # Let in-flight jobs ack before the channel closes.
            if in_flight:
                await asyncio.gather(*in_flight, return_exceptions=True)
            try:
                if not channel.is_closed:
                    await channel.close()
            except Exception:
                pass

    async def process_restore_message(self, message: Dict[str, Any]):
        """Process a single restore job message"""
        job_id = uuid.UUID(message["jobId"])
        restore_type = message.get("restoreType", "IN_PLACE")
        spec = message.get("spec", {})
        print(f"[{self.worker_id}] process_restore_message ENTER job={job_id} type={restore_type}", flush=True)

        async with self.semaphore:
            print(f"[{self.worker_id}] semaphore acquired job={job_id}", flush=True)
            async with async_session_factory() as session:
                print(f"[{self.worker_id}] DB session opened job={job_id}", flush=True)
                catalogue_operation = False
                try:
                    # Drop CANCELLED messages at intake. Without this,
                    # update_job_status below reverses the user's cancel
                    # back to RUNNING and the restore runs to completion.
                    # cancel_job doesn't purge RMQ, so a message enqueued
                    # before the cancel still lands here.
                    _existing = await session.get(Job, job_id)
                    resumed = False
                    if _existing is not None:
                        _status_name = (
                            _existing.status.name
                            if hasattr(_existing.status, "name")
                            else str(_existing.status)
                        )
                        # Finished jobs too: a worker that saved COMPLETED/PARTIAL/FAILED and died
                        # before the ack gets the message redelivered; running it again as a fresh
                        # (not resumed) job would create every item a second time.
                        if _status_name in {"CANCELLED", "CANCELLING", "COMPLETED", "PARTIAL", "FAILED"}:
                            print(
                                f"[{self.worker_id}] Skipping {_status_name} restore job {job_id} "
                                f"(redelivered after it finished)",
                                flush=True,
                            )
                            return
                        # Already RUNNING: a previous worker started this job and died before the ack
                        # (restart), so RabbitMQ redelivered it. Engines skip what it already created.
                        # The job's created_at: nothing its first run made in Microsoft is older.
                        resumed = (_existing.created_at or True) if _status_name in {"RUNNING", "RETRYING"} else False
                        if resumed:
                            print(f"[{self.worker_id}] job={job_id} was already {_status_name}: "
                                  f"resuming, items already restored are skipped", flush=True)
                    # Update job status — flip to RUNNING and seed
                    # progress=5 so the Activity bar moves the moment
                    # the worker accepts the message.
                    await self.update_job_status(session, job_id, JobStatus.RUNNING)
                    job = await session.get(Job, job_id)
                    if job:
                        job.progress_pct = 5
                    # COMMIT IMMEDIATELY: long-running handlers (PST export,
                    # whale restores) fire async progress-update tasks via
                    # fire-and-forget asyncio.create_task. Without this commit,
                    # the row lock on `jobs[job_id]` from the RUNNING update
                    # blocks every subsequent progress write — workers stall
                    # silently with all DB connections waiting on the lock the
                    # outer session itself is holding. Commit here so other
                    # sessions see the RUNNING state and can update progress.
                    await session.commit()
                    print(f"[{self.worker_id}] job status RUNNING job={job_id}", flush=True)
                    await self.log_audit_event(
                        job_id, message, {}, action="RESTORE_RUNNING", outcome="IN_PROGRESS",
                    )

                    # Fetch snapshot items to restore
                    snapshot_ids = message.get("snapshotIds", [])
                    item_ids = message.get("itemIds", [])

                    # PST exports use streaming fetch (bounded memory regardless
                    # of mailbox size). All other handlers continue with the
                    # bulk-load contract that gives them a List[SnapshotItem].
                    if restore_type == "EXPORT_PST":
                        # "Download all" from one tab: count the user's sibling workloads too,
                        # so an empty tab with a full mailbox is not "No snapshot items".
                        snapshot_ids = await _with_sibling_export_snapshots(
                            session, snapshot_ids, set().union(*self._pst_export_item_types(spec)))
                        message = {**message, "snapshotIds": snapshot_ids}
                        # Fast count check: don't materialize 100GB worth of
                        # SnapshotItem rows. Hand a stream descriptor to the
                        # PST handler — it streams items group-by-group.
                        item_count = await self.count_snapshot_items(
                            session, snapshot_ids, item_ids,
                            folder_paths=spec.get("folderPaths") or [],
                            excluded_item_ids=spec.get("excludedItemIds") or [],
                        )
                        print(
                            f"[{self.worker_id}] PST stream-mode fetch: count={item_count} job={job_id}",
                            flush=True,
                        )
                        if item_count == 0:
                            raise ValueError("No snapshot items found to restore")
                        items_to_restore = []  # PST handler ignores; uses stream
                    else:
                        workloads = spec.get("workloads")
                        if (restore_type == "EXPORT_ZIP" and workloads and not item_ids
                                and not spec.get("folderPaths") and not spec.get("chatId")):
                            # MBOX / EML / ZIP "Download all" from one tab: the user's other
                            # requested workloads are sibling resources, as for PST.
                            snapshot_ids = await _with_sibling_export_snapshots(session, snapshot_ids, set().union(
                                *(self.WORKLOAD_ITEM_TYPES.get(w, set()) for w in workloads)))
                            message = {**message, "snapshotIds": snapshot_ids}
                        items_to_restore = await self.fetch_snapshot_items(
                            session, snapshot_ids, item_ids,
                            folder_paths=spec.get("folderPaths") or [],
                            excluded_item_ids=spec.get("excludedItemIds") or [],
                            chat_id=spec.get("chatId"),
                        )
                        catalogue_operation = any(_catalogue_item(item) for item in items_to_restore)
                        print(f"[{self.worker_id}] fetched {len(items_to_restore)} snapshot items job={job_id}", flush=True)

                        # Workload filter (from RestoreModal checkboxes). When spec.workloads is
                        # None, skip filtering — back-compat for jobs submitted without the field
                        # and for Azure/Power-platform restores that don't use the M365 checkboxes.
                        if workloads:
                            allowed: set = set()
                            for w in workloads:
                                allowed |= self.WORKLOAD_ITEM_TYPES.get(w, set())
                            before = len(items_to_restore)
                            items_to_restore = [
                                it for it in items_to_restore
                                if getattr(it, "item_type", None) in allowed or (
                                    "Chats" in workloads and _catalogue_item(it) and
                                    it.item_type in {"CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"})
                            ]
                            print(f"[{self.worker_id}] Workload filter {workloads}: kept {len(items_to_restore)}/{before} items")

                        if not items_to_restore:
                            raise ValueError("No snapshot items found to restore")

                    from file_export import empty_containers, empty_containers_note, listed_without_content, without_content_note
                    left_out: List[str] = []
                    if restore_type in ("IN_PLACE", "CROSS_USER", "CROSS_RESOURCE"):   # a download names them in its manifest too
                        # A ticked library or site selects its folder and list rows too: no items, as in export_as_zip.
                        containers = [it for it in items_to_restore if it.item_type in self._EXPORT_CONTAINER_ONLY_TYPES]
                        if containers:
                            items_to_restore = [it for it in items_to_restore if it.item_type not in self._EXPORT_CONTAINER_ONLY_TYPES]
                            empty = empty_containers(containers, items_to_restore)
                            left_out += [empty_containers_note(empty)] if empty else []
                        templates = [it for it in items_to_restore if listed_without_content(it)]
                        if templates:
                            items_to_restore = [it for it in items_to_restore if not listed_without_content(it)]
                            left_out.append(without_content_note([it.name for it in templates]))
                        if not items_to_restore:
                            raise ValueError(" ".join(left_out) or "No snapshot items found to restore")

                    # Route to appropriate restore handler
                    handlers = {
                        "IN_PLACE": self.restore_in_place,
                        "CROSS_USER": self.restore_cross_user,
                        "CROSS_RESOURCE": self.restore_cross_resource,
                        "EXPORT_PST": self.export_as_pst,
                        "EXPORT_ZIP": self.export_as_zip,
                        "DOWNLOAD": self.export_download,
                    }

                    handler = handlers.get(restore_type, self.export_download)
                    bind_job(job_id, lambda: _job_cancelled(job_id), resumed, getattr(_existing, "created_at", None))
                    print(f"[{self.worker_id}] invoking handler={handler.__name__} job={job_id}", flush=True)
                    # Items finished -> bar 5..95% + a log line, instead of a flat 5% until the end.
                    # (PST streams: no item list, it reports its own progress.)
                    reporter = asyncio.create_task(report_progress(
                        job_id, len(items_to_restore), self._job_progress_writer(job_id))) if items_to_restore else None
                    try:
                        result = await handler(session, items_to_restore, message, spec)
                    finally:
                        if reporter is not None:
                            reporter.cancel()   # it saves the final count: wait for that before settling
                            await asyncio.gather(reporter, return_exceptions=True)
                    print(f"[{self.worker_id}] handler returned job={job_id}", flush=True)

                    # Decide terminal status from the handler's actual outcome
                    # — decide_restore_terminal_status holds the rules. Until
                    # 2026-10-14 only exports could FAIL here (exported == 0);
                    # a live restore with restored_count == 0 and every item
                    # failed was still COMPLETED / audit SUCCESS because the
                    # computed `failed` was never read. Partial runs now carry
                    # done_with_errors on job.result; the download endpoint
                    # serves a partial export file as before.
                    notes = [*left_out, *item_notes()]
                    if notes and isinstance(result, dict):
                        result["manual_actions"] = [*(result.get("manual_actions") or []), *notes]
                    if failed_items() and isinstance(result, dict):
                        result["failed_items"] = failed_items()   # the first FAILED_ITEMS_CAP, named
                    if provider_error.noted(job_id) and isinstance(result, dict):
                        result[provider_error.KEY] = provider_error.noted(job_id)
                    decision = decide_restore_terminal_status(restore_type, result)
                    # Surface the counts + partial flag on the persisted
                    # result (job.result) so the UI / audit row can tell a
                    # clean run from "done with errors".
                    result["failed_count"] = decision.failed
                    if decision.done_with_errors:
                        result["done_with_errors"] = True
                    terminal_status = decision.status
                    outcome = decision.audit_outcome
                    action = decision.audit_action

                    try:
                        await self.update_job_status(
                            session, job_id, terminal_status, result,
                            error_message=decision.error_message,
                        )
                        await session.commit()
                    except Exception as persist_exc:
                        # The work is done: recording it FAILED would be false. Redeliver
                        # (resume path skips what this run created) to land the real outcome.
                        with suppress(Exception):
                            await session.rollback()
                        raise TerminalStatePersistFailed(
                            f"restore job {job_id} finished {terminal_status.value} but its status "
                            f"was not saved: {persist_exc}") from persist_exc

                    await self.log_audit_event(
                        job_id, message, result, action=action, outcome=outcome,
                    )

                    print(
                        f"[{self.worker_id}] Restore job {job_id} {terminal_status.value}: "
                        f"{restore_type} succeeded={decision.succeeded} failed={decision.failed}"
                        f"{' done_with_errors' if decision.done_with_errors else ''}",
                        flush=True,
                    )

                except CatalogueExportCancelled:
                    await session.rollback()
                    return
                except TerminalStatePersistFailed:
                    raise
                except Exception as e:
                    from shared.chat_catalogue import ChatCatalogueIntegrityError
                    persist_failed = False
                    try:
                        await session.rollback()
                        fenced = catalogue_operation or isinstance(e, ChatCatalogueIntegrityError)
                        if fenced:
                            persisted = await self.handle_restore_failure(session, job_id, e, catalogue_fenced=True)
                        else:
                            persisted = await self.handle_restore_failure(session, job_id, e)
                        if fenced and persisted is False:
                            return
                        # This commit is what actually lands the FAILED
                        # status + error_message. Without it the mutations
                        # are discarded when the `async with` session
                        # closes on the re-raise below, and the job shows
                        # RUNNING/progress=5 forever.
                        await session.commit()
                    except Exception as persist_exc:
                        persist_failed = True
                        print(
                            f"[{self.worker_id}] could not persist FAILED "
                            f"status for job {job_id}: {persist_exc}",
                            flush=True,
                        )
                    # Failure audit so the Audit feed shows the FAILED
                    # transition alongside the original TRIGGERED event.
                    await self.log_audit_event(
                        job_id, message, {"error": str(e)[:500]},
                        action="RESTORE_FAILED", outcome="FAILURE",
                    )
                    print(f"[{self.worker_id}] Restore job {job_id} failed: {e}")
                    if persist_failed:
                        raise TerminalStatePersistFailed(
                            f"restore job {job_id} failed but its FAILED status was not saved") from e
                    raise

    async def fetch_snapshot_items(
        self,
        session: AsyncSession,
        snapshot_ids: List[str],
        item_ids: List[str],
        folder_paths: Optional[List[str]] = None,
        excluded_item_ids: Optional[List[str]] = None,
        chat_id: Optional[str] = None,
    ) -> List[SnapshotItem]:
        """Resolve the SnapshotItems a restore job should process.

        Three modes, in priority order:

          * ``folder_paths`` OR ``excluded_item_ids`` given → delegate to
            ``shared.folder_resolver.resolve_selection`` which handles
            id ∪ folder-prefix ∪ exact-folder-match in one indexed SQL
            round-trip. Single snapshot id (first of ``snapshot_ids``)
            is used — the Files folder-select v2 payload is
            single-snapshot by contract.
          * ``item_ids`` given → strict lookup by id. The user picked
            specific items in the UI; restore exactly those.
          * only ``snapshot_ids`` given → point-in-time fan-out. Because
            M365 backups are delta-based, a single INCREMENTAL snapshot
            holds only rows that changed since the prior run. Restoring
            just that one snapshot would replay the delta alone and leave
            the target mailbox / drive missing every item captured in an
            earlier snapshot but untouched in this one.

            Fix: for each picked snapshot, resolve every sibling snapshot
            of the same resource with ``created_at <= picked.created_at``
            and union them. Then dedupe by ``external_id`` with newest-
            wins semantics via ``DISTINCT ON``. An item edited or moved
            in a later snapshot gets its newest captured state; untouched
            items come through from the original FULL snapshot.

            Mirrors ``_resolve_sibling_snapshot_ids`` in snapshot-service
            so the restore matches what the Recovery UI was showing.
        """
        folder_paths = folder_paths or []
        excluded_item_ids = excluded_item_ids or []
        if chat_id:
            from shared.chat_presentation import chat_restore_items, hydrate_legacy_chat_pointers
            rows = await chat_restore_items(session, snapshot_ids=snapshot_ids, chat_id=chat_id,
                folder_paths=folder_paths, item_ids=item_ids, excluded_item_ids=excluded_item_ids)
            rows = await hydrate_legacy_chat_pointers(session, rows)
            return await self._materialize_catalogue_selection(session, rows,
                snapshot_ids=snapshot_ids, excluded_item_ids=excluded_item_ids)

        # Direct item_ids lookup bypasses snapshot resolution — used for
        # legacy single-item exports that pass exact ids.
        if item_ids and not folder_paths and not excluded_item_ids:
            stmt = select(SnapshotItem).where(
                SnapshotItem.id.in_([uuid.UUID(iid) for iid in item_ids])
            )
            rows = (await session.execute(stmt)).scalars().all()
            return await self._materialize_catalogue_selection(session, rows, snapshot_ids=snapshot_ids,
                excluded_item_ids=excluded_item_ids)

        if not snapshot_ids:
            return []

        picked_uuids = [uuid.UUID(sid) for sid in snapshot_ids]
        picked_rows, superseded = await _picked_snapshots(session, picked_uuids, bool(item_ids))

        # ── Sibling-snapshot union ──────────────────────────────────────
        # Delta-based backups: a single INCREMENTAL snapshot only contains
        # rows that changed in that interval. The user-picked snapshot may
        # be empty/sparse while older sibling snapshots hold the bulk of
        # the content. Union ALL siblings of the same resource with
        # created_at <= picked.created_at, then DISTINCT ON (external_id)
        # with newest-wins. This applies uniformly to:
        #   - snapshot-only exports
        #   - folder_paths-filtered exports (the user-reported bug)
        #   - item_ids-filtered exports when combined with folder_paths
        sibling_ids: set = set()
        catalogue_ids = set()
        point_rows: list = []
        point_picked = False
        if picked_rows:
            for picked in picked_rows:
                if (picked.extra_data or {}).get("chat_inventory_format") == 1:
                    self._require_catalogue_restore_point(picked)
                    # A backup whose every chat was unchanged reuses a full backup's rows.
                    catalogue_ids.add(picked.reuse_chain_root_id or picked.id)
                    continue
                read = await _point_read(session, picked)
                if read is not None:
                    # A stamped restore point restores exactly what browse shows of it.
                    entity, key, fam, _ = read
                    stmt = _point_latest(entity, key).execution_options(populate_existing=True)
                    selection = _selection_clause(entity, item_ids, [] if picked.id in superseded else folder_paths)
                    if selection is not None:
                        stmt = stmt.where(selection)
                    point_rows += [r for r in (await session.execute(stmt)).scalars().all() if _point_live(r, fam)]
                    point_picked = True
                    continue
                rows = (
                    await session.execute(
                        select(Snapshot.id).where(
                            Snapshot.resource_id == picked.resource_id,
                            Snapshot.created_at <= picked.created_at,
                            Snapshot.status.notin_(_SIBLING_EXCLUDED_STATES),
                        )
                    )
                ).all()
                sibling_ids.update(r[0] for r in rows)
        if not sibling_ids and not catalogue_ids and not point_picked:
            sibling_ids = set(picked_uuids)

        # Build the newest-wins base query over all siblings.
        base_stmt = (
            select(SnapshotItem)
            .join(Snapshot, Snapshot.id == SnapshotItem.snapshot_id)
            .where(SnapshotItem.snapshot_id == any_(bindparam(None, list(sibling_ids), type_=ARRAY(PGUUID(as_uuid=True)))))
            .order_by(SnapshotItem.external_id, Snapshot.created_at.desc())
            .distinct(SnapshotItem.external_id)
        )

        # Apply folder/item filters on top of the sibling-unioned base.
        selection = _selection_clause(SnapshotItem, item_ids, folder_paths)
        if selection is not None:
            base_stmt = base_stmt.where(selection)

        rows = list((await session.execute(base_stmt)).scalars().all()) if sibling_ids else []
        # Newest-wins first, then drop items whose newest row is a deletion (a file deleted by then).
        # An explicitly picked row read from two listed points of its resource exports once.
        rows = [r for r in rows if not _is_file_tombstone(r)] + list({r.id: r for r in point_rows}.values())
        if catalogue_ids:
            # A chat overlay's unchanged chats are its base's rows (snapshot_items_effective).
            from shared.snapshot_reuse import chat_rows
            SI, scope = await chat_rows(session, catalogue_ids)
            exact = select(SI).where(scope).execution_options(populate_existing=True)
            selection = _selection_clause(SI, item_ids, folder_paths)
            if selection is not None:
                exact = exact.where(selection)
            rows.extend((await session.execute(exact)).scalars().all())

        # Excluded-id filtering happens client-side after newest-wins —
        # excluded ids reference a specific row, not a logical item.
        if excluded_item_ids:
            excluded_uuids = {uuid.UUID(iid) for iid in excluded_item_ids}
            rows = [r for r in rows if r.id not in excluded_uuids]

        return await self._materialize_catalogue_selection(session, rows, snapshot_ids=snapshot_ids,
            excluded_item_ids=excluded_item_ids)

    @staticmethod
    def _require_catalogue_restore_point(snapshot):
        from shared.chat_catalogue import ChatCatalogueIntegrityError
        extra = snapshot.extra_data or {}
        if (snapshot.status not in {SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL} or
                extra.get("cancelled_at") or extra.get("finalize_cancelled")):
            raise ChatCatalogueIntegrityError("selected catalogue snapshot is failed, cancelled or unavailable")

    async def _materialize_catalogue_selection(self, session, rows, *, snapshot_ids=None, excluded_item_ids=None,
            include_children=True):
        """Hydrate exact owned versions and include only selected parents' children."""
        from shared.chat_catalogue import materialize_chat_items, ChatCatalogueIntegrityError
        from sqlalchemy import tuple_
        if not rows:
            return []
        snapshots = {s.id: s for s in (await session.execute(select(Snapshot).where(
            Snapshot.id == any_(bindparam(None, list({item.snapshot_id for item in rows}), type_=ARRAY(PGUUID(as_uuid=True))))))).scalars().all()}
        catalogue_ids = {sid for sid, snap in snapshots.items() if (snap.extra_data or {}).get("chat_inventory_format") == 1}
        if not catalogue_ids:
            return rows
        # A reuse pointer (every chat unchanged) reads its root's rows: scope is the snapshots holding rows.
        from shared.snapshot_reuse import resolve_snapshot_ids
        requested = {uuid.UUID(str(sid)) for sid in await resolve_snapshot_ids(session, snapshot_ids or [])}
        if requested and not catalogue_ids <= requested:
            # Rows picked by id from a chat overlay's inherited chats carry the base's id: read
            # them back as the requested snapshot's own (no-op unless a requested id is an overlay).
            from shared.snapshot_reuse import chat_rows
            SI, scope = await chat_rows(session, requested)
            if SI is not SnapshotItem:
                stray = [item.id for item in rows if item.snapshot_id in catalogue_ids - requested]
                own = {item.id: item for item in (await session.execute(select(SI).where(scope, SI.id.in_(stray))
                    .execution_options(populate_existing=True))).scalars().all()}
                rows = [own.get(item.id, item) for item in rows]
                snapshots.update({s.id: s for s in (await session.execute(select(Snapshot).where(
                    Snapshot.id.in_({item.snapshot_id for item in rows} - set(snapshots))))).scalars().all()})
                catalogue_ids = {item.snapshot_id for item in rows} & {sid for sid, snap in snapshots.items()
                    if (snap.extra_data or {}).get("chat_inventory_format") == 1}
        if snapshot_ids and not catalogue_ids <= requested:
            raise ChatCatalogueIntegrityError("selected catalogue item is outside the requested snapshot scope")
        for sid in catalogue_ids:
            self._require_catalogue_restore_point(snapshots[sid])
        parents = {(item.snapshot_id, item.external_id) for item in rows if item.snapshot_id in catalogue_ids and
            item.item_type in {"TEAMS_CHAT_MESSAGE", "TEAMS_MESSAGE", "TEAMS_MESSAGE_REPLY"}}
        all_rows = {item.id: item for item in rows}
        pairs = sorted(parents, key=lambda pair: (str(pair[0]), pair[1])) if include_children else []
        if pairs:
            from shared.snapshot_reuse import chat_rows
            SI, scope = await chat_rows(session, {sid for sid, _ in pairs})
        for start in range(0, len(pairs), 500):
            children = (await session.execute(select(SI).where(scope,
                tuple_(SI.snapshot_id, SI.parent_external_id).in_(pairs[start:start + 500]),
                SI.item_type.in_(["CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"])).execution_options(
                populate_existing=True))).scalars().all()
            all_rows.update((item.id, item) for item in children)
        excluded = {uuid.UUID(str(value)) for value in (excluded_item_ids or [])}
        physical = [item for item in all_rows.values() if item.snapshot_id in catalogue_ids and item.id not in excluded]
        hydrated = []
        for start in range(0, len(physical), 500):
            hydrated.extend(await materialize_chat_items(session, physical[start:start + 500]))
        for item in hydrated:
            item._chat_inventory_format = 1
        return [item for item in rows if item.snapshot_id not in catalogue_ids] + hydrated

    async def count_snapshot_items(
        self,
        session: AsyncSession,
        snapshot_ids: List[str],
        item_ids: List[str],
        folder_paths: Optional[List[str]] = None,
        excluded_item_ids: Optional[List[str]] = None,
    ) -> int:
        """Count items the selection would yield WITHOUT materialising them.

        Used by PST streaming mode to fail-fast on empty selections and to
        decide whether to auto-promote MAILBOX granularity to FOLDER. The
        sibling-snapshot logic mirrors :meth:`fetch_snapshot_items`, but we
        wrap the dedup query in a ``SELECT COUNT(*) FROM (…)`` so the DB
        does the counting in one round-trip.
        """
        from sqlalchemy import func

        folder_paths = folder_paths or []
        excluded_item_ids = excluded_item_ids or []

        if item_ids and not folder_paths and not excluded_item_ids:
            cnt = (await session.execute(
                select(func.count())
                .select_from(SnapshotItem)
                .where(SnapshotItem.id.in_([uuid.UUID(iid) for iid in item_ids]))
            )).scalar_one()
            return int(cnt or 0)

        if not snapshot_ids:
            return 0

        picked_uuids = [uuid.UUID(sid) for sid in snapshot_ids]
        picked_rows, superseded = await _picked_snapshots(session, picked_uuids, bool(item_ids))

        sibling_ids: set = set()
        catalogue_ids = set()
        point_total = 0
        explicit_seen: set = set()
        point_picked = False
        if picked_rows:
            for picked in picked_rows:
                if (picked.extra_data or {}).get("chat_inventory_format") == 1:
                    # Exact, like fetch_snapshot_items: the snapshot's effective rows (overlay-aware).
                    catalogue_ids.add(picked.reuse_chain_root_id or picked.id)
                    continue
                read = await _point_read(session, picked)
                if read is not None:
                    entity, key, fam, _ = read
                    inner = _point_latest(entity, key, entity.id, entity.item_type, entity.is_deleted)
                    older = picked.id in superseded
                    selection = _selection_clause(entity, item_ids, [] if older else folder_paths)
                    if selection is not None:
                        inner = inner.where(selection)
                    latest = inner.subquery()
                    live = ~(latest.c.is_deleted.is_(True)
                             & latest.c.item_type.in_(sorted(set(fam) | set(_FILE_TOMBSTONE_TYPES))))
                    if older:
                        # Only explicit ids the newer point of the resource did not already count.
                        found = set((await session.execute(select(latest.c.id).where(live))).scalars().all())
                        point_total += len(found - explicit_seen)
                        explicit_seen |= found
                    else:
                        point_total += int((await session.execute(
                            select(func.count()).select_from(latest).where(live))).scalar_one() or 0)
                        if superseded:
                            explicit_seen |= set((await session.execute(select(latest.c.id).where(
                                live, latest.c.id.in_([uuid.UUID(i) for i in item_ids])))).scalars().all())
                    point_picked = True
                    continue
                rows = (await session.execute(
                    select(Snapshot.id).where(
                        Snapshot.resource_id == picked.resource_id,
                        Snapshot.created_at <= picked.created_at,
                        Snapshot.status.notin_(_SIBLING_EXCLUDED_STATES),
                    )
                )).all()
                sibling_ids.update(r[0] for r in rows)
        if not sibling_ids and not catalogue_ids and not point_picked:
            sibling_ids = set(picked_uuids)
        total = point_total
        if catalogue_ids:
            from shared.snapshot_reuse import chat_rows
            SI, scope = await chat_rows(session, catalogue_ids)
            exact = select(func.count()).select_from(SI).where(scope)
            selection = _selection_clause(SI, item_ids, folder_paths)
            if selection is not None:
                exact = exact.where(selection)
            total = int((await session.execute(exact)).scalar_one() or 0)
        if not sibling_ids:
            return total

        # Inner: DISTINCT external_id newest-wins; outer: COUNT(*) of the live ones.
        inner = (
            select(SnapshotItem.id, SnapshotItem.item_type, SnapshotItem.is_deleted)
            .join(Snapshot, Snapshot.id == SnapshotItem.snapshot_id)
            .where(SnapshotItem.snapshot_id == any_(bindparam(None, list(sibling_ids), type_=ARRAY(PGUUID(as_uuid=True)))))
            .order_by(SnapshotItem.external_id, Snapshot.created_at.desc())
            .distinct(SnapshotItem.external_id)
        )
        # Same escaped-pattern contract as fetch_snapshot_items — the count must match the rows the restore will write.
        selection = _selection_clause(SnapshotItem, item_ids, folder_paths)
        if selection is not None:
            inner = inner.where(selection)

        latest = inner.subquery()
        cnt = (await session.execute(
            select(func.count()).select_from(latest).where(
                ~(latest.c.is_deleted.is_(True) & latest.c.item_type.in_(_FILE_TOMBSTONE_TYPES)))
        )).scalar_one()
        return total + int(cnt or 0)

    async def stream_snapshot_items_by_group(
        self,
        session_factory,
        snapshot_ids: List[str],
        item_ids: List[str],
        folder_paths: Optional[List[str]] = None,
        excluded_item_ids: Optional[List[str]] = None,
        item_types: Optional[set] = None,
        batch_size: int = 1000,
    ):
        """Yield ``(group_key, items_batch)`` tuples in stable order.

        Bounded memory regardless of mailbox size: each batch is at most
        ``batch_size`` items, and we re-open a fresh DB session per batch
        so SQLAlchemy's identity map / ORM heap doesn't grow unboundedly.

        Order: ``(item_type, folder_path, external_id)``. Items sharing
        the leading two columns are emitted contiguously, so a downstream
        consumer can detect group transitions by comparing
        ``(item_type, folder_path)`` between successive items.

        Sibling-snapshot unioning + DISTINCT ON (external_id) newest-wins
        is applied identically to ``fetch_snapshot_items``.
        """
        from sqlalchemy import or_ as _or

        # Resolve sibling snapshot set ONCE, in its own short-lived session.
        async with session_factory() as session:
            picked_uuids = [uuid.UUID(sid) for sid in snapshot_ids]
            picked_rows, superseded = await _picked_snapshots(session, picked_uuids, bool(item_ids))

            sibling_ids: set = set()
            # Each stamped restore point streams exactly what browse shows of it (the entity is plain
            # SQL with bound values, reusable across the per-batch sessions below); only unstamped
            # picks share today's sibling union.
            point_reads: list = []
            if picked_rows:
                for picked in picked_rows:
                    read = await _point_read(session, picked)
                    if read is not None:
                        point_reads.append((read, picked.id in superseded))
                        continue
                    rows = (await session.execute(
                        select(Snapshot.id).where(
                            Snapshot.resource_id == picked.resource_id,
                            Snapshot.created_at <= picked.created_at,
                            Snapshot.status.notin_(_SIBLING_EXCLUDED_STATES),
                        )
                    )).all()
                    sibling_ids.update(r[0] for r in rows)
            if not sibling_ids and not point_reads:
                sibling_ids = set(picked_uuids)
        # Series masters of picked occurrences live in any of the picks' histories.
        master_sibling_ids = set(sibling_ids).union(*(read[3] for read, _ in point_reads))

        excluded_uuids = (
            {uuid.UUID(iid) for iid in (excluded_item_ids or [])}
            if excluded_item_ids else set()
        )

        # When the caller picks specific item_ids and any of them are
        # calendar series-children, expand the filter to include the
        # corresponding seriesMaster rows. The PST writer skips children
        # (the master carries the recurrence rule and pstwriter expands
        # it on read) — without this expansion, a UI that picks a single
        # occurrence sends only the child id, the master never enters
        # the stream, and the export produces 0 items.
        if item_ids:
            try:
                async with session_factory() as session:
                    child_rows = (await session.execute(
                        select(SnapshotItem.id, SnapshotItem.extra_data)
                        .where(SnapshotItem.id.in_([uuid.UUID(i) for i in item_ids]))
                        .where(SnapshotItem.item_type == "CALENDAR_EVENT")
                    )).all()
                    master_ext_ids: set = set()
                    for _row_id, _ed in child_rows:
                        if not isinstance(_ed, dict):
                            continue
                        _raw = _ed.get("raw") if isinstance(_ed, dict) else None
                        if isinstance(_raw, dict) and _raw.get("seriesMasterId"):
                            master_ext_ids.add(_raw["seriesMasterId"])
                    if master_ext_ids:
                        master_id_rows = (await session.execute(
                            select(SnapshotItem.id)
                            .where(SnapshotItem.snapshot_id == any_(bindparam(None, list(master_sibling_ids), type_=ARRAY(PGUUID(as_uuid=True)))))
                            .where(SnapshotItem.item_type == "CALENDAR_EVENT")
                            .where(SnapshotItem.external_id.in_(master_ext_ids))
                        )).scalars().all()
                        added = [str(mid) for mid in master_id_rows if str(mid) not in set(item_ids)]
                        if added:
                            item_ids = list(item_ids) + added
                            print(
                                f"[{self.worker_id}] expanded calendar item_ids: "
                                f"{len(added)} series-master row(s) added "
                                f"({len(master_ext_ids)} requested)",
                                flush=True,
                            )
                        missing = master_ext_ids - {
                            str(ext) for ext in (await session.execute(
                                select(SnapshotItem.external_id)
                                .where(SnapshotItem.snapshot_id == any_(bindparam(None, list(master_sibling_ids), type_=ARRAY(PGUUID(as_uuid=True)))))
                                .where(SnapshotItem.external_id.in_(master_ext_ids))
                            )).scalars().all()
                        }
                        if missing:
                            print(
                                f"[{self.worker_id}] WARN: {len(missing)} series-master "
                                f"event(s) referenced by selected occurrences are not "
                                f"backed up — those occurrences will be skipped",
                                flush=True,
                            )
            except Exception as _exp_exc:
                print(
                    f"[{self.worker_id}] series-master expansion failed (non-fatal): {_exp_exc}",
                    flush=True,
                )

        # Keyset pagination on (external_id, snapshot_id) — DISTINCT ON
        # external_id with newest-wins means we always get one row per
        # logical item, so external_id alone is a stable cursor.
        from shared.folder_resolver import LIKE_ESCAPE, _prefix_and_exact_for
        prefixes, exacts = _prefix_and_exact_for(folder_paths or [])

        from sqlalchemy import tuple_ as _tuple

        # Explicitly picked rows streamed so far: one may be read from two listed points of its resource.
        explicit_ids = {uuid.UUID(i) for i in item_ids or []}
        streamed_explicit: set = set()

        async def _stream(point_read, older=False):
            last_ext = ""
            last_point = ("", "")
            while True:
                async with session_factory() as session:
                    if point_read is not None:
                        E, point_key, point_fam, _ = point_read
                        inner = (_point_latest(E, point_key)
                                 .where(_tuple(E.item_type, point_key) > _tuple(*last_point))
                                 .limit(batch_size).execution_options(populate_existing=True))
                    else:
                        E = SnapshotItem
                        inner = (
                            select(SnapshotItem)
                            .join(Snapshot, Snapshot.id == SnapshotItem.snapshot_id)
                            .where(SnapshotItem.snapshot_id == any_(bindparam(None, list(sibling_ids), type_=ARRAY(PGUUID(as_uuid=True)))))
                            .where(SnapshotItem.external_id > last_ext)
                            .order_by(SnapshotItem.external_id, Snapshot.created_at.desc())
                            .distinct(SnapshotItem.external_id)
                            .limit(batch_size)
                        )

                    clauses = []
                    if item_ids:
                        clauses.append(E.id.in_([uuid.UUID(i) for i in item_ids]))
                    for prefix in ([] if older else prefixes):
                        # Escaped pattern — declare the ESCAPE char so a
                        # folder like /HR_2026 can't sweep in /HRX2026.
                        clauses.append(E.folder_path.like(prefix, escape=LIKE_ESCAPE))
                    if exacts and not older:
                        clauses.append(E.folder_path.in_(exacts))
                    if clauses:
                        inner = inner.where(_or(*clauses))
                    if item_types:
                        inner = inner.where(E.item_type.in_(item_types))

                    batch = (await session.execute(inner)).scalars().all()
                    # Detach so caller can safely use after session close.
                    for it in batch:
                        session.expunge(it)

                if not batch:
                    break
                # Cursor from the unfiltered batch: a wholly excluded batch kept the old cursor and re-read it forever.
                last_ext = batch[-1].external_id
                if point_read is not None:
                    last_point = (batch[-1].item_type, batch[-1].external_id or str(batch[-1].id))
                    batch = [r for r in batch if r.id not in excluded_uuids and _point_live(r, point_read[2])]
                else:
                    batch = [r for r in batch if r.id not in excluded_uuids and not _is_file_tombstone(r)]
                if explicit_ids:
                    batch = [r for r in batch if r.id not in streamed_explicit]
                    streamed_explicit.update(r.id for r in batch if r.id in explicit_ids)
                if batch:
                    yield batch

        for point_read, older in list(point_reads) + ([(None, False)] if sibling_ids else []):
            async for batch in _stream(point_read, older):
                yield batch

    # ==================== Restore Handlers ====================

    async def _with_email_attachments(self, mail_items: List[SnapshotItem]) -> List[SnapshotItem]:
        """Captured attachment rows carry no folder path, so a folder- or message-scoped selection
        holds the messages without them; add each picked message's attachments the way the export
        pre-fetch finds them (fresh-1 2026-12-06: a folder restore created 11 messages bare)."""
        mail_items = [i for i in mail_items
                      if i.item_type != "EMAIL_ATTACHMENT" or not getattr(i, "is_deleted", False)]
        picked = {i.external_id for i in mail_items if i.item_type == "EMAIL"}
        if not picked:
            return mail_items
        # One selected child does not prove that its siblings were selected.
        held = {i.external_id for i in mail_items if i.item_type == "EMAIL_ATTACHMENT"}
        async for batch in self.stream_snapshot_items_by_group(
            async_session_factory,
            snapshot_ids=sorted({str(i.snapshot_id) for i in mail_items if i.item_type == "EMAIL"}),
            item_ids=[], item_types={"EMAIL_ATTACHMENT"},
        ):
            for row in batch:
                if getattr(row, "is_deleted", False):
                    continue
                if row.external_id not in held and attachment_parent(row, selected=picked) is not None:
                    held.add(row.external_id)
                    mail_items.append(row)
        return mail_items

    async def restore_in_place(
        self,
        session: AsyncSession,
        items: List[SnapshotItem],
        message: Dict,
        spec: Dict
    ) -> Dict:
        """Restore items to their original location"""
        restored_count = 0
        failed_count = 0

        # Group items by resource to batch restore
        resource_groups: Dict[str, List[SnapshotItem]] = {}
        for item in items:
            # Get resource from snapshot
            snapshot = await session.get(Snapshot, item.snapshot_id)
            if snapshot:
                resource_id = str(snapshot.resource_id)
                if resource_id not in resource_groups:
                    resource_groups[resource_id] = []
                resource_groups[resource_id].append(item)

        # Cross-resource accumulator: Teams messages are a platform limit, surface them
        # in the aggregate manual_actions even if multiple resources contribute.
        total_teams_skipped = 0
        total_entra_skipped = 0
        total_entra_membership_gaps = 0
        total_entra_members_preserved = 0
        total_entra_members_not_captured = 0
        total_entra_members_legacy = 0
        mail_attachment_failures = 0
        links_in_body = 0
        incomplete_calendar_series = 0
        sp_list_skips: Counter = Counter()

        for resource_id, resource_items in resource_groups.items():
            # Fetch resource
            resource = await session.get(Resource, uuid.UUID(resource_id))
            if not resource:
                failed_count += len(resource_items)
                continue

            # Get Graph client
            tenant = await session.get(Tenant, resource.tenant_id)
            if not tenant:
                failed_count += len(resource_items)
                continue

            graph_client = await self.get_graph_client(tenant)

            resource_type = resource.type.value if hasattr(resource.type, "value") else str(resource.type)
            target_env_id = spec.get("targetEnvironmentId")
            if resource_type == "POWER_BI":
                power_bi_result = await self._restore_power_bi_items(session, resource, resource_items, tenant)
                restored_count += power_bi_result.get("restored_count", 0)
                failed_count += power_bi_result.get("failed_count", 0)
                continue
            if resource_type == "POWER_APPS":
                result = await self._restore_power_app_items(session, resource, resource_items, tenant, target_env_id)
                restored_count += result.get("restored_count", 0)
                failed_count += result.get("failed_count", 0)
                continue
            if resource_type == "POWER_AUTOMATE":
                result = await self._restore_power_flow_items(session, resource, resource_items, tenant, target_env_id)
                restored_count += result.get("restored_count", 0)
                failed_count += result.get("failed_count", 0)
                continue
            if resource_type == "POWER_DLP":
                result = await self._restore_power_dlp_items(session, resource, resource_items, tenant)
                restored_count += result.get("restored_count", 0)
                failed_count += result.get("failed_count", 0)
                continue
            if resource_type == "ONENOTE":
                result = await self._restore_onenote_items(session, resource, resource_items, tenant)
                restored_count += result.get("restored_count", 0)
                failed_count += result.get("failed_count", 0)
                continue
            if resource_type == "PLANNER":
                result = await self._restore_planner_items(session, resource, resource_items, tenant)
                restored_count += result.get("restored_count", 0)
                failed_count += result.get("failed_count", 0)
                continue
            if resource_type == "TODO":
                result = await self._restore_todo_items(session, resource, resource_items, tenant)
                restored_count += result.get("restored_count", 0)
                failed_count += result.get("failed_count", 0)
                continue

            # afi-style conflict handling — default to SEPARATE_FOLDER ("Restored by TM/{date}/...")
            # so a restore never silently overwrites live data. OVERWRITE replaces
            # in-place, matching afi's "Overwrite/In-place" mode.
            conflict_mode = (spec.get("conflictMode") or "SEPARATE_FOLDER").upper()
            if conflict_mode not in ("SEPARATE_FOLDER", "OVERWRITE"):
                conflict_mode = "SEPARATE_FOLDER"

            # SharePoint recovery target: original site (default), a different
            # existing site (CROSS_RESOURCE via spec.targetResourceId), or a
            # freshly-provisioned site (spec.newSiteName). Resolved once per
            # resource group so we don't create the site per-file.
            sp_target_site_id: Optional[str] = None
            if resource_type == "SHAREPOINT_SITE":
                sp_target_site_id = await self._resolve_sharepoint_target_site(
                    session, graph_client, resource, tenant, spec,
                )

            # Route by item type
            teams_skipped = 0  # per-resource counter; rolled into total_teams_skipped

            # Mail restore v2 fast-path. Tier 1 mailbox rows
            # (MAILBOX / SHARED_MAILBOX / ROOM_MAILBOX) and the Tier 2
            # USER_MAIL category row all route through MailRestoreEngine.
            # USER_MAIL's external_id carries a `:mail` suffix for
            # uniqueness, so the real Graph user id comes from
            # extra_data.user_id (populated by discover_user_content);
            # Tier 1 rows store the Graph user id verbatim.
            mail_items: List[SnapshotItem] = []
            if settings.MAIL_RESTORE_V2_ENABLED and resource_type in (
                "MAILBOX", "SHARED_MAILBOX", "ROOM_MAILBOX", "USER_MAIL"
            ):
                remaining: List[SnapshotItem] = []
                for it in resource_items:
                    if it.item_type in ("EMAIL", "EMAIL_ATTACHMENT"):
                        mail_items.append(it)
                    else:
                        remaining.append(it)
                resource_items = remaining

            if mail_items:
                # Resolve overwrite-vs-separate from either signal the
                # frontend sends: legacy `conflictMode: "OVERWRITE"`
                # string OR the RestoreModal's `overwrite: bool`. Either
                # one true → OVERWRITE mode.
                mail_overwrite = conflict_mode == "OVERWRITE" or bool(spec.get("overwrite"))
                graph_user_id = _mail_graph_user_id(resource)
                engine = MailRestoreEngine(
                    graph_client,
                    resource,
                    MODE_OVERWRITE if mail_overwrite else MODE_SEPARATE,
                    separate_folder_root=spec.get("targetFolder"),
                    worker_id=self.worker_id,
                    graph_user_id=graph_user_id,
                )
                mail_summary = await engine.run(await self._with_email_attachments(mail_items))
                restored_count += mail_summary["created"] + mail_summary["updated"]
                failed_count += mail_summary["failed"]
                print(
                    f"[{self.worker_id}] [MAIL-RESTORE] summary: "
                    f"created={mail_summary.get('created',0)} "
                    f"updated={mail_summary.get('updated',0)} "
                    f"failed={mail_summary.get('failed',0)} "
                    f"skipped={mail_summary.get('skipped',0)}",
                    flush=True,
                )
                links_in_body += mail_summary.get("links_in_body", 0)
                if mail_summary.get("attachments_failed"):
                    mail_attachment_failures += mail_summary["attachments_failed"]
                for o in mail_summary.get("items", []):
                    if o.get("outcome") in ("failed", "partial"):
                        print(
                            f"[{self.worker_id}] [MAIL-RESTORE FAIL] "
                            f"ext_id={o.get('external_id')} "
                            f"reason={o.get('reason')}",
                            flush=True,
                        )

            # Contact restore engine — folder-aware, Graph-$batch-backed
            # pipeline for USER_CONTACT items. Fixes the prior 404-bug
            # where USER_CONTACTS tier-2 rows (external_id has a
            # `:contacts` suffix) were dispatched with the raw
            # external_id, yielding /users/<uuid>:contacts/contacts.
            contact_items: List[SnapshotItem] = []
            if settings.CONTACT_RESTORE_ENGINE_ENABLED and resource_type in (
                "MAILBOX", "SHARED_MAILBOX", "ROOM_MAILBOX", "USER_CONTACTS", "ENTRA_USER"
            ):
                remaining_ct: List[SnapshotItem] = []
                for it in resource_items:
                    if it.item_type == "USER_CONTACT":
                        contact_items.append(it)
                    else:
                        remaining_ct.append(it)
                resource_items = remaining_ct

            if contact_items:
                contact_overwrite = conflict_mode == "OVERWRITE" or bool(spec.get("overwrite"))
                contact_user_id = _contact_graph_user_id(resource)
                ct_engine = ContactRestoreEngine(
                    graph_client,
                    resource,
                    mode=CONTACT_MODE_OVERWRITE if contact_overwrite else CONTACT_MODE_SEPARATE,
                    graph_user_id=contact_user_id,
                    worker_id=self.worker_id,
                    separate_folder_root=spec.get("targetFolder"),
                    global_sem=_contact_global_sem(),
                    per_user_sem=_contact_per_user_sem(contact_user_id),
                    max_retries=settings.CONTACT_RESTORE_MAX_RETRIES,
                )
                ct_summary = await ct_engine.run(contact_items)
                restored_count += ct_summary.get("created", 0)
                failed_count += ct_summary.get("failed", 0)
                for o in ct_summary.get("items", []):
                    if o.get("outcome") == "failed":
                        print(
                            f"[{self.worker_id}] [CONTACT-RESTORE FAIL] "
                            f"ext_id={o.get('external_id')} "
                            f"name={o.get('display_name')!r} "
                            f"reason={o.get('reason')}",
                            flush=True,
                        )

            # OneDrive restore v2 — streaming engine with per-target-user
            # concurrency cap. Routes FILE / ONEDRIVE_FILE items out of the
            # per-item loop below so they go through resumable upload
            # sessions instead of the (broken) legacy shim.
            onedrive_items: List[SnapshotItem] = []
            if settings.ONEDRIVE_RESTORE_ENGINE_ENABLED and resource_type in (
                "ONEDRIVE", "USER_ONEDRIVE"
            ):
                remaining_od: List[SnapshotItem] = []
                for it in resource_items:
                    if it.item_type in ("FILE", "ONEDRIVE_FILE"):
                        onedrive_items.append(it)
                    else:
                        remaining_od.append(it)
                resource_items = remaining_od

            if onedrive_items:
                from onedrive_restore import OneDriveRestoreEngine, Mode as OdMode
                target_user_id, is_cross = await self._resolve_onedrive_target_user(
                    session, resource, spec,
                )
                od_engine = OneDriveRestoreEngine(
                    graph_client=graph_client,
                    source_resource=resource,
                    target_drive_user_id=target_user_id,
                    tenant_id=str(resource.tenant_id),
                    mode=OdMode.OVERWRITE if spec.get("overwrite") else OdMode.SEPARATE_FOLDER,
                    separate_folder_root=spec.get("targetFolder"),
                    worker_id=self.worker_id,
                    is_cross_user=is_cross,
                )
                od_summary = await od_engine.run(onedrive_items)
                restored_count += (
                    od_summary.get("created", 0)
                    + od_summary.get("overwritten", 0)
                    + od_summary.get("renamed", 0)
                )
                # 'skipped' = selected but not restored (blob missing /
                # unreadable). Fold into failed_count so the job result
                # reflects the full selection instead of silently
                # under-reporting the restore.
                failed_count += od_summary.get("failed", 0) + od_summary.get("skipped", 0)
                for o in od_summary.get("items", []):
                    if o.get("outcome") in ("failed", "skipped"):
                        print(
                            f"[{self.worker_id}] [ONEDRIVE-RESTORE FAIL] "
                            f"ext_id={o.get('external_id')} name={o.get('name')} "
                            f"outcome={o.get('outcome')} reason={o.get('reason')}",
                            flush=True,
                        )

            # Entra restore v2 fast-path. When the flag is on and
            # resource is the tenant-wide ENTRA_DIRECTORY container,
            # route every ENTRA_DIR_* item through EntraRestoreEngine
            # (sieve, fingerprint-diff, PATCH/POST per section,
            # membership rebind).
            entra_items: List[SnapshotItem] = []
            if settings.ENTRA_RESTORE_V2_ENABLED and resource_type == "ENTRA_DIRECTORY":
                remaining: List[SnapshotItem] = []
                for it in resource_items:
                    if it.item_type and it.item_type.startswith("ENTRA_DIR_"):
                        entra_items.append(it)
                    else:
                        remaining.append(it)
                resource_items = remaining

            if entra_items:
                sections_filter = spec.get("entraSections")
                include_groups = bool(spec.get("includeGroupMembership", True))
                include_au = bool(spec.get("includeAuMembership", True))
                engine = EntraRestoreEngine(
                    graph_client,
                    resource,
                    worker_id=self.worker_id,
                    sections=sections_filter,
                    include_group_membership=include_groups,
                    include_au_membership=include_au,
                    receipts=self._job_receipts(),
                    since=resumed_since(),
                )
                entra_summary = await engine.run(entra_items)
                restored_count += (
                    entra_summary.get("created", 0)
                    + entra_summary.get("updated", 0)
                    + entra_summary.get("unchanged", 0)
                )
                entra_skipped = entra_summary.get("skipped", 0)
                membership_gaps = entra_summary.get("members_skipped", 0) + entra_summary.get("members_failed", 0)
                total_entra_skipped += entra_skipped
                total_entra_membership_gaps += membership_gaps
                total_entra_members_preserved += entra_summary.get("members_preserved", 0)
                total_entra_members_not_captured += entra_summary.get("members_not_captured", 0)
                total_entra_members_legacy += entra_summary.get("members_legacy_additive", 0)
                failed_count += entra_summary.get("failed", 0) + entra_skipped + membership_gaps

            # Archive (opaque MAPI) items restore via the Graph Import/Export
            # API — replay each blob VERBATIM into its origin folder through a
            # reused import session (the only lossless round-trip). Sieve them
            # out of the per-item loop below, batch-import via the engine.
            archive_items = [it for it in resource_items if it.item_type == "ARCHIVE_ITEM"]
            if archive_items:
                resource_items = [it for it in resource_items if it.item_type != "ARCHIVE_ITEM"]
                from archive_restore import ArchiveRestoreEngine, ImportReceipts
                a_engine = ArchiveRestoreEngine(
                    graph_client,
                    download_blob=self._download_archive_blob,
                    worker_id=self.worker_id,
                    # A run resumed after a worker restart skips what its first run imported.
                    receipts=ImportReceipts(async_session_factory, current_job_id()) if current_job_id() else None,
                )
                # "Recover to a separate folder" (spec.targetFolder) lands the
                # archived items in that named folder in the user's ACTIVE
                # mailbox; without it they go back in-place to their origin
                # archive folder. user_id resolves the active mailbox.
                a_summary = await a_engine.run(
                    archive_items,
                    target_folder=spec.get("targetFolder"),
                    user_id=(resource.extra_data or {}).get("user_id"),
                )
                restored_count += a_summary.get("created", 0)
                failed_count += a_summary.get("failed", 0)

            series_children = _series_children_restored_by_master(
                resource_items, lambda it: self._get_item_metadata(it).get("raw"))
            # Re-run after a worker restart: events its first run created carry their restore key.
            events_done = await self._restored_event_keys(graph_client, resource) if job_resumed() and any(
                it.item_type == "CALENDAR_EVENT" for it in resource_items) else {}
            changed_days = await self._changed_days_by_series(session, resource, resource_items, message, spec)
            passes = ThrottlePasses(resource_items)
            async for item in passes:
                try:
                    if item.item_type in ("EMAIL",):
                        att_failed = await self._restore_email_to_mailbox(graph_client, resource, item, session=session)
                        if att_failed:   # message kept: restored AND failed, like MailRestoreEngine.run
                            failed_count += 1
                            mail_attachment_failures += att_failed
                    elif self._is_sharepoint_file(resource, item):
                        failed_count += await self._restore_file_to_sharepoint(
                            graph_client, resource, item,
                            conflict_mode=conflict_mode,
                            target_site_id=sp_target_site_id,
                            session=session,
                        ) or 0
                    elif item.item_type in ("FILE", "ONEDRIVE_FILE"):
                        failed_count += await self._restore_file_to_onedrive(graph_client, resource, item, conflict_mode=conflict_mode) or 0
                    elif item.item_type == "SHAREPOINT_LIST_ITEM" and self._is_sharepoint_list_row(item):
                        column_skips = await self._restore_sharepoint_list_item(
                            graph_client, resource, item, target_site_id=sp_target_site_id)
                        sp_list_skips.update(column_skips)
                        failed_count += _sp_list_row_partially_restored(column_skips)
                    elif item.item_type in ("SHAREPOINT_FILE", "SHAREPOINT_LIST_ITEM"):
                        failed_count += await self._restore_file_to_sharepoint(
                            graph_client, resource, item,
                            conflict_mode=conflict_mode,
                            target_site_id=sp_target_site_id,
                            session=session,
                        ) or 0
                    elif item.item_type == "CALENDAR_EVENT":
                        if item.id in series_children:
                            continue  # its series master recreates this occurrence, changed or not
                        existing = events_done.get(restore_key(item.id))
                        changed = changed_days.get(item.external_id, [])
                        if existing:
                            user_id = _calendar_graph_user_id(resource)
                            cancellation_failed = await self._replay_event_cancellations(
                                graph_client, user_id, existing, self._get_item_metadata(item).get("raw") or {},
                                check_existing=True)
                            attachment_failures = await self._replay_event_attachments(
                                session, graph_client, user_id, item, existing, check_existing=True,
                            )
                            attachment_failures += await self._replay_changed_days(
                                session, graph_client, user_id, existing, item, changed)
                        else:
                            cancellation_failed, attachment_failures = await self._restore_event_to_calendar(
                                session, graph_client, resource, item, changed,
                            )
                        failed_count += attachment_failures
                        if cancellation_failed:
                            failed_count += 1
                            incomplete_calendar_series += 1
                    elif item.item_type == "USER_CONTACT":
                        await self._restore_contact_to_mailbox(graph_client, resource, item)
                    elif item.item_type == "FILE_VERSION":
                        # Round 1.2 — restore a specific historical version. Delegates
                        # to the per-resource-type uploader; uses the parent file's name
                        # with a version suffix so it lands alongside the current file
                        # rather than overwriting it.
                        await self._restore_file_version(session, graph_client, resource, item)
                    elif item.item_type in ("EMAIL_ATTACHMENT", "EVENT_ATTACHMENT"):
                        # Attachments restore as part of their parent EMAIL / CALENDAR_EVENT;
                        # standalone restore isn't an afi-supported flow either.
                        print(f"[{self.worker_id}] Skipping standalone attachment restore for {item.id} — restore the parent item instead")
                        continue
                    elif item.item_type in ("TEAMS_MESSAGE", "TEAMS_MESSAGE_REPLY", "TEAMS_CHAT_MESSAGE"):
                        # Microsoft Graph has no app-only API to create chat/channel
                        # messages as another user. This is a platform limit, not a
                        # missing handler. Counted as skipped, not failed.
                        teams_skipped += 1
                        continue
                    elif item.item_type in ("ENTRA_USER_PROFILE", "USER_PROFILE"):
                        await self._restore_entra_user(graph_client, resource, item)
                    elif item.item_type in ("ENTRA_GROUP_META",):
                        await self._restore_entra_group(graph_client, resource, item)
                    elif item.item_type == "APP_REGISTRATION":
                        await self._restore_entra_app(graph_client, resource, item)
                    elif item.item_type == "SERVICE_PRINCIPAL":
                        await self._restore_entra_sp(graph_client, resource, item)
                    elif item.item_type == "DEVICE":
                        await self._restore_entra_device(graph_client, resource, item)
                    elif item.item_type == "CONDITIONAL_ACCESS_POLICY":
                        await self._restore_ca_policy(graph_client, resource, item)
                    elif item.item_type == "USER_MANAGER":
                        await self._restore_user_manager(graph_client, resource, item)
                    elif item.item_type == "USER_DIRECT_REPORT":
                        await self._restore_user_direct_report(graph_client, resource, item)
                    elif item.item_type == "USER_GROUP_MEMBERSHIP":
                        await self._restore_user_group_membership(graph_client, resource, item)
                    elif item.item_type in ("GROUP_MAILBOX_THREAD", "GROUP_MAILBOX_POST"):
                        await self._restore_group_thread_to_conversation(
                            graph_client, resource, item,
                        )
                    else:
                        print(f"[{self.worker_id}] Unknown item type for in-place restore: {item.item_type}")
                        failed_count += 1
                        continue

                    restored_count += 1
                except Exception as e:
                    if passes.retry_later(item, e):
                        continue
                    print(f"[{self.worker_id}] Failed to restore item {item.id}: {e}")
                    item_failed(item.id, item.external_id, item.name, f"{type(e).__name__}: {e}")
                    failed_count += 1
            failed_count += len(passes.left)

            total_teams_skipped += teams_skipped

        manual_actions = _mail_attachment_failure_actions(mail_attachment_failures) + _links_in_body_actions(
            links_in_body) + _sp_list_skip_actions(sp_list_skips)
        if incomplete_calendar_series:
            manual_actions.append(
                f"Cancellation replay was incomplete for {incomplete_calendar_series} restored calendar "
                "series. Review the series for extra occurrences."
            )
        if total_entra_skipped:
            manual_actions.append(f"{total_entra_skipped} selected Entra item(s) are download-only. Export them as JSON.")
        if total_entra_membership_gaps:
            manual_actions.append(
                f"{total_entra_membership_gaps} Entra membership operation(s) could not be completed. Review the affected memberships."
            )
        if total_entra_members_preserved:
            manual_actions.append(f"Preserved {total_entra_members_preserved} live Entra membership(s) outside the backup.")
        if total_entra_members_not_captured:
            manual_actions.append(
                f"Administrative unit membership is not part of the backup ({total_entra_members_not_captured} "
                "administrative unit(s)); their live members were left unchanged."
            )
        if total_entra_members_legacy:
            manual_actions.append(
                f"{total_entra_members_legacy} group(s) came from an older backup without a completeness marker; "
                "missing members were added and no live member was removed."
            )
        if total_teams_skipped:
            manual_actions.append(
                f"{total_teams_skipped} Teams message(s) skipped — Microsoft Graph has no app-only API "
                "to post messages as another user. Export to ZIP and replay manually if needed."
            )

        self._log_sp_list_resume()
        return {
            "restored_count": restored_count,
            "failed_count": failed_count,
            "manual_actions": manual_actions,
            "restore_type": "IN_PLACE",
        }

    async def restore_cross_user(
        self,
        session: AsyncSession,
        items: List[SnapshotItem],
        message: Dict,
        spec: Dict
    ) -> Dict:
        """Restore items to a different user/resource"""
        target_user_id = spec.get("targetUserId") or spec.get("targetResourceId")
        if not target_user_id:
            raise ValueError("targetUserId is required for cross-user restore")

        restored_count = 0
        failed_count = 0
        mail_attachment_failures = 0
        links_in_body = 0
        sp_list_skips: Counter = Counter()

        # Fetch target resource. Accept either a Resource.id (DB UUID,
        # sent by the UI's mailbox picker — unambiguous when multiple
        # resource rows share the same external_id) or a Graph
        # external_id string (legacy payload shape). Status filter is
        # relaxed to include DISCOVERED so a freshly-discovered target
        # that hasn't been backed up yet is still a valid restore
        # destination.
        target_resource = None
        allowed_statuses = ("ACTIVE", "DISCOVERED")
        try:
            target_uuid = uuid.UUID(str(target_user_id))
        except (TypeError, ValueError):
            target_uuid = None
        if target_uuid is not None:
            row = await session.execute(
                select(Resource).where(
                    and_(
                        Resource.id == target_uuid,
                        Resource.status.in_(allowed_statuses),
                    )
                )
            )
            target_resource = row.scalars().first()
        if target_resource is None:
            row = await session.execute(
                select(Resource).where(
                    and_(
                        Resource.external_id == target_user_id,
                        Resource.status.in_(allowed_statuses),
                    )
                )
            )
            target_resource = row.scalars().first()

        if not target_resource:
            raise ValueError(f"Target resource {target_user_id} not found")

        # Get Graph client
        tenant = await session.get(Tenant, target_resource.tenant_id)
        if not tenant:
            raise ValueError("Target tenant not found")

        graph_client = await self.get_graph_client(tenant)

        target_resource_type = target_resource.type.value if hasattr(target_resource.type, "value") else str(target_resource.type)
        if target_resource_type == "POWER_BI":
            return await self._restore_power_bi_items(session, target_resource, items, tenant)

        target_type = target_resource.type.value if hasattr(target_resource.type, "value") else str(target_resource.type)
        mail_items: List[SnapshotItem] = []
        if settings.MAIL_RESTORE_V2_ENABLED and target_type in (
            "MAILBOX", "SHARED_MAILBOX", "ROOM_MAILBOX", "USER_MAIL"
        ):
            remaining: List[SnapshotItem] = []
            for it in items:
                if it.item_type in ("EMAIL", "EMAIL_ATTACHMENT"):
                    mail_items.append(it)
                else:
                    remaining.append(it)
            items = remaining

        if mail_items:
            overwrite = bool(spec.get("overwrite"))
            engine = MailRestoreEngine(
                graph_client,
                target_resource,
                MODE_OVERWRITE if overwrite else MODE_SEPARATE,
                separate_folder_root=spec.get("targetFolder"),
                worker_id=self.worker_id,
                graph_user_id=_mail_graph_user_id(target_resource),
            )
            mail_summary = await engine.run(await self._with_email_attachments(mail_items))
            restored_count += mail_summary["created"] + mail_summary["updated"]
            failed_count += mail_summary["failed"]
            mail_attachment_failures += mail_summary.get("attachments_failed", 0)
            links_in_body += mail_summary.get("links_in_body", 0)

        # Contact cross-user — same batched engine as IN_PLACE. Target
        # user id resolves through _contact_graph_user_id, which strips
        # the tier-2 `:contacts` suffix when the UI happens to pick a
        # USER_CONTACTS row as the destination.
        contact_items: List[SnapshotItem] = []
        if settings.CONTACT_RESTORE_ENGINE_ENABLED and target_type in (
            "MAILBOX", "SHARED_MAILBOX", "ROOM_MAILBOX", "USER_CONTACTS", "ENTRA_USER"
        ):
            remaining_ct: List[SnapshotItem] = []
            for it in items:
                if it.item_type == "USER_CONTACT":
                    contact_items.append(it)
                else:
                    remaining_ct.append(it)
            items = remaining_ct

        if contact_items:
            contact_overwrite = bool(spec.get("overwrite"))
            contact_user_id = _contact_graph_user_id(target_resource)
            ct_engine = ContactRestoreEngine(
                graph_client,
                target_resource,
                mode=CONTACT_MODE_OVERWRITE if contact_overwrite else CONTACT_MODE_SEPARATE,
                graph_user_id=contact_user_id,
                worker_id=self.worker_id,
                separate_folder_root=spec.get("targetFolder"),
                global_sem=_contact_global_sem(),
                per_user_sem=_contact_per_user_sem(contact_user_id),
                max_retries=settings.CONTACT_RESTORE_MAX_RETRIES,
            )
            ct_summary = await ct_engine.run(contact_items)
            restored_count += ct_summary.get("created", 0)
            failed_count += ct_summary.get("failed", 0)

        # OneDrive cross-user v2 — route FILE / ONEDRIVE_FILE items
        # through the streaming engine against the chosen target drive.
        od_items: List[SnapshotItem] = []
        if settings.ONEDRIVE_RESTORE_ENGINE_ENABLED and target_type in (
            "ONEDRIVE", "USER_ONEDRIVE"
        ):
            remaining_od: List[SnapshotItem] = []
            for it in items:
                if it.item_type in ("FILE", "ONEDRIVE_FILE"):
                    od_items.append(it)
                else:
                    remaining_od.append(it)
            items = remaining_od

        if od_items:
            from onedrive_restore import OneDriveRestoreEngine, Mode as OdMode
            # Source resource for blob reads: the item's own snapshot's
            # resource. All items in this handler come from a single
            # restore job, so grab the first item's resource once.
            first_snapshot = await session.get(Snapshot, od_items[0].snapshot_id)
            source_resource_for_blobs = await session.get(
                Resource, first_snapshot.resource_id,
            ) if first_snapshot else target_resource
            od_engine = OneDriveRestoreEngine(
                graph_client=graph_client,
                source_resource=source_resource_for_blobs,
                target_drive_user_id=self._graph_drive_id_for(target_resource),
                tenant_id=str(target_resource.tenant_id),
                mode=OdMode.OVERWRITE if spec.get("overwrite") else OdMode.SEPARATE_FOLDER,
                separate_folder_root=spec.get("targetFolder"),
                worker_id=self.worker_id,
                is_cross_user=True,
            )
            od_summary = await od_engine.run(od_items)
            restored_count += (
                od_summary.get("created", 0)
                + od_summary.get("overwritten", 0)
                + od_summary.get("renamed", 0)
            )
            # 'skipped' = selected but not restored (blob missing /
            # unreadable) — counted as failed, same as the in-place path.
            failed_count += od_summary.get("failed", 0) + od_summary.get("skipped", 0)
            for o in od_summary.get("items", []):
                if o.get("outcome") in ("failed", "skipped"):
                    print(
                        f"[{self.worker_id}] [ONEDRIVE-RESTORE FAIL] "
                        f"ext_id={o.get('external_id')} name={o.get('name')} "
                        f"outcome={o.get('outcome')} reason={o.get('reason')}",
                        flush=True,
                    )

        passes = ThrottlePasses(items)
        async for item in passes:
            try:
                if item.item_type in ("EMAIL",):
                    att_failed = await self._restore_email_to_mailbox(graph_client, target_resource, item, session=session)
                    if att_failed:
                        failed_count += 1
                        mail_attachment_failures += att_failed
                elif self._is_sharepoint_file(target_resource, item):
                    failed_count += await self._restore_file_to_sharepoint(
                        graph_client, target_resource, item, target_site_id=target_resource.external_id,
                        source_site_id=await self._item_source_site_id(session, item), session=session) or 0
                elif item.item_type in ("FILE", "ONEDRIVE_FILE"):
                    failed_count += await self._restore_file_to_onedrive(graph_client, target_resource, item) or 0
                elif item.item_type == "SHAREPOINT_LIST_ITEM" and self._is_sharepoint_list_row(item):
                    column_skips = await self._restore_sharepoint_list_item(
                        graph_client, target_resource, item, target_site_id=target_resource.external_id,
                        source_site_id=await self._item_source_site_id(session, item))
                    sp_list_skips.update(column_skips)
                    failed_count += _sp_list_row_partially_restored(column_skips)
                elif item.item_type in ("SHAREPOINT_FILE",):
                    failed_count += await self._restore_file_to_sharepoint(graph_client, target_resource, item, session=session) or 0
                else:
                    print(f"[{self.worker_id}] Cross-user restore not supported for: {item.item_type}")
                    failed_count += 1
                    continue

                restored_count += 1
            except Exception as e:
                if passes.retry_later(item, e):
                    continue
                print(f"[{self.worker_id}] Failed to cross-restore item {item.id}: {e}")
                item_failed(item.id, item.external_id, item.name, f"{type(e).__name__}: {e}")
                failed_count += 1
        failed_count += len(passes.left)
        self._log_sp_list_resume()

        return {
            "restored_count": restored_count,
            "failed_count": failed_count,
            "manual_actions": _mail_attachment_failure_actions(mail_attachment_failures) + _links_in_body_actions(
                links_in_body) + _sp_list_skip_actions(sp_list_skips),
            "restore_type": "CROSS_USER",
            "target_resource_id": target_user_id,
        }

    async def restore_cross_resource(
        self,
        session: AsyncSession,
        items: List[SnapshotItem],
        message: Dict,
        spec: Dict
    ) -> Dict:
        """Restore items to a different resource type (e.g., mailbox to SharePoint)"""
        target_resource_id = spec.get("targetResourceId")
        if not target_resource_id:
            raise ValueError("targetResourceId is required for cross-resource restore")

        # Similar to cross-user but allows different resource types
        restored_count = 0
        failed_count = 0
        mail_attachment_failures = 0
        sp_list_skips: Counter = Counter()

        target_resource = await session.get(Resource, uuid.UUID(target_resource_id))
        if not target_resource:
            raise ValueError(f"Target resource {target_resource_id} not found")

        tenant = await session.get(Tenant, target_resource.tenant_id)
        if not tenant:
            raise ValueError("Target tenant not found")

        if settings.MAIL_RESTORE_V2_ENABLED and target_resource.type.value in (
                "MAILBOX", "SHARED_MAILBOX", "ROOM_MAILBOX", "USER_MAIL"):
            # Mail goes through the engine, as for CROSS_USER: a resumed job completes it instead of creating
            # every mail again, and it lands in a folder of the target (the backed-up parentFolderId is the
            # source mailbox's: Exchange answers 404 for it anywhere else).
            return {**await self.restore_cross_user(session, items, message, spec), "restore_type": "CROSS_RESOURCE"}

        graph_client = await self.get_graph_client(tenant)

        passes = ThrottlePasses(items)
        async for item in passes:
            try:
                # Restore based on target resource type
                if target_resource.type.value in ("MAILBOX", "SHARED_MAILBOX", "ROOM_MAILBOX", "USER_MAIL"):
                    att_failed = await self._restore_email_to_mailbox(graph_client, target_resource, item, session=session)
                    if att_failed:
                        failed_count += 1
                        mail_attachment_failures += att_failed
                elif target_resource.type.value == "ONEDRIVE":
                    failed_count += await self._restore_file_to_onedrive(graph_client, target_resource, item) or 0
                elif (target_resource.type.value == "SHAREPOINT_SITE" and item.item_type == "SHAREPOINT_LIST_ITEM"
                      and self._is_sharepoint_list_row(item)):
                    column_skips = await self._restore_sharepoint_list_item(
                        graph_client, target_resource, item, target_site_id=target_resource.external_id,
                        source_site_id=await self._item_source_site_id(session, item))
                    sp_list_skips.update(column_skips)
                    failed_count += _sp_list_row_partially_restored(column_skips)
                elif target_resource.type.value == "SHAREPOINT_SITE":
                    failed_count += await self._restore_file_to_sharepoint(
                        graph_client, target_resource, item, target_site_id=target_resource.external_id,
                        source_site_id=await self._item_source_site_id(session, item), session=session) or 0
                else:
                    failed_count += 1
                    continue

                restored_count += 1
            except Exception as e:
                if passes.retry_later(item, e):
                    continue
                print(f"[{self.worker_id}] Failed to cross-restore item {item.id}: {e}")
                item_failed(item.id, item.external_id, item.name, f"{type(e).__name__}: {e}")
                failed_count += 1
        failed_count += len(passes.left)
        self._log_sp_list_resume()

        return {
            "restored_count": restored_count,
            "failed_count": failed_count,
            "manual_actions": _mail_attachment_failure_actions(mail_attachment_failures) + _sp_list_skip_actions(sp_list_skips),
            "restore_type": "CROSS_RESOURCE",
        }

    def _pst_export_item_types(self, spec: Dict):
        """``(PST item types, raw-file item types)`` a PST export of ``spec`` carries; raw files (OneDrive
        etc. from the selected workloads) travel into the final zip as plain blob members."""
        raw_file_types: set = set()
        # Archive is PST-capable (enriched archive → mail writer), so it must
        # NOT fall into raw_file_types — else its opaque MAPI blob would be
        # dumped into the zip as a file instead of converted to a .pst.
        for w in (spec or {}).get("workloads") or []:
            if w not in ("Mail", "Contacts", "Calendar", "Archive"):
                raw_file_types |= self.WORKLOAD_ITEM_TYPES.get(w, set())
        return set((spec or {}).get("pstIncludeTypes") or []), raw_file_types

    async def export_as_pst(
        self,
        session: AsyncSession,
        items: List[SnapshotItem],
        message: Dict,
        spec: Dict,
    ) -> Dict:
        """Export items as PST archive(s) via the bundled pst_convert CLI."""
        import uuid as _uuid
        from shared.azure_storage import azure_storage_manager
        from shared.models import Job as _Job
        from pst_export import PstExportOrchestrator

        _spec = spec or {}
        job_id = str((message or {}).get("jobId") or (message or {}).get("job_id") or "unknown")
        tenant_id = str(getattr(items[0], "tenant_id", "") or "") if items else ""

        # Stream-mode (the production path) passes items=[] and feeds the
        # orchestrator via item_stream_factory. In that case tenant_id is
        # empty here, but we still need a real container — fall back to
        # resolving via the snapshot's resource → tenant. Without this,
        # source_container=="mailbox" (literal), which breaks both the
        # mail body fetch AND the EMAIL_ATTACHMENT bytes download because
        # neither Azure container nor SeaweedFS bucket is named "mailbox".
        if not tenant_id:
            try:
                from sqlalchemy import select as _select
                snap_uuids_for_tenant = (message or {}).get("snapshotIds") or _spec.get("snapshot_ids") or []
                if snap_uuids_for_tenant:
                    import uuid as _uuid_t
                    async with async_session_factory() as _s_t:
                        row = (await _s_t.execute(
                            _select(Resource.tenant_id)
                            .join(Snapshot, Snapshot.resource_id == Resource.id)
                            .where(Snapshot.id == _uuid_t.UUID(str(snap_uuids_for_tenant[0])))
                            .limit(1)
                        )).first()
                        if row and row[0]:
                            tenant_id = str(row[0])
            except Exception as _t_exc:
                print(
                    f"[{self.worker_id}] tenant_id fallback resolution failed "
                    f"(continuing with empty): {type(_t_exc).__name__}: {_t_exc}",
                    flush=True,
                )

        # Candidate containers for mail-bearing exports. Mail bytes have
        # shipped under several workload prefixes over time:
        #   - "email"          — Tier-2 USER_MAIL backups + standalone
        #                        backup_mailbox after the 2026-05-08
        #                        container alignment.
        #   - "mailbox"        — legacy MAILBOX bulk path before alignment.
        #   - "group-mailbox"  — group mailboxes materialised under
        #                        ENTRA_GROUP / DYNAMIC_GROUP backups.
        # Cross-snapshot dedup can leave a USER_MAIL row with a blob_path
        # whose bytes only exist in the legacy "mailbox" container. The
        # PST exporter must therefore try each candidate in order rather
        # than hard-coding "email". The list propagates as `source_container`
        # straight through the orchestrator → writer → download helpers,
        # which now accept a sequence as well as a single string.
        if tenant_id:
            from pst_export import PST_SOURCE_WORKLOADS
            source_container_candidates = tuple(
                azure_storage_manager.get_container_name(tenant_id, w)
                for w in PST_SOURCE_WORKLOADS
            )
        else:
            source_container_candidates = ("mailbox",)
        # Pass the tuple as `source_container`. Existing `: str` annotations
        # are untyped at runtime; the helpers normalise via _normalize_containers.
        source_container = source_container_candidates
        dest_container = (
            azure_storage_manager.get_container_name(tenant_id, "exports")
            if tenant_id else "exports"
        )
        default_shard = azure_storage_manager.get_default_shard()
        try:
            await default_shard.ensure_container(dest_container)
        except Exception as _e:
            print(f"[{self.worker_id}] export_as_pst: ensure_container({dest_container}) failed (non-fatal): {_e}", flush=True)

        async def _update_progress(pct: int) -> None:
            # Fire-and-forget the DB write so it doesn't block the orchestrator
            # on connection pool contention with the outer process_restore_message
            # session. Progress is best-effort; failures are logged not raised.
            async def _do_write():
                try:
                    async with async_session_factory() as s:
                        j = await s.get(_Job, _uuid.UUID(job_id))
                        if j and (j.progress_pct or 0) < pct:  # never backwards (archive conversion ran ahead)
                            j.progress_pct = pct
                            await s.commit()
                except Exception as exc:
                    print(f"[{self.worker_id}] progress update {pct}% failed: {exc}", flush=True)
            import asyncio as _aio
            _aio.create_task(_do_write())

        # Resumability: read/write checkpoint to Job.result["pst_checkpoint"].
        # Survives worker crash — on redelivery the orchestrator skips
        # already-completed groups instead of reprocessing the entire mailbox.
        async def _checkpoint_load():
            try:
                async with async_session_factory() as s:
                    j = await s.get(_Job, _uuid.UUID(job_id))
                    if j and isinstance(j.result, dict):
                        return j.result.get("pst_checkpoint")
            except Exception as exc:
                print(f"[{self.worker_id}] checkpoint load failed: {exc}", flush=True)
            return None

        async def _checkpoint_save(state: Dict) -> None:
            try:
                async with async_session_factory() as s:
                    j = await s.get(_Job, _uuid.UUID(job_id))
                    if j:
                        result = dict(j.result or {})
                        result["pst_checkpoint"] = state
                        j.result = result
                        await s.commit()
            except Exception as exc:
                print(f"[{self.worker_id}] checkpoint save failed: {exc}", flush=True)

        print(f"[{self.worker_id}] export_as_pst ENTER job={job_id} items={len(items)} granularity={_spec.get('pstGranularity','MAILBOX')}", flush=True)

        # Streaming source for items: orchestrator pages through DB rather
        # than receiving a pre-loaded list. Enables 100GB+ mailboxes on
        # memory-constrained pods because at most one batch lives in RAM.
        snapshot_ids_stream = (message or {}).get("snapshotIds") or _spec.get("snapshot_ids") or []
        item_ids_stream = (message or {}).get("itemIds") or _spec.get("item_ids") or []
        folder_paths_stream = _spec.get("folderPaths") or []
        excluded_stream = _spec.get("excludedItemIds") or []
        # Apply workload filter to item types (Mail/Contacts/Calendar/OneDrive
        # checkboxes). The fetcher pulls everything matching this set; the
        # orchestrator then splits PST-bound items from raw-file items
        # (OneDrive files travel into the final zip as plain blob members).
        wl = _spec.get("workloads")
        if wl:
            allowed: set = set()
            for w in wl:
                allowed |= self.WORKLOAD_ITEM_TYPES.get(w, set())
            item_types_filter = allowed
        else:
            item_types_filter = None

        import os as _os
        _batch_size = int(_os.environ.get("PST_FETCH_BATCH_SIZE", "1000"))

        # ── Cross-resource expansion for "Download all" ──────────────────
        # The UI sends ONE snapshot id (the currently-viewed tab), but the
        # workloads may span the user's sibling resources.
        pst_include_types, raw_file_types = self._pst_export_item_types(_spec)
        # Idempotent when process_restore_message already expanded the picks.
        snapshot_ids_stream = await _with_sibling_export_snapshots(
            session, snapshot_ids_stream, pst_include_types | raw_file_types)

        # Resolve human-readable resource label PER RESOURCE (not per
        # snapshot) so all sibling snapshots of the same user collapse
        # to one label — and one PST filename — across the export. We
        # also build the snapshot→resource map the orchestrator needs
        # to group by resource (not snapshot) for MAILBOX/FOLDER
        # granularity. Without this, sibling snapshots produced one
        # PST each instead of one PST per (resource, type).
        resource_label_by_snapshot: Dict[str, str] = {}
        snapshot_to_resource: Dict[str, str] = {}
        resource_label_by_resource: Dict[str, str] = {}
        primary_resource_id: str = ""
        if snapshot_ids_stream:
            try:
                (resource_label_by_snapshot, snapshot_to_resource, resource_label_by_resource,
                 primary_resource_id) = await _export_resource_labels(session, snapshot_ids_stream)
            except Exception as _label_exc:
                print(
                    f"[{self.worker_id}] resource label lookup failed (non-fatal): {_label_exc}",
                    flush=True,
                )

        def _make_stream():
            return self.stream_snapshot_items_by_group(
                async_session_factory,
                snapshot_ids=[str(s) for s in snapshot_ids_stream],
                item_ids=[str(i) for i in item_ids_stream],
                folder_paths=folder_paths_stream,
                excluded_item_ids=excluded_stream,
                item_types=item_types_filter,
                batch_size=_batch_size,
            )

        async def _cancel_check() -> bool:
            try:
                async with async_session_factory() as s:
                    j = await s.get(_Job, _uuid.UUID(job_id))
                    return bool(j and getattr(j, "status", None) == JobStatus.CANCELLED)
            except Exception:
                return False

        # Pre-fetch the EMAIL_ATTACHMENT index keyed by parent EMAIL.external_id.
        # The PST writer streams items in (item_type, external_id) lex order, so
        # an email may flush before its attachment siblings arrive — building
        # the index on the fly would silently drop those attachments. One
        # pre-fetch query bounds memory at ~250 bytes × #attachments
        # (~25 MB even at 100 k attachments) and is bulletproof against the
        # ordering issue. We reuse stream_snapshot_items_by_group with
        # item_types={"EMAIL_ATTACHMENT"} so sibling-snapshot resolution and
        # DISTINCT ON external_id newest-wins behave identically to the main
        # stream.
        # Archive rows convert only once enriched: stage the selection's un-enriched ones now,
        # before the attachment index (enrichment adds ARCHIVE_ATTACHMENT rows) and the stream.
        if snapshot_ids_stream and ("ARCHIVE_ITEM" in pst_include_types or "Archive" in (wl or [])):
            try:
                def _archive_batches():
                    return self.stream_snapshot_items_by_group(
                        async_session_factory,
                        snapshot_ids=[str(s) for s in snapshot_ids_stream],
                        item_ids=[str(i) for i in item_ids_stream],
                        folder_paths=folder_paths_stream,
                        excluded_item_ids=excluded_stream,
                        item_types={"ARCHIVE_ITEM"},
                        batch_size=_batch_size,
                    )
                _to_convert = 0
                async for _batch in _archive_batches():
                    _to_convert += sum(1 for it in _batch if _archive_unconverted(it))
                _tick = self._archive_conversion_progress(job_id, _to_convert) if _to_convert else None
                async for _batch in _archive_batches():
                    await self._enrich_archive_for_export(_batch, on_converted=_tick)
            except Exception as _arc_exc:
                print(f"[{self.worker_id}] [ARCHIVE_EXPORT] staging pass failed (non-fatal): "
                      f"{type(_arc_exc).__name__}: {_arc_exc}", flush=True)

        attachment_index: Dict[str, List[SnapshotItem]] = {}
        if snapshot_ids_stream:
            try:
                async for _batch in self.stream_snapshot_items_by_group(
                    async_session_factory,
                    snapshot_ids=[str(s) for s in snapshot_ids_stream],
                    item_ids=[],            # always pull all attachments for the picked snapshots
                    folder_paths=None,      # parent emails handle folder filtering
                    excluded_item_ids=None,
                    item_types={"EMAIL_ATTACHMENT", "ARCHIVE_ATTACHMENT"},
                    batch_size=_batch_size,
                ):
                    for _att in _batch:
                        _ed = getattr(_att, "extra_data", None) or {}
                        _parent = _ed.get("parent_item_id")
                        if _parent:
                            attachment_index.setdefault(_parent, []).append(_att)
                print(
                    f"[{self.worker_id}] pre-fetched attachment index: "
                    f"{sum(len(v) for v in attachment_index.values())} attachments "
                    f"across {len(attachment_index)} messages",
                    flush=True,
                )
            except Exception as _att_exc:
                print(
                    f"[{self.worker_id}] attachment-index pre-fetch FAILED "
                    f"(continuing without inlined attachments): "
                    f"{type(_att_exc).__name__}: {_att_exc}",
                    flush=True,
                )

        orch = PstExportOrchestrator(
            job_id=job_id,
            items=items,                     # may be empty list (PST stream mode)
            spec=_spec,
            storage_shard=default_shard,
            dest_container=dest_container,
            source_container=source_container,
            tenant_id=tenant_id,
            update_progress=_update_progress,
            checkpoint_loader=_checkpoint_load,
            checkpoint_saver=_checkpoint_save,
            item_stream_factory=_make_stream,
            attachment_index=attachment_index,
        )
        orch.resource_label_by_snapshot = resource_label_by_snapshot
        orch.snapshot_to_resource = snapshot_to_resource
        orch.resource_label_by_resource = resource_label_by_resource
        orch.cancel_check = _cancel_check
        # Per-user rate limit key (PST_RATE_LIMIT_SCOPE=user, the default).
        # Uses the snapshot's resource_id, which corresponds 1:1 with the
        # M365 user/mailbox in the source backup.
        orch.rate_limit_user_key = primary_resource_id
        # Raw-file item types travel into the final zip as plain blob
        # members alongside the PSTs (OneDrive files, SharePoint files).
        orch.raw_file_types = raw_file_types
        # Tenant id needed to resolve per-workload source containers
        # (mail vs files vs sharepoint) at member-build time.
        orch.tenant_id = tenant_id

        result = await orch.run()

        print(f"[{self.worker_id}] export_as_pst DONE job={job_id} pst_count={result.get('pst_count')} status={result.get('status')}", flush=True)

        return {
            "exported_count": result.get("item_counts_by_type", {}).get("EMAIL", 0)
                             + result.get("item_counts_by_type", {}).get("CALENDAR_EVENT", 0)
                             + result.get("item_counts_by_type", {}).get("USER_CONTACT", 0)
                             + result.get("item_counts_by_type", {}).get("ARCHIVE_ITEM", 0),
            "failed_count": sum(result.get("failed_counts_by_type", {}).values()),
            "skipped_count": sum(result.get("skipped_counts_by_type", {}).values()),
            "export_type": "PST",
            "blob_path": result.get("blob_path"),
            "container": result.get("container"),
            "pst_files": result.get("pst_files", []),
            "pst_count": result.get("pst_count", 0),
            "total_size_bytes": result.get("total_size_bytes", 0),
            "granularity": result.get("granularity"),
            "status": result.get("status"),
            "item_counts_by_type": result.get("item_counts_by_type", {}),
            "failed_counts_by_type": result.get("failed_counts_by_type", {}),
            "skipped_counts_by_type": result.get("skipped_counts_by_type", {}),
            "skipped_groups": result.get("skipped_groups", []),
        }

    # Pure tree-navigation rows — folder / list / channel definitions
    # with no content (no blob_path AND no payload in metadata.raw).
    # The frontend includes them in the user's selection so the
    # selection tree renders, but they have nothing to emit into the
    # export. Leaving them in `items` also flips the v2 path's
    # `all(type in file-set)` guard to false → execution falls through
    # to the legacy zipfile loop, which hard-codes an Azure Blob
    # client and breaks on-prem (SeaweedFS) deployments. Strip them
    # before any dispatch so the file-family v2 pipeline stays
    # reachable on SharePoint / Teams / Groups downloads.
    #
    # Note: SHAREPOINT_LIST_ITEM is NOT here. Those are real list rows
    # with their column values in `metadata.raw`; the legacy path
    # serialises them to JSON files inside the ZIP (no blob fetch,
    # so no storage-backend concern).
    _EXPORT_CONTAINER_ONLY_TYPES = frozenset({
        "SHAREPOINT_FOLDER",
        "SHAREPOINT_LIST",
        "TEAMS_CHANNEL_INFO",
        "GROUP_INFO",
    })

    async def export_as_zip(
        self,
        session: AsyncSession,
        items: List[SnapshotItem],
        message: Dict,
        spec: Dict,
        *, _catalogue_read_lease=None, _catalogue_archive=None,
    ) -> Dict:
        """Export items as downloadable ZIP file"""
        if _catalogue_read_lease is None and any(_catalogue_item(item) for item in items):
            from shared.chat_catalogue_gc import catalogue_read_pin
            from shared.chat_catalogue import ChatCatalogueIntegrityError
            snapshot_ids = {item.snapshot_id for item in items if _catalogue_item(item)}
            async with catalogue_read_pin(async_session_factory, snapshot_ids=list(snapshot_ids),
                    owner_kind="export", owner_id=uuid.UUID(str(message["jobId"]))) as lease:
                physical = list((await session.execute(select(SnapshotItem).where(
                    SnapshotItem.id.in_({item.id for item in items})).execution_options(populate_existing=True))).scalars().all())
                if {item.id for item in physical} != {item.id for item in items}:
                    raise ChatCatalogueIntegrityError("selected catalogue export items were removed")
                # Physical rows of an overlay's inherited chats carry the base's id: read them back as the selection's.
                prepared = await self._materialize_catalogue_selection(session, physical, snapshot_ids=list(snapshot_ids),
                    include_children=False)
                if any(_catalogue_item(item) and item.snapshot_id not in snapshot_ids for item in prepared):
                    raise ChatCatalogueIntegrityError("catalogue export snapshot ownership changed")
                with tempfile.TemporaryDirectory(prefix="catalogue-export-") as directory:
                    with open(Path(directory) / "export.zip", "w+b") as archive:
                        return await self.export_as_zip(session, prepared, message, spec,
                            _catalogue_read_lease=lease, _catalogue_archive=archive)
        original_count = len(items)
        # Drop container-only rows early. They're tree-nav markers without
        # a blob; downstream pipelines treat them as corrupted files or
        # bail out of the v2 path altogether. See
        # _EXPORT_CONTAINER_ONLY_TYPES above for the exhaustive list.
        stripped_counts: Dict[str, int] = {}
        keep: List[SnapshotItem] = []
        for it in items:
            it_type = getattr(it, "item_type", None) or ""
            if it_type in self._EXPORT_CONTAINER_ONLY_TYPES:
                stripped_counts[it_type] = stripped_counts.get(it_type, 0) + 1
                continue
            keep.append(it)
        if stripped_counts:
            print(
                f"[{self.worker_id}] export_as_zip dropped "
                f"{sum(stripped_counts.values())} container-only rows "
                f"({stripped_counts}); {len(keep)}/{original_count} items remain",
                flush=True,
            )
        items = keep
        print(f"[{self.worker_id}] export_as_zip ENTER items={len(items)}", flush=True)

        # If the user's selection was entirely container rows, there's
        # nothing to put in the ZIP. The frontend is expected to send the
        # folderPaths alongside itemIds so the resolver expands them —
        # when it doesn't, we'd otherwise produce an empty ZIP silently.
        if not items:
            return {
                "exported_count": 0,
                "failed_count": 0,
                "export_type": (spec or {}).get("exportFormat") or "ZIP",
                "manual_actions": [
                    "Nothing to export — selection contained only folder / list / "
                    "channel container rows. Re-run with folderPaths set so the "
                    "server can expand them to the underlying files."
                ],
            }

        # Entra export v2 fast-path — new section-scoped ZIP pipeline.
        if (
            settings.ENTRA_EXPORT_V2_ENABLED
            and spec.get("entraSections")
            and any(
                it.item_type and it.item_type.startswith("ENTRA_DIR_")
                for it in items
            )
        ):
            return await self._export_entra_zip(session, items, message, spec)
        # ... legacy body continues below unchanged
        # v2 mail export — feature-flagged. Accepts mixed EMAIL + EMAIL_ATTACHMENT
        # selections (e.g. "Download all" with workloads=["Mail"] pulls both
        # types). EMAIL_ATTACHMENT rows are not exported on their own — their
        # bytes are embedded in the parent EML via _build_eml_for_item.
        from shared.config import settings as _mail_export_settings
        # ARCHIVE_ITEM rides the mail path: enrichment stores the Graph message
        # JSON inline on extra_data.raw (exactly like USER_MAIL), and
        # mail_fetch.fetch_message reads that inline raw first — so an enriched
        # archive item builds an EML/MBOX identically, never touching its opaque
        # blob. Un-enriched archive rows have no raw yet → skip them (they export
        # once the enrichment service has staged them; we NUDGE that enrichment
        # below so a re-export succeeds — browse does the same in snapshot-service).
        # We DON'T silently include them — that would emit empty EMLs.
        _MAIL_V2_TYPES = {"EMAIL", "EMAIL_ATTACHMENT", "ARCHIVE_ITEM"}

        def _is_exportable_mail(it):
            t = getattr(it, "item_type", None)
            if t == "EMAIL":
                return True
            if t == "ARCHIVE_ITEM":
                return bool((getattr(it, "extra_data", None) or {}).get("raw"))
            return False
        _to_convert = sum(1 for it in items if getattr(it, "item_type", None) == "ARCHIVE_ITEM"
                          and _archive_unconverted(it))
        await self._enrich_archive_for_export(items, on_converted=self._archive_conversion_progress(
            message.get("jobId"), _to_convert) if _to_convert else None)
        _email_items = [it for it in items if _is_exportable_mail(it)]
        # Un-enriched archive rows can't be exported (opaque blob only) → they get
        # skipped above (not in _email_items). Nudge preview-enrichment for them so
        # a re-export after the preview builds succeeds instead of them staying
        # un-enriched forever. All the detect+skip-log+nudge logic lives in the
        # tested helper (shared/archive_enrichment.py::nudge_unenriched_export);
        # best-effort — a nudge failure must never break the export producing output.
        try:
            from shared import archive_enrichment as _arch_eng
            await _arch_eng.nudge_unenriched_export(
                items, session, message_bus.publish,
                log=lambda _skip, _tot: print(
                    f"[{self.worker_id}] [ARCHIVE_EXPORT] {_skip}/{_tot} archive items "
                    f"not yet enriched — skipped this export (will export once their "
                    f"preview is built)", flush=True),
            )
        except Exception as _e:  # noqa: BLE001
            print(f"[{self.worker_id}] [ARCHIVE_EXPORT] enrich nudge skipped "
                  f"(non-fatal): {type(_e).__name__}", flush=True)
        if (
            _mail_export_settings.EXPORT_MAIL_V2_ENABLED
            and _email_items
            and all(getattr(it, "item_type", None) in _MAIL_V2_TYPES for it in items)
        ):
            # Stamp EMAIL_ATTACHMENT siblings onto their parent EMAIL rows so
            # the EML/MBOX builder embeds file attachments (inline images keep
            # their Content-ID) and nested emails (message/rfc822).
            # referenceAttachment stays skipped. "Download all" selections carry
            # the attachment rows; email-only selections get them pre-fetched
            # from the picked snapshots, as export_as_pst does.
            _eml_att_index: Dict[str, List] = {}
            for _it in items:
                if getattr(_it, "item_type", None) != "EMAIL_ATTACHMENT":
                    continue
                _ed = getattr(_it, "extra_data", None) or {}
                _parent = _ed.get("parent_item_id")
                if _parent:
                    _eml_att_index.setdefault(_parent, []).append(_it)
            _att_snapshot_ids = [str(s) for s in (
                (message or {}).get("snapshotIds") or (spec or {}).get("snapshot_ids") or [])]
            if not _eml_att_index and _att_snapshot_ids:
                _wanted = {getattr(_it, "external_id", None) for _it in _email_items}
                async for _batch in self.stream_snapshot_items_by_group(
                    async_session_factory,
                    snapshot_ids=_att_snapshot_ids,
                    item_ids=[],
                    folder_paths=None,
                    excluded_item_ids=None,
                    item_types={"EMAIL_ATTACHMENT", "ARCHIVE_ATTACHMENT"},
                ):
                    for _att in _batch:
                        _parent = (getattr(_att, "extra_data", None) or {}).get("parent_item_id")
                        if _parent in _wanted:
                            _eml_att_index.setdefault(_parent, []).append(_att)
                print(f"[{self.worker_id}] v2 path: pre-fetched "
                      f"{sum(map(len, _eml_att_index.values()))} attachment rows", flush=True)
            if _eml_att_index:
                for _it in _email_items:
                    _it._email_attachment_items = _eml_att_index.get(_it.external_id, [])
            # Archive rows staging could not convert are failures, not silently shorter output.
            _unconverted = sum(1 for _it in items if getattr(_it, "item_type", None) == "ARCHIVE_ITEM"
                               and not _is_exportable_mail(_it))
            # Drop attachment rows — they're handled inline by the orchestrator.
            items = _email_items
            from mail_export import MailExportOrchestrator
            from shared.azure_storage import azure_storage_manager

            _spec = spec or {}
            fmt = (_spec.get("exportFormat") or (message or {}).get("exportFormat") or "EML").upper()
            include_attachments = bool(_spec.get("includeAttachments", True))
            snapshot_ids = [
                str(s) for s in (
                    (message or {}).get("snapshotIds")
                    or _spec.get("snapshot_ids")
                    or []
                )
            ]
            job_id = str((message or {}).get("jobId") or (message or {}).get("job_id") or "unknown")

            # Task 24 — resumable exports: pull prior checkpoint from Job.result
            # and install a persister that writes back after each folder completes.
            import uuid as _uuid
            from shared.models import Job as _Job

            async def _load_checkpoint():
                async with async_session_factory() as s:
                    j = await s.get(_Job, _uuid.UUID(job_id))
                    if j and isinstance(j.result, dict):
                        return j.result.get("checkpoint")
                    return None

            async def _persist_cp(cp_dict):
                async with async_session_factory() as s:
                    j = await s.get(_Job, _uuid.UUID(job_id))
                    if j:
                        r = dict(j.result or {})
                        r["checkpoint"] = cp_dict
                        j.result = r
                        await s.commit()

            print(f"[{self.worker_id}] v2 path: loading checkpoint", flush=True)
            prior_checkpoint = await _load_checkpoint()
            print(f"[{self.worker_id}] v2 path: checkpoint loaded (exists={prior_checkpoint is not None})", flush=True)

            # Annotate items with the shard index that holds their source data
            # so the orchestrator can group by (folder, shard) — Task 27 (M8).
            for it in items:
                try:
                    s = azure_storage_manager.get_shard_for_resource(
                        str(getattr(it, "resource_id", "") or ""),
                        str(getattr(it, "tenant_id", "") or ""),
                    )
                    it.shard_index = getattr(s, "shard_index", 0)
                except Exception:
                    it.shard_index = 0

            # Container naming follows backup-worker's convention:
            # `backup-{workload}-{tenant_hash}`. Backup-worker's Tier-2 user-mail
            # path (the one the UI uses) writes under workload="email"
            # (backup-worker/main.py:966). Legacy MAILBOX resource path uses
            # "mailbox" (line 1993) — `_fetch_message` falls back to that too.
            tenant_id_for_containers = str(getattr(items[0], "tenant_id", "") or "") if items else ""
            source_container = (
                azure_storage_manager.get_container_name(tenant_id_for_containers, "email")
                if tenant_id_for_containers else "mailbox"
            )
            mailbox_fallback_container = (
                azure_storage_manager.get_container_name(tenant_id_for_containers, "mailbox")
                if tenant_id_for_containers else None
            )
            dest_container = (
                azure_storage_manager.get_container_name(tenant_id_for_containers, "exports")
                if tenant_id_for_containers else "exports"
            )
            print(f"[{self.worker_id}] v2 path: source_container={source_container} fallback={mailbox_fallback_container} dest_container={dest_container}", flush=True)

            # Ensure dest container exists.
            try:
                _default_shard = azure_storage_manager.get_default_shard()
                await _default_shard.ensure_container(dest_container)
            except Exception as _ensure_err:
                print(f"[{self.worker_id}] v2 path: ensure_container({dest_container}) failed (non-fatal): {_ensure_err}", flush=True)

            # Stash fallback container on each item so _fetch_message can retry.
            for it in items:
                it._mailbox_fallback_container = mailbox_fallback_container

            orch = MailExportOrchestrator(
                job_id=job_id,
                snapshot_ids=snapshot_ids,
                items=items,
                shard_manager=azure_storage_manager,
                source_container=source_container,
                dest_container=dest_container,
                parallelism=_mail_export_settings.EXPORT_PARALLELISM,
                split_bytes=_mail_export_settings.EXPORT_MBOX_SPLIT_BYTES,
                block_size=_mail_export_settings.EXPORT_BLOCK_SIZE_BYTES,
                fetch_batch_size=_mail_export_settings.EXPORT_FETCH_BATCH_SIZE,
                queue_maxsize=_mail_export_settings.EXPORT_FOLDER_QUEUE_MAXSIZE,
                format=fmt,
                include_attachments=include_attachments,
                manifest=None,
                checkpoint=prior_checkpoint,
                persist_checkpoint=_persist_cp,
                mbox_inline_limit_bytes=_mail_export_settings.EXPORT_MBOX_INLINE_LIMIT_BYTES,
            )
            import time as _time
            _started = _time.monotonic()
            print(f"[{self.worker_id}] v2 path: acquiring export semaphore", flush=True)
            async with export_slot(self._export_semaphore, job_id, self._export_wait_marker(job_id),
                                   settings.MAX_CONCURRENT_EXPORTS_PER_WORKER):
                print(f"[{self.worker_id}] v2 path: starting orch.run()", flush=True)
                result = await orch.run()
                print(f"[{self.worker_id}] v2 path: orch.run() finished exported={result.get('exported_count')}", flush=True)
            _duration = int(_time.monotonic() - _started)

            # Task 25 — user notification on non-trivial or non-clean exports.
            if _duration >= 60 or result.get("status", "COMPLETED") != "COMPLETED":
                try:
                    from shared.config import settings as _cfg_ns

                    user_email, user_display_name = "", "User"
                    uid = (message or {}).get("userId") or (message or {}).get("user_id")
                    if uid:
                        try:
                            from shared.models import PlatformUser as _PlatformUser
                            async with async_session_factory() as _s2:
                                u = await _s2.get(_PlatformUser, __import__("uuid").UUID(str(uid)))
                                if u:
                                    user_email = getattr(u, "email", "") or ""
                                    user_display_name = (
                                        getattr(u, "display_name", None)
                                        or getattr(u, "name", None)
                                        or user_email
                                        or "User"
                                    )
                        except Exception:
                            pass

                    download_url = f"{_cfg_ns.FRONTEND_URL}/recovery?job={job_id}"
                    # Carries X-Internal-Api-Key and logs a non-2xx reply —
                    # the bare POST used until 2026-10-14 was 401'd every time.
                    await _post_export_notification(
                        f"{_cfg_ns.ALERT_SERVICE_URL}/api/v1/alerts/notify/export-completed",
                        {
                            "user_email": user_email,
                            "user_display_name": user_display_name,
                            "job_id": job_id,
                            "status": result.get("status", "COMPLETED"),
                            "download_url": download_url,
                            "exported_count": result.get("exported_count", 0),
                            "failed_count": result.get("failed_count", 0),
                            "duration_seconds": _duration,
                            "size_bytes": 0,
                        },
                    )
                except Exception as _notify_err:
                    print(f"[restore-worker] export-completed notify failed (non-fatal): {_notify_err}")

            return {
                "exported_count": result["exported_count"],
                "failed_count": result["failed_count"] + _unconverted,
                "export_type": fmt,
                "blob_path": result["blob_path"],
                "manifest": result.get("manifest"),
            }

        # v2 file export — feature-flagged. When EXPORT_ONEDRIVE_V2_ENABLED is on
        # and the selected items are all file-like types, route to
        # FileExportOrchestrator. Supports single-file ORIGINAL raw-stream via
        # the orchestrator's output_mode="raw_single" shortcut.
        # File-family row types routed through FileExportOrchestrator.
        # SHAREPOINT_LIST_ITEM carries its payload in metadata.raw (no
        # object-storage blob); the orchestrator serialises those to
        # inline JSON members inside the same streamed ZIP, so mixed
        # SHAREPOINT_FILE + SHAREPOINT_LIST_ITEM selections assemble in
        # one pass instead of falling back to the legacy Azure-pinned
        # zipfile loop.
        #
        # GROUP_MAILBOX_THREAD / _POST are blob-backed (each thread /
        # post lands as a separate object during backup). Including
        # them here makes Group Mail download round-trip through the
        # streaming ZIP pipeline end-to-end — same shape as SharePoint
        # files. Teams channel message downloads have a dedicated
        # chat-export path (/api/v1/exports/chat → chat-export-worker)
        # that renders HTML/JSON/PDF with reply trees and attachments,
        # so they're intentionally NOT in this set.
        _FILE_V2_TYPES = {
            "FILE", "ONEDRIVE_FILE", "SHAREPOINT_FILE", "FILE_VERSION",
            "SHAREPOINT_LIST_ITEM",
            "GROUP_MAILBOX_THREAD", "GROUP_MAILBOX_POST", "GROUP_MAILBOX_ATTACHMENT",
        }
        from group_post_export import with_attachments
        items = await with_attachments(session, items)
        _file_items = [it for it in items if getattr(it, "item_type", None) in _FILE_V2_TYPES]
        if (
            _mail_export_settings.EXPORT_ONEDRIVE_V2_ENABLED
            and _file_items
            and all(getattr(it, "item_type", None) in _FILE_V2_TYPES for it in items)
        ):
            items = _file_items
            from file_export import FileExportOrchestrator
            from shared.azure_storage import azure_storage_manager

            _spec = spec or {}
            fmt = (_spec.get("exportFormat") or (message or {}).get("exportFormat") or "ZIP").upper()
            snapshot_ids = [
                str(s) for s in (
                    (message or {}).get("snapshotIds")
                    or _spec.get("snapshot_ids")
                    or []
                )
            ]
            job_id = str((message or {}).get("jobId") or (message or {}).get("job_id") or "unknown")

            tenant_id_for_containers = str(getattr(items[0], "tenant_id", "") or "") if items else ""
            source_container = (
                azure_storage_manager.get_container_name(tenant_id_for_containers, "files")
                if tenant_id_for_containers else "files"
            )
            dest_container = (
                azure_storage_manager.get_container_name(tenant_id_for_containers, "exports")
                if tenant_id_for_containers else "exports"
            )
            try:
                _default_shard = azure_storage_manager.get_default_shard()
                await _default_shard.ensure_container(dest_container)
            except Exception as _ensure_err:
                print(f"[{self.worker_id}] v2 file path: ensure_container({dest_container}) failed (non-fatal): {_ensure_err}", flush=True)

            # Annotate items with shard index (M8).
            for it in items:
                try:
                    s = azure_storage_manager.get_shard_for_resource(
                        str(getattr(it, "resource_id", "") or ""),
                        str(getattr(it, "tenant_id", "") or ""),
                    )
                    it.shard_index = getattr(s, "shard_index", 0)
                except Exception:
                    it.shard_index = 0

            # Folder-select intent: spec.preserveTree=true means the user
            # picked a folder (not individual files), so even a 1-item
            # expansion must produce a ZIP that preserves the folder path.
            preserve_tree = bool(
                _spec.get("preserveTree")
                or (message or {}).get("preserveTree")
                or False
            )
            orch = FileExportOrchestrator(
                job_id=job_id,
                snapshot_ids=snapshot_ids,
                items=items,
                shard_manager=azure_storage_manager,
                source_container=source_container,
                dest_container=dest_container,
                parallelism=_mail_export_settings.EXPORT_PARALLELISM,
                block_size=_mail_export_settings.EXPORT_BLOCK_SIZE_BYTES,
                fetch_batch_size=_mail_export_settings.EXPORT_FETCH_BATCH_SIZE,
                export_format=fmt,
                missing_policy=_mail_export_settings.EXPORT_ONEDRIVE_MISSING_POLICY,
                max_file_bytes=_mail_export_settings.EXPORT_ONEDRIVE_MAX_FILE_BYTES,
                path_max_len=_mail_export_settings.EXPORT_ONEDRIVE_PATH_MAX_LEN,
                sanitize_chars=_mail_export_settings.EXPORT_ONEDRIVE_SANITIZE_CHARS,
                preserve_tree=preserve_tree,
            )
            async with export_slot(self._export_semaphore, job_id, self._export_wait_marker(job_id),
                                   settings.MAX_CONCURRENT_EXPORTS_PER_WORKER):
                result = await orch.run()
            return {
                "output_mode": result.get("output_mode"),
                "exported_count": result["exported_count"],
                "failed_count": result["failed_count"],
                "export_format": fmt,
                "blob_path": result.get("blob_path"),
                "container": result.get("container"),
                "source_container": result.get("source_container"),
                "source_blob_path": result.get("source_blob_path"),
                "original_name": result.get("original_name"),
                "content_type": result.get("content_type"),
                "size_bytes": result.get("size_bytes"),
                "manifest": result.get("manifest"),
                **({"manual_actions": result["manual_actions"]} if result.get("manual_actions") else {}),
            }

        zip_buffer = _catalogue_archive if _catalogue_read_lease is not None else io.BytesIO()
        exported_count = 0
        failed_count = 0
        unavailable_count = 0  # chat attachments never captured at backup time (placeholder written)

        # Power Platform package items are binary ZIPs — pack them as .zip inside the
        # outer export ZIP so the user can extract and re-import via the Power Platform
        # UI or a follow-up restore call.
        PACKAGE_TYPES = {"POWER_APP_PACKAGE", "POWER_FLOW_PACKAGE"}

        def _workload_for_item(item_type: str) -> str:
            """Map item_type → container workload for blob download."""
            if item_type.startswith("POWER_BI"): return "power-bi"
            if item_type.startswith("POWER_APP"): return "power-apps"
            if item_type.startswith("POWER_FLOW"): return "power-automate"
            if item_type.startswith("POWER_DLP"): return "power-dlp"
            if item_type.startswith("ARCHIVE_"): return "archive"  # archive_backup.ARCHIVE_WORKLOAD
            if item_type.startswith("PLANNER_"): return "planner"
            if item_type.startswith("TODO_"): return "todo"
            return "files"

        # Per-request export-format selector. Calendar uses ICS | CSV
        # | (fallthrough JSON); other workloads currently ignore this.
        _zip_spec = spec or {}
        fmt = (
            _zip_spec.get("exportFormat")
            or (message or {}).get("exportFormat")
            or ""
        ).upper()

        # Optional folder filter for USER_CONTACT items. Empty/missing = include all.
        contact_folder_filter = set(_zip_spec.get("contactFolders") or [])
        if fmt == "ICS":
            covered_occurrences, ics_exclusions = _ics_series_members(
                items, lambda item: self._get_item_metadata(item).get("raw"),
            )
        else:
            covered_occurrences, ics_exclusions = set(), {}

        # Per-job CSV accumulators (not on self: exports run concurrently).
        calendar_csv_rows: list = []
        contacts_csv_rows: list = []
        with zipfile.ZipFile(zip_buffer, 'w', zipfile.ZIP_DEFLATED) as zip_file:
            for item in items:
                item_done()   # job progress
                if item.id in covered_occurrences:
                    continue
                try:
                    if _catalogue_read_lease is not None:
                        await self._check_catalogue_export_active(message, _catalogue_read_lease)
                    if _catalogue_item(item):
                        unavailable_count += bool(await self._write_catalogue_zip_item(
                            zip_file, item, message, _catalogue_read_lease))
                        exported_count += 1
                        continue
                    metadata = self._get_item_metadata(item)

                    # Binary-backed items (package ZIPs) bypass the JSON-assuming loader
                    if item.item_type in PACKAGE_TYPES:
                        pkg_bytes = await self._load_snapshot_item_bytes(item, _workload_for_item(item.item_type))
                        if pkg_bytes:
                            subdir = "power_apps" if item.item_type == "POWER_APP_PACKAGE" else "power_automate"
                            _arc = f"{subdir}/{_safe_name(item.name or item.external_id)}.zip"
                            assert ".." not in _arc.split("/") and not _arc.startswith("/"), f"unsafe arcname: {_arc!r}"
                            zip_file.writestr(_arc, pkg_bytes)
                            exported_count += 1
                        else:
                            # Package blob missing — the export ZIP would
                            # silently lack this app/flow; count it.
                            print(f"[{self.worker_id}] Failed to export item {item.id}: package blob missing ({item.blob_path})")
                            failed_count += 1
                        continue

                    raw_data = await self._load_snapshot_item_payload(
                        item, _workload_for_item(item.item_type),
                    )

                    # Create file based on item type
                    if item.item_type in ("EMAIL",):
                        # Create EML file
                        eml_content = self._create_eml_from_json(raw_data)
                        _arc = f"emails/{_safe_name(item.name or item.external_id)}.eml"
                        assert ".." not in _arc.split("/") and not _arc.startswith("/"), f"unsafe arcname: {_arc!r}"
                        zip_file.writestr(_arc, eml_content)
                    elif item.item_type in ("FILE", "ONEDRIVE_FILE", "SHAREPOINT_FILE"):
                        # Add file content if available
                        content = raw_data.get("content", json.dumps(raw_data, indent=2))
                        _arc = f"files/{_safe_name(item.name or item.external_id)}.json"
                        assert ".." not in _arc.split("/") and not _arc.startswith("/"), f"unsafe arcname: {_arc!r}"
                        zip_file.writestr(
                            _arc,
                            content if isinstance(content, str) else json.dumps(content, indent=2)
                        )
                    elif item.item_type == "CALENDAR_EVENT":
                        # Honor exportFormat for calendar. ICS = one .ics
                        # per event (Outlook / Google / Apple importable);
                        # CSV = all events aggregated into one
                        # calendar.csv; anything else = JSON fallback.
                        if fmt == "ICS":
                            name = _safe_name(item.name or item.external_id)
                            member = f"calendar/{name}.ics"
                            if member in zip_file.NameToInfo:
                                member = f"calendar/{name}_{item.id}.ics"
                            zip_file.writestr(
                                member,
                                _event_to_ics(raw_data, excluded_starts=ics_exclusions.get(item.id, ())),
                            )
                        elif fmt == "CSV":
                            calendar_csv_rows.append(_event_to_csv_row(raw_data))
                        else:
                            zip_file.writestr(
                                f"calendar/{_safe_name(item.external_id)}.json",
                                json.dumps(raw_data, indent=2),
                            )
                    elif item.item_type == "USER_CONTACT":
                        folder = (
                            (metadata.get("structured") or {}).get("parentFolderName")
                            or getattr(item, "folder_path", None)
                            or "Contacts"
                        )
                        if contact_folder_filter and folder not in contact_folder_filter:
                            continue
                        if fmt == "CSV":
                            contacts_csv_rows.append(
                                _contact_to_csv_row(raw_data, folder)
                            )
                        else:
                            safe_name = _safe_name(item.name or item.external_id)
                            zip_file.writestr(
                                f"contacts/{_contact_zip_dir(folder)}/{safe_name}.vcf",
                                _contact_to_vcard(raw_data, folder=folder,
                                                  photo=await load_contact_photo(item)),
                            )
                    elif item.item_type in ("TEAMS_MESSAGE", "TEAMS_MESSAGE_REPLY", "TEAMS_CHAT_MESSAGE"):
                        # Export Teams message as JSON
                        zip_file.writestr(
                            f"teams_messages/{_safe_name(item.external_id)}.json",
                            json.dumps(raw_data, indent=2)
                        )
                    elif item.item_type.startswith("POWER_BI"):
                        zip_file.writestr(
                            f"power_bi/{_safe_name(item.item_type)}/{_safe_name(item.external_id)}.json",
                            json.dumps(raw_data, indent=2),
                        )
                    elif item.item_type.startswith("POWER_APP"):
                        # Non-package Power App items (e.g. POWER_APP_DEFINITION)
                        zip_file.writestr(
                            f"power_apps/{_safe_name(item.item_type)}/{_safe_name(item.external_id)}.json",
                            json.dumps(raw_data, indent=2),
                        )
                    elif item.item_type.startswith("POWER_FLOW"):
                        zip_file.writestr(
                            f"power_automate/{item.item_type}/{item.external_id}.json",
                            json.dumps(raw_data, indent=2),
                        )
                    elif item.item_type.startswith("POWER_DLP"):
                        zip_file.writestr(
                            f"power_dlp/{item.external_id}.json",
                            json.dumps(raw_data, indent=2),
                        )
                    elif item.item_type.startswith(("PLANNER_", "TODO_")):
                        zip_file.writestr(
                            f"{_workload_for_item(item.item_type)}/{item.item_type}/"
                            f"{_safe_name(item.name)[:80]} {_safe_name(item.external_id)}.json",
                            json.dumps(raw_data, indent=2),
                        )
                    else:
                        # Generic JSON export
                        zip_file.writestr(
                            f"items/{item.item_type}/{item.external_id}.json",
                            json.dumps(raw_data, indent=2)
                        )

                    exported_count += 1
                except Exception as e:
                    if _catalogue_item(item) or isinstance(e, CatalogueExportCancelled):
                        raise
                    print(f"[{self.worker_id}] Failed to export item {item.id}: {e}")
                    failed_count += 1

            # Flush the accumulated CSV rows as a single calendar.csv.
            if calendar_csv_rows:
                import io as _io
                import csv as _csv
                buf = _io.StringIO()
                writer = SafeDictWriter(_csv.DictWriter(
                    buf,
                    fieldnames=[
                        "subject", "start", "end", "isAllDay",
                        "location", "organizer", "attendees",
                        "bodyPreview", "webLink", "id",
                    ],
                    extrasaction="ignore",
                ))
                writer.writeheader()
                for row in calendar_csv_rows:
                    writer.writerow(row)
                zip_file.writestr("calendar/calendar.csv", buf.getvalue())

            # Flush accumulated contact rows as a single contacts.csv.
            if contacts_csv_rows:
                import io as _io2
                import csv as _csv2
                buf2 = _io2.StringIO()
                writer2 = SafeDictWriter(_csv2.DictWriter(
                    buf2,
                    fieldnames=[
                        "displayName", "givenName", "surname", "companyName", "jobTitle",
                        "emails", "businessPhones", "mobilePhone", "homePhones",
                        "imAddresses", "categories", "personalNotes", "birthday", "folder",
                    ],
                    extrasaction="ignore",
                ))
                writer2.writeheader()
                for row in contacts_csv_rows:
                    writer2.writerow(row)
                zip_file.writestr("contacts/contacts.csv", buf2.getvalue())

        zip_buffer.seek(0)
        if _catalogue_read_lease is not None:
            zip_buffer.flush()
            zip_size = Path(zip_buffer.name).stat().st_size
        else:
            zip_bytes = zip_buffer.getvalue()
            zip_size = len(zip_bytes)

        # Upload via the async shard API so the event loop isn't blocked while
        # we ship potentially-hundreds-of-MB to Azure. Auto-create the
        # `exports` container on first use — it's separate from per-tenant
        # backup containers and isn't created by init_db.
        container_name = "exports"
        blob_name = f"{message.get('jobId')}/export_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.zip"

        from shared.azure_storage import azure_storage_manager
        shard = azure_storage_manager.get_default_shard()
        # upload_blob auto-creates the container via _ensure_container.
        upload_metadata = {"job_id": str(message.get("jobId") or ""), "exported_count": str(exported_count)}
        if _catalogue_read_lease is not None:
            blob_name = f"exports/{blob_name}"
            await self._check_catalogue_export_active(message, _catalogue_read_lease)
            upload_result = await self._upload_catalogue_export_artifact(shard, container_name, blob_name,
                zip_buffer.name, zip_size, upload_metadata, message)
            await self._check_catalogue_export_active(message, _catalogue_read_lease)
        else:
            upload_result = await shard.upload_blob(container_name, blob_name, zip_bytes, metadata=upload_metadata)
        if not (isinstance(upload_result, dict) and upload_result.get("success")):
            err = (upload_result or {}).get("error", "unknown") if isinstance(upload_result, dict) else upload_result
            raise RuntimeError(f"export ZIP upload failed: {err}")

        print(f"[{self.worker_id}] export ZIP uploaded: {blob_name} ({zip_size} bytes, {exported_count} items, {failed_count} failed)")
        return {
            "exported_count": exported_count,
            "failed_count": failed_count,
            "export_type": "ZIP",
            "download_url": f"/api/v1/jobs/export/{message.get('jobId')}/download",
            "blob_path": blob_name,
            "file_size": zip_size,
            "unavailable_attachment_count": unavailable_count,
            **({"chat_inventory_format": 1, "chat_catalogue_format": 1,
                "container": container_name, "size_bytes": zip_size,
                "backend_id": upload_result.get("backend_id") or getattr(shard, "backend_id", None),
                "encryption_key_id": upload_result.get("encryption_key_id")} if _catalogue_read_lease is not None else {}),
        }

    async def _upload_catalogue_export_artifact(self, shard, container, path, filename, size, metadata, message):
        """Default export route with explicit tenant crypto; never mutate a shared facade."""
        from shared.chat_capture_storage import upload_catalogue_export_artifact
        return await upload_catalogue_export_artifact(session_factory=async_session_factory,
            job_id=message["jobId"], shard=shard, container=container, path=path,
            filename=filename, size=size, metadata=metadata)

    async def _check_catalogue_export_active(self, message, lease):
        lease.assert_valid()
        async with async_session_factory() as session:
            status = await session.scalar(select(Job.status).where(Job.id == uuid.UUID(str(message["jobId"]))))
        if status not in {JobStatus.RUNNING, JobStatus.RETRYING}:
            raise CatalogueExportCancelled("catalogue export is no longer active")

    async def _write_catalogue_zip_item(self, archive, item, message, lease):
        from shared.chat_catalogue import ChatCatalogueIntegrityError
        from shared.chat_catalogue_identity import qualified_chat_item_key, source_unavailable_note
        from shared.storage.router import router
        if lease is None:
            raise ChatCatalogueIntegrityError("catalogue export has no read lease")
        metadata = self._get_item_metadata(item)
        child = item.item_type in {"CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"}
        chat_id = metadata.get("chat_id") if child else metadata.get("chatId")
        key = qualified_chat_item_key(chat_id, item.item_type, item.external_id,
            item.parent_external_id if child else None)
        base = f"catalogue/{item.snapshot_id}/{key}"
        if not child:
            raw = metadata.get("raw")
            if not isinstance(raw, dict):
                raise ChatCatalogueIntegrityError("captured message payload is unavailable")
            archive.writestr(base + ".json", json.dumps(raw, ensure_ascii=False, indent=2))
            return
        inline = metadata.get("inline_b64")
        unavailable = source_unavailable_note(metadata)
        if unavailable is not None and inline is None and not item.blob_path:
            archive.writestr(base + ".UNAVAILABLE.txt", unavailable)
            return True
        if inline is None and not item.blob_path:
            content_type = metadata.get("content_type") or ""
            pointer = content_type in {"messageReference", "forwardedMessageReference", "meetingReference"}
            card = content_type.startswith("application/vnd.microsoft.card.")
            if (metadata.get("resolved") or item.item_type == "CHAT_HOSTED_CONTENT" or
                    (not (pointer or card) and (metadata.get("content_url") or content_type in {"reference", "fileAttachment"}))):
                raise ChatCatalogueIntegrityError("required captured attachment bytes are unavailable")
            archive.writestr(base + ".metadata.json", json.dumps({"captured_attachment_metadata": metadata},
                ensure_ascii=False, indent=2))
            return
        name = _safe_name(item.name or item.external_id)
        target = base + "/" + ("attachment" if name in {".", ".."} else name)
        if inline is not None:
            data = base64.b64decode(inline, validate=True)
            async def stream():
                yield data
            source = stream()
        else:
            if not metadata.get("container") or not item.backend_id:
                raise ChatCatalogueIntegrityError("captured attachment storage route is incomplete")
            from shared.chat_capture_storage import open_chat_blob_store, suspect_content
            source = open_chat_blob_store(router, item.backend_id, tenant_id=item.tenant_id,
                source_resource_id=metadata.get("source_resource_id")).download_stream(metadata["container"], item.blob_path)
        checksum, size = hashlib.sha256(), 0
        try:
            with archive.open(target, "w", force_zip64=True) as entry:
                async for chunk in lease.guard(source):
                    await self._check_catalogue_export_active(message, lease)
                    entry.write(chunk)
                    checksum.update(chunk)
                    size += len(chunk)
            if size != item.content_size or checksum.hexdigest() != metadata.get("sha256"):
                raise ChatCatalogueIntegrityError("captured attachment checksum or size differs during export")
        except Exception:
            if inline is None:
                await suspect_content(async_session_factory, metadata.get("object_id"))
            raise

    async def _export_entra_zip(self, session, items, message, spec) -> Dict:
        """Section-grouped Entra ZIP export. Groups items by UI section
        label (splitting multi-bucket item_types into per-file labels),
        runs EntraExportPipeline, uploads the resulting ZIP to the same
        export blob path everything else uses. Returns the job result
        dict with manifest + download url."""
        from entra_export import EntraExportPipeline

        snapshot_id = (message.get("snapshotIds") or [""])[0]
        fmt = (spec.get("format") or "json").lower()
        include_nested = bool(spec.get("includeNestedDetail", False))
        sections = spec.get("entraSections") or []

        # Map item_type + bucket to the UI section file label used in
        # EntraExportPipeline._CSV_COLUMNS / ZIP filenames.
        label_of_item_type = {
            "ENTRA_DIR_USER": "users",
            "ENTRA_DIR_GROUP": "groups",
            "ENTRA_DIR_ROLE": "roles",
            "ENTRA_DIR_APPLICATION": "applications",   # split by _app_bucket below
            "ENTRA_DIR_SECURITY": "conditional_access_policies",  # split by _sec_bucket
            "ENTRA_DIR_ADMIN_UNIT": "admin_units",
            "ENTRA_DIR_INTUNE": "intune_compliance",   # split by _intune_bucket
            "ENTRA_DIR_AUDIT": "audit_logs",           # split by _audit_bucket
        }
        section_items: Dict[str, List[SnapshotItem]] = {}
        for it in items:
            if not (it.item_type and it.item_type.startswith("ENTRA_DIR_")):
                continue
            ed = it.extra_data or {}
            raw = ed.get("raw") or {}
            if it.item_type == "ENTRA_DIR_APPLICATION":
                bucket = raw.get("_app_bucket") or ed.get("_app_bucket")
                label = "service_principals" if bucket == "Enterprise Applications" else "applications"
            elif it.item_type == "ENTRA_DIR_SECURITY":
                b = raw.get("_sec_bucket") or ed.get("_sec_bucket")
                label = {
                    "Conditional Access": "conditional_access_policies",
                    "Authentication Contexts": "auth_contexts",
                    "Authentication Strengths": "auth_strengths",
                    "Named Locations": "named_locations",
                    "Policies": "security_defaults",
                    "Risky Users": "risky_users",
                    "Alerts": "security_alerts",
                }.get(b, "conditional_access_policies")
            elif it.item_type == "ENTRA_DIR_INTUNE":
                b = raw.get("_intune_bucket") or ed.get("_intune_bucket")
                label = {
                    "Devices": "intune_devices",
                    "Compliance Policies": "intune_compliance",
                    "Configuration Profiles": "intune_configuration",
                }.get(b, "intune_compliance")
            elif it.item_type == "ENTRA_DIR_AUDIT":
                b = raw.get("_audit_bucket") or ed.get("_audit_bucket")
                label = "sign_in_logs" if b == "Sign-In Logs" else "audit_logs"
            else:
                label = label_of_item_type.get(it.item_type, "other")
            if sections and not self._entra_section_matches(label, sections):
                continue
            section_items.setdefault(label, []).append(it)

        pipeline = EntraExportPipeline(
            snapshot_id=snapshot_id, format=fmt, include_nested_detail=include_nested,
        )
        buf = io.BytesIO()
        manifest = pipeline.build_zip(buf, section_items)
        zip_bytes = buf.getvalue()

        # Upload using the same path the legacy export uses.
        upload_meta = await self._publish_entra_zip(session, message, zip_bytes)
        return {
            "exported_count": sum(manifest["counts"].values()),
            "export_type": "ZIP",
            "entra": True,
            "manifest": manifest,
            # The /api/v1/jobs/export/{job_id}/download endpoint reads
            # these specific keys off Job.result to locate the blob.
            # Keeping the same contract as the legacy exporter so the
            # download path works without modification.
            "blob_path": upload_meta["blob_path"],
            "container": upload_meta["container"],
            "download_url": upload_meta["download_url"],
        }

    @staticmethod
    def _entra_section_matches(file_label: str, ui_sections: List[str]) -> bool:
        """True when a section's output file_label falls under one of
        the top-level UI sections the user selected."""
        ui = {s.lower() for s in ui_sections}
        groups = {
            "users": {"users"},
            "groups": {"groups"},
            "roles": {"roles"},
            "applications": {"applications", "service_principals"},
            "security": {
                "conditional_access_policies", "auth_contexts",
                "auth_strengths", "named_locations", "security_defaults",
                "risky_users", "security_alerts",
            },
            "adminunits": {"admin_units"},
            "intune": {"intune_devices", "intune_compliance", "intune_configuration"},
            "audit": {"audit_logs", "sign_in_logs"},
        }
        for top in ui:
            if file_label in groups.get(top, set()):
                return True
        return False

    async def _publish_entra_zip(self, session, message, zip_bytes: bytes) -> Dict[str, str]:
        """Write the Entra export ZIP into blob storage and return a
        dict with {blob_path, container, download_url} — the first two
        are what /api/v1/jobs/export/{id}/download expects on
        Job.result to locate the blob."""
        container_name = "exports"
        job_id = str(message.get("jobId") or uuid.uuid4())
        blob_name = f"{job_id}/entra_export_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.zip"
        try:
            shard = azure_storage_manager.get_default_shard()
            upload_result = await shard.upload_blob(
                container_name, blob_name, zip_bytes,
                metadata={"job_id": job_id, "entra_export": "true"},
            )
            if not (isinstance(upload_result, dict) and upload_result.get("success")):
                err = (upload_result or {}).get("error", "unknown") if isinstance(upload_result, dict) else upload_result
                print(f"[{self.worker_id}] [ENTRA-EXPORT] upload failed: {err}")
                return {"blob_path": "", "container": container_name, "download_url": ""}
        except Exception as e:
            print(f"[{self.worker_id}] [ENTRA-EXPORT] upload failed: {type(e).__name__}: {e}")
            return {"blob_path": "", "container": container_name, "download_url": ""}
        print(f"[{self.worker_id}] [ENTRA-EXPORT] uploaded {len(zip_bytes)} bytes to {container_name}/{blob_name}")
        return {
            "blob_path": blob_name,
            "container": container_name,
            "download_url": f"/api/v1/jobs/export/{job_id}/download",
        }

    async def export_download(
        self,
        session: AsyncSession,
        items: List[SnapshotItem],
        message: Dict,
        spec: Dict
    ) -> Dict:
        """Export items as direct download (JSON)"""
        if any(_catalogue_item(item) for item in items):
            # Binary content belongs in a downloadable artifact; storing
            # base64 in Job.result scales RAM and database size with it.
            return await self.export_as_zip(session, items, message, spec)
        export_data = []
        failed_count = 0
        for item in items:
            metadata = self._get_item_metadata(item)
            try:
                raw_data = await self._load_snapshot_item_payload(
                    item,
                    "power-bi" if item.item_type.startswith("POWER_BI") else "files",
                )
            except Exception as e:
                # Missing/unreadable blob — count it instead of shipping
                # an empty content body as success.
                print(f"[{self.worker_id}] Failed to export item {item.id}: {e}")
                failed_count += 1
                continue
            export_data.append({
                "id": str(item.id),
                "type": item.item_type,
                "name": item.name,
                "external_id": item.external_id,
                "content": raw_data,
                "structured_metadata": metadata.get("structured", {}),
            })

        return {
            "exported_count": len(export_data),
            "failed_count": failed_count,
            "export_type": "JSON",
            "data": export_data,
        }

    # ==================== Low-Level Restore Methods ====================

    async def _restore_email_to_mailbox(
        self,
        graph_client: GraphClient,
        resource: Resource,
        item: SnapshotItem,
        session: Optional[AsyncSession] = None,
    ):
        """Restore email to Exchange mailbox via MIME import.

        Legacy fallback (used when ``MAIL_RESTORE_V2_ENABLED`` is off).
        Previously POSTed a JSON payload to ``/users/{id}/messages`` which
        made Graph create the row as a draft with ``sender unknown`` and
        silently dropped every attachment. We now rebuild the RFC-822
        MIME — headers, body, inline and regular attachments — and POST
        it so Graph imports it with ``isDraft=false``, the original
        ``From``/``Sender``/``Date`` preserved, and every attachment's
        ``Content-ID`` intact so inline images render.
        """
        from mail_restore import MailRestoreEngine

        # Raises MailRawUnavailable for a body-in-blob row whose blob is gone: never POST an empty body.
        if raw_in_blob(item):
            await with_item_resource(item, factory=async_session_factory)
        _body_tenant = str(getattr(item, "tenant_id", None) or getattr(resource, "tenant_id", None))
        raw_data = await load_mail_raw(item, email_blob_reader(
            lambda: azure_storage_manager.get_shard_for_item(item), _body_tenant))
        user_id = _mail_graph_user_id(resource)   # USER_MAIL rows carry a ':mail' suffix

        from mail_fetch import mailbox_attachment_bytes
        from sqlalchemy import func, or_

        # Restrict the query before materializing rows. A legacy restore used to fetch
        # the entire mailbox's attachment inventory separately for every message.
        att_items = []
        if session is not None:
            from shared.snapshot_reuse import items_scope
            att_stmt = select(SnapshotItem).where(
                await items_scope(session, item.snapshot_id),
                SnapshotItem.item_type == "EMAIL_ATTACHMENT",
                SnapshotItem.tenant_id == item.tenant_id,
                SnapshotItem.is_deleted.is_not(True),
                or_(SnapshotItem.parent_external_id == item.external_id,
                    SnapshotItem.extra_data["parent_item_id"].as_string() == item.external_id,
                    func.split_part(SnapshotItem.external_id, "::", 1) == item.external_id),
            )
            rows = (await session.execute(att_stmt)).scalars().all()
            att_items = [r for r in rows if attachment_parent(r) == item.external_id]

        attachments_with_bytes = []
        att_failed = 0
        for att in att_items:
            ed = att.extra_data or {}
            if "referenceattachment" in (ed.get("attachment_kind") or "").lower():
                attachments_with_bytes.append((att, None))
                continue
            try:
                blob_bytes = await mailbox_attachment_bytes(att, _body_tenant)
                if blob_bytes is None:
                    att_failed += 1
                else:
                    attachments_with_bytes.append((att, blob_bytes))
            except Exception as exc:
                print(f"[{self.worker_id}] attachment read failed: {type(exc).__name__}")
                att_failed += 1

        # Hybrid JSON-create + extended-property overlay — same path
        # MailRestoreEngine uses. Message lands non-draft with original
        # sender and attachments.
        target_folder = raw_data.get("parentFolderId") or "inbox"
        payload = {
            k: raw_data[k] for k in (
                "subject", "body", "toRecipients", "ccRecipients", "bccRecipients",
                "replyTo", "sentDateTime", "receivedDateTime", "internetMessageId",
                "importance", "isRead", "flag", "categories",
            ) if k in raw_data
        }
        new_id = await graph_client.json_create_non_draft_message(
            user_id, target_folder, payload,
        )
        if not new_id:
            raise RuntimeError(f"mail create returned no message id for item {item.id}")

        lost = await MailRestoreEngine.restore_sender_and_dates(
            graph_client, user_id, new_id, raw_data, self.worker_id)
        if lost:   # counted like a lost attachment: the message is restored AND failed
            item_failed(item.id, item.external_id, getattr(item, "name", None), "; ".join(lost))
            att_failed += len(lost)

        # Replay attachments (inline + regular) against the new message.
        for att, blob_bytes in attachments_with_bytes:
            ed = att.extra_data or {}
            kind = (ed.get("attachment_kind") or "").lower()
            try:
                if "itemattachment" in kind:
                    import json as _json
                    inner = _json.loads(blob_bytes.decode("utf-8"))
                    if not isinstance(inner, dict) or not inner:
                        att_failed += 1
                        continue
                    await MailRestoreEngine._throttled(lambda: graph_client.post_small_attachment(user_id, new_id, {
                        "@odata.type": "#microsoft.graph.itemAttachment",
                        "name": att.name or "attachment",
                        "item": inner,
                    }))
                elif "referenceattachment" in kind:
                    source_url = ed.get("source_url")
                    if not source_url:
                        att_failed += 1
                        continue
                    await MailRestoreEngine._throttled(lambda: graph_client.post_link_attachment(
                        user_id, new_id, att.name or "attachment", source_url, ed.get("link")))
                else:
                    import base64 as _b64
                    att_payload = {
                        "@odata.type": "#microsoft.graph.fileAttachment",
                        "name": att.name or "attachment",
                        "contentType": ed.get("content_type") or "application/octet-stream",
                        "isInline": bool(ed.get("is_inline")),
                        "contentBytes": _b64.b64encode(blob_bytes).decode("ascii"),
                    }
                    cid = ed.get("content_id") or ed.get("contentId")
                    if cid:
                        att_payload["contentId"] = cid.strip("<>")
                    await MailRestoreEngine._throttled(
                        lambda: graph_client.post_small_attachment(user_id, new_id, att_payload))
            except Exception as e:
                print(f"[{self.worker_id}] attachment replay failed {att.name}: {type(e).__name__}: {e}")
                provider_error.note(e, "restore_mail_attachment", item=getattr(att, "id", None))
                att_failed += 1
        return att_failed

    @staticmethod
    def _conflict_path_prefix(conflict_mode: str) -> str:
        """Build the path prefix used by SEPARATE_FOLDER mode. Empty string for
        OVERWRITE — landing path is the original location."""
        if conflict_mode == "SEPARATE_FOLDER":
            return f"Restored by TM/{restore_day()}/"
        return ""

    @staticmethod
    def _graph_drive_id_for(resource: Resource) -> str:
        """Resolve the real Graph drive id for a OneDrive-like resource.

        USER_ONEDRIVE rows store the drive id in ``extra_data.drive_id``
        and keep ``external_id`` as a composite ``{userId}:onedrive``
        scoped to this product (see GraphClient.discover per-user OneDrive).
        ONEDRIVE rows have ``external_id`` already set to the Graph drive
        id. We fall back to ``external_id`` when metadata is absent so
        either shape works.
        """
        md = getattr(resource, "extra_data", None) or {}
        drive_id = md.get("drive_id") if isinstance(md, dict) else None
        return drive_id or resource.external_id

    async def _resolve_onedrive_target_user(
        self,
        session: AsyncSession,
        source_resource: Resource,
        spec: Dict,
    ) -> tuple[str, bool]:
        """Return (target_drive_id, is_cross_user) for a OneDrive
        restore. ``spec.targetUserId`` is the DB UUID of the target
        OneDrive resource row. Unset → restore into the source's own
        drive. Cross-tenant targets raise."""
        target_uuid = spec.get("targetUserId")
        if not target_uuid:
            return self._graph_drive_id_for(source_resource), False
        target_res = await session.get(Resource, uuid.UUID(str(target_uuid)))
        if not target_res:
            raise ValueError(f"targetUserId {target_uuid} not found")
        target_type = target_res.type.value if hasattr(target_res.type, "value") else str(target_res.type)
        if target_type not in ("ONEDRIVE", "USER_ONEDRIVE"):
            raise ValueError(
                f"targetUserId {target_uuid} is not a OneDrive resource (got {target_type})"
            )
        if target_res.tenant_id != source_resource.tenant_id:
            raise ValueError("Cross-tenant restore is not supported")
        return self._graph_drive_id_for(target_res), (target_res.id != source_resource.id)

    async def _restore_file_to_onedrive(
        self,
        graph_client: GraphClient,
        resource: Resource,
        item: SnapshotItem,
        conflict_mode: str = "SEPARATE_FOLDER",
    ):
        """Per-item shim kept for the narrow set of callers that bypass
        the engine (single-item test paths, legacy handlers). Delegates
        to ``OneDriveRestoreEngine.upload_one`` so no caller lands on a
        stale broken path.
        """
        from onedrive_restore import OneDriveRestoreEngine, Mode as OdMode

        engine = OneDriveRestoreEngine(
            graph_client=graph_client,
            source_resource=resource,
            target_drive_user_id=self._graph_drive_id_for(resource),
            tenant_id=str(resource.tenant_id),
            mode=OdMode.OVERWRITE if conflict_mode == "OVERWRITE" else OdMode.SEPARATE_FOLDER,
            separate_folder_root=(
                f"Restored by TM/{restore_day()}"
                if conflict_mode != "OVERWRITE" else None
            ),
            worker_id=self.worker_id,
            is_cross_user=False,
        )
        outcome = await engine.upload_one(item)
        # 'skipped' (blob missing) must raise too — the per-item caller
        # counts restored_count on a clean return, which would report a
        # not-restored file as success.
        if outcome.outcome in ("failed", "skipped"):
            raise RuntimeError(outcome.reason or "onedrive restore failed")
        if outcome.reason:   # there, without its dates
            item_failed(outcome.item_id, outcome.external_id, outcome.name, outcome.reason)
        return int(bool(outcome.reason))

    async def _read_sharepoint_file_bytes(self, item: SnapshotItem) -> Optional[bytes]:
        """Fetch a SharePoint item's captured bytes from object storage.

        Mirrors ``OneDriveRestoreEngine._read_blob_bytes``. SharePoint
        bytes have shipped under two containers: drive-walked files go
        through ``backup_single_file`` → the "files" container, while
        REST-walked catalog/list files land in "sharepoint" — so both
        are tried. Returns None when the item has no blob or the blob
        is unreadable in either container.
        """
        blob_path = getattr(item, "blob_path", None)
        if not blob_path:
            return None
        tenant_id = str(item.tenant_id)
        shard = azure_storage_manager.get_shard_for_item(await with_item_resource(item))
        for workload in ("files", "sharepoint"):
            container = azure_storage_manager.get_container_name(tenant_id, workload)
            try:
                data = await shard.download_blob(container, blob_path)
            except Exception as exc:
                print(
                    f"[{self.worker_id}] [SP-RESTORE] blob read "
                    f"{container}/{blob_path} failed: {type(exc).__name__}: {exc}",
                    flush=True,
                )
                continue
            if data is not None:
                return data
        return None

    async def _sharepoint_blob_location(
        self, item: SnapshotItem,
    ) -> Optional[Tuple[str, int]]:
        """Probe which container holds the item's captured bytes and the
        blob's authoritative size — WITHOUT downloading it. Same
        two-container search as ``_read_sharepoint_file_bytes``.

        Returns ``(container, size)``, or None only when the blob is
        CONFIRMED absent in both containers. A probe error with no hit
        RAISES: treating "probe failed" as "blob missing" would silently
        route a multi-GB file back onto the fully-buffered fallback —
        the exact OOM this path exists to prevent (ITO-10282). Uses the
        strict ``head_blob`` (None only on 404) where the shard provides
        it.
        """
        blob_path = getattr(item, "blob_path", None)
        if not blob_path:
            return None
        tenant_id = str(item.tenant_id)
        shard = azure_storage_manager.get_shard_for_item(await with_item_resource(item))
        probe = getattr(shard, "head_blob", None) or shard.get_blob_properties
        probe_errors: List[str] = []
        for workload in ("files", "sharepoint"):
            container = azure_storage_manager.get_container_name(tenant_id, workload)
            try:
                props = await probe(container, blob_path)
            except Exception as exc:
                print(
                    f"[{self.worker_id}] [SP-RESTORE] blob head "
                    f"{container}/{blob_path} failed: {type(exc).__name__}: {exc}",
                    flush=True,
                )
                probe_errors.append(f"{container}: {type(exc).__name__}: {exc}")
                continue
            if props is not None:
                return container, int(props.get("size") or 0)
        if probe_errors:
            raise RuntimeError(
                f"blob HEAD failed for {item.item_type} {item.external_id} "
                f"({blob_path}) — cannot pick a size regime safely: "
                + " | ".join(probe_errors)
            )
        return None

    async def _iter_sharepoint_blob_stream(
        self, item: SnapshotItem, container: str, chunk_size: int,
    ):
        """Async-iterate a SharePoint item's captured bytes in bounded
        chunks, feeding the streaming uploadSession so a multi-GB file
        never materialises in worker RAM (ITO-10282)."""
        shard = azure_storage_manager.get_shard_for_item(await with_item_resource(item))
        async for chunk in shard.download_blob_stream(
            container, item.blob_path, chunk_size=chunk_size,
        ):
            if chunk:
                yield chunk

    async def _item_source_site_id(self, session, item) -> Optional[str]:
        """The SharePoint site an item was captured from (cross-resource restores only know the target)."""
        cache = self.__dict__.setdefault("_snapshot_source_sites", {})
        if item.snapshot_id not in cache:
            snap = await session.get(Snapshot, item.snapshot_id)
            source = await session.get(Resource, snap.resource_id) if snap else None
            cache[item.snapshot_id] = source.external_id if source else None
        return cache[item.snapshot_id]

    @staticmethod
    def _is_sharepoint_file(resource, item) -> bool:
        """Library files (item_type FILE) of a SharePoint site restore into SharePoint, not OneDrive."""
        kind = getattr(getattr(resource, "type", None), "value", getattr(resource, "type", None))
        return str(kind) == "SHAREPOINT_SITE" and item.item_type in ("FILE", "SHAREPOINT_FILE")

    async def _sharepoint_library_root(self, session, item) -> Optional[str]:
        """Server-relative root folder ('/sites/X/SiteAssets') of the library a list-pass row came from,
        from that list's row in the same snapshot. None for library (drive) rows or without a session."""
        list_id = self._get_item_metadata(item).get("list_id")
        if session is None or not list_id:
            return None
        cache = self.__dict__.setdefault("_sp_library_roots", {})
        key = (item.snapshot_id, list_id)
        if key not in cache:
            from urllib.parse import unquote, urlparse
            from shared.snapshot_reuse import items_scope
            md = await session.scalar(select(SnapshotItem.extra_data).where(
                await items_scope(session, item.snapshot_id), SnapshotItem.external_id == list_id,   # an overlay inherits it
                SnapshotItem.item_type == "SHAREPOINT_LIST").limit(1))
            url = (md or {}).get("web_url")
            cache[key] = unquote(urlparse(url).path).rstrip("/") if url else None
        return cache[key]

    @staticmethod
    def _sharepoint_library_and_folder(item, library_root: Optional[str] = None) -> Tuple[Optional[str], str]:
        """'{site}/lists/{library}/sub' -> (library, 'sub'); Graph paths ('/drive(s)/.../root:/sub') -> (None, 'sub').
        List-pass rows keep the library's URL folder in their trail ('Site Assets/SiteAssets/sub'); with the
        library's root folder known, 'sub' comes from the file's server-relative URL instead."""
        folder = (getattr(item, "folder_path", None) or "").strip()
        if "/lists/" in folder and not folder.startswith("/"):
            library, _, sub = folder.split("/lists/", 1)[1].partition("/")
            url = (getattr(item, "extra_data", None) or {}).get("server_relative_url") or ""
            parent = url.rsplit("/", 1)[0]
            if library_root and (parent.lower() + "/").startswith(library_root.lower() + "/"):
                sub = parent[len(library_root):]
            return library or None, sub.strip("/")
        if "root:" in folder:
            folder = folder.split("root:", 1)[1]
        return None, folder.strip("/")

    async def _sharepoint_restore_drive(self, graph_client, item, site_id: str, same_site: bool,
                                        library: Optional[str]) -> Optional[str]:
        """The library (drive) to restore into: the captured drive or list on the same site; on another
        site, the library with the same name. None = the site's default library (legacy rows)."""
        md = self._get_item_metadata(item)
        structured = md.get("structured") or {}
        if same_site and structured.get("drive_id"):
            return structured["drive_id"]
        graph_site = site_id.replace("/", ",")
        cache = self.__dict__.setdefault("_sp_list_drive_ids", {})
        list_id = md.get("list_id") if same_site else None
        if not list_id and library:
            list_id = await self._sharepoint_list_id_by_name(graph_client, site_id, library)
        if not list_id:
            return None
        key = (site_id, "drive", list_id)
        if key not in cache:
            cache[key] = (await graph_client._get(f"{graph_client.GRAPH_URL}/sites/{graph_site}/lists/{list_id}/drive")).get("id")
        return cache[key]

    async def _sharepoint_list_id_by_name(self, graph_client, site_id: str, name: Optional[str]) -> Optional[str]:
        """The id of the site's list or library with this display name (system lists included), cached per site."""
        if not name:
            return None
        cache = self.__dict__.setdefault("_sp_list_drive_ids", {})
        key = (site_id, "name", name)
        if key not in cache:
            lists = (await graph_client._get(f"{graph_client.GRAPH_URL}/sites/{site_id.replace('/', ',')}/lists",
                                             params={"$select": "id,displayName,system", "$top": "999"})).get("value") or []
            cache[key] = next((l["id"] for l in lists if l.get("displayName") == name), None)
        return cache[key]

    @staticmethod
    def _is_sharepoint_list_row(item) -> bool:
        """A list-pass row that is a real list item, not a library file whose bytes were not captured
        (those keep their file metadata, or sit in a library template, and stay on the file path)."""
        md = getattr(item, "extra_data", None) or {}
        return not md.get("file") and str(md.get("template") or "").lower() not in _SP_LIBRARY_TEMPLATES

    @staticmethod
    def _sp_list_item_fields(columns_text: Optional[Dict[str, Any]], column_defs: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Graph listItem fields from a row's captured FieldValuesAsText: only the target list's writable,
        visible text/choice/number/boolean/date columns, never system fields. FieldValuesAsText escapes '_'
        as '_x005f_' and prefixes a leading '_' with 'OData_'."""
        writable = {c.get("name"): c for c in column_defs if not c.get("readOnly") and not c.get("hidden")}
        fields: Dict[str, Any] = {}
        for key, text in (columns_text or {}).items():
            name = key.replace("_x005f_", "_")
            if name.startswith("OData__"):
                name = name[len("OData_"):]
            col = writable.get(name)
            if (col is None or text in (None, "") or name.startswith("_") or "@" in name or "." in name
                    or name.lower() in _SP_LIST_SYSTEM_FIELDS or name.startswith("ContentType")):
                continue
            facet = next((f for f in ("text", "choice", "number", "currency", "boolean", "dateTime") if f in col), None)
            value = _sp_field_value(facet, str(text)) if facet else None
            if value is not None:
                fields[name] = value
        return fields

    @staticmethod
    def _sp_list_term_values(value, display_text):
        terms = value if isinstance(value, list) else [value]
        if not terms or not all(isinstance(term, dict) and term.get("TermGuid") for term in terms):
            return []
        text_labels = str(display_text or "").split(";")
        if len(text_labels) != len(terms):
            text_labels = [""] * len(terms)
        result = []
        for text_label, term in zip(text_labels, terms):
            labels = [text_label.strip(), str(term.get("Label") or "").strip()]
            label = next((label for label in labels if label and not label.isdecimal()), None)
            result.append((str(term["TermGuid"]), label))
        return result

    @staticmethod
    def _sp_list_item_typed_fields(columns_text: Optional[Dict[str, Any]], raw: Dict[str, Any],
                                   column_defs: List[Dict[str, Any]], same_site: bool,
                                   term_labels: Optional[Dict[str, str]] = None
                                   ) -> Tuple[Dict[str, Any], List[str], List[Dict[str, str]]]:
        """Graph listItem fields from a row's captured typed values (fields_raw, SharePoint REST shape), the
        columns left out with why, and SharePoint REST ValidateUpdateListItem formValues for what Graph cannot
        write (hyperlink, managed metadata, people on another site). Columns without a typed value keep their
        text value. Person/lookup ids ('<Name>Id') are site-local: '<Name>LookupId' only on the source site;
        on another site a person goes by its captured login ('<Name>': {EMail, Name}), a lookup is skipped."""
        fields = RestoreWorker._sp_list_item_fields(columns_text, column_defs)
        values = {(k[len("OData_"):] if k.startswith("OData__") else k): v for k, v in raw.items()}
        texts = {(k[len("OData_"):] if k.startswith("OData__") else k): v
                 for k, v in ((k.replace("_x005f_", "_"), v) for k, v in (columns_text or {}).items())}
        skipped: List[str] = []
        rest: List[Dict[str, str]] = []
        for col in column_defs:
            name = col.get("name") or ""
            if (col.get("readOnly") or col.get("hidden") or name.startswith("_") or "@" in name or "." in name
                    or name.lower() in _SP_LIST_SYSTEM_FIELDS or name.startswith("ContentType")):
                continue
            ref = "person" if "personOrGroup" in col else "lookup" if "lookup" in col else None
            value = values.get(name + "Id") if ref else values.get(name)
            if value is None or value == [] or value == "":
                continue
            people = values.get(name) if ref == "person" and not same_site else None
            people = people if isinstance(people, list) else [people] if isinstance(people, dict) else []
            logins = [p.get("Name") or p.get("EMail") for p in people if isinstance(p, dict)]
            if people and all(logins):
                rest.append({"FieldName": name, "FieldValue": json.dumps([{"Key": k} for k in logins])})
            elif ref and not same_site:
                skipped.append(f"{name} ({ref}: {_SP_SITE_LOCAL_ID_SKIP})")
            elif ref and isinstance(value, list):
                fields[f"{name}LookupId@odata.type"] = "Collection(Edm.Int32)"
                fields[f"{name}LookupId"] = [int(v) for v in value]
            elif ref:
                fields[f"{name}LookupId"] = int(value)
            elif "hyperlinkOrPicture" in col and isinstance(value, dict) and value.get("Url"):
                url = str(value["Url"]).replace(",", ",,")      # SPFieldUrlValue: "url, description"
                rest.append({"FieldName": name, "FieldValue": f"{url}, {value.get('Description') or url}"})
            elif "term" in col:
                terms = RestoreWorker._sp_list_term_values(value, texts.get(name))
                labels = [label or (term_labels or {}).get(guid.lower()) for guid, label in terms]
                if terms and all(labels):
                    rest.append({"FieldName": name, "FieldValue": "".join(
                        f"{label}|{guid};" for (guid, _), label in zip(terms, labels))})
                else:
                    skipped.append(f"{name} (taxonomy label unavailable)")
            elif isinstance(value, list) and "choice" in col:
                fields[f"{name}@odata.type"] = "Collection(Edm.String)"
                fields[name] = [str(v) for v in value]
            elif ("number" in col or "currency" in col) and not isinstance(value, (bool, dict, list)):
                fields[name] = float(value)
            elif any(f in col for f in ("text", "choice", "boolean", "dateTime")) and not isinstance(value, (dict, list)):
                fields[name] = value                     # ISO UTC dates and booleans as SharePoint returned them
            elif name not in fields:
                skipped.append(f"{name} (column type Graph cannot write)")
        return fields, skipped, rest

    async def _sp_list_web_url(self, graph_client, site_id: str):
        urls = self.__dict__.setdefault("_sp_site_web_urls", {})
        if site_id not in urls:
            site = site_id.replace("/", ",")
            urls[site_id] = (await graph_client._get(
                f"{graph_client.GRAPH_URL}/sites/{site}", params={"$select": "webUrl"},
            )).get("webUrl")
        return urls[site_id]

    async def _sp_list_restore_schema(self, graph_client, site_id, list_id, column_defs, raw):
        facets = {"URL": "hyperlinkOrPicture", "TaxonomyFieldType": "term", "TaxonomyFieldTypeMulti": "term"}
        candidates = {name.removeprefix("OData_") if name.startswith("OData__") else name
                      for name, value in raw.items()
                      if (isinstance(value, dict) and value.get("Url")) or self._sp_list_term_values(value, None)}
        recognized = {col["name"] for col in column_defs
                      if col.get("name") and any(facet in col for facet in facets.values())}
        missing = candidates - recognized
        if not missing:
            return column_defs

        cache = self.__dict__.setdefault("_sp_rest_field_types", {})
        key = (site_id, list_id)
        if key not in cache or cache[key][0] <= monotonic():
            try:
                url = await self._sp_list_web_url(graph_client, site_id)
                rest_fields = await graph_client.get_sharepoint_rest_field_types(url, list_id)
            except Exception as exc:
                print(f"[{self.worker_id}] SharePoint REST fields unavailable for {list_id}: {type(exc).__name__}")
                rest_fields = {}
            cache[key] = (monotonic() + 300, rest_fields)
        columns = {col["name"]: col for col in column_defs if col.get("name")}
        for name in missing:
            facet = facets.get(cache[key][1].get(name))
            if facet and not any(columns.get(name, {}).get(flag) for flag in ("hidden", "readOnly")):
                columns[name] = {"name": name, facet: {}}
        return list(columns.values())

    async def _sp_list_lookup_term_labels(self, graph_client, source_site_id, column_defs, raw, columns_text):
        cache = self.__dict__.setdefault("_sp_taxonomy_labels", {})
        labels = {}
        for col in column_defs:
            if "term" not in col or col.get("hidden") or col.get("readOnly"):
                continue
            name = col["name"]
            value = raw.get(name, raw.get("OData_" + name))
            text = (columns_text or {}).get(name, (columns_text or {}).get("OData_" + name))
            for guid, label in self._sp_list_term_values(value, text):
                if label:
                    continue
                key = (source_site_id, guid.lower())
                if key not in cache or cache[key][0] <= monotonic():
                    try:
                        url = await self._sp_list_web_url(graph_client, source_site_id)
                        resolved = await graph_client.get_sharepoint_taxonomy_label(url, guid)
                    except Exception as exc:
                        print(f"[{self.worker_id}] SharePoint taxonomy label unavailable: {type(exc).__name__}")
                        resolved = None
                    cache[key] = (monotonic() + 300, resolved)
                if cache[key][1]:
                    labels[guid.lower()] = cache[key][1]
        return labels

    async def _restore_sharepoint_list_item(self, graph_client, resource, item, target_site_id: Optional[str] = None,
                                            source_site_id: Optional[str] = None) -> List[str]:
        """Recreate a list row via POST /sites/{site}/lists/{list}/items: in place into its own (sub)site's
        list; on another site into the list with the same name, else the original list id there."""
        md = self._get_item_metadata(item)
        origin = source_site_id or resource.external_id
        same_site = target_site_id is None or target_site_id == origin
        site_id = (md.get("site_id") or origin) if same_site else target_site_id
        list_id = md.get("list_id")
        if not same_site:
            list_id = await self._sharepoint_list_id_by_name(graph_client, site_id, md.get("list_name")) or list_id
        if not list_id:
            raise RuntimeError(f"no list id captured for {item.external_id}")
        base = f"{graph_client.GRAPH_URL}/sites/{site_id.replace('/', ',')}/lists/{list_id}"
        cols = self.__dict__.setdefault("_sp_list_columns", {})
        if base not in cols:
            cols[base] = (await graph_client._get(f"{base}/columns")).get("value") or []
        skipped: List[str] = []
        rest: List[Dict[str, str]] = []
        if md.get("fields_raw"):
            raw, display = md["fields_raw"], md.get("columns")
            column_defs = await self._sp_list_restore_schema(graph_client, site_id, list_id, cols[base], raw)
            labels = await self._sp_list_lookup_term_labels(
                graph_client, md.get("site_id") or origin, column_defs, raw, display,
            )
            fields, skipped, rest = self._sp_list_item_typed_fields(display, raw, column_defs, same_site, labels)
        else:
            fields = self._sp_list_item_fields(md.get("columns"), cols[base])
        if not fields:
            raise RuntimeError(f"no writable captured fields for list item {item.external_id}")
        raw = md.get("fields_raw") or {}
        rest_sig = frozenset((v["FieldName"], n) for v in rest   # hyperlink / taxonomy (not people) set via REST
                             for n in [_sp_rest_norm(raw.get(v["FieldName"], raw.get("OData_" + v["FieldName"])))] if n)
        if job_resumed() and await self._sp_list_row_restored(graph_client, base, cols[base], fields, same_site,
                                                              rest_sig):
            return skipped   # this job's first run created it (worker restart)
        created = await graph_client._post(f"{base}/items", {"fields": fields})
        if rest:
            skipped += await self._sp_validate_update(graph_client, site_id, list_id, (created or {}).get("id"), rest)
        if skipped:
            print(f"[{getattr(self, 'worker_id', '?')}] list item {item.external_id}: "
                  f"{len(skipped)} column(s) not restored: {', '.join(skipped)}")
        return skipped

    async def _sp_list_row_restored(self, graph_client, base: str, column_defs, fields, same_site: bool,
                                    rest_sig: frozenset = frozenset()) -> bool:
        """Resumed job: the list holds an item created since the job was queued with exactly the values
        this row writes (each such item answers for one row). A list item has no marker we may add without a
        column, so the match is on the plain columns Graph writes, person / lookup ids on the same site, and
        the hyperlink / managed-metadata values set via SharePoint REST (``rest_sig``); a date-only value is
        matched on its day (Graph lists it as local midnight in UTC). A REST-set value only one side has (the
        worker stopped between POST and REST update, SharePoint rejected it, a column default) is not
        compared, after any exact match: such an item is left as is, never duplicated.
        ponytail: lists the whole list once per job. People set on another site are not compared: Graph lists
        a single person as a target-site LookupId only (no login / email, live 2026-12-10) and many by mail,
        not the login the restore writes; two rows differing only there can stand in for each other."""
        since = resumed_since()
        if since is None:
            return False
        keys, date_keys, writable = set(), set(), set()
        for c in column_defs:   # the columns _sp_list_item_(typed_)fields write
            n = c.get("name") or ""
            if (not n or c.get("readOnly") or c.get("hidden") or n.startswith(("_", "ContentType")) or "@" in n
                    or "." in n or n.lower() in _SP_LIST_SYSTEM_FIELDS):
                continue
            writable.add(n)
            if any(f in c for f in ("text", "choice", "number", "currency", "boolean", "dateTime")):
                keys.add(n)
                if "dateTime" in c:
                    date_keys.add(n)
            elif same_site and ("personOrGroup" in c or "lookup" in c):
                keys.add(n + "LookupId")
        cache = self.__dict__.setdefault("_sp_resumed_rows", {})
        if (current_job_id(), base) not in cache:
            try:
                rows = (await graph_client._get(f"{base}/items", params={
                    "$select": "id,createdDateTime", "$expand": "fields", "$top": "999"})).get("value") or []
            except Exception as exc:
                print(f"[{self.worker_id}] resumed job: listing {base} failed ({type(exc).__name__}); "
                      f"its rows are posted again", flush=True)
                rows = []
            items = [_sp_row_sig(f, keys) | {(k, n) for k, v in f.items() if k in writable
                                              for n in [_sp_rest_norm(v)] if n}
                     for r in rows for f in [r.get("fields") or {}]
                     if _utc_iso(r.get("createdDateTime")) >= since - timedelta(seconds=60)]   # whole-second clock
            cache[(current_job_id(), base)] = [items, 0, 0]
        entry = cache[(current_job_id(), base)]
        sig = _sp_row_sig(fields, keys) | rest_sig

        def same(s, want):   # a REST-set column only one side has (update not landed, a default) is not compared
            one_side = ({k for k, _ in s} ^ {k for k, _ in want}) - keys
            return {e for e in s if e[0] not in one_side} == {e for e in want if e[0] not in one_side}

        def find(norm):
            want = norm(sig)
            hit = next((i for i, s in enumerate(entry[0]) if norm(s) == want), None)
            return hit if hit is not None else next((i for i, s in enumerate(entry[0]) if same(norm(s), want)), None)
        hit = find(lambda s: s)
        if hit is None and any(k in date_keys and isinstance(v, str) and _SP_DATE_ONLY.match(v) for k, v in sig):
            hit = find(lambda s: _sp_day_sig(s, date_keys))   # a date-only value: Graph lists local midnight in UTC
        restored = hit is not None
        if restored:
            entry[0].pop(hit)   # each list item answers for one row
        entry[1 if restored else 2] += 1
        return restored

    def _log_sp_list_resume(self) -> None:
        """Resumed job: per list, the rows found already restored and the rows created."""
        for (job, base), (_, done, left) in self.__dict__.get("_sp_resumed_rows", {}).items():
            if job == current_job_id():
                print(f"[{self.worker_id}] resumed job: {done} list rows already restored, {left} to create "
                      f"({base.rsplit('/lists/', 1)[-1]})", flush=True)

    async def _sp_validate_update(self, graph_client, site_id: str, list_id: str, item_id,
                                  form_values: List[Dict[str, str]]) -> List[str]:
        """Set columns Graph cannot write on the just-created item via SharePoint REST ValidateUpdateListItem;
        returns the columns not set, with why. The item stays restored either way."""
        try:
            url = await self._sp_list_web_url(graph_client, site_id)
            results = await graph_client.validate_update_sharepoint_list_item(url, list_id, item_id, form_values)
        except Exception as exc:
            print(f"[{getattr(self, 'worker_id', '?')}] ValidateUpdateListItem failed for {list_id}/{item_id}: "
                  f"{type(exc).__name__}: {str(exc)[:200]}")
            return [f"{v['FieldName']} (SharePoint REST update failed)" for v in form_values]
        return [f"{r.get('FieldName')} (SharePoint rejected it: {str(r.get('ErrorMessage') or 'no reason given')[:80]})"
                for r in results if r.get("HasException")]

    async def _sharepoint_default_drive_id(
        self, graph_client: GraphClient, site_id: str,
    ) -> str:
        """Resolve (and cache per site) the default drive id needed by
        the streaming createUploadSession path."""
        cached = self._sp_default_drive_ids.get(site_id)
        if cached:
            return cached
        drive_id = await graph_client.get_sharepoint_site_default_drive_id(site_id)
        self._sp_default_drive_ids[site_id] = drive_id
        return drive_id

    async def _upload_sharepoint_file_stream(
        self, graph_client, item, site_id, target_path, file_name, stream_plan, drive_id=None,
    ):
        from onedrive_restore import captured_times
        container, total_size = stream_plan
        drive_id = drive_id or await self._sharepoint_default_drive_id(graph_client, site_id)
        print(
            f"[{self.worker_id}] [SP-RESTORE] streaming {file_name} "
            f"({total_size} bytes) via uploadSession to drive {drive_id}",
            flush=True,
        )
        # conflict_behavior="replace" matches the simple PUT's
        # overwrite-at-path semantics in both conflict modes —
        # SEPARATE_FOLDER already diverts via the path prefix.
        async with self._sp_stream_semaphore:
            result = await graph_client.upload_large_file_stream_to_drive(
                drive_id=drive_id,
                drive_path=target_path,
                byte_iter=self._iter_sharepoint_blob_stream(
                    item, container, settings.SHAREPOINT_RESTORE_CHUNK_BYTES,
                ),
                total_size=total_size,
                chunk_size=settings.SHAREPOINT_RESTORE_CHUNK_BYTES,
                conflict_behavior="replace",
                file_system_info=captured_times(self._get_item_metadata(item)),
            )
        if not result:
            # A final chunk that resolved through the 416/409
            # nextExpectedRanges resync (or a 202) returns {} —
            # the file IS committed but ACL replay needs the real
            # driveItem. Recover it by path.
            result = await graph_client.get_drive_item_by_path(
                drive_id, target_path,
            )
            if not result:
                print(
                    f"[{self.worker_id}] [SP-RESTORE] WARNING: streamed "
                    f"{file_name} committed but driveItem lookup failed — "
                    "skipping ACL replay for this item",
                    flush=True,
                )
        return result

    async def _restore_file_to_sharepoint(
        self,
        graph_client: GraphClient,
        resource: Resource,
        item: SnapshotItem,
        conflict_mode: str = "SEPARATE_FOLDER",
        target_site_id: Optional[str] = None,
        source_site_id: Optional[str] = None,
        session=None,
    ) -> int:
        """Restore file to SharePoint site via Graph API. Returns 1 when the file came back without its dates.

        Preserves the captured folder structure (``item.folder_path``) so
        restored files land in their original location instead of the drive
        root. ``target_site_id`` overrides the source site — used by the
        cross-resource and new-site restore modes.

        Two size regimes (ITO-10282): files at or below the streaming
        threshold keep the simple buffered PUT; larger blobs stream from
        object storage straight into a Graph uploadSession — the simple
        PUT caps out at 250 MB and buffering a multi-GB body OOM-kills
        the single-replica worker. The blob's HEAD size is authoritative
        (``content_size`` can be stale) — the uploadSession fails loudly
        on any declared/streamed mismatch.
        """
        metadata = self._get_item_metadata(item)
        raw_data = metadata.get("raw", {})

        site_id = target_site_id or resource.external_id
        # Backup-worker stores SHAREPOINT_FILE bytes in object storage
        # (item.blob_path) — there is no raw.content key. Read the blob
        # like the OneDrive engine does; a missing blob must FAIL the
        # item (the caller counts the raise), because PUTting the empty
        # fallback body under OVERWRITE replaced live documents with
        # 0-byte files while the job reported success.
        file_content = raw_data.get("content")
        stream_plan: Optional[Tuple[str, int]] = None
        if not file_content and getattr(item, "blob_path", None):
            loc = await self._sharepoint_blob_location(item)
            if loc and loc[1] > settings.SHAREPOINT_RESTORE_STREAMING_THRESHOLD_BYTES:
                stream_plan = loc
        if stream_plan is None and not file_content:
            file_content = await self._read_sharepoint_file_bytes(item)
            if file_content is None:
                raise RuntimeError(
                    f"no captured content for {item.item_type} {item.external_id} "
                    f"(blob_path={getattr(item, 'blob_path', None)!r}) — "
                    "refusing to upload an empty body"
                )
        file_name = raw_data.get("name", item.name or f"restored_{item.external_id}")

        # Land in the file's own library, inside its own sub-folder ('{site}/lists/{library}/sub' is the
        # captured trail). Unresolvable libraries fall back to the default library under '{library}/sub'.
        library, folder_trail = self._sharepoint_library_and_folder(item, await self._sharepoint_library_root(session, item))
        same_site = target_site_id is None or target_site_id == (source_site_id or resource.external_id)
        if same_site and metadata.get("site_id"):
            site_id = metadata["site_id"]   # list-pass rows: their list belongs to their own (sub)site
        drive_id = await self._sharepoint_restore_drive(graph_client, item, site_id, same_site, library)
        if library and drive_id is None:
            folder_trail = "/".join(p for p in (library, folder_trail) if p)

        prefix = self._conflict_path_prefix(conflict_mode)
        parts = [p for p in (prefix.strip("/"), folder_trail, file_name) if p]
        target_path = "/".join(parts)

        if stream_plan is not None:
            result = await self._upload_sharepoint_file_stream(
                graph_client, item, site_id, target_path, file_name, stream_plan, drive_id=drive_id,
            )
        else:
            # Quote each path segment exactly like the streaming helper
            # does (spaces / unicode / '#' / '%' in SharePoint filenames
            # break Graph routing or land at a decoded-differently path
            # unescaped) — both size regimes must target the SAME item.
            from urllib.parse import quote as _q
            graph_site_id = site_id.replace("/", ",")
            quoted_path = "/".join(
                _q(seg, safe="") for seg in target_path.split("/") if seg
            )
            url = (f"{graph_client.GRAPH_URL}/drives/{drive_id}/root:/{quoted_path}:/content" if drive_id
                   else f"{graph_client.GRAPH_URL}/sites/{graph_site_id}/drive/root:/{quoted_path}:/content")
            result = await graph_client._put(
                url,
                content=file_content,
                headers={"Content-Type": "application/octet-stream"}
            )

        # Round 1.1 — replay captured ACLs onto the restored item.
        await self._replay_file_permissions(graph_client, item, result)
        from onedrive_restore import restore_file_times
        dates_lost = await restore_file_times(
            graph_client, ((result or {}).get("parentReference") or {}).get("driveId") or drive_id, result, metadata)
        if dates_lost:   # the file is there without its dates: restored AND failed, like a mail without its dates
            item_failed(item.id, item.external_id, item.name, dates_lost)
        return int(bool(dates_lost))

    async def _resolve_sharepoint_target_site(
        self,
        session: AsyncSession,
        graph_client: GraphClient,
        source_resource: Resource,
        tenant: Tenant,
        spec: Dict,
    ) -> Optional[str]:
        """Resolve the SharePoint site id to restore into.

        Three modes, picked from spec (in order of precedence):
          * ``spec.newSiteName`` → create a fresh communication site via
            SPO REST and use its id. Optional ``spec.newSiteAlias`` /
            ``spec.newSiteOwnerEmail`` override defaults.
          * ``spec.targetResourceId`` → cross-resource restore; look up the
            target SharePoint Resource and use its external_id.
          * neither → ``None`` (caller falls back to the source site).

        Errors surface as exceptions — the caller wraps per-item so a bad
        target doesn't silently drop the whole restore.
        """
        new_site_name = spec.get("newSiteName")
        if new_site_name:
            owner_email = spec.get("newSiteOwnerEmail") or (tenant.admin_email if hasattr(tenant, "admin_email") else None)
            alias = spec.get("newSiteAlias") or new_site_name.replace(" ", "-").lower()[:40]
            print(f"[{self.worker_id}] Provisioning new SharePoint site '{new_site_name}' (alias={alias})")
            new_site_id = await graph_client.create_communication_site(
                title=new_site_name,
                alias=alias,
                owner_email=owner_email,
            )
            print(f"[{self.worker_id}] Created SharePoint site {new_site_id}")
            return new_site_id

        target_resource_id = spec.get("targetResourceId")
        if target_resource_id and str(target_resource_id) != str(source_resource.id):
            target = await session.get(Resource, uuid.UUID(str(target_resource_id)))
            if not target:
                raise ValueError(f"targetResourceId {target_resource_id} not found")
            target_type = target.type.value if hasattr(target.type, "value") else str(target.type)
            if target_type != "SHAREPOINT_SITE":
                raise ValueError(f"targetResourceId {target_resource_id} is not a SharePoint resource (got {target_type})")
            return target.external_id

        return None

    async def _restore_group_thread_to_conversation(
        self,
        graph_client: GraphClient,
        resource: Resource,
        thread_item: SnapshotItem,
    ) -> None:
        """Restore a captured GROUP_MAILBOX_THREAD (and any embedded post)
        back to the source / target M365 group as a new conversation thread.

        Microsoft Graph exposes POST /groups/{id}/threads with topic +
        posts as the atomic create. Unlike user mail, there's no
        app-only impersonation of the original sender — Graph stamps
        `from` as the calling service principal on create. Mirroring
        the afi-parity pattern from calendar restore, we prepend a
        provenance banner to body.content identifying the original
        sender + conversation subject so the restored row is still
        evidentiary.

        Requires Group.ReadWrite.All (Application permission) granted
        on every app in the multi-app rotation. If it's missing, Graph
        returns 403 ErrorAccessDenied and this raises so the outer
        restore_in_place loop counts it as failed (correct accounting —
        contrast with the silent-skip bug we hit on calendar earlier).

        Live 2026-12-10: Graph refuses app-only tokens here (403 "does not support the OAuth2 profile"),
        so this creates nothing and a re-run after a worker restart duplicates nothing. If it ever runs
        delegated, a re-run makes every thread again: match topic + lastDeliveredDateTime since the job.
        """
        meta = self._get_item_metadata(thread_item)
        raw = meta.get("raw") or {}
        if not raw:
            print(
                f"[{self.worker_id}] GROUP_MAILBOX_THREAD {thread_item.id} has no raw payload",
                flush=True,
            )
            raise RuntimeError(f"no raw payload for {thread_item.id}")

        # Resolve the target group id. For an M365_GROUP / ENTRA_GROUP
        # resource, external_id IS the group id. For any other shape
        # (cross-resource restore to a different group), the caller
        # has already swapped in the target resource.
        rtype = resource.type.value if hasattr(resource.type, "value") else str(resource.type)
        group_id = str(resource.external_id or "")
        if rtype not in ("M365_GROUP", "ENTRA_GROUP"):
            print(
                f"[{self.worker_id}] group thread restore on non-group resource "
                f"type={rtype} — refusing",
                flush=True,
            )
            raise RuntimeError(f"cannot restore GROUP_MAILBOX_THREAD to {rtype}")

        topic = raw.get("topic") or thread_item.name or "Restored thread"
        # Thread payload typically embeds the first post under
        # posts[0] or preview. Prefer the explicit first post; fall
        # back to a preview-only body if that's all we captured.
        first_post = {}
        posts_list = raw.get("posts")
        if isinstance(posts_list, list) and posts_list:
            first_post = posts_list[0] if isinstance(posts_list[0], dict) else {}
        if not first_post:
            preview = raw.get("preview")
            if isinstance(preview, str) and preview:
                first_post = {"body": {"contentType": "text", "content": preview}}

        body_obj = first_post.get("body") or {}
        original_content = body_obj.get("content") or ""
        original_type = (body_obj.get("contentType") or "html").lower()
        # Afi-parity provenance banner — same shape as calendar.
        sender = first_post.get("from") or first_post.get("sender") or {}
        sender_email = (sender.get("emailAddress") or {}) if isinstance(sender, dict) else {}
        sender_name = sender_email.get("name") or ""
        sender_addr = sender_email.get("address") or ""
        restored_at = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")

        banner = (
            '<div style="background:#fff3cd;border-left:4px solid #f0b429;'
            'padding:10px 12px;margin-bottom:10px;font-family:Segoe UI,Arial,'
            'sans-serif;font-size:13px;color:#5a4b00;">'
            '<div style="font-weight:600;margin-bottom:4px;">'
            'Restored from TMvault backup'
            '</div>'
            + (
                f'<div>Originally posted by <strong>'
                f'{_html_escape(sender_name) or _html_escape(sender_addr)}'
                '</strong>'
                + (f' &lt;{_html_escape(sender_addr)}&gt;' if sender_addr else '')
                + '</div>'
                if (sender_name or sender_addr) else ''
            )
            + f'<div style="margin-top:6px;color:#8a6d3b;">Restored {restored_at}. '
              'The service principal that ran this restore is the new '
              '`from` field on Graph — Microsoft platform constraint, not '
              'a TMvault limit.</div>'
            '</div>'
        )
        if original_type == "text":
            original_html = f'<pre style="white-space:pre-wrap;">{_html_escape(original_content)}</pre>'
        else:
            original_html = original_content
        new_post = {
            "body": {
                "contentType": "html",
                "content": banner + original_html,
            },
        }
        try:
            created = await graph_client.create_group_thread(group_id, topic, new_post)
        except Exception as e:
            body_snippet = ""
            resp = getattr(e, "response", None)
            if resp is not None:
                try:
                    body_snippet = (resp.text or "")[:400]
                except Exception:
                    body_snippet = ""
            print(
                f"[{self.worker_id}] group thread create failed: {type(e).__name__}: {e} "
                f"| body={body_snippet!r}",
                flush=True,
            )
            raise
        new_id = created.get("id") or ""
        print(
            f"[{self.worker_id}] [GROUP THREAD RESTORE] {topic!r} → "
            f"group={group_id} thread_id={new_id[:30]}",
            flush=True,
        )

    async def _restored_event_keys(self, graph_client, resource) -> dict:
        """A resumed event can still be missing files. Keep the destination ID."""
        return await graph_client.list_restore_key_ids(f"/users/{_calendar_graph_user_id(resource)}/events")

    async def _restore_event_to_calendar(
        self,
        session: AsyncSession,
        graph_client: GraphClient,
        resource: Resource,
        event_item: SnapshotItem,
        changed_days: Sequence[SnapshotItem] = (),
    ) -> Tuple[int, int]:
        """Create an event, then replay its cancellations, attachments and changed days against the new ID.

        Return separate counts of failed cancellations, and of failed attachments and changed days.
        """
        meta = self._get_item_metadata(event_item)
        raw_event = meta.get("raw") or {}
        if not raw_event:
            print(f"[{self.worker_id}] CALENDAR_EVENT {event_item.id} has no raw payload")
            return 0, 0

        # Tier 2 USER_CALENDAR resources carry external_id = "{user}:calendar";
        # route through the helper so /users/<uuid>:calendar/events 404s
        # stop happening.
        graph_user_id = _calendar_graph_user_id(resource)
        # afi-parity transformation: move organizer + attendees into a
        # provenance banner inside body.content, strip identity-bound
        # fields so Graph accepts the POST, and prevent an invitation
        # storm to every original attendee. See
        # _afi_transform_event_for_restore for the full rationale.
        restore_payload = with_restore_key(
            _all_day_in_series_zone(raw_event, _afi_transform_event_for_restore(raw_event)), event_item.id)
        # One transactionId per (job, item, target): Graph dedupes a resent create carrying it, so a
        # 5xx / lost answer can be resent without a duplicate event (also on a re-run of this job).
        tx_id = str(uuid.uuid5(uuid.NAMESPACE_URL,
                               f"tmvault-restore/{current_job_id() or uuid.uuid4()}/{event_item.id}/{graph_user_id}"))
        try:
            created = await graph_client.create_calendar_event(graph_user_id, restore_payload, transaction_id=tx_id)
        except Exception as e:
            # Capture Graph's response body so the operator can see which
            # specific check failed (InsufficientPermissions vs
            # ErrorApplicationAccessPolicy vs ErrorAccessDenied). Without
            # the body, a 403 is indistinguishable from a missing scope,
            # an ApplicationAccessPolicy restriction, an Exchange mailbox
            # hold, or a payload-validation rejection that Graph
            # classifies as 403 instead of 400.
            body_snippet = ""
            resp = getattr(e, "response", None)
            if resp is not None:
                try:
                    body_snippet = (resp.text or "")[:600]
                except Exception:
                    body_snippet = ""
            print(
                f"[{self.worker_id}] event create failed: {type(e).__name__}: {e} "
                f"| body={body_snippet!r}"
            )
            raise
        new_event_id = created.get("id")
        if not new_event_id:
            # Graph accepted the POST but gave us no id — treat as a
            # soft failure so attachments aren't replayed against
            # nothing, and the outer loop counts it correctly.
            raise RuntimeError(
                f"create_calendar_event returned no id for "
                f"{raw_event.get('subject', event_item.id)}"
            )

        cancellation_failures = await self._replay_event_cancellations(
            graph_client, graph_user_id, new_event_id, raw_event, check_existing=job_resumed())
        missing = await self._replay_event_attachments(
            session, graph_client, graph_user_id, event_item, new_event_id,
            check_existing=job_resumed(),
        )
        missing += await self._replay_changed_days(
            session, graph_client, graph_user_id, new_event_id, event_item, changed_days)
        return cancellation_failures, missing

    async def _replay_event_cancellations(self, graph, user_id, master_id, raw_event, *, check_existing):
        if raw_event.get("type") != "seriesMaster" or raw_event.get("cancelledOccurrences") is None:
            return 0
        dates = _calendar_cancelled_dates(raw_event)
        if dates is None:
            return 1
        pending = set(dates)
        if pending and check_existing:
            # A worker can stop after any single deletion. Never infer that a
            # missing instance was cancelled from an empty instances page.
            try:
                current = await graph.get_restored_series(user_id, master_id)
            except Exception as exc:
                print(f"[{self.worker_id}] calendar series lookup failed: {type(exc).__name__}")
                return 1
            if (not isinstance(current, dict) or current.get("id") != master_id
                    or current.get("type") != "seriesMaster"):
                return 1
            applied = _calendar_cancelled_dates(current)
            if applied is None:
                return 1
            pending.difference_update(applied)

        series_zone = (
            ((raw_event.get("recurrence") or {}).get("range") or {}).get("recurrenceTimeZone")
            or raw_event.get("originalStartTimeZone")
            or (raw_event.get("start") or {}).get("timeZone")
        )
        failures = 0
        for day in sorted(pending):
            try:
                if await graph.cancel_restored_calendar_occurrence(user_id, master_id, day, series_zone):
                    continue
            except Exception as exc:
                print(f"[{self.worker_id}] calendar cancellation replay failed: {type(exc).__name__}")
            failures += 1
        return failures

    async def _changed_days_by_series(self, session, resource, items, message, spec) -> Dict[str, List[SnapshotItem]]:
        """{external id of a series in ``items``: its moved and edited days (Graph: exceptions)}. They are rows of their own,
        so a series picked by hand comes without them: they are read from the restore point it was picked in. A series
        whose time zone is lost gets the zone its days fit, of those the other series of the calendar have."""
        def event_of(item):
            found = self._get_item_metadata(item).get("raw") if item.item_type == "CALENDAR_EVENT" else None
            return found if isinstance(found, dict) else {}
        days: Dict[str, List[SnapshotItem]] = {it.external_id: [] for it in items if event_of(it).get("type") == "seriesMaster"}
        if not days:
            return days
        held, plain, zones = set(), set(), Counter()
        lost = {it.external_id: (event_of(it), []) for it in items if _series_zone(event_of(it)) == _LOST_ZONE}

        def keep(rows):
            for row in rows:
                event = event_of(row)
                if event.get("type") == "occurrence":
                    plain.add(row.external_id)
                    if event.get("seriesMasterId") in lost:
                        lost[event["seriesMasterId"]][1].append(event.get("start"))
                zones[_series_zone(event)] += 1
                if event.get("type") == "exception" and event.get("seriesMasterId") in days and row.id not in held:
                    held.add(row.id)
                    days[event["seriesMasterId"]].append(row)
        keep(items)
        if message.get("itemIds") and message.get("snapshotIds"):
            points = (await session.execute(select(Snapshot.id).where(
                Snapshot.id.in_([uuid.UUID(str(i)) for i in message["snapshotIds"]]), Snapshot.resource_id == resource.id,
            ))).scalars().all()
            if points:
                async for batch in self.stream_snapshot_items_by_group(
                    async_session_factory, snapshot_ids=[str(p) for p in points], item_ids=[],
                    item_types={"CALENDAR_EVENT"}, excluded_item_ids=spec.get("excludedItemIds"),
                ):
                    keep(batch)
        for series, starts in lost.values():     # from here on it repeats in a zone Microsoft takes; no zone: it is refused, and named
            zone = "UTC" if series.get("isAllDay") else _zone_that_fits(series, starts, [z for z, _ in zones.most_common() if z])
            if zone:
                series["recurrence"]["range"]["recurrenceTimeZone"] = zone      # the row in memory only
                for key in ("originalStartTimeZone", "originalEndTimeZone"):
                    series.pop(key, None)
        # Moving a whole series makes its changed days plain again, under the same id.
        return {series: [row for row in rows if row.external_id not in plain] for series, rows in days.items()}

    async def _replay_changed_days(self, session, graph, user_id, series_id, series_item, days) -> int:
        """Put the moved and edited days of a series back on the restored one. Returns how many could not be; each is named.
        A day cannot be moved past its neighbour (400), and the neighbour may have moved as well: tried again after it."""
        series = self._get_item_metadata(series_item).get("raw") or {}
        # A day moved first and cancelled later can still be in the backup as moved.
        cancelled = {str(day) for day in _calendar_cancelled_dates(series) or ()}
        failed = 0
        waiting = [d for d in days if _occurrence_day(self._get_item_metadata(d).get("raw") or {}) not in cancelled]
        while waiting:
            refused = []
            for item in waiting:
                try:
                    failed += await self._replay_changed_day(session, graph, user_id, series_id, series, item)
                except Exception as exc:
                    refused.append((item, exc))
            again = [item for item, exc in refused if getattr(getattr(exc, "response", None), "status_code", None) == 400]
            last = len(refused) == len(waiting)   # none moved out of the way
            for item, exc in refused:
                if last or item not in again:
                    failed += 1
                    planned = _occurrence_day(self._get_item_metadata(item).get("raw") or {}) or "day unknown"
                    item_failed(item.id, item.external_id, item.name,
                                f"changed day of a series not restored ({planned}): {_graph_reason(exc)}",
                                error=provider_error.note(exc, "restore_changed_day", item=item.id))
            waiting = [] if last else again[::-1]   # each waits for the one after it: the last one first
        return failed

    async def _replay_changed_day(self, session, graph, user_id, series_id, series, item) -> int:
        """Returns how many of the day's own files could not be attached (each is named)."""
        from mail_restore import MailRestoreEngine
        day = self._get_item_metadata(item).get("raw") or {}
        planned = _occurrence_day(day)
        if not planned:
            raise ValueError("the backup does not say which day it was")

        async def find(around):
            around = datetime.fromisoformat(around[:10]).replace(tzinfo=timezone.utc)   # its date in any time zone
            rows = await MailRestoreEngine._throttled(lambda: graph.list_series_days(
                user_id, series_id, around - timedelta(hours=14), around + timedelta(hours=38)), resend_5xx=True)
            return next((r["id"] for r in rows if r.get("id") and _occurrence_day(r) == planned), None)
        # A resumed job may have moved it already: then it is at its new time.
        found = await find(planned) or await find(day["start"]["dateTime"])
        if not found:   # the series was moved to other days after this one was changed: Microsoft then forgets the change
            item_noted("changed day(s) of a series left out, because the restored series has no such day", f"{item.name}, {planned}")
            return 0
        changes = _changed_day_payload(day, series)
        await MailRestoreEngine._throttled(lambda: graph.update_event(user_id, found, changes), resend_5xx=True)
        if self._get_item_metadata(item).get("event_attachment_ids") == []:   # None: a row of an older build, look for its files
            return 0
        return await self._replay_event_attachments(session, graph, user_id, item, found, check_existing=True)

    @staticmethod
    async def _existing_event_files(graph, user_id, event_id):
        """Match duplicates by name, content, inline flag and multiplicity on resume; a link by its name."""
        present = Counter()
        for row in await graph.list_event_attachments(user_id, event_id):
            if row.get("@odata.type", "").endswith("referenceAttachment"):
                present[(row.get("name"), "link")] += 1
            if not row.get("@odata.type", "").endswith("fileAttachment"):
                continue
            encoded = row.get("contentBytes")
            data = (base64.b64decode(encoded, validate=True) if encoded is not None
                    else await graph.get_event_attachment_content(user_id, event_id, row["id"]))
            inline = bool(row.get("isInline"))
            cid = (row.get("contentId") or row.get("contentID")) if inline else None
            present[(row.get("name"), hashlib.sha256(data).digest(), inline, cid)] += 1
        return present

    async def _replay_event_attachments(self, session, graph, user_id, event, event_id, *, check_existing):
        """Replay only files belonging to the selected event revision, including empty files."""
        meta = self._get_item_metadata(event)
        parent = (meta.get("raw") or {}).get("id")
        if not parent:
            return 0
        # Legacy rows lack parent_external_id. Use an escaped prefix to keep
        # underscores and percent signs in an event ID literal.
        files = (await session.execute(select(SnapshotItem).where(
            SnapshotItem.snapshot_id == event.snapshot_id,
            SnapshotItem.item_type == "EVENT_ATTACHMENT",
            SnapshotItem.external_id.startswith(f"{parent}::", autoescape=True),
        ))).scalars().all()
        expected = meta.get("event_attachment_ids")
        failures = 0
        if expected is not None:
            keys = {f"{parent}::{key}" for key in expected}
            files = [row for row in files if row.external_id in keys]
            failures = len(keys.difference(row.external_id for row in files))
            if failures:
                item_failed(event.id, parent, event.name, f"{failures} attachment record(s) missing")
        if not files:
            return failures
        present = await self._existing_event_files(graph, user_id, event_id) if check_existing else Counter()
        for row in files:
            try:
                await self._attach_event_file(graph, user_id, event_id, row, present)
            except Exception as exc:
                item_failed(row.id, row.external_id, row.name, f"{type(exc).__name__}: {exc}",
                            link=self._get_item_metadata(row).get("source_url"))
                failures += 1
        return failures

    async def _attach_event_file(self, graph, user_id, event_id, row, present):
        meta = self._get_item_metadata(row)
        if (meta.get("attachment_kind") or "").endswith("referenceAttachment") and not row.blob_path:
            if present[(row.name, "link")]:
                present[(row.name, "link")] -= 1
                return
            if not meta.get("source_url"):
                raise ValueError("link attachment not restored: the backup has no address for it")
            await MailRestoreEngine._throttled(lambda: graph.post_link_attachment(
                user_id, event_id, row.name or "attachment", meta["source_url"], meta.get("link"), parent="events"))
            return
        content = await self._download_blob_content(row)
        if content is None:
            kind = meta.get("attachment_kind", "attachment").rsplit(".", 1)[-1]
            raise ValueError(f"{kind} bytes could not be read from the backup")
        name = row.name or "attachment"
        inline = bool(meta.get("is_inline"))
        key = (name, hashlib.sha256(content).digest(), inline, meta.get("content_id") if inline else None)
        if present[key]:
            present[key] -= 1
            return
        options = {"content_type": meta.get("content_type"), "is_inline": inline}
        if meta.get("content_id"):
            options["content_id"] = meta["content_id"]
        if len(content) >= 3 * 1024 * 1024:
            await MailRestoreEngine._throttled(lambda: graph.upload_large_attachment(
                user_id, event_id, name, len(content), content, parent="events", **options,
            ))
            return
        result = await MailRestoreEngine._throttled(lambda: graph.attach_file_to_event(
            user_id=user_id, event_id=event_id, name=name, content_bytes=content, **options,
        ))
        if result is None:
            raise RuntimeError("Microsoft refused the attachment upload")

    async def _restore_contact_to_mailbox(
        self,
        graph_client: GraphClient,
        resource: Resource,
        contact_item: SnapshotItem,
    ) -> None:
        """Restore a personal contact into the target user's default contacts folder.

        Graph mints a new id on POST, same as events — we don't try to preserve
        the original one. If the raw payload is missing (legacy backup), fall
        back to a minimal payload built from the SnapshotItem fields.
        """
        meta = self._get_item_metadata(contact_item)
        payload = meta.get("raw") or {}
        if not payload:
            display_name = contact_item.name or "Restored contact"
            payload = {"displayName": display_name}

        # USER_CONTACTS tier-2 rows carry a `:contacts` suffix in
        # external_id; sending that raw to Graph yields
        # /users/<uuid>:contacts/contacts → 404. Resolve through the
        # same helper the ContactRestoreEngine uses so a disabled
        # engine still hits a valid URL.
        user_id = _contact_graph_user_id(resource)
        try:
            created = await graph_client.create_user_contact(user_id, payload)
            print(f"[{self.worker_id}] [CONTACT RESTORE] {payload.get('displayName', contact_item.id)} → {created.get('id', '?')}")
        except Exception as e:
            print(f"[{self.worker_id}] contact create failed: {type(e).__name__}: {e}")
            raise
        await restore_contact_photo(graph_client, user_id, (created or {}).get("id"), contact_item, self.worker_id)

    async def _restore_file_version(
        self,
        session: AsyncSession,
        graph_client: GraphClient,
        resource: Resource,
        version_item: SnapshotItem,
    ) -> None:
        """Restore a specific historical version of a file.

        Behavior:
          - Looks up the parent FILE SnapshotItem to get the original file_name.
          - Uploads the version's blob content to the same drive but with a
            "_v{version_id}" suffix so it lands NEXT TO the current file
            instead of overwriting. Mirrors afi's "restore as new" UX —
            users almost always want to compare before promoting.
          - Replays permissions captured on the parent FILE row (versions
            don't carry their own ACLs in Graph; they inherit the parent's).
        """
        meta = self._get_item_metadata(version_item)
        parent_id = meta.get("parent_item_id")
        version_id = meta.get("version_id")
        if not (parent_id and version_id):
            print(f"[{self.worker_id}] FILE_VERSION {version_item.id} missing parent_item_id or version_id")
            return

        # Pull the parent FILE row for this snapshot to get the original name +
        # captured permissions. Most-recent FILE row for the same external_id
        # in the same snapshot is the right match.
        parent_stmt = (
            select(SnapshotItem)
            .where(
                SnapshotItem.snapshot_id == version_item.snapshot_id,
                SnapshotItem.external_id == parent_id,
                SnapshotItem.item_type == "FILE",
            )
            .limit(1)
        )
        parent = (await session.execute(parent_stmt)).scalars().first()
        original_name = (parent.name if parent else None) or version_item.name or f"version_{version_id}"

        # Build a versioned filename: "report.docx" → "report_v3.0.docx"
        if "." in original_name:
            stem, ext = original_name.rsplit(".", 1)
            versioned_name = f"{stem}_v{version_id}.{ext}"
        else:
            versioned_name = f"{original_name}_v{version_id}"

        # Fetch the version blob via the same path the FILE_VERSION row was
        # uploaded to. Reuses the existing _download_blob helper if present.
        content = await self._download_blob_content(version_item)
        if content is None:
            print(f"[{self.worker_id}] FILE_VERSION {version_item.id} blob not retrievable")
            return

        from urllib.parse import quote
        upload_name = quote(versioned_name, safe="")   # '#' and '%' in a name are not URL syntax
        resource_type = resource.type.value if hasattr(resource.type, "value") else str(resource.type)
        if resource_type == "ONEDRIVE":
            url = f"{graph_client.GRAPH_URL}/users/{resource.external_id}/drive/root:/{upload_name}:/content"
        elif resource_type == "SHAREPOINT_SITE":
            url = f"{graph_client.GRAPH_URL}/sites/{resource.external_id}/drive/root:/{upload_name}:/content"
        else:
            print(f"[{self.worker_id}] FILE_VERSION restore: unsupported resource type {resource_type}")
            return

        result = await graph_client._put(
            url, content=content,
            headers={"Content-Type": "application/octet-stream"},
        )

        # If the parent had permissions captured, replay them onto the restored
        # version too — Graph treats this as a fresh item with no ACL otherwise.
        if parent:
            await self._replay_file_permissions(graph_client, parent, result)

        print(f"[{self.worker_id}] [VERSION RESTORE] {original_name} v={version_id} → {versioned_name}")

    async def _download_blob_content(self, item: SnapshotItem) -> Optional[bytes]:
        """Read the item from its original storage backend. Returns the
        raw bytes or None on failure (logged). Used by version + attachment
        restore paths where the original `raw_data.content` isn't available."""
        if not item.blob_path:
            return None
        try:
            from shared.azure_storage import azure_storage_manager
            shard = azure_storage_manager.get_shard_for_item(
                await with_item_resource(item, factory=async_session_factory))
            # Containers the backup worker writes these rows to: FILE_VERSION -> "files";
            # EVENT_ATTACHMENT -> "mailbox" (USER_CALENDAR) or "entra" (ENTRA_USER calendar).
            workloads = ("mailbox", "entra") if item.item_type == "EVENT_ATTACHMENT" else ("files",)
            for workload in workloads:
                container = azure_storage_manager.get_container_name(str(item.tenant_id), workload)
                data = await shard.download_blob(container, item.blob_path)
                if data is not None:
                    checksum = getattr(item, "content_checksum", None)
                    if item.item_type == "EVENT_ATTACHMENT" and checksum and hashlib.sha256(data).hexdigest() != checksum:
                        raise ValueError("event attachment checksum mismatch")
                    return data
            print(f"[{self.worker_id}] [DOWNLOAD] {item.blob_path} not in {workloads}")
            return None
        except Exception as e:
            print(f"[{self.worker_id}] [DOWNLOAD] failed for {item.blob_path}: {type(e).__name__}: {e}")
            return None

    def _export_wait_marker(self, job_id):
        """waiting -> jobs.retry_reason='waiting_export_slot' (read by the job API as waiting='download_slot')."""
        async def _mark(waiting):
            try:
                async with async_session_factory() as s:
                    j = await s.get(Job, uuid.UUID(str(job_id)))
                    if j is not None and (waiting or j.retry_reason == "waiting_export_slot"):
                        j.retry_reason = "waiting_export_slot" if waiting else None
                        await s.commit()
            except Exception as exc:
                print(f"[{self.worker_id}] export wait mark not saved: {type(exc).__name__}", flush=True)
        return _mark

    def _job_progress_writer(self, job_id):
        """(pct, done) -> jobs.progress_pct (forward only) and items_processed, in its own session."""
        async def _write(pct, done):
            try:
                async with async_session_factory() as s:
                    j = await s.get(Job, uuid.UUID(str(job_id)))
                    if j is not None and (j.progress_pct or 0) < pct:
                        j.progress_pct = pct
                        j.items_processed = done
                        await s.commit()
            except Exception as exc:
                print(f"[{self.worker_id}] progress {pct}% not saved: {type(exc).__name__}", flush=True)
        return _write

    def _archive_conversion_progress(self, job_id, total):
        """Per converted archive email: log every 50 and move the job 5%->40% (forward only), so a
        long throttled conversion is visibly moving instead of sitting at 5%."""
        from shared.archive_enrich import conversion_progress

        async def _write(pct):
            try:
                async with async_session_factory() as s:
                    j = await s.get(Job, uuid.UUID(str(job_id)))
                    if j is not None and (j.progress_pct or 0) < pct:
                        j.progress_pct = pct
                        await s.commit()
            except Exception as exc:
                print(f"[{self.worker_id}] [ARCHIVE_EXPORT] progress {pct}% not saved: {type(exc).__name__}", flush=True)
        return conversion_progress(
            total, _write, lambda m: print(f"[{self.worker_id}] [ARCHIVE_EXPORT] job={job_id} {m}", flush=True))

    async def _enrich_archive_for_export(self, items, on_converted=None) -> int:
        """Stage the selection's un-enriched ARCHIVE_ITEM rows now so EML/MBOX/PST can convert them
        (shared.archive_enrichment.enrich_selected). TM runs no enrichment-worker: an export that
        waited on one skipped every archive item. Never raises."""
        from shared import archive_enrichment
        from shared.azure_storage import upload_blob_with_dedup

        async def _graph_client(resource):
            async with async_session_factory() as s:
                tenant = await s.get(Tenant, resource.tenant_id)
            return await self.get_graph_client(tenant)

        def _upload_for(resource):
            shard = azure_storage_manager.get_shard_for_resource(str(resource.id), str(resource.tenant_id))

            async def _upload(tenant_id, content_hash, container, blob_path, data):
                return await upload_blob_with_dedup(tenant_id, content_hash, container, blob_path, data,
                                                    shard, max_retries=3)
            return _upload

        return await archive_enrichment.enrich_selected(
            items, session_factory=async_session_factory, graph_client_for=_graph_client,
            download_blob=self._download_archive_blob, upload_attachment_for=_upload_for,
            worker_id=self.worker_id, on_converted=on_converted)

    async def _download_archive_blob(self, item: SnapshotItem) -> Optional[bytes]:
        """Fetch an ARCHIVE_ITEM's OPAQUE MAPI blob from the dedicated ``archive``
        container (the workload the backup handler wrote it to). Downloads go
        through a shard/facade — the manager singleton has NO ``download_blob``;
        ``get_shard_for_item`` resolves the owning backend (via item.backend_id
        when present, else the active backend)."""
        if not item.blob_path:
            return None
        try:
            from shared.azure_storage import azure_storage_manager
            container = azure_storage_manager.get_container_name(str(item.tenant_id), "archive")
            shard = azure_storage_manager.get_shard_for_item(await with_item_resource(item))
            return await shard.download_blob(container, item.blob_path)
        except Exception as e:
            print(f"[{self.worker_id}] [ARCHIVE_DOWNLOAD] failed for {item.blob_path}: {type(e).__name__}: {e}")
            return None

    async def _replay_file_permissions(
        self,
        graph_client: GraphClient,
        item: SnapshotItem,
        restore_response: Optional[Dict[str, Any]],
    ) -> None:
        """Re-apply the permissions captured at backup time onto a freshly
        restored drive item.

        Source: SnapshotItem.extra_data.structured.permissions (populated by
        backup-worker._create_file_snapshot_item via list_file_permissions).

        Two grant shapes supported:
          - User/group invite — POST /items/{id}/invite
          - Sharing link      — POST /items/{id}/createLink

        Inherited permissions (inheritedFrom != null) are skipped — they get
        re-created automatically when the parent folder's ACL is set, and
        explicitly POSTing them would create a duplicate explicit grant.

        Best-effort: a single permission failure logs and continues. afi
        documents this as 'partial restore — permissions may differ'."""
        if not restore_response:
            return
        new_drive_id = (restore_response.get("parentReference") or {}).get("driveId")
        new_item_id = restore_response.get("id")
        if not new_drive_id or not new_item_id:
            return

        metadata = self._get_item_metadata(item)
        # Permissions live under metadata.structured.permissions on FILE rows;
        # tolerate the older flat shape as well in case any legacy rows exist.
        structured = metadata.get("structured") or {}
        permissions = structured.get("permissions") or metadata.get("permissions") or []
        if not permissions:
            return

        applied_invites = 0
        applied_links = 0
        skipped_inherited = 0
        for perm in permissions:
            if perm.get("inheritedFrom"):
                skipped_inherited += 1
                continue

            roles = perm.get("roles") or []
            link = perm.get("link") or {}

            if link.get("type"):
                # Sharing link — re-create with the original type/scope. The
                # generated webUrl will be different but functionally equivalent.
                try:
                    await graph_client.create_drive_item_link(
                        new_drive_id, new_item_id,
                        link_type=link.get("type"),
                        scope=link.get("scope"),
                    )
                    applied_links += 1
                except Exception as e:
                    print(f"[restore] [PERMS] link replay failed: {type(e).__name__}: {e}")
                continue

            granted = perm.get("grantedToV2") or perm.get("grantedTo") or {}
            user = granted.get("user") or {}
            group = granted.get("group") or {}
            recipient_email = user.get("email") or group.get("email")
            recipient_id = user.get("id") or group.get("id")
            if not (recipient_email or recipient_id):
                continue

            recipient: Dict[str, str] = {}
            if recipient_email:
                recipient["email"] = recipient_email
            if recipient_id:
                recipient["objectId"] = recipient_id

            try:
                await graph_client.invite_to_drive_item(
                    new_drive_id, new_item_id,
                    recipients=[recipient],
                    roles=roles or ["read"],
                )
                applied_invites += 1
            except Exception as e:
                print(f"[restore] [PERMS] invite replay failed for {recipient_email or recipient_id}: {type(e).__name__}: {e}")

        if applied_invites or applied_links or skipped_inherited:
            print(
                f"[restore] [PERMS] item={item.name}: invites={applied_invites}, "
                f"links={applied_links}, inherited_skipped={skipped_inherited}"
            )

    async def _restore_entra_user(
        self,
        graph_client: GraphClient,
        resource: Resource,
        item: SnapshotItem
    ):
        """Restore Entra ID user profile via Graph API"""
        metadata = self._get_item_metadata(item)
        raw_data = metadata.get("raw", {})

        user_id = resource.external_id

        # PATCH user properties
        # Note: Some properties cannot be restored (e.g., createdDateTime)
        # Only fields the backup captured: a PATCH with null clears the live value.
        update_payload = {k: raw_data[k] for k in (
            "displayName", "givenName", "surname", "jobTitle", "department",
            "officeLocation", "mobilePhone", "businessPhones") if k in raw_data}
        if not update_payload:
            raise ValueError(f"{item.item_type} {item.id} has no restorable profile fields")

        await graph_client._patch(
            f"{graph_client.GRAPH_URL}/users/{user_id}",
            update_payload
        )

    async def _restore_entra_group(
        self,
        graph_client: GraphClient,
        resource: Resource,
        item: SnapshotItem
    ):
        """Restore Entra ID group via Graph API"""
        metadata = self._get_item_metadata(item)
        raw_data = metadata.get("raw", {})

        group_id = resource.external_id

        # PATCH group properties
        update_payload = {
            "displayName": raw_data.get("displayName"),
            "description": raw_data.get("description"),
            "mailEnabled": raw_data.get("mailEnabled"),
            "securityEnabled": raw_data.get("securityEnabled"),
        }

        await graph_client._patch(
            f"{graph_client.GRAPH_URL}/groups/{group_id}",
            update_payload
        )

    async def _restore_entra_app(self, graph_client: GraphClient, resource: Resource, item: SnapshotItem):
        raw = self._get_item_metadata(item).get("raw") or {}
        if not raw:
            raise ValueError(f"APP_REGISTRATION {item.id} missing raw payload")
        await graph_client.restore_entra_app(resource.external_id, raw)

    async def _restore_entra_sp(self, graph_client: GraphClient, resource: Resource, item: SnapshotItem):
        raw = self._get_item_metadata(item).get("raw") or {}
        if not raw:
            raise ValueError(f"SERVICE_PRINCIPAL {item.id} missing raw payload")
        await graph_client.restore_service_principal(resource.external_id, raw)

    async def _restore_entra_device(self, graph_client: GraphClient, resource: Resource, item: SnapshotItem):
        raw = self._get_item_metadata(item).get("raw") or {}
        if not raw:
            raise ValueError(f"DEVICE {item.id} missing raw payload")
        await graph_client.restore_entra_device(resource.external_id, raw)

    async def _restore_ca_policy(self, graph_client: GraphClient, resource: Resource, item: SnapshotItem):
        raw = self._get_item_metadata(item).get("raw") or {}
        if not raw:
            raise ValueError(f"CONDITIONAL_ACCESS_POLICY {item.id} missing raw payload")
        await graph_client.restore_conditional_access_policy(resource.external_id, raw)

    async def _restore_power_bi_items(
        self,
        session: AsyncSession,
        target_resource: Resource,
        items: List[SnapshotItem],
        tenant: Tenant,
    ) -> Dict[str, Any]:
        workspace_id = self._extract_power_bi_workspace_id(target_resource)
        if not workspace_id:
            raise ValueError(f"POWER_BI target resource {target_resource.id} is missing workspace_id")

        power_bi_client = self.get_power_bi_client(tenant)
        existing_items = await power_bi_client.list_fabric_items(workspace_id)
        existing_lookup = {
            (item.get("type"), item.get("displayName")): item
            for item in existing_items
            if item.get("type") and item.get("displayName")
        }

        restore_priority = {
            "POWER_BI_DATAFLOW": 10,
            "POWER_BI_SEMANTIC_MODEL": 20,
            "POWER_BI_REPORT": 30,
            "POWER_BI_PAGINATED_REPORT": 31,
            "POWER_BI_DASHBOARD": 40,
            "POWER_BI_TILE": 41,
        }
        ordered_items = sorted(items, key=lambda item: restore_priority.get(item.item_type, 100))

        restored_count = 0
        failed_count = 0
        manual_actions: List[str] = []
        semantic_model_map: Dict[str, str] = {}

        for item in ordered_items:
            metadata = self._get_item_metadata(item)
            if item.is_deleted:
                manual_actions.append(f"{item.name}: source artifact is deleted and cannot be replayed directly.")
                continue

            if not metadata.get("restore_supported"):
                manual_actions.extend(metadata.get("manual_actions", []) or [f"{item.name}: manual restore required."])
                continue

            try:
                payload = await self._load_snapshot_item_payload(item, "power-bi")
                definition = payload.get("definition")
                artifact = payload.get("artifact", {})
                fabric_item_type = metadata.get("fabric_item_type")
                display_name = artifact.get("displayName") or artifact.get("name") or item.name

                if not definition or not fabric_item_type:
                    manual_actions.append(f"{item.name}: definition payload missing, manual restore required.")
                    continue

                existing = existing_lookup.get((fabric_item_type, display_name))
                if existing:
                    await power_bi_client.update_item_definition(
                        workspace_id,
                        existing["id"],
                        definition,
                        update_metadata=True,
                    )
                    restored_item_id = existing["id"]
                else:
                    created = await power_bi_client.create_item(
                        workspace_id,
                        display_name=display_name,
                        item_type=fabric_item_type,
                        definition=definition,
                        description=artifact.get("description"),
                    )
                    restored_item_id = created.get("id")
                    existing_lookup[(fabric_item_type, display_name)] = {
                        "id": restored_item_id,
                        "displayName": display_name,
                        "type": fabric_item_type,
                    }

                if item.item_type == "POWER_BI_SEMANTIC_MODEL":
                    semantic_model_map[item.external_id] = restored_item_id

                if item.item_type in ("POWER_BI_REPORT", "POWER_BI_PAGINATED_REPORT"):
                    original_dataset_id = artifact.get("datasetId")
                    rebound_dataset_id = semantic_model_map.get(original_dataset_id)
                    if rebound_dataset_id:
                        await power_bi_client.rebind_report_in_group(
                            workspace_id,
                            restored_item_id,
                            rebound_dataset_id,
                        )
                    else:
                        manual_actions.append(
                            f"{display_name}: semantic model rebind required because the referenced dataset was not restored in this run."
                        )

                restored_count += 1
            except Exception as exc:
                print(f"[{self.worker_id}] Failed to restore Power BI item {item.id}: {exc}")
                failed_count += 1

        if power_bi_client.refresh_token:
            tenant_record = await session.get(Tenant, tenant.id)
            if tenant_record:
                await PowerBIClient.persist_refresh_token(session, tenant_record, power_bi_client.refresh_token)

        return {
            "restored_count": restored_count,
            "failed_count": failed_count,
            "manual_actions": sorted(set(manual_actions)),
            "restore_type": "POWER_BI",
        }

    # ==================== Power Platform Restore (Apps / Flows / DLP) ====================

    async def _restore_power_app_items(
        self,
        session: AsyncSession,
        target_resource: Resource,
        items: List[SnapshotItem],
        tenant: Tenant,
        target_env_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Restore Power Apps. Prefers POWER_APP_PACKAGE (full fidelity ZIP import);
        falls back to informative failure when only POWER_APP_DEFINITION is available
        — definition-only restore would drop compiled canvas XAML and assets.

        target_env_id overrides the env stored on the item (e.g. restore to a different
        environment); if omitted, we use the source env from the backup."""
        client = self.get_power_platform_client(tenant)
        restored = 0
        failed = 0
        manual_actions: List[str] = []

        # Prefer package items; if multiple items target the same app, the package wins.
        by_app: Dict[str, SnapshotItem] = {}
        for item in items:
            meta = self._get_item_metadata(item)
            app_id = meta.get("appId") or item.external_id.split(":")[0]
            if not app_id:
                continue
            existing = by_app.get(app_id)
            if existing is None or (item.item_type == "POWER_APP_PACKAGE" and existing.item_type != "POWER_APP_PACKAGE"):
                by_app[app_id] = item

        for app_id, item in by_app.items():
            meta = self._get_item_metadata(item)
            env_id = target_env_id or meta.get("environmentId")
            if not env_id:
                manual_actions.append(f"{item.name}: cannot infer target environment; pass targetEnvironmentId in spec.")
                failed += 1
                continue

            try:
                if item.item_type == "POWER_APP_PACKAGE":
                    zip_bytes = await self._load_snapshot_item_bytes(item, "power-apps")
                    if not zip_bytes:
                        manual_actions.append(f"{item.name}: package blob is missing or empty.")
                        failed += 1
                        continue
                    await client.import_app_package(env_id, zip_bytes, display_name=item.name)
                    restored += 1
                else:
                    # Definition-only — we have the JSON but no compiled assets.
                    # Power Apps has no public "create canvas app from definition JSON"
                    # endpoint that preserves full fidelity; this path is flagged so ops
                    # can decide whether to accept a degraded restore.
                    manual_actions.append(
                        f"{item.name}: only POWER_APP_DEFINITION was backed up (no package). "
                        "Re-run backup with package export enabled before restoring."
                    )
                    failed += 1
            except Exception as exc:
                print(f"[{self.worker_id}] Power App restore failed for {app_id}: {exc}")
                manual_actions.append(f"{item.name}: import failed — {str(exc)[:200]}")
                failed += 1

        return {
            "restored_count": restored,
            "failed_count": failed,
            "manual_actions": sorted(set(manual_actions)),
            "restore_type": "POWER_APPS",
        }

    async def _restore_power_flow_items(
        self,
        session: AsyncSession,
        target_resource: Resource,
        items: List[SnapshotItem],
        tenant: Tenant,
        target_env_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Restore Power Automate flows. Package import is the canonical path. If only
        POWER_FLOW_DEFINITION is in the snapshot, we attempt a best-effort 'create flow
        from definition' via the Flow management API — which works for simple cloud flows
        but may lose custom connector bindings."""
        client = self.get_power_platform_client(tenant)
        restored = 0
        failed = 0
        manual_actions: List[str] = []

        # Prefer package; only fall back to definition-only if no package for that flow.
        by_flow: Dict[str, Dict[str, SnapshotItem]] = {}
        for item in items:
            meta = self._get_item_metadata(item)
            flow_id = meta.get("flowId") or item.external_id.split(":")[0]
            if not flow_id:
                continue
            by_flow.setdefault(flow_id, {})[item.item_type] = item

        for flow_id, per_type in by_flow.items():
            package_item = per_type.get("POWER_FLOW_PACKAGE")
            definition_item = per_type.get("POWER_FLOW_DEFINITION")
            chosen = package_item or definition_item
            if not chosen:
                continue
            meta = self._get_item_metadata(chosen)
            env_id = target_env_id or meta.get("environmentId")
            if not env_id:
                manual_actions.append(f"{chosen.name}: cannot infer target environment.")
                failed += 1
                continue

            try:
                if package_item:
                    zip_bytes = await self._load_snapshot_item_bytes(package_item, "power-automate")
                    if not zip_bytes:
                        manual_actions.append(f"{chosen.name}: flow package blob missing.")
                        failed += 1
                        continue
                    await client.import_flow_package(env_id, zip_bytes, display_name=chosen.name)
                    restored += 1
                else:
                    manual_actions.append(
                        f"{chosen.name}: only POWER_FLOW_DEFINITION available; package import is required "
                        "for full-fidelity restore. Manual recreation from definition JSON may work for simple flows."
                    )
                    failed += 1
            except Exception as exc:
                print(f"[{self.worker_id}] Flow restore failed for {flow_id}: {exc}")
                manual_actions.append(f"{chosen.name}: import failed — {str(exc)[:200]}")
                failed += 1

        return {
            "restored_count": restored,
            "failed_count": failed,
            "manual_actions": sorted(set(manual_actions)),
            "restore_type": "POWER_AUTOMATE",
        }

    async def _restore_power_dlp_items(
        self,
        session: AsyncSession,
        target_resource: Resource,
        items: List[SnapshotItem],
        tenant: Tenant,
    ) -> Dict[str, Any]:
        """Restore Power Platform DLP policies via upsert. Tenant-scoped, no env_id needed."""
        client = self.get_power_platform_client(tenant)
        restored = 0
        failed = 0
        manual_actions: List[str] = []

        for item in items:
            if item.item_type != "POWER_DLP_POLICY":
                continue
            try:
                payload = await self._load_snapshot_item_payload(item, "power-dlp")
                if not payload:
                    manual_actions.append(f"{item.name}: policy definition is empty, cannot restore.")
                    failed += 1
                    continue
                await client.upsert_dlp_policy(payload)
                restored += 1
            except Exception as exc:
                print(f"[{self.worker_id}] DLP restore failed for {item.id}: {exc}")
                manual_actions.append(f"{item.name}: upsert failed — {str(exc)[:200]}")
                failed += 1

        return {
            "restored_count": restored,
            "failed_count": failed,
            "manual_actions": sorted(set(manual_actions)),
            "restore_type": "POWER_DLP",
        }

    # ==================== OneNote Restore ====================

    @staticmethod
    def _onenote_page_bundles(items):
        # Group by page external_id so we can attach content to its metadata entry.
        pages_by_id: Dict[str, Dict[str, SnapshotItem]] = {}
        for item in items:
            if item.item_type == "ONENOTE_PAGE":
                pages_by_id.setdefault(item.external_id, {})["page"] = item
            elif item.item_type == "ONENOTE_PAGE_CONTENT":
                # external_id is "{page_id}:content" — strip suffix
                pid = item.external_id.rsplit(":", 1)[0]
                pages_by_id.setdefault(pid, {})["content"] = item

        return pages_by_id

    async def _restore_onenote_pages(self, graph_client, user_id, items, sec_id_map, manual_actions):
        restored, failed = 0, 0
        for bundle in self._onenote_page_bundles(items).values():
            page_item = bundle.get("page")
            content_item = bundle.get("content")
            if not page_item:
                continue
            meta = self._get_item_metadata(page_item)
            raw = meta.get("raw", {})
            title = raw.get("title") or page_item.name or "(Untitled)"
            old_sec_id = meta.get("sectionId")
            new_sec_id = sec_id_map.get(old_sec_id)
            if not new_sec_id:
                manual_actions.append(f"{title}: parent section not restored, skipping page.")
                failed += 1
                continue

            # Build HTML body — prefer the captured content blob, else a title-only placeholder
            html_bytes: Optional[bytes] = None
            if content_item:
                try:
                    html_bytes = await self._load_snapshot_item_bytes(content_item, "onenote")
                except Exception as exc:
                    # Object-store read errors are per-page: they must not
                    # unwind into restore_in_place and fail the whole job.
                    manual_actions.append(f"{title}: page content blob unreadable — {str(exc)[:200]}")
                    failed += 1
                    continue
            if not html_bytes:
                html_bytes = (f"<html><head><title>{title}</title></head>"
                              f"<body><h1>{title}</h1><p>(content not captured)</p></body></html>").encode()
                manual_actions.append(f"{title}: no ONENOTE_PAGE_CONTENT captured; placeholder body used.")
            try:
                await graph_client._post(
                    f"{graph_client.GRAPH_URL}/users/{user_id}/onenote/sections/{new_sec_id}/pages",
                    html_bytes,
                    headers={"Content-Type": "text/html"},
                )
                restored += 1
            except Exception as exc:
                manual_actions.append(f"{title}: page create failed — {str(exc)[:200]}")
                failed += 1

        return restored, failed

    async def _restore_onenote_items(
        self,
        session: AsyncSession,
        target_resource: Resource,
        items: List[SnapshotItem],
        tenant: Tenant,
    ) -> Dict[str, Any]:
        """Restore OneNote notebooks, sections, and pages for a user.

        Three-pass restore to respect the notebook > section > page hierarchy:
          1. Create notebooks (emit old→new id map)
          2. Create sections under the new notebooks
          3. Create pages with HTML body (from ONENOTE_PAGE_CONTENT blob) under the new sections

        ONENOTE_RESOURCE items (inline images/attachments) are not auto-restored because
        Graph returns new resource URLs that don't match the old src attributes in the
        HTML — a proper fix requires upload-then-rewrite-src which we flag as manual.

        Re-run after a worker restart: nothing to skip. The OneNote API refuses app-only tokens (401 since
        2025-03-31, live 2026-12-10), so this restore creates nothing. If it ever runs delegated, a re-run
        makes every page again: match pages by title + createdDateTime since the job then."""
        graph_client = await self.get_graph_client(tenant)
        user_id = target_resource.external_id
        restored, failed = 0, 0
        manual_actions: List[str] = []
        nb_id_map: Dict[str, str] = {}   # old notebook id → new
        sec_id_map: Dict[str, str] = {}  # old section id → new

        # Pass 1: notebooks
        for item in [i for i in items if i.item_type == "ONENOTE_NOTEBOOK"]:
            meta = self._get_item_metadata(item)
            raw = meta.get("raw", {})
            display_name = raw.get("displayName") or item.name
            if not display_name:
                failed += 1
                continue
            try:
                created = await graph_client._post(
                    f"{graph_client.GRAPH_URL}/users/{user_id}/onenote/notebooks",
                    {"displayName": display_name},
                )
                nb_id_map[item.external_id] = created.get("id")
                restored += 1
            except Exception as exc:
                manual_actions.append(f"{display_name} (notebook): create failed — {str(exc)[:200]}")
                failed += 1

        # Pass 2: sections
        for item in [i for i in items if i.item_type == "ONENOTE_SECTION"]:
            meta = self._get_item_metadata(item)
            raw = meta.get("raw", {})
            display_name = raw.get("displayName") or item.name
            old_nb_id = meta.get("notebookId")
            new_nb_id = nb_id_map.get(old_nb_id)
            if not new_nb_id:
                manual_actions.append(f"{display_name}: parent notebook not restored, skipping section.")
                failed += 1
                continue
            try:
                created = await graph_client._post(
                    f"{graph_client.GRAPH_URL}/users/{user_id}/onenote/notebooks/{new_nb_id}/sections",
                    {"displayName": display_name},
                )
                sec_id_map[item.external_id] = created.get("id")
                restored += 1
            except Exception as exc:
                manual_actions.append(f"{display_name} (section): create failed — {str(exc)[:200]}")
                failed += 1

        # Pass 3: pages — prefer ONENOTE_PAGE_CONTENT (HTML) over ONENOTE_PAGE (metadata)
        pages_restored, pages_failed = await self._restore_onenote_pages(
            graph_client, user_id, items, sec_id_map, manual_actions,
        )
        restored += pages_restored
        failed += pages_failed

        # Inline resources — currently not auto-restored (see docstring)
        resource_count = sum(1 for i in items if i.item_type == "ONENOTE_RESOURCE")
        if resource_count:
            manual_actions.append(
                f"{resource_count} inline resource(s) skipped: Graph assigns new URLs on upload "
                "that don't match stored HTML src attributes. Re-upload via the OneNote UI."
            )

        return {
            "restored_count": restored,
            "failed_count": failed,
            "manual_actions": sorted(set(manual_actions)),
            "restore_type": "ONENOTE",
        }

    async def _resumed_listing(self, graph_client, path: str) -> List[Dict[str, Any]]:
        """A resumed job's listing (all pages) of what its first run may have made; [] if Graph fails."""
        rows, url = [], f"{graph_client.GRAPH_URL}{path}"
        try:
            while url:
                page = await graph_client._get(url)
                rows += page.get("value") or []
                url = page.get("@odata.nextLink")
            return rows
        except Exception as exc:
            print(f"[{self.worker_id}] resumed job: listing {path} failed ({type(exc).__name__}); "
                  f"its items are created again", flush=True)
            return []

    async def _landed_late(self, graph_client, path: str, match) -> Optional[str]:
        """A resumed job's in-flight create (pending receipt, not listed yet): Microsoft's listing lags creation
        by minutes, so poll it until the item shows up or the wait runs out (then it is created again)."""
        # ponytail: fixed wait for the one in-flight item; a POST that never reached Microsoft costs one wait.
        deadline = time.monotonic() + _PLANNER_INFLIGHT_WAIT_S
        while True:
            hit = next((r.get("id") for r in await self._resumed_listing(graph_client, path) if match(r)), None)
            if hit or time.monotonic() >= deadline:
                print(f"[{self.worker_id}] resumed job: in-flight create {'found as ' + hit if hit else 'not found'} "
                      f"in {path}", flush=True)
                return hit
            await asyncio.sleep(_PLANNER_INFLIGHT_POLL_S)

    # ==================== Planner Restore ====================

    async def _restore_planner_items(
        self,
        session: AsyncSession,
        target_resource: Resource,
        items: List[SnapshotItem],
        tenant: Tenant,
    ) -> Dict[str, Any]:
        """Restore Planner plans + buckets + tasks + task details for a group.

        Plans in Graph are owned by M365 Groups — we use the target resource's
        external_id (group id) as the owner. Plans are created first, then buckets
        (a task's backed-up bucketId is the OLD plan's bucket: Graph answers 404, so it
        maps to the new bucket, or is left out for snapshots without buckets), then
        tasks, then details (PATCH needs If-Match with the details' fresh eTag)."""
        graph_client = await self.get_graph_client(tenant)
        group_id = target_resource.external_id
        restored, failed = 0, 0
        manual_actions: List[str] = []
        plan_id_map: Dict[str, str] = {}   # old plan_id → new
        bucket_id_map: Dict[str, str] = {}   # old bucket_id → new
        task_id_map: Dict[str, str] = {}   # old task_id → new

        def fail(item, what: str, reason: str) -> None:
            nonlocal failed
            failed += 1
            manual_actions.append(f"{what}: {reason[:200]}")
            item_failed(item.id, item.external_id, item.name or what, reason)
            print(f"[{self.worker_id}] [PLANNER] {what}: {reason}", flush=True)

        # Re-run after a worker restart: plans, buckets and tasks this job receipted are reused. Microsoft's
        # task listing lags creation by minutes (a restart at 102 of 300 tasks re-created 115), so name /
        # title matching only covers the few made between a create and its receipt. Plans not receipted:
        # the group's plans created since the job was queued, with the backed-up title.
        receipts = self._job_receipts()
        since = resumed_since()
        receipted: Dict[str, str] = {}
        done: Dict[str, str] = {}
        made_plans: Dict[Any, List[str]] = {}
        made_buckets: Dict[str, Dict[Any, List[str]]] = {}
        made_tasks: Dict[str, Dict[Any, List[str]]] = {}
        inflight = None
        if since is not None:
            plans = await self._resumed_listing(graph_client, f"/groups/{group_id}/planner/plans")
            done = await _receipted(receipts)
            inflight = await _inflight(receipts)
            receipted = {k: v for k, v in done.items() if v in {p.get("id") for p in plans}}
            made_plans = _ids_by([p for p in plans if p.get("id") not in receipted.values() and _made_since([p], since)],
                                 lambda p: p.get("title"))

        # Pass 1: plans
        for item in [i for i in items if i.item_type == "PLANNER_PLAN"]:
            meta = self._get_item_metadata(item)
            raw = meta.get("raw", {})
            title = raw.get("title") or item.name
            if not title:
                fail(item, "plan", "backed-up plan has no title")
                continue
            pid = receipted.get(str(item.id))
            if not pid and made_plans.get(title):
                pid = made_plans[title].pop(0)
            if not pid and str(item.id) == inflight:
                pid = await self._landed_late(graph_client, f"/groups/{group_id}/planner/plans", lambda p: (
                    p.get("title") == title and p.get("id") not in {*done.values(), *plan_id_map.values()} and _made_since([p], since)))
                await _receipt(receipts, item, pid)
            if pid:   # the first run's plan
                plan_id_map[item.external_id] = pid
                mine = set(done.values())
                made_buckets[pid] = _ids_by([b for b in await self._resumed_listing(
                    graph_client, f"/planner/plans/{pid}/buckets") if b.get("id") not in mine], lambda b: b.get("name"))
                made_tasks[pid] = _ids_by([t for t in await self._resumed_listing(
                    graph_client, f"/planner/plans/{pid}/tasks") if t.get("id") not in mine], lambda t: t.get("title"))
                restored += 1
                continue
            await _receipt(receipts, item, None, "pending")
            try:
                created = await graph_client._post(
                    f"{graph_client.GRAPH_URL}/planner/plans",
                    {"owner": group_id, "title": title},
                )
                plan_id_map[item.external_id] = created.get("id")
                await _receipt(receipts, item, created.get("id"))
                restored += 1
            except Exception as exc:
                fail(item, f"{title} (plan)", f"create failed — {_graph_reason(exc)}")

        # Pass 2: buckets
        for item in [i for i in items if i.item_type == "PLANNER_BUCKET"]:
            meta = self._get_item_metadata(item)
            raw = meta.get("raw", {})
            name = raw.get("name") or item.name
            new_plan_id = plan_id_map.get(meta.get("planId"))
            if not new_plan_id:
                fail(item, f"{name} (bucket)", "parent plan not restored")
                continue
            first = done.get(str(item.id)) or (made_buckets.get(new_plan_id, {}).get(name) or [None]).pop(0)
            if not first and str(item.id) == inflight:
                first = await self._landed_late(graph_client, f"/planner/plans/{new_plan_id}/buckets", lambda b: (
                    b.get("name") == name and b.get("id") not in {*done.values(), *bucket_id_map.values()}))
                await _receipt(receipts, item, first)
            if first:   # the first run made it
                bucket_id_map[item.external_id] = first
                restored += 1
                continue
            # ponytail: the backed-up orderHint is refused (400 "invalid format"), so buckets take
            # Microsoft's default order; computing new hints from the old order would keep it.
            payload = {"name": name, "planId": new_plan_id}
            await _receipt(receipts, item, None, "pending")
            try:
                created = await graph_client._post(f"{graph_client.GRAPH_URL}/planner/buckets", payload)
                bucket_id_map[item.external_id] = created.get("id")
                await _receipt(receipts, item, created.get("id"))
                restored += 1
            except Exception as exc:
                fail(item, f"{name} (bucket)", f"create failed — {_graph_reason(exc)}")

        # Pass 3: tasks
        for item in [i for i in items if i.item_type == "PLANNER_TASK"]:
            meta = self._get_item_metadata(item)
            raw = meta.get("raw", {})
            title = raw.get("title") or item.name
            old_plan_id = meta.get("planId")
            new_plan_id = plan_id_map.get(old_plan_id)
            if not new_plan_id:
                fail(item, f"{title} (task)", "parent plan not restored")
                continue
            payload = {
                "planId": new_plan_id,
                "title": title,
            }
            # Preserve selected fields — avoid copying IDs or audit fields
            for key in ("dueDateTime", "priority", "percentComplete", "startDateTime"):
                if raw.get(key) is not None:
                    payload[key] = raw[key]
            if raw.get("bucketId") in bucket_id_map:   # else the plan's default (no bucket backed up)
                payload["bucketId"] = bucket_id_map[raw["bucketId"]]
            first = done.get(str(item.id)) or (made_tasks.get(new_plan_id, {}).get(title) or [None]).pop(0)
            if not first and str(item.id) == inflight:
                first = await self._landed_late(graph_client, f"/planner/plans/{new_plan_id}/tasks", lambda t: (
                    t.get("title") == title and t.get("id") not in {*done.values(), *task_id_map.values()}))
                await _receipt(receipts, item, first)
            if first:   # the first run made it; its details are set again
                task_id_map[item.external_id] = first
                restored += 1
                continue
            await _receipt(receipts, item, None, "pending")
            try:
                created = await graph_client._post(
                    f"{graph_client.GRAPH_URL}/planner/tasks", payload,
                )
                task_id_map[item.external_id] = created.get("id")
                await _receipt(receipts, item, created.get("id"))
                restored += 1
            except Exception as exc:
                fail(item, f"{title} (task)", f"create failed — {_graph_reason(exc)}")

        # Pass 4: task details (the backup keeps them in the blob) — PATCH needs If-Match, so GET the eTag first
        for item in [i for i in items if i.item_type == "PLANNER_TASK_DETAILS"]:
            meta = self._get_item_metadata(item)
            old_task_id = meta.get("taskId")
            new_task_id = task_id_map.get(old_task_id)
            if not new_task_id:
                continue  # task wasn't restored, nothing to attach details to
            what = f"details for task {new_task_id}"
            try:
                raw = await self._load_snapshot_item_payload(item, "planner")
            except Exception as exc:
                fail(item, what, f"payload unreadable — {type(exc).__name__}: {exc}")
                continue
            patch_payload: Dict[str, Any] = {}
            for key in ("description", "previewType"):
                if raw.get(key) is not None:
                    patch_payload[key] = raw[key]
            # Checklist / references are maps keyed by id / encoded url; drop read-only fields per entry.
            for key, order, keep in (("checklist", "orderHint", ("@odata.type", "title", "isChecked")),
                                     ("references", "previewPriority", ("@odata.type", "alias", "type"))):
                if raw.get(key):
                    # Microsoft refuses the order hints it calculated itself (400). "<hint before> !" puts an entry
                    # after the one before (learn.microsoft.com/graph/api/resources/planner-order-hint-format).
                    entries = sorted(((k, v) for k, v in raw[key].items() if isinstance(v, dict)),
                                     key=lambda entry: str(entry[1].get(order) or ""))
                    patch_payload[key] = {k: {**{f: v[f] for f in keep if f in v}, order: " !" * n}
                                          for n, (k, v) in enumerate(entries, 1)}
            if not patch_payload:
                continue
            url = f"{graph_client.GRAPH_URL}/planner/tasks/{new_task_id}/details"
            try:
                etag = (await graph_client._get(url)).get("@odata.etag")
                await graph_client._patch(url, patch_payload, headers={"If-Match": etag})
                restored += 1
            except Exception as exc:
                fail(item, what, f"patch failed — {_graph_reason(exc)}")

        if not plan_id_map and items:
            manual_actions.append("No plans restored; verify target group id and Tasks.ReadWrite.All permission.")

        return {
            "restored_count": restored,
            "failed_count": failed,
            "manual_actions": sorted(set(manual_actions)),
            "restore_type": "PLANNER",
        }

    def _job_receipts(self):
        """The bound job's restore_item_receipts (None outside a job): the Planner plans / To Do lists
        it created, so a resumed run reuses them even when Microsoft renamed them."""
        from archive_restore import ImportReceipts
        return ImportReceipts(async_session_factory, current_job_id()) if current_job_id() else None

    # ==================== To Do Restore ====================

    async def _restore_todo_items(
        self,
        session: AsyncSession,
        target_resource: Resource,
        items: List[SnapshotItem],
        tenant: Tenant,
    ) -> Dict[str, Any]:
        """Restore To Do lists + tasks + checklist items + linked resources for a user."""
        graph_client = await self.get_graph_client(tenant)
        user_id = target_resource.external_id
        restored, failed = 0, 0
        manual_actions: List[str] = []
        list_id_map: Dict[str, str] = {}
        task_id_map: Dict[str, str] = {}

        def fail(item, what: str, reason: str) -> None:
            nonlocal failed
            failed += 1
            manual_actions.append(f"{what}: {reason[:200]}")
            item_failed(item.id, item.external_id, item.name or what, reason)
            print(f"[{self.worker_id}] [TODO] {what}: {reason}", flush=True)

        # Re-run after a worker restart: the lists the first run made are the ones this job receipted
        # (Microsoft renames a 2nd list of the same name: "X" → "X (1)"), else a list with the backed-up
        # name holding only tasks created since the job was queued (a list has no createdDateTime; the
        # user's own list of that name holds older tasks). Its tasks are matched by title, their
        # checklist / links by name.
        # ponytail: an unreceipted list the first run left empty is made again (an empty duplicate), never a user's.
        receipts = self._job_receipts()
        since = resumed_since()
        receipted: Dict[str, str] = {}
        made_lists: Dict[Any, List[str]] = {}
        made_tasks: Dict[str, Dict[Any, List[str]]] = {}
        made_task_ids: set = set()
        if since is not None:
            names = {(self._get_item_metadata(i).get("raw") or {}).get("displayName") or i.name
                     for i in items if i.item_type == "TODO_LIST"}
            lists = await self._resumed_listing(graph_client, f"/users/{user_id}/todo/lists")
            receipted = await _receipted(receipts, {lst.get("id") for lst in lists})
            for lst in lists:
                ours = lst.get("id") in receipted.values()
                if ours or (lst.get("displayName") in names and lst.get("wellknownListName") in (None, "none")):
                    tasks = await self._resumed_listing(graph_client, f"/users/{user_id}/todo/lists/{lst['id']}/tasks")
                    if ours or (tasks and _made_since(tasks, since)):
                        if not ours:
                            made_lists.setdefault(lst["displayName"], []).append(lst["id"])
                        made_tasks[lst["id"]] = _ids_by(tasks, lambda t: t.get("title"))

        # Pass 1: lists
        for item in [i for i in items if i.item_type == "TODO_LIST"]:
            meta = self._get_item_metadata(item)
            raw = meta.get("raw", {})
            display_name = raw.get("displayName") or item.name
            if not display_name:
                fail(item, "list", "backed-up list has no name")
                continue
            lid = receipted.get(str(item.id))
            if not lid and made_lists.get(display_name):
                lid = made_lists[display_name].pop(0)
            if lid:   # the first run's list
                list_id_map[item.external_id] = lid
                restored += 1
                continue
            try:
                created = await graph_client._post(
                    f"{graph_client.GRAPH_URL}/users/{user_id}/todo/lists",
                    {"displayName": display_name},
                )
                list_id_map[item.external_id] = created.get("id")
                await _receipt(receipts, item, created.get("id"))
                restored += 1
            except Exception as exc:
                fail(item, f"{display_name} (list)", f"create failed — {_graph_reason(exc)}")

        # Pass 2: tasks
        for item in [i for i in items if i.item_type == "TODO_TASK"]:
            meta = self._get_item_metadata(item)
            raw = meta.get("raw", {})
            title = raw.get("title") or item.name
            old_list_id = meta.get("listId")
            new_list_id = list_id_map.get(old_list_id)
            if not new_list_id:
                fail(item, f"{title} (task)", "parent list not restored")
                continue
            payload: Dict[str, Any] = {"title": title}
            for key in ("body", "dueDateTime", "importance", "status", "categories", "reminderDateTime", "startDateTime"):
                if raw.get(key) is not None:
                    payload[key] = raw[key]
            if made_tasks.get(new_list_id, {}).get(title):   # the first run made it
                task_id_map[item.external_id] = new_id = made_tasks[new_list_id][title].pop(0)
                made_task_ids.add(new_id)
                restored += 1
                continue
            try:
                created = await graph_client._post(
                    f"{graph_client.GRAPH_URL}/users/{user_id}/todo/lists/{new_list_id}/tasks",
                    payload,
                )
                task_id_map[item.external_id] = created.get("id")
                restored += 1
            except Exception as exc:
                fail(item, f"{title} (task)", f"create failed — {_graph_reason(exc)}")

        # Pass 3: checklist items + linked resources
        for item in items:
            if item.item_type not in ("TODO_TASK_CHECKLIST", "TODO_TASK_LINKED"):
                continue
            meta = self._get_item_metadata(item)
            old_task_id = meta.get("taskId")
            old_list_id = meta.get("listId")
            new_task_id = task_id_map.get(old_task_id)
            new_list_id = list_id_map.get(old_list_id)
            if not new_task_id or not new_list_id:
                continue
            sub_path = "checklistItems" if item.item_type == "TODO_TASK_CHECKLIST" else "linkedResources"
            # Blob stores {"value": [...]} — re-create each entry on the new task
            try:
                blob = await self._load_snapshot_item_payload(item, "todo")
            except Exception as exc:
                fail(item, f"{sub_path} for task {new_task_id}", f"payload unreadable — {type(exc).__name__}: {exc}")
                continue
            values = (blob.get("value") if isinstance(blob, dict) else None) or []
            entry_key = lambda e: (e.get("displayName"), e.get("webUrl"))   # noqa: E731
            made = _ids_by(await self._resumed_listing(
                graph_client, f"/users/{user_id}/todo/lists/{new_list_id}/tasks/{new_task_id}/{sub_path}"),
                entry_key) if new_task_id in made_task_ids else {}
            for entry in values:
                if made.get(entry_key(entry)):   # the first run made it
                    made[entry_key(entry)].pop()
                    restored += 1
                    continue
                # Strip fields Graph assigns (id, etag, timestamps) so POST accepts the body
                clean = {k: v for k, v in entry.items() if not k.startswith(("@odata", "createdDateTime", "lastModifiedDateTime")) and k != "id"}
                try:
                    await graph_client._post(
                        f"{graph_client.GRAPH_URL}/users/{user_id}/todo/lists/{new_list_id}/tasks/{new_task_id}/{sub_path}",
                        clean,
                    )
                    restored += 1
                except Exception as exc:
                    fail(item, f"{sub_path} for task {new_task_id}", f"create failed — {_graph_reason(exc)}")

        return {
            "restored_count": restored,
            "failed_count": failed,
            "manual_actions": sorted(set(manual_actions)),
            "restore_type": "TODO",
        }

    # ==================== Entra relationship restorers ====================

    async def _restore_user_manager(self, graph_client: GraphClient, resource: Resource, item: SnapshotItem):
        """Set the target user's manager via PUT /users/{id}/manager/$ref.
        Backup captured the manager's user object; external_id is the manager's id."""
        manager_id = item.external_id or (self._get_item_metadata(item).get("raw") or {}).get("id")
        if not manager_id:
            raise ValueError("USER_MANAGER item has no manager id")
        await graph_client._put(
            f"{graph_client.GRAPH_URL}/users/{resource.external_id}/manager/$ref",
            {"@odata.id": f"{graph_client.GRAPH_URL}/users/{manager_id}"},
        )

    async def _restore_user_direct_report(self, graph_client: GraphClient, resource: Resource, item: SnapshotItem):
        """Direct reports are derived from the manager relationship on the OTHER user.
        Backup captured each direct report's user object; we PUT their manager = this user."""
        report_id = item.external_id or (self._get_item_metadata(item).get("raw") or {}).get("id")
        if not report_id:
            raise ValueError("USER_DIRECT_REPORT item has no user id")
        await graph_client._put(
            f"{graph_client.GRAPH_URL}/users/{report_id}/manager/$ref",
            {"@odata.id": f"{graph_client.GRAPH_URL}/users/{resource.external_id}"},
        )

    async def _restore_user_group_membership(self, graph_client: GraphClient, resource: Resource, item: SnapshotItem):
        """Re-add the user to the group via POST /groups/{id}/members/$ref."""
        group_id = item.external_id or (self._get_item_metadata(item).get("raw") or {}).get("id")
        if not group_id:
            raise ValueError("USER_GROUP_MEMBERSHIP item has no group id")
        await graph_client._post(
            f"{graph_client.GRAPH_URL}/groups/{group_id}/members/$ref",
            {"@odata.id": f"{graph_client.GRAPH_URL}/directoryObjects/{resource.external_id}"},
        )

    # ==================== Utility Methods ====================

    def _extract_power_bi_workspace_id(self, resource: Resource) -> Optional[str]:
        metadata = resource.extra_data or {}
        workspace_id = metadata.get("workspace_id")
        if workspace_id:
            return workspace_id
        if resource.external_id and resource.external_id.startswith("pbi_ws_"):
            return resource.external_id.replace("pbi_ws_", "", 1)
        return resource.external_id

    def _get_item_metadata(self, item: SnapshotItem) -> Dict[str, Any]:
        return getattr(item, "extra_data", None) or getattr(item, "metadata", None) or {}

    async def _load_snapshot_item_payload(self, item: SnapshotItem, resource_type: str) -> Dict[str, Any]:
        """Load a snapshot item's JSON payload — inline ``raw`` metadata
        first, else its blob via the storage facade. Routed through
        azure_storage_manager (not the Azure-only blob_service_client)
        so SeaweedFS/Wasabi deployments read real bytes instead of
        silently exporting ``{}`` as success. A row that advertises a
        blob_path but whose blob is unreadable raises so per-item
        handlers count the failure."""
        metadata = self._get_item_metadata(item)
        if _catalogue_item(item):
            if not isinstance(metadata.get("raw"), dict):
                from shared.chat_catalogue_gc import catalogue_read_pin
                async with catalogue_read_pin(async_session_factory, snapshot_ids=[item.snapshot_id]):
                    async with async_session_factory() as session:
                        physical = await session.get(SnapshotItem, item.id)
                        prepared = await self._materialize_catalogue_selection(session, [physical] if physical else [], include_children=False)
                        if not prepared:
                            raise ValueError("selected catalogue item is unavailable")
                        metadata = self._get_item_metadata(prepared[0])
            if not isinstance(metadata.get("raw"), dict):
                raise ValueError("captured binary attachments require descriptor-aware export")
            return metadata["raw"]
        if raw_in_blob(item):
            # Body-in-blob EMAIL row: the email container only; a miss raises (item counts as failed).
            return await load_mail_raw(item, email_blob_reader(
                azure_storage_manager.get_shard_for_item(await with_item_resource(item)), item.tenant_id))
        if metadata.get("raw"):
            return metadata["raw"]

        if not item.blob_path:
            return {}

        container_name = azure_storage_manager.get_container_name(str(item.tenant_id), resource_type)
        shard = azure_storage_manager.get_shard_for_item(await with_item_resource(item))
        payload_bytes = await shard.download_blob(container_name, item.blob_path)
        if payload_bytes is None:
            raise RuntimeError(
                f"snapshot item blob missing: {container_name}/{item.blob_path}"
            )
        return json.loads(payload_bytes.decode("utf-8"))

    async def _load_snapshot_item_bytes(self, item: SnapshotItem, workload: str) -> Optional[bytes]:
        """Download a snapshot item's blob as raw bytes (for ZIP packages
        etc.) via the storage facade — backend-agnostic, unlike the old
        Azure-pinned blob_service_client path. Returns None when the item
        has no blob or the blob is gone; callers count that as a failure."""
        if not item.blob_path:
            return None
        container_name = azure_storage_manager.get_container_name(str(item.tenant_id), workload)
        shard = azure_storage_manager.get_shard_for_item(await with_item_resource(item))
        return await shard.download_blob(container_name, item.blob_path)

    def get_power_platform_client(self, tenant: Tenant) -> PowerPlatformClient:
        """Build a Power Platform Admin API client using the tenant's Graph app credentials."""
        client_id = tenant.graph_client_id or settings.MICROSOFT_CLIENT_ID
        client_secret = settings.MICROSOFT_CLIENT_SECRET
        tenant_id = tenant.external_tenant_id or settings.MICROSOFT_TENANT_ID
        return PowerPlatformClient(client_id=client_id, client_secret=client_secret, tenant_id=tenant_id)

    def _create_eml_from_json(self, email_data: Dict) -> str:
        """Create EML file content from email JSON"""
        subject = email_data.get("subject", "No Subject")
        body = (email_data.get("body") or {}).get("content") or ""
        from_addr = ((email_data.get("from") or {}).get("emailAddress") or {}).get("address") or "unknown@unknown.com"
        to_addrs = ", ".join([
            ((r or {}).get("emailAddress") or {}).get("address") or ""
            for r in email_data.get("toRecipients") or []
        ])
        date = email_data.get("sentDateTime", email_data.get("receivedDateTime", ""))

        eml = f"From: {from_addr}\r\n"
        eml += f"To: {to_addrs}\r\n"
        eml += f"Subject: {subject}\r\n"
        eml += f"Date: {date}\r\n"
        eml += f"Content-Type: text/html; charset=\"utf-8\"\r\n"
        eml += f"\r\n"
        eml += f"{body}\r\n"

        return eml

    async def get_graph_client(self, tenant: Tenant) -> GraphClient:
        """Get Graph client for a tenant using next available app registration"""
        app = multi_app_manager.get_next_app()
        return GraphClient(
            client_id=app.client_id,
            client_secret=app.client_secret,
            tenant_id=tenant.external_tenant_id,
        )

    def get_power_bi_client(self, tenant: Tenant) -> PowerBIClient:
        return PowerBIClient(
            tenant_id=tenant.external_tenant_id or settings.EFFECTIVE_POWER_BI_TENANT_ID,
            refresh_token=PowerBIClient.get_refresh_token_from_tenant(tenant), patience=600.0,
        )

    async def update_job_status(
        self,
        session: AsyncSession,
        job_id: uuid.UUID,
        status: JobStatus,
        result: Optional[Dict] = None,
        error_message: Optional[str] = None,
    ):
        """Update job status"""
        if result and result.get("chat_inventory_format") == 1 and status in {JobStatus.COMPLETED, JobStatus.PARTIAL, JobStatus.FAILED}:
            values = {"status": status, "result": result, "completed_at": datetime.utcnow()}
            if status != JobStatus.FAILED:
                values["progress_pct"] = 100
            if error_message:
                values["error_message"] = error_message
            changed = await session.execute(update(Job).where(Job.id == job_id,
                Job.status.in_([JobStatus.RUNNING, JobStatus.RETRYING])).values(**values))
            if not changed.rowcount:
                raise CatalogueExportCancelled("catalogue export owner is no longer active")
            return
        job = await session.get(Job, job_id)
        if job:
            job.status = status
            if status in (JobStatus.COMPLETED, JobStatus.PARTIAL):
                job.completed_at = datetime.utcnow()
                job.progress_pct = 100
            elif status == JobStatus.FAILED:
                # Terminal too — stamp completed_at the way
                # handle_restore_failure does on the exception path.
                job.completed_at = datetime.utcnow()
            if error_message:
                job.error_message = error_message
            if result:
                job.result = result
            await session.flush()

    async def handle_restore_failure(
        self,
        session: AsyncSession,
        job_id: uuid.UUID,
        error: Exception,
        *, catalogue_fenced=False,
    ):
        """Handle restore job failure"""
        if catalogue_fenced:
            from sqlalchemy import func
            changed = await session.execute(update(Job).where(Job.id == job_id,
                Job.status.in_([JobStatus.RUNNING, JobStatus.RETRYING])).values(
                    attempts=func.coalesce(Job.attempts, 0) + 1, error_message=str(error),
                    status=JobStatus.FAILED, completed_at=datetime.utcnow()))
            return bool(changed.rowcount)
        job = await session.get(Job, job_id)
        if job:
            job.attempts += 1
            job.error_message = str(error)

            # Always terminal: consume_queue ACKs the RMQ message even on
            # failure, so nothing ever redelivers a restore — RETRYING
            # would be a dead-end state the UI shows forever with no
            # retry actually coming.
            job.status = JobStatus.FAILED
            job.completed_at = datetime.utcnow()

    async def log_audit_event(
        self, job_id: uuid.UUID, message: Dict, result: Dict,
        action: str = "RESTORE_COMPLETED", outcome: str = "SUCCESS",
    ):
        """Best-effort audit emission for any restore lifecycle event.
        Defaults preserve the old "completed/success" behaviour for any
        existing call sites that don't pass action/outcome explicitly."""
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                await client.post(f"{settings.AUDIT_SERVICE_URL}/api/v1/audit/log", headers=internal_audit_headers(), json={
                    "action": action,
                    "tenant_id": message.get("tenantId"),
                    "org_id": None,
                    "actor_type": "WORKER",
                    "resource_id": message.get("resourceId"),
                    "resource_type": message.get("resourceType"),
                    "outcome": outcome,
                    "job_id": str(job_id),
                    "details": {
                        "restore_type": message.get("restoreType", "IN_PLACE"),
                        "restored_count": result.get("restored_count", result.get("exported_count", 0)),
                        "failed_count": result.get("failed_count", 0),
                        **({"done_with_errors": True} if result.get("done_with_errors") else {}),
                        **({"error": result["error"]} if result.get("error") else {}),
                    },
                })
        except Exception as e:
            print(f"[{self.worker_id}] Failed to log audit event: {e}")


# Global worker instance
worker = RestoreWorker()


async def main():
    """Start the restore worker"""
    from shared.storage.startup import startup_router, shutdown_router
    from shared import core_metrics
    from shared.graph_rate_limiter import graph_rate_limiter
    core_metrics.init()
    await graph_rate_limiter.maybe_init_redis()
    print("Starting restore worker...")
    await startup_router(required=True)
    # At-rest encryption hook so restores can decrypt encrypted blobs on read
    # (no-op unless BACKUP_ENCRYPTION_* env is configured).
    from shared.crypto import bootstrap as _enc_bootstrap
    if await _enc_bootstrap.install(async_session_factory):
        print("[main] at-rest encryption hook installed")
    try:
        await worker.start()
    finally:
        await shutdown_router()


if __name__ == "__main__":
    # Demote aio-pika's "Future exception was never retrieved" /
    # ECONNRESET noise to debug — robust-connection layer recovers
    # silently; the warning is cosmetic.
    from shared.asyncio_handlers import install_robust_loop_handler

    async def _main_with_handler():
        install_robust_loop_handler()
        await main()

    asyncio.run(_main_with_handler())
