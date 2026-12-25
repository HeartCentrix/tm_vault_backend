"""Shared helpers for fetching backed-up mail bodies + attachments from blob
storage.

Originally lived as private methods on ``FolderExportTask`` in
``mail_export.py`` (the MBOX/EML pipeline).  Extracted here so the new PST
writers (``pst_writers/mail.py``) can reuse the exact same fetch logic
without dragging in the whole folder-export task.

Both functions are kept dependency-free apart from ``shared.mime_builder`` —
the caller passes the shard, container, and (for attachments) the
``include_attachments`` toggle explicitly.
"""
from __future__ import annotations

import json
import logging
import os
import sys
from typing import List, Optional, Sequence, Tuple, Union

ContainerCandidates = Union[str, Sequence[str]]


def _normalize_containers(source_container: ContainerCandidates,
                          extra: Optional[Sequence[str]] = None) -> Tuple[str, ...]:
    """Build an ordered, de-duplicated tuple of containers to try.

    ``source_container`` may be a single string (back-compat) or a sequence;
    ``extra`` (e.g. ``item._source_container_candidates``) is appended after
    the primary candidates so per-item dedup-relocations can override the
    orchestrator default. Empty entries are dropped.
    """
    out: List[str] = []
    seen = set()
    seq: Tuple[str, ...]
    if isinstance(source_container, str):
        seq = (source_container,) if source_container else ()
    else:
        seq = tuple(source_container or ())
    for c in seq:
        if c and c not in seen:
            seen.add(c)
            out.append(c)
    if extra:
        for c in extra:
            if c and c not in seen:
                seen.add(c)
                out.append(c)
    return tuple(out)


def _row_containers(row) -> List[str]:
    """Per-row extra containers: dedup relocations, the legacy mailbox fallback,
    and — for ARCHIVE_* rows — the archive container, where
    shared/archive_enrichment.py stores archive attachment bytes. Callers pass
    only mail containers as ``source_container``, so without this every archive
    item with a file attachment failed EML/MBOX export."""
    extra = list(getattr(row, "_source_container_candidates", None) or ())
    if getattr(row, "_mailbox_fallback_container", None):
        extra.append(row._mailbox_fallback_container)
    tenant_id = getattr(row, "tenant_id", None)
    if tenant_id and str(getattr(row, "item_type", "") or "").startswith("ARCHIVE_"):
        from shared.azure_storage import azure_storage_manager
        extra.append(azure_storage_manager.get_container_name(str(tenant_id), "archive"))
    return extra


async def _download_first_hit(shard, containers: Sequence[str], blob_path: str):
    """Try each container in order; return (bytes, container) on first hit
    or (None, None) on miss across all candidates. ``download_blob`` returns
    None for NoSuchKey/NoSuchBucket so callers can branch on data is None."""
    for c in containers:
        try:
            data = await shard.download_blob(c, blob_path)
        except Exception as exc:
            logger.debug("download miss container=%s path=%s: %s: %s",
                         c, blob_path, type(exc).__name__, exc)
            continue
        if data is not None:
            return data, c
    return None, None

# The restore-worker runtime mounts /app/shared, so `from shared.X import ...`
# works in production. Tests import via shim that preloads the module; we
# also allow repo-root imports when PYTHONPATH=.
_HERE = os.path.dirname(__file__)
_SHARED = os.path.abspath(os.path.join(_HERE, "..", "..", "shared"))
if os.path.isdir(_SHARED) and os.path.dirname(_SHARED) not in sys.path:
    sys.path.insert(0, os.path.dirname(_SHARED))

from shared.drive_integrity import DAMAGED  # noqa: E402
from shared.mime_builder import AttachmentRef  # noqa: E402
from shared.mail_raw import email_blob_reader, load_mail_raw  # noqa: E402

logger = logging.getLogger(__name__)


class AttachmentUnavailable(RuntimeError):
    """A captured attachment (it has ``blob_path``) could not be read back —
    storage outage or lost blob. Fails the whole message so the export
    counts it and ends PARTIAL; rows the backup never captured (no
    ``blob_path`` / ``inline_b64``) are still skipped quietly. ``why``: the
    same for the customer, when it is known."""

    def __init__(self, message, why=None):
        super().__init__(message)
        self.why = why


async def fetch_message(item, shard, source_container: ContainerCandidates) -> Optional[dict]:
    """Fetch raw Graph message JSON for a SnapshotItem.

    Resolution priority:

    1. ``item.extra_data["raw"]`` (or ``item.metadata["raw"]``) when the
       backup pipeline stored the message body inline on the row (Tier 2 —
       USER_MAIL).  No Azure round-trip.
    2. ``item.blob_path`` — download from ``shard``/``source_container``.
    3. Legacy fallback — list blobs under the snapshot prefix and match by
       external_id suffix.  Used for SnapshotItem rows created before
       ``blob_path`` was persisted.

    Returns ``None`` if all three fail (caller treats as a per-item failure).
    """
    # Fast path — Tier 2 USER_MAIL backup stores the Graph message JSON
    # directly on the SnapshotItem row in extra_data.raw; no Azure blob is
    # written for the message body (only attachments go to Azure). Use the
    # inline payload when it's present to skip Azure entirely.
    # Body-in-blob rows (shared/mail_raw.py) read the email container only and raise
    # MailRawUnavailable on any miss, so the item counts as failed instead of exporting a slim body.
    if getattr(item, "blob_path", None) and getattr(item, "backend_id", None):
        # ``shard`` is one bucket for the whole export; the body is in the storage and bucket of its row.
        from shared.azure_storage import azure_storage_manager, with_item_resource
        from shared.storage.errors import BackendNotFoundError
        try:
            shard = azure_storage_manager.get_shard_for_item(await with_item_resource(item))
        except BackendNotFoundError:
            pass
    raw_inline = await load_mail_raw(item, email_blob_reader(shard, getattr(item, "tenant_id", None)))
    if raw_inline:
        ext_id = getattr(item, "external_id", "") or ""
        logger.debug(
            "fetch_message: using inline extra_data.raw ext_id=%s fields=%s",
            ext_id[:40],
            list(raw_inline.keys())[:8],
        )
        return raw_inline

    blob_path = getattr(item, "blob_path", None)

    # Container candidates: orchestrator-resolved primary + secondary list
    # (RESOURCE_TYPE_TO_WORKLOADS), plus any per-item fallback the call
    # site stamped (legacy `_mailbox_fallback_container` is still honored
    # but the canonical attribute is `_source_container_candidates`).
    container_candidates = _normalize_containers(source_container, _row_containers(item))

    # Legacy fallback — some SnapshotItem rows were created before blob_path
    # was persisted. Reconstruct by listing blobs under the snapshot's prefix
    # and matching on external_id (the last path segment of the canonical
    # backup path: tenant/resource/snapshot/timestamp/external_id).
    resolved_container = container_candidates[0] if container_candidates else ""
    if not blob_path:
        ext_id = getattr(item, "external_id", "") or ""
        snap_id = str(getattr(item, "snapshot_id", "") or "")
        logger.debug(
            "fetch_message: blob_path=NULL, attempting list-and-match ext_id=%s",
            ext_id[:40],
        )

        matched = None
        matched_container = None
        for cand in container_candidates:
            try:
                async for name in shard.list_blobs(cand):
                    if snap_id and snap_id not in name:
                        continue
                    if name.endswith(f"/{ext_id}"):
                        matched = name
                        matched_container = cand
                        break
                if matched:
                    break
                logger.debug("fetch_message: no match in container=%s", cand)
            except Exception as exc:
                logger.debug(
                    "fetch_message: list container=%s failed: %s: %s",
                    cand,
                    type(exc).__name__,
                    exc,
                )

        if matched:
            blob_path = matched
            resolved_container = matched_container
            logger.debug(
                "fetch_message: recovered blob_path=%s container=%s",
                blob_path,
                resolved_container,
            )
        else:
            logger.debug(
                "fetch_message: no blob matched ext_id=%s under snapshot=%s",
                ext_id[:40],
                snap_id,
            )

    if not blob_path:
        ext_id = getattr(item, "external_id", "") or ""
        logger.debug(
            "fetch_message: blob_path resolution FAILED ext_id=%s",
            ext_id[:40],
        )
        return None

    logger.debug(
        "fetch_message: containers=%s path=%s",
        list(container_candidates),
        blob_path,
    )
    raw, hit_container = await _download_first_hit(shard, container_candidates, blob_path)
    if raw is None:
        logger.debug(
            "fetch_message: blob MISSING across all candidates path=%s",
            blob_path,
        )
        return None
    logger.debug(
        "fetch_message: blob fetched size=%d container=%s path=%s",
        len(raw), hit_container, blob_path,
    )
    return json.loads(raw.decode("utf-8"))


async def read_attachment_bytes(att, source_container: ContainerCandidates):
    """Return None only for an unresolved row. An empty captured file is valid content."""
    import base64
    import hashlib

    ed = getattr(att, "extra_data", None) or {}
    path = getattr(att, "blob_path", None)
    inline = ed.get("inline_b64")
    expected = getattr(att, "content_checksum", None)
    size = getattr(att, "content_size", None)
    if not path and inline is None:
        if expected or ed.get("resolved"):
            raise AttachmentUnavailable("attachment receipt has no storage location")
        return None
    try:
        if path:
            from shared.azure_storage import azure_storage_manager, with_item_resource
            shard = azure_storage_manager.get_shard_for_item(await with_item_resource(att))
            containers = _normalize_containers(source_container, _row_containers(att))
            data, _ = await _download_first_hit(shard, containers, path)
        else:
            data = base64.b64decode(inline, validate=True)
    except Exception as exc:
        raise AttachmentUnavailable("attachment read failed") from exc
    if data is None:
        raise AttachmentUnavailable("attachment storage unavailable")
    if expected:
        if (size is not None and len(data) != size) or hashlib.sha256(data).hexdigest() != expected:
            raise AttachmentUnavailable("attachment receipt mismatch", DAMAGED)
    elif not data and (size or not path):
        raise AttachmentUnavailable("unverified empty attachment")
    return data


async def mailbox_attachment_bytes(att, tenant_id):
    """Read the source catalog row even when the restore targets another mailbox."""
    containers = []
    if getattr(att, "blob_path", None):
        from shared.azure_storage import azure_storage_manager as storage
        tenant = str(getattr(att, "tenant_id", None) or tenant_id)
        containers = [storage.get_container_name(tenant, name)
                      for name in ("email", "mailbox", "group-mailbox")]
    return await read_attachment_bytes(att, containers)


async def gather_item_attachments(
    email_att_rows: list,
    shard,
    source_container: ContainerCandidates,
    include_attachments: bool = True,
    left_out: Optional[list] = None,
) -> List[AttachmentRef]:
    """Rebuild ``itemAttachment`` (mail-in-mail) rows as ``message/rfc822``
    :class:`AttachmentRef` objects so a nested email embeds natively in the
    parent's EML/MBOX.

    ``email_att_rows`` are the rich ``EMAIL_ATTACHMENT`` SnapshotItem-like
    siblings stamped on the parent EMAIL as ``_email_attachment_items``.
    ``fileAttachment`` rows become ordinary (or inline, with Content-ID) parts
    via :func:`_file_attachment_ref`; ``referenceAttachment`` stays skipped.

    The nested email's stored JSON bytes come from ``blob_path`` (downloaded via
    the same ``_download_first_hit`` machinery used for file attachments) or,
    when the backup inlined a small nested message, from
    ``extra_data.inline_b64``. One that cannot be used gives way to a small text
    file with its name, and (name, why) is added to ``left_out``; without that
    list it fails the message.
    """
    import json as _json
    import os as _os

    from shared.mime_builder import build_nested_message_attachment

    if not include_attachments or not email_att_rows:
        return []

    max_bytes = int(
        _os.environ.get("PST_MAX_ATTACHMENT_BYTES", str(150 * 1024 * 1024))
    )
    out: List[AttachmentRef] = []
    for att in email_att_rows:
        ed = getattr(att, "extra_data", None) or {}
        kind = (ed.get("attachment_kind") or "").lower()
        if "itemattachment" not in kind:
            if not kind or "fileattachment" in kind:
                ref = await _file_attachment_ref(att, ed, source_container, max_bytes)
                if ref is not None:
                    out.append(ref)
            continue  # referenceAttachment: a link, no bytes to embed
        name = getattr(att, "name", "?")
        try:
            raw = await read_attachment_bytes(att, source_container)
            if raw is None:
                continue   # the backup never had it: the export says so
            if not raw:
                raise AttachmentUnavailable(f"itemAttachment {name}: empty")
            if len(raw) > max_bytes:
                raise AttachmentUnavailable(f"itemAttachment {name}: over size limit", "over the size limit of this export")
            nested = _json.loads(raw.decode("utf-8"))
            out.append(build_nested_message_attachment(nested))
        except Exception as exc:
            if left_out is None:
                raise exc if isinstance(exc, AttachmentUnavailable) else AttachmentUnavailable(
                    f"itemAttachment {name}: invalid nested message") from exc
            why = getattr(exc, "why", None) or "stored content is not readable"
            left_out.append((name, why))
            out.append(AttachmentRef(f"{name}.txt", "text/plain", f"Attachment '{name}' is missing: {why}.".encode()))
    return out


async def _file_attachment_ref(att, ed: dict, source_container: ContainerCandidates,
                               max_bytes: int) -> Optional[AttachmentRef]:
    """A stored ``fileAttachment`` row as an :class:`AttachmentRef`. Bytes come
    from ``extra_data.inline_b64`` (small attachments) or the row's own backend
    via ``blob_path``. Rows the backup could not resolve carry neither and are
    skipped; the backup already marked that snapshot PARTIAL. A captured row
    whose bytes cannot be read raises :class:`AttachmentUnavailable`."""
    name = getattr(att, "name", None) or "attachment"
    raw = stream = None
    if getattr(att, "blob_path", None):
        from shared.azure_storage import azure_storage_manager, with_item_resource
        source = azure_storage_manager.get_shard_for_item(await with_item_resource(att))
        if hasattr(source, "download_blob_stream"):
            containers = _normalize_containers(source_container, _row_containers(att))
            stream = _verified_attachment_stream(source, containers, att)
    if stream is None:
        raw = await read_attachment_bytes(att, source_container)
        if raw is None:
            return None
    if raw is not None and len(raw) > max_bytes:
        raise AttachmentUnavailable(f"file attachment {name}: exceeds in-memory size limit")
    cid = str(ed.get("content_id") or ed.get("contentId") or "").strip("<>")
    return AttachmentRef(
        name=name,
        content_type=ed.get("content_type") or "application/octet-stream",
        data_bytes=raw, data_stream=stream,
        content_id=cid or None,
        inline=bool(ed.get("is_inline")),
    )


async def _verified_attachment_stream(source, containers, row):
    """Check the plaintext receipt before the caller publishes the spool."""
    import hashlib
    expected = getattr(row, "content_checksum", None)
    size = getattr(row, "content_size", None)
    digest = hashlib.sha256() if expected else None
    received = 0
    async for chunk in _attachment_stream(source, containers, row.blob_path):
        received += len(chunk)
        if digest is not None:
            digest.update(chunk)
        yield chunk
    if digest is not None:
        if (size is not None and received != size) or digest.hexdigest() != expected:
            raise AttachmentUnavailable("attachment receipt mismatch")
    elif not received and size:
        raise AttachmentUnavailable("empty attachment stream")


async def _attachment_stream(shard, containers, path):
    """Only fall back before emitting bytes. A partial read must never
    be concatenated with the beginning of a second copy."""
    for container in containers:
        started = False
        try:
            async for chunk in shard.download_blob_stream(container, path):
                if chunk:
                    started = True
                    yield chunk
            if started:
                return
            # A missing object may also yield no chunks. Preserve valid
            # zero-byte files, including authenticated empty plaintext.
            head = getattr(shard, "head_blob", None) or getattr(shard, "get_blob_properties", None)
            if head is not None:
                props = await head(container, path)
                if props and props.get("size") == 0:
                    return
                encrypted = getattr(shard, "head_is_encrypted", None)
                if props and encrypted and await encrypted(container, path):
                    return
        except Exception as exc:
            if started:
                raise AttachmentUnavailable(f"attachment {path}: interrupted stream") from exc
    raise AttachmentUnavailable(f"attachment {path}: stored bytes unreadable")


async def gather_attachments(
    att_paths: list,
    shard,
    source_container: ContainerCandidates,
    include_attachments: bool = True,
) -> List[AttachmentRef]:
    """Legacy path-only captures use the same lazy reader as rich rows."""
    if not include_attachments:
        return []
    containers = _normalize_containers(source_container)
    return [
        AttachmentRef(
            name=path.rsplit("/", 1)[-1], content_type="application/octet-stream",
            data_stream=_attachment_stream(shard, containers, path),
        )
        for path in att_paths
    ]
