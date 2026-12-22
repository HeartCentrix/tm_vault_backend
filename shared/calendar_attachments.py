"""Evidence for event attachments, including unlinked inline files."""

from contextlib import aclosing

import httpx

from shared.provider_read import ProviderReadError


ATTACHMENT_INDEX = "attachments($select=id,isInline,size)"


def valid_attachment_list(items) -> bool:
    """No missing or duplicate IDs can be accepted as a complete listing."""
    if not isinstance(items, list):
        return False
    ids = set()
    for item in items:
        key = item.get("id") if isinstance(item, dict) else None
        if not isinstance(key, str) or not key.strip() or key in ids:
            return False
        ids.add(key)
    return True


async def event_pages(graph, url):
    """On unsupported expansion, retain the original inventory and check each event directly."""
    started = False
    try:
        async with aclosing(
            graph._iter_pages(url + "&$expand=" + ATTACHMENT_INDEX, params=None)
        ) as pages:
            async for page in pages:
                started = True
                yield page
    except httpx.HTTPStatusError as exc:
        if started or exc.response.status_code not in (400, 501):
            raise
        async with aclosing(graph._iter_pages(url, params=None)) as pages:
            async for page in pages:
                started = True
                yield page
    if not started:
        raise ProviderReadError("calendar_inventory_incomplete")


def needs_attachment_read(event):
    """A negative flag alone cannot certify that no inline file exists."""
    count = event.get("attachments@odata.count", 0)
    return not (
        event.get("attachments") == []
        and not event.get("hasAttachments")
        and "attachments@odata.nextLink" not in event
        and type(count) is int
        and count == 0
    )


def verify_attachment_index(event, files):
    """The direct collection must include all evidence already observed in the event."""
    known = event.get("attachments", [])
    if not valid_attachment_list(files) or not valid_attachment_list(known):
        raise ProviderReadError("calendar_attachment_ids_invalid")
    count = event.get("attachments@odata.count", len(files))
    if (
        type(count) is not int
        or count != len(files)
        or (event.get("hasAttachments") and not files)
        or ("attachments@odata.nextLink" in event and len(files) <= len(known))
        or not {f["id"] for f in known} <= {f["id"] for f in files}
    ):
        raise ProviderReadError("calendar_attachment_index_mismatch")


async def verify_replayed_files(session, rows):
    """An idempotent insert may reuse a row only if the earlier file matches."""
    from sqlalchemy import select, tuple_
    from shared.models import SnapshotItem

    files = [row for row in rows if row.get("item_type") == "EVENT_ATTACHMENT" and row.get("blob_path")]   # a link has none
    if not files:
        return
    keys = [(row["snapshot_id"], row["external_id"]) for row in files]
    existing = await session.execute(select(
        SnapshotItem.snapshot_id, SnapshotItem.external_id,
        SnapshotItem.content_checksum, SnapshotItem.content_size,
    ).where(
        SnapshotItem.item_type == "EVENT_ATTACHMENT",
        tuple_(SnapshotItem.snapshot_id, SnapshotItem.external_id).in_(keys),
    ))
    committed = {(sid, ext): (digest, size) for sid, ext, digest, size in existing}
    for row, (sid, ext) in zip(files, keys):
        expected = (row.get("content_checksum"), row.get("content_size"))
        if not expected[0] or committed.get((sid, ext)) != expected:
            raise RuntimeError("event attachment replay differs from the committed file")
