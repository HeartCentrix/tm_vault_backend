"""A group post as a mail file (.eml): its text with its pictures, its files, and its links as .url files."""
from __future__ import annotations

from sqlalchemy import Text, any_, bindparam, select
from sqlalchemy.dialects.postgresql import ARRAY

from mail_fetch import AttachmentUnavailable, mailbox_attachment_bytes
from shared.mime_builder import AttachmentRef, build_eml_streaming
from shared.models import Snapshot, SnapshotItem, SnapshotStatus

POST, ATTACHMENT = "GROUP_MAILBOX_POST", "GROUP_MAILBOX_ATTACHMENT"


async def with_attachments(session, items):
    """``items``, each post with its attachment rows in ``_post_attachments``: from whatever run of the group, a
    post never changes. An attachment picked along with its post is in the post's file, not beside it."""
    posts = {}
    for item in items:
        if item.item_type == POST and (item.extra_data or {}).get("raw"):
            item._post_attachments = []
            posts.setdefault(item.external_id, []).append(item)
    if not posts:
        return items
    groups = select(Snapshot.resource_id).where(Snapshot.id.in_({p.snapshot_id for ps in posts.values() for p in ps}))
    rows = await session.scalars(
        select(SnapshotItem).join(Snapshot, Snapshot.id == SnapshotItem.snapshot_id).where(
            SnapshotItem.item_type == ATTACHMENT, Snapshot.resource_id.in_(groups),
            SnapshotItem.parent_external_id == any_(bindparam(None, list(posts), type_=ARRAY(Text))),
            Snapshot.status.notin_((SnapshotStatus.FAILED, SnapshotStatus.PENDING_DELETION)))
        .distinct(SnapshotItem.external_id).order_by(SnapshotItem.external_id, Snapshot.created_at.desc()))
    for row in rows:
        for post in posts[row.parent_external_id]:
            post._post_attachments.append(row)
    return [i for i in items if i.item_type != ATTACHMENT or i.parent_external_id not in posts]


async def post_file(post, unreadable):
    """The .eml, piece by piece. ``unreadable(names)`` is told of attachments the backup has but cannot read back.
    What is missing is named in the mail by a small text file."""
    parts, lost = [], []
    for row in post._post_attachments:
        meta, name = row.extra_data or {}, row.name or "attachment"
        if meta.get("source_url") and not row.blob_path:
            address = "".join(str(meta["source_url"]).split())
            parts.append(AttachmentRef(name + ".url", "application/octet-stream", f"[InternetShortcut]\r\nURL={address}\r\n".encode()))
            continue
        why = f"Microsoft refused it (HTTP {meta['refused']})" if meta.get("refused") else "the backup does not have it"
        try:
            data = await mailbox_attachment_bytes(row, post.tenant_id)
        except AttachmentUnavailable:
            data, why = None, "it could not be read from the backup"
            lost.append(name)
        if data is None:
            parts.append(AttachmentRef(name + ".txt", "text/plain", f"Attachment '{name}' is missing: {why}.".encode()))
            continue
        parts.append(AttachmentRef(name, meta.get("content_type") or "application/octet-stream", data,
                                   content_id=str(meta.get("content_id") or "").strip("<>") or None,
                                   inline=bool(meta.get("is_inline"))))
    if lost:
        unreadable(lost)
    async for piece in build_eml_streaming(post.extra_data["raw"], parts):
        yield piece
