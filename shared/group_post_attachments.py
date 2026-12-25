"""The attachments of group posts: files, the pictures in the text (its ``cid:`` images) and links.

Graph shows them only through the post. The attachment list itself is closed to application permissions (403), and
``hasAttachments`` is false on a post whose only attachments are pictures in its text. So the posts are listed with
LISTED, which names every attachment, without its bytes, in the same request. What the backup does not have yet is
read once: a post's small ones with one request, larger ones one by one.

A post stored before without them (an older build, a failed read) gets them from a later run, for as long as that
run took itself (``may_heal``); the next one carries on.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import time
import uuid

from sqlalchemy import text

from shared import provider_error
from shared.graph_client import ATTACHMENT_METADATA_SELECT
from shared.provider_admission import ProviderDeferred
from shared.provider_runtime import ProviderBudgetExhausted

LISTED = f"$expand=attachments($select={ATTACHMENT_METADATA_SELECT})"
LINK_PROPS = ("providerType", "permission", "isFolder")
TYPE = "GROUP_MAILBOX_ATTACHMENT"
AT_ONCE = 8
now = time.monotonic


def refused_for_good(status):
    """Microsoft will answer the same next time. Not so: our sign-in (401), a wait (408, 429), a lock (409, 423, 425)."""
    return status is not None and 400 <= status < 500 and status not in (401, 408, 409, 423, 425, 429)


def take_listed(post):
    """Remove what LISTED added from ``post`` (its row stays what it was) and return it; None: read them by post."""
    more, listed = post.pop("attachments@odata.nextLink", None), post.pop("attachments", None)
    return None if more or (listed is None and post.get("hasAttachments")) else listed or []


class PostAttachments:
    """One run of one group. ``store(name, bytes)`` returns the object's path, ``persist(rows)`` saves rows, ``row``
    holds the columns every row has. Jobs are (thread id, post id, folder path, attachments as listed)."""

    def __init__(self, factory, graph, group_id, resource_id, row, *, store, persist, small_max):
        self.factory, self.graph, self.group_id, self.resource_id, self.row = factory, graph, group_id, resource_id, row
        self.store, self.persist, self.small_max = store, persist, small_max
        self.stored = self.bytes = self.left = 0
        self.refused, self.started, self.heal_began = [], now(), None

    def may_heal(self):
        if self.heal_began is None:
            self.heal_began = now()
            return True
        return now() - self.heal_began < self.heal_began - self.started

    async def stored_posts(self, post_ids):
        """Those of ``post_ids`` a settled run of this group, or this one, has stored."""
        async with self.factory() as session:
            return set(await session.scalars(text(
                "SELECT p.external_id FROM snapshot_items p JOIN snapshots s ON s.id = p.snapshot_id "
                "WHERE s.resource_id = CAST(:r AS uuid) AND p.item_type = 'GROUP_MAILBOX_POST' "
                "AND p.external_id = ANY(CAST(:posts AS text[])) "
                "AND (s.id = CAST(:own AS uuid) "
                "  OR (s.status::text IN ('COMPLETED', 'PARTIAL') AND s.extra_data->>'cancelled_at' IS NULL))"),
                {"posts": post_ids, "r": str(self.resource_id), "own": str(self.row["snapshot_id"])}))

    async def missing(self, jobs, *, again=False):
        """``jobs`` with only the attachments no settled run of this group has (``again``: only not this one)."""
        if not jobs:
            return []
        async with self.factory() as session:
            have = set(await session.scalars(text(
                "SELECT a.external_id FROM snapshot_items a JOIN snapshots s ON s.id = a.snapshot_id "
                f"WHERE a.parent_external_id = ANY(CAST(:posts AS text[])) AND a.item_type = '{TYPE}' "
                "AND s.resource_id = CAST(:r AS uuid) AND (s.id = CAST(:own AS uuid) "
                "  OR (NOT :again AND s.status::text IN ('COMPLETED', 'PARTIAL') AND s.extra_data->>'cancelled_at' IS NULL))"),
                {"posts": [j[1] for j in jobs], "r": str(self.resource_id), "own": str(self.row["snapshot_id"]),
                 "again": again}))
        out = []
        for thread, post, folder, listed in jobs:
            if listed is None:
                try:
                    listed = await self.graph.list_group_post_attachments(self.group_id, thread, post, content=False)
                except Exception as exc:   # this post's alone: ``save`` reports it
                    out.append((thread, post, folder, exc))
                    continue
            listed = [a for a in listed if f"{post}::{a['id']}" not in have]
            if listed:
                out.append((thread, post, folder, listed))
        return out

    async def save(self, jobs):
        """Read and store these. Returns {thread id: error}: nothing of such a post is stored, the next run has it."""
        failed = {}
        for i in range(0, len(jobs), AT_ONCE):
            part, rows, stop = jobs[i:i + AT_ONCE], [], None
            for job, result in zip(part, await asyncio.gather(*(self._read(*j) for j in part), return_exceptions=True)):
                if isinstance(result, (ProviderDeferred, ProviderBudgetExhausted)) or (
                        isinstance(result, BaseException) and not isinstance(result, Exception)):
                    stop = result
                elif isinstance(result, Exception):
                    failed[job[0]] = result
                    provider_error.note(result, "group_post_attachments", thread=job[0], item=job[1])
                else:
                    rows += result
            await self.persist(rows)
            self.stored += len(rows)
            self.bytes += sum(r["content_size"] for r in rows if r["blob_path"])
            if stop is not None:
                raise stop
        return failed

    async def _read(self, thread, post, folder, listed):
        if isinstance(listed, Exception):
            raise listed
        links = any(a["@odata.type"].endswith("referenceAttachment") for a in listed)
        small = sum(a.get("size") or 0 for a in listed) <= self.small_max
        full = {a["id"]: a for a in await self.graph.list_group_post_attachments(
            self.group_id, thread, post, content=small, links=links)} if small or links else {}
        return [await self._one(thread, post, folder, {**a, **full.get(a["id"], {})}) for a in listed]

    async def _one(self, thread, post, folder, att):
        kind, name, mime = att["@odata.type"], att.get("name") or att["id"], att.get("contentType")
        content = refused = path = digest = None
        meta = {}
        if kind.endswith("referenceAttachment"):
            if att.get("sourceUrl"):
                meta = {"source_url": att["sourceUrl"], "link": {p: att[p] for p in LINK_PROPS if att.get(p) is not None}}
        else:
            if kind.endswith("itemAttachment"):   # an attached mail: $value is the mail as a file
                kind, name, mime = "#microsoft.graph.fileAttachment", name + ".eml" * (not name.lower().endswith(".eml")), "message/rfc822"
            try:
                raw = att.get("contentBytes")
                content = base64.b64decode(raw, validate=True) if raw is not None else (
                    await self.graph.get_group_post_attachment_content(self.group_id, thread, post, att["id"]))
            except Exception as exc:
                refused = getattr(getattr(exc, "response", None), "status_code", None) or getattr(exc, "status_code", None)
                if not refused_for_good(refused):
                    raise
                meta = {"refused": refused}
                self.refused.append(f"{name} (HTTP {refused})")
        if content is not None:
            digest = hashlib.sha256(content).hexdigest()
            path = await self.store("group_att_" + hashlib.sha1(f"{post}_{att['id']}".encode()).hexdigest(), content)
        return {
            "id": uuid.uuid4(), **self.row, "external_id": f"{post}::{att['id']}", "parent_external_id": post,
            "item_type": TYPE, "name": name, "folder_path": folder, "content_hash": digest, "content_checksum": digest,
            "blob_path": path, "content_size": len(content) if content is not None else att.get("size") or 0,
            "extra_data": {"parent_item_id": post, "threadId": thread, "attachment_kind": kind, "content_type": mime,
                           "is_inline": att.get("isInline", False), "content_id": att.get("contentId"),
                           "resolved": path is not None, **meta},
        }

    def note(self):
        """For the snapshot: what this run did, {} when nothing."""
        done = {"stored": self.stored, "refused": self.refused[:50], "refused_count": len(self.refused), "left": self.left}
        return {"group_post_attachments": done} if any(done.values()) else {}
