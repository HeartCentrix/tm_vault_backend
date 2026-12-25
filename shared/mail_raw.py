"""Mail message JSON in the row or in the email blob container (P3).

An EMAIL row keeps the whole Graph message in ``metadata.raw`` (old rows, and rows at or under
``MAIL_BODY_INLINE_MAX_BYTES``), or keeps only the list fields there and marks itself
``raw_in_blob``: the full message JSON then lives in the tenant's ``email`` container at
``blob_path``, and ``content_checksum`` is the sha256 of those bytes.

``load_mail_raw`` is the one way to read a message for showing, restoring or exporting it. It
returns exactly the dict the row would have held, and raises ``MailRawUnavailable`` when the blob
is missing, unreachable, fails its checksum or is not JSON: never a slim or empty body.

Once any marker row exists, readers must never be rolled back below this module (see
scripts/tm_findings/README.md). Rolling back the writers means unsetting the flag only.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os

HEAVY_RAW_KEYS = ("body", "uniqueBody", "attachments", "internetMessageHeaders")
MAIL_BODY_WORKLOAD = "email"
MARKER = "raw_in_blob"


def attachment_id_expansion():
    """Request only attachment identities, leaving content to the binary reader."""
    return {"$expand": "attachments($select=id)"}


def mail_attachment_fields(att, reused=None):
    """An embedded Outlook item is captured through $value as a MIME file."""
    name = att.get("name") or att["id"]
    kind = att.get("@odata.type") or ""
    if not kind.endswith("itemAttachment"):
        return kind, name, att.get("contentType"), {}, reused
    if not name.lower().endswith(".eml"):
        name += ".eml"
    # Old snapshots may have stored only an empty JSON object for this ID.
    return "#microsoft.graph.fileAttachment", name, "message/rfc822", {"item_attachment": True}, None


async def listed_attachment_bytes(att, msg_id, read_small, small_max):
    """Return inline or batched file bytes. None requests a direct $value read."""
    if (att.get("@odata.type") or "").endswith("itemAttachment"):
        return None
    content = att.get("contentBytes")
    if content:
        try:
            return base64.b64decode(content, validate=True)
        except (ValueError, TypeError):
            pass  # An invalid inline value must fall back to reading the file.
    size = att.get("size") or 0
    if size <= small_max:
        return await read_small(msg_id, att["id"], size)
    return None


def note_expanded_attachments(message):
    """Keep the ID evidence from a message page when the body is externalized.

    Graph can return an embedded item with hasAttachments=false and no cid.
    A continuation, a malformed entry or a positive count also needs a list.
    """
    entries = message.pop("attachments", None)
    message.pop("attachments@odata.context", None)
    more = bool(message.pop("attachments@odata.nextLink", None))
    count = message.pop("attachments@odata.count", None)
    if not entries and not more and not count:
        # Old opaque delta and continuation links may not request expansion.
        # A missing list needs a lookup. An explicit empty list does not.
        if not isinstance(entries, list) and message.get("hasAttachments") is False:
            message.setdefault("_tmvAttachmentHint", {"ids": [], "minimum": 0})
        return
    rows = entries if isinstance(entries, list) else []
    ids = list(dict.fromkeys(
        a["id"] for a in rows if isinstance(a, dict)
        and isinstance(a.get("id"), str) and a["id"].strip()
    ))
    message["_tmvAttachmentHint"] = {
        "ids": ids,
        "minimum": max(1, len(rows) + int(more), count if type(count) is int else 0),
    }


def matches_expanded_attachments(message, attachments):
    """A re-list must include every identity already seen on the message page."""
    hint = message.get("_tmvAttachmentHint")
    if not hint:
        return True
    if not isinstance(attachments, list):
        return False
    ids = {a["id"] for a in attachments if isinstance(a, dict)
           and isinstance(a.get("id"), str) and a["id"].strip()}
    if len(ids) != len(attachments):
        return False
    return len(ids) >= hint["minimum"] and ids.issuperset(hint["ids"])


def require_attachment_list(message, attachments, error_type):
    """Both workers must reject a listing that drops known attachment identities."""
    if not matches_expanded_attachments(message, attachments):
        raise error_type("mail attachment list omitted a known attachment")


async def mail_is_gone(client, user_id, message_id):
    """Microsoft no longer has the message: deleted, or moved (a new id), since its folder was read."""
    return await _message_now(client, user_id, message_id) is None


def message_not_found(exc):
    """Microsoft's answer for one message. A mailbox that is away (being moved, no licence) answers 404 to everything."""
    try:
        return exc.response.status_code in (404, 410) and exc.response.json()["error"]["code"] == "ErrorItemNotFound"
    except Exception:
        return False


async def _message_now(client, user_id, message_id):
    try:
        return await client._get(f"{client.GRAPH_URL}/users/{user_id}/messages/{message_id}",
                                 params={"$select": "id,changeKey", **attachment_id_expansion()})
    except Exception as exc:
        if message_not_found(exc):
            return None
        raise


def _version(message):
    """Changes with every change of the message. A listing that did not ask for changeKey still has it as its etag."""
    return message.get("changeKey") or (message.get("@odata.etag") or "").removeprefix('W/').strip('"')


async def confirm_attachment_list(client, user_id, message, error_type):
    """A list lacked an attachment the message had when its folder was read. Ask once more for the list, then for the
    message itself. Returns the list and why it is right after all: None (it was short that once), "message_deleted",
    or "attachment_removed" (the message has changed since, and has exactly what the list says). The next backup's
    folder read brings the change. Anything else is a wrong answer and raises ``error_type``."""
    attachments = await client.list_message_attachments(user_id, message["id"])
    if matches_expanded_attachments(message, attachments):
        return attachments, None
    now = await _message_now(client, user_id, message["id"])
    if now is None and attachments == []:
        return [], "message_deleted"
    has = now.get("attachments") if isinstance(now, dict) else None
    if (isinstance(has, list) and isinstance(attachments, list) and not now.get("attachments@odata.nextLink")
            and sorted(str(a.get("id")) for a in has) == sorted(str(a.get("id")) for a in attachments)
            and _version(message) and _version(now) not in ("", _version(message))):
        return attachments, "attachment_removed"
    require_attachment_list(message, attachments, error_type)


def attachments_skipped_at_backup(item) -> bool:
    """A skip receipt identifies an affected message, not a known file count. cid_not_in_mime is none: the mail names a
    picture that is not in it in Microsoft either, so no restore point has it."""
    metadata = getattr(item, "extra_data", None)
    return isinstance(metadata, dict) and (metadata.get("attachments_skipped") or "cid_not_in_mime") != "cid_not_in_mime"


def export_mail_key(item, parent_id=None):
    """Join a message and its children within one mailbox and workload.

    Standalone writers without resource metadata receive a single-mailbox
    index keyed by message id. Recovery stamps the owner on every selected
    row, including rows carried from other snapshots.
    """
    owner = getattr(item, "_export_resource_id", None)
    external_id = parent_id if parent_id is not None else getattr(item, "external_id", None)
    if owner is None:
        return external_id
    archive = item.item_type in {"ARCHIVE_ITEM", "ARCHIVE_ATTACHMENT"}
    return str(owner), archive, external_id


def attachment_parent(item, *, selected=None):
    """Resolve an attachment parent across the three catalog formats. Never guess on conflict."""
    meta = (getattr(item, "extra_data", None) or {}).get("parent_item_id")
    external = getattr(item, "external_id", None) or ""
    composite = external.split("::", 1)[0] if "::" in external else None
    parents = {v for v in (getattr(item, "parent_external_id", None), meta, composite) if v}
    if selected is not None and parents.isdisjoint(selected):
        return None
    if len(parents) > 1:
        raise ValueError("conflicting attachment parent identity")
    return next(iter(parents), None)


class MailRawUnavailable(Exception):
    """reason: missing | unreachable | checksum | corrupt"""

    def __init__(self, item_id, reason):
        super().__init__(f"mail body {item_id}: {reason}")
        self.reason = reason


def _meta(item) -> dict:
    # Restore paths sometimes carry ``metadata`` instead of ``extra_data``; on an ORM row
    # ``metadata`` is SQLAlchemy's MetaData, hence the dict check.
    meta = getattr(item, "extra_data", None) or getattr(item, "metadata", None) or {}
    return meta if isinstance(meta, dict) else {}


def raw_in_blob(item) -> bool:
    return bool(_meta(item).get(MARKER))


def slim_raw(raw: dict) -> dict:
    """The row copy of a message: every key the list, sort, search, folder and carry code reads."""
    return {k: v for k, v in raw.items() if k not in HEAVY_RAW_KEYS}


def email_container(tenant_id) -> str:
    from shared.azure_storage import azure_storage_manager
    return azure_storage_manager.get_container_name(str(tenant_id), MAIL_BODY_WORKLOAD)


def email_blob_reader(shard, tenant_id):
    """read_blob over the email container only: None on not-found, any other error raises.
    ``shard`` may be a zero-argument callable, so rows that never touch storage never resolve one."""
    async def read(path):
        store = shard() if callable(shard) else shard
        return await store.download_blob(email_container(tenant_id), path)
    return read


async def load_mail_raw(item, read_blob, timeout=None) -> dict:
    meta = _meta(item)
    if not meta.get(MARKER):
        return meta.get("raw") or {}  # old rows and small rows: exactly as before
    try:
        data = await asyncio.wait_for(read_blob(item.blob_path), timeout)
    except Exception as exc:
        raise MailRawUnavailable(item.id, "unreachable") from exc
    if data is None:
        raise MailRawUnavailable(item.id, "missing")
    if hashlib.sha256(data).hexdigest() != item.content_checksum:
        raise MailRawUnavailable(item.id, "checksum")
    try:
        return json.loads(data)
    except ValueError as exc:
        raise MailRawUnavailable(item.id, "corrupt") from exc


# ------------------------------------------------------------------ writers (flag, default off)


def inline_max_bytes():
    """MAIL_BODY_INLINE_MAX_BYTES: unset = off (every body stays in the row, as before); N = a
    message whose JSON is over N bytes keeps only its list fields in the row."""
    value = os.getenv("MAIL_BODY_INLINE_MAX_BYTES", "").strip()
    return int(value) if value else None


def externalize_allowed(shard) -> bool:
    # ponytail: Azure's `{container}_expire` lifecycle rule deletes blobs by age, which would take
    # bodies current snapshots still point at; bodies stay inline on azure_blob until that rule
    # follows the retention keep set. A raw Azure shard has no `kind`.
    return getattr(shard, "kind", "azure_blob") != "azure_blob"


class UploadBreaker:
    """Per backup run: after LIMIT body uploads fail in a row, the rest of the run stays inline."""
    LIMIT = 20

    def __init__(self):
        self.failures = 0

    @property
    def open(self) -> bool:
        return self.failures >= self.LIMIT

    def record(self, ok: bool) -> None:
        was_open = self.open
        self.failures = 0 if ok else self.failures + 1
        if self.open and not was_open:
            print(f"[MAIL-BODY] breaker open after {self.LIMIT} failed uploads; "
                  f"the rest of this run stays inline")


def body_blob_path(tenant_id, resource_id, snapshot_id, sha: str, stamp: str) -> str:
    from shared.azure_storage import azure_storage_manager
    return azure_storage_manager.build_blob_path(
        str(tenant_id), str(resource_id), str(snapshot_id), f"msg_{sha[:40]}", timestamp=stamp)


async def store_body(shard, container, path, data: bytes, *, tenant_id, sha: str):
    """Blob first: returns the blob path the row may point at, or None (row stays inline).

    The key is a function of the snapshot and the sha256, so a replay finds its own blob with a
    HEAD and never PUTs over it; otherwise the tenant dedupe reuses a committed blob, else PUT."""
    from shared.azure_storage import upload_blob_with_dedup
    try:
        props = await shard.get_blob_properties(container, path)
    except Exception:
        props = None
    if props and (props.get("size") if isinstance(props, dict) else getattr(props, "size", 0)):
        return path
    try:
        result = await upload_blob_with_dedup(
            tenant_id, sha, container, path, data, shard, max_retries=3,
            min_size_bytes=int(os.getenv("BLOB_DEDUP_MIN_SIZE_BYTES", "1024")))
    except Exception as exc:
        print(f"[MAIL-BODY] upload {sha[:12]} failed: {type(exc).__name__}: {exc}")
        return None
    return result.get("blob_path") if result.get("success") else None


def marker_meta(meta: dict) -> dict:
    """The row metadata of a body-in-blob message: same keys and order, slim raw, plus the marker."""
    out = dict(meta)
    out["raw"] = slim_raw(meta["raw"])
    out[MARKER] = True
    return out


def marker_row(row: dict, blob_path: str, sha: str) -> dict:
    return {**row, "blob_path": blob_path, "content_checksum": sha,
            "extra_data": marker_meta(row["extra_data"])}


async def externalize_rows(rows, *, dumps, tenant_id, resource_id, snapshot_id, stamp, shard, container,
                           breaker, concurrency=None):
    """Writer step before a page of EMAIL rows is inserted. ``dumps`` is the serializer the
    row's content_size/content_hash came from; only rows over the threshold are serialized
    again, so no copy of the page's bodies is kept. Those rows get their body blob written first,
    then become marker rows; anything that fails stays exactly as it was. The message dicts are
    never modified."""
    keep = inline_max_bytes()
    if keep is None or not externalize_allowed(shard):
        return rows
    sem = asyncio.Semaphore(concurrency or max(1, int(os.getenv("USER_MAIL_UPLOAD_CONCURRENCY", "32"))))

    async def one(row):
        if (row.get("content_size") or 0) <= keep or not isinstance((row.get("extra_data") or {}).get("raw"), dict):
            return row
        body = dumps(row["extra_data"]["raw"])
        sha = hashlib.sha256(body).hexdigest()
        async with sem:
            if breaker.open:
                return row
            stored = await store_body(shard, container, body_blob_path(tenant_id, resource_id, snapshot_id, sha, stamp),
                                      body, tenant_id=tenant_id, sha=sha)
            breaker.record(bool(stored))
        return marker_row(row, stored, sha) if stored else row

    return list(await asyncio.gather(*(one(row) for row in rows)))
