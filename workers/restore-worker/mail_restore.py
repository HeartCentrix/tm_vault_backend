"""MailRestoreEngine — AFI-parity mail restore pipeline.

Five phases:
    plan           partition items by (tier, folder_path); group
                   attachments under their parent email.
    ensure_folders one pass per (tier, path) to look up or create the
                   target folder; caches paths for the job.
    build_sieve    overwrite mode only — per target folder, pull
                   `{internetMessageId → graphMessageId}` to decide
                   create-vs-patch.
    create_or_patch per-item worker-pool drains the plan, creating new
                   messages + attachments or patching mutable metadata
                   on matched messages.
    report         progress + per-item outcome summary.

See docs/superpowers/specs/2026-04-20-mail-restore-afi-parity-design.md
"""
from __future__ import annotations

import asyncio
import base64
import html
import json
import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

from shared import provider_error
from shared.azure_storage import azure_storage_manager, with_item_resource
from shared.mail_raw import (
    attachment_parent, attachments_skipped_at_backup, MailRawUnavailable, email_blob_reader, load_mail_raw, raw_in_blob,
)
from shared.config import settings
from shared.graph_client import GraphClient
from shared.models import Resource, SnapshotItem
from shared._graph_retry import _retry_after_seconds
from shared.provider_read import ProviderReadBudget, ProviderReadError
from shared.restore_passes import (ThrottlePasses, is_throttle_failure, item_done, item_failed, job_resumed,
                                   restore_day, restore_key, resumed_since, retry_throttled, write_may_have_run)


def _utc(iso: Optional[str]) -> datetime:
    """Graph ISO time → aware datetime; unparseable → the epoch (never "just created")."""
    try:
        dt = datetime.fromisoformat((iso or "").replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return datetime(1970, 1, 1, tzinfo=timezone.utc)


def _original_sender(raw: Dict[str, Any]) -> Dict[str, Any]:
    return (raw.get("from") or raw.get("sender") or {}).get("emailAddress") or {}


def _shows_sender(message: Dict[str, Any], ea: Dict[str, Any]) -> bool:
    """The message Graph answered has the original sender (or the backup has none)."""
    got = (message.get("from") or {}).get("emailAddress") or {}
    key = "address" if ea.get("address") else "name"
    return not ea.get(key) or (got.get(key) or "").lower() == ea[key].lower()


def _shows_dates(message: Dict[str, Any], raw: Dict[str, Any]) -> bool:
    """Graph answers whole seconds."""
    return all(message.get(k) and _utc(message[k]) == _utc(raw[k]).replace(microsecond=0)
               for k in ("sentDateTime", "receivedDateTime") if raw.get(k))


def _missing_attachments(wanted: List[SnapshotItem], present: List[Dict[str, Any]]) -> Tuple[List[SnapshotItem], int]:
    """Which backed-up attachments the message does not have, and how many cannot be told. Matched by name
    and Content-ID; Graph's ``size`` is the content plus up to about 1 KB of properties. Anything present
    that does not fit (cut short, unknown, one of several with the same name) makes the rest unsure: then
    nothing is added, so no attachment can end up there twice."""
    cids = {(p.get("name"), p.get("contentId")) for p in present}
    groups: Dict[Tuple[str, str], List[SnapshotItem]] = {}
    for att in wanted:
        ed = att.extra_data or {}
        name, cid = att.name or "attachment", (ed.get("content_id") or ed.get("contentId") or "").strip("<>")
        groups.setdefault((name, cid if (name, cid) in cids else ""), []).append(att)
    missing, unsure, matched = [], 0, 0
    for (name, cid), atts in groups.items():
        here = sorted(p.get("size") or 0 for p in present if (p.get("name"), p.get("contentId") or "") == (name, cid))
        sizes = sorted(a.content_size or 0 for a in atts)
        file_like = all("fileattachment" in ((a.extra_data or {}).get("attachment_kind") or "").lower() for a in atts)
        if not here:
            missing += atts
        elif len(here) == len(atts) and (not file_like or all(abs(h - s) <= 4096 for h, s in zip(here, sizes))):
            matched += len(here)
        else:
            unsure += max(1, len(atts) - len(here))
    if matched < len(present):   # something there is not explained
        return [], unsure + len(missing)
    return missing, unsure


def _is_link(att: SnapshotItem) -> bool:
    return "referenceattachment" in ((att.extra_data or {}).get("attachment_kind") or "").lower()


def _link_in_body(raw: Dict[str, Any], name: str, url: Optional[str]) -> bool:
    """The mail's own text leads to the attached link: it has the address, or a web link shown under
    exactly the attachment's name. The name alone is not enough. A body is untrusted and can be
    megabytes: every step is linear in its size."""
    text = html.unescape((raw.get("body") or {}).get("content") or "")
    if url and url in text:
        return True
    named = re.compile(rf"(?<![\w.-]){re.escape(name)}(?![\w-]|\.\w)", re.I)
    for anchor in re.split(r"<a\s", text, flags=re.I)[1:]:
        tag, _, rest = anchor.partition(">")
        label = re.split(r"</a", rest[:2000], maxsplit=1, flags=re.I)[0]
        if (re.search(r"\bhref\s*=\s*[\"']?https?://", tag, re.I)
                and named.search(re.sub(r"<[^>]*>", " ", label))):
            return True
    return False


def _resendable(exc: BaseException, idempotent: bool) -> bool:
    """May this Graph write be sent again? 429 and 412 did not run, so always. 412: Exchange writes a new
    message itself in the first seconds after its create and refuses a write that overlaps its own
    (ErrorIrresolvableConflict, though we send no If-Match). A 5xx, timeout or dropped connection may
    have run: only an idempotent write."""
    status = getattr(getattr(exc, "response", None), "status_code", None)
    return status in (412, 429) or (idempotent and write_may_have_run(exc))


_LINKS_IN_BODY = "|links_in_body="   # after the restore key of a mail that has some: a resumed job counts them too

# ----- Mode enum-ish ---------------------------------------------------

MODE_SEPARATE = "SEPARATE_FOLDER"
MODE_OVERWRITE = "OVERWRITE"


# ----- Plan types ------------------------------------------------------

BucketKey = Tuple[str, str]   # (tier, folder_path)


@dataclass
class MailRestorePlan:
    """Output of phase 1 — describes what will be touched."""
    # (tier, path) → list of EMAIL SnapshotItems destined for that bucket.
    messages: Dict[BucketKey, List[SnapshotItem]] = field(default_factory=dict)
    # Parent message external_id → EMAIL_ATTACHMENT SnapshotItems for it.
    attachments: Dict[str, List[SnapshotItem]] = field(default_factory=dict)


@dataclass
class ItemOutcome:
    item_id: str
    external_id: str
    outcome: str             # "created" | "updated" | "skipped" | "failed" | "partial"
    attachments_failed: int = 0
    graph_message_id: Optional[str] = None
    reason: Optional[str] = None
    links_in_body: int = 0   # link attachments not recreated: their link is in the mail's text
    provider_error: Optional[str] = None   # id of its shared/provider_error record
    skipped_at_backup: bool = False


# ----- Engine ----------------------------------------------------------

class MailRestoreEngine:
    """Stateless-ish orchestrator. One instance per (job, target mailbox);
    the per-mailbox concurrency semaphore is scoped to this instance, so
    callers MUST NOT reuse a single engine across multiple target
    mailboxes — that would let one mailbox's traffic consume another's
    concurrency budget. The folder-ensure cache lives on the underlying
    GraphClient and is safe to share."""

    def __init__(
        self,
        graph_client: GraphClient,
        target_resource: Resource,
        mode: str,
        *,
        separate_folder_root: Optional[str] = None,
        worker_id: str = "",
        graph_user_id: Optional[str] = None,
    ):
        self.graph = graph_client
        self.target = target_resource
        self._ours: Set[str] = set()   # message ids this job created: never taken for an unconfirmed create
        self._folder_error: Dict[str, str] = {}   # message external_id -> why its folder could not be resolved
        self._unlisted: Dict[str, str] = {}   # folder id -> why its existing messages could not be listed
        # Resumed job only: what its earlier run left in the folders.
        self._finished: Dict[str, Tuple[str, int]] = {}   # restore key -> (message id, its links_in_body)
        self._unfinished: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}   # (folder id, imid) -> no key
        self._folder_throttle: Dict[BucketKey, Exception] = {}   # bucket whose lookup Microsoft throttled: retry in a later pass
        # Real Graph user id for Microsoft Graph URL construction. Tier 1
        # mailbox rows (MAILBOX/SHARED_MAILBOX/ROOM_MAILBOX) store the
        # Graph user id directly in `external_id`. Tier 2 USER_MAIL rows
        # append a `:mail` suffix for uniqueness, so the caller MUST pass
        # the suffix-free user id via `graph_user_id`.
        self.graph_user_id = graph_user_id or target_resource.external_id
        self.mode = mode if mode in (MODE_SEPARATE, MODE_OVERWRITE) else MODE_SEPARATE
        # In SEPARATE mode every original path is prefixed with the user-
        # supplied root (e.g. "/Restored by TM/2026-04-20"). An empty root
        # falls back to a timestamped default so the original tree never
        # collides with live data.
        if not separate_folder_root:
            separate_folder_root = f"/Restored by TM/{restore_day()}"
        if not separate_folder_root.startswith("/"):
            separate_folder_root = "/" + separate_folder_root
        self.separate_folder_root = separate_folder_root.rstrip("/")
        self.worker_id = worker_id

    # ---- phase 1 ----

    @staticmethod
    def build_plan(items: List[SnapshotItem]) -> MailRestorePlan:
        """Partition a flat list of SnapshotItems into a MailRestorePlan.
        EMAIL → bucketed by (tier, folder_path). EMAIL_ATTACHMENT → grouped
        under its parent message external_id so the create phase can emit
        attachments in the same breath as the new message."""
        plan = MailRestorePlan()
        for it in items:
            kind = getattr(it, "item_type", None)
            extra = getattr(it, "extra_data", None) or {}
            if kind == "EMAIL":
                tier = extra.get("source_mailbox") or "primary"   # the key backup writes
                path = (getattr(it, "folder_path", None) or "").strip() or "/"
                if tier == "recoverable":   # Graph can't create items under recoverableitemsroot: restore visibly
                    tier, path = "primary", "/Recoverable Items" + ("" if path == "/" else path)
                plan.messages.setdefault((tier, path), []).append(it)
            elif kind == "EMAIL_ATTACHMENT":
                parent = attachment_parent(it)
                if not parent:
                    # Orphaned attachment — nothing to hang it off. The
                    # caller may report these as skipped; we just don't
                    # lose them on the floor.
                    parent = f"__orphan__/{it.external_id}"
                plan.attachments.setdefault(parent, []).append(it)
        # Ensure every message has an attachment entry (possibly empty) —
        # simplifies the create phase which always does a dict lookup.
        for bucket in plan.messages.values():
            for msg in bucket:
                plan.attachments.setdefault(msg.external_id, [])
        return plan

    def resolve_target_path(self, source_path: str) -> str:
        """Compute the destination path for a message whose source path
        was `source_path`. OVERWRITE → original path unchanged. SEPARATE
        → prefix with the configured root."""
        src = source_path or "/"
        if self.mode == MODE_OVERWRITE:
            return src
        # SEPARATE: "/Inbox/Project X" → "/Restored by TM/2026-04-20/Inbox/Project X"
        if src == "/" or not src:
            return self.separate_folder_root
        return f"{self.separate_folder_root}{src if src.startswith('/') else '/' + src}"

    # ---- phase 2 ----

    async def ensure_folders(
        self,
        plan: MailRestorePlan,
        buckets: Optional[List[BucketKey]] = None,
    ) -> Dict[BucketKey, Optional[str]]:
        """Resolve each unique (tier, target_path) bucket to a folder id
        on the target mailbox. Creates missing folders as needed.

        Returns a map keyed by the ORIGINAL (tier, source_path) bucket so
        the create phase can look up `folder_map[key]` directly. None =
        tier root not provisioned; caller surfaces those items as
        failed:`target_archive_not_provisioned`.
        """
        unique_buckets = list(plan.messages.keys()) if buckets is None else buckets
        out: Dict[BucketKey, Optional[str]] = {}
        # Deduplicate concurrent requests to the same (tier, target_path)
        # so two different source paths mapping to the same target path
        # in SEPARATE mode don't double-look-up.
        resolved: Dict[Tuple[str, str], Optional[str]] = {}
        failed: Dict[Tuple[str, str], Exception] = {}
        for tier, source_path in unique_buckets:
            key, target = (tier, source_path), (tier, self.resolve_target_path(source_path))
            if target not in resolved:
                try:   # every message of this folder needs it: wait out throttling instead of failing them all
                    resolved[target] = await retry_throttled(lambda: self.graph.ensure_mail_folder_path(
                        self.graph_user_id, tier, target[1]))
                except Exception as e:
                    resolved[target], failed[target] = None, e
                    print(f"[{self.worker_id}] [MAIL-RESTORE] target folder {target[1]!r} unavailable: "
                          f"{type(e).__name__}: {e}", flush=True)
            out[key] = resolved[target]
            self._folder_throttle.pop(key, None)
            e = failed.get(target)
            if e is not None and is_throttle_failure(e):
                self._folder_throttle[key] = e   # its messages wait for a later pass, which looks it up again
            elif e is not None:
                for m in plan.messages.get(key, []):
                    self._folder_error[m.external_id] = f"folder_unavailable: {type(e).__name__}: {e}"[:300]
        return out

    # ---- phase 3 ----

    async def build_sieve(
        self,
        folder_map: Dict[BucketKey, Optional[str]],
    ) -> Dict[str, Dict[str, str]]:
        """Overwrite mode, or a resumed job (worker restart) in separate mode. For each target folder
        that actually resolved, pull its current internetMessageId → graphMessageId map.

        Returns `{folder_id: {imid: msg_id}}`. A normal separate-mode run returns an
        empty dict (no dedup needed). A resumed job's own messages are not in it: they are in
        `_finished` / `_unfinished`."""
        if self.mode != MODE_OVERWRITE and not job_resumed():
            return {}
        out: Dict[str, Dict[str, str]] = {}
        seen: Set[str] = set()
        for fid in folder_map.values():
            if not fid or fid in seen:
                continue
            seen.add(fid)
            try:
                out[fid] = await retry_throttled(
                    lambda: self._resume_sieve(fid) if job_resumed()
                    else self.graph.list_folder_internet_message_ids(self.graph_user_id, fid))
            except Exception as e:
                print(f"[{self.worker_id}] [MAIL-RESTORE] sieve fetch failed for folder {fid}: {type(e).__name__}: {e}")
                self._unlisted[fid] = f"folder_listing_failed: {type(e).__name__}: {e}"[:300]
        return out

    async def _resume_sieve(self, folder_id: str) -> Dict[str, str]:
        """The folder's messages, seen by a job that is resumed. With this job's key: finished. Without
        any key and created since the job was: its earlier run died on it (or an older build, which wrote
        no key, made it), so restore_one_message checks it. All others, as a run that is not resumed."""
        since, ours = resumed_since(), restore_key("")
        others: Dict[str, str] = {}
        unfinished: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
        async for row in self.graph.iter_restored_messages(self.graph_user_id, folder_id):
            imid, key = row.get("internetMessageId"), row["restoreKey"]
            if key and key.startswith(ours):
                key, _, links = key.partition(_LINKS_IN_BODY)
                self._finished[key] = (row["id"], int(links or 0))
            elif imid and not key and (
                    since is None or _utc(row.get("createdDateTime")) >= since - timedelta(seconds=60)):
                unfinished.setdefault((folder_id, imid), []).append(row)
            elif imid:
                others[imid] = row["id"]
        self._unfinished.update(unfinished)
        return others

    # Allowlisted fields for the JSON create payload. Graph rejects /
    # overwrites anything outside this set. `conversationId`, `id`,
    # `from`, `sender` are server-assigned — sender is restored via
    # singleValueExtendedProperties PATCH after create.
    _CREATE_FIELDS = (
        "subject", "body", "toRecipients", "ccRecipients", "bccRecipients",
        "replyTo", "sentDateTime", "receivedDateTime", "internetMessageId",
        "importance", "isRead", "flag", "categories",
    )

    @classmethod
    def shape_message_payload(cls, raw: Dict[str, Any]) -> Dict[str, Any]:
        """Project a snapshot's raw Graph payload onto the allowlist for
        POST /messages. Drops Graph-assigned identifiers and anything
        outside the restore contract."""
        out: Dict[str, Any] = {}
        for k in cls._CREATE_FIELDS:
            if k in raw:
                out[k] = raw[k]
        return out

    # ---- phase 4 (per-item) ----

    async def _create(self, folder_id: str, payload: Dict[str, Any], imid: Optional[str]) -> Optional[str]:
        """JSON-create the message. A 5xx / timeout / dropped connection may still have created it,
        and a resend would make a 2nd copy: look for it in the folder by internetMessageId (created
        since just before the send, not by this job). Found → use it; none → resend (bounded)."""
        resends = int(os.getenv("MAIL_CREATE_UNCONFIRMED_RESENDS", "2"))
        for attempt in range(resends + 1):
            # createdDateTime is Microsoft's whole-second clock: allow for that and clock skew.
            since = datetime.now(timezone.utc) - timedelta(seconds=60)
            try:
                new_id = await self.graph.json_create_non_draft_message(self.graph_user_id, folder_id, payload)
                if new_id:
                    self._ours.add(new_id)
                return new_id
            except Exception as e:
                if not imid or not write_may_have_run(e):
                    raise
                try:
                    found = await self.graph.find_messages_by_internet_message_id(
                        self.graph_user_id, folder_id, imid)
                except Exception as fe:
                    print(f"[{self.worker_id}] [MAIL-RESTORE] create unconfirmed and the folder check "
                          f"failed ({type(fe).__name__}) — not resent")
                    raise e
                landed = [m["id"] for m in found or []
                          if m.get("id") and m["id"] not in self._ours
                          and _utc(m.get("createdDateTime")) > since]
                if landed:
                    self._ours.add(landed[0])
                    print(f"[{self.worker_id}] [MAIL-RESTORE] create {type(e).__name__} but the message "
                          f"landed — not resent")
                    return landed[0]
                if attempt == resends:
                    raise
                print(f"[{self.worker_id}] [MAIL-RESTORE] create {type(e).__name__}, message not in the "
                      f"folder — resending ({attempt + 1}/{resends})")
                await asyncio.sleep(5 * (attempt + 1))
        return None

    async def restore_one_message(
        self,
        msg_item: SnapshotItem,
        *,
        folder_id: Optional[str],
        sieve: Dict[str, Dict[str, str]],
        attachments: List[SnapshotItem],
    ) -> ItemOutcome:
        """Restore a single EMAIL item.

        Path taken:
          * overwrite-mode exact match → PATCH mutable metadata only.
          * otherwise → build an RFC-822 MIME message (headers + body +
            every inline and regular attachment baked in) and POST it via
            ``create_mime_message``. Unlike Graph's JSON create, MIME
            import preserves ``From`` / ``Sender`` / ``Date`` / attachment
            ``Content-ID`` values and marks ``isDraft=false`` so the
            restored message shows as a real sent/received message in
            Outlook instead of a draft with "sender unknown". The returned
            message lands in Inbox by default; we then ``move`` it into
            the target folder to preserve the original organisation.

        Raises throttles (429 / limiter hold) and the overwrite PATCH's 5xx so the outer ``run()``
        loop can apply Retry-After / backoff; a create's 5xx is failed here, never resent
        (Microsoft may have created the message). Terminal errors
        (400, 404, non-HTTP exceptions) are captured in the returned
        ItemOutcome and never propagate.
        """
        finished = self._finished.get(restore_key(msg_item.id))
        if finished:   # resumed job: its earlier run completed this mail
            return ItemOutcome(item_id=str(msg_item.id), external_id=msg_item.external_id,
                               outcome="created", graph_message_id=finished[0], links_in_body=finished[1])
        try:
            if raw_in_blob(msg_item):
                await with_item_resource(msg_item)
            raw = await load_mail_raw(msg_item, email_blob_reader(
                lambda: azure_storage_manager.get_shard_for_item(msg_item),
                getattr(msg_item, "tenant_id", None) or self.target.tenant_id))
        except MailRawUnavailable as exc:
            print(f"[{self.worker_id}] [MAIL-RESTORE] {exc}")
            return ItemOutcome(item_id=str(msg_item.id), external_id=msg_item.external_id,
                               outcome="failed", reason="body_unavailable")
        imid = raw.get("internetMessageId")

        if folder_id is None:
            return ItemOutcome(
                item_id=str(msg_item.id),
                external_id=msg_item.external_id,
                outcome="failed",
                reason=self._folder_error.get(msg_item.external_id, "target_archive_not_provisioned"),
            )

        if folder_id in self._unlisted:   # existing or missing is unknown: a create could be a 2nd copy
            return ItemOutcome(item_id=str(msg_item.id), external_id=msg_item.external_id,
                               outcome="failed", reason=self._unlisted[folder_id])

        unfinished = self._unfinished.get((folder_id, imid))
        if unfinished:   # pop: a second backed-up copy of the same mail gets its own message
            return await self._complete(msg_item, unfinished.pop(0), raw, attachments)

        if self.mode == MODE_SEPARATE and imid and imid in sieve.get(folder_id, {}):
            # Resumed job: the mail is there since before this job, or from another one.
            return ItemOutcome(item_id=str(msg_item.id), external_id=msg_item.external_id,
                               outcome="created", graph_message_id=sieve[folder_id][imid])

        if self.mode == MODE_OVERWRITE and imid:
            existing_id = sieve.get(folder_id, {}).get(imid)
            if existing_id:
                try:
                    await self.graph.patch_message_metadata(
                        self.graph_user_id, existing_id, raw,
                    )
                    return ItemOutcome(
                        item_id=str(msg_item.id),
                        external_id=msg_item.external_id,
                        outcome="updated",
                        graph_message_id=existing_id,
                    )
                except Exception as e:
                    if _resendable(e, idempotent=True) or is_throttle_failure(e):
                        raise
                    return ItemOutcome(
                        provider_error=provider_error.note(e, "restore_mail_patch", item=msg_item.id),
                        item_id=str(msg_item.id),
                        external_id=msg_item.external_id,
                        outcome="failed",
                        reason=f"patch_error: {type(e).__name__}: {e}",
                    )

        # Hybrid JSON-create + extended-property overlay (AFI/Veeam
        # pattern). MIME import is Drafts-only on Graph v1.0, so we
        # instead:
        #   1. JSON-create the message in the target folder with
        #      PR_MESSAGE_FLAGS preset → lands as NON-draft.
        #   2. PATCH the sender MAPI properties → Outlook's From column
        #      shows the original sender, not the mailbox owner.
        #   3. POST attachments (inline + regular) against the message.
        payload = self.shape_message_payload(raw)
        try:
            new_id = await self._create(folder_id, payload, imid)
        except Exception as e:
            if is_throttle_failure(e):   # 429 / limiter hold: Graph did not create it, run() resends
                raise
            # Still unconfirmed after the folder checks + bounded resends: fail it honestly.
            unconfirmed = write_may_have_run(e)
            return ItemOutcome(
                provider_error=provider_error.note(e, "restore_mail_create", item=msg_item.id),
                item_id=str(msg_item.id),
                external_id=msg_item.external_id,
                outcome="failed",
                reason=f"{'create_unconfirmed' if unconfirmed else 'create_error'}: {type(e).__name__}: {e}",
            )
        if not new_id:
            return ItemOutcome(
                item_id=str(msg_item.id),
                external_id=msg_item.external_id,
                outcome="failed",
                reason="create_returned_no_id",
            )

        return await self._finish(msg_item, new_id, raw, attachments)

    async def _complete(self, msg_item: SnapshotItem, message: Dict[str, Any], raw: Dict[str, Any],
                        attachments: List[SnapshotItem]) -> ItemOutcome:
        """Resumed job: ``message`` was created for this mail, but nothing says it was finished. Add
        what it lacks; a message that turns out whole (made by an older build) is left as it is."""
        missing, unsure = attachments, 0
        if attachments:
            try:
                missing, unsure = _missing_attachments(attachments, await self._throttled(
                    lambda: self.graph.list_message_attachments(self.graph_user_id, message["id"]), resend_5xx=True))
            except Exception as e:
                print(f"[{self.worker_id}] [MAIL-RESTORE] attachments of a half-restored message could not be "
                      f"listed: {type(e).__name__}: {e}")
                missing, unsure = [], len(attachments)
        if not (missing or unsure) and _shows_sender(message, _original_sender(raw)) and _shows_dates(message, raw):
            return ItemOutcome(item_id=str(msg_item.id), external_id=msg_item.external_id,
                               outcome="created", graph_message_id=message["id"])
        return await self._finish(msg_item, message["id"], raw, missing, unsure)

    async def _finish(self, msg_item: SnapshotItem, message_id: str, raw: Dict[str, Any],
                      attachments: List[SnapshotItem], att_failed: int = 0) -> ItemOutcome:
        """Everything after the create. The restore key goes last, and only when nothing is missing:
        a resumed job takes a message that has it as done."""
        # _replay_attachments handles fileAttachment / itemAttachment and
        # sets Content-ID for inline images.
        links = [a for a in attachments if _is_link(a)]
        links_failed, links_in_body = await self._restore_links(message_id, raw, links)
        att_failed += links_failed + await self._replay_attachments(
            message_id, [a for a in attachments if not _is_link(a)])
        key = restore_key(msg_item.id) + (f"{_LINKS_IN_BODY}{links_in_body}" if links_in_body else "")
        lost = [f"attachments_failed={att_failed}"] if att_failed else []
        lost += await self.restore_sender_and_dates(self.graph, self.graph_user_id, message_id, raw, self.worker_id,
                                                    key=None if lost else key)
        # Message stays (it exists in the mailbox) but missing attachments,
        # sender or dates make it "partial": run() counts it as created AND
        # failed so the job ends PARTIAL instead of COMPLETED.
        return ItemOutcome(
            item_id=str(msg_item.id),
            external_id=msg_item.external_id,
            outcome="partial" if lost else "created",
            links_in_body=links_in_body,
            graph_message_id=message_id,
            reason="; ".join(lost) or None,
            attachments_failed=att_failed,
        )

    @staticmethod
    async def restore_sender_and_dates(graph, user_id: str, message_id: str, raw: Dict[str, Any],
                                       worker_id: str = "", key: Optional[str] = None) -> List[str]:
        """Put the original sender and sent/received dates on a message just created: Graph stamps
        the mailbox owner and server-now on create and ignores the payload's own fields. ``key`` (the
        mail is complete) goes with the dates, unless the sender failed. Returns what could not be
        restored; the caller must report such a message, never count it clean."""
        ea = _original_sender(raw)
        lost = []
        for what, patch in (
            ("sender", lambda: graph.patch_sender_extended_properties(
                user_id, message_id, sender_name=ea.get("name"), sender_address=ea.get("address"))),
            ("dates", lambda: graph.patch_original_timestamps(
                user_id, message_id, sent_iso=raw.get("sentDateTime"), received_iso=raw.get("receivedDateTime"),
                **({"restore_key": key} if key and not lost else {}))),
        ):
            try:
                await MailRestoreEngine._throttled(patch, resend_5xx=True)
            except Exception as e:
                print(f"[{worker_id}] [MAIL-RESTORE] {what} patch failed: {type(e).__name__}: {e}")
                status = getattr(getattr(e, "response", None), "status_code", None)
                lost.append(f"{what}_not_restored: {f'HTTP {status}' if status else type(e).__name__}")
                provider_error.note(e, "restore_mail_" + what)
        return lost

    # ---- MIME builder ----

    @staticmethod
    def _build_mime_from_raw(
        raw: Dict[str, Any],
        attachments_with_bytes: List[Tuple[SnapshotItem, Optional[bytes]]],
    ) -> bytes:
        """Reconstruct an RFC-822 MIME message from a snapshot's raw Graph
        payload + pre-fetched attachment blobs.

        Structure:
            multipart/mixed
              multipart/related
                multipart/alternative
                  text/plain (derived from HTML if only HTML present)
                  text/html  (body)
                [inline attachments with Content-Disposition: inline]
              [regular attachments with Content-Disposition: attachment]

        Inline attachments use the original ``contentId`` (when captured
        by the backup) so ``<img src="cid:xxx">`` references in the HTML
        body resolve after restore. Regular attachments get their
        original filename and content-type.
        """
        from email.message import EmailMessage
        from email.utils import format_datetime, make_msgid, parseaddr
        from email.policy import SMTP
        from datetime import datetime as _dt, timezone as _tz
        import re as _re

        def _addr(e: Dict[str, Any]) -> str:
            ea = (e or {}).get("emailAddress") or {}
            name = ea.get("name") or ""
            addr = ea.get("address") or ""
            if name and addr:
                return f'"{name}" <{addr}>'
            return addr or name

        def _addr_list(lst: List[Dict[str, Any]]) -> str:
            return ", ".join(_addr(x) for x in (lst or []) if _addr(x))

        def _parse_iso(s: str) -> Optional[_dt]:
            if not s:
                return None
            try:
                if s.endswith("Z"):
                    s = s[:-1] + "+00:00"
                return _dt.fromisoformat(s)
            except Exception:
                return None

        root = EmailMessage(policy=SMTP)
        # Headers
        from_hdr = _addr(raw.get("from") or raw.get("sender") or {})
        sender_hdr = _addr(raw.get("sender") or {})
        if from_hdr:
            root["From"] = from_hdr
        if sender_hdr and sender_hdr != from_hdr:
            root["Sender"] = sender_hdr
        to_hdr = _addr_list(raw.get("toRecipients") or [])
        cc_hdr = _addr_list(raw.get("ccRecipients") or [])
        bcc_hdr = _addr_list(raw.get("bccRecipients") or [])
        rt_hdr = _addr_list(raw.get("replyTo") or [])
        if to_hdr:
            root["To"] = to_hdr
        if cc_hdr:
            root["Cc"] = cc_hdr
        if bcc_hdr:
            root["Bcc"] = bcc_hdr
        if rt_hdr:
            root["Reply-To"] = rt_hdr
        root["Subject"] = raw.get("subject") or ""

        # Date — prefer sentDateTime, then receivedDateTime, else now.
        sent = _parse_iso(raw.get("sentDateTime") or "")
        recv = _parse_iso(raw.get("receivedDateTime") or "")
        stamp = sent or recv or _dt.now(_tz.utc)
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=_tz.utc)
        root["Date"] = format_datetime(stamp)

        imid = raw.get("internetMessageId") or make_msgid()
        if not imid.startswith("<"):
            imid = f"<{imid}>"
        root["Message-ID"] = imid

        # Outlook / Exchange look at X-Unsent to decide "is this a draft
        # the user never sent". 0 = already sent/received → render as a
        # normal mail. 1 would force Drafts. Pair this with the
        # PR_MESSAGE_FLAGS patch below for full AFI-parity behaviour.
        root["X-Unsent"] = "0"
        root["Content-Class"] = "urn:content-classes:message"

        # Keep the Received trace compact and RFC-5322 valid — the
        # wrapping token must not contain any of the original
        # Message-ID's special characters, so we synthesize a simple
        # dot-atom id just for the trace. An overly elaborate header
        # caused Graph to reject the MIME outright in previous attempts.
        trace_time = recv or sent or _dt.now(_tz.utc)
        if trace_time.tzinfo is None:
            trace_time = trace_time.replace(tzinfo=_tz.utc)
        trace_id = f"tmvaultrestore.{int(trace_time.timestamp())}"
        root["Received"] = (
            f"from tmvault.local by tmvault.local with SMTP id {trace_id}; "
            f"{format_datetime(trace_time)}"
        )

        # Importance header
        imp = (raw.get("importance") or "").lower()
        if imp == "high":
            root["Importance"] = "high"
            root["X-Priority"] = "1"
        elif imp == "low":
            root["Importance"] = "low"
            root["X-Priority"] = "5"

        # Body
        body = raw.get("body") or {}
        content_type = (body.get("contentType") or "HTML").lower()
        content = body.get("content") or ""
        html_body = content if content_type == "html" else None
        text_body = content if content_type != "html" else _re.sub(r"<[^>]+>", "", content)

        # Partition attachments into inline vs regular.
        inline_atts: List[Tuple[SnapshotItem, bytes]] = []
        file_atts: List[Tuple[SnapshotItem, bytes]] = []
        for att, blob in attachments_with_bytes:
            if blob is None:
                continue
            ed = att.extra_data or {}
            if ed.get("is_inline"):
                inline_atts.append((att, blob))
            else:
                file_atts.append((att, blob))

        # Build the message body.
        if inline_atts or file_atts:
            # Need a mixed root so regular attachments sit alongside the
            # body/inline group.
            root.make_mixed()
            related = EmailMessage(policy=SMTP)
            related.make_related()

            alt = EmailMessage(policy=SMTP)
            if html_body is not None:
                alt.set_content(text_body or "")
                alt.add_alternative(html_body, subtype="html")
            else:
                alt.set_content(text_body or "")
            related.attach(alt)

            for att, blob in inline_atts:
                ed = att.extra_data or {}
                ctype = ed.get("content_type") or "application/octet-stream"
                maintype, _, subtype = ctype.partition("/")
                subtype = subtype or "octet-stream"
                cid = ed.get("content_id") or ed.get("contentId") or f"{att.external_id}@tmvault"
                if cid.startswith("<"):
                    cid = cid[1:-1] if cid.endswith(">") else cid[1:]
                part = EmailMessage(policy=SMTP)
                part.set_content(
                    blob, maintype=maintype or "application", subtype=subtype,
                    disposition="inline", cid=f"<{cid}>",
                    filename=att.name or "inline",
                )
                related.attach(part)
            root.attach(related)

            for att, blob in file_atts:
                ed = att.extra_data or {}
                ctype = ed.get("content_type") or "application/octet-stream"
                maintype, _, subtype = ctype.partition("/")
                subtype = subtype or "octet-stream"
                part = EmailMessage(policy=SMTP)
                part.set_content(
                    blob, maintype=maintype or "application", subtype=subtype,
                    disposition="attachment",
                    filename=att.name or "attachment",
                )
                root.attach(part)
        else:
            if html_body is not None:
                root.set_content(text_body or "")
                root.add_alternative(html_body, subtype="html")
            else:
                root.set_content(text_body or "")

        return root.as_bytes()

    async def _replay_attachments(
        self,
        new_message_id: str,
        attachments: List[SnapshotItem],
    ) -> int:
        """Replay each attachment onto the freshly-created message.
        Returns the count of attachments that failed to replay."""
        failed = 0
        large_threshold = settings.MAIL_RESTORE_ATTACH_LARGE_MB * 1024 * 1024
        for att in attachments:
            ed = att.extra_data or {}
            kind = (ed.get("attachment_kind") or "").lower()
            name = att.name or "attachment"
            try:
                # fileAttachment is the common case. When the backup
                # stored no explicit @odata.type (empty `kind`) but did
                # capture blob bytes, treat it as a fileAttachment — the
                # blob is the only thing we can reconstruct. Do NOT fall
                # into this branch for itemAttachment / referenceAttachment
                # kinds even if `resolved` is true, because those have
                # their own handlers below.
                is_file = "fileattachment" in kind or (not kind and (
                    ed.get("inline_b64") is not None or (att.blob_path and ed.get("resolved"))))
                if is_file:
                    content_bytes = await self._read_attachment_blob(att)
                    if content_bytes is None:
                        failed += 1
                        continue
                    if len(content_bytes) >= large_threshold:
                        await self._throttled(lambda: self.graph.upload_large_attachment(
                            self.graph_user_id,
                            new_message_id,
                            name=name,
                            size=len(content_bytes),
                            content_bytes=content_bytes,
                            content_type=ed.get("content_type"),
                            is_inline=bool(ed.get("is_inline")),
                        ), resend_5xx=True)   # a 5xx can only come from creating the upload session: no attachment yet
                    else:
                        att_payload = {
                            "@odata.type": "#microsoft.graph.fileAttachment",
                            "name": name,
                            "contentType": ed.get("content_type") or "application/octet-stream",
                            "isInline": bool(ed.get("is_inline")),
                            "contentBytes": base64.b64encode(content_bytes).decode("ascii"),
                        }
                        # Preserve the original Content-ID for inline
                        # images so <img src="cid:xxx"> in the restored
                        # HTML body still resolves.
                        cid = ed.get("content_id") or ed.get("contentId")
                        if cid:
                            att_payload["contentId"] = cid.strip("<>")
                        await self._throttled(lambda: self.graph.post_small_attachment(
                            self.graph_user_id,
                            new_message_id,
                            att_payload,
                        ))
                elif "itemattachment" in kind:
                    raw_bytes = await self._read_attachment_blob(att)
                    inner = json.loads(raw_bytes.decode("utf-8")) if raw_bytes else None
                    if not isinstance(inner, dict) or not inner:
                        failed += 1
                        continue
                    await self._throttled(lambda: self.graph.post_small_attachment(
                        self.graph_user_id,
                        new_message_id,
                        {
                            "@odata.type": "#microsoft.graph.itemAttachment",
                            "name": name,
                            "item": inner,
                        },
                    ))
                else:
                    failed += 1
            except Exception as e:
                print(f"[{self.worker_id}] [MAIL-RESTORE] attachment {name} failed: {type(e).__name__}: {e}")
                provider_error.note(e, "restore_mail_attachment", item=getattr(att, "id", None))
                failed += 1
        return failed

    async def _restore_links(self, message_id: str, raw: Dict[str, Any], links: List[SnapshotItem]) -> Tuple[int, int]:
        """Recreate link attachments. Returns (failed, in body): one that cannot be recreated (Microsoft
        refuses it, or an older backup has no address) is failed and named with its address, unless the
        mail's text has the link anyway."""
        failed = in_body = 0
        for att in links:
            ed, name = att.extra_data or {}, att.name or "attachment"
            url, why, noted = ed.get("source_url"), "the backup has no address for it", None
            if url:
                try:
                    await self._throttled(lambda: self.graph.post_link_attachment(
                        self.graph_user_id, message_id, name, url, ed.get("link")))
                    continue
                except Exception as e:
                    print(f"[{self.worker_id}] [MAIL-RESTORE] link attachment failed: {type(e).__name__}: {e}")
                    noted = provider_error.note(e, "restore_mail_link", item=getattr(att, "id", None))
                    status = getattr(getattr(e, "response", None), "status_code", None)
                    why = f"HTTP {status}" if status else type(e).__name__
            if _link_in_body(raw, name, url):
                in_body += 1
            else:
                failed += 1
                item_failed(att.id, att.external_id, name, f"link_attachment_not_restored: {why}", link=url, error=noted)
        return failed, in_body

    async def _read_attachment_blob(self, att: SnapshotItem) -> Optional[bytes]:
        from mail_fetch import mailbox_attachment_bytes
        return await mailbox_attachment_bytes(att, self.target.tenant_id)

    @staticmethod
    async def _throttled(call, resend_5xx: bool = False):
        """Await ``call()``, retrying 429 / 412 (and 5xx / no answer only when ``resend_5xx``: the call is
        idempotent, e.g. a PATCH — a 5xx'd create may have run, so resending it duplicates the item). Exchange
        throttling (4 concurrent requests per app per mailbox) is load, not failure:
        Retry-After is honoured and the budget is time waited, not tries —
        5 tries with 1-16 s backoff gave up after ~40 s and dropped mail
        (rehearsal 2026-12). Re-raises the last HTTP error when spent."""
        budget = ProviderReadBudget(max_attempts=settings.MAIL_RESTORE_MAX_RETRIES,
                                    max_wait=900.0, max_elapsed=1800.0, max_throttle_attempts=64)
        while True:
            try:
                return await call()
            except Exception as e:
                if not _resendable(e, idempotent=resend_5xx):
                    raise
                status = getattr(getattr(e, "response", None), "status_code", None)
                try:
                    delay = budget.retry_delay(ProviderReadError(
                        "mail_restore", status=status, retry_after=_retry_after_seconds(e)))
                except ProviderReadError:
                    raise e from None
                if status == 412:   # it overlapped one short write of Exchange, not load
                    delay = 0.5 * (budget.attempts + 1)
                budget.attempts += 1
                await asyncio.sleep(delay)

    async def run(self, items: List[SnapshotItem]) -> Dict[str, Any]:
        """Top-level driver — plan → ensure → sieve → concurrent
        create/patch → aggregate."""
        plan = self.build_plan(items)
        if not plan.messages:
            return {"created": 0, "updated": 0, "skipped": 0, "failed": 0,
                    "partial": 0, "attachments_failed": 0, "messages_with_skipped_attachments": 0, "items": []}

        folder_map: Dict[BucketKey, Optional[str]] = {}
        sieve: Dict[str, Dict[str, str]] = {}

        global_sem = asyncio.Semaphore(settings.MAIL_RESTORE_GLOBAL_POOL)
        per_mailbox_sem = asyncio.Semaphore(settings.MAIL_RESTORE_PER_MAILBOX)

        async def one(msg, bucket):
            held = self._folder_throttle.get(bucket)
            if held is not None:   # folder lookup throttled: park the message, not fail it
                return ItemOutcome(item_id=str(msg.id), external_id=msg.external_id, outcome="failed",
                                   reason=f"folder_unavailable: {type(held).__name__}: {held}"[:300]), held
            folder_id = folder_map.get(bucket)
            async with global_sem, per_mailbox_sem:
                try:
                    outcome = await self._throttled(lambda: self.restore_one_message(
                        msg,
                        folder_id=folder_id,
                        sieve=sieve,
                        attachments=plan.attachments.get(msg.external_id, []),
                    ), resend_5xx=True)   # its create never raises a 5xx: only a PATCH can
                    # The original skip receipt survives retries. No child
                    # row exists to make replay report these missing files.
                    if (outcome.outcome in ("created", "updated") and not plan.attachments.get(msg.external_id)
                            and attachments_skipped_at_backup(msg)):
                        outcome.skipped_at_backup = True
                        if outcome.outcome == "created":
                            outcome.outcome = "partial"
                        outcome.reason = ", ".join(filter(None, [outcome.reason, "attachments_skipped_at_backup"]))
                    item_done()
                    return outcome, None
                except Exception as e:
                    return ItemOutcome(
                        provider_error=provider_error.note(e, "restore_mail", item=msg.id),
                        item_id=str(msg.id),
                        external_id=msg.external_id,
                        outcome="failed",
                        reason=f"exhausted: {type(e).__name__}: {e}",
                    ), e

        # A throttled message raised before its create ran (restore_one_message catches every
        # failure after the create), so a later pass re-runs it without a duplicate.
        jobs = [(i, msg, bucket_key)
                for i, (bucket_key, msg) in enumerate(
                    (k, m) for k, msgs in plan.messages.items() for m in msgs)]
        outcomes: List[Optional[ItemOutcome]] = [None] * len(jobs)
        passes = ThrottlePasses(jobs)
        async for batch in passes.each_pass():
            todo = [b for b in plan.messages if b not in folder_map or b in self._folder_throttle]
            if todo:   # pass 1: every folder; later passes: those a throttle held back
                found = await self.ensure_folders(plan, todo)
                folder_map.update(found)
                sieve.update(await self.build_sieve(found))
            results = await asyncio.gather(*(asyncio.create_task(one(msg, b)) for _, msg, b in batch))
            for job, (outcome, exc) in zip(batch, results):
                outcomes[job[0]] = outcome
                if exc is not None and not passes.retry_later(job, exc):
                    item_done()

        summary = {"created": 0, "updated": 0, "skipped": 0, "failed": 0,
                   "partial": 0, "attachments_failed": 0, "links_in_body": 0,
                   "messages_with_skipped_attachments": 0}
        for o in outcomes:
            summary[o.outcome] = summary.get(o.outcome, 0) + 1
            summary["attachments_failed"] += o.attachments_failed
            summary["links_in_body"] += o.links_in_body
            if o.skipped_at_backup:
                summary["messages_with_skipped_attachments"] += 1
                if o.outcome == "updated":
                    # Metadata patch kept an existing message. Do not count a new create.
                    summary["failed"] += 1
            if o.outcome in ("failed", "partial") or o.skipped_at_backup:
                item_failed(o.item_id, o.external_id, None, o.reason, error=o.provider_error)
        # A partial message was created (kept) but lost attachments: it is in
        # both counts, so callers' created+updated / failed yield PARTIAL.
        summary["created"] += summary["partial"]
        summary["failed"] += summary["partial"]
        summary["items"] = [o.__dict__ for o in outcomes]
        return summary
