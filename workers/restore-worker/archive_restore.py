"""In-place restore of Exchange in-place ARCHIVE items via the Graph
Import/Export API.

Archive items are backed up as OPAQUE MAPI FastTransfer blobs (never parsed —
HTML bodies + attachments live in separate MAPI props). Restore replays each
blob VERBATIM into the mailbox through a preauthenticated import session — the
only lossless round-trip. Pairs with ``shared/archive_graph.py`` (the adapter
that owns ``create_import_session`` / ``import_item``).

The import POST goes to a PREAUTHENTICATED ``outlook.office365.com`` URL whose
token is embedded — it must carry NO ``Authorization`` header. ``GraphClient._post``
always attaches auth and targets ``graph.microsoft.com``, so it is the wrong
callable; :func:`post_json_no_auth` is the bare client the import path needs.
"""
from __future__ import annotations

import asyncio
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from shared import archive_graph
# Canonical home for the unauth import POST is shared/archive_export.py (both the
# restore + enrichment paths stage through it). Re-exported here so restore-path
# callers and test_archive_restore's `ar.post_json_no_auth` keep resolving.
from shared.archive_export import post_json_no_auth  # noqa: F401
from shared.restore_passes import ThrottlePasses, item_failed, job_resumed, write_may_have_run


def resolve_target_mailbox_id(items: List[Any]) -> Optional[str]:
    """The archive mailbox id every item was exported from (stashed in
    ``extra_data.mailbox_id`` at backup). All items under one USER_ARCHIVE share
    it; return the first non-empty one."""
    for it in items:
        mid = (getattr(it, "extra_data", None) or {}).get("mailbox_id")
        if mid:
            return mid
    return None


def _failed(it, reason) -> None:
    """Name a failed item in jobs.result.failed_items (name = the subject when the row has one)."""
    item_failed(getattr(it, "id", None), getattr(it, "external_id", None), getattr(it, "name", None), reason)


def _parse_expiry(iso: Optional[str]) -> Optional[datetime]:
    if not iso:
        return None
    try:
        return datetime.fromisoformat(iso.replace("Z", "+00:00"))
    except Exception:
        return None


class ArchiveRestoreEngine:
    """Batched in-place restore: open ONE import session per mailbox, replay
    each opaque blob into its origin folder, refresh the session before it
    expires. Failures are per-item (logged + counted), never fatal."""

    def __init__(
        self,
        graph_client,
        *,
        download_blob: Callable[[Any], Any],
        post_json=post_json_no_auth,
        worker_id: str = "restore",
        refresh_margin_s: int = 120,
    ):
        self.gc = graph_client
        self.download_blob = download_blob
        if post_json is post_json_no_auth:
            from functools import partial
            post_json = partial(post_json_no_auth, graph_client=graph_client)
        self.post_json = post_json
        self.worker_id = worker_id
        self.refresh_margin_s = refresh_margin_s

    def _near_expiry(self, exp_dt: Optional[datetime]) -> bool:
        if exp_dt is None:
            return False
        return (exp_dt - datetime.now(timezone.utc)).total_seconds() <= self.refresh_margin_s

    async def _prepare_primary_folder(
        self, user_id: str, name: str,
    ) -> Optional[Tuple[str, str]]:
        """Create a folder ``name`` in the user's PRIMARY (active) mailbox and
        resolve its Import/Export FolderId → ``(primary_mailbox_id, folder_ie_id)``
        or ``None`` if it can't be prepared. This is where "recover to a separate
        folder" lands an archived item — the in-place archive has no folder-create
        API, and a recovered item is most useful in the active mailbox. Mirrors
        the enrichment stager's proven create→resolve pattern (the mail-create API
        and the I/E list API are separate subsystems, so the new folder can lag a
        few seconds before it appears — poll with backoff)."""
        primary_id = await archive_graph.get_primary_mailbox_id(self.gc, user_id)
        if not primary_id:
            return None
        graph_url = getattr(self.gc, "GRAPH_URL", "https://graph.microsoft.com/v1.0")
        try:
            await self.gc._post(
                f"{graph_url}/users/{user_id}/mailFolders",
                {"displayName": name, "isHidden": False},
            )
        except Exception as e:
            # A 409 (folder already exists) is fine — we resolve by name next.
            print(f"[{self.worker_id}] [ARCHIVE_RESTORE] create folder {name!r}: "
                  f"{type(e).__name__} (resolving existing)")
        attempts = int(os.getenv("ARCHIVE_STAGE_FOLDER_RESOLVE_ATTEMPTS", "8"))
        delay = float(os.getenv("ARCHIVE_STAGE_FOLDER_RESOLVE_DELAY_S", "2.0"))
        for i in range(max(1, attempts)):
            for f in await archive_graph.list_archive_folders(self.gc, primary_id):
                if (f.get("displayName") or "") == name:
                    return primary_id, f.get("id")
            if i < attempts - 1:
                await asyncio.sleep(delay)
        return None

    async def _import(self, import_url: str, mailbox_id: str, folder_id: str, blob: bytes, mode: str,
                      ours: set) -> None:
        """Import one blob. A 5xx, timeout or dropped connection may still have created the item, and
        a repeat import makes a 2nd copy (live 2026-12-09). So after such an error look for an item
        created in the folder since just before the send that this job did not make: found → it
        landed, done; none → resend (bounded). A 429 is re-raised for ThrottlePasses."""
        resends = int(os.getenv("ARCHIVE_IMPORT_UNCONFIRMED_RESENDS", "2"))
        backoff = float(os.getenv("ARCHIVE_IMPORT_UNCONFIRMED_BACKOFF_S", "5"))
        for attempt in range(resends + 1):
            # createdDateTime is Microsoft's whole-second clock: allow for that and clock skew.
            since = datetime.now(timezone.utc) - timedelta(seconds=60)
            try:
                r = await archive_graph.import_item(self.post_json, import_url, folder_id, blob, mode=mode)
                ours.add((r or {}).get("itemId"))
                return
            except Exception as e:
                if not write_may_have_run(e):
                    raise
                # ponytail: lists the whole folder per unconfirmed import (rare); another writer into the
                # same folder in the same minute would read as "landed". Filter server-side if it matters.
                landed = [i["id"] for i in await archive_graph.list_archive_items(
                              self.gc, mailbox_id, folder_id, select="id,createdDateTime")
                          if i.get("id") not in ours
                          and (_parse_expiry(i.get("createdDateTime")) or since) > since]
                if landed:
                    ours.add(landed[0])
                    print(f"[{self.worker_id}] [ARCHIVE_RESTORE] import {type(e).__name__} but the item "
                          f"landed — not resent")
                    return
                if attempt == resends:
                    raise
                print(f"[{self.worker_id}] [ARCHIVE_RESTORE] import {type(e).__name__}, item not in the "
                      f"folder — resending ({attempt + 1}/{resends})")
                await asyncio.sleep(backoff * (attempt + 1))

    async def run(
        self, items: List[Any], *, mailbox_id: Optional[str] = None, mode: str = "create",
        target_folder: Optional[str] = None, user_id: Optional[str] = None,
    ) -> Dict[str, int]:
        # "Recover to a separate folder" → create the named folder in the ACTIVE
        # mailbox and import there. Otherwise (in-place) → back to each item's
        # origin archive folder (parent_external_id) in its archive mailbox.
        name = (target_folder or "").strip("/").split("/")[-1].strip() if target_folder else ""
        folder_override: Optional[str] = None
        if name and user_id:
            prep = await self._prepare_primary_folder(user_id, name)
            if not prep:
                print(f"[{self.worker_id}] [ARCHIVE_RESTORE] target folder {name!r} could not "
                      f"be prepared in the primary mailbox — {len(items)} item(s) NOT restored")
                for it in items:
                    _failed(it, "target_folder_unavailable")
                return {"created": 0, "failed": len(items), "reason": "target_folder_unavailable"}
            mailbox_id, folder_override = prep
        else:
            mailbox_id = mailbox_id or resolve_target_mailbox_id(items)
            if not mailbox_id:
                print(f"[{self.worker_id}] [ARCHIVE_RESTORE] no target mailbox id — cannot restore {len(items)} item(s)")
                for it in items:
                    _failed(it, "no_mailbox_id")
                return {"created": 0, "failed": len(items), "reason": "no_mailbox_id"}

        if job_resumed():
            # Known limit: a re-run after a worker restart imports again what the first run imported
            # (a 2nd copy each). An item is an opaque blob (no marker can ride on it), its imported size
            # differs from the source's, and the import order is not stable (throttled items go in a
            # later pass, failed ones not at all), so "N created since the job began" does not say
            # which N. Fix: persist each imported item id per job as it lands.
            print(f"[{self.worker_id}] [ARCHIVE_RESTORE] resumed job: items the first run imported "
                  f"are imported again (archive items carry no restore marker)", flush=True)
        import_url, expiry = await archive_graph.create_import_session(self.gc, mailbox_id)
        exp_dt = _parse_expiry(expiry)
        created = failed = 0
        ours: set = set()   # item ids this job imported: never mistaken for an unconfirmed one

        # One import POST per item: a throttled one (429) imported nothing, so a later pass
        # re-runs it without a duplicate.
        passes = ThrottlePasses(items)
        async for it in passes:
            # Refresh the preauth session before it lapses mid-restore.
            if self._near_expiry(exp_dt):
                import_url, expiry = await archive_graph.create_import_session(self.gc, mailbox_id)
                exp_dt = _parse_expiry(expiry)

            # Named-folder recovery imports every item into the one target folder;
            # in-place uses each item's captured origin folder.
            folder_id = folder_override or getattr(it, "parent_external_id", None)
            if not folder_id:
                print(f"[{self.worker_id}] [ARCHIVE_RESTORE] item {getattr(it,'external_id',None)} has no folder — skipped")
                _failed(it, "no folder")
                failed += 1
                continue
            try:
                blob = await self.download_blob(it)
                if not blob:
                    _failed(it, "empty blob")
                    failed += 1
                    continue
                await self._import(import_url, mailbox_id, folder_id, blob, mode, ours)
                created += 1
            except Exception as e:
                if passes.retry_later(it, e):
                    continue
                print(
                    f"[{self.worker_id}] [ARCHIVE_RESTORE] import failed "
                    f"item={getattr(it, 'external_id', None)}: {type(e).__name__}: {e}"
                )
                _failed(it, f"{type(e).__name__}: {e}")
                failed += 1
        for it in passes.left:
            _failed(it, "job cancelled before its retry")
        failed += len(passes.left)

        dest = f"folder={name!r} (primary mbx {mailbox_id})" if folder_override else f"mailbox={mailbox_id}"
        print(f"[{self.worker_id}] [ARCHIVE_RESTORE] {dest} created={created} failed={failed}")
        return {"created": created, "failed": failed}
