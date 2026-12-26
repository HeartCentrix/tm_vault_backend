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

import httpx
from sqlalchemy import text

from shared import archive_graph
from shared.restore_passes import ThrottlePasses, item_failed, job_resumed, write_may_have_run


async def post_json_no_auth(
    url: str, body: Dict[str, Any], *, _client_transport: Optional[Any] = None,
    graph_client=None,
) -> Dict[str, Any]:
    """POST JSON to a preauthenticated import URL with NO Authorization header.

    The Import/Export API returns a preauthenticated ``outlook.office365.com``
    ``importUrl`` whose token is embedded — it must carry NO ``Authorization``
    header (``GraphClient._post`` always attaches auth + targets
    ``graph.microsoft.com``, so it is the wrong callable).

    ``_client_transport`` is a test seam (an ``httpx.MockTransport``); production
    callers omit it and a real network client is used."""
    timeout = float(os.getenv("ARCHIVE_IMPORT_TIMEOUT_S", "120"))
    kwargs: Dict[str, Any] = {"timeout": timeout}
    if _client_transport is not None:
        kwargs["transport"] = _client_transport
    async with httpx.AsyncClient(**kwargs) as raw:
        from shared.provider_http import download_client
        from shared.graph_ratelimit import resend_on_429
        client = download_client(raw, graph_client)
        # A 429 (Exchange IncomingBytes throttle) means the item was not imported: wait Microsoft's
        # Retry-After and resend, bounded (shared rule for every write to Microsoft).
        resp = await resend_on_429(lambda: client.post(url, json=body))
        resp.raise_for_status()
        return resp.json() if resp.content else {}


def resolve_target_mailbox_id(items: List[Any]) -> Optional[str]:
    """The archive mailbox id every item was exported from (stashed in
    ``extra_data.mailbox_id`` at backup). All items under one USER_ARCHIVE share
    it; return the first non-empty one."""
    for it in items:
        mid = (getattr(it, "extra_data", None) or {}).get("mailbox_id")
        if mid:
            return mid
    return None


def _was_recoverable(it) -> bool:
    """Backed up from the archive's Recoverable Items (the mark mail_restore reads on the primary mailbox's)."""
    return (getattr(it, "extra_data", None) or {}).get("source_mailbox") == "recoverable"


def without_recoverable_items(items: List[Any], item_ids: Optional[List[str]], folder_paths: Optional[List[str]]) -> List[Any]:
    """``items`` as an operator means them: what the user had deleted, also for good, comes back only when it, or a folder of
    Recoverable Items, was selected, not with a restore of the whole archive."""
    ids = {str(i) for i in item_ids or ()}
    folders = [path for raw in folder_paths or () if (path := str(raw).strip("/ "))]

    def selected(it):
        path = (getattr(it, "folder_path", None) or "").strip("/")
        return str(getattr(it, "id", None)) in ids or any(path == f or path.startswith(f + "/") for f in folders)
    return [it for it in items if not _was_recoverable(it) or selected(it)]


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


class ImportReceipts:
    """One job's rows in restore_item_receipts: which archive items it already imported. Each write
    is its own committed transaction, so it outlives a worker crash right after it. Rows go with the
    job (ON DELETE CASCADE)."""

    def __init__(self, session_factory, job_id):
        self.session_factory, self.job_id = session_factory, job_id

    async def load(self) -> Dict[str, tuple]:
        """{snapshot_item_id: (state, target_item_id, created_at)}"""
        async with self.session_factory() as s:
            rows = await s.execute(text(
                "SELECT snapshot_item_id, state, target_item_id, created_at FROM restore_item_receipts "
                "WHERE job_id = :job"), {"job": str(self.job_id)})
            return {str(r[0]): (r[1], r[2], r[3]) for r in rows}

    async def mark(self, item_id, state: str, target: Optional[str] = None) -> None:
        async with self.session_factory() as s:
            await s.execute(text(
                "INSERT INTO restore_item_receipts (job_id, snapshot_item_id, state, target_item_id) "
                "VALUES (:job, :item, :state, :target) ON CONFLICT (job_id, snapshot_item_id) DO UPDATE "
                "SET state = EXCLUDED.state, target_item_id = EXCLUDED.target_item_id, created_at = now()"),
                {"job": str(self.job_id), "item": str(item_id), "state": state, "target": target})
            await s.commit()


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
        receipts: Optional[ImportReceipts] = None,
    ):
        self.gc = graph_client
        self.download_blob = download_blob
        if post_json is post_json_no_auth:
            from functools import partial
            post_json = partial(post_json_no_auth, graph_client=graph_client)
        self.post_json = post_json
        self.worker_id = worker_id
        self.refresh_margin_s = refresh_margin_s
        self.receipts = receipts
        self._created: set = set()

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
                      ours: set) -> Optional[str]:
        """Import one blob. A 5xx, timeout or dropped connection may still have created the item, and
        a repeat import makes a 2nd copy (live 2026-12-09). So after such an error look for an item
        created in the folder since just before the send that this job did not make: found → it
        landed, done; none → resend (bounded). A 429 is re-raised for ThrottlePasses. Returns the new item's id."""
        resends = int(os.getenv("ARCHIVE_IMPORT_UNCONFIRMED_RESENDS", "2"))
        backoff = float(os.getenv("ARCHIVE_IMPORT_UNCONFIRMED_BACKOFF_S", "5"))
        for attempt in range(resends + 1):
            # createdDateTime is Microsoft's whole-second clock: allow for that and clock skew.
            since = datetime.now(timezone.utc) - timedelta(seconds=60)
            try:
                r = await archive_graph.import_item(self.post_json, import_url, folder_id, blob, mode=mode)
                ours.add((r or {}).get("itemId"))
                return (r or {}).get("itemId")
            except Exception as e:
                if not write_may_have_run(e):
                    raise
                landed = await self._landed_since(mailbox_id, folder_id, since, ours)
                if landed:
                    print(f"[{self.worker_id}] [ARCHIVE_RESTORE] import {type(e).__name__} but the item "
                          f"landed — not resent")
                    return landed
                if attempt == resends:
                    raise
                print(f"[{self.worker_id}] [ARCHIVE_RESTORE] import {type(e).__name__}, item not in the "
                      f"folder — resending ({attempt + 1}/{resends})")
                await asyncio.sleep(backoff * (attempt + 1))

    async def _landed_since(self, mailbox_id: str, folder_id: str, since: datetime, ours: set) -> Optional[str]:
        """An item created in the folder after ``since`` that this job does not own yet (added to ``ours``)."""
        # ponytail: lists the whole folder per unconfirmed import (rare); another writer into the
        # same folder in the same minute would read as "landed". Filter server-side if it matters.
        for i in await archive_graph.list_archive_items(self.gc, mailbox_id, folder_id, select="id,createdDateTime"):
            if i.get("id") not in ours and (_parse_expiry(i.get("createdDateTime")) or since) > since:
                ours.add(i["id"])
                return i["id"]
        return None

    async def _receipt(self, it, state: str, target: Optional[str] = None) -> None:
        if self.receipts is None or getattr(it, "id", None) is None:
            return
        try:
            await self.receipts.mark(str(it.id), state, target)
        except Exception as e:   # bookkeeping only: never fail an import over it
            print(f"[{self.worker_id}] [ARCHIVE_RESTORE] receipt {state} for item {it.id} not written: "
                  f"{type(e).__name__}: {e}")

    async def _imported_before(self, items: List[Any], mailbox_id: str, folder_override: Optional[str],
                               ours: set) -> set:
        """A resumed job: ids of the items its first run imported, their new item ids added to ``ours``.
        The loop imports one item at a time, so only the newest 'pending' receipt can be an import that
        was in flight at the crash: it counts as imported when an item this job does not own was created
        in its folder since it was sent (older pending ones failed or were throttled: resent)."""
        rows = await self.receipts.load()
        done = {k for k, (state, _, _) in rows.items() if state == "done"}
        ours.update(t for state, t, _ in rows.values() if state == "done" and t)
        pending = max(((at, k) for k, (state, _, at) in rows.items() if state == "pending"), default=None)
        it = next((i for i in items if pending and str(getattr(i, "id", None)) == pending[1]), None)
        folder_id = it is not None and (folder_override or getattr(it, "parent_external_id", None))
        if folder_id:
            # createdDateTime is Microsoft's whole-second clock: allow for that and clock skew.
            landed = await self._landed_since(mailbox_id, folder_id, pending[0] - timedelta(seconds=60), ours)
            if landed:
                done.add(pending[1])
                await self._receipt(it, "done", landed)
        print(f"[{self.worker_id}] [ARCHIVE_RESTORE] resumed job: {len(done)} item(s) imported by the "
              f"first run are skipped", flush=True)
        return done

    async def run(
        self, items: List[Any], *, mailbox_id: Optional[str] = None, mode: str = "create",
        target_folder: Optional[str] = None, user_id: Optional[str] = None,
    ) -> Dict[str, int]:
        # In place would put Recoverable Items back where no mail client shows them: they go to a
        # visible folder of the active mailbox, as mail_restore does with the primary mailbox's.
        # Last, and whatever the active mailbox answers costs only them.
        deleted = [it for it in items if _was_recoverable(it)]
        if deleted and not (target_folder and user_id):
            rest = [it for it in items if not _was_recoverable(it)]
            back = await self.run(rest, mailbox_id=mailbox_id, mode=mode, target_folder=target_folder, user_id=user_id) if rest else {}
            self._created = set()
            try:
                if not user_id:
                    raise LookupError("the archive's user has no known active mailbox")
                shown = await self.run(deleted, mode=mode, target_folder="Recoverable Items", user_id=user_id)
            except Exception as e:
                print(f"[{self.worker_id}] [ARCHIVE_RESTORE] Recoverable Items not restored: {type(e).__name__}: {e}")
                left = [it for it in deleted if id(it) not in self._created]
                for it in left:
                    _failed(it, f"{type(e).__name__}: {e}")
                shown = {"created": len(deleted) - len(left), "failed": len(left)}
            return {k: shown[k] + back.get(k, 0) for k in ("created", "failed")}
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

        created = failed = 0
        ours: set = set()   # item ids this job imported: never mistaken for an unconfirmed one
        # An item is an opaque blob (no marker can ride on it), so a re-run after a worker restart
        # knows what its first run imported only from the job's receipts.
        done = (await self._imported_before(items, mailbox_id, folder_override, ours)
                if self.receipts is not None and job_resumed() else set())
        import_url, expiry = await archive_graph.create_import_session(self.gc, mailbox_id)
        exp_dt = _parse_expiry(expiry)

        # One import POST per item: a throttled one (429) imported nothing, so a later pass
        # re-runs it without a duplicate.
        passes = ThrottlePasses(items)
        async for it in passes:
            if str(getattr(it, "id", None)) in done:
                created += 1
                self._created.add(id(it))
                continue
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
                await self._receipt(it, "pending")
                await self._receipt(it, "done", await self._import(import_url, mailbox_id, folder_id, blob, mode, ours))
                created += 1
                self._created.add(id(it))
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
