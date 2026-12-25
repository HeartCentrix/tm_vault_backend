"""OneDriveRestoreEngine — stream-restore OneDrive files at scale.

Handles four user-facing modes via two inputs:
  * Mode.OVERWRITE          → conflictBehavior=replace
  * Mode.SEPARATE_FOLDER    → conflictBehavior=rename, prefix path

Path derivation preserves the original folder tree under the chosen
prefix (or at root if no prefix). Upload dispatch picks a single PUT
for files < 4 MB and resumable uploadSession chunks for >= 4 MB so
multi-GB files resume on transient failure instead of restarting.
"""
from __future__ import annotations

import asyncio
import enum
from contextlib import aclosing
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from shared import provider_error
from shared.azure_storage import azure_storage_manager, with_item_resource
from shared.config import settings
from shared.exclusion_side import MICROSOFT, exclusion_side
from shared.graph_client import GraphClient
from shared.drive_integrity import verified_drive_stream, verify_drive_bytes
from shared.models import Resource, SnapshotItem
from shared.restore_passes import (ThrottlePasses, is_throttle_failure, item_done, item_failed, item_noted, job_resumed,
                                   retry_throttled)


SMALL_FILE_MAX_BYTES = 4 * 1024 * 1024  # Graph simple-upload cap


class Mode(str, enum.Enum):
    OVERWRITE = "OVERWRITE"
    SEPARATE_FOLDER = "SEPARATE_FOLDER"


@dataclass
class ItemOutcome:
    item_id: str
    external_id: str
    name: str
    outcome: str           # created | overwritten | renamed | skipped | failed
    size_bytes: int = 0
    reason: Optional[str] = None
    provider_error: Optional[str] = None   # id of its shared/provider_error record


def captured_times(metadata: Dict[str, Any]) -> Dict[str, str]:
    """A backed-up file's own dates, whichever pass stored its row: OneDrive, a site's library, a list (SharePoint REST)."""
    raw, structured, listed = (metadata.get(k) or {} for k in ("raw", "structured", "file"))
    dates = raw.get("fileSystemInfo") or {}
    times = {"createdDateTime": dates.get("createdDateTime") or structured.get("created_at") or listed.get("TimeCreated"),
             "lastModifiedDateTime": (dates.get("lastModifiedDateTime") or structured.get("last_modified_at")
                                      or listed.get("TimeLastModified"))}
    return {field: at for field, at in times.items() if at}


async def restore_file_times(graph, drive_id: Optional[str], file: Optional[Dict[str, Any]], metadata: Dict[str, Any]) -> Optional[str]:
    """Microsoft stamps an uploaded file with today: put the original dates back on ``file``, unless it shows them.
    Returns why they could not be set; the caller reports such a file, never counts it clean. A definite no of Microsoft
    (a locked file, say) would come back every time: that one is a note of the job."""
    want, have = captured_times(metadata), (file or {}).get("fileSystemInfo") or {}
    if all(at[:19] == (have.get(field) or "")[:19] for field, at in want.items()):
        return None
    if not (drive_id and (file or {}).get("id")):
        return "dates_not_restored: Microsoft did not say which file it created"
    try:
        from mail_restore import MailRestoreEngine
        await MailRestoreEngine._throttled(lambda: graph.patch_drive_item_file_system_info(
            drive_id=drive_id, drive_item_id=file["id"],
            created_iso=want.get("createdDateTime"), modified_iso=want.get("lastModifiedDateTime")), resend_5xx=True)
        return None
    except Exception as exc:
        status = getattr(getattr(exc, "response", None), "status_code", None)
        print(f"[restore] original dates of a file not set: {type(exc).__name__}: {exc}", flush=True)
        provider_error.note(exc, "restore_file_dates")
        if exclusion_side("restore_item", status) == MICROSOFT:
            item_noted("file(s) restored without their original dates, which Microsoft refuses to set",
                       f"{file.get('name') or file['id']} (HTTP {status})")
            return None
        return f"dates_not_restored: {f'HTTP {status}' if status else type(exc).__name__}"


class OneDriveRestoreEngine:
    """Per-(job, target drive) orchestrator."""

    def __init__(
        self,
        graph_client: GraphClient,
        source_resource: Resource,
        target_drive_user_id: str,
        tenant_id: str,
        mode: Mode,
        *,
        separate_folder_root: Optional[str] = None,
        worker_id: str = "",
        is_cross_user: bool = False,
    ):
        self.graph = graph_client
        self.source = source_resource
        self.target_user_id = target_drive_user_id
        self.tenant_id = tenant_id
        self.mode = mode
        self.separate_folder_root = (separate_folder_root or "").strip("/") or None
        self.worker_id = worker_id
        self.is_cross_user = is_cross_user
        self._target_files: Dict[str, Any] = {}   # resumed job: folder path -> listing task
        self._replaces: Dict[str, Any] = {}   # resumed job: path -> the one item that may be uploaded with "replace"

    # ---------- path derivation ----------

    # OneDrive reserves these characters inside file/folder names.
    # Graph docs: " * : < > ? / \ | plus leading/trailing whitespace and
    # a trailing dot. Any of them in a path segment blows up the
    # /drives/{id}/root:/…:/content URL parser with a 400 "Resource not
    # found for the segment 'root:'" — it's not a permission failure,
    # it's a URL-syntax failure. The common real-world trigger is the
    # default separate-folder root timestamp (frontend now uses
    # "Restored by/2026-04-23 08-57", but historical paths and any
    # user-typed override may still contain colons / other reserved
    # chars).
    _ONEDRIVE_RESERVED_CHARS = '"*:<>?\\|'

    @classmethod
    def _sanitize_onedrive_segment(cls, segment: str) -> str:
        """Return a version of ``segment`` that's safe inside a OneDrive
        path component. Replaces reserved characters with ``-`` and
        trims leading/trailing whitespace. ``/`` is intentionally NOT
        replaced — callers split on ``/`` before calling us so the
        segment never contains one."""
        if not segment:
            return segment
        cleaned = segment
        for ch in cls._ONEDRIVE_RESERVED_CHARS:
            cleaned = cleaned.replace(ch, "-")
        cleaned = cleaned.strip().rstrip(".")
        return cleaned or "_"

    @classmethod
    def _sanitize_onedrive_path(cls, path: str) -> str:
        """Apply ``_sanitize_onedrive_segment`` to every ``/``-separated
        segment. Empty input stays empty so the caller keeps control of
        root-vs-subpath semantics."""
        if not path:
            return path
        return "/".join(cls._sanitize_onedrive_segment(p) for p in path.split("/") if p)

    @classmethod
    def resolve_drive_path(
        cls,
        item: Any,
        mode: Mode,
        separate_folder_root: Optional[str],
    ) -> Tuple[str, str]:
        """Return (drive_relative_path, conflict_behavior) for this item.

        folder_path captured by the backup can be either "/drive/root:/A/B"
        or "/drives/{driveId}/root:/A/B". Either form strips to the user-
        visible trail. None / "" = file at the drive root.

        Every path segment is sanitized against OneDrive's reserved-
        character set before the URL is assembled — otherwise a colon
        inside the separate-folder timestamp ("2026-04-23 08:57") breaks
        Graph's /root:/…:/content path parser with a 400."""
        name = getattr(item, "name", "") or getattr(item, "external_id", "item")
        raw = (getattr(item, "folder_path", None) or "").strip()
        trail = raw
        if ":" in trail and trail.lower().startswith(("/drive", "/drives")):
            # Strip the "/drive/root:" or "/drives/{id}/root:" prefix.
            # Guard against plain folder paths that legitimately contain
            # a colon (e.g. a user-created "Budget : Q4" folder).
            trail = trail.split(":", 1)[1]
        trail = trail.strip("/")
        root = (separate_folder_root or "").strip("/")
        parts = [
            cls._sanitize_onedrive_path(p)
            for p in (root, trail, cls._sanitize_onedrive_segment(name))
            if p
        ]
        path = "/".join(p for p in parts if p)
        conflict = "replace" if mode == Mode.OVERWRITE else "rename"
        return path, conflict

    # ---------- single-file upload ----------

    async def _source_shard(self, item: SnapshotItem):
        """Resolve the capture location even after a backend switch."""
        if getattr(item, "backend_id", None):
            return azure_storage_manager.get_shard_for_item(await with_item_resource(item))
        # Legacy rows predate per-item backend receipts.
        return azure_storage_manager.get_shard_for_resource(
            str(getattr(self.source, "id", "")), str(self.tenant_id),
        )

    async def _read_blob_bytes(self, item: SnapshotItem) -> Optional[bytes]:
        """Fetch bytes from the recorded backup location. Returns None on missing
        blob_path or any read error — callers treat that as 'skipped'.

        Uses ``AzureStorageShard.download_blob`` which returns bytes
        directly and yields None on ResourceNotFoundError; the previous
        ``shard.get_blob_client(...)`` call is not part of the shard's
        public surface.
        """
        blob_path = getattr(item, "blob_path", None)
        if not blob_path:
            return None
        try:
            shard = await self._source_shard(item)
            container = azure_storage_manager.get_container_name(
                str(self.tenant_id), "files",
            )
            return await shard.download_blob(container, blob_path)
        except Exception as exc:
            print(f"[{self.worker_id}] [ONEDRIVE-RESTORE] blob read "
                  f"{blob_path} failed: {type(exc).__name__}: {exc}", flush=True)
            return None

    async def _iter_blob_stream(
        self, item: SnapshotItem, chunk_size: int = 8 * 1024 * 1024,
    ):
        """Async-iterate blob bytes from the recorded storage backend
        (SeaweedFS or Azure Blob via the facade) in bounded chunks.
        Used by the streaming large-file restore path so a 100 GB
        file never materialises in worker RAM.
        """
        blob_path = getattr(item, "blob_path", None)
        if not blob_path:
            return
        shard = await self._source_shard(item)
        container = azure_storage_manager.get_container_name(
            str(self.tenant_id), "files",
        )
        async for chunk in shard.download_blob_stream(
            container, blob_path, chunk_size=chunk_size,
        ):
            if chunk:
                yield chunk

    async def upload_one(self, item: SnapshotItem) -> ItemOutcome:
        """Upload one SnapshotItem to the target drive.

        Three size regimes:
          * < 4 MiB — Graph simple PUT, fully buffered (Graph requires)
          * 4 MiB ≤ size ≤ STREAMING_THRESHOLD — uploadSession w/
            buffered bytes (backwards-compatible)
          * > STREAMING_THRESHOLD — uploadSession fed directly by
            the backend's download_stream, so a 100 GB restore
            never materialises 100 GB in worker RAM.
        """
        name = getattr(item, "name", None) or getattr(item, "external_id", "item")
        size = int(getattr(item, "content_size", 0) or 0)

        drive_path, conflict = self.resolve_drive_path(
            item, self.mode, self.separate_folder_root,
        )

        metadata = getattr(item, "extra_data", None) or {}
        if self.mode == Mode.SEPARATE_FOLDER and job_resumed():
            at = await self._listed_at(drive_path)
            if at and self._is_copy_of(at, item, size):
                # Re-run after a worker restart: the first run put this file there ("rename" would add "name 1"),
                # but may have been killed before it set the dates.
                return ItemOutcome(item_id=str(getattr(item, "id", "")), external_id=getattr(item, "external_id", ""),
                                   name=name, outcome="created",
                                   reason=await restore_file_times(self.graph, self.target_user_id, at, metadata))
            if not at and size >= SMALL_FILE_MAX_BYTES and await self._nothing_at(drive_path, item):
                # The first run may have been killed inside this upload. Microsoft keeps the name for the unfinished
                # session without listing a file, and "rename" would make "name 1".
                conflict = "replace"

        streaming_threshold = getattr(
            settings, "ONEDRIVE_RESTORE_STREAMING_THRESHOLD_BYTES",
            64 * 1024 * 1024,
        )
        streaming_eligible = size > streaming_threshold

        body: Optional[bytes] = None
        if not streaming_eligible:
            body = await self._read_blob_bytes(item)
            if body is None:
                return ItemOutcome(
                    item_id=str(getattr(item, "id", "")),
                    external_id=getattr(item, "external_id", ""),
                    name=name, outcome="skipped", reason="blob_missing",
                )

        try:
            if body is not None:
                verify_drive_bytes(item, body, getattr(item, "content_size", None))
            if streaming_eligible:
                created = await self.graph.upload_large_file_stream_to_drive(
                    drive_id=self.target_user_id,
                    drive_path=drive_path,
                    byte_iter=verified_drive_stream(item, self._iter_blob_stream(
                        item, chunk_size=settings.ONEDRIVE_RESTORE_CHUNK_BYTES,
                    ), size),
                    total_size=size,
                    chunk_size=settings.ONEDRIVE_RESTORE_CHUNK_BYTES,
                    conflict_behavior=conflict,
                    file_system_info=captured_times(metadata),
                )
            elif size < SMALL_FILE_MAX_BYTES:
                created = await self.graph.upload_small_file_to_drive(
                    drive_id=self.target_user_id,
                    drive_path=drive_path,
                    body=body,
                    conflict_behavior=conflict,
                )
            else:
                created = await self.graph.upload_large_file_to_drive(
                    drive_id=self.target_user_id,
                    drive_path=drive_path,
                    body=body,
                    total_size=len(body),
                    chunk_size=settings.ONEDRIVE_RESTORE_CHUNK_BYTES,
                    conflict_behavior=conflict,
                    file_system_info=captured_times(metadata),
                )
        except Exception as exc:
            if is_throttle_failure(exc):
                raise   # Graph did not write the file: the caller runs it again later
            return ItemOutcome(
                provider_error=provider_error.note(exc, "restore_file", item=getattr(item, "id", None)),
                item_id=str(getattr(item, "id", "")),
                external_id=getattr(item, "external_id", ""),
                name=name, outcome="failed",
                reason=f"{type(exc).__name__}: {exc}",
            )

        dates_lost = await restore_file_times(self.graph, self.target_user_id, created, metadata)

        outcome_label = "overwritten" if self.mode == Mode.OVERWRITE else (
            "renamed" if (created or {}).get("name") != name else "created"
        )
        bytes_moved = len(body) if body is not None else size
        return ItemOutcome(
            item_id=str(getattr(item, "id", "")),
            external_id=getattr(item, "external_id", ""),
            name=name, outcome=outcome_label, size_bytes=bytes_moved, reason=dates_lost,
        )

    async def _listed_at(self, drive_path: str) -> Optional[Dict[str, Any]]:
        """The file at ``drive_path``, None when the folder has none of that name. One listing per target folder, shared by
        the concurrent uploads into it."""
        folder, _, leaf = drive_path.rpartition("/")
        if folder not in self._target_files:
            self._target_files[folder] = asyncio.create_task(retry_throttled(
                lambda: self.graph.list_drive_folder_files(self.target_user_id, folder)))
        try:
            return (await self._target_files[folder]).get(leaf.lower())
        except Exception as exc:
            # An unavailable listing is not evidence of absence. A new
            # upload using conflictBehavior=rename could create duplicates.
            raise RuntimeError("Could not verify previously restored files") from exc

    async def _nothing_at(self, drive_path: str, item: Any) -> bool:
        """No file is at ``drive_path`` this minute (the job's listing can be hours old, and a user saves there too), and no
        other file of this run is on its way there: a file deleted and made again is two files of the backup with one path."""
        if self._replaces.setdefault(drive_path.lower(), item.id) != item.id:
            return False
        folder, _, leaf = drive_path.rpartition("/")
        try:
            return not await self.graph.list_drive_folder_files(self.target_user_id, folder, leaf)
        except Exception:
            return False

    @staticmethod
    def _is_copy_of(at: Dict[str, Any], item: Any, size: int) -> bool:
        """Same size, and same quickXorHash when both sides have one."""
        if int(at.get("size") or 0) != size:
            return False
        want = (getattr(item, "extra_data", None) or {}).get("quickxor")
        got = ((at.get("file") or {}).get("hashes") or {}).get("quickXorHash")
        return not (want and got and want != got)

    # ---------- orchestrator ----------

    async def run(self, items: List[SnapshotItem]) -> Dict[str, Any]:
        """Bounded producer/consumer over the item list.

        Queue size caps memory pressure when feeding a 1M-item restore
        through; consumer pool caps Graph parallelism per worker; a
        separate per-target-user semaphore caps parallelism against any
        single drive so 5k simultaneous restores don't 429 one user's
        drive with hundreds of concurrent writes.
        """
        per_user_sem = asyncio.Semaphore(settings.ONEDRIVE_RESTORE_PER_TARGET_USER_CAP)
        outcomes: List[ItemOutcome] = []
        passes = ThrottlePasses(items)
        async with aclosing(passes.each_pass()) as batches:
            async for batch in batches:
                await self._run_pass(batch, per_user_sem, outcomes, passes)
        outcomes += [self._failed_outcome(it, "job cancelled before its retry") for it in passes.left]
        return self._summarise(outcomes)

    @staticmethod
    def _failed_outcome(it, reason, error=None) -> ItemOutcome:
        return ItemOutcome(item_id=str(getattr(it, "id", "")), external_id=getattr(it, "external_id", ""),
                           name=getattr(it, "name", None) or getattr(it, "external_id", "item"),
                           outcome="failed", reason=reason, provider_error=error)

    async def _run_pass(self, items, per_user_sem, outcomes, passes) -> None:
        """One pass over ``items``. A throttled upload (429 / limiter hold: Graph wrote nothing)
        is parked for the next pass; on the last pass it is recorded failed."""
        queue: asyncio.Queue = asyncio.Queue(maxsize=2048)

        num_consumers = max(1, min(settings.ONEDRIVE_RESTORE_CONCURRENCY, 64))

        async def producer():
            for it in items:
                await queue.put(it)
            for _ in range(num_consumers):
                await queue.put(None)

        async def consumer():
            while (it := await queue.get()) is not None:
                try:
                    async with per_user_sem:
                        outcome = await self.upload_one(it)
                except Exception as exc:
                    if passes.retry_later(it, exc):
                        continue
                    outcome = self._failed_outcome(it, f"{type(exc).__name__}: {exc}",
                                                   provider_error.note(exc, "restore_file", item=getattr(it, "id", None)))
                outcomes.append(outcome)
                item_done()

        # Redelivery may start immediately after cancellation. Do not leave
        # producers or uploads running against the same destination.
        tasks = [asyncio.create_task(producer())]
        tasks.extend(asyncio.create_task(consumer()) for _ in range(num_consumers))
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    def _summarise(self, outcomes: List[ItemOutcome]) -> Dict[str, Any]:
        summary: Dict[str, Any] = {
            "created": 0, "overwritten": 0, "renamed": 0,
            "skipped": 0, "failed": 0, "bytes": 0,
        }
        for o in outcomes:
            summary[o.outcome] = summary.get(o.outcome, 0) + 1
            summary["bytes"] += int(o.size_bytes or 0)
            if o.outcome in ("failed", "skipped"):
                item_failed(o.item_id, o.external_id, o.name, o.reason, error=o.provider_error)
            elif o.reason:   # the file is there without its dates: restored AND failed, like a mail without its dates
                summary["failed"] += 1
                item_failed(o.item_id, o.external_id, o.name, o.reason)
        summary["items"] = [o.__dict__ for o in outcomes]
        print(
            f"[{self.worker_id}] [ONEDRIVE-RESTORE] summary: "
            f"created={summary['created']} overwritten={summary['overwritten']} "
            f"renamed={summary['renamed']} skipped={summary['skipped']} "
            f"failed={summary['failed']} bytes={summary['bytes']}",
            flush=True,
        )
        return summary
