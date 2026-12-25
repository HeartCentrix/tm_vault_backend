"""Mail export (MBOX + EML) — streaming, blob-to-blob pipeline.

See docs/superpowers/specs/2026-04-19-mbox-mail-export-design.md for design.
Entry point is MailExportOrchestrator.run(); FolderExportTask implements the
per-folder streaming writer.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import os
import sys
import tempfile
import uuid
import zipfile
from contextlib import ExitStack, aclosing
from dataclasses import dataclass, field
from datetime import timezone
from typing import Any, Callable, List, Optional

# Import shared utilities. The restore-worker runtime mounts /app/shared, so
# `from shared.X import ...` works in prod. Tests import via shim that preloads
# the module; we also allow repo-root imports when PYTHONPATH=.
_HERE = os.path.dirname(__file__)
_SHARED = os.path.abspath(os.path.join(_HERE, "..", "..", "shared"))
if os.path.isdir(_SHARED) and _SHARED not in sys.path:
    sys.path.insert(0, os.path.dirname(_SHARED))  # parent so `import shared.X` works

from shared.mime_builder import _parse_date, build_eml, build_eml_streaming  # noqa: E402
from shared.restore_passes import item_done, item_failed  # noqa: E402
from shared.mbox_writer import iter_mbox_message  # noqa: E402
from shared.file_path_sanitize import sanitize_arcname  # noqa: E402

# Reserved chars forbidden in Windows path components, reused for arcname confinement.
_ARCNAME_RESERVED = '<>:"/\\|?*'


def _confine_arcname(raw: str) -> str:
    """Confine an attacker-influenced ZIP arcname: drop ``..``/``.``/empty
    segments and reserved chars so no traversal or absolute path survives."""
    return sanitize_arcname(raw, max_len=4096, replace_chars=_ARCNAME_RESERVED)


@dataclass
class FolderExportResult:
    folder_name: str
    # Only standalone and legacy callers collect finished members.
    produced_blobs: List[str] = field(default_factory=list)
    produced_inline_members: List[tuple] = field(default_factory=list)
    exported_count: int = 0
    failed_items: List[dict] = field(default_factory=list)


class FolderExportTask:
    """Prepare bounded batches concurrently and emit members in source order."""

    def __init__(
        self,
        *,
        folder_name: str,
        items: List[Any],
        shard,
        source_container: str,
        dest_container: str,
        dest_blob_prefix: str,
        split_bytes: int,
        block_size: int,
        fetch_batch_size: int,
        queue_maxsize: int,
        format: str,
        include_attachments: bool,
        manifest,
        mbox_inline_limit_bytes: int = 100 * 1024 * 1024,
    ):
        self.folder_name = folder_name
        self.items = items
        self.shard = shard
        self.source_container = source_container
        self.dest_container = dest_container
        self.dest_blob_prefix = dest_blob_prefix
        self.split_bytes = split_bytes
        self.block_size = block_size
        self.fetch_batch_size = fetch_batch_size
        self.queue_maxsize = queue_maxsize
        self.format = format.upper()
        self.include_attachments = include_attachments
        self.manifest = manifest
        self.mbox_inline_limit_bytes = mbox_inline_limit_bytes

    async def run(self) -> FolderExportResult:
        """Materialize a standalone folder for callers needing byte pairs.
        Full jobs consume iter_members directly with backpressure from storage.
        """
        result = FolderExportResult(folder_name=self.folder_name)
        async with aclosing(self.iter_members(result)) as members:
            async for name, stream in members:
                result.produced_inline_members.append((name, b"".join([b async for b in stream])))
        return result

    async def _fetch_message(self, item) -> Optional[dict]:
        from mail_fetch import fetch_message
        return await fetch_message(item, self.shard, self.source_container)

    async def _build_eml_for_item(self, item, *, output=None, left_out=None):
        msg_json = await self._fetch_message(item)
        if msg_json is None:
            raise FileNotFoundError("message body unavailable")
        rich = getattr(item, "_email_attachment_items", None) or []
        covered = {getattr(att, "blob_path", None) for att in rich}
        paths = [p for p in (getattr(item, "attachment_blob_paths", None) or []) if p not in covered]
        from mail_fetch import _normalize_containers, _row_containers, gather_attachments, gather_item_attachments
        containers = _normalize_containers(self.source_container, _row_containers(item))
        attachments = await gather_attachments(paths, self.shard, containers, self.include_attachments)
        attachments.extend(await gather_item_attachments(rich, self.shard, containers, self.include_attachments, left_out))
        if not attachments:
            return msg_json, build_eml(msg_json, attachments=[])
        # The ZIP entry cannot be rolled back once its first byte is sent.
        # Finish each MIME message in a private spool before publishing it.
        if output is None:
            import io
            output = io.BytesIO()
            async for chunk in build_eml_streaming(msg_json, attachments):
                output.write(chunk)
            return msg_json, output.getvalue()
        async for chunk in build_eml_streaming(msg_json, attachments):
            output.write(chunk)
        return msg_json, None

    def _record_export(self, result, item, size_bytes, left_out=()):
        """``left_out``: (name, why) of mails inside this one that could not be put into it."""
        from shared.mail_raw import attachments_skipped_at_backup

        result.exported_count += 1
        name = getattr(item, "name", "")
        fields = dict(item_id=item.external_id, name=name, folder=self.folder_name, size_bytes=size_bytes)
        rows = getattr(item, "_email_attachment_items", None) or []
        unresolved = any(
            not getattr(att, "blob_path", None) and (getattr(att, "extra_data", None) or {}).get("inline_b64") is None
            and "referenceattachment" not in str((getattr(att, "extra_data", None) or {}).get("attachment_kind")).lower()
            for att in rows
        )
        skipped = (attachments_skipped_at_backup(item) and not rows
                   and not getattr(item, "attachment_blob_paths", None))
        if left_out:
            reason = "left out: " + ", ".join(f"{att} ({why})" for att, why in left_out)
            result.failed_items.append({"id": item.external_id, "name": name, "error": reason})
            item_failed(getattr(item, "id", item.external_id), item.external_id, name, reason, cause="stored_file_damaged")
            if self.manifest:
                self.manifest.record_partial(**fields, error=reason)
        elif self.manifest:   # an attachment the backup never had is no failure of this export: it is said (manual_actions)
            self.manifest.record_success(**fields, note="attachments_skipped_at_backup"
                                         if self.include_attachments and (skipped or unresolved) else None)

    async def _messages(self, result):
        async def prepare(item, spool):
            left_out = []
            try:
                msg, data = await self._build_eml_for_item(item, output=spool, left_out=left_out)
                if data is not None:
                    spool.write(data)
                sender = ((msg.get("from") or msg.get("sender") or {}).get("emailAddress") or {})
                sent = _parse_date(msg.get("sentDateTime")) or _parse_date(msg.get("receivedDateTime"))
                if sent and not sent.tzinfo:
                    sent = sent.replace(tzinfo=timezone.utc)
                return (sender.get("address") or "unknown@unknown", int(sent.timestamp()) if sent else 0), left_out
            except Exception as exc:
                return exc
            finally:
                item_done()

        step = max(1, min(self.fetch_batch_size, self.queue_maxsize))
        limit = max(1, min(self.mbox_inline_limit_bytes, 1024 * 1024))
        for start in range(0, len(self.items), step):
            batch = self.items[start:start + step]
            with ExitStack() as stack:
                files = [stack.enter_context(tempfile.SpooledTemporaryFile(max_size=limit)) for _ in batch]
                async with asyncio.TaskGroup() as tasks:
                    prepared = [tasks.create_task(prepare(it, f)) for it, f in zip(batch, files)]
                for item, spool, task in zip(batch, files, prepared):
                    info = task.result()
                    if isinstance(info, Exception):
                        error = f"{type(info).__name__}: {info}"
                        name = getattr(item, "name", "")
                        result.failed_items.append({"id": item.external_id, "name": name, "error": error})
                        item_failed(getattr(item, "id", item.external_id), item.external_id, name, error, cause="stored_file_damaged")
                        if self.manifest:
                            self.manifest.record_failure(item_id=item.external_id, name=name,
                                                         folder=self.folder_name, error=error)
                        continue
                    info, left_out = info
                    self._record_export(result, item, spool.tell(), left_out)
                    spool.seek(0)
                    yield item, spool, info

    async def _eml_bytes(self, spool):
        while chunk := spool.read(self.block_size):
            yield chunk

    async def _mbox_bytes(self, first, messages):
        size = 0
        current = first
        while current is not None:
            _, spool, (sender, timestamp) = current
            for chunk in iter_mbox_message(spool, sender_addr=sender, sent_at_epoch=timestamp):
                size += len(chunk)
                yield chunk
            if self.split_bytes > 0 and size >= self.split_bytes:
                break
            current = await anext(messages, None)

    async def iter_members(self, result):
        """The caller drains each member before requesting the next one."""
        if self.format not in {"EML", "MBOX"}:
            raise ValueError(f"Unknown format: {self.format}")
        part = 0
        async with aclosing(self._messages(result)) as messages:
            async for current in messages:
                item, spool, _ = current
                if self.format == "EML":
                    raw = getattr(item, "name", None) or item.external_id
                    name = "".join(c if c.isalnum() or c in "-._" else "_" for c in raw)
                    ident = item.external_id.replace("/", "_").replace("\\", "_")
                    yield _confine_arcname(f"{self.folder_name}/{name}-{ident}.eml"), self._eml_bytes(spool)
                else:
                    part += 1
                    suffix = f".{part:02d}" if part > 1 else ""
                    yield f"{self.folder_name}{suffix}.mbox", self._mbox_bytes(current, messages)


try:
    from shared.export_manifest import ExportManifestBuilder  # type: ignore
except ImportError:  # pragma: no cover
    ExportManifestBuilder = None  # type: ignore


class _ZipBuffer:
    """Write-only sink. ZipFile emits data descriptors without seeking."""

    def __init__(self, size):
        self.size = size
        self.data = bytearray()

    def write(self, data):
        self.data.extend(data)
        return len(data)

    def flush(self):
        pass

    def drain(self, final=False):
        offset = 0
        while len(self.data) - offset >= self.size or (final and offset < len(self.data)):
            yield bytes(memoryview(self.data)[offset:offset + self.size])
            offset += self.size
        if offset:
            del self.data[:offset]


async def _member_bytes(member, default_shard, block_size):
    if len(member) == 2 and hasattr(member[1], "__aiter__"):
        async with aclosing(member[1]) as chunks:
            async for chunk in chunks:
                for i in range(0, len(chunk), block_size):
                    yield memoryview(chunk)[i:i + block_size]
        return
    if len(member) == 2 or (len(member) == 3 and member[1] == "inline"
                             and isinstance(member[2], (bytes, bytearray, memoryview))):
        data = memoryview(member[-1])
        for i in range(0, len(data), block_size):
            yield data[i:i + block_size]
        return

    container, path = member[1:3]
    shard = member[3] if len(member) >= 4 else default_shard
    expected_size = member[4] if len(member) == 5 else None
    source = shard.download_blob_stream(container, path, chunk_size=block_size)
    received = 0
    try:
        async for chunk in source:
            if chunk:
                received += len(chunk)
                data = memoryview(chunk)
                for i in range(0, len(data), block_size):
                    yield data[i:i + block_size]
    finally:
        if hasattr(source, "aclose"):
            await source.aclose()
    if expected_size is not None and received != expected_size:
        raise IOError(f"ZIP source size mismatch for {member[0]}: expected {expected_size}, got {received}")
    # Some backends end an iterator normally on 404. Confirm an empty
    # object exists before recording a successful zero-byte download.
    if not received:
        properties = await shard.head_blob(container, path)
        if properties is None:
            raise FileNotFoundError(f"Missing ZIP source for {member[0]}")
        if properties.get("size") != 0:
            # An authenticated envelope for an empty plaintext file has
            # a nonzero stored size. Its reader already verified the stream.
            encrypted = getattr(shard, "head_is_encrypted", None)
            if encrypted is None or not await encrypted(container, path):
                raise IOError(f"Empty stream for nonempty ZIP source {member[0]}")


async def _iter_members(members):
    if hasattr(members, "__aiter__"):
        async for member in members:
            yield member
    else:
        for member in members:
            yield member


async def _zip_chunks(members, source, manifest, block_size):
    # ZipFile retains central-directory metadata per entry. Payloads are
    # pulled on demand, including when one inline member exceeds a block.
    sink = _ZipBuffer(block_size)
    used = {"_manifest.json"}
    suffixes = {}
    with zipfile.ZipFile(sink, "w", compression=zipfile.ZIP_STORED, allowZip64=True) as archive:
        async for member in _iter_members(members):
            if len(member) == 2 and callable(member[1]):   # built only when its turn comes (a group post)
                content = member[1]()
                if inspect.isawaitable(content):   # checked first: an entry cannot be taken back once it is open
                    content = await content
                    if content is None:
                        continue   # left out, and named by who checked it
                member = member[0], content
            name = _confine_arcname(member[0].replace("\x00", "_"))
            if not name or ".." in name.split("/") or name.startswith("/"):
                raise ValueError("Invalid ZIP member name")
            base = name.casefold()
            stem, ext = os.path.splitext(name)
            while name.casefold() in used:
                index = suffixes.get(base, 1) + 1
                suffixes[base] = index
                name = f"{stem}~{index}{ext}"
            used.add(name.casefold())

            # A blob's final size is unknown until its last chunk arrives.
            with archive.open(name, "w", force_zip64=True) as entry:
                async with aclosing(_member_bytes(member, source, block_size)) as chunks:
                    async for chunk in chunks:
                        entry.write(chunk)
                        for block in sink.drain():
                            yield block
            for block in sink.drain():
                yield block

        with archive.open("_MANIFEST.json", "w", force_zip64=True) as entry:
            data = memoryview(manifest() if callable(manifest) else manifest)
            for i in range(0, len(data), block_size):
                entry.write(data[i:i + block_size])
                for block in sink.drain():
                    yield block
    for block in sink.drain(final=True):
        yield block


async def stream_zip_to_block_blob(
    *,
    dest_shard,
    dest_container: str,
    dest_blob_path: str,
    members,
    member_source_shard,
    manifest_bytes: bytes | Callable[[], bytes],
    block_size: int,
) -> None:
    """Stream ZIP64 to staged blocks or multipart storage.

    `members` yields tuples, sync or async; each is taken when the one before it is written, so the list of
    a whole mailbox's files need not be in memory. Members are (name, bytes or async stream), (name, function
    returning an async stream, called when its turn comes; or an async function returning it, bytes, or None to
    leave the member out), (name, "inline", bytes), or (name, container, path[, source_shard[, plaintext_size]]).
    ``manifest_bytes`` may be a function: it is called last and sees the outcome.
    """
    if block_size <= 0:
        raise ValueError("ZIP block_size must be positive")
    kind = (getattr(dest_shard, "kind", None)
            or getattr(getattr(dest_shard, "_store", None), "kind", None))
    metadata = {"streamed": "true"}
    async with aclosing(_zip_chunks(members, member_source_shard, manifest_bytes, block_size)) as stream:
        if kind == "azure_blob":
            # Two attempts may stage concurrently under the same job path.
            prefix = uuid.uuid4().hex[:10]
            block_ids = []
            async for block in stream:
                bid = f"{prefix}{len(block_ids):06x}"
                await dest_shard.stage_block(dest_container, dest_blob_path, bid, block)
                block_ids.append(bid)
            await dest_shard.commit_block_list_manual(
                dest_container, dest_blob_path, block_ids, metadata=metadata,
            )
        else:
            consumed = False

            async def tracked():
                nonlocal consumed
                async for chunk in stream:
                    yield chunk
                consumed = True

            async with aclosing(tracked()) as upload:
                res = await dest_shard.upload_blob_stream(
                    dest_container, dest_blob_path, upload, 0, metadata=metadata,
                )
            if not res.get("success"):
                raise RuntimeError(f"zip upload failed for {dest_blob_path}: {res.get('error')}")
            if not consumed:
                raise RuntimeError("incomplete ZIP upload: storage stopped reading early")


class MailExportOrchestrator:
    """Stream folders from their original shards into one ZIP.
    Select the destination by estimated source bytes and serialize the
    manifest after the last member has been consumed.
    """

    def __init__(
        self,
        *,
        job_id: str,
        snapshot_ids: List[str],
        items: List[Any],
        shard=None,                     # legacy — single shard
        shard_manager=None,             # NEW — preferred, per-item resolution
        source_container: str,
        dest_container: str,
        parallelism: int,
        split_bytes: int,
        block_size: int,
        fetch_batch_size: int,
        queue_maxsize: int,
        format: str,
        include_attachments: bool,
        manifest: Optional["ExportManifestBuilder"] = None,
        checkpoint: Optional[dict] = None,
        persist_checkpoint=None,  # legacy signature, old inline checkpoints are replayed
        extra_members=None,
        mbox_inline_limit_bytes: int = 100 * 1024 * 1024,
    ):
        if shard_manager is None and shard is None:
            raise ValueError("pass either shard_manager (preferred) or shard (legacy)")
        self.shard_manager = shard_manager
        self.shard = shard
        self.job_id = job_id
        self.snapshot_ids = snapshot_ids
        self.items = items
        self.source_container = source_container
        self.dest_container = dest_container
        self.parallelism = max(1, parallelism)
        self.split_bytes = split_bytes
        self.block_size = block_size
        self.fetch_batch_size = fetch_batch_size
        self.queue_maxsize = queue_maxsize
        self.format = format.upper()
        self.include_attachments = include_attachments
        self.mbox_inline_limit_bytes = mbox_inline_limit_bytes
        self.manifest = manifest or (
            ExportManifestBuilder(job_id=job_id, snapshot_ids=snapshot_ids)
            if ExportManifestBuilder
            else None
        )
        self.checkpoint = dict(checkpoint or {"completed_folders": [], "produced_blobs": {}})
        self.extra_members = extra_members

    def preflight(self) -> List[str]:
        """M5 — warn if total export size is pathologically large."""
        warnings: List[str] = []
        total = sum(getattr(it, "content_size", 0) or 0 for it in self.items)
        threshold = 100 * 1024 * 1024 * 1024  # 100 GB
        if self.include_attachments and total > threshold:
            warnings.append(
                f"large export: {total // (1024 ** 3)} GB with attachments on "
                f"({len(self.items)} items) — may take 15+ min and peak memory ~800 MB"
            )
        return warnings

    async def run(self) -> dict:
        print(f"[MailExportOrchestrator] ENTER job={self.job_id} items={len(self.items)} fmt={self.format}", flush=True)
        # M5 preflight
        for w in self.preflight():
            print(f"[MailExportOrchestrator] {w}", flush=True)

        # M6 memory monitor — soft-kill before Docker OOM mid-commit.
        from shared.memory_monitor import MemoryMonitor
        from shared.config import settings as _s

        breached = asyncio.Event()

        async def _on_breach():
            breached.set()

        # 4 GB Docker limit from compose M4. soft_limit_pct and grace from config.
        monitor = MemoryMonitor(
            limit_bytes=4 * 1024 * 1024 * 1024,
            soft_limit_pct=_s.EXPORT_MEMORY_SOFT_LIMIT_PCT,
            grace_seconds=_s.EXPORT_MEMORY_KILL_GRACE_SECONDS,
            poll_interval_seconds=5.0,
            on_breach=_on_breach,
        )
        await monitor.start()
        print(f"[MailExportOrchestrator] monitor started job={self.job_id}", flush=True)

        try:
            if self.shard_manager:
                groups = self._partition_by_folder_and_shard()
            else:
                groups = {(fn, 0): items for fn, items in self._partition_by_folder().items()}
            print(f"[MailExportOrchestrator] groups={len(groups)}", flush=True)

            # Old checkpoints name folders, but inline bytes disappear on
            # restart. Replay the selection into a fresh archive on each run.
            self.checkpoint = {"completed_folders": [], "produced_blobs": {}}
            totals = {}
            for (_, index), items in groups.items():
                totals[index] = totals.get(index, 0) + sum(getattr(i, "content_size", 0) or 0 for i in items)
            dest_shard_index = max(totals, key=totals.get, default=0)

            def shard_for(index):
                return self.shard_manager.get_shard_by_index(index) if self.shard_manager else self.shard

            results = []

            async def members():
                for (folder, index), items in groups.items():
                    task = FolderExportTask(
                        folder_name=folder, items=items, shard=shard_for(index),
                        source_container=self.source_container, dest_container=self.dest_container,
                        dest_blob_prefix=f"{self.job_id}/shard-{index}/{folder}",
                        split_bytes=self.split_bytes, block_size=self.block_size,
                        fetch_batch_size=min(self.parallelism, self.fetch_batch_size),
                        queue_maxsize=self.queue_maxsize, format=self.format,
                        include_attachments=self.include_attachments, manifest=self.manifest,
                        mbox_inline_limit_bytes=self.mbox_inline_limit_bytes,
                    )
                    result = FolderExportResult(folder_name=folder)
                    results.append(result)
                    async with aclosing(task.iter_members(result)) as folder_members:
                        async for member in folder_members:
                            yield member
                if self.extra_members:
                    async with aclosing(self.extra_members(self.manifest)) as extra:
                        async for member in extra:
                            yield member

            manifest_data = None

            def finish_manifest():
                nonlocal manifest_data
                manifest_data = self.manifest.to_json() if self.manifest else b"{}"
                return manifest_data

            zip_blob_path = f"{self.job_id}/export_{uuid.uuid4().hex}.zip"
            destination = shard_for(dest_shard_index)
            if hasattr(destination, "ensure_container"):
                await destination.ensure_container(self.dest_container)
            async with aclosing(members()) as stream:
                await stream_zip_to_block_blob(
                    dest_shard=destination, dest_container=self.dest_container,
                    dest_blob_path=zip_blob_path, members=stream, member_source_shard=None,
                    manifest_bytes=finish_manifest,
                    block_size=self.block_size,
                )
            failures = self.manifest.failed_count if self.manifest else sum(len(fr.failed_items) for fr in results)
            status = "COMPLETED_WITH_ERRORS" if failures else "COMPLETED"
            if breached.is_set():
                status = "COMPLETED_WITH_ERRORS"
                print("[MailExportOrchestrator] M6 breach — export finalized under pressure")

            return {
                "blob_path": zip_blob_path,
                "dest_shard_index": dest_shard_index,
                "exported_count": self.manifest.exported_count if self.manifest else sum(fr.exported_count for fr in results),
                "failed_count": failures,
                "messages_with_skipped_attachments": self.manifest.noted_count if self.manifest else 0,
                "folder_count": len(groups),
                "status": status,
                "manifest": json.loads(manifest_data) if self.manifest else None,
                "checkpoint": dict(self.checkpoint),
            }
        finally:
            await monitor.stop()

    def _partition_by_folder(self) -> dict:
        from collections import defaultdict

        out: dict = defaultdict(list)
        for it in self.items:
            folder = _confine_arcname((getattr(it, "folder_path", None) or "Inbox").strip("/")) or "Inbox"
            out[folder].append(it)
        return dict(out)

    def _partition_by_folder_and_shard(self) -> dict:
        """Group items by (folder_name, shard_index). Used when shard_manager
        is set so each FolderExportTask runs on the shard that owns its data."""
        from collections import defaultdict

        out: dict = defaultdict(list)
        for it in self.items:
            folder = _confine_arcname((getattr(it, "folder_path", None) or "Inbox").strip("/")) or "Inbox"
            shard_index = getattr(it, "shard_index", 0) if self.shard_manager else 0
            out[(folder, shard_index)].append(it)
        return dict(out)

    async def _assemble_zip_multi_shard(self, *, dest_shard, zip_blob_path, per_group, dest_shard_index):
        """Read each folder from its original shard into the destination ZIP."""
        members = []
        cleanup = []
        for index, shard, result in per_group:
            members.extend(result.produced_inline_members)
            for path in result.produced_blobs:
                arc = path.removeprefix(f"{self.job_id}/").removeprefix(f"shard-{index}/")
                members.append((arc, self.dest_container, path, shard))
                cleanup.append((shard, path))

        await stream_zip_to_block_blob(
            dest_shard=dest_shard,
            dest_container=self.dest_container,
            dest_blob_path=zip_blob_path,
            members=members,
            member_source_shard=dest_shard,
            manifest_bytes=self.manifest.to_json() if self.manifest else b"{}",
            block_size=self.block_size,
        )
        # Discard intermediates only after committing the full archive.
        for shard, path in cleanup:
            try:
                await shard.delete_blob(self.dest_container, path)
            except Exception:
                pass

    async def _run_one_folder(
        self,
        sem: asyncio.Semaphore,
        folder_name: str,
        folder_items: List[Any],
    ) -> FolderExportResult:
        async with sem:
            task = FolderExportTask(
                folder_name=folder_name,
                items=folder_items,
                shard=self.shard,
                source_container=self.source_container,
                dest_container=self.dest_container,
                dest_blob_prefix=f"{self.job_id}/{folder_name}",
                split_bytes=self.split_bytes,
                block_size=self.block_size,
                fetch_batch_size=self.fetch_batch_size,
                queue_maxsize=self.queue_maxsize,
                format=self.format,
                include_attachments=self.include_attachments,
                manifest=self.manifest,
            )
            return await task.run()

    async def _assemble_zip(
        self, zip_blob_path: str, folder_results: List[FolderExportResult]
    ):
        await self._assemble_zip_multi_shard(
            dest_shard=self.shard, zip_blob_path=zip_blob_path,
            per_group=[(0, self.shard, fr) for fr in folder_results],
            dest_shard_index=0,
        )
