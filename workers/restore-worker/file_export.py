"""OneDrive / SharePoint file export pipeline.

Mirrors the mail-v2 pattern — thin orchestrator + per-folder task — but with
file-specific behaviour: blob-path ZIP members (no EML build), folder-tree
arcname mirroring, single-file raw-stream shortcut, Windows-safe path
sanitization.

See docs/superpowers/specs/2026-04-19-onedrive-export-and-backup-uncap-design.md.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from contextlib import aclosing
from dataclasses import dataclass, field
from functools import partial
from typing import Any, List, Optional

_HERE = os.path.dirname(__file__)
_SHARED = os.path.abspath(os.path.join(_HERE, "..", "..", "shared"))
if os.path.isdir(_SHARED) and _SHARED not in sys.path:
    sys.path.insert(0, os.path.dirname(_SHARED))

from shared.file_path_sanitize import sanitize_arcname, resolve_arcname_collision  # noqa: E402
from shared.restore_passes import item_done, item_failed  # noqa: E402


def _container(item, default: str) -> str:
    """The container the backup wrote the row's object to: group mail and the files of SharePoint lists (site pages,
    themes, web parts) have their own, the rest is among the files."""
    kind = str(getattr(item, "item_type", "") or "")
    workload = "group-mailbox" if kind.startswith("GROUP_MAILBOX_") else "sharepoint" if kind.startswith("SHAREPOINT_") else None
    if workload is None:
        return default
    from shared.azure_storage import azure_storage_manager
    return azure_storage_manager.get_container_name(str(item.tenant_id), workload)


async def _drive_chunks(item, shard, container, path, block_size):
    """Check each captured file before the ZIP can commit its directory."""
    from shared.drive_integrity import verified_drive_stream
    from mail_export import _member_bytes
    async with aclosing(_member_bytes((item.name, container, path), shard, block_size)) as chunks:
        async with aclosing(verified_drive_stream(item, chunks, item.content_size)) as verified:
            async for chunk in verified:
                yield chunk


HELD_BYTES = 32 * 1024 * 1024   # up to here the checked bytes are kept in memory; a larger file is read a second time


async def _checked_file(item, shard, container, path, block_size, left_out):
    """A file's content once all of it has passed the check: a ZIP entry cannot be taken back. None when it is not what
    the backup stored, after ``left_out(why)``. Any other failure (storage down) fails the export, which can be repeated."""
    from shared.crypto.envelope import EnvelopeError
    from shared.crypto.framer import DecryptError
    from shared.drive_integrity import DAMAGED, StoredFileDamaged

    held, why = [] if (item.content_size or 0) <= HELD_BYTES else None, None
    try:
        async with aclosing(_drive_chunks(item, shard, container, path, block_size)) as chunks:
            async for chunk in chunks:
                if held is not None:
                    held.append(bytes(chunk))
    except (StoredFileDamaged, DecryptError, EnvelopeError):
        why = DAMAGED
    except FileNotFoundError:
        why = "missing in the backup storage"
    if why:   # outside the handler: nobody records it as an answer of Microsoft
        return left_out(why)
    return _drive_chunks(item, shard, container, path, block_size) if held is None else b"".join(held)


@dataclass
class FileFolderExportResult:
    folder_name: str
    produced_members: List[tuple] = field(default_factory=list)
    exported_count: int = 0
    failed_items: List[dict] = field(default_factory=list)

    @property
    def failed_count(self) -> int:
        return len(self.failed_items)


class FileFolderExportTask:
    """Per-folder task. Walks items, resolves blob_path, emits member tuples for
    the ZIP stream. Honors missing-blob policy and size/path caps."""

    def __init__(
        self,
        *,
        folder_name: str,
        items: List[Any],
        shard,
        source_container: str,
        dest_container: str,
        missing_policy: str,
        max_file_bytes: int,
        path_max_len: int,
        sanitize_chars: str,
        manifest,
        shard_manager=None,
        block_size=4 * 1024 * 1024,
    ):
        self.folder_name = folder_name
        self.items = items
        self.shard = shard
        self.shard_manager = shard_manager
        self.block_size = block_size
        self.source_container = source_container
        self.dest_container = dest_container
        self.missing_policy = missing_policy
        self.max_file_bytes = max_file_bytes
        self.path_max_len = path_max_len
        self.sanitize_chars = sanitize_chars
        self.manifest = manifest

    async def _resolve_blob_path(self, item, source) -> Optional[str]:
        bp = getattr(item, "blob_path", None)
        if bp:
            return bp
        try:
            snap_id = str(getattr(item, "snapshot_id", "") or "")
            ext_id = getattr(item, "external_id", "") or ""
            async for name in source.list_blobs(_container(item, self.source_container)):
                if snap_id and snap_id in name and name.endswith(f"/{ext_id}"):
                    return name
        except Exception:
            pass
        return None

    def _left_out(self, result, item, name, row, status, why):
        """Found while the ZIP is written: the item, or a part of it, is not in it."""
        result.exported_count -= 1
        result.failed_items.append({"id": item.external_id, "name": name, "folder": self.folder_name, "status": status, "reason": why})
        row.update(status=status, error=why, error_class="StoredFileUnreadable")
        item_failed(getattr(item, "id", item.external_id), item.external_id, name, why, cause="stored_file_damaged")

    def _post_attachments_left_out(self, result, item, name, row, names):
        self._left_out(result, item, name, row, "partial", "attachments not readable: " + ", ".join(names))

    async def run(self) -> FileFolderExportResult:
        print(
            f"[FileFolderExportTask/{self.folder_name}] START items={len(self.items)} policy={self.missing_policy}",
            flush=True,
        )
        result = FileFolderExportResult(folder_name=self.folder_name)
        used_arcnames: set = set()

        for item in self.items:
            item_done()   # job progress: this file is finished (written, skipped or failed)
            ext_id = getattr(item, "external_id", "")
            name = getattr(item, "name", "") or ext_id
            content_size = int(getattr(item, "content_size", 0) or 0)

            if content_size > self.max_file_bytes:
                print(
                    f"[FileFolderExportTask/{self.folder_name}] skip too_large ext_id={ext_id} size={content_size}",
                    flush=True,
                )
                failure = {
                    "id": ext_id, "name": name, "folder": self.folder_name,
                    "status": "skipped", "reason": "too_large",
                    "size_bytes": content_size,
                }
                result.failed_items.append(failure)
                if self.manifest:
                    self.manifest.record_failure(
                        item_id=ext_id, name=name, folder=self.folder_name,
                        error="too_large", error_class="SizeCap",
                    )
                continue

            if getattr(item, "_post_attachments", None) is not None:   # a group post: a mail file
                from group_post_export import post_file
                folder = (getattr(item, "folder_path", None) or self.folder_name or "").strip("/")
                unique = resolve_arcname_collision(
                    sanitize_arcname(f"{folder}/{name}.eml" if folder else f"{name}.eml", max_len=self.path_max_len,
                                     replace_chars=self.sanitize_chars), external_id=ext_id, used=used_arcnames)

                row = self.manifest.record_success(item_id=ext_id, name=name, folder=self.folder_name,
                                                   size_bytes=content_size) if self.manifest else {}
                result.produced_members.append((unique, partial(post_file, item, partial(
                    self._post_attachments_left_out, result, item, name, row))))
                result.exported_count += 1
                continue
            if getattr(item, "item_type", None) == "GROUP_MAILBOX_THREAD":
                name += ".json"   # its posts are in a folder of the thread's name: a file of that name cannot be unpacked
            extra = getattr(item, "extra_data", None) or getattr(item, "metadata", None) or {}
            typed_list_row = (
                getattr(item, "item_type", None) == "SHAREPOINT_LIST_ITEM"
                and isinstance(extra, dict) and extra.get("typed_list_item") is True
            )
            drive_file = getattr(item, "item_type", None) in {"FILE", "ONEDRIVE_FILE", "SHAREPOINT_FILE", "FILE_VERSION"}
            source = self.shard
            if drive_file and self.shard_manager and getattr(item, "backend_id", None):
                # A shard index alone points at the current backend, which
                # can differ from the backend of any file in this folder.
                from shared.azure_storage import with_item_resource
                source = self.shard_manager.get_shard_for_item(await with_item_resource(item))
            # These rows deliberately have no file bytes. Don't search storage for an old pseudo-file.
            blob_path = None if typed_list_row else await self._resolve_blob_path(item, source)
            if not blob_path:
                # No blob_path doesn't always mean "not backed up" — some
                # item types hold their payload directly in
                # metadata.raw with no object-storage side (SharePoint
                # list items, calendar events, contacts, group mailbox
                # posts when stored metadata-only). Before falling into
                # the missing-blob failure path, try to serialise the
                # in-row JSON as an inline ZIP member so mixed
                # selections (files + list items in one folder) produce
                # a complete archive.
                raw_payload = None
                if not drive_file and isinstance(extra, dict):
                    candidate = extra.get("raw")
                    if isinstance(candidate, (dict, list)) and candidate:
                        raw_payload = candidate
                    elif typed_list_row:
                        raw_payload = {"fields": extra.get("fields_raw") or {},
                                       "columns": extra.get("columns") or {}}
                if raw_payload is not None:
                    item_folder = (getattr(item, "folder_path", None) or self.folder_name or "").strip("/")
                    item_name = name or ext_id
                    # Metadata-only items land as .json inside the ZIP
                    # at the same logical path the file would have used.
                    raw_arcname = (
                        f"{item_folder}/{item_name}.json" if item_folder
                        else f"{item_name}.json"
                    )
                    safe = sanitize_arcname(
                        raw_arcname, max_len=self.path_max_len, replace_chars=self.sanitize_chars,
                    )
                    unique = resolve_arcname_collision(safe, external_id=ext_id, used=used_arcnames)
                    try:
                        body = json.dumps(raw_payload, ensure_ascii=False, indent=2).encode("utf-8")
                    except Exception as exc:
                        print(
                            f"[FileFolderExportTask/{self.folder_name}] serialise failed "
                            f"ext_id={ext_id}: {exc}", flush=True,
                        )
                        result.failed_items.append({
                            "id": ext_id, "name": name, "folder": self.folder_name,
                            "status": "skipped", "reason": f"json_serialise: {exc}",
                        })
                        if self.manifest:
                            self.manifest.record_failure(
                                item_id=ext_id, name=name, folder=self.folder_name,
                                error="json_serialise", error_class="SerialiseError",
                            )
                        continue
                    # Inline-bytes member tuple shape accepted by
                    # stream_zip_to_block_blob — no shard fetch.
                    result.produced_members.append((unique, body))
                    result.exported_count += 1
                    if self.manifest:
                        self.manifest.record_success(
                            item_id=ext_id, name=name, folder=self.folder_name,
                            size_bytes=len(body),
                        )
                    continue
                # Truly missing — no blob AND no metadata.raw. Fall
                # through to the legacy not_yet_backed_up handling.
                reason = "not_yet_backed_up"
                print(
                    f"[FileFolderExportTask/{self.folder_name}] blob_path=NULL ext_id={ext_id} policy={self.missing_policy}",
                    flush=True,
                )
                if self.missing_policy == "fail":
                    raise RuntimeError(f"not_yet_backed_up: {ext_id}")
                result.failed_items.append({
                    "id": ext_id, "name": name, "folder": self.folder_name,
                    "status": "skipped", "reason": reason,
                })
                if self.manifest:
                    self.manifest.record_failure(
                        item_id=ext_id, name=name, folder=self.folder_name,
                        error=reason, error_class="MissingBlob",
                    )
                continue

            # Use the item's own folder_path for the arcname — reflects the real
            # location in OneDrive. folder_name is the task's grouping label
            # (same as folder_path for items the orchestrator grouped by path,
            # but we honour item-level path for safety).
            item_folder = (getattr(item, "folder_path", None) or self.folder_name or "").strip("/")
            raw_arcname = f"{item_folder}/{name}" if item_folder else name
            safe = sanitize_arcname(
                raw_arcname, max_len=self.path_max_len, replace_chars=self.sanitize_chars,
            )
            unique = resolve_arcname_collision(safe, external_id=ext_id, used=used_arcnames)

            container = _container(item, self.source_container)
            row = self.manifest.record_success(
                item_id=ext_id, name=name, folder=self.folder_name,
                size_bytes=content_size,
            ) if self.manifest else {}
            if drive_file:
                result.produced_members.append((unique, partial(
                    _checked_file, item, source, container, blob_path, self.block_size,
                    partial(self._left_out, result, item, name, row, "failed"))))
            else:
                result.produced_members.append((unique, container, blob_path))
            result.exported_count += 1

        print(
            f"[FileFolderExportTask/{self.folder_name}] DONE produced={len(result.produced_members)} failed={result.failed_count}",
            flush=True,
        )
        return result


import time as _time

try:
    from shared.export_manifest import ExportManifestBuilder  # type: ignore
except ImportError:  # pragma: no cover
    ExportManifestBuilder = None  # type: ignore

from mail_export import stream_zip_to_block_blob  # reused verbatim from mail-v2.


class FileExportOrchestrator:
    """Thin orchestrator for OneDrive / SharePoint file exports.

    - Single file + ORIGINAL → no ZIP; writes a raw-single Job.result so the
      job-service download endpoint streams the raw blob bytes directly.
    - Multi-file or ZIP format → partition by (folder, shard), per-folder
      tasks emit member tuples, stream_zip_to_block_blob assembles final ZIP.
    """

    def __init__(
        self,
        *,
        job_id: str,
        snapshot_ids: List[str],
        items: List[Any],
        shard_manager,
        source_container: str,
        dest_container: str,
        parallelism: int,
        block_size: int,
        fetch_batch_size: int,
        export_format: str,
        missing_policy: str,
        max_file_bytes: int,
        path_max_len: int,
        sanitize_chars: str,
        manifest: Optional["ExportManifestBuilder"] = None,
        checkpoint: Optional[dict] = None,
        persist_checkpoint=None,
        preserve_tree: bool = False,
    ):
        self.job_id = job_id
        self.snapshot_ids = snapshot_ids
        self.items = items
        self.shard_manager = shard_manager
        self.source_container = source_container
        self.dest_container = dest_container
        self.parallelism = max(1, parallelism)
        self.block_size = block_size
        self.fetch_batch_size = fetch_batch_size
        self.export_format = export_format.upper()
        self.missing_policy = missing_policy
        self.max_file_bytes = max_file_bytes
        self.path_max_len = path_max_len
        self.sanitize_chars = sanitize_chars
        self.manifest = manifest or (
            ExportManifestBuilder(job_id=job_id, snapshot_ids=snapshot_ids)
            if ExportManifestBuilder else None
        )
        self.checkpoint = dict(checkpoint or {"completed_folders": [], "produced_blobs": {}})
        self.persist_checkpoint = persist_checkpoint
        # When true, always produce a ZIP even for a single item, so the
        # folder-tree structure is preserved in the download. Set by the
        # frontend when the user selects via folder-checkbox (where the
        # intent is "download the folder", not "download a lone file").
        self.preserve_tree = preserve_tree

    async def run(self) -> dict:
        print(
            f"[FileExportOrchestrator] ENTER job={self.job_id} items={len(self.items)} fmt={self.export_format}",
            flush=True,
        )

        # ── Single-file ORIGINAL raw-stream shortcut ──
        # Skipped when preserve_tree=true (user selected a folder that
        # happens to contain 1 file — they expect a ZIP with the folder
        # path preserved, not the file alone).
        if (
            self.export_format == "ORIGINAL"
            and len(self.items) == 1
            and getattr(self.items[0], "_post_attachments", None) is None   # a post is built, not stored, as a file
            and getattr(self.items[0], "blob_path", None)
            and not self.preserve_tree
        ):
            return await self._single_raw_stream_result(self.items[0])

        # ── Multi-file ZIP path ──
        return await self._zip_assembly_run()

    async def _single_raw_stream_result(self, item) -> dict:
        print(
            f"[FileExportOrchestrator] raw_single ext_id={getattr(item, 'external_id', '')} blob_path={item.blob_path}",
            flush=True,
        )
        size = int(getattr(item, "content_size", 0) or 0)
        name = getattr(item, "name", "") or getattr(item, "external_id", "")
        content_type = "application/octet-stream"
        extra = getattr(item, "extra_data", None) or {}
        raw = extra.get("raw") or {} if isinstance(extra, dict) else {}
        file_meta = raw.get("file") if isinstance(raw, dict) else None
        if isinstance(file_meta, dict):
            content_type = file_meta.get("mimeType") or content_type

        if self.manifest:
            self.manifest.record_success(
                item_id=getattr(item, "external_id", ""),
                name=name,
                folder=getattr(item, "folder_path", "") or "",
                size_bytes=size,
            )

        return {
            "output_mode": "raw_single",
            "source_container": _container(item, self.source_container),
            "source_blob_path": item.blob_path,
            "original_name": name,
            "content_type": content_type,
            "size_bytes": size,
            "exported_count": 1,
            "failed_count": 0,
            "manifest": json.loads(self.manifest.to_json().decode("utf-8")) if self.manifest else None,
        }

    def _partition_by_folder_and_shard(self) -> dict:
        from collections import defaultdict as _dd
        groups = _dd(list)
        for it in self.items:
            folder = (getattr(it, "folder_path", None) or "").strip("/")
            shard_index = getattr(it, "shard_index", 0) if self.shard_manager else 0
            groups[(folder, shard_index)].append(it)
        return dict(groups)

    async def _zip_assembly_run(self) -> dict:
        groups = self._partition_by_folder_and_shard()
        # Folder tasks only prepare in-memory members. A retry must rebuild
        # every member since there is no persisted partial ZIP to append to.
        self.checkpoint["completed_folders"] = []
        sem = asyncio.Semaphore(self.parallelism)

        async def _run_one(folder_name, shard_index, items):
            shard = self.shard_manager.get_shard_by_index(shard_index)
            async with sem:
                task = FileFolderExportTask(
                    folder_name=folder_name,
                    items=items,
                    shard=shard, shard_manager=self.shard_manager, block_size=self.block_size,
                    source_container=self.source_container,
                    dest_container=self.dest_container,
                    missing_policy=self.missing_policy,
                    max_file_bytes=self.max_file_bytes,
                    path_max_len=self.path_max_len,
                    sanitize_chars=self.sanitize_chars,
                    manifest=self.manifest,
                )
                tr = await task.run()
            cp_folders = list(self.checkpoint.get("completed_folders", []))
            if folder_name not in cp_folders:
                cp_folders.append(folder_name)
            self.checkpoint["completed_folders"] = cp_folders
            return shard_index, shard, tr

        per_group = await asyncio.gather(*(_run_one(fn, si, items) for (fn, si), items in groups.items()))

        dest_shard_index = 0
        dest_shard = self.shard_manager.get_default_shard()
        if per_group:
            dest_shard_index = per_group[0][0]
            dest_shard = per_group[0][1]

        all_members = []
        for _, source, folder_result in per_group:
            for member in folder_result.produced_members:
                all_members.append((*member, source) if len(member) == 3 else member)

        zip_blob_path = f"{self.job_id}/export_{int(_time.time())}.zip"
        print(
            f"[FileExportOrchestrator] assembling ZIP members={len(all_members)} dest_shard={dest_shard_index} path={zip_blob_path}",
            flush=True,
        )
        await stream_zip_to_block_blob(
            dest_shard=dest_shard,
            dest_container=self.dest_container,
            dest_blob_path=zip_blob_path,
            members=all_members,
            member_source_shard=dest_shard,
            manifest_bytes=self.manifest.to_json if self.manifest else b"{}",   # built last: it names what was left out
            block_size=self.block_size,
        )

        exported = sum(fr.exported_count for _, _, fr in per_group)
        failed = sum(fr.failed_count for _, _, fr in per_group)

        return {
            "output_mode": "zip",
            "blob_path": zip_blob_path,
            "dest_shard_index": dest_shard_index,
            "container": self.dest_container,
            "exported_count": exported,
            "failed_count": failed,
            "folder_count": len(groups),
            "manifest": json.loads(self.manifest.to_json().decode("utf-8")) if self.manifest else None,
            "checkpoint": dict(self.checkpoint),
        }
