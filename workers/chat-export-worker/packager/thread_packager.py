"""Stream ZIP — v1 one ZIP per job. Layouts: single_thread | per_message."""
from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from shutil import copyfileobj
from tempfile import SpooledTemporaryFile
from typing import AsyncIterator, Protocol
import io, re, zipfile

from shared.drive_integrity import DAMAGED, StoredFileDamaged
from workers.chat_export_worker.render.normalizer import RenderMessage, AttachmentRef, unavailable_image
from workers.chat_export_worker.render.html_renderer import render_thread_html, render_message_html, render_index_html
from workers.chat_export_worker.render.json_renderer import render_thread_json, render_message_json
from workers.chat_export_worker.render.activity_log import (
    build_activity_text, build_activity_json, build_manifest,
)

# PDF renderer is imported lazily because WeasyPrint needs system deps.
HELD_BYTES = 32 * 1024 * 1024
_STYLES = Path(__file__).resolve().parents[1] / "templates" / "styles.css"


def _safe_name(name: str, fallback: str = "item") -> str:
    s = re.sub(r'[\\/:*?"<>|]+', "_", (name or fallback).strip())
    s = re.sub(r"\s+", " ", s)
    # Leave room for collision suffixes and unavailable-file notices on extraction.
    s = re.sub(r"[\x00-\x1f]", "_", s)
    s = s[:120].encode("utf-8")[:180].decode("utf-8", "ignore").rstrip(". ")
    if re.fullmatch(r"(?:con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\..*)?", s, re.I):
        s = "_" + s
    return s or fallback


def _hosted_archive_key(message_id: str, hosted: dict, *, thread_path: str) -> str:
    """Graph hosted IDs are only unique within their parent message."""
    key = hosted.get("archive_key")
    if key is not None:
        if not isinstance(key, str) or re.fullmatch(r"[0-9a-f]{64}", key) is None:
            raise ValueError("invalid hosted-content archive key")
        return key
    # Legacy descriptors have no qualified key. Hash exact source IDs;
    # sanitizing/concatenating them can collapse distinct Graph IDs.
    from shared.chat_catalogue_identity import qualified_chat_item_key
    return qualified_chat_item_key(thread_path, "CHAT_HOSTED_CONTENT", hosted["hc_id"], message_id)


def _unique_in_dir(name: str, used: set[str]) -> str:
    """Uniquify a sanitised filename within one ZIP directory.

    Two attachments named 'contract.pdf' in the same thread used to become
    two ZIP entries at the identical path — extractors keep only one, and
    both messages' HTML chips then link to whichever file survived, silently
    misrepresenting which document was attached to which message. Comparison
    is case-insensitive because most extraction targets (Windows/macOS) are.
    """
    candidate = name
    n = 2
    while candidate.casefold() in used:
        stem, dot, ext = name.rpartition(".")
        if dot and stem:
            candidate = f"{stem} ({n}).{ext}"
        else:
            candidate = f"{name} ({n})"
        n += 1
    used.add(candidate.casefold())
    return candidate


class AttachmentSource(Protocol):
    async def open(self, blob_path: str | dict) -> tuple[AsyncIterator[bytes], str, int]: ...
    async def unreadable(self, captured: dict) -> None: ...   # its recorded bytes did not come


@dataclass
class ThreadPackager:
    layout: str
    thread_name: str
    thread_path: str
    format: str
    attachment_source: AttachmentSource

    async def write(self, messages: list[RenderMessage], *, attachment_map: dict,
                    hosted_map: dict, out: io.BufferedIOBase, context: dict | None = None) -> dict:
        ctx = context or {}
        zf = zipfile.ZipFile(out, mode="w", compression=zipfile.ZIP_DEFLATED, allowZip64=True)
        per_file: list[dict] = []
        total_bytes = 0
        tsafe = _safe_name(self.thread_name)

        def _add(path: str, data: bytes):
            """Write small in-memory artifacts (HTML, JSON, CSS, manifest).

            For large attachments use _add_stream instead so we don't
            buffer the whole blob in RAM.
            """
            nonlocal total_bytes
            zf.writestr(path, data)
            per_file.append({"path": path, "sha256": sha256(data).hexdigest(), "bytes": len(data)})
            total_bytes += len(data)

        async def _add_stream(path: str, src_path: str | dict | None) -> tuple[int, str | None]:
            """Stream bytes from blob storage into a ZIP entry. Returns (bytes written, why it was left out).

            Computes sha256 + total bytes on the fly so per_file stays
            consistent with _add. An entry cannot be taken back once it is
            open: an attachment of an old chat backup is read to its end
            first (in memory up to HELD_BYTES, else in a temporary file).
            A catalogue one is checked by its receipt and fails the export.
            """
            nonlocal total_bytes
            catalogue = isinstance(src_path, dict) and src_path.get("catalogue")
            h = sha256()
            total = 0

            async def chunks_of():
                nonlocal total
                stream, _ct, expected_size = await self.attachment_source.open(src_path)
                async for chunk in stream:
                    if chunk:
                        h.update(chunk)
                        total += len(chunk)
                        yield chunk
                if expected_size and total != expected_size:
                    raise StoredFileDamaged("Attachment stream length differs from storage size")

            if catalogue:
                try:
                    chunks = chunks_of()
                    first = await anext(chunks, None)   # nothing is named in the ZIP before the first read
                    with zf.open(path, mode="w", force_zip64=True) as entry:
                        entry.write(first or b"")
                        async for chunk in chunks:
                            entry.write(chunk)
                    if total != src_path["size"] or h.hexdigest() != src_path["sha256"]:
                        from shared.chat_catalogue import ChatCatalogueIntegrityError
                        raise ChatCatalogueIntegrityError("captured attachment checksum differs during export")
                except Exception:
                    # A committed ZIP entry cannot be replaced. Abort before upload
                    # instead of writing a second entry over a truncated file.
                    zf.close()
                    await self.attachment_source.unreadable(src_path)
                    raise
            else:
                with SpooledTemporaryFile(max_size=HELD_BYTES) as held:
                    try:
                        async for chunk in chunks_of():
                            held.write(chunk)
                    except StoredFileDamaged:
                        return 0, DAMAGED
                    except Exception:
                        return 0, "could not be read from the backup storage"
                    held.seek(0)
                    with zf.open(path, mode="w", force_zip64=True) as entry:
                        copyfileobj(held, entry)
            per_file.append({"path": path, "sha256": h.hexdigest(), "bytes": total})
            total_bytes += total
            return total, None

        inline_count = 0; attachment_count = 0; unavailable_count = 0
        left_out: list[dict] = []   # what the backup has and this export could not deliver: {"name", "reason"}
        used_att_names: dict[str, set] = {}  # att_dir -> lowercased names taken
        used_pages = set()
        pages = []
        for m in messages:
            base = _unique_in_dir(_safe_name(m.external_id), used_pages)
            folder = f"per-message/{tsafe}/{base}"
            pages.append((m, folder, base))
            att_dir = (f"{tsafe}-attachments" if self.layout == "single_thread"
                       else f"{folder}/attachments")
            new_atts = []
            for att in attachment_map.get(m.external_id, []):
                clean_name = _unique_in_dir(
                    _safe_name(att["name"]),
                    used_att_names.setdefault(att_dir, {"inline"}),
                )
                target = f"{att_dir}/{clean_name}"
                written, missing = await _add_stream(target, att if att.get("catalogue") else att["blob_path"])
                if missing:
                    if att.get("blob_path"):   # without one the backup never had it
                        left_out.append({"name": att["name"], "reason": missing})
                    note = "Attachment could not be retrieved from storage at export time."
                    clean_name = _unique_in_dir(clean_name + ".MISSING.txt", used_att_names[att_dir])
                    target = f"{att_dir}/{clean_name}"
                    marker = (note + "\n").encode()
                    _add(target, marker)
                    written = len(marker)
                if self.layout == "single_thread":
                    href = f"./{target}"
                else:
                    href = f"./attachments/{clean_name}"
                new_atts.append(AttachmentRef(
                    name=clean_name, local_path=href,
                    content_type="text/plain" if missing else att.get("content_type"),
                    size=written, unavailable=note if missing else att.get("unavailable"),
                ))
                attachment_count += 1
                unavailable_count += bool(missing or att.get("unavailable"))
            m.attachments = new_atts
            for hc in hosted_map.get(m.external_id, []):
                ext = hc.get("ext", ".bin")
                archive_key = _hosted_archive_key(m.external_id, hc, thread_path=self.thread_path)
                target = f"{att_dir}/inline/{archive_key}{ext}"
                written, missing = await _add_stream(target, hc if hc.get("catalogue") else hc["blob_path"])
                if missing:
                    if hc.get("blob_path"):
                        left_out.append({"name": hc.get("name") or str(hc["hc_id"]), "reason": missing})
                    _add(f"{att_dir}/inline/{archive_key}.MISSING.txt",
                         b"Inline image could not be retrieved from storage at export time.\n")
                if missing or hc.get("unavailable"):
                    path = (f"./{target}" if self.layout == "single_thread"
                            else f"./attachments/inline/{archive_key}{ext}")
                    note = hc.get("unavailable") or "The file could not be read during export."
                    m.body_html = unavailable_image(m.body_html, path, note)
                inline_count += 1
                unavailable_count += bool(missing or hc.get("unavailable"))

        # styles.css is only used by HTML exports — the rendered HTML
        # references it via <link rel="stylesheet">. PDF embeds the CSS
        # at render time inside the PDF stream (see pdf_renderer.py),
        # and JSON is a pure data file. Including styles.css in PDF/JSON
        # zips was dead weight + confusing ("why is there a CSS file in
        # my PDF export?"). Add it only when it will actually be used.
        if self.format == "HTML":
            _add("styles.css", _STYLES.read_bytes())

        if self.layout == "single_thread":
            if self.format == "HTML":
                _add(f"{tsafe}.html", render_thread_html(messages, self.thread_name).encode())
            elif self.format == "JSON":
                _add(f"{tsafe}.json", render_thread_json(messages, thread_path=self.thread_path).encode())
            elif self.format == "PDF":
                from workers.chat_export_worker.render.pdf_renderer import render_thread_pdf
                _add(f"{tsafe}.pdf", render_thread_pdf(messages, self.thread_name))
        else:
            if self.format == "HTML":
                links = [(m, f"{folder}/{base}.html") for m, folder, base in pages]
                _add("index.html", render_index_html(links, self.thread_name).encode())
            for m, folder, base in pages:
                if self.format == "HTML":
                    _add(f"{folder}/{base}.html", render_message_html(m, self.thread_name, index=True).encode())
                elif self.format == "JSON":
                    _add(f"{folder}/{base}.json",
                         render_message_json(m, thread_path=self.thread_path).encode())
                elif self.format == "PDF":
                    from workers.chat_export_worker.render.pdf_renderer import render_message_pdf
                    _add(f"{folder}/{base}.pdf", render_message_pdf(m, self.thread_name))

        # Compute the Merkle-style zip sha256 over every content file
        # FIRST, so activity.log / activity.json can carry the real
        # value instead of a "(pending)" placeholder. The manifest is
        # then written including itself in `files` but its own row
        # contains the final per-file sha256 — only the manifest's
        # zip_sha is excluded from its own hash (chicken-and-egg).
        gen_at = datetime.now(timezone.utc)
        zip_sha = sha256(
            b"".join(f["sha256"].encode() for f in per_file)
        ).hexdigest()
        kwargs = dict(
            messages=messages,
            user_email=ctx.get("user_email", ""),
            tenant_name=ctx.get("tenant_name", ""),
            resource_name=ctx.get("resource_name", self.thread_name),
            scope=ctx.get("scope", self.thread_path),
            snapshot_at=ctx.get("snapshot_at"),
            format=self.format,
            attachments=attachment_count, inline_images=inline_count,
            size_bytes=total_bytes, sha256=zip_sha, generated_at=gen_at,
        )
        _add("_meta/activity.log", build_activity_text(**kwargs).encode())
        _add("_meta/activity.json", build_activity_json(**kwargs).encode())
        _add("_meta/manifest.json", build_manifest(
            job_id=ctx.get("job_id", "unknown"),
            generated_at=gen_at, files=per_file, zip_sha256=zip_sha,
        ).encode())
        zf.close()

        return {"attachment_count": attachment_count, "inline_image_count": inline_count,
                "unavailable_attachment_count": unavailable_count, "left_out": left_out,
                "total_bytes": total_bytes, "sha256": zip_sha}
