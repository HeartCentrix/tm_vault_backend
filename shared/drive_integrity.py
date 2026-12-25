"""Validate captured drive bytes before an upload can commit."""

import hashlib
import re
from collections.abc import AsyncIterable, AsyncIterator

DAMAGED = "stored size/fingerprint mismatch"   # how a file left out of a download for it is named


class StoredFileDamaged(ValueError):
    """The stored bytes are not the ones the backup recorded."""


def _sha256(item) -> str | None:
    # Older drive receipts may use quickXorHash in either column. It is
    # not a SHA-256 receipt. Preserve the independent length check.
    for field in ("content_checksum", "content_hash"):
        value = getattr(item, field, None)
        if isinstance(value, str) and re.fullmatch(r"[0-9a-fA-F]{64}", value):
            return value.lower()
    return None


def verify_drive_bytes(item, data: bytes, expected_size: int | None) -> None:
    if expected_size is not None and len(data) != expected_size:
        raise StoredFileDamaged("Stored drive file size differs from backup")
    expected = _sha256(item)
    if expected and hashlib.sha256(data).hexdigest() != expected:
        raise StoredFileDamaged("Stored drive file checksum differs from backup")


async def verified_drive_stream(item, chunks: AsyncIterable[bytes], expected_size: int | None) -> AsyncIterator[bytes]:
    """Withhold the final chunk until the stream ends cleanly and the receipt matches. ``expected_size`` None: the backup
    recorded none, only the checksum can tell."""
    expected = _sha256(item)
    digest = hashlib.sha256() if expected else None
    total = 0
    tail = None
    async for block in chunks:
        if not block:
            continue
        total += len(block)
        if expected_size is not None and total > expected_size:
            raise StoredFileDamaged("Stored drive file exceeds expected size")
        if digest is not None:
            digest.update(block)
        if total == expected_size:
            tail = block
        else:
            yield block
    if expected_size is not None and total != expected_size:
        raise StoredFileDamaged("Stored drive file ended before expected size")
    if digest is not None and digest.hexdigest() != expected:
        raise StoredFileDamaged("Stored drive file checksum differs from backup")
    if tail is not None:
        yield tail
