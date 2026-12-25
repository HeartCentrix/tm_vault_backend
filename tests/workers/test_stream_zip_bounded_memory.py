"""Download ZIPs (PST download-all, EML/MBOX, OneDrive/SharePoint files) must stream to storage.

Sim 2026-12-08: a 4.34 GB PST download-all pushed restore-worker to 13.5 GiB on SeaweedFS
(the whole ZIP was buffered, then copied for a single PUT). TM runs on-prem S3 with an 8Gi
limit, so any large download would be OOM-killed. These tests pin that the ZIP bytes reach
storage while the source is still being read, on both sinks, and that the ZIP is valid."""
from __future__ import annotations

import asyncio
import io
import pathlib
import sys
import zipfile

import pytest

_ROOT = pathlib.Path(__file__).resolve().parents[2]
for _p in (str(_ROOT), str(_ROOT / "workers" / "restore-worker")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from mail_export import stream_zip_to_block_blob  # noqa: E402

CHUNK = 64 * 1024
N_CHUNKS = 40  # 2.5 MiB member


class _Source:
    def __init__(self):
        self.pulled = 0

    async def download_blob_stream(self, container, path, chunk_size=None):
        for i in range(N_CHUNKS):
            self.pulled += 1
            await asyncio.sleep(0)
            yield bytes([i % 251]) * CHUNK


def _expected_member():
    return b"".join(bytes([i % 251]) * CHUNK for i in range(N_CHUNKS))


def _check_zip(data: bytes):
    z = zipfile.ZipFile(io.BytesIO(data))
    assert z.read("big.pst") == _expected_member()
    assert z.read("note.txt") == b"hello"
    assert z.read("_MANIFEST.json") == b"{}"


class _S3Dest:
    kind = "seaweedfs"

    def __init__(self, src, ok=True):
        self.src, self.ok = src, ok
        self.pulled_at_first_byte = None
        self.data = bytearray()

    async def upload_blob(self, *a, **k):
        raise AssertionError("whole-ZIP single PUT used; must stream")

    async def upload_blob_stream(self, container, path, byte_stream, total_size, metadata=None, **k):
        async for c in byte_stream:
            if c and self.pulled_at_first_byte is None:
                self.pulled_at_first_byte = self.src.pulled
            self.data.extend(c)
        return {"success": self.ok, "error": "boom"}


class _AzureDest:
    kind = "azure_blob"

    def __init__(self, src):
        self.src = src
        self.pulled_at_first_block = None
        self.blocks = {}

    async def stage_block(self, container, path, bid, chunk):
        if self.pulled_at_first_block is None:
            self.pulled_at_first_block = self.src.pulled
        self.blocks[bid] = chunk

    async def commit_block_list_manual(self, container, path, ids, metadata=None):
        self.data = b"".join(self.blocks[i] for i in ids)


def _run(dest, src):
    asyncio.run(stream_zip_to_block_blob(
        dest_shard=dest, dest_container="c", dest_blob_path="x.zip",
        members=[("big.pst", "src", "p"), ("note.txt", b"hello")],
        member_source_shard=src, manifest_bytes=b"{}", block_size=4 * CHUNK,
    ))


def test_s3_sink_streams_while_source_is_read():
    src = _Source()
    dest = _S3Dest(src)
    _run(dest, src)
    _check_zip(bytes(dest.data))
    assert dest.pulled_at_first_byte is not None and dest.pulled_at_first_byte < N_CHUNKS


def test_azure_sink_stages_blocks_while_source_is_read():
    src = _Source()
    dest = _AzureDest(src)
    _run(dest, src)
    _check_zip(dest.data)
    assert dest.pulled_at_first_block is not None and dest.pulled_at_first_block < N_CHUNKS


def test_s3_sink_failure_is_raised_not_ignored():
    src = _Source()
    with pytest.raises(RuntimeError):
        _run(_S3Dest(src, ok=False), src)


def test_members_are_taken_one_at_a_time():
    """The list may be as long as a mailbox has files: it is read as the ZIP is written, not before."""
    taken, seen = [], []

    def members():
        for n in range(50):
            taken.append(n)
            yield f"{n}.bin", bytes([n]) * CHUNK

    class Dest(_S3Dest):
        async def upload_blob_stream(self, container, path, byte_stream, total_size, metadata=None, **k):
            async for c in byte_stream:
                seen.append(len(taken))
                self.data.extend(c)
            return {"success": True}
    dest = Dest(None)
    asyncio.run(stream_zip_to_block_blob(dest_shard=dest, dest_container="c", dest_blob_path="x.zip", members=members(),
                                         member_source_shard=None, manifest_bytes=lambda: b"%d" % len(taken), block_size=CHUNK))
    z = zipfile.ZipFile(io.BytesIO(bytes(dest.data)))
    assert seen[0] == 1 and z.testzip() is None
    assert [i.filename for i in z.infolist()] == [f"{n}.bin" for n in range(50)] + ["_MANIFEST.json"]
    assert z.read("49.bin") == bytes([49]) * CHUNK and z.read("_MANIFEST.json") == b"50"
