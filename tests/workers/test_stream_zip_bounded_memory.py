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


def _export(dest, source, members, block_size=CHUNK):
    asyncio.run(stream_zip_to_block_blob(
        dest_shard=dest, dest_container="c", dest_blob_path="export.zip",
        members=members, member_source_shard=source,
        manifest_bytes=b"{}", block_size=block_size,
    ))


class _Blob:
    def __init__(self, data):
        self.data = data
        self.pulled = 0
        self.closed = False

    async def head_blob(self, container, path):
        return None if self.data is None else {"size": len(self.data)}

    async def download_blob_stream(self, container, path, chunk_size):
        try:
            if self.data:
                self.pulled += 1
                yield self.data
        finally:
            self.closed = True


@pytest.mark.parametrize("sink", [_AzureDest, _S3Dest])
def test_missing_source_is_not_a_zero_byte_member(sink):
    src = _Blob(None)
    dest = sink(src)
    with pytest.raises(FileNotFoundError):
        _export(dest, src, [("gone.txt", "source", "missing")])
    assert not getattr(dest, "data", b"")

    src = _Blob(b"")
    dest = sink(src)
    _export(dest, src, [("empty.txt", "source", "exists")])
    with zipfile.ZipFile(io.BytesIO(dest.data)) as archive:
        assert archive.read("empty.txt") == b""


def test_archive_bounds_both_inline_and_oversized_source_chunks():
    class Bounded(_S3Dest):
        async def upload_blob_stream(self, container, path, byte_stream, *args, **kwargs):
            async for chunk in byte_stream:
                assert 0 < len(chunk) <= CHUNK
                self.data.extend(chunk)
            return {"success": True}

    src = _Blob(b"x" * (4 * CHUNK))
    dest = Bounded(src)
    inline = bytearray(b"y" * (3 * CHUNK))
    _export(dest, src, [("mail.eml", "inline", inline), ("from.pst", "source", "key")])
    with zipfile.ZipFile(io.BytesIO(dest.data)) as archive:
        assert archive.read("mail.eml") == inline
        assert archive.read("from.pst") == src.data


def test_duplicate_names_and_manifest_are_distinct_after_sanitizing():
    src = _Blob(b"")
    dest = _S3Dest(src)
    _export(dest, src, [
        ("../dir/a:b.txt", b"1"), ("dir/a?b.txt", b"2"),
        ("DIR/A_B.TXT", b"3"), ("_MANIFEST.json", b"4"),
    ])
    with zipfile.ZipFile(io.BytesIO(dest.data)) as archive:
        assert len({n.casefold() for n in archive.namelist()}) == 5
        assert archive.read("_MANIFEST.json") == b"{}"
        assert sorted(archive.read(n) for n in archive.namelist()) == [b"1", b"2", b"3", b"4", b"{}"]


def test_early_success_does_not_leave_a_live_source():
    class Early(_S3Dest):
        async def upload_blob_stream(self, container, path, byte_stream, *args, **kwargs):
            async for chunk in byte_stream:
                if self.src.pulled:
                    break
            return {"success": True}

    src = _Blob(b"x" * (3 * CHUNK))
    with pytest.raises(RuntimeError, match="incomplete"):
        _export(Early(src), src, [("a", "src", "path")])
    assert src.closed


def test_azure_retries_do_not_share_uncommitted_blocks():
    src = _Blob(b"data")
    one, two = _AzureDest(src), _AzureDest(src)
    for dest in (one, two):
        _export(dest, src, [("a", "src", "key")])
    assert set(one.blocks).isdisjoint(two.blocks)


def test_each_member_uses_its_own_shard():
    a, b = _Blob(b"first"), _Blob(b"second")
    dest = _S3Dest(a)
    _export(dest, a, [("a", "src", "same", a), ("b", "src", "same", b)])
    with zipfile.ZipFile(io.BytesIO(dest.data)) as archive:
        assert archive.read("a") == b"first"
        assert archive.read("b") == b"second"


class _Shard(_S3Dest):
    def __init__(self, data, ok=True):
        super().__init__(_Blob(data), ok)
        self.deleted = []

    def download_blob_stream(self, *args, **kwargs):
        return self.src.download_blob_stream(*args, **kwargs)

    async def delete_blob(self, container, path):
        self.deleted.append(path)


@pytest.mark.parametrize("success", [True, False])
def test_mail_parts_read_directly_and_clean_up_only_after_commit(success):
    from mail_export import FolderExportResult, MailExportOrchestrator

    a, b = _Shard(b"first", success), _Shard(b"second")
    orch = MailExportOrchestrator(
        job_id="job", snapshot_ids=[], items=[], shard=a, source_container="src",
        dest_container="dest", parallelism=1, split_bytes=CHUNK, block_size=CHUNK,
        fetch_batch_size=1, queue_maxsize=1, format="MBOX", include_attachments=True,
    )
    parts = [(i, shard, FolderExportResult("Inbox", produced_blobs=[f"job/shard-{i}/Inbox.mbox"]))
             for i, shard in enumerate((a, b))]
    task = orch._assemble_zip_multi_shard(
        dest_shard=a, zip_blob_path="out.zip", per_group=parts, dest_shard_index=0,
    )
    if not success:
        with pytest.raises(RuntimeError):
            asyncio.run(task)
        assert not a.deleted and not b.deleted
        return
    asyncio.run(task)
    with zipfile.ZipFile(io.BytesIO(a.data)) as archive:
        assert archive.read("Inbox.mbox") == b"first"
        assert archive.read("Inbox~2.mbox") == b"second"
    assert a.deleted == ["job/shard-0/Inbox.mbox"]
    assert b.deleted == ["job/shard-1/Inbox.mbox"]


def test_file_export_uses_each_source_shard():
    from types import SimpleNamespace
    from file_export import FileExportOrchestrator

    shards = [_Shard(b"first"), _Shard(b"second")]
    manager = SimpleNamespace(get_default_shard=lambda: shards[0], get_shard_by_index=shards.__getitem__)
    items = [SimpleNamespace(name=f"{i}.txt", external_id=str(i), folder_path="Docs",
                             shard_index=i, blob_path="same", content_size=len(shard.src.data))
             for i, shard in enumerate(shards)]
    orch = FileExportOrchestrator(
        job_id="job", snapshot_ids=[], items=items, shard_manager=manager,
        source_container="src", dest_container="dest", parallelism=2, block_size=CHUNK,
        fetch_batch_size=1, export_format="ZIP", missing_policy="fail", max_file_bytes=CHUNK,
        path_max_len=260, sanitize_chars=":",
    )
    result = asyncio.run(orch.run())
    assert result["exported_count"] == 2
    with zipfile.ZipFile(io.BytesIO(shards[0].data)) as archive:
        assert archive.read("Docs/0.txt") == b"first"
        assert archive.read("Docs/1.txt") == b"second"


def test_cancel_closes_pending_source_before_return():
    class Slow(_Blob):
        async def download_blob_stream(self, *args, **kwargs):
            try:
                started.set()
                await asyncio.Event().wait()
                yield b"unreachable"
            finally:
                self.closed = True

    async def run():
        src = Slow(None)
        dest = _AzureDest(src)
        task = asyncio.create_task(stream_zip_to_block_blob(
            dest_shard=dest, dest_container="c", dest_blob_path="out.zip",
            members=[("x", "src", "path")], member_source_shard=src,
            manifest_bytes=b"{}", block_size=CHUNK,
        ))
        await asyncio.wait_for(started.wait(), timeout=3)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert src.closed
        assert not hasattr(dest, "data")

    started = asyncio.Event()
    asyncio.run(run())


def test_zip64_readback_and_payload_memory(tmp_path):
    import os
    import tracemalloc

    # Set ZIP_SCALE_MIB=4097 for a real >4 GiB member. Sparse sink keeps
    # only first/last blocks on disk. All intermediate blocks are zeros.
    mib = int(os.environ.get("ZIP_SCALE_MIB", 32))
    size = 1024 ** 2
    path = tmp_path / "large.zip"

    class Source:
        async def download_blob_stream(self, *args, **kwargs):
            zero = bytes(size)
            for _ in range(mib):
                yield zero

    class Sparse:
        kind = "multipart"

        async def upload_blob_stream(self, container, key, stream, *args, **kwargs):
            zero = bytes(size)
            with path.open("wb") as out:
                async for chunk in stream:
                    if chunk == zero:
                        out.seek(size, 1)
                    else:
                        out.write(chunk)
            return {"success": True}

    tracemalloc.start()
    try:
        _export(Sparse(), Source(), [("large.bin", "src", "key")], block_size=size)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    print(f"{mib} MiB member, peak traced allocation {peak} bytes")
    assert peak < 12 * size
    with zipfile.ZipFile(path) as archive:
        assert archive.getinfo("large.bin").file_size == mib * size
        assert archive.testzip() is None
        assert archive.read("_MANIFEST.json") == b"{}"


def test_truncated_pst_never_commits_staged_blocks():
    src = _Blob(b"x" * (CHUNK * 2))
    dest = _AzureDest(src)
    with pytest.raises(IOError, match="size mismatch"):
        _export(dest, src, [("bad.pst", "src", "key", src, CHUNK * 3)])
    assert dest.blocks and not hasattr(dest, "data")


def test_empty_plaintext_in_envelope():
    class Empty(_Blob):
        async def head_blob(self, *args):
            return {"size": 62}

        async def head_is_encrypted(self, *args):
            return True

    src = Empty(b"")
    dest = _AzureDest(src)
    _export(dest, src, [("empty", "src", "key")])
    with zipfile.ZipFile(io.BytesIO(dest.data)) as archive:
        assert archive.read("empty") == b""


def test_zero_block_size_is_rejected_before_read():
    src = _Blob(b"data")
    with pytest.raises(ValueError, match="block_size"):
        _export(_AzureDest(src), src, [("a", "src", "key")], block_size=0)
    assert src.pulled == 0
