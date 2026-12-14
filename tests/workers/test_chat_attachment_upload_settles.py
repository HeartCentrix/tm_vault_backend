"""Chat attachments share one upload per content hash across a snapshot's chats (_ChatAttDedup)."""
import ast
import asyncio
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Optional

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")


def upload_once(monkeypatch, upload):
    """The production `_upload_once_per_hash` nested in `_userchats_backup_attachments`, with its
    closure supplied as globals."""
    path = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
    tree = ast.parse(path.read_text())
    outer = next(n for n in ast.walk(tree)
                 if isinstance(n, ast.AsyncFunctionDef) and n.name == "_userchats_backup_attachments")
    inner = next(n for n in ast.walk(outer)
                 if isinstance(n, ast.AsyncFunctionDef) and n.name == "_upload_once_per_hash")
    import shared.azure_storage as storage
    monkeypatch.setattr(storage, "upload_blob_with_dedup", upload)
    ns = dict(asyncio=asyncio, Optional=Optional, os=os,
              self=SimpleNamespace(worker_id="test-chat"),
              tenant=SimpleNamespace(id="t"), resource=SimpleNamespace(id="r"), snapshot=SimpleNamespace(id="s"),
              azure_storage_manager=SimpleNamespace(build_blob_path=lambda *p: "/".join(map(str, p))),
              container="c", shard=object(), dedup_min_size=1024, upload_sem=asyncio.Semaphore(4),
              hash_upload_tasks={}, hash_upload_lock=asyncio.Lock(),
              hash_stats={"uploads": 0, "db_hits": 0, "in_phase_hits": 0})
    exec(compile(ast.Module(body=[inner], type_ignores=[]), str(path), "exec"), ns)
    return ns["_upload_once_per_hash"]


async def test_copies_do_not_wait_forever_on_a_cancelled_first_upload(monkeypatch):
    """The first upload of a file settled the shared future only on Exception: cancelled
    (BaseException), every later copy in the snapshot's chats waited on it forever."""
    async def upload(*args, **kwargs):
        await asyncio.sleep(0.01)
        raise asyncio.CancelledError()
    up = upload_once(monkeypatch, upload)
    first = asyncio.ensure_future(up("h" * 64, b"x" * 2048))
    await asyncio.sleep(0)
    copy = asyncio.ensure_future(up("h" * 64, b"x" * 2048))
    with pytest.raises(asyncio.CancelledError):
        await first
    assert await asyncio.wait_for(copy, 2) is None


async def test_refused_chat_upload_is_logged(monkeypatch, capsys):
    """Storage full (fresh-1 2026-12-07, "no free volumes left") answers without raising: say so."""
    async def upload(*args, **kwargs):
        return {"success": False, "error": "no free volumes left"}
    up = upload_once(monkeypatch, upload)
    assert await up("h" * 64, b"x" * 2048) is None
    assert "no free volumes left" in capsys.readouterr().out


def fetch_url_deduped(download):
    """The production `_fetch_url_deduped` nested in `_userchats_backup_attachments`, closure as globals."""
    import hashlib
    path = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
    tree = ast.parse(path.read_text())
    outer = next(n for n in ast.walk(tree)
                 if isinstance(n, ast.AsyncFunctionDef) and n.name == "_userchats_backup_attachments")
    inner = next(n for n in ast.walk(outer)
                 if isinstance(n, ast.AsyncFunctionDef) and n.name == "_fetch_url_deduped")

    class Result(SimpleNamespace):
        def __init__(self, bytes_=None, content_size=0, unreachable=False):
            super().__init__(bytes_=bytes_, content_size=content_size, unreachable=unreachable)

    async def no_cache(_sha):
        return None
    item = {"id": "di-1", "@microsoft.graph.downloadUrl": "https://cdn/x"}
    ns = dict(asyncio=asyncio, Optional=Optional, hashlib=hashlib, _CachedAttachmentResult=Result,
              self=SimpleNamespace(worker_id="test-chat"), url_cache={}, url_tasks={},
              _lookup_tenant_url_cache=no_cache, pre_resolved_di={"u1": item, "u2": item},
              driveitem_tasks={}, driveitem_lock=asyncio.Lock(), di_dedup_hits={"n": 0},
              download_sem=asyncio.Semaphore(4),
              graph_client=SimpleNamespace(download_drive_item_bytes=download))
    exec(compile(ast.Module(body=[inner], type_ignores=[]), str(path), "exec"), ns)
    return ns["_fetch_url_deduped"], ns["url_tasks"]


async def test_copies_do_not_wait_forever_on_a_cancelled_first_download():
    """Two share URLs of one driveItem download once: the first settled the shared future only on
    Exception. A congestion drain past its deadline cancels that download's owner, and every later URL of
    the same file in the snapshot's chats waited on the future forever."""
    started = asyncio.Event()

    async def download(drive_item, source_url_for_cache=None):
        started.set()
        await asyncio.Event().wait()   # the download in flight when the drain expires
    fetch, url_tasks = fetch_url_deduped(download)
    first = asyncio.ensure_future(fetch("u1", "a"))
    await started.wait()
    copy = asyncio.ensure_future(fetch("u2", "b"))
    await asyncio.sleep(0.01)
    url_tasks["u1"].cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert (await asyncio.wait_for(copy, 1)).bytes_ is None
