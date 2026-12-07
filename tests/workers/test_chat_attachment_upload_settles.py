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
