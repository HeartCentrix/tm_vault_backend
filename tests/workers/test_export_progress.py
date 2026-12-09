"""Exports report items finished (shared.restore_passes.item_done) so the job bar and log move while a
large EML / MBOX / file ZIP is assembled, instead of a flat 5% until it settles."""
import asyncio
import pathlib
import sys
import types

import pytest

_DIR = pathlib.Path(__file__).parents[2] / "workers" / "restore-worker"
sys.path.insert(0, str(_DIR)); sys.path.insert(0, str(pathlib.Path(__file__).parent))

from shared import restore_passes  # noqa: E402
from test_mail_item_attachment import _FakeShard, _Item, _patch_common  # noqa: E402


@pytest.mark.parametrize("fmt", ["EML", "MBOX"])
async def test_mail_folder_export_counts_each_message(monkeypatch, fmt):
    from mail_export import FolderExportTask
    _patch_common(monkeypatch, None)
    items = [_Item([]) for _ in range(3)]
    for i, it in enumerate(items):
        it.external_id = f"MSG-{i}"
    task = FolderExportTask(folder_name="Inbox", items=items, shard=_FakeShard(), source_container="src-c",
                            dest_container="dst-c", dest_blob_prefix="job/Inbox", split_bytes=10 ** 9,
                            block_size=1024, fetch_batch_size=4, queue_maxsize=4, format=fmt,
                            include_attachments=False, manifest=None)

    async def no_upload(*a, **k):
        return None
    for name in ("_spillover_to_blob", "_upload_block", "_put_block"):
        monkeypatch.setattr(task, name, no_upload, raising=False)
    restore_passes.bind_job("job", None)
    try:
        await task.run()
    except Exception:
        pass   # blob upload fakes aside: the count is what this test pins
    assert restore_passes.items_done() == 3


async def test_file_folder_export_counts_each_file():
    from file_export import FileFolderExportTask
    items = [types.SimpleNamespace(external_id=f"f{i}", name=f"f{i}.bin", content_size=10 ** 9,
                                   folder_path="/", blob_path="b", extra_data={}) for i in range(2)]
    task = FileFolderExportTask(folder_name="Docs", items=items, shard=_FakeShard(), source_container="s",
                                dest_container="d", missing_policy="skip", max_file_bytes=10,
                                path_max_len=200, sanitize_chars="", manifest=None)
    restore_passes.bind_job("job", None)
    await task.run()   # both over the size cap: skipped, still finished
    assert restore_passes.items_done() == 2


def test_generic_zip_export_loop_counts_each_item():
    src = (_DIR / "main.py").read_text()
    loop = src[src.index("with zipfile.ZipFile(zip_buffer, 'w', zipfile.ZIP_DEFLATED) as zip_file:"):][:300]
    assert "for item in items:" in loop and "item_done()" in loop


async def test_a_download_waiting_for_a_slot_is_marked_and_logged(capsys):
    from test_restore_throttle_passes import _worker_module
    main = _worker_module()
    sem = asyncio.Semaphore(1)
    await sem.acquire()                      # both slots busy (one here)
    marks = []

    async def mark(waiting):
        marks.append(waiting)

    async def run():
        async with main.export_slot(sem, "job-9", mark, slots=2):
            marks.append("running")
    task = asyncio.create_task(run())
    for _ in range(3):
        await asyncio.sleep(0)
    assert marks == [True]                   # waiting: job marked, nothing running yet
    sem.release()
    await task
    assert marks == [True, False, "running"]   # cleared once it has a slot, before the export runs
    out = capsys.readouterr().out
    assert "job=job-9 waiting for a free download slot (2 in use)" in out and "job=job-9 got a download slot after" in out

    marks.clear()
    async with main.export_slot(sem, "job-10", mark, slots=2):
        pass
    assert marks == []                       # a free slot: no wait, nothing marked
