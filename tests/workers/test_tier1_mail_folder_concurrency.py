"""Shared / room mailboxes: the per-folder delta walk reads folders side by side, not one at a time.

tmv-a 2026-12-10: an incremental of TMV Shared Inbox (2,039 folders, nothing changed) advanced ~2
folders/s, which looked like a sequential loop. It is not: ``_backup_mailbox_delta`` drains folders
through ``gather_bounded`` at ``MAILBOX_PARALLEL_FOLDERS`` (default 8; Exchange's 4 per app per
mailbox is enforced underneath by the HTTP mailbox slot). This pins that, end to end through the
handler, so a refactor cannot quietly make the walk sequential.
"""
import asyncio
import importlib.util
import os
import pathlib
import sys
import time
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

_PATH = pathlib.Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py"
_spec = importlib.util.spec_from_file_location("tier1_mail_folder_concurrency_worker", _PATH)
_bw = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = _bw
_spec.loader.exec_module(_bw)


class _StopAfterDrain(Exception):
    pass


def _walk(monkeypatch, n_folders, latency=0.02):
    import shared.mail_turn_resume as mtr
    import shared.provider_runtime as pr
    state = {"now": 0, "max": 0}
    drained = []

    class Graph:
        GRAPH_URL = "https://graph.example/v1.0"

        async def get_mail_folder_tree(self, user_id, well_known_root=None):
            return {f"F{i}": f"/F{i}" for i in range(n_folders)}

        async def _iter_pages(self, url, params=None, headers=None):
            state["now"] += 1
            state["max"] = max(state["max"], state["now"])
            await asyncio.sleep(latency)
            state["now"] -= 1
            yield {"value": [], "@odata.deltaLink": url + "?token"}

    async def nothing(*a, **k):
        return {}

    async def recorded(session, snapshot_id, folder_id, **kw):
        drained.append(folder_id)

    class Session:
        async def commit(self):
            pass

    @asynccontextmanager
    async def session_factory():
        yield Session()

    def stop():
        raise _StopAfterDrain()

    monkeypatch.setattr(mtr, "folders_drained_earlier", nothing)
    monkeypatch.setattr(mtr, "folder_pages_earlier", nothing)
    monkeypatch.setattr(mtr, "record_folder_drained", recorded)
    monkeypatch.setattr(pr, "check_provider_turn", stop)
    monkeypatch.setattr(_bw, "async_session_factory", session_factory)
    monkeypatch.setattr(_bw, "_stored_by_an_earlier_turn", lambda *a: asyncio.sleep(0, False))
    monkeypatch.setattr(_bw, "_raise_if_job_cancelled", lambda job_id: asyncio.sleep(0))

    worker = _bw.BackupWorker.__new__(_bw.BackupWorker)
    worker.worker_id = "t"
    worker.get_sla_policy = lambda resource, message: asyncio.sleep(0, None)
    worker._load_mail_folder_deltas = lambda rid: asyncio.sleep(0, {})
    worker._give_back_cursors_of_failed_runs = lambda *a: asyncio.sleep(0)
    worker._persist_tier1_mail_items = lambda *a, **k: asyncio.sleep(0, (0, 0, set()))
    resource = SimpleNamespace(id=uuid.uuid4(), external_id="mbx", display_name="Shared")
    snapshot = SimpleNamespace(id=uuid.uuid4(), job_id=None)
    t0 = time.monotonic()
    try:
        asyncio.run(worker._backup_mailbox_delta(Graph(), resource, snapshot, SimpleNamespace(id="t"), {}))
    except _StopAfterDrain:
        pass
    return state["max"], time.monotonic() - t0, drained


def test_folders_are_read_concurrently_up_to_the_configured_window(monkeypatch):
    monkeypatch.delenv("MAILBOX_PARALLEL_FOLDERS", raising=False)
    peak, elapsed, drained = _walk(monkeypatch, 64)
    assert peak == 8                                    # default window, never above it
    assert sorted(drained) == sorted(f"F{i}" for i in range(64))   # every folder recorded once
    assert elapsed < 64 * 0.02 / 2                      # far from one folder at a time

    monkeypatch.setenv("MAILBOX_PARALLEL_FOLDERS", "1")
    peak, _, drained = _walk(monkeypatch, 6)
    assert peak == 1 and len(drained) == 6              # 1 = the old one-at-a-time walk
