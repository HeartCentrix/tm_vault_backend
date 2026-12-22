"""What a run writes straight to its snapshot row counts at the end of the run.

The run holds the snapshot as it was at the start. ``complete_snapshot`` took the status from that copy, so a run that had
stamped "known to be incomplete" on the row said COMPLETED; and the write of the end state kept only some keys of the row.
"""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from shared import models
from test_chat_catalogue_postgres import store  # noqa: F401 (fixture)
from test_copy_worker_handoff_postgres import bw  # noqa: F401 (fixture)

pytestmark = pytest.mark.integration
NOTE = {"group_post_attachments": {"stored": 0, "refused": ["plan.docx (HTTP 403)"], "left": 3}}


@pytest.fixture
async def run(store, bw, monkeypatch):  # noqa: F811
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "test"
    worker.flush_version_rows, worker._check_snapshot_anomaly = AsyncMock(return_value=0), AsyncMock()
    scope = await store.new_scope()
    async with store.factory.begin() as s:
        (await s.get(models.Snapshot, scope.snapshot_id)).extra_data = {}
    async with store.factory() as s:
        held = await s.get(models.Snapshot, scope.snapshot_id)

    async def end():
        async with store.factory() as s:
            await worker.complete_snapshot(s, held, {"item_count": 1, "bytes_added": 7})
        async with store.factory() as s:
            return await s.get(models.Snapshot, scope.snapshot_id)
    return SimpleNamespace(worker=worker, id=scope.snapshot_id, end=end)


async def test_a_reason_stamped_on_the_row_makes_the_run_partial(run):
    assert await run.worker._stamp_snapshot_degraded(run.id, "1 thread(s) not read whole")
    row = await run.end()
    assert row.status == models.SnapshotStatus.PARTIAL and row.extra_data["degraded_reason"] == "1 thread(s) not read whole"


async def test_the_group_post_note_is_kept_and_does_not_make_the_run_partial(run):
    assert await run.worker._patch_snapshot_extra_data(run.id, NOTE)
    row = await run.end()
    assert row.status == models.SnapshotStatus.COMPLETED and row.extra_data == NOTE
