"""How the note of what a run could not get is kept: by several shards, over several turns, beside other reasons."""
import asyncio

import pytest

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from shared import models
from shared.capture_gaps import CaptureGaps
from shared.chat_catalogue import ChatCatalogueWorkLeaseMoved
from shared.provider_admission import ProviderDeferred
from shared.provider_runtime import ProviderTurnDeferred

pytestmark = pytest.mark.integration


def _gaps(name, error=None, **more):
    gaps = CaptureGaps()
    if name:
        gaps.add(name, error, **more)
    return gaps


@pytest.fixture
async def notes(store, bw, monkeypatch):
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "test"
    scope = await store.new_scope()

    async def row(**extra):
        async with store.factory.begin() as s:
            snapshot = await s.get(models.Snapshot, scope.snapshot_id)
            if extra:
                snapshot.extra_data = extra
        return snapshot

    async def stored():
        return (await row()).extra_data or {}

    await row(kept="as it is")
    return worker, row, stored


async def test_every_shard_adds_to_one_note(notes):
    worker, row, stored = notes
    await asyncio.gather(*[worker._note_gaps(await row(), _gaps(f"file {n}"), f"part {n}") for n in range(12)])
    extra = await stored()
    assert extra["capture_gaps"]["part_unfinished"]["count"] == 12 and len(extra["capture_gaps"]["part_unfinished"]["names"]) == 10
    assert extra["kept"] == "as it is" and all(f"file {n}" in str(extra["capture_gap_scopes"]) for n in range(12))


async def test_a_worker_that_lost_the_run_notes_nothing(notes, monkeypatch):
    worker, row, stored = notes

    async def moved(session):
        return False

    monkeypatch.setattr("shared.copy_workflow.verify_copy_resume", moved)
    with pytest.raises(ChatCatalogueWorkLeaseMoved):
        await worker._note_gaps(await row(), _gaps("a"))
    assert await stored() == {"kept": "as it is"}


async def test_a_note_keeps_the_partial_reason_of_somebody_else(notes):
    worker, row, stored = notes
    snapshot = await row(degraded_reason="calendar not read")
    await worker._note_gaps(snapshot, _gaps("file a"), "one")
    await worker._note_gaps(await row(), _gaps("file b"), "two")
    reason = (await stored())["degraded_reason"]
    assert reason.startswith("calendar not read; 1 part(s) not captured") and "file a; 1 part" in reason and reason.endswith("file b")
    assert snapshot.extra_data["degraded_reason"].startswith("calendar not read; ")


async def test_a_later_turn_that_read_the_part_takes_its_note_back(notes):
    worker, row, stored = notes
    await row(kept="as it is", degraded_reason="calendar not read")
    await worker._note_gaps(await row(), _gaps("file a"), "site")
    await worker._note_gaps(await row(), _gaps("file b"), "mail")
    snapshot = await row()
    await worker._note_gaps(snapshot, _gaps(None), "site")
    for extra in (await stored(), snapshot.extra_data):
        assert "file a" not in str(extra) and "file b" in extra["degraded_reason"]
    await worker._note_gaps(snapshot, _gaps(None), "mail")
    for extra in (await stored(), snapshot.extra_data):
        assert extra == {"kept": "as it is", "degraded_reason": "calendar not read"}


async def test_the_gaps_of_a_step_are_noted_when_the_turn_is_paused(notes, bw):
    worker, row, stored = notes
    with pytest.raises(ProviderTurnDeferred):
        async with bw._noted(worker, await row(), "channels") as gaps:
            gaps.add("Picture in channel A", kind="too_large")
            raise ProviderTurnDeferred(ProviderDeferred(None, 5))
    assert (await stored())["capture_gaps"] == {"too_large": {"count": 1, "names": ["Picture in channel A"]}}
