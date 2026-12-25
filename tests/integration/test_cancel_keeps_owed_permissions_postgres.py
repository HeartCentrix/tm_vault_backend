"""A run is cancelled while it finishes. What it read of an earlier run's unread permissions goes with it."""
import pytest
from sqlalchemy import select, text

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_files_left_out_are_named_postgres import _lost, _permissions, _refused, _run
from test_site_run_finished_by_another_turn_postgres import run
from shared import models
from shared.chat_catalogue import ChatCatalogueWorkLeaseMoved
from shared.copy_workflow import cancel_copy_work
from shared.cursor_rewind import give_cursors_back

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("cancelled_after,held", [   # held: another file fails, so the library's cursor stays
    ("_settle_permissions", False), ("_settle_permissions", True), ("_keep_permissions_owed", False), ("_keep_permissions_owed", True),
    ("_upsert_sharepoint_drive_delta", False)])
async def test_a_cancelled_run_leaves_what_was_owed(run, store, bw, monkeypatch, cancelled_after, held):
    for key in ("a", "g"):
        run.site.put(key, key)
    failing = {"a": _refused(500)}
    asked = _permissions(run, failing)
    await _run(run, store, first=True)
    async with store.factory.begin() as db:   # the first run was hours ago
        await db.execute(text("UPDATE sharepoint_drive_delta SET updated_at = now() - interval '8 hours'"))
        await db.execute(text("UPDATE snapshots SET created_at = created_at - interval '8 hours'"))
    failing.clear()
    run.site.put("g", "g2")
    if held:
        run.site.downloads = {"g": _lost}
    step, cancelled = getattr(run.worker, cancelled_after), []

    async def then_cancelled(*args, **more):
        result = await step(*args, **more)
        async with store.factory.begin() as db:   # what the job service does
            sid = str(run.scope.snapshot_id)
            job = (await db.get(models.Snapshot, sid)).job_id
            await cancel_copy_work(db, job_id=job, reason="job_cancelled")
            await db.execute(text("UPDATE jobs SET status = 'CANCELLED' WHERE id = :j"), {"j": job})
            await db.execute(text("UPDATE snapshots SET status = 'FAILED', extra_data = (COALESCE(extra_data::jsonb, '{}') || "
                                  "jsonb_build_object('cancelled_at', now()::text))::json WHERE id = :s"), {"s": sid})
            await give_cursors_back(db, [sid])
        cancelled.append(sid)
        return result

    async def cancelled_run(**turn):
        with bw._cursor_run(run.scope.snapshot_id):   # as the worker sets it around every handler
            try:
                return await turn_of(**turn)
            except ChatCatalogueWorkLeaseMoved:       # a write of the cancelled turn was refused: the runner ends it here,
                assert cancelled                      # and no other turn follows (test_cancel_with_provider_work_postgres)

    turn_of = run.turn
    with monkeypatch.context() as patch:
        patch.setattr(run.worker, cancelled_after, then_cancelled, raising=False)
        patch.setattr(run, "turn", cancelled_run)
        patch.setattr("test_files_left_out_are_named_postgres._settled", lambda *a: _nothing())   # its status stays
        await _run(run, store)
    async with store.factory() as db:
        snapshot = await db.get(models.Snapshot, cancelled[0])
        works = {row.state for row in await db.scalars(select(models.ProviderWork))}
        assert (snapshot.status.value, (await db.get(models.Job, snapshot.job_id)).status.value, works) == ("FAILED", "CANCELLED", {"CANCELLED"})
        assert snapshot.extra_data["cancelled_at"]
    run.site.downloads = {}
    asked.clear()
    third = await _run(run, store)
    assert "a" in asked and third.permissions["a"] == [{"id": "of-a"}] and (third.status, third.gaps) == ("COMPLETED", {})


async def _nothing():
    return None
