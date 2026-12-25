"""A site is cancelled while the real provider runner works on it, at every step around the end of the turn.

The cancel takes the turn's work row and lease at once, so whatever the turn writes next is refused and the turn ends with
"another worker turn owns this backup". That must be the end of it: no second turn, no message left, no cursor moved, and
the next backup holds everything."""
from __future__ import annotations

import asyncio
import copy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select, text

from cancel_fakes import job_service, ops, scheduler_sweep  # noqa: F401  (fixtures)
from test_archive_item_error_postgres import backup  # noqa: F401  (fixture)
from test_cancel_gives_cursors_back_postgres import LINK, SITE, STAMP, heartbeats, world  # noqa: F401
from test_chat_catalogue_entry_postgres import source_adapter  # noqa: F401  (fixture)
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_copy_worker_handoff_postgres import bw  # noqa: F401  (fixture)
from test_split_onedrive_interrupted_after_hand_out_postgres import run  # noqa: F401  (fixture)
from shared import lease, models, provider_runtime, provider_work, reconciler
from shared.copy_runtime import CopyWorkRunner
from shared.models import JobStatus, SnapshotStatus

pytestmark = pytest.mark.integration
ACTIVE = ("DRAINING", "WAITING", "RESUMING")


@pytest.fixture
async def rig(world, bw, monkeypatch, request):
    """The queue, ``workers`` real workers each with its runner, and Microsoft with one or two libraries."""
    options = {"workers": 1, "divided": False, "copies": True, **getattr(request, "param", {})}
    monkeypatch.setenv("PROVIDER_WORK_ENABLED", "true")
    monkeypatch.setenv("COPY_WORK_ENABLED", str(options["copies"]))
    monkeypatch.setattr(provider_runtime, "OWNERSHIP_RETRY_S", 0)
    ops, microsoft, factory = world.ops, world.microsoft, world.ops.store.factory
    lease._reset_registry()
    queue, dead, turns, ends, unreadable, unshared, asked = [], [], [], [], set(), set(), []

    async def publish(route, message, **_):
        queue.append(message)
    monkeypatch.setattr(bw.message_bus, "publish", publish)

    # Two libraries: "drive" with world's change log, "second" with a file of its own in every full read.
    names = ["drive", "second"] if options["divided"] else ["drive"]

    async def libraries(site):
        return [{"id": d, "name": d, "webUrl": f"https://fixture.example/sites/a/{d}"} for d in names]
    listed = microsoft.iter_sharepoint_site_all_drive_items

    async def items(site, tokens, holder, *, allowed_drive_ids):
        if allowed_drive_ids is None or "drive" in allowed_drive_ids:
            async for item in listed(site, tokens, holder, allowed_drive_ids=allowed_drive_ids):
                yield item
        if "second" in names and (allowed_drive_ids is None or "second" in allowed_drive_ids):
            if not tokens.get("second"):
                yield {**microsoft._file("other"), "_drive_id": "second", "_drive_name": "second"}
            holder["second"] = {"deltaLink": f"{LINK}1"}
    microsoft.list_sharepoint_site_drives, microsoft.iter_sharepoint_site_all_drive_items = libraries, items
    address = microsoft.get_download_url

    async def get_download_url(drive, key, **more):
        if key in unreadable:
            raise RuntimeError("Microsoft answered 503")
        return await address(drive, key, **more)
    microsoft.get_download_url = get_download_url

    async def list_file_permissions(drive, key):
        asked.append(key)
        if key in unshared:
            request = httpx.Request("GET", f"https://graph.invalid/drives/{drive}/items/{key}/permissions")
            raise httpx.HTTPStatusError("503", request=request, response=httpx.Response(503, request=request))
        return [{"id": f"of-{key}"}]
    microsoft.list_file_permissions = list_file_permissions

    pairs = []
    for n in range(options["workers"]):
        worker = world.worker if n == 0 else copy.copy(world.worker)
        worker.worker_id, worker._heartbeat = f"worker-{n}", SimpleNamespace(worker_uuid=uuid4())
        worker._provider_work_runner = None
        worker._should_partition_sharepoint = lambda drives: options["divided"]

        async def resume(claim, worker=worker):
            turns.append(claim.work_id)
            return await worker.resume_provider_work(claim)
        runner = provider_runtime.ProviderWorkRunner(factory, resume, worker._settle_provider_parent,
                                                     owner_id=worker._heartbeat.worker_uuid, renew_s=0.2)
        worker._provider_work_runner = SimpleNamespace(wake=lambda: None)
        pairs.append((worker, runner, CopyWorkRunner(factory, worker.resume_copy_workflow)))

    async def deliver():
        """The queue's part: a message whose handling fails comes back once, then it is a dead letter."""
        while queue:
            message = queue.pop(0)
            for again in (False, True):
                try:
                    await pairs[0][0].process_backup_message(dict(message))
                    break
                except Exception as exc:
                    ends.append(f"message: {type(exc).__name__}: {exc}")
                    if again:
                        dead.append(message)

    async def turn(runner):
        try:
            return await asyncio.wait_for(runner.run_once(), 60)
        except Exception as exc:        # as the runner's own loop: log it, go on with the next work
            ends.append(f"turn: {type(exc).__name__}: {exc}")
            return True

    async def work(rounds=15):
        """Everything the workers find to do, with every wait and lease run out in between."""
        for _ in range(rounds):
            await deliver()
            busy = [r for r in await asyncio.gather(*(turn(r) for _, r, _ in pairs)) if r is not None]
            for _, runner, copier in pairs:
                while await copier.run_once():
                    busy.append(1)
                try:
                    if await runner.settle_once():
                        busy.append(1)
                except Exception as exc:
                    ends.append(f"settlement: {type(exc).__name__}: {exc}")
            if not busy and not queue and not await open_work():
                return
            async with factory.begin() as db:
                past = datetime.now(timezone.utc) - timedelta(seconds=1)
                for row in await db.scalars(select(models.ProviderWork).where(
                        models.ProviderWork.state.in_(ACTIVE) | models.ProviderWork.parent_settle_pending)):
                    row.next_eligible_at = past
                    if row.lease_expires_at:
                        row.lease_expires_at = past

    async def open_work():
        async with factory() as db:
            return [(w.job_id, w.state, w.last_reason, w.parent_settle_pending) for w in await db.scalars(select(models.ProviderWork).where(
                models.ProviderWork.state.in_(ACTIVE) | models.ProviderWork.parent_settle_pending))]

    async def start():
        jid = await world.start()
        queue.append({"jobId": str(jid), "resourceId": str(world.rid), "type": "INCREMENTAL"})
        return jid

    async def cancel(jid):
        async with factory() as db:
            await ops.js.cancel_job(str(jid), db)
            await db.commit()

    async def point(jid):
        async with factory() as db:
            return await db.scalar(select(models.Snapshot).where(models.Snapshot.job_id == jid))

    yield SimpleNamespace(world=world, ops=ops, pairs=pairs, queue=queue, dead=dead, turns=turns, ends=ends, unreadable=unreadable,
                          unshared=unshared, asked=asked,
                          start=start, work=work, cancel=cancel, point=point, open_work=open_work, options=options,
                          sweep=scheduler_sweep(factory), deliver=deliver)
    lease._reset_registry()


async def finished(rig, jid):
    """Nothing is left of the cancelled job, and nobody will take it up again."""
    assert (await rig.ops.row(models.Job, jid)).status == JobStatus.CANCELLED
    assert await rig.open_work() == [] and rig.queue == [] and rig.dead == [], (jid, rig.ends)


async def parts_given_up(rig, sid):
    """A part of the cancelled run that nobody holds any more. The clean-up waits for it; the reconciler ends it."""
    await heartbeats(rig.ops)
    async with rig.ops.store.engine.begin() as db:
        await db.execute(text("CREATE TABLE IF NOT EXISTS work_dead_letter (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), "
                              "work_kind text, work_id uuid, reason text, last_payload json, created_at timestamptz DEFAULT NOW())"))
    seen = []
    for _ in range(20):
        async with rig.ops.store.factory.begin() as db:
            seen.append(sorted(map(tuple, await db.execute(text(
                "SELECT status, count(*) FROM snapshot_partitions WHERE snapshot_id = :s GROUP BY 1"), {"s": sid}))))
            if not {"QUEUED", "IN_PROGRESS"} & {status for status, _ in seen[-1]}:
                break
            await db.execute(text("UPDATE snapshot_partitions SET enqueued_at = enqueued_at - interval '61 minutes' WHERE snapshot_id = :s"), {"s": sid})
        async with rig.ops.store.factory() as db:
            stats = await reconciler.sweep_orphans(db)
            await db.commit()
        rig.queue += [{"messageType": "BACKUP_SHAREPOINT_PARTITION", "partitionId": p["id"]} for p in stats.requeue_payloads]
        await rig.work()
    async with rig.ops.store.factory() as db:
        letters = sorted(await db.scalars(text("SELECT reason FROM work_dead_letter")))
    print("PARTS", len(seen) - 1, "looks of the reconciler", seen[0], "->", seen[-1], "dead letters", letters)
    assert rig.dead == [] and await rig.open_work() == []


STEPS = [("_note_gaps", "before"), ("_settle_permissions", "before"), ("_settle_permissions", "after"),
         ("_verify_turn_owner", "before"), ("_verify_turn_owner", "during"), ("_keep_permissions_owed", "before"),
         ("_upsert_sharepoint_drive_delta", "before"), ("_upsert_sharepoint_drive_delta", "after"),
         ("complete_snapshot", "before"), ("complete_snapshot", "after"), ("update_job_status", "before"), ("update_job_status", "after")]


# (All 180 combinations of rig, case and step were run once, 2026-12-25; 68 never come to their step. These go through every branch.)
@pytest.mark.parametrize("rig, case", [({}, "one failed file"), ({"workers": 2}, "one failed file"), ({"copies": False}, "all read"),
                                       ({"divided": True, "workers": 2}, "owes permissions")], indirect=["rig"],
                         ids=["one worker, one failed file", "two workers, one failed file", "without copy work",
                              "divided, two workers, owes permissions"])
@pytest.mark.parametrize("step, when", STEPS, ids=lambda v: v)
async def test_a_site_cancelled_at_any_step_of_its_turn_is_over_at_once(rig, bw, monkeypatch, step, when, case):
    world, microsoft = rig.world, rig.world.microsoft
    microsoft.put("old")
    if case == "owes permissions":      # the first run could not read them, the cancelled one does
        rig.unshared.add("old")
    first = await rig.start()
    await rig.work()
    assert (await rig.point(first)).status == (SnapshotStatus.PARTIAL if rig.unshared else SnapshotStatus.COMPLETED), rig.ends
    rig.unshared.clear()
    await world.an_hour_passes()
    microsoft.put("new", "bad")
    if case == "one failed file":
        rig.unreadable.add("bad")
    before, jid, cancelled = await world.cursors(), await rig.start(), []
    rig.turns.clear(), rig.ends.clear()

    def patched(real):
        async def stepped(*args, **kwargs):
            if cancelled:
                return await real(*args, **kwargs)
            if when == "before":
                cancelled.append(len(rig.turns))
                await rig.cancel(jid)
                return await real(*args, **kwargs)
            result = await real(*args, **kwargs)
            cancelled.append(len(rig.turns))
            if when == "after":
                await rig.cancel(jid)
            else:                   # the caller's transaction holds the job: the cancel waits until it is committed
                waiting.append(asyncio.create_task(rig.cancel(jid)))
                await asyncio.sleep(0.2)
            return result
        return stepped
    waiting = []
    if hasattr(bw, step):
        monkeypatch.setattr(bw, step, patched(getattr(bw, step)))
    else:
        for worker, *_ in rig.pairs:
            monkeypatch.setattr(worker, step, patched(getattr(worker, step)))
    await rig.work()
    await asyncio.gather(*waiting)
    if not cancelled:
        pytest.skip("this run does not come to that step")
    print("ENDS", step, when, rig.options, case, rig.ends, "turns after the cancel", len(rig.turns) - cancelled[0])
    await finished(rig, jid)
    run = await rig.point(jid)
    kept = run is not None and run.status in (SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL)
    assert not kept or "cancelled_at" not in (run.extra_data or {})
    if not kept:
        assert run.status == SnapshotStatus.FAILED and run.extra_data["cancelled_at"]
        now = await world.cursors()     # none moved: each stands where it was, or was given back
        notes = {k for k in before[1] if k.startswith("permissions:")}      # they may name the cancelled run, but stay
        assert notes <= now[1].keys() and all(was.items() >= {k: v for k, v in is_now.items() if k not in notes}.items()
                                              for was, is_now in zip(before, now)), (before, now)
        assert len(rig.turns) - cancelled[0] <= (1 if rig.options["divided"] else 0)     # a sibling part may be under way
    if rig.options["divided"]:
        await parts_given_up(rig, run.id)
    await rig.sweep()
    assert (await rig.point(jid) is not None) == kept

    rig.unreadable.clear(), rig.asked.clear()
    after = await rig.start()
    await rig.work()
    assert (await rig.point(after)).status == SnapshotStatus.COMPLETED, rig.ends
    assert kept or case != "owes permissions" or "old" in rig.asked
    assert {"old", "new", "bad"} | ({"other"} if rig.options["divided"] else set()) <= await world.shown()


class ReadOnly(Exception):
    sqlstate = "25006"


@pytest.mark.parametrize("moment", ["before the run exists", "before its work is written", "while the database takes no writes"])
async def test_a_job_cancelled_while_its_message_is_taken_in_leaves_nothing(rig, monkeypatch, moment):
    """The message is kept while the database is away. When it is back the job is cancelled: the message has done its part."""
    ops, factory, worker = rig.ops, rig.ops.store.factory, rig.pairs[0][0]
    rig.world.microsoft.put("old")
    jid, tries = await rig.start(), []
    step = worker if moment == "before the run exists" else provider_work
    name = "create_snapshot" if moment == "before the run exists" else "ensure_work"
    real = getattr(step, name)

    async def first_cancelled(*args, **kwargs):
        tries.append(1)
        if len(tries) == 1:
            await rig.cancel(jid)
            if moment.startswith("while"):
                raise ReadOnly("cannot execute INSERT in a read-only transaction")
        return await real(*args, **kwargs)
    monkeypatch.setattr(step, name, first_cancelled)
    await rig.work()
    print("INTAKE", moment, rig.ends, "tries", len(tries))
    await finished(rig, jid)
    assert rig.turns == []
    async with factory.begin() as db:       # its lease runs out, unless this worker goes on renewing it
        await db.execute(text("UPDATE snapshots SET lease_expires_at = now() - interval '1 minute' WHERE lease_expires_at IS NOT NULL"))
    await lease.LeaseExtender(owner_id=worker._heartbeat.worker_uuid, session_factory=factory)._bump_once()
    await rig.sweep()
    assert await rig.point(jid) is None
    after = await rig.start()
    await rig.work()
    assert (await rig.point(after)).status == SnapshotStatus.COMPLETED and "old" in await rig.world.shown()
