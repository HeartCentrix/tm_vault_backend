"""One archive statement holds its snapshot row for longer than the provider lease
(1.1 M items: up to ARCHIVE_STATEMENT_TIMEOUT_S). The lease renewal keeps succeeding, the turn is not cancelled,
the worker's other snapshot keeps its lease, no reaper touches the archive (its visible lease looks hours
expired by then), and the transaction commits."""
import asyncio
import contextvars
from functools import partial
from uuid import uuid4

import pytest
from sqlalchemy import text, update
from unittest.mock import AsyncMock

import test_chat_catalogue_postgres as _catalogue
from test_provider_work_postgres import enqueue
from test_stale_snapshot_sweep_postgres import sweep
from shared import lease, models, reconciler
from shared import provider_work as work
from shared.archive_capture import ArchiveCapture, ArchiveFence, _bounded
from shared.provider_runtime import ProviderWorkRunner

store = _catalogue.store

pytestmark = pytest.mark.integration

LEASE_S, HOLD_S = 2, 5


async def test_archive_statement_longer_than_the_lease_keeps_its_turn(store, monkeypatch):
    monkeypatch.setenv('PROVIDER_WORK_ENABLED', 'true')     # the production default (reaper guards on)
    monkeypatch.setenv('PROVIDER_OWNED_LOCK_TIMEOUT_S', '0.5')
    monkeypatch.setattr(work, 'claim_due_work', partial(work.claim_due_work, lease_seconds=LEASE_S))
    renewals = []
    real_renew = work.renew_work

    async def renew(session, claim, **kw):
        result = await real_renew(session, claim, lease_seconds=LEASE_S)
        renewals.append(True)
        return result
    monkeypatch.setattr(work, 'renew_work', renew)

    owner = uuid4()
    await enqueue(store)
    other = (await store.new_scope()).snapshot_id
    async with store.factory.begin() as db:
        await db.execute(text('CREATE TABLE IF NOT EXISTS worker_heartbeats '
                              '(worker_id uuid PRIMARY KEY, last_seen_at timestamptz NOT NULL)'))
        await db.execute(update(models.Snapshot).where(models.Snapshot.id == other).values(
            status=models.SnapshotStatus.IN_PROGRESS, lease_owner_id=owner, lease_expires_at=None))
    extender = lease.LeaseExtender(owner_id=owner, session_factory=store.factory, interval_s=0.5,
                                   ttl_seconds=LEASE_S)
    seen = {}

    async def other_lease_live():
        async with store.factory() as db:
            return await db.scalar(text('SELECT lease_expires_at > clock_timestamp() FROM snapshots WHERE id=:o'),
                                   {'o': other})

    def outside_the_turn(coro):
        # Reapers run in the scheduler / reconciler: none of this turn's claim context.
        return asyncio.create_task(coro, context=contextvars.Context())

    async def reconcile():
        async with store.factory.begin() as db:
            await reconciler.sweep_orphans(db)

    async def resume(claim):
        lease.register('snapshots', claim.snapshot_id)
        async with store.factory() as db:
            snap = await db.get(models.Snapshot, claim.snapshot_id)
            job = await db.get(models.Job, claim.job_id)
            fence = ArchiveFence(snap.id, snap.job_id, snap.resource_id, job.tenant_id, snap.lease_token,
                                 job.lease_token, snapshot_owner=snap.lease_owner_id)
        seen['token'] = fence.snapshot_token
        ledger = ArchiveCapture(store.factory, fence)
        reapers = []
        async with store.factory.begin() as archive:
            await _bounded(archive)
            await ledger.lock(archive)
            # What a 30-min statement leaves visible: a lease that expired long ago, an old run.
            await archive.execute(text("UPDATE snapshots SET lease_expires_at=NOW()-interval '2 hours', "
                                       "started_at=NOW()-interval '3 hours' WHERE id=:s"), {'s': claim.snapshot_id})
            statement = asyncio.ensure_future(archive.execute(text('SELECT pg_sleep(:s)'), {'s': HOLD_S}))
            await asyncio.sleep(1)
            for _ in range(int((HOLD_S - 1.5) / 0.25)):
                seen.setdefault('other', []).append(await other_lease_live())
                await asyncio.sleep(0.25)
            # Reapers started while the row is held wait for it, then re-check their predicate.
            reapers.append(outside_the_turn(sweep(store)))
            await statement
        await outside_the_turn(reconcile())
        seen['swept'] = {**await reapers[0], **await outside_the_turn(sweep(store))}
        async with store.factory() as db:
            seen['after'] = await db.get(models.Snapshot, claim.snapshot_id)
        async with store.factory.begin() as db:
            await db.execute(update(models.Snapshot).where(models.Snapshot.id == claim.snapshot_id)
                             .values(status=models.SnapshotStatus.COMPLETED))
        lease.unregister('snapshots', claim.snapshot_id)
        return {'archive': 'done'}

    runner = ProviderWorkRunner(store.factory, resume, AsyncMock(), owner_id=owner, renew_s=0.5)
    lease.register('snapshots', other)
    await extender.start()
    try:
        result = await asyncio.wait_for(runner.run_once(), HOLD_S + 20)
    finally:
        await extender.stop()
        lease._reset_registry()

    assert result == {'archive': 'done'}                    # the turn ran to its end, not cancelled
    assert len(renewals) >= HOLD_S / 0.5 - 2                # renewal kept succeeding through the hold
    assert seen['other'] and all(seen['other'])            # the worker's other snapshot never lapsed
    assert seen['swept'] == {}                              # the scheduler's stale sweep stood down
    after = seen['after']
    assert after.status == models.SnapshotStatus.IN_PROGRESS and after.lease_token == seen['token']
    assert not (after.extra_data or {}).get('degraded_reason')
    async with store.factory() as db:
        row = await db.get(models.ProviderWork, (await db.scalar(text(
            'SELECT id FROM provider_work WHERE snapshot_id=:s'), {'s': after.id})))
    assert row.state == 'COMPLETED'                         # settled from a committed archive, not FAILED
