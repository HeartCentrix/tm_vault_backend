"""Active archive writer: paged synthetic providers, real durable receipts."""
import asyncio
import base64
import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID
import pytest
from sqlalchemy import select
import test_chat_catalogue_postgres as _catalogue
from test_archive_capture_postgres import ArchiveFence, ArchiveCapture, content_row
from shared import models

store = _catalogue.store

spec = importlib.util.spec_from_file_location('durable_archive_test', Path(__file__).resolve().parents[2] / 'workers/backup-worker/archive_backup.py')
archive = importlib.util.module_from_spec(spec)
spec.loader.exec_module(archive)
pytestmark = pytest.mark.integration


def settings():
    return SimpleNamespace(ARCHIVE_GRAPH_VERSION='beta', ARCHIVE_IMPORT_TIMEOUT_S=30,
        ARCHIVE_FOLDER_CONCURRENCY=3, ARCHIVE_EXPORT_CONCURRENCY=2,
        ARCHIVE_LOCATION_PROBE_CALLS=0, ARCHIVE_MAX_FOLDER_FAILURES=100,
        ARCHIVE_LIVENESS_PROBE_S=30, ARCHIVE_ITEM_PAGE_SIZE=50, ARCHIVE_FOLDER_PAGE_SIZE=50)


async def setup(store):
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        resource = await db.get(models.Resource, store.resource)
        resource.external_id = 'MBX:Primary'
        resource.type = models.ResourceType.USER_ARCHIVE
        resource.extra_data = {}
        snapshot = await db.get(models.Snapshot, scope.snapshot_id)
        snapshot.extra_data = {}
        tenant = await db.get(models.Tenant, store.tenant)
    fence = ArchiveFence(snapshot.id, snapshot.job_id, resource.id, tenant.id, 0, 0)
    return resource, snapshot, tenant, fence


class Source:
    client_id = 'synthetic'
    def __init__(self, *, count=45, gaps=0):
        self.count, self.gaps = count, gaps
        self.active = self.peak = self.calls = 0
    async def _get(self, url, params=None, on_activity=None, *, on_page=None):
        if on_page is None:
            return {'id': url.rsplit('/', 1)[-1], 'childFolderCount': 1 if self.gaps else 0}
        self.active += 1
        self.peak = max(self.peak, self.active)
        self.calls += 1
        try:
            await asyncio.sleep(0)
            if url.endswith(('/folders', '/childFolders')):
                assert params["includeHiddenFolders"] == "true"
            if url.endswith('/folders'):
                values = [{'id': f'f{x}', 'displayName': 'Duplicate name', 'childFolderCount': 1 if self.gaps else 0}
                    for x in range(self.gaps or 1)]
            elif url.endswith('/childFolders'):
                values = []
            else:
                folder = url.split('/')[-2]
                values = [{'id': f'{folder}-{i:08}', 'changeKey': 'a', 'size': 3, 'type': 'IPM.Note'}
                    for i in range(1 if self.gaps else self.count)]
            for start in range(0, len(values), 50):
                current_url = url if start == 0 else url + f'?page={start}'
                page = {'value': values[start:start + 50]}
                if start + 50 < len(values):
                    page['@odata.nextLink'] = url + f'?page={start + 50}'
                await on_page(page, current_url)
            if not values:
                await on_page({'value': []}, url)
        finally:
            self.active -= 1


async def run(store, monkeypatch, source, *, pause=0):
    resource, snapshot, tenant, fence = await setup(store)
    stats = {'export_active': 0, 'peak': 0, 'batches': []}
    async def export(graph, url, ids, **kwargs):
        assert len(ids) <= 20
        stats['batches'].append(len(ids))
        stats['export_active'] += 1
        stats['peak'] = max(stats['peak'], stats['export_active'])
        return {'value': [{'itemId': iid, 'changeKey': 'a', 'data': base64.b64encode(b'abc').decode()} for iid in ids]}
    monkeypatch.setattr('shared.archive_provider.export_items', export)
    from contextlib import asynccontextmanager
    @asynccontextmanager
    async def export_spooled(*args, **kwargs):
        yield await export(*args, **kwargs)
    monkeypatch.setattr('shared.archive_provider.export_items_spooled', export_spooled)
    async def persist(pairs):
        await asyncio.sleep(pause)
        ledger = ArchiveCapture(store.factory, fence)
        ledger.generation = UUID(snapshot.extra_data['archive_capture']['generation'])
        receipts = await ledger.commit_rows([content_row(store, ledger, iid=item['id']) for item, _ in pairs])
        stats['export_active'] -= 1
        return receipts
    result = await archive.run_archive_backup(source, resource, snapshot, tenant, settings=settings(),
        archive_fence=fence, capture_factory=store.factory, persist_batch=persist)
    return result, snapshot, stats


async def test_fixed_pool_holds_slots_through_slow_upload_and_receipt(store, monkeypatch):
    source = Source(count=205)
    result, snapshot, stats = await run(store, monkeypatch, source, pause=.02)
    assert result['item_count'] == 205 and result['files_failed'] == 0
    assert result['bytes_total'] == 615 and result['bytes_added'] == 615
    assert stats['peak'] <= 2 and source.peak <= 3
    assert max(stats['batches']) == 20 and sum(stats['batches']) == 205
    assert snapshot.delta_tokens_json['folders_failed'] == 0


async def test_36_known_folder_gaps_remain_partial_at_full_item_count(store, monkeypatch):
    result, snapshot, stats = await run(store, monkeypatch, Source(gaps=36))
    assert result['item_count'] == 36
    assert result['files_failed'] == 36
    assert snapshot.delta_tokens_json['folders_failed'] == 36
    assert len(snapshot.delta_tokens_json['folder_failures']) == 20
    assert snapshot.delta_tokens_json['folder_failures_truncated']


async def test_page_commit_survives_process_cancel_without_false_completion(store, monkeypatch):
    resource, snapshot, tenant, fence = await setup(store)
    class Interrupted(Source):
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            await on_page({'value': [{'id': 'f', 'childFolderCount': 0}], '@odata.nextLink': url + '?page=2'}, url)
            raise asyncio.CancelledError
    with pytest.raises(asyncio.CancelledError):
        await archive.run_archive_backup(Interrupted(), resource, snapshot, tenant, settings=settings(),
            archive_fence=fence, capture_factory=store.factory)
    async with store.factory() as db:
        snap = await db.get(models.Snapshot, snapshot.id)
        assert snap.status == models.SnapshotStatus.IN_PROGRESS
    ledger = ArchiveCapture(store.factory, fence)
    await ledger.begin('https://graph.microsoft.com/beta/admin/exchange/mailboxes/MBX:Primary/folders',
                       archive.archive_source_visibility(Source()))
    scope = await ledger.claim_scope()
    assert scope['phase'] == 'root'
    assert scope['next_url'].endswith('?page=2')


async def _backend_sleeping(store):
    from sqlalchemy import text
    async with store.factory() as db:
        return await db.scalar(text("SELECT count(*) FROM pg_stat_activity WHERE query LIKE 'SELECT pg_sleep(30)%' "
                                    "AND state='active' AND pid<>pg_backend_pid()"))


async def test_stall_guard_fires_while_a_stuck_statement_holds_the_snapshot_row(store, monkeypatch):
    """A classify statement ran for hours holding the snapshot row FOR UPDATE; the guard
    first locked that same row, so it waited behind the statement and never fired. The guard must
    fire on the run's own progress clock, cancel the statement and end the turn with the step named."""
    from sqlalchemy import text
    monkeypatch.setenv('ARCHIVE_APP_LEASE', 'false')
    async def stuck(self, prior_id, **kwargs):
        async with self.factory.begin() as db:
            await self.lock(db)
            await db.execute(text('SELECT pg_sleep(30)'))
    monkeypatch.setattr(ArchiveCapture, 'classify', stuck)
    resource, snapshot, tenant, fence = await setup(store)
    fast = settings()
    fast.ARCHIVE_LIVENESS_PROBE_S, fast.ARCHIVE_STALL_ABORT_S = 0.2, 1.5
    started = asyncio.get_running_loop().time()
    with pytest.raises(archive.EnumerationFailed, match='archive classify exceeded'):
        await asyncio.wait_for(archive.run_archive_backup(Source(count=5), resource, snapshot, tenant,
            settings=fast, archive_fence=fence, capture_factory=store.factory), 15)
    assert asyncio.get_running_loop().time() - started < 10
    for _ in range(20):
        if not await _backend_sleeping(store):
            break
        await asyncio.sleep(.1)
    assert not await _backend_sleeping(store)      # the stuck statement was cancelled in Postgres


async def test_archive_phases_report_their_step_to_resource_progress(store, monkeypatch):
    """resource_stalled showed step=start api=- for the whole post-census phase: the archive names
    each phase (census, classify with done/total, export, finalize)."""
    from shared import resource_progress
    monkeypatch.setenv('ARCHIVE_APP_LEASE', 'false')
    steps = []
    real = resource_progress.progress
    def record(step=None, **kwargs):
        if step and (not steps or steps[-1][0] != step):
            steps.append((step, kwargs.get('total')))
        return real(step, **kwargs)
    monkeypatch.setattr(resource_progress, 'progress', record)
    handle = resource_progress.begin_turn('archive-progress-test', snapshot='s', type='USER_ARCHIVE', name='A')
    try:
        result, _, _ = await run(store, monkeypatch, Source(count=205))
        assert resource_progress.current().done == 205     # export: stored of the census
    finally:
        resource_progress.end_turn(handle)
    assert result['item_count'] == 205
    names = [s for s, _ in steps]
    order = ['archive census', 'archive repair', 'archive classify', 'archive export', 'archive finalize']
    assert [n for n in names if n in order] == order, names
    assert ('archive classify', 205) in steps


async def test_a_timed_out_classify_statement_ends_the_turn_with_a_clear_reason(store, monkeypatch):
    """ARCHIVE_STATEMENT_TIMEOUT_S bounds the heavy classify/overlay statements (SET LOCAL, these
    transactions only); a statement that hits it ends the turn as a retryable EnumerationFailed
    naming the step instead of an anonymous database error."""
    monkeypatch.setenv('ARCHIVE_APP_LEASE', 'false')
    real = ArchiveCapture.classify
    async def classify(self, *args, **kwargs):
        monkeypatch.setenv('ARCHIVE_STATEMENT_TIMEOUT_S', '0.001')    # start/baseline are bounded too
        return await real(self, *args, **kwargs)
    monkeypatch.setattr(ArchiveCapture, 'classify', classify)
    resource, snapshot, tenant, fence = await setup(store)
    with pytest.raises(archive.EnumerationFailed, match='archive classify exceeded') as caught:
        await archive.run_archive_backup(Source(count=205), resource, snapshot, tenant, settings=settings(),
            archive_fence=fence, capture_factory=store.factory)
    assert getattr(caught.value, 'retryable', True) is not False


async def test_analyze_waits_out_a_busy_table_instead_of_classifying_on_stale_statistics(store, caplog):
    """TM 2026-12-19 (user F): ANALYZE archive_item_work lost its 5 s lock wait (55P03; every user's archive
    starts at :52 and ANALYZEs the same table), was skipped, and classify ran 30 min on 1-row estimates
    until the statement timeout failed the run. A busy table is waited for (bounded), not skipped."""
    from sqlalchemy import text
    resource, snapshot, tenant, fence = await setup(store)
    ledger = ArchiveCapture(store.factory, fence)
    async with store.factory() as db:
        before = await db.scalar(text("SELECT analyze_count FROM pg_stat_user_tables WHERE relname='archive_item_work'"))
    held = asyncio.Event()

    async def other_analyze():   # another user's ANALYZE holding the table's ShareUpdateExclusiveLock for 7 s
        async with store.factory.begin() as db:
            await db.execute(text('LOCK TABLE archive_item_work IN SHARE UPDATE EXCLUSIVE MODE'))
            held.set()
            await asyncio.sleep(7)
    blocker = asyncio.create_task(other_analyze())
    await held.wait()
    caplog.set_level('INFO')
    await ledger._analyze()
    await blocker
    assert 'ANALYZE archive_item_work skipped' not in caplog.text
    for _ in range(50):   # the statistics collector reports asynchronously
        async with store.factory() as db:
            after = await db.scalar(text("SELECT analyze_count FROM pg_stat_user_tables WHERE relname='archive_item_work'"))
        if after > before:
            break
        await asyncio.sleep(0.2)
    assert after > before


async def test_a_timed_out_classify_hands_the_turn_back_twice_before_failing(store, monkeypatch):
    """A classify statement timeout is ours (statistics, load), not the archive's: the provider turn is
    handed back and retried (each retry ANALYZEs first). Only the third timeout of one backup fails it."""
    from uuid import uuid4
    from shared import provider_runtime as runtime
    monkeypatch.setenv('ARCHIVE_APP_LEASE', 'false')
    real = ArchiveCapture.classify
    async def classify(self, *args, **kwargs):
        monkeypatch.setenv('ARCHIVE_STATEMENT_TIMEOUT_S', '0.001')
        try:
            return await real(self, *args, **kwargs)
        finally:
            monkeypatch.delenv('ARCHIVE_STATEMENT_TIMEOUT_S')
    monkeypatch.setattr(ArchiveCapture, 'classify', classify)
    resource, snapshot, tenant, fence = await setup(store)
    execution = runtime.ProviderExecution(store.factory, SimpleNamespace(work_id=uuid4()))
    marker = runtime._EXECUTION.set(execution)
    try:
        for _ in range(2):
            with pytest.raises(runtime.ProviderTurnDeferred):
                await archive.run_archive_backup(Source(count=205), resource, snapshot, tenant, settings=settings(),
                    archive_fence=fence, capture_factory=store.factory)
        with pytest.raises(archive.EnumerationFailed, match='archive classify exceeded'):
            await archive.run_archive_backup(Source(count=205), resource, snapshot, tenant, settings=settings(),
                archive_fence=fence, capture_factory=store.factory)
    finally:
        await runtime._join_provider_tasks(execution)
        runtime._EXECUTION.reset(marker)


async def test_stall_guard_keeps_cancelling_a_run_that_swallowed_its_first_cancel(store, monkeypatch):
    """LIVENESS-AUDIT L11: the guard cancelled once and returned. A swallowed cancel (py3.11 wait_for, as
    in d280200's walker lanes) left the run unguarded, and the next hang lasted forever."""
    monkeypatch.setenv('ARCHIVE_APP_LEASE', 'false')
    async def stuck(self, prior_id, **kwargs):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            pass                            # the swallowed cancel
        await asyncio.Event().wait()       # and a later hang
    monkeypatch.setattr(ArchiveCapture, 'classify', stuck)
    resource, snapshot, tenant, fence = await setup(store)
    fast = settings()
    fast.ARCHIVE_LIVENESS_PROBE_S, fast.ARCHIVE_STALL_ABORT_S = 0.2, 1
    # asyncio.wait, not wait_for: a timeout must not hand the run the second cancel the guard owes it.
    run = asyncio.ensure_future(archive.run_archive_backup(Source(count=5), resource, snapshot, tenant,
        settings=fast, archive_fence=fence, capture_factory=store.factory))
    done, _ = await asyncio.wait({run}, timeout=8)
    if not done:
        run.cancel()
        await asyncio.wait({run}, timeout=2)
        pytest.fail("the run outlived the stall guard's one-shot cancel")
    with pytest.raises(archive.EnumerationFailed, match='archive classify exceeded'):
        run.result()


async def _run_behind_a_stuck_session(store, monkeypatch, fast):
    """After a worker restart, a statement from the previous process still held the snapshot
    row; the new run waited in begin() with no bound and no guard: resource_stalled step=start for hours."""
    from sqlalchemy import text
    monkeypatch.setenv('ARCHIVE_APP_LEASE', 'false')
    resource, snapshot, tenant, fence = await setup(store)
    async with store.factory.begin() as orphan:
        await orphan.execute(text('SELECT id FROM snapshots WHERE id=:s FOR UPDATE'), {'s': snapshot.id})
        started = asyncio.get_running_loop().time()
        with pytest.raises(archive.EnumerationFailed) as failed:
            await asyncio.wait_for(archive.run_archive_backup(Source(count=5), resource, snapshot, tenant,
                settings=fast, archive_fence=fence, capture_factory=store.factory), 15)
        assert asyncio.get_running_loop().time() - started < 10
    return str(failed.value)


async def test_a_stuck_session_holding_the_snapshot_ends_the_start_at_the_statement_bound(store, monkeypatch):
    monkeypatch.setenv('ARCHIVE_STATEMENT_TIMEOUT_S', '1')
    message = await _run_behind_a_stuck_session(store, monkeypatch, settings())
    assert message.startswith('archive start exceeded the') and 'statement limit' in message


async def test_the_stall_guard_watches_the_start_too(store, monkeypatch):
    monkeypatch.setenv('ARCHIVE_STATEMENT_TIMEOUT_S', '0')     # no statement bound: the guard decides
    fast = settings()
    fast.ARCHIVE_LIVENESS_PROBE_S, fast.ARCHIVE_STALL_ABORT_S = 0.2, 1.5
    message = await _run_behind_a_stuck_session(store, monkeypatch, fast)
    assert message.startswith('archive start exceeded') and 'without progress' in message


async def test_waiting_for_the_ownership_probe_cannot_disable_the_clock(store, monkeypatch):
    """A blocked connection or an unresponsive database precedes the SQL lock timeout."""
    resource, snapshot, tenant, fence = await setup(store)
    probe_started = asyncio.Event()
    probe_closed = asyncio.Event()

    async def stalled_start(self, *args):
        await asyncio.Event().wait()

    async def stalled_probe(self, db):
        probe_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            probe_closed.set()

    monkeypatch.setattr(ArchiveCapture, 'begin', stalled_start)
    monkeypatch.setattr(ArchiveCapture, 'lock', stalled_probe)
    fast = settings()
    fast.ARCHIVE_LIVENESS_PROBE_S, fast.ARCHIVE_STALL_ABORT_S = 0.05, 0.4
    with pytest.raises(archive.EnumerationFailed, match='archive start exceeded'):
        await asyncio.wait_for(archive.run_archive_backup(Source(count=5), resource, snapshot, tenant,
            settings=fast, archive_fence=fence, capture_factory=store.factory), 2)
    assert probe_started.is_set() and probe_closed.is_set()
    async with store.factory() as db:
        assert (await db.get(models.Snapshot, snapshot.id)).status == models.SnapshotStatus.IN_PROGRESS


async def test_probe_deadline_rechecks_recent_progress_and_allows_a_clean_finish(store, monkeypatch):
    """A control connection can stall while the writer continues to make durable progress."""
    real_settings = settings
    real_lock = ArchiveCapture.lock
    real_begin = ArchiveCapture.begin
    blocked = asyncio.Event()
    ended = asyncio.Event()

    def fast(*args):
        cfg = real_settings(*args)
        cfg.ARCHIVE_LIVENESS_PROBE_S, cfg.ARCHIVE_STALL_ABORT_S = 0.05, 0.5
        return cfg

    async def begin(self, *args):
        self.test_writer = asyncio.current_task()
        await blocked.wait()
        while not ended.is_set():
            self.on_progress('archive baseline')
            await asyncio.sleep(0.05)
        return await real_begin(self, *args)

    async def lock(self, db):
        if getattr(self, 'test_writer', None) and asyncio.current_task() != self.test_writer and not blocked.is_set():
            blocked.set()
            try:
                await asyncio.Event().wait()
            finally:
                ended.set()
        return await real_lock(self, db)

    monkeypatch.setattr(ArchiveCapture, 'lock', lock)
    monkeypatch.setattr(ArchiveCapture, 'begin', begin)
    monkeypatch.setattr(sys.modules[__name__], 'settings', fast)
    monkeypatch.setenv("ARCHIVE_APP_LEASE", "false")
    result, _, _ = await asyncio.wait_for(run(store, monkeypatch, Source(count=5)), 4)
    assert ended.is_set() and result['files_succeeded'] == 5 and result['files_failed'] == 0


class ShortArchiveRoot(Source):
    """Root and childFolders can both omit a child despite includeHiddenFolders."""
    def __init__(self):
        super().__init__(count=1)
        self.folders = []

    async def _get(self, url, params=None, on_activity=None, *, on_page=None):
        if url.endswith('/folders'):
            assert params['includeHiddenFolders'] == 'true'
            return await on_page({'value': [
                dict(id='visible', parentFolderId='root', childFolderCount=0, totalItemCount=1)
            ]}, url)
        if url.endswith('/folders/root'):
            return {'id': 'root', 'childFolderCount': 2}
        if url.endswith('/folders/delta'):
            assert params['includeHiddenFolders'] == 'true'
            return await on_page({'value': [
                dict(id='visible', parentFolderId='root', childFolderCount=0, totalItemCount=1),
                dict(id='omitted', parentFolderId='root', childFolderCount=0, totalItemCount=1,
                     displayName='Files', isHidden=True),
            ], '@odata.deltaLink': url + '?token=done'}, url)
        assert url.endswith('/items')
        self.folders.append(url.split('/')[-2])
        return await super()._get(url, params, on_activity, on_page=on_page)


async def test_short_archive_root_includes_delta_only_folder_in_export(store, monkeypatch):
    monkeypatch.setenv('ARCHIVE_APP_LEASE', 'false')
    source = ShortArchiveRoot()
    result, snapshot, stats = await run(store, monkeypatch, source)
    assert sorted(source.folders) == ['omitted', 'visible']
    assert result['item_count'] == 2 and result['files_failed'] == 0
    assert sum(stats['batches']) == 2
    async with store.factory() as db:
        rows = (await db.scalars(select(models.ArchiveFolderWork).filter_by(
            snapshot_id=snapshot.id, phase='items', folder_id='omitted'))).all()
        assert len(rows) == 1 and rows[0].state == 'complete'
        assert rows[0].display_path.endswith('/Files')
        assert rows[0].observed_count == 1


async def test_multi_page_archive_root_never_compares_just_the_last_page_to_parent(store, monkeypatch):
    class Paged(Source):
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            if url.endswith('/folders'):
                next_url = url + '?page=2'
                first = dict(id='visible', parentFolderId='root', childFolderCount=0)
                await on_page({'value': [first], '@odata.nextLink': next_url}, url)
                return await on_page({'value': [{**first, 'id': 'other'}]}, next_url)
            assert url.endswith('/items'), 'ordinary pagination must not make a partial parent comparison'
            return await super()._get(url, params, on_activity, on_page=on_page)

    monkeypatch.setenv('ARCHIVE_APP_LEASE', 'false')
    result, snapshot, stats = await run(store, monkeypatch, Paged(count=1))
    assert result['item_count'] == 2 and result['files_failed'] == 0
    assert sum(stats['batches']) == 2
