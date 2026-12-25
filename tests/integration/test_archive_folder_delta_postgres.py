"""Archive folder repair through the real worker and isolated PostgreSQL ledger."""
import asyncio
from collections import Counter

import pytest
from sqlalchemy import select

from shared.graph_client import _prefer
from shared.models import ArchiveFolderWork as Folder
from shared.provider_read import ProviderReadError
from test_archive_capture_postgres import BASE, capture
from test_archive_receipt_regressions import worker_module
from test_archive_runner_postgres import Source, archive, run, settings, store

pytestmark = pytest.mark.integration


class ShortFolders(Source):
    """Two ordinary reads agree on an incomplete set. Each folder has its own delta."""
    def __init__(self, modes):
        super().__init__()
        self.modes = modes
        self.probes = Counter()
        self.reads = Counter()
        self.proofs = Counter()

    async def _get(self, url, params=None, on_activity=None, *, on_page=None):
        if url == BASE:
            folders = [{'id': key, 'displayName': 'Duplicate', 'totalItemCount': 2,
                        'childFolderCount': 0} for key in self.modes]
            return await on_page({'value': folders}, url)
        key = url[len(BASE) + 1:].split('/')[0]
        mode = self.modes[key]
        if not on_page:
            if mode == 'missing':
                raise ProviderReadError('metadata_missing', status=404)
            return {'id': key, 'totalItemCount': 2}
        first, second = [{'id': key + suffix, 'changeKey': 'a', 'type': 'IPM.Note', 'size': 3}
                         for suffix in ['-1', '-2']]
        if 'track-changes' in _prefer().get('Prefer', ''):      # as measured: every page has a deltaLink, an empty one is the last
            self.proofs[key] += 'token' not in url
            return await on_page({'value': [] if 'token' in url else [first, second] if mode in ('shortfall', '404') else [first],
                                  '@odata.deltaLink': f'{BASE}/{key}/items?$deltatoken=t'}, url)
        if url.endswith('/items'):
            self.reads[key] += 1
            if mode == 'mixed_failure':
                raise ProviderReadError('folder_read', status=403 if self.reads[key] == 1 else 404)
            if mode in ('404', '403'):
                raise ProviderReadError('folder_read', status=int(mode))
            if mode == 'first_lost' and self.reads[key] == 1:
                first['id'] = 'earlier'
            return await on_page({'value': [first]}, url)
        assert url == f'{BASE}/{key}/items/delta'
        self.probes[key] += 1
        if mode == 'throttled':
            raise ProviderReadError('throttled', status=429, retry_after=30)
        if mode == 'denied':
            raise ProviderReadError('folder_read', status=403)
        if mode == 'changed':
            first['changeKey'] = 'b'
        if mode == 'replaced':
            first['id'] = 'replacement'
        if mode == 'moved':
            first['parentFolderId'] = 'foreign'
        if mode == 'deleted':
            second['@removed'] = {}
        if mode == 'no_end':
            return await on_page({'value': [first, second]}, url)
        if mode == 'foreign':
            return await on_page({'value': [first, second], '@odata.nextLink': BASE + '/other/items/delta?p=1'}, url)
        nxt = url + '?p=2'
        await on_page({'value': [first], '@odata.nextLink': nxt}, url)
        if mode == 'truncated':
            return  # Adapter returned early after a valid next link.
        if mode == 'crash':
            raise asyncio.CancelledError
        if mode == 'loop':
            return await on_page({'value': [second], '@odata.nextLink': nxt}, nxt)
        final = f"{BASE}('{key}')/items/delta?$deltatoken=a"
        await on_page({'value': [] if mode == 'short' else [second], '@odata.deltaLink': final}, nxt)


async def test_reported_distribution_and_imported_404s_get_real_receipts(store, monkeypatch):
    modes = {**{f'c{i}': 'missing' if i < 13 else 'shortfall' for i in range(42)},
             'calendar': 'shortfall', 'imported1': '404', 'imported2': '404'}
    source = ShortFolders(modes)
    result, snapshot, stats = await run(store, monkeypatch, source)
    assert result['files_failed'] == snapshot.delta_tokens_json['folders_failed'] == 0
    assert result['item_count'] == sum(stats['batches']) == 90
    assert snapshot.delta_tokens_json['scopes_delta_verified'] == 45
    assert source.probes == Counter(modes.keys())
    assert set(source.reads.values()) == {2}
    assert source.proofs == Counter(key for key, mode in modes.items() if mode != 'missing')       # without a count there is nothing to prove
    async with store.factory() as db:
        rows = (await db.scalars(select(Folder).where(Folder.snapshot_id == snapshot.id,
            Folder.phase == 'items'))).all()
    assert len(rows) == 45
    assert all(row.evidence['delta_repair']['outcome'] == 'verified' and
               row.observed_count == row.declared_count == 2 for row in rows)


async def test_inconclusive_delta_never_overrides_a_gap_or_leaks_work(store, monkeypatch):
    modes = ['changed', 'replaced', 'moved', 'deleted', 'no_end', 'denied', 'foreign',
             'loop', 'first_lost', 'short', 'truncated', '403', 'mixed_failure']
    source = ShortFolders({key: key for key in modes})
    result, snapshot, stats = await run(store, monkeypatch, source)
    # 'short' (Microsoft's own complete delta still short) is recorded, not failed; every inconclusive delta and every other
    # refusal stays a failed folder. What a delta that was read to its end names is stored all the same, and so is what
    # only the first listing named.
    more = {'changed': 1, 'replaced': 2, 'first_lost': 2}
    assert result['files_failed'] == len(modes) - 1
    assert result['item_count'] == sum(stats['batches']) == len(modes) - 2 + sum(more.values())
    assert source.probes == Counter(modes[:-2])
    assert snapshot.delta_tokens_json['folders_failed'] == len(modes) - 1
    assert snapshot.delta_tokens_json['folders_noted'] == 1
    async with store.factory() as db:
        row = await db.scalar(select(Folder).where(Folder.snapshot_id == snapshot.id,
            Folder.folder_id == 'truncated', Folder.phase == 'items'))
    assert row.evidence['delta_repair']['reason'] == 'missing_terminal_page'


async def test_interrupted_delta_is_atomic_and_has_a_finite_resume_budget(store):
    graph = ShortFolders({'f': 'crash'})
    ledger = await capture(store)
    walker = archive._DurableArchiveWalker(graph, ledger, settings(), lambda: None)
    await walker.run()
    await ledger.repair(graph._get)
    await walker.run()
    await ledger.verify_repair_counts(graph._get)
    for _ in range(2):
        with pytest.raises(asyncio.CancelledError):
            await ledger.reconcile_short_folders(graph)
        await ledger.recover()
        assert len(await ledger.manifest_batch()) == 1
    assert not await ledger.reconcile_short_folders(graph)
    assert graph.probes['f'] == 2
    assert (await ledger.summary())['folders_failed'] == 1


@pytest.mark.parametrize('mode', ['hidden', 'changed', 'moved', 'blocked_child'])
async def test_recovered_child_needs_its_own_census_and_a_consistent_parent(store, monkeypatch, mode):
    class Tree(Source):
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            parent = {'id': 'p', 'childFolderCount': 2, 'totalItemCount': 0}
            visible = {'id': 'v', 'parentFolderId': 'p', 'totalItemCount': 1, 'childFolderCount': 0}
            if url == BASE:
                return await on_page({'value': [parent]}, url)
            if url == BASE + '/p':
                return parent
            if url.endswith('/childFolders'):
                return await on_page({'value': [visible]}, url)
            if url.endswith('/childFolders/delta'):
                assert params['includeHiddenFolders'] == 'true'
                kids = [visible, dict(visible, id='h', isHidden=True), dict(visible, id='g', parentFolderId='other')]
                if mode == 'changed':
                    kids[0]['totalItemCount'] = 2
                if mode == 'moved':
                    kids.append(dict(visible, parentFolderId='other'))
                return await on_page({'value': kids, '@odata.deltaLink': url + '?token=end'}, url)
            if url == BASE + '/p/items':
                return await on_page({'value': []}, url)
            if mode == 'blocked_child' and url == BASE + '/h/items':
                raise ProviderReadError('forbidden', status=403)
            assert url in (BASE + '/v/items', BASE + '/h/items')
            return await super()._get(url, params, on_activity, on_page=on_page)

    result, snapshot, stats = await run(store, monkeypatch, Tree(count=1))
    assert result['files_failed'] == int(mode != 'hidden')
    assert result['item_count'] == sum(stats['batches']) == (2 if mode == 'hidden' else 1)


async def test_next_partial_has_folder_level_evidence_for_the_whole_report(store, monkeypatch, worker_module):
    from test_audit_batch_children_in_progress_postgres import _as as audit
    from shared.models import SnapshotStatus

    # A delta cut short keeps 42 folders failed ('short', a complete delta still short, is recorded).
    source = ShortFolders({f'c{i}': 'truncated' for i in range(42)})
    result, snapshot, _ = await run(store, monkeypatch, source)
    assert result['files_failed'] == 42
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'archive-folder-fixture'
    assert await worker._complete_archive_snapshot(snapshot, result)
    assert snapshot.status == SnapshotStatus.PARTIAL
    monkeypatch.setattr(audit, 'async_session_factory', store.factory)
    body = await audit.get_batch_children(str(snapshot.job_id))
    checks = body['resources'][0]['archiveGaps']
    assert not checks['folder_checks_truncated']
    assert len({row['scope'] for row in checks['folder_checks']}) == 42
    for row in checks['folder_checks']:
        assert row['phase'] == 'items'
        assert row['path'] == 'Duplicate'
        assert row['declared'] == 2
        assert row['observed'] == row['first_observed'] == 1
        assert row['delta_outcome'] == 'unconfirmed'
        assert row['delta_reason'] == 'missing_terminal_page'
        assert 'folder_id' not in row
        assert 'url' not in row


async def test_large_folder_with_one_hole_only_adds_the_missing_item(store):
    import os
    import time
    total = int(os.getenv('ARCHIVE_REPAIR_TEST_ROWS', '10001'))
    assert total > 10000
    graph_calls = Counter()

    class Large(Source):
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            folder = {'id': 'large', 'totalItemCount': total, 'childFolderCount': 0}
            if url == BASE:
                return await on_page({'value': [folder]}, url)
            if url == BASE + '/large':
                return folder
            if 'track-changes' in _prefer().get('Prefer', ''):
                graph_calls['proof'] += 1
                start = int(url.partition('=')[2] or 0)
                end = min(total, start + 200)
                return await on_page({'value': [{'id': f'i{i}', 'changeKey': 'a', 'size': 3, 'type': 'IPM.Note'} for i in range(start, end)],
                                      '@odata.deltaLink': f'{BASE}/large/items?$deltatoken={end}'}, url)
            delta = url.endswith('/delta')
            graph_calls['delta' if delta else 'ordinary'] += 1
            n = total if delta else total - 1
            size = 200 if delta else 1000
            for offset in range(0, n, size):
                values = [{'id': f'i{i}', 'changeKey': 'a', 'size': 3, 'type': 'IPM.Note'}
                          for i in range(offset, min(n, offset + size))]
                page = {'value': values}
                if offset + size < n:
                    page['@odata.nextLink'] = url + '?p=' + str(offset + size)
                elif delta:
                    page['@odata.deltaLink'] = url + '?token=end'
                await on_page(page, url if not offset else url + '?p=' + str(offset))

    ledger = await capture(store)
    graph = Large()
    walker = archive._DurableArchiveWalker(graph, ledger, settings(), lambda: None)
    await walker.run()
    await ledger.repair(graph._get)
    await walker.run()
    await ledger.verify_repair_counts(graph._get)
    assert (await ledger.summary(census_only=True))['folders_failed'] == 1
    started = time.monotonic()
    await ledger.reconcile_short_folders(graph)
    elapsed = time.monotonic() - started
    await ledger.reconcile_short_folders(graph)
    summary = await ledger.summary()
    print({'folder_rows': total, 'missing': 1, 'repair_seconds': round(elapsed, 2)})
    assert summary['folders_failed'] == 0
    assert summary['items_enumerated'] == total
    assert summary['files_failed'] == total  # Discovery never replaces storage receipts.
    assert graph_calls == {'ordinary': 2, 'delta': 1, 'proof': -(-total // 200) + 1}


async def test_throttle_does_not_publish_or_retry_inside_the_same_turn(store):
    ledger = await capture(store)
    graph = ShortFolders({'f': 'throttled'})
    walker = archive._DurableArchiveWalker(graph, ledger, settings(), lambda: None)
    await walker.run()
    await ledger.repair(graph._get)
    await walker.run()
    await ledger.verify_repair_counts(graph._get)
    with pytest.raises(ProviderReadError) as throttle:
        await ledger.reconcile_short_folders(graph)
    assert throttle.value.retry_after == 30
    assert graph.probes['f'] == 1
    assert len(await ledger.manifest_batch()) == 1
    graph.modes['f'] = 'shortfall'
    await ledger.recover()
    await ledger.reconcile_short_folders(graph)
    assert len(await ledger.manifest_batch()) == 2
    assert graph.probes['f'] == 2
    assert (await ledger.summary())['folders_failed'] == 0


async def test_repeated_descriptor_cannot_clear_an_earlier_version_conflict(store):
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'f', 'childFolderCount': 0, 'totalItemCount': 1}]}, BASE)
    scope = await ledger.claim_scope()
    rows = [{'id': 'i', 'changeKey': version, 'size': 3} for version in ['a', 'b', 'b']]
    await ledger.page(scope, {'value': rows}, scope['next_url'])
    item, = await ledger.manifest_batch()
    assert item['state'] == 'failed'
    assert item['gap_kind'] == 'source_changed'
