"""Recoverable Items of the Online Archive (policy backup_exchange_recoverable), through the real worker run, persist, final
gate and terminal publish. ``Dumpster`` answers as Microsoft answered two archives of our developer tenant on 2026-12-24:
the tree lies beside the archive's top folder, below the mailbox root, in no listing of the archive's folders. A listed folder
names the top folder, that one the mailbox root, whose child folders hold it (learn.microsoft.com/graph/
work-with-archive-mailboxes). There it is called ``archiverecoverableitemsroot``; the documentation says ``recoverableitemsroot``."""
from contextlib import asynccontextmanager
from types import SimpleNamespace
import asyncio

import pytest
from sqlalchemy import select, text

import test_archive_expanded_builds_postgres as builds
import test_archive_expanded_postgres as x
import test_archive_runner_postgres as runner
import test_archive_tm_gaps_postgres as tm_gaps
from shared.archive_capture import ArchiveCapture
from shared.models import SnapshotItem
from test_archive_expanded_postgres import AUX1, AUX2, MAIN, http, server_error, timeout
from test_archive_receipt_regressions import worker_module
from test_archive_runner_postgres import store

pytestmark = [pytest.mark.integration, pytest.mark.timeout(900)]

BOX = {'/Inbox': (MAIN, 40), '/Notes': (MAIN, 4)}
RI = {'Calendar Logging': [], 'Deletions': ['d1', 'd2', 'd3'], 'Purges': ['p1', 'p2'], 'SubstrateHolds': [], 'Versions': []}
NOTE = 'archive_recoverable_not_given'


class Dumpster(x.Expanded):
    """``recoverable``: mailbox -> {folder below Recoverable Items: its item ids}; a mailbox that is not in it shows none."""

    def __init__(self, tree=BOX, recoverable=None, *, well_known='archiverecoverableitemsroot', **changes):
        super().__init__(tree, **changes)
        self.recoverable = {MAIN: RI} if recoverable is None else recoverable
        self.well_known, self.root_name, self.exported, self.root_answered_by = well_known, 'Recoverable Items', [], {}

    def folder(self, box, path):
        folders = self.recoverable[box]
        return {'id': f'{self.tag(box)}-ri' + ''.join('.' + part for part in path.split('/') if part), 'type': None, 'isHidden': False,
                'displayName': path.rpartition('/')[2] or self.root_name, 'wellKnownName': None if path else self.well_known,
                'parentFolderId': f'{self.tag(box)}-root', 'parentMailboxUrl': box[:-len('/folders')],
                'childFolderCount': len([p for p in folders if p.rpartition('/')[0] == path]),
                'totalItemCount': len(folders.get(path, []))}

    async def _get(self, url, params=None, on_activity=None, *, on_page=None):
        box = url[:url.index('/folders') + len('/folders')]
        key, _, tail = url[len(box) + 1:].partition('/')
        root, tree = self.tag(box) + '-root', self.tag(box) + '-ri'
        if key != root and key.partition('.')[0] != tree:
            return await super()._get(url, params, on_activity, on_page=on_page)
        self.asked[url] += 1
        self.log.append((url, sorted((params or {}).items())))
        if url in self.fails:
            raise self.fails[url](url)
        if key == root:
            assert tail == 'childFolders' and params['includeHiddenFolders'] == 'true'
            served = self.root_answered_by.get(box, box)
            context = {'@odata.context': served.replace('/admin/', '/$metadata#admin/') + f"('{key}')/childFolders"} if served != box else {}
            beside = [{'id': f'{self.tag(served)}-{name}', 'displayName': name, 'wellKnownName': None, 'parentFolderId': root,
                       'childFolderCount': 0, 'totalItemCount': 9} for name in ('AllItems', 'Views')]
            return await on_page({'value': beside + ([self.folder(served, '')] if served in self.recoverable else []), **context}, url)
        path = key[len(tree) + 1:].replace('.', '/')
        folders = self.recoverable[box]
        if tail == 'childFolders':
            return await on_page({'value': [self.folder(box, p) for p in folders if p.rpartition('/')[0] == path]}, url)
        assert tail == 'items', url
        return await on_page({'value': [{'id': i, 'changeKey': 'a', 'size': 3, 'type': 'IPM.Note'} for i in folders.get(path, [])]}, url)


async def backup(store, monkeypatch, worker_module, source, recoverable=True, build='this'):
    """One backup: (result, snapshot, what the API says of it, {item id: (folder, source_mailbox, deleted)})."""
    from shared import azure_storage

    async def run(store, patch, source):
        resource, snapshot, tenant, fence = await runner.setup(store)

        async def export(graph, url, ids, **_):
            source.exported += ids
            return {'value': [{'itemId': i, 'changeKey': 'a', 'data': 'YWJj'} for i in ids]}

        @asynccontextmanager
        async def spooled(*args, **kwargs):
            yield await export(*args, **kwargs)

        async def upload(tenant_id, checksum, container, path, *args, **kwargs):
            return {'success': True, 'blob_path': path}
        patch.setattr('shared.archive_provider.export_items_spooled', spooled)
        patch.setattr(azure_storage, 'upload_blob_with_dedup', upload)
        manager = azure_storage.azure_storage_manager
        patch.setattr(manager, 'get_shard_for_resource', lambda *a: SimpleNamespace(backend_id=store.backend))
        patch.setattr(manager, 'get_container_name', lambda *a: 'archive')
        patch.setattr(manager, 'build_blob_path', lambda *parts: '/'.join(parts))
        result = await runner.archive.run_archive_backup(source, resource, snapshot, tenant, settings=runner.settings(), archive_fence=fence,
            capture_factory=store.factory, **({'recoverable': recoverable} if build == 'this' else {}))
        return result, snapshot, {}
    with builds.build(monkeypatch, build), monkeypatch.context() as patch:
        patch.setattr(tm_gaps, 'run', run)
        result, snapshot, api = await tm_gaps.finish(store, patch, worker_module, source)
    return result, snapshot, api, await rows(store, snapshot)


async def rows(store, snapshot):
    from shared.snapshot_reuse import items_scope
    async with store.factory() as db:
        found = await db.scalars(select(SnapshotItem).where(await items_scope(db, snapshot.id), SnapshotItem.item_type == 'ARCHIVE_ITEM'))
        return {i.external_id: (i.folder_path, i.extra_data.get('source_mailbox'), bool(i.is_deleted)) for i in found}


def dumped(stored):
    return {i for i, (_, mark, _) in stored.items() if mark == 'recoverable'}


def many(count, name='Deletions'):
    return {MAIN: {**RI, name: [f'{name}-{n}' for n in range(count)]}}


@pytest.mark.parametrize('well_known', ['archiverecoverableitemsroot', 'recoverableitemsroot', None], ids=['as answered', 'as documented', 'by name'])
async def test_the_archives_recoverable_items_are_backed_up_beside_its_folders(store, monkeypatch, worker_module, well_known):
    source = Dumpster(well_known=well_known)
    if well_known:      # Microsoft: match the well-known name, a display name can be another one
        source.root_name = 'Wiederherstellbare Elemente'
    result, snapshot, api, stored = await backup(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, x.gaps(api), result['item_count'], len(stored)) == ('COMPLETED', [], 49, 49)
    assert {i: stored[i] for i in dumped(stored)} == {
        **{i: ('/Recoverable Items/Deletions', 'recoverable', False) for i in ('d1', 'd2', 'd3')},
        **{i: ('/Recoverable Items/Purges', 'recoverable', False) for i in ('p1', 'p2')}}
    assert stored['i.Inbox.0'] == ('/Inbox', None, False)
    # What it costs: the three questions Microsoft documents, one listing of the tree, one per folder in it.
    assert [url[len(MAIN):] for url, _ in source.log if '-r' in url] == ['/M-root/childFolders', *sorted(
        ['/M-ri/items', '/M-ri/childFolders', *(f'/M-ri.{name}/items' for name in RI)], key=[url[len(MAIN):] for url, _ in source.log].index)]
    assert source.asked[MAIN] == source.asked[MAIN + '/M-top'] == 2      # once for the archive's own walk


async def test_a_policy_without_recoverable_items_asks_for_none(store, monkeypatch, worker_module):
    source = Dumpster()
    _, snapshot, api, stored = await backup(store, monkeypatch, worker_module, source, recoverable=False)
    assert snapshot.status.value == 'COMPLETED' and x.gaps(api) == [] and len(stored) == 44 and not dumped(stored)
    assert [url for url, _ in source.log if '-r' in url] == []
    assert 'items_recoverable' not in snapshot.delta_tokens_json and 'archive_recoverable' not in snapshot.extra_data


async def test_an_unchanged_archive_exports_nothing_again(store, monkeypatch, worker_module):
    await backup(store, monkeypatch, worker_module, Dumpster())
    source = Dumpster()
    result, snapshot, _, stored = await backup(store, monkeypatch, worker_module, source)
    assert snapshot.status.value == 'COMPLETED' and (result['item_count'], result['new_item_count']) == (49, 0)
    assert source.exported == [] and snapshot.extra_data.get('archive_reused_prior')
    assert len(dumped(stored)) == 5


async def test_items_that_leave_recoverable_items_are_neither_a_deletion_nor_a_shrunken_archive(store, monkeypatch, worker_module):
    """Microsoft removes them after the retention time: 60 of 104 items here, far below 90 %."""
    _, first, _, before = await backup(store, monkeypatch, worker_module, Dumpster(recoverable=many(58)))
    source = Dumpster(recoverable=many(3, 'Purges'))
    _, snapshot, api, stored = await backup(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, x.gaps(api)) == ('COMPLETED', [])
    assert dumped(stored) == {'d1', 'd2', 'd3', 'Purges-0', 'Purges-1', 'Purges-2'} and len(stored) == 50
    assert not any(deleted for _, _, deleted in stored.values())
    assert await rows(store, first) == before and len(before) == 104        # still in the backup that has them
    # The newest backup is the one to compare with, not the one that held the most deleted items.
    source = Dumpster(recoverable=many(3, 'Purges'))
    await backup(store, monkeypatch, worker_module, source)
    assert source.exported == []


async def test_a_full_recoverable_items_does_not_hide_a_shrunken_archive(store, monkeypatch, worker_module):
    await backup(store, monkeypatch, worker_module, Dumpster())
    with pytest.raises(Exception, match='below its retained absolute coverage baseline'):
        await backup(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 30), '/Notes': (MAIN, 4)}, many(100)))


async def test_the_switch_can_go_off_and_on_again(store, monkeypatch, worker_module):
    for recoverable, count, new in ((True, 104, 104), (False, 44, 0), (False, 44, 0), (True, 104, 60), (True, 104, 0)):
        result, snapshot, api, stored = await backup(store, monkeypatch, worker_module, Dumpster(recoverable=many(58)), recoverable)
        assert (snapshot.status.value, x.gaps(api), len(stored), result['new_item_count']) == ('COMPLETED', [], count, new)


ROOT_LIST = MAIN + '/M-root/childFolders'


@pytest.mark.parametrize('changes,status', [({'recoverable': {}}, None), ({'fails': {ROOT_LIST: http(403)}}, 403), ({'fails': {ROOT_LIST: x.missing}}, 404)],
                         ids=['not shown', 'refused', '404'])
async def test_a_tree_microsoft_does_not_give_is_named(store, monkeypatch, worker_module, changes, status):
    await backup(store, monkeypatch, worker_module, Dumpster())
    source = Dumpster(**changes)
    _, snapshot, api, stored = await backup(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, x.gaps(api)) == ('COMPLETED', [(NOTE, 1, 0, ['/Recoverable Items'])])
    assert (api['archiveProviderGaps'][0]['side'], api['archiveProviderGaps'][0]['httpStatus']) == ('microsoft', status)
    assert source.asked[ROOT_LIST] == 2 and source.exported == []        # asked again once
    assert len(stored) == 49 and len(dumped(stored)) == 5       # not read this time is not gone


@pytest.mark.parametrize('answer', [timeout, server_error], ids=['timeout', '500'])
@pytest.mark.parametrize('question', [MAIN + '/M-root/childFolders', MAIN + '/M-ri/childFolders', MAIN + '/M-ri.Purges/items'], ids=['tree', 'folders', 'items'])
async def test_a_question_microsoft_does_not_answer_is_a_partial_backup_that_says_where(store, monkeypatch, worker_module, question, answer):
    await backup(store, monkeypatch, worker_module, Dumpster())
    _, snapshot, api, stored = await backup(store, monkeypatch, worker_module, Dumpster(fails={question: answer}))
    assert snapshot.status.value == 'PARTIAL' and x.gaps(api) == []
    assert 'Recoverable Items' in snapshot.extra_data['failure_reason']
    assert len([i for i in stored if i.startswith('i.')]) == 44
    # The next one has everything again, whatever the partial one kept or left out.
    result, snapshot, _, stored = await backup(store, monkeypatch, worker_module, Dumpster())
    assert snapshot.status.value == 'COMPLETED' and len(stored) == 49 and len(dumped(stored)) == 5


async def test_an_empty_archive_with_a_recoverable_folder_that_does_not_answer_is_not_failed(store, monkeypatch, worker_module):
    source = Dumpster({'/Inbox': (MAIN, 0)}, {MAIN: {'Purges': []}}, fails={MAIN + '/M-ri.Purges/items': timeout})
    _, snapshot, _, stored = await backup(store, monkeypatch, worker_module, source)
    assert snapshot.status.value == 'PARTIAL' and stored == {}


SPREAD = {'/Inbox': (MAIN, 2), '/Old': (AUX1, 3), '/More': (AUX2, 1)}


async def test_every_mailbox_of_an_archive_has_its_own_and_one_without_is_named(store, monkeypatch, worker_module):
    source = Dumpster(SPREAD, {MAIN: RI, AUX1: {'Deletions': ['aux1-d'], 'Versions': []}})
    _, snapshot, api, stored = await backup(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, x.gaps(api)) == ('COMPLETED', [(NOTE, 1, 0, ['/Recoverable Items'])])     # AUX2
    assert dumped(stored) == {'d1', 'd2', 'd3', 'p1', 'p2', 'aux1-d'} and len(stored) == 12
    assert max(source.asked[u] for u in source.asked if '-ri' in u) == 1


async def test_an_auxiliary_mailbox_that_leads_to_the_main_archive_adds_nothing(store, monkeypatch, worker_module):
    source = Dumpster(SPREAD, {MAIN: RI, AUX1: {'Deletions': []}})
    source.root_answered_by = {AUX2: MAIN}
    _, snapshot, api, stored = await backup(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, x.gaps(api)) == ('COMPLETED', []) and len(stored) == 11
    assert max(source.asked[u] for u in source.asked if '-ri' in u) == 1


async def test_a_folder_that_lives_elsewhere_does_not_show_the_way(store, monkeypatch, worker_module):
    """It can carry the parent id of its own mailbox, unknown to the one asked."""
    source = Dumpster({'/A': (AUX1, 3), '/Inbox': (MAIN, 2)}, {MAIN: RI, AUX1: {'Deletions': []}})
    source.top_of_home = True
    _, snapshot, api, stored = await backup(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, x.gaps(api), len(stored)) == ('COMPLETED', [], 10)


async def test_a_folder_in_it_that_only_the_list_of_all_folders_names_belongs_to_it(store, monkeypatch, worker_module):
    source = Dumpster(SPREAD, {MAIN: {**RI, 'Purges/Later': ['l1']}, AUX1: {}, AUX2: {}})
    plain_folder, plain_get = source.folder, source._get
    source.folder = lambda box, path: {**plain_folder(box, path), **({'childFolderCount': 0} if path == 'Purges' else {})}

    async def get(url, params=None, on_activity=None, *, on_page=None):
        async def with_it(page, link):
            await on_page({**page, 'value': [*page['value'], {**plain_folder(MAIN, 'Purges/Later'), 'parentFolderId': 'M-ri.Purges'}]}, link)
        if url.endswith('/M-ri.Purges/childFolders'):       # asked for all the same: still not named here
            source.asked[url] += 1
            return await on_page({'value': []}, url)
        return await plain_get(url, params, on_activity, on_page=with_it if url == MAIN + '/delta' else on_page)
    source._get = get
    _, snapshot, api, stored = await backup(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, x.gaps(api)) == ('COMPLETED', [])
    assert stored['l1'] == ('/Recoverable Items/Purges/Later', 'recoverable', False) and snapshot.delta_tokens_json['items_recoverable'] == 6


async def test_microsofts_own_search_folders_are_not_read(store, monkeypatch, worker_module):
    """learn.microsoft.com, Recoverable Items folder: they "don't store recoverable mailbox content"."""
    holds = 'DiscoveryHolds/SearchDiscoveryHolds'
    source = Dumpster({**BOX, '/SearchDiscoveryHoldsItemFolder': (MAIN, 1)}, {MAIN: {**RI, 'DiscoveryHolds': ['h1'], holds + 'ItemFolder': ['h1', 'x1'], holds + 'UnindexedItemFolder': ['x2']}})
    _, snapshot, api, stored = await backup(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, x.gaps(api)) == ('COMPLETED', [])
    assert dumped(stored) == {'d1', 'd2', 'd3', 'p1', 'p2', 'h1'}
    assert [url for url in source.asked if 'M-ri.' in url and 'Search' in url] == []
    assert stored['i.SearchDiscoveryHoldsItemFolder.0'] == ('/SearchDiscoveryHoldsItemFolder', None, False)      # a user's own folder


async def test_an_ordinary_folder_of_that_name_stays_ordinary(store, monkeypatch, worker_module):
    """Imported from a PST, for example: its items restore in place, and count for the archive."""
    source = Dumpster({**BOX, '/Recoverable Items': (MAIN, 20)})
    _, snapshot, _, stored = await backup(store, monkeypatch, worker_module, source)
    assert len(stored) == 69 and stored['i.Recoverable Items.0'] == ('/Recoverable Items', None, False) and len(dumped(stored)) == 5
    assert snapshot.delta_tokens_json['items_recoverable'] == 5
    async with store.factory.begin() as db:     # the rows themselves are counted too, not only the number kept with the backup
        await db.execute(text('UPDATE snapshots SET item_count=1 WHERE id=:s'), {'s': snapshot.id})
    with pytest.raises(Exception, match='below its retained absolute coverage baseline'):
        await backup(store, monkeypatch, worker_module, Dumpster())


@pytest.mark.parametrize('old', ['de18e14b', 'a64217d6'])
async def test_an_older_build_after_a_rollback_does_not_fail_and_nothing_is_exported_twice(store, monkeypatch, worker_module, old):
    """They know nothing of the difference and fail a run below 90 % of the best backup of 30 days."""
    first = Dumpster()
    await backup(store, monkeypatch, worker_module, first, build=old)
    for name, count, new in (('this', 104, 60), (old, 44, 0), (old, 44, 0), ('this', 104, 0), ('this', 104, 0)):
        source = Dumpster(recoverable=many(58))
        _, snapshot, _, stored = await backup(store, monkeypatch, worker_module, source, build=name)
        assert (name, snapshot.status.value, len(stored), len(source.exported)) == (name, 'COMPLETED', count, new)


async def test_a_worker_lost_at_any_request_is_resumed_without_a_loss(store):
    from test_archive_capture_postgres import capture

    async def turn(source, ledger):
        again = ArchiveCapture(store.factory, ledger.fence, recoverable=True)
        await again.begin(MAIN, 'visibility-one')
        walker = runner.archive._DurableArchiveWalker(source, again, runner.settings(), lambda *a, **k: None)
        await walker.run()
        await walker.repair()
        return await again.summary(census_only=True)

    async def fresh():
        ledger = await capture(store)
        async with store.factory.begin() as db:         # begun without the switch: start over
            await db.execute(text('DELETE FROM archive_folder_work WHERE snapshot_id=:s'), {'s': ledger.fence.snapshot_id})
            await db.execute(text("UPDATE snapshots SET extra_data='{}' WHERE id=:s"), {'s': ledger.fence.snapshot_id})
        return ledger
    make = lambda: Dumpster(SPREAD, {MAIN: RI, AUX1: {'Deletions': ['aux1-d']}, AUX2: {'Purges': []}})
    source = make()
    whole = await turn(source, await fresh())
    assert (whole['items_enumerated'], whole['items_recoverable'], whole['folders_failed'], whole['folders_noted']) == (12, 6, 0, 0)
    for request in range(1, len(source.log) + 1):
        source, ledger = make(), await fresh()
        plain = x.dies_at(source, request)
        with pytest.raises(asyncio.CancelledError):
            await turn(source, ledger)
        source._get = plain
        again = await turn(source, ledger)
        assert {k: again[k] for k in ('items_enumerated', 'items_recoverable', 'folders_failed', 'folders_noted', 'scopes_pending')} == {
            'items_enumerated': 12, 'items_recoverable': 6, 'folders_failed': 0, 'folders_noted': 0, 'scopes_pending': 0}, request


@pytest.mark.parametrize('policy,expected', [(None, False), (SimpleNamespace(backup_exchange_recoverable=False), False),
                                             (SimpleNamespace(backup_exchange_recoverable=None), False), (SimpleNamespace(backup_exchange_recoverable=True), True)])
async def test_the_policy_of_the_primary_mailbox_switches_it(monkeypatch, worker_module, policy, expected):
    import sys
    asked = {}

    async def run_archive_backup(*args, **kwargs):
        asked.update(kwargs)
        return {}
    monkeypatch.setitem(sys.modules, 'archive_backup', SimpleNamespace(run_archive_backup=run_archive_backup))
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'recoverable'

    async def get_sla_policy(resource, message=None):
        return policy
    worker.get_sla_policy = get_sla_policy
    one = SimpleNamespace(id=1, job_id=1, lease_token=0, lease_owner_id=None)
    await worker.backup_archive(None, one, one, one, {})
    assert asked['recoverable'] is expected
