"""Recoverable Items of the Online Archive (policy backup_exchange_recoverable), through the real worker run, persist, final
gate and terminal publish. ``Dumpster`` answers as Microsoft answered two archives of our developer tenant on 2026-12-24:
the tree lies beside the archive's top folder, below the mailbox root, in no listing of the archive's folders. A listed folder
names the top folder, that one the mailbox root, whose child folders hold it (learn.microsoft.com/graph/
work-with-archive-mailboxes). There it is called ``archiverecoverableitemsroot``; the documentation says ``recoverableitemsroot``.
Whatever happens to the tree, the archive itself is read, compared, checked and published as without it: AS_WITHOUT."""
from contextlib import asynccontextmanager
from types import SimpleNamespace
from uuid import uuid4
import asyncio

import pytest
from sqlalchemy import select, text

import shared.archive_recoverable as recoverable_items
import test_archive_capture_postgres as capture
import test_archive_expanded_builds_postgres as builds
import test_archive_expanded_postgres as x
import test_archive_runner_postgres as runner
import test_archive_tm_gaps_postgres as tm_gaps
from shared.archive_capture import ArchiveCapture
from shared.models import SnapshotItem
from shared.provider_runtime import ProviderTurnDeferred
from shared.snapshot_reuse import point_params, point_rows_sql, restore_point
from test_archive_expanded_postgres import AUX1, AUX2, MAIN, http, server_error, timeout
from test_archive_receipt_regressions import worker_module
from test_archive_runner_postgres import store

pytestmark = [pytest.mark.integration, pytest.mark.timeout(900)]


@pytest.fixture(autouse=True)
async def as_production(store):
    """The database refuses a backup that points at a PARTIAL one without saying so."""
    await capture._with_reuse_rule(store)

BOX = {'/Inbox': (MAIN, 40), '/Notes': (MAIN, 4)}
RI = {'Calendar Logging': [], 'Deletions': ['d1', 'd2', 'd3'], 'Purges': ['p1', 'p2'], 'SubstrateHolds': [], 'Versions': []}
NOT_SHOWN, REFUSED, LEFT, TOO_LARGE = (f'archive_recoverable_{kind}' for kind in ('not_given', 'refused', 'left', 'too_large'))
OPEN = ("The archive's mail is complete, only its Recoverable Items are open: not all of them were read in this backup, "
        "and the next backup goes on with the rest")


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


async def go(store, monkeypatch, worker_module, source, recoverable=True, build='this', resume=None, item_errors=(), conf=None, turns=1):
    """One backup, or its rest by another worker (``resume``: the parts of a run that was LOST). ``item_errors``: item id ->
    the code exportItems answers for it. ``turns``: how often a provider turn may be handed back."""
    from shared import azure_storage
    source.exported, source.uploads = [], []
    if not resume:      # three backups a day
        async with store.factory.begin() as db:
            await db.execute(text("UPDATE snapshots SET created_at=created_at - interval '8 hours', started_at=started_at - interval '8 hours'"))
    parts = resume or await runner.setup(store)
    resource, snapshot, tenant, fence = parts

    async def run(store, patch, source):
        async def export(graph, url, ids, **_):
            source.exported += ids
            if len(ids) > getattr(source, 'answers_whole', 20):
                from shared.archive_provider import BrokenExport
                raise BrokenExport('archive_export_invalid_base64')
            return {'value': [{'itemId': i, 'error': {'code': item_errors[i]}} if i in item_errors else
                              {'itemId': i, 'changeKey': getattr(source, 'keys', {}).get(i, 'a'), 'data': 'YWJj'} for i in ids]}

        @asynccontextmanager
        async def spooled(*args, **kwargs):
            yield await export(*args, **kwargs)

        async def upload(tenant_id, checksum, container, path, *args, **kwargs):
            source.uploads.append((path, checksum))
            return {'success': True, 'blob_path': path}
        patch.setattr('shared.archive_provider.export_items_spooled', spooled)
        patch.setattr(azure_storage, 'upload_blob_with_dedup', upload)
        manager = azure_storage.azure_storage_manager
        patch.setattr(manager, 'get_shard_for_resource', lambda *a: SimpleNamespace(backend_id=store.backend))
        patch.setattr(manager, 'get_container_name', lambda *a: 'archive')
        patch.setattr(manager, 'build_blob_path', lambda *parts: '/'.join(parts))
        for turn in range(1, turns + 1):
            try:
                result = await runner.archive.run_archive_backup(source, resource, snapshot, tenant, settings=conf or runner.settings(),
                    archive_fence=fence, capture_factory=store.factory, **({'recoverable': recoverable} if build == 'this' else {}))
                return result, snapshot, {}
            except ProviderTurnDeferred:
                if turn == turns:
                    raise
    with builds.build(monkeypatch, build), monkeypatch.context() as patch:
        patch.setattr(tm_gaps, 'run', run)
        try:
            result, snapshot, api = await tm_gaps.finish(store, patch, worker_module, source)
        except (asyncio.CancelledError, ProviderTurnDeferred):
            return SimpleNamespace(status='LOST', parts=parts, stored=await rows(store, snapshot))
        except Exception as exc:
            print('FAILED', repr(exc))      # shown when the test did not expect it
            async with store.factory.begin() as db:
                await db.execute(text("UPDATE snapshots SET status='FAILED' WHERE status='IN_PROGRESS'"))
            return SimpleNamespace(status='FAILED', error=f'{type(exc).__name__}: {exc}')
    async with store.factory() as db:
        row = (await db.execute(text('SELECT inventory_stamp, item_count, reuse_of_snapshot_id, overlay_base_id FROM snapshots WHERE id=:s'), {'s': snapshot.id})).one()
        point = await restore_point(db, snapshot.id, ['ARCHIVE_ITEM'])
        shown = list((await db.execute(text('SELECT external_id, metadata->>\'source_mailbox\' FROM (' + point_rows_sql(point, other=False)
            + ") v WHERE item_type='ARCHIVE_ITEM' AND NOT COALESCE(is_deleted, false)"), point_params(point))).all()) if point else None
        types = set((await db.scalars(select(SnapshotItem.item_type).distinct().where(SnapshotItem.snapshot_id == snapshot.id))).all())
    assert types <= {'ARCHIVE_ITEM'} or build != 'this'     # nothing half done is left in a finished backup
    return SimpleNamespace(status=snapshot.status.value, id=snapshot.id, stored=await rows(store, snapshot), exported=list(source.exported), snapshot=snapshot,
        gaps=x.gaps(api), api=api, stamp=row.inventory_stamp, is_point=bool(point) and point.anchor == snapshot.id, shown=shown, count=row.item_count,
        pointer=row.reuse_of_snapshot_id, base=row.overlay_base_id, new=snapshot.new_item_count, reason=snapshot.extra_data.get('failure_reason'),
        extra=snapshot.extra_data, kept=snapshot.delta_tokens_json)


async def rows(store, snapshot):
    from shared.snapshot_reuse import items_scope
    async with store.factory() as db:
        found = await db.scalars(select(SnapshotItem).where(await items_scope(db, snapshot.id), SnapshotItem.item_type == 'ARCHIVE_ITEM'))
        return {i.external_id: (i.folder_path, i.extra_data.get('source_mailbox'), bool(i.is_deleted)) for i in found}


def dumped(stored):
    return {i for i, (_, mark, _) in stored.items() if mark == 'recoverable'}


def own(b):
    """The archive's own items in it."""
    return b.stored.keys() - dumped(b.stored)


def many(count, name='Deletions'):
    return {MAIN: {**RI, name: [f'{name}-{n}' for n in range(count)]}}


async def as_without(store, monkeypatch, worker_module, *sources):
    """What a64217d6 makes of the same archive, backed up as often: (status, own items, stamp, does Recovery read this backup)."""
    said = []
    for source in sources:
        b = await go(store, monkeypatch, worker_module, source, build='a64217d6')
        said.append((b.status, None, None, None) if b.status == 'FAILED' else (b.status, own(b), b.stamp, b.is_point))
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE snapshots SET status='FAILED'"))
    return said


def said(b):
    return (b.status, None, None, None) if b.status == 'FAILED' else (b.status, own(b), b.stamp, b.is_point)


# --- what is read, and how it is kept ---------------------------------------------------------------------------------------


@pytest.mark.parametrize('well_known', ['archiverecoverableitemsroot', 'recoverableitemsroot', None], ids=['as answered', 'as documented', 'by name'])
async def test_the_archives_recoverable_items_are_backed_up_beside_its_folders(store, monkeypatch, worker_module, well_known):
    source = Dumpster(well_known=well_known)
    if well_known:      # Microsoft: match the well-known name, a display name can be another one
        source.root_name = 'Wiederherstellbare Elemente'
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps, b.count, len(b.stored), b.new) == ('COMPLETED', [], 49, 49, 49)
    assert {i: b.stored[i] for i in dumped(b.stored)} == {
        **{i: ('/Recoverable Items/Deletions', 'recoverable', False) for i in ('d1', 'd2', 'd3')},
        **{i: ('/Recoverable Items/Purges', 'recoverable', False) for i in ('p1', 'p2')}}
    assert b.stored['i.Inbox.0'] == ('/Inbox', None, False)
    assert b.kept['items_enumerated'] == 44 and b.kept['items_recoverable'] == 5
    # What it costs: the three questions Microsoft documents, one listing of the tree, one per folder in it.
    assert [url[len(MAIN):] for url, _ in source.log if '-r' in url] == ['/M-root/childFolders', *sorted(
        ['/M-ri/items', '/M-ri/childFolders', *(f'/M-ri.{name}/items' for name in RI)], key=[url[len(MAIN):] for url, _ in source.log].index)]
    assert source.asked[MAIN] == source.asked[MAIN + '/M-top'] == 2      # once for the archive's own walk


async def test_the_archive_itself_is_read_and_stored_first(store, monkeypatch, worker_module):
    conf = runner.settings()
    conf.ARCHIVE_FOLDER_CONCURRENCY = conf.ARCHIVE_EXPORT_CONCURRENCY = 1
    source = Dumpster(SPREAD, {MAIN: {**RI, 'Purges': [f'a{i}' for i in range(200)]}, AUX1: {'Deletions': ['a-aux']}, AUX2: {}})
    questions = []
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        if '-r' in url:
            questions.append(len(source.exported))
        return await plain(url, params, on_activity, on_page=on_page)
    source._get = get
    b = await go(store, monkeypatch, worker_module, source, conf=conf)
    assert b.status == 'COMPLETED' and len(b.stored) == 6 + 204
    assert questions and min(questions) == 6 and [i[:2] for i in source.exported[:6]] == ['i.'] * 6


async def test_an_answer_that_breaks_off_costs_no_item_of_the_tree(store, monkeypatch, worker_module):
    source = Dumpster(recoverable=many(7))
    source.answers_whole = 2
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps, len(dumped(b.stored))) == ('COMPLETED', [], 9)


async def test_a_policy_without_recoverable_items_asks_for_none(store, monkeypatch, worker_module):
    source = Dumpster()
    b = await go(store, monkeypatch, worker_module, source, recoverable=False)
    assert b.status == 'COMPLETED' and b.gaps == [] and len(b.stored) == 44 and not dumped(b.stored)
    assert [url for url, _ in source.log if '-r' in url] == []
    assert 'items_recoverable' not in b.kept and not {'archive_recoverable', 'archive_recoverable_capture'} & b.extra.keys()


async def test_an_unchanged_archive_exports_nothing_again_and_stays_a_pointer(store, monkeypatch, worker_module):
    first = await go(store, monkeypatch, worker_module, Dumpster())
    for _day in range(3):
        b = await go(store, monkeypatch, worker_module, Dumpster())
        assert (b.status, b.count, b.new, b.exported, b.pointer) == ('COMPLETED', 49, 0, [], first.id) and len(dumped(b.stored)) == 5


async def test_only_the_changes_of_the_tree_are_stored_when_the_archive_itself_is_unchanged(store, monkeypatch, worker_module):
    """A pointer to an earlier backup would show that one's tree."""
    first = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(58)))
    now = {MAIN: {**RI, 'Deletions': [f'Deletions-{n}' for n in range(2, 60)]}}
    b = await go(store, monkeypatch, worker_module, Dumpster(recoverable=now))
    assert (b.status, sorted(b.exported), b.base, b.count) == ('COMPLETED', ['Deletions-58', 'Deletions-59'], first.id, 104)
    assert dumped(b.stored) == {*now[MAIN]['Deletions'], 'p1', 'p2'} and len(own(b)) == 44 and 'archive_reused_prior' not in b.extra
    async with store.factory() as db:       # two rows of its own, 102 of the first backup
        assert await db.scalar(text('SELECT count(*) FROM snapshot_items WHERE snapshot_id=:s'), {'s': b.id}) == 2
    assert len(await rows(store, first.snapshot)) == 104       # still in the backup that has them
    again = await go(store, monkeypatch, worker_module, Dumpster(recoverable=now))
    assert (again.exported, again.pointer, again.stored) == ([], b.id, b.stored)
    back = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(58)))     # Deletions-0 and -1 were not in the last one
    assert (sorted(back.exported), dumped(back.stored)) == (['Deletions-0', 'Deletions-1'], dumped(first.stored))


async def rows_of(store, b):
    async with store.factory() as db:
        return await db.scalar(text('SELECT count(*) FROM snapshot_items WHERE snapshot_id=:s'), {'s': b.id})


@pytest.mark.parametrize('mails,tree,expected', [
    (0, 60, [60, 104, 1, 2, 3]),            # the archive itself unchanged
    (2, 60, [62, 108, 3, 6, 9]),            # of the archive itself alone: 2, 4, 2, 4, 6
], ids=['only the tree changes', 'both change'])
async def test_a_tree_the_first_backup_did_not_hold_is_not_copied_from_run_to_run(store, monkeypatch, worker_module, mails, tree, expected):
    """After the update the base of every overlay is a backup without the tree. The first backup that would copy the tree from the last
    one becomes a base itself; the next ones store what changed since, as they do for the archive's own items."""
    before, seen, bases = await go(store, monkeypatch, worker_module, Dumpster(), build='a64217d6'), [], []
    for day in range(5):
        own_items = 44 + mails * (day + 1)
        b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, own_items - 4), '/Notes': (MAIN, 4)},
            {MAIN: {'Deletions': [f'd{n}' for n in range(day, day + tree)]}}))
        assert (b.status, b.count, len(own(b)), len(dumped(b.stored)), len(b.exported)) == ('COMPLETED', own_items + tree, own_items, tree, mails + (1 if day else tree))
        seen.append(await rows_of(store, b))
        bases.append(b.base)
        whole = b.id if day == 1 else whole if day > 1 else None
    assert (seen, bases) == (expected, [before.id, None, whole, whole, whole])


async def test_a_tenth_of_the_archive_is_copied_once_and_not_in_every_run(store, monkeypatch, worker_module):
    """21 changed backups until the base is a week old would copy 100 rows each: twice what the base holds."""
    await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 860)}), build='a64217d6')
    seen = []
    for day in range(6):
        b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 861 + day)}, {MAIN: {'Deletions': [f'd{n}' for n in range(day, day + 100)]}}))
        assert (b.status, b.count, len(b.exported)) == ('COMPLETED', 961 + day, 2 if day else 101)
        seen.append(await rows_of(store, b))
    assert seen == [101, 962, 2, 4, 6, 8]


async def test_a_few_items_are_copied_until_the_base_is_a_week_old(store, monkeypatch, worker_module):
    """A whole copy of the archive for them would be more rows than that."""
    first = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 860)}), build='a64217d6')
    for day in range(4):
        b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 860)}, {MAIN: {'Deletions': [f'd{n}' for n in range(day, day + 20)]}}))
        assert (b.status, b.base, await rows_of(store, b)) == ('COMPLETED', first.id, 20)


@pytest.mark.parametrize('new,rows_a_run', [(0, [100, 955, 0, 0, 0]), (1, [100, 956, 1, 2, 3])], ids=['nothing changes', 'an item of the tree more every run'])
async def test_the_tree_of_an_archive_that_got_smaller_is_copied_once_a_week_and_not_in_every_run(store, monkeypatch, worker_module, new, rows_a_run):
    """The archive is compared with its fullest backup of 30 days, which has no tree here. With the tree the next backup builds on the
    newest full copy of the last week instead, if that one holds all it takes from the fullest."""
    await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 860)}), build='a64217d6')

    async def run(day):
        b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 855)}, many(98 + day * new)))
        assert (b.status, len(own(b)), len(dumped(b.stored)), len(b.exported)) == ('COMPLETED', 855, 100 + day * new, new if day else 100)
        return await rows_of(store, b)
    assert [await run(day) for day in range(5)] == rows_a_run
    async with store.factory.begin() as db:     # a week later that copy is too old as well
        await db.execute(text("UPDATE snapshots SET created_at=created_at - interval '7 days', started_at=started_at - interval '7 days'"))
    assert [await run(day) for day in (5, 6, 7)] == [955 + 5 * new, new, 2 * new]


@pytest.mark.parametrize('meanwhile', ['nowhere', 'in Recoverable Items'])
async def test_a_full_copy_that_lacks_an_item_of_the_archive_is_not_built_on(store, monkeypatch, worker_module, meanwhile):
    """A mail that the fullest backup holds was away when the copy was made, and is back under its old id."""
    fullest = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(9)))
    trees = many(9)
    if meanwhile != 'nowhere':
        trees[MAIN]['Deletions'].append('i.Inbox.39')
    with monkeypatch.context() as patch:
        patch.setenv('ARCHIVE_OVERLAY_ENABLED', 'false')
        copy = await go(store, monkeypatch, worker_module, Dumpster({**BOX, '/Inbox': (MAIN, 39)}, trees))
    assert copy.base is None and ('i.Inbox.39' in dumped(copy.stored)) == (meanwhile != 'nowhere')
    b = await go(store, monkeypatch, worker_module, Dumpster({**BOX, '/Inbox': (MAIN, 41)}, many(9)))
    assert (b.status, b.base, len(own(b)), len(dumped(b.stored)), b.exported) == ('COMPLETED', fullest.id, 45, 11, ['i.Inbox.40']) and b.stored['i.Inbox.39'][1] is None


async def test_a_change_of_the_tree_alone_keeps_what_the_last_backup_changed_of_the_archive_itself(store, monkeypatch, worker_module):
    """The last backup holds the archive's changes only; this one would point at it, but for the tree."""
    monkeypatch.setenv('ARCHIVE_OVERLAY_MAX_AGE_DAYS', '1')     # the few rows of the tree are not worth a whole copy
    first = await go(store, monkeypatch, worker_module, Dumpster(), build='a64217d6')
    changed = {'/Inbox': (MAIN, 41), '/Notes': (MAIN, 3)}       # one mail came, one went
    last = await go(store, monkeypatch, worker_module, Dumpster(changed, many(5)))
    b = await go(store, monkeypatch, worker_module, Dumpster(changed, many(6)))
    assert last.base == b.base == first.id and b.exported == ['Deletions-5']
    assert own(b) == own(last) == {f'i.Inbox.{n}' for n in range(41)} | {f'i.Notes.{n}' for n in range(3)} and (len(dumped(b.stored)), b.count) == (8, 52)


@pytest.mark.parametrize('days,whole', [(6, False), (8, True)])
async def test_a_base_older_than_a_week_is_replaced_also_when_only_the_tree_changes(store, monkeypatch, worker_module, days, whole):
    for change in (5, 6, 7):
        if change == 7:
            async with store.factory.begin() as db:
                await db.execute(text('UPDATE snapshots SET created_at=created_at - make_interval(days => :d)'), {'d': days})
        b = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(change)))
    assert (b.status, b.exported, b.base is None, b.count, len(dumped(b.stored))) == ('COMPLETED', ['Deletions-6'], whole, 53, 9)


async def test_items_that_leave_recoverable_items_are_neither_a_deletion_nor_a_shrunken_archive(store, monkeypatch, worker_module):
    """Microsoft removes them after the retention time: 60 of 104 items here, far below 90 %."""
    first = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(58)))
    for exported in (6, 0):
        b = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(3, 'Purges')))
        assert (b.status, b.gaps, len(b.exported), b.stamp) == ('COMPLETED', [], exported, 2)
        assert dumped(b.stored) == {'d1', 'd2', 'd3', 'Purges-0', 'Purges-1', 'Purges-2'} and len(b.stored) == b.count == 50
        assert not any(deleted for _, _, deleted in b.stored.values())
        assert {i for i, mark in b.shown if mark} == dumped(b.stored)       # Recovery shows those of this backup
    assert len(await rows(store, first.snapshot)) == 104


async def test_a_deleted_folder_of_the_tree_leaves_the_backup(store, monkeypatch, worker_module):
    await go(store, monkeypatch, worker_module, Dumpster(recoverable={MAIN: {**RI, 'Purges/Later': ['l1']}}))
    b = await go(store, monkeypatch, worker_module, Dumpster())
    assert (b.status, dumped(b.stored), b.exported) == ('COMPLETED', {'d1', 'd2', 'd3', 'p1', 'p2'}, [])


async def test_the_switch_can_go_off_and_on_again(store, monkeypatch, worker_module):
    for recoverable, count, new in ((True, 104, 104), (False, 44, 0), (False, 44, 0), (True, 104, 0), (True, 104, 0), (False, 44, 0)):
        b = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(58)), recoverable)
        assert (b.status, b.gaps, len(b.stored), b.count, b.new, b.stamp) == ('COMPLETED', [], count, count, new, b.stamp and (1 if new else 2))


SPREAD = {'/Inbox': (MAIN, 2), '/Old': (AUX1, 3), '/More': (AUX2, 1)}


async def test_without_the_switch_no_backup_shows_the_tree_of_an_earlier_one(store, monkeypatch, worker_module):
    """Also not a partial one, which keeps what it did not read of the archive itself."""
    tree = {MAIN: RI, AUX1: {}, AUX2: {}}
    await go(store, monkeypatch, worker_module, Dumpster(SPREAD, tree))
    b = await go(store, monkeypatch, worker_module, Dumpster({**SPREAD, '/Old': (AUX1, 4)}, tree, fails={MAIN + '/delta': timeout}), recoverable=False)
    assert (b.status, len(own(b)), dumped(b.stored), b.base is None) == ('PARTIAL', 7, set(), False)


@pytest.mark.parametrize('recoverable', [False, True])
@pytest.mark.parametrize('old,whole_copy', [(31, False), (50, True)], ids=['overlay', 'whole copy'])
async def test_what_a_run_keeps_of_folders_it_did_not_reach_is_never_of_the_tree(store, monkeypatch, worker_module, old, whole_copy, recoverable):
    """The archive's own reading knows no folder of the tree, so all of it looks unread there. What of it is kept is decided once, by
    the tree's own reading: here d1 and d3 left it, and without the switch none of it is shown."""
    monkeypatch.setenv('ARCHIVE_OVERLAY_MAX_AGE_DAYS', '1')     # the few rows of the tree are not worth a whole copy
    tree, spread = {MAIN: RI, AUX1: {}, AUX2: {}}, {'/Inbox': (MAIN, 20), '/Old': (AUX1, 30), '/More': (AUX2, 10)}
    await go(store, monkeypatch, worker_module, Dumpster(spread), build='a64217d6')
    last = await go(store, monkeypatch, worker_module, Dumpster(spread, tree))
    assert (len(dumped(last.stored)), last.base is None) == (5, False)       # the tree is in rows of its own
    source = Dumpster({**spread, '/Old': (AUX1, old)}, {**tree, MAIN: {**RI, 'Deletions': ['d2']}}, fails={MAIN + '/delta': timeout})
    b = await go(store, monkeypatch, worker_module, source, recoverable)
    assert (b.status, b.base is None, len(own(b)), len(b.exported)) == ('PARTIAL', whole_copy, 30 + old, old - 30)
    assert dumped(b.stored) == ({'d2', 'p1', 'p2'} if recoverable else set()) and b.count == len(b.stored)


async def test_a_tree_that_was_emptied_leaves_a_backup_older_builds_can_go_on_from(store, monkeypatch, worker_module):
    first = await go(store, monkeypatch, worker_module, Dumpster())
    assert first.extra['archive_recoverable'] is first.extra['chat_carry_forward_failed'] is True
    b = await go(store, monkeypatch, worker_module, Dumpster(recoverable={MAIN: {'Deletions': []}}))
    assert (b.status, b.gaps, dumped(b.stored), b.count) == ('COMPLETED', [], set(), 44)
    assert b.extra['archive_recoverable'] is True and 'chat_carry_forward_failed' not in b.extra
    again = await go(store, monkeypatch, worker_module, Dumpster())
    assert again.exported == ['d1', 'd2', 'd3', 'p1', 'p2']         # not from the backup before the last
    old = await go(store, monkeypatch, worker_module, Dumpster(), build='731bba0e')
    assert (old.status, old.exported) == ('COMPLETED', [])


async def test_every_mailbox_of_an_archive_has_its_own_and_one_without_is_named(store, monkeypatch, worker_module):
    source = Dumpster(SPREAD, {MAIN: RI, AUX1: {'Deletions': ['aux1-d'], 'Versions': []}})
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps) == ('COMPLETED', [(NOT_SHOWN, 1, 0, ['/Recoverable Items'])])     # AUX2
    assert dumped(b.stored) == {'d1', 'd2', 'd3', 'p1', 'p2', 'aux1-d'} and len(b.stored) == 12
    assert max(source.asked[u] for u in source.asked if '-ri' in u) == 1
    again = await go(store, monkeypatch, worker_module, Dumpster(SPREAD, {MAIN: RI, AUX1: {'Deletions': ['aux1-d'], 'Versions': []}}))
    assert (again.exported, again.stored) == ([], b.stored)


async def test_an_auxiliary_mailbox_whose_last_folder_is_deleted_is_still_asked(store, monkeypatch, worker_module):
    """The deleted mails lie in the Recoverable Items of exactly that mailbox, which no folder of the archive names any more."""
    first = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 40), '/Old': (AUX1, 3)}, {MAIN: RI, AUX1: {'Deletions': [f'aux-{n}' for n in range(20)]}}))
    assert (len(dumped(first.stored)), first.gaps) == (25, [])
    left, now = {'/Inbox': (MAIN, 40)}, {MAIN: RI, AUX1: {'Deletions': [f'aux-{n}' for n in range(23)]}}
    for exported in (3, 0, 0):
        async with store.factory.begin() as db:     # the ledger of a run is deleted after a day
            await db.execute(text('TRUNCATE archive_item_work, archive_folder_work'))
        b = await go(store, monkeypatch, worker_module, Dumpster(left, now))
        assert (b.status, b.gaps, len(dumped(b.stored)), len(b.exported)) == ('COMPLETED', [], 28, exported)
    for listing, tree, note in ((timeout, timeout, LEFT), (x.missing, timeout, LEFT), (x.missing, x.missing, NOT_SHOWN)):     # named, and what it held is kept
        b = await go(store, monkeypatch, worker_module, Dumpster(left, now, fails={AUX1: listing, AUX1 + '/Aux1-root/childFolders': tree}))
        assert (b.status, b.gaps, len(dumped(b.stored))) == ('PARTIAL' if note == LEFT else 'COMPLETED', [(note, 1, 0, ['/Recoverable Items'])], 28)
    for fails in ({AUX1: x.missing}, {}):       # a refused list does not close the way there
        b = await go(store, monkeypatch, worker_module, Dumpster(left, now, fails=fails))
        assert (b.status, b.gaps, len(dumped(b.stored)), b.exported) == ('COMPLETED', [], 28, [])


@pytest.mark.parametrize('when', ['begin', 'end'])
@pytest.mark.parametrize('who', ['clean-up', 'a64217d6'])
async def test_a_mailbox_without_folders_is_still_known_after_a_run_something_else_ended(store, monkeypatch, worker_module, who, when):
    """That run points at a backup with the tree and says so, but the mailboxes it asked are written by the transaction that ends a run here."""
    async def lost(*args, **kw):
        raise asyncio.CancelledError
    trees = {MAIN: RI, AUX1: {'Deletions': [f'aux-{n}' for n in range(23)]}}
    left = lambda: Dumpster({'/Inbox': (MAIN, 44)}, trees)
    for source in (Dumpster({'/Inbox': (MAIN, 40), '/Old': (AUX1, 3)}, trees), left(), left()):
        await go(store, monkeypatch, worker_module, source)
    with monkeypatch.context() as patch:
        patch.setattr(*((recoverable_items.RecoverableCapture, 'begin') if when == 'begin' else (worker_module.BackupWorker, '_complete_archive_snapshot')), lost)
        run = await go(store, patch, worker_module, left())
    assert run.status == 'LOST' and len(dumped(run.stored)) == 28
    if who == 'clean-up':
        await give_up(store, monkeypatch, worker_module, run)
    else:
        assert (await go(store, monkeypatch, worker_module, left(), build=who, resume=run.parts)).status == 'COMPLETED'
    for _again in range(2):
        async with store.factory.begin() as db:     # the ledger of a run is deleted after a day
            await db.execute(text('TRUNCATE archive_item_work, archive_folder_work'))
        b = await go(store, monkeypatch, worker_module, left())
        assert (b.status, b.gaps, len(dumped(b.stored))) == ('COMPLETED', [], 28)


@pytest.mark.parametrize('answer', [timeout, http(403)], ids=['timeout', '403'])
async def test_the_way_to_the_tree_is_kept_although_the_last_question_was_not_answered(store, monkeypatch, worker_module, answer):
    box, trees = {'/Inbox': (MAIN, 40), '/Old': (AUX1, 3)}, {MAIN: RI, AUX1: {'Deletions': ['a1', 'a2', 'a3']}}
    b = await go(store, monkeypatch, worker_module, Dumpster(box, trees, fails={AUX1 + '/Aux1-root/childFolders': answer}))
    assert len(dumped(b.stored)) == 5 and len(b.gaps) == 1
    b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 40)}, trees))       # its last folder is deleted
    assert (b.status, b.gaps, len(dumped(b.stored))) == ('COMPLETED', [], 8)


async def test_a_mailbox_only_the_last_backup_of_an_older_build_knew_is_named(store, monkeypatch, worker_module):
    """Nothing leads to its tree: the older build did not ask for the way, and now it lists no folder."""
    trees = {MAIN: RI, AUX1: {'Deletions': ['a1', 'a2', 'a3']}}
    await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 40), '/Old': (AUX1, 3)}, trees), build='a64217d6')
    for _day in range(2):
        b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 40)}, trees))
        assert (b.status, b.gaps, len(dumped(b.stored))) == ('COMPLETED', [(NOT_SHOWN, 1, 0, ['/Recoverable Items'])], 5)


async def test_the_mailboxes_of_an_archive_that_was_replaced_are_not_asked(store, monkeypatch, worker_module):
    """The user has a new archive mailbox: those of the old one would be named as not shown for ever."""
    trees = {MAIN: RI, AUX1: {'Deletions': ['a1']}}
    await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 40), '/Old': (AUX1, 3)}, trees))
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE snapshots SET extra_data=jsonb_set(extra_data::jsonb, '{archive_capture,source,base}', '\"https://graph/old/folders\"')::json"))
    source = Dumpster({'/Inbox': (MAIN, 40)}, trees)
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps, len(dumped(b.stored)), source.asked[AUX1]) == ('COMPLETED', [], 5, 0)


async def test_an_auxiliary_mailbox_without_a_top_level_folder_of_its_own_is_asked_too(store, monkeypatch, worker_module):
    """It lists the folder of the main archive that its own one lies in, and that entry carries the parent it has there."""
    source = Dumpster({'/Inbox': (MAIN, 40), '/P': (MAIN, 2), '/P/K': (AUX1, 3)}, {MAIN: RI, AUX1: {'Deletions': [f'aux-{n}' for n in range(20)]}})
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps, len(dumped(b.stored))) == ('COMPLETED', [], 25)


async def test_an_auxiliary_mailbox_that_leads_to_the_main_archive_adds_nothing(store, monkeypatch, worker_module):
    source = Dumpster(SPREAD, {MAIN: RI, AUX1: {'Deletions': []}})
    source.root_answered_by = {AUX2: MAIN}
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps) == ('COMPLETED', []) and len(b.stored) == 11
    assert max(source.asked[u] for u in source.asked if '-ri' in u) == 1


async def test_a_folder_that_lives_elsewhere_does_not_show_the_way(store, monkeypatch, worker_module):
    """It can carry the parent id of its own mailbox, unknown to the one asked."""
    source = Dumpster({'/A': (AUX1, 3), '/Inbox': (MAIN, 2)}, {MAIN: RI, AUX1: {'Deletions': []}})
    source.top_of_home = True
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps, len(b.stored)) == ('COMPLETED', [], 10)
    assert source.asked[f'{MAIN}/{source.tag(AUX1)}-top'] == 0       # its own folders lead there first


async def test_a_folder_in_it_that_only_the_archives_list_of_all_folders_names_is_left_out_as_before(store, monkeypatch, worker_module):
    """That list names the tree of some archives. The archive's own reading leaves the tree out on purpose."""
    source = Dumpster(SPREAD, {MAIN: RI, AUX1: {}, AUX2: {}})
    source.beside = True
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps, len(own(b)), len(dumped(b.stored))) == ('COMPLETED', [], 6, 5)


async def test_microsofts_own_search_folders_are_not_read(store, monkeypatch, worker_module):
    """learn.microsoft.com, Recoverable Items folder: they "don't store recoverable mailbox content"."""
    holds = 'DiscoveryHolds/SearchDiscoveryHolds'
    source = Dumpster({**BOX, '/SearchDiscoveryHoldsItemFolder': (MAIN, 1)}, {MAIN: {**RI, 'DiscoveryHolds': ['h1'], holds + 'ItemFolder': ['h1', 'x1'], holds + 'UnindexedItemFolder': ['x2']}})
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps) == ('COMPLETED', [])
    assert dumped(b.stored) == {'d1', 'd2', 'd3', 'p1', 'p2', 'h1'}
    assert [url for url in source.asked if 'M-ri.' in url and 'Search' in url] == []
    assert b.stored['i.SearchDiscoveryHoldsItemFolder.0'] == ('/SearchDiscoveryHoldsItemFolder', None, False)      # a user's own folder


async def test_an_ordinary_folder_of_that_name_stays_ordinary(store, monkeypatch, worker_module):
    """Imported from a PST, for example: its items restore in place, and count for the archive."""
    b = await go(store, monkeypatch, worker_module, Dumpster({**BOX, '/Recoverable Items': (MAIN, 20)}))
    assert len(b.stored) == 69 and b.stored['i.Recoverable Items.0'] == ('/Recoverable Items', None, False) and len(dumped(b.stored)) == 5
    assert b.kept['items_recoverable'] == 5
    async with store.factory.begin() as db:     # the rows themselves are counted too, not only the number kept with the backup
        await db.execute(text('UPDATE snapshots SET item_count=1 WHERE id=:s'), {'s': b.id})
    b = await go(store, monkeypatch, worker_module, Dumpster())
    assert b.status == 'FAILED' and 'below its retained absolute coverage baseline' in b.error


# --- the archive itself: compared, checked and published as without the tree (review 1, 4, 8, 9, 13) ----------------------------


@pytest.mark.parametrize('old', ['a64217d6', '731bba0e'])
async def test_after_the_update_the_tree_is_exported_once_however_the_archive_shrinks(store, monkeypatch, worker_module, old):
    """The best backup of 30 days stays the one from before the update, which knows no tree."""
    await go(store, monkeypatch, worker_module, Dumpster(), build=old)
    exported = []
    for inbox in (39, 39, 39, 40, 41, 41, 38):
        b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, inbox), '/Notes': (MAIN, 4)}, many(58)))
        assert (b.status, b.reason, len(own(b)), len(dumped(b.stored)), b.count) == ('COMPLETED', None, inbox + 4, 60, inbox + 64)
        exported.append(len(b.exported))
    assert exported == [60, 0, 0, 0, 1, 0, 0]


async def test_a_day_of_use_exports_what_the_day_brought(store, monkeypatch, worker_module):
    """Every day the user deletes a mail, and three more items are in Recoverable Items."""
    for day in range(6):
        b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 60 - day), '/Notes': (MAIN, 4)}, many(20 + 3 * day)))
        # Only the changes are rows; on day 3 the six copied ones, 21 times until the base is a week old, would be more than all 86.
        assert (b.status, len(b.exported), b.base is None) == ('COMPLETED', 3 if day else 86, day in (0, 3))


@pytest.mark.parametrize('changed,whole_copy', [(11, False), (12, True)])
async def test_the_size_of_the_tree_is_no_measure_of_how_much_of_the_archive_changed(store, monkeypatch, worker_module, changed, whole_copy):
    """More than a quarter of the archive's own 44 items changed: a backup of its own rows again, as without the tree."""
    async def runs(build):
        for tree in (BOX, {'/Inbox': (MAIN, 40), '/Notes': (MAIN, 4 + changed)}):
            b = await go(store, monkeypatch, worker_module, Dumpster(tree, many(58)), build=build)
        return b
    for build in ('a64217d6', 'this'):
        b = await runs(build)
        assert (build, b.status, b.base is None, len(own(b))) == (build, 'COMPLETED', whole_copy, 44 + changed)
        async with store.factory.begin() as db:
            await db.execute(text("UPDATE snapshots SET status='FAILED'"))


async def test_the_tree_is_not_searched_for_in_the_archives_own_mailboxes(store, monkeypatch, worker_module):
    """Items of the last backup the walk did not meet are asked for by id, a few per run: they may tell of another mailbox."""
    asked = []

    async def export_items(graph, url, ids, **_):
        asked.extend(ids)
        return {'value': []}
    monkeypatch.setattr('shared.archive_provider.export_items', export_items)
    conf = runner.settings()
    conf.ARCHIVE_LOCATION_PROBE_CALLS = 3
    await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(58)), conf=conf)
    await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 39), '/Notes': (MAIN, 4)}), conf=conf)
    assert asked == ['i.Inbox.39']


SHAPES = {      # of the tree while the archive itself changes
    'read': lambda tree: Dumpster(tree),
    'refused': lambda tree: Dumpster(tree, fails={ROOT_LIST: http(403)}),
    'an auxiliary mailbox without one': lambda tree: Dumpster({**tree, '/Old': (AUX1, 3)}, {MAIN: RI}),
    'an auxiliary mailbox that lists nothing': lambda tree: quiet_auxiliary(Dumpster({**tree, '/Old': (AUX1, 3)}, {MAIN: RI, AUX1: {'Deletions': []}})),
    'timeout': lambda tree: Dumpster(tree, fails={MAIN + '/M-ri.Purges/items': timeout}),
}
ROOT_LIST = MAIN + '/M-root/childFolders'


def quiet_auxiliary(source):
    source.silent_roots = {AUX1}
    return source


DAYS = {
    'a mail deleted every day': [{'/Inbox': (MAIN, 40 - day), '/Notes': (MAIN, 4)} for day in range(4)],
    'a folder deleted': [{'/Inbox': (MAIN, 60), '/Notes': (MAIN, 4)}, {'/Inbox': (MAIN, 60)}, {'/Inbox': (MAIN, 60)}],
    'most of it gone': [{'/Inbox': (MAIN, 60), '/Notes': (MAIN, 4)}, {'/Inbox': (MAIN, 20), '/Notes': (MAIN, 4)}],
}


@pytest.mark.parametrize('days', DAYS)
@pytest.mark.parametrize('shape', SHAPES)
async def test_whatever_the_tree_answers_the_archive_itself_is_published_as_without_it(store, monkeypatch, worker_module, shape, days):
    """Same status, same items, same stamp, and Recovery reads the same backup: a64217d6 beside this build."""
    expected = await as_without(store, monkeypatch, worker_module, *[SHAPES[shape](tree) for tree in DAYS[days]])
    for tree, before in zip(DAYS[days], expected, strict=True):
        b = await go(store, monkeypatch, worker_module, SHAPES[shape](tree))
        if b.status == 'PARTIAL':       # only the tree is open: a full inventory of the archive itself all the same
            assert shape == 'timeout' and b.reason == OPEN and before[0] == 'COMPLETED'
            before = ('PARTIAL', before[1], 1, before[3])
        assert said(b) == before
        if b.status != 'FAILED' and b.shown is not None:
            assert {i for i, mark in b.shown if not mark} == own(b)


@pytest.mark.parametrize('recoverable', [False, True])
@pytest.mark.parametrize('spoil', ['delta_tokens_json=NULL', 'item_count=NULL'])
async def test_a_backup_of_an_older_build_whose_numbers_are_missing_is_gone_on_from_as_before(store, monkeypatch, worker_module, spoil, recoverable):
    seen = []
    for build in ('a64217d6', 'this'):
        for inbox in (40, 41):
            b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, inbox), '/Notes': (MAIN, 4)}), recoverable, build='a64217d6' if inbox == 40 else build)
            async with store.factory.begin() as db:
                await db.execute(text(f'UPDATE snapshots SET {spoil} WHERE id=:s'), {'s': b.id})
        seen.append((*said(b), [i for i in b.exported if i.startswith('i.')], b.base is None))
        async with store.factory.begin() as db:
            await db.execute(text("UPDATE snapshots SET status='FAILED'"))
    assert seen[0] == seen[1]


async def test_a_full_recoverable_items_does_not_hide_a_shrunken_archive(store, monkeypatch, worker_module):
    await go(store, monkeypatch, worker_module, Dumpster())
    b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 30), '/Notes': (MAIN, 4)}, many(100)))
    assert b.status == 'FAILED' and 'below its retained absolute coverage baseline' in b.error


@pytest.mark.parametrize('case', ['same id, same change key', 'same id, new change key'])
async def test_an_item_that_moves_into_recoverable_items_and_back_is_kept_where_it_is(store, monkeypatch, worker_module, case):
    """Microsoft gave both a new id and a new change key on the developer tenant; nothing depends on that."""
    await go(store, monkeypatch, worker_module, Dumpster())
    source, key = Dumpster({'/Inbox': (MAIN, 39), '/Notes': (MAIN, 4)}, {MAIN: {**RI, 'Deletions': ['d1', 'd2', 'd3', 'i.Inbox.39']}}), 'a' if 'same change' in case else 'b'
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        async def other(page, link):
            await on_page({**page, 'value': [{**v, 'changeKey': key} if v['id'] == 'i.Inbox.39' else v for v in page['value']]}, link)
        return await plain(url, params, on_activity, on_page=other if on_page else None)
    source._get, source.keys = get, {'i.Inbox.39': key}
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.exported, b.stored['i.Inbox.39'], b.kept['items_recoverable']) == ('COMPLETED', ['i.Inbox.39'], ('/Recoverable Items/Deletions', 'recoverable', False), 6)
    source = Dumpster()     # recovered by the user
    source.change_key, source.keys = {('M.Inbox', 39): key}, {'i.Inbox.39': key}
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.stored['i.Inbox.39'], len(b.stored), b.count) == ('COMPLETED', ('/Inbox', None, False), 49, 49)


@pytest.mark.parametrize('read', [True, False])
async def test_a_recovered_item_is_not_taken_from_the_tree_of_the_last_backup(store, monkeypatch, worker_module, read):
    """The same id and change key, so its content is known; its place is not. Nor is it kept there when its old folder does not answer."""
    await go(store, monkeypatch, worker_module, Dumpster(recoverable={MAIN: {**RI, 'Deletions': ['i.Inbox.40']}}))
    b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 41), '/Notes': (MAIN, 4)}, {MAIN: {**RI, 'Deletions': []}},
                                                             fails={} if read else {MAIN + '/M-ri.Deletions/items': timeout}))
    assert (b.status, b.stored['i.Inbox.40'], b.exported, len(own(b)), dumped(b.stored)) == ('COMPLETED' if read else 'PARTIAL', ('/Inbox', None, False), ['i.Inbox.40'], 45, {'p1', 'p2'})
    assert b.gaps == ([] if read else [(LEFT, 1, 0, ['/Recoverable Items/Deletions'])])


async def test_a_recovered_item_is_not_taken_from_the_tree_of_the_newest_backup(store, monkeypatch, worker_module):
    """The archive got smaller, so its source is not the newest backup, which shows the item in the tree."""
    await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 50), '/Notes': (MAIN, 4)}))
    await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 46), '/Notes': (MAIN, 4)}, {MAIN: {**RI, 'Deletions': ['i.Notes.4']}}))
    for exported in (['i.Notes.4'], []):
        b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 46), '/Notes': (MAIN, 5)}, {MAIN: {**RI, 'Deletions': []}}))
        assert (b.status, b.stored['i.Notes.4'], b.exported, len(own(b))) == ('COMPLETED', ('/Notes', None, False), exported, 51)


async def test_what_the_newest_backup_holds_is_not_exported_again_when_only_its_tree_was_open(store, monkeypatch, worker_module):
    """PARTIAL for the tree only: the archive's own items in it are whole."""
    await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 50), '/Notes': (MAIN, 4)}))
    for exported in (['i.Notes.4'], []):
        b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 46), '/Notes': (MAIN, 5)}, **PURGES_OPEN))
        assert (b.status, b.reason, b.exported, len(own(b))) == ('PARTIAL', OPEN, exported, 51)


@pytest.mark.parametrize('key', ['a', 'b'])
async def test_an_item_seen_in_both_places_in_one_run_is_kept_once_where_the_archive_listed_it(store, monkeypatch, worker_module, key):
    source = Dumpster(recoverable={MAIN: {**RI, 'Deletions': ['d1', 'i.Inbox.39']}})
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        async def other(page, link):
            await on_page({**page, 'value': [{**v, 'changeKey': key} if v['id'] == 'i.Inbox.39' else v for v in page['value']]}, link)
        return await plain(url, params, on_activity, on_page=other if on_page and '-ri' in url else on_page)
    source._get = get
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps, b.stored['i.Inbox.39'], len(b.stored), b.exported.count('i.Inbox.39')) == ('COMPLETED', [], ('/Inbox', None, False), 47, 1)


def with_calendar(inbox, first=(0, 1)):
    """A calendar that counts five items and lists two. ``first``: what its first listing of a run names."""
    return {'tree': {'/Inbox': (MAIN, inbox), '/Calendar': (MAIN, 5)}, 'calendar': {'/Calendar': (first, (0, 1), (0, 1), (0, 1))}}


@pytest.mark.parametrize('inbox,status', [(33, 'COMPLETED'), (31, 'FAILED')], ids=['3 of 38 gone', '5 of 38 gone'])
async def test_neither_the_tree_nor_items_the_last_listings_left_out_are_the_measure_of_the_next_run(store, monkeypatch, worker_module, inbox, status):
    b = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(30), **with_calendar(36, first=(0, 1, 8, 9))))
    assert (len(own(b)), len(dumped(b.stored)), b.count, b.kept['items_recoverable'], b.kept['items_left_out']) == (40, 32, 72, 32, 2)
    for _run in range(2):
        b = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(30), **with_calendar(inbox)))
        assert b.status == status
        if status == 'COMPLETED':
            assert b.extra['archive_capture']['baseline_count'] == 38 and (len(own(b)), len(dumped(b.stored))) == (35, 32)


async def test_of_two_equal_backups_the_newer_is_compared_with_whatever_the_tree_held(store, monkeypatch, worker_module):
    """One mail changed, and the tree got smaller: the next run must not go back to the older backup because that one holds more."""
    def after():
        source = Dumpster(recoverable=many(5))
        source.change_key, source.keys = {('M.Inbox', 39): 'b'}, {'i.Inbox.39': 'b'}
        return source
    await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(30)))
    assert [(await go(store, monkeypatch, worker_module, after())).exported for _ in range(3)] == [['i.Inbox.39'], [], []]


@pytest.mark.parametrize('end', ['this', 'a64217d6'])
async def test_the_ledger_of_the_tree_does_not_count_for_the_archives_own_items(store, monkeypatch, worker_module, end):
    """A folder of the tree counts more than it lists too, and an item leaves it between two listings. The number of the archive's own
    is written when they are named, for an older build that ends the run."""
    folder, asked = MAIN + '/M-ri.Deletions', []

    def gap():
        source = Dumpster(**with_calendar(36, first=(0, 1, 8, 9)))
        plain = source._get
        asked.clear()

        async def get(url, params=None, on_activity=None, *, on_page=None):
            if url == folder:       # the folder alone, asked again for its count
                return {**source.folder(MAIN, 'Deletions'), 'totalItemCount': 9}

            async def page(p, link):
                if url.startswith(folder + '/items'):
                    asked.append(url)
                    gone = [{**p['value'][0], 'id': 'd-gone'}] if len(asked) == 1 else []
                    p = {**p, 'value': p['value'] + gone, **({'@odata.deltaLink': url + '?$deltatoken=end'} if 'delta' in url else {})}
                else:
                    p = {**p, 'value': [{**f, 'totalItemCount': 9} if f.get('id') == 'M-ri.Deletions' else f for f in p['value']]}
                return await on_page(p, link)
            return await plain(folder + '/items' if url.startswith(folder + '/items/') else url, params, on_activity, on_page=page if on_page else None)
        source._get = get
        return source
    lost = await open_run(store, monkeypatch, worker_module, gap())
    assert len(asked) > 2
    b = await go(store, monkeypatch, worker_module, gap(), build=end, resume=lost.parts)
    assert (b.status, len(own(b)), b.kept['items_left_out']) == ('PARTIAL', 40, 2)


# --- what Microsoft does not give is a note, what the share does not reach makes the backup PARTIAL (review 3, 4, 5, 10) ---------


@pytest.mark.parametrize('changes,status', [({'recoverable': {}}, None), ({'fails': {ROOT_LIST: http(403)}}, 403), ({'fails': {ROOT_LIST: x.missing}}, 404)],
                         ids=['not shown', 'refused', '404'])
async def test_a_tree_microsoft_does_not_give_is_named(store, monkeypatch, worker_module, changes, status):
    await go(store, monkeypatch, worker_module, Dumpster())
    source = Dumpster(**changes)
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps, b.stamp) == ('COMPLETED', [(NOT_SHOWN, 1, 0, ['/Recoverable Items'])], 2)
    assert (b.api['archiveProviderGaps'][0]['side'], b.api['archiveProviderGaps'][0]['httpStatus']) == ('microsoft', status)
    assert source.asked[ROOT_LIST] == 2 and source.exported == []        # asked again once
    assert len(b.stored) == 49 and len(dumped(b.stored)) == 5       # not read this time is not gone
    b = await go(store, monkeypatch, worker_module, Dumpster())
    assert (b.exported, b.gaps, len(b.stored)) == ([], [], 49)


@pytest.mark.parametrize('answer', [timeout, server_error], ids=['timeout', '500'])
@pytest.mark.parametrize('question', [MAIN + '/M-root/childFolders', MAIN + '/M-ri/childFolders', MAIN + '/M-ri.Purges/items'], ids=['tree', 'folders', 'items'])
async def test_a_question_microsoft_does_not_answer_is_left_to_the_next_backup(store, monkeypatch, worker_module, question, answer):
    await go(store, monkeypatch, worker_module, Dumpster())
    b = await go(store, monkeypatch, worker_module, Dumpster(fails={question: answer}))
    left = (2, ['/Recoverable Items/Purges']) if 'Purges' in question else (0, ['/Recoverable Items'])
    assert (b.status, b.reason, b.stamp, b.is_point, b.gaps) == ('PARTIAL', OPEN, 1, True, [(LEFT, 1, *left)])
    assert b.api['archiveProviderGaps'][0]['side'] == 'backup'
    assert len(own(b)) == 44 and len(dumped(b.stored)) == 5 and b.exported == []
    b = await go(store, monkeypatch, worker_module, Dumpster())
    assert (b.status, b.gaps, len(b.stored), b.exported) == ('COMPLETED', [], 49, [])


async def test_after_a_backup_with_an_open_tree_the_archive_itself_goes_on_as_after_a_complete_one(store, monkeypatch, worker_module):
    """What it is compared with, what it is measured by, what it points at or builds on, what it asks and exports."""
    days = [BOX, BOX, BOX, {**BOX, '/Inbox': (MAIN, 41)}, {**BOX, '/Inbox': (MAIN, 41)}, {**BOX, '/Inbox': (MAIN, 41)}]
    seen = {}
    for name, fails in (('answered', {}), ('open', {MAIN + '/M-ri.Purges/items': timeout, MAIN + '/M-ri.Versions/items': server_error})):
        made = []
        for box in days:
            source = Dumpster(box, fails=fails)
            b = await go(store, monkeypatch, worker_module, source)
            assert (b.status, b.reason) == (('PARTIAL', OPEN) if fails else ('COMPLETED', None))
            assert b.snapshot.extra_data.get('degraded_reason') == b.reason
            capture, order = b.extra['archive_capture'], [m.id for m, _ in made]
            named = lambda sid: order.index(sid) if sid in order else sid and 'itself'
            made.append((b, (named(b.pointer), named(b.base), str(capture.get('prior_snapshot_id')) == str(order[-1]) if order else None, capture.get('baseline_count'), b.is_point,
                sorted(own(b)), [i for i in b.exported if i[:2] == 'i.'], [url for url, _ in source.log if '-r' not in url])))
        seen[name] = [facts for _, facts in made]
        async with store.factory.begin() as db:
            await db.execute(text("UPDATE snapshots SET status='FAILED'"))
    assert seen['open'] == seen['answered'] and seen['open'][1][0] == 0 and seen['open'][4][0] == 3


async def test_a_gap_of_the_archive_itself_stays_the_reason_when_the_tree_is_open_too(store, monkeypatch, worker_module):
    b = await go(store, monkeypatch, worker_module, Dumpster(fails={MAIN + '/M.Notes/items': timeout, MAIN + '/M-ri.Purges/items': timeout}))
    assert b.status == 'PARTIAL' and b.reason and b.reason != OPEN and 'archive_recoverable_open' not in b.extra and LEFT in [g[0] for g in b.gaps]


PURGES_OPEN = {'fails': {MAIN + '/M-ri.Purges/items': timeout}}


async def test_an_open_tree_beside_a_gap_of_the_archive_itself_changes_nothing_for_that_one(store, monkeypatch, worker_module):
    """A run without one points at the last backup whether that one's tree was open or not."""
    own_gap = {MAIN + '/M.Notes/items': timeout}
    await go(store, monkeypatch, worker_module, Dumpster())
    for what in ('open', 'both', 'both', 'own', 'open', 'none', 'open', 'none'):
        fails = {**(own_gap if what in ('both', 'own') else {}), **(PURGES_OPEN['fails'] if what in ('both', 'open') else {})}
        b = await go(store, monkeypatch, worker_module, Dumpster(fails=fails))
        flag = b.extra.get('archive_recoverable_open', False)
        assert (b.status, len(b.stored), flag) == ('COMPLETED' if what == 'none' else 'PARTIAL', 45 if what in ('both', 'own') else 49, what == 'open')
        assert (bool(b.pointer), b.reason == OPEN, b.exported) == (what in ('open', 'none'), what == 'open', []), what


async def test_a_folder_microsoft_refuses_is_no_longer_called_complete_when_the_tree_is_open(store, monkeypatch, worker_module):
    """A note alone leaves the backup COMPLETED; the reason of the open tree must not deny it."""
    box = {'/Inbox': (MAIN, 20), '/P': (AUX1, 3), '/Quiet': (MAIN, 2)}
    b = await go(store, monkeypatch, worker_module, Dumpster(box, uncounted=('/Quiet',), fails={MAIN + '/delta': http(403), **PURGES_OPEN['fails']}))
    assert (b.status, b.reason) == ('PARTIAL', OPEN.replace(' complete,', ' complete except for what this backup names,')) and b.extra['archive_recoverable_open']
    assert 'archive_list_refused' in [g[0] for g in b.gaps]


async def test_retention_keeps_the_newest_backup_of_a_period_also_when_its_tree_is_open(store, monkeypatch, worker_module):
    """It holds all of the archive itself. A backup with a gap of the archive itself still stands behind a complete one."""
    from datetime import datetime, timedelta
    from shared.models import Snapshot
    from shared.retention_cleanup import _gfs_keep_ids_inner
    made = [await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 40 + day), '/Notes': (MAIN, 4)}, fails=fails))
            for day, fails in enumerate(({}, PURGES_OPEN['fails'], {MAIN + '/M.Notes/items': timeout}))]
    async with store.factory() as db:
        by_id = {s.id: s for s in await db.scalars(select(Snapshot).where(Snapshot.id.in_([b.id for b in made])))}
    march = [by_id[b.id] for b in made]
    for day, snap in enumerate(march):
        snap.started_at = snap.created_at = datetime(2026, 3, 2, 6) + timedelta(days=day)
        snap.item_count = snap.bytes_total = 9
    april = Snapshot(id=uuid4(), started_at=datetime(2026, 4, 5), created_at=datetime(2026, 4, 5), status=march[0].status, item_count=60, bytes_total=99)
    april.status = type(march[0].status)('COMPLETED')
    kept = _gfs_keep_ids_inner([*march, april], SimpleNamespace(gfs_daily_count=0, gfs_weekly_count=0, gfs_monthly_count=12, gfs_yearly_count=0))
    assert march[1].id in kept and march[2].id not in kept


@pytest.mark.parametrize('order', [('whole', 'open', 'open'), ('open', 'open', 'open'), ('whole', 'open', 'whole', 'open'), ('open', 'whole', 'open')], ids='-'.join)
@pytest.mark.parametrize('grows', [False, True], ids=['unchanged', 'a mail more every run'])
async def test_retention_can_delete_the_backups_that_later_ones_with_an_open_tree_show(store, monkeypatch, worker_module, order, grows):
    """One after the other, the oldest first. What the others show stays as it was."""
    from shared.retention_cleanup import _delete_snapshots
    made = [await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 40 + n * grows), '/Notes': (MAIN, 4)}, **(PURGES_OPEN if what == 'open' else {})))
            for n, what in enumerate(order)]
    assert [b.status for b in made] == ['PARTIAL' if what == 'open' else 'COMPLETED' for what in order] and bool(made[-1].pointer) != grows
    for n, oldest in enumerate(made[:-1], 1):
        async with store.factory.begin() as db:
            await db.execute(text('SET CONSTRAINTS ALL DEFERRED'))
            assert await _delete_snapshots(db, {oldest.id}) == 1
        assert [await rows(store, b.snapshot) for b in made[n:]] == [b.stored for b in made[n:]]
    b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 40 + (len(order) - 1) * grows), '/Notes': (MAIN, 4)}))
    assert (b.status, b.stored.keys() - made[-1].stored.keys() - {'p1', 'p2'}, [i for i in b.exported if i[:2] == 'i.']) == ('COMPLETED', set(), [])


async def test_only_the_first_backup_left_takes_over_the_rows_of_a_deleted_one(store, monkeypatch, worker_module):
    """The first is PARTIAL for more than its tree: it may not take them over and cannot point at a younger one, so they stay."""
    from shared.retention_cleanup import _delete_snapshots
    made = [await go(store, monkeypatch, worker_module, Dumpster(**what)) for what in ({}, PURGES_OPEN, PURGES_OPEN)]
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE snapshots SET extra_data=(extra_data::jsonb - 'archive_recoverable_open')::json WHERE id=:s"), {'s': made[1].id})
    for doomed, gone in (({made[0].id}, 0), ({made[0].id, made[1].id}, 2)):
        async with store.factory.begin() as db:
            await db.execute(text('SET CONSTRAINTS ALL DEFERRED'))
            assert await _delete_snapshots(db, doomed) == gone
        assert [await rows(store, b.snapshot) for b in made[gone:]] == [b.stored for b in made[gone:]]


@pytest.mark.parametrize('how', ['begin_resume', 'recover'])
@pytest.mark.parametrize('status,flag,state', [('PARTIAL', True, 'COMPLETED'), ('PARTIAL', False, 'PARTIAL'), ('FAILED', True, 'PARTIAL')],
                         ids=['only the tree is open', 'a gap of its own', 'failed'])
async def test_the_copy_job_of_a_backup_with_an_open_tree_is_complete(store, monkeypatch, worker_module, how, status, flag, state):
    """Its worker was lost after the end of the run. A copy job that is not COMPLETED takes the backup away from every later run."""
    from shared.backup_settlement import recover
    from shared.copy_workflow import begin_resume
    from shared.models import CopyWorkflow
    b, owner, key = await go(store, monkeypatch, worker_module, Dumpster(**PURGES_OPEN)), uuid4(), uuid4()
    assert b.extra['archive_recoverable_open'] is True
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE snapshots SET status=CAST(:st AS snapshotstatus), extra_data=(extra_data::jsonb || jsonb_build_object("
                              "'archive_recoverable_open', CAST(:f AS boolean)))::json WHERE id=:s"), {'s': b.id, 'st': status, 'f': flag})
        db.add(CopyWorkflow(id=key, tenant_id=store.tenant, resource_id=store.resource, job_id=b.snapshot.job_id, target_snapshot_id=b.id, leaf_key=str(b.id), state='WAITING'))
    if how == 'begin_resume':
        assert await begin_resume(store.factory, key, owner) is None
    else:
        async with store.factory.begin() as db:
            await db.execute(text("UPDATE copy_workflows SET lease_owner_id=:o, lease_expires_at=clock_timestamp() + interval '1 minute' WHERE id=:k"), {'o': owner, 'k': key})
        async with store.factory.begin() as db:
            await recover(db, CopyWorkflow, key, owner, 0)
    async with store.factory() as db:
        assert await db.scalar(text('SELECT state FROM copy_workflows WHERE id=:k'), {'k': key}) == state


async def test_what_was_not_read_is_kept_and_what_was_read_and_is_gone_is_not(store, monkeypatch, worker_module):
    await go(store, monkeypatch, worker_module, Dumpster())
    b = await go(store, monkeypatch, worker_module, Dumpster(recoverable={MAIN: {**RI, 'Deletions': ['d2', 'd9'], 'Purges': []}}, fails={MAIN + '/M-ri.Purges/items': timeout}))
    assert dumped(b.stored) == {'d2', 'd9', 'p1', 'p2'} and (b.status, b.gaps) == ('PARTIAL', [(LEFT, 1, 0, ['/Recoverable Items/Purges'])])


async def test_101_folders_of_the_tree_that_do_not_answer_cost_the_archive_nothing(store, monkeypatch, worker_module):
    folders = {f'Purges/K{i:03}': ['x'] for i in range(101)}
    b = await go(store, monkeypatch, worker_module, Dumpster(recoverable={MAIN: {**RI, **folders}}, fails={f'{MAIN}/M-ri.{f.replace("/", ".")}/items': timeout for f in folders}))
    assert (b.status, b.reason, len(own(b)), dumped(b.stored)) == ('PARTIAL', OPEN, 44, {'d1', 'd2', 'd3', 'p1', 'p2'})
    assert b.gaps == [(LEFT, 101, 101, [f'/Recoverable Items/Purges/K{i:03}' for i in range(3)])]


async def test_an_empty_archive_with_a_recoverable_folder_that_does_not_answer_is_not_failed(store, monkeypatch, worker_module):
    source = Dumpster({'/Inbox': (MAIN, 0)}, {MAIN: {'Purges': []}}, fails={MAIN + '/M-ri.Purges/items': timeout})
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.reason, b.stored) == ('PARTIAL', OPEN, {})


async def test_an_item_that_expired_between_its_listing_and_its_export_is_no_gap(store, monkeypatch, worker_module):
    """Microsoft empties Recoverable Items all day."""
    await go(store, monkeypatch, worker_module, Dumpster(), build='a64217d6')
    for day in range(1, 5):
        gone = f'Deletions-{day}'
        b = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(58)), item_errors={gone: 'ErrorItemNotFound'})
        assert (b.status, b.reason, b.gaps, b.stamp) == ('COMPLETED', None, [], 2)
        assert len(b.exported) == (60 if day == 1 else 1) and gone not in b.stored or day > 1


async def test_an_item_microsoft_refuses_is_named_with_its_code_and_its_last_version_is_kept(store, monkeypatch, worker_module):
    await go(store, monkeypatch, worker_module, Dumpster())
    source = Dumpster(recoverable={MAIN: {**RI, 'Deletions': ['d1', 'd2', 'd3', 'd4']}})
    b = await go(store, monkeypatch, worker_module, source, item_errors={'d4': 'ErrorCorruptData'})
    assert (b.status, b.reason, b.gaps, b.stamp) == ('COMPLETED', None, [(REFUSED, 1, 1, ['/Recoverable Items/Deletions'])], 2)
    assert (b.api['archiveProviderGaps'][0]['side'], b.api['archiveProviderGaps'][0]['code']) == ('microsoft', 'ErrorCorruptData')
    assert dumped(b.stored) == {'d1', 'd2', 'd3', 'p1', 'p2'}


async def test_an_item_exchange_is_too_busy_for_is_left_to_the_next_backup(store, monkeypatch, worker_module):
    b = await go(store, monkeypatch, worker_module, Dumpster(), item_errors={'d2': 'ErrorServerBusy'})
    assert (b.status, b.gaps, b.new) == ('PARTIAL', [(LEFT, 1, 1, ['/Recoverable Items/Deletions'])], 48)
    b = await go(store, monkeypatch, worker_module, Dumpster())
    assert (b.exported, b.gaps, len(b.stored)) == (['d2'], [], 49)


async def test_a_changed_item_that_cannot_be_read_keeps_its_last_version(store, monkeypatch, worker_module):
    await go(store, monkeypatch, worker_module, Dumpster())
    source = Dumpster()
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        async def other(page, link):
            await on_page({**page, 'value': [{**v, 'changeKey': 'b'} if v['id'] == 'd2' else v for v in page['value']]}, link)
        return await plain(url, params, on_activity, on_page=other if on_page else None)
    source._get, source.keys = get, {'d2': 'b'}
    b = await go(store, monkeypatch, worker_module, source, item_errors={'d2': 'ErrorServerBusy'})
    assert (b.status, len(b.stored), b.exported) == ('PARTIAL', 49, ['d2'])
    for inbox, exported in ((40, ['d2']), (41, ['i.Inbox.40'])):        # then the last version is kept, not the one in the base of both
        source.tree = {'/Inbox': (MAIN, inbox), '/Notes': (MAIN, 4)}
        b = await go(store, monkeypatch, worker_module, source)
        assert (b.status, len(b.stored), b.exported, b.gaps, b.base is None) == ('COMPLETED', inbox + 9, exported, [], False)
        async with store.factory() as db:
            assert await db.scalar(text("SELECT metadata->>'changeKey' FROM snapshot_items_effective(:s) WHERE external_id='d2'"), {'s': b.id}) == 'b'


@pytest.mark.parametrize('moves', [1, 3])
async def test_a_folder_that_empties_while_it_is_read_is_no_gap(store, monkeypatch, worker_module, moves):
    """Every reading of Purges finds ``moves`` fewer items than the one before."""
    left = {'n': 40}

    class Moving(Dumpster):
        def folder(self, box, path):
            made = super().folder(box, path)
            return {**made, 'totalItemCount': left['n']} if path == 'Purges' else made

        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            if url == MAIN + '/M-ri.Purges' and on_page is None:
                return self.folder(MAIN, 'Purges')
            if url.startswith(MAIN + '/M-ri.Purges/items'):
                left['n'] -= moves
                end = {'@odata.deltaLink': url + '?$deltatoken=end'} if url.endswith('delta') else {}
                return await on_page({'value': [{'id': f'p{i}', 'changeKey': 'a', 'size': 3, 'type': 'IPM.Note'} for i in range(left['n'])], **end}, url)
            return await super()._get(url, params, on_activity, on_page=on_page)
    b = await go(store, monkeypatch, worker_module, Moving())
    assert (b.status, b.reason, b.gaps, len(own(b))) == ('COMPLETED', None, [], 44) and len(dumped(b.stored)) >= left['n']


ANSWERS = {
    **{f'HTTP {status}': (lambda status=status: Dumpster(fails={ROOT_LIST: http(status)}), NOT_SHOWN) for status in (308, 400, 403, 404, 423)},
    **{f'HTTP {status}': (lambda status=status: Dumpster(fails={ROOT_LIST: http(status)}), LEFT) for status in (429, 500, 502, 503)},
    'timeout': (lambda: Dumpster(fails={ROOT_LIST: timeout}), LEFT),
    'listed folders without a parent': (lambda: without_parent(Dumpster()), NOT_SHOWN),
}


def without_parent(source):
    plain = source.entry
    source.entry = lambda box, path: {k: v for k, v in plain(box, path).items() if k != 'parentFolderId'}
    return source


@pytest.mark.parametrize('answer', ANSWERS)
async def test_every_answer_to_the_question_for_the_tree_leaves_the_archive_complete(store, monkeypatch, worker_module, answer):
    make, note = ANSWERS[answer]
    b = await go(store, monkeypatch, worker_module, make())
    assert (b.status, b.reason, [g[0] for g in b.gaps], len(own(b)), dumped(b.stored)) == (*(('PARTIAL', OPEN) if note == LEFT else ('COMPLETED', None)), [note], 44, set())


@pytest.mark.parametrize('lanes', [1, 3])
async def test_a_question_for_the_tree_that_must_wait_holds_no_item_of_the_archive_and_ends_with_its_share(store, monkeypatch, worker_module, lanes):
    """Microsoft: "later", for as long as it is asked, in three mailboxes. One share for all of them, whatever their number."""
    monkeypatch.setenv('PROVIDER_5XX_GIVE_UP_S', '3')
    conf = runner.settings()
    conf.ARCHIVE_FOLDER_CONCURRENCY = lanes
    fails = {box + f'/{tag}-root/childFolders': (lambda url: x.throttled(0)) for box, tag in ((MAIN, 'M'), (AUX1, 'Aux1'), (AUX2, 'Aux2'))}
    source, began, compared, classify = Dumpster(SPREAD, {MAIN: RI}, fails=fails), asyncio.get_running_loop().time(), [], ArchiveCapture.classify

    async def counted(self, *args, **kw):
        compared.append(self)
        await classify(self, *args, **kw)
    monkeypatch.setattr(ArchiveCapture, 'classify', counted)
    first = await go(store, monkeypatch, worker_module, source, conf=conf)
    assert first.status == 'LOST' and len(source.exported) == 6      # all of the archive itself, in the first turn
    listed = [url for url, _ in source.log if url.endswith('/items')]
    b = await go(store, monkeypatch, worker_module, source, conf=conf, resume=first.parts, turns=500)
    assert (b.status, b.gaps, len(b.stored)) == ('PARTIAL', [(LEFT, 1, 0, ['/Recoverable Items'])], 6)
    assert [url for url, _ in source.log if url.endswith('/items')] == listed and source.exported == []      # nothing of it is read again,
    assert len(compared) == 1       # or compared and copied again
    assert asyncio.get_running_loop().time() - began < 30


def waits(seconds, times):
    """Microsoft's "later", as the real client meets it (provider_http.AdmittedHttpClient.request)."""
    from shared.provider_admission import ProviderDeferred
    from shared.provider_runtime import defer_provider, wait_held_deferral
    left = {'n': times}

    async def wait():
        while left['n']:
            left['n'] -= 1
            try:
                defer_provider(ProviderDeferred(None, seconds, stage='provider_throttle', status=429))
            except ProviderTurnDeferred as deferred:
                await wait_held_deferral(deferred)
    return wait


@pytest.mark.parametrize('question', [ROOT_LIST, MAIN + '/M-ri.Purges/items'], ids=['tree', 'items'])
@pytest.mark.parametrize('seconds,times,share,note', [(0.05, 3, '900', []), (600, 1, '5', [LEFT])], ids=['short', 'longer than its share'])
async def test_a_wait_microsoft_asks_for_is_waited_out_within_the_share(store, monkeypatch, worker_module, question, seconds, times, share, note):
    monkeypatch.setenv('PROVIDER_5XX_GIVE_UP_S', share)
    source, wait = Dumpster(), waits(seconds, times)
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        if url == question:
            await wait()
        return await plain(url, params, on_activity, on_page=on_page)
    source._get, began = get, asyncio.get_running_loop().time()
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, [g[0] for g in b.gaps], len(own(b))) == ('PARTIAL' if note else 'COMPLETED', note, 44)
    assert dumped(b.stored) == {*RI['Deletions'], *RI['Purges']} - ({*RI['Purges'], *(RI['Deletions'] if question == ROOT_LIST else [])} if note else set())
    assert asyncio.get_running_loop().time() - began < 20


async def test_a_wait_cut_off_with_the_share_does_not_hand_the_finished_run_back(store, monkeypatch, worker_module):
    """In a provider turn: a wait nobody sat out would make the runner hand the turn back (ProviderExecution.unwaited)."""
    from shared import provider_runtime as runtime
    from shared.provider_admission import ProviderDeferred
    monkeypatch.setenv('PROVIDER_5XX_GIVE_UP_S', '1.5')
    source, execution = Dumpster(), runtime.ProviderExecution(store.factory, SimpleNamespace(work_id=None, snapshot_id=None))

    async def nobody():
        return False
    monkeypatch.setattr(runtime, 'other_provider_work_waiting', nobody)
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        if url == ROOT_LIST:
            try:
                runtime.defer_provider(ProviderDeferred(None, 600, stage='provider_throttle', status=429))
            except ProviderTurnDeferred:
                await asyncio.sleep(600)
        return await plain(url, params, on_activity, on_page=on_page)
    source._get, other = get, object()
    execution.unwaited[1] = other
    token = runtime._EXECUTION.set(execution)
    try:
        b = await go(store, monkeypatch, worker_module, source)
    finally:
        runtime._EXECUTION.reset(token)
    assert (b.status, [g[0] for g in b.gaps], len(own(b)), execution.unwaited, execution.deferred) == ('PARTIAL', [LEFT], 44, {1: other}, None)


async def test_the_tree_keeps_its_worker_although_others_wait(store, monkeypatch, worker_module):
    """A turn handed over after every page would use up the share waiting in the queue. The archive's own walk hands it over."""
    source = Dumpster()

    async def others(*args):
        return len(source.exported) >= 44
    monkeypatch.setattr('shared.provider_runtime.other_provider_work_waiting', others)
    b = await go(store, monkeypatch, worker_module, source)
    assert (b.status, b.gaps, len(dumped(b.stored))) == ('COMPLETED', [], 5)


async def test_a_tree_larger_than_its_share_is_completed_by_the_next_backups_and_nothing_is_exported_twice(store, monkeypatch, worker_module):
    """The first backup after the update: the archive itself as ever, of the tree what fits."""
    await go(store, monkeypatch, worker_module, Dumpster(), build='a64217d6')
    exported, held, plain = [], 0, recoverable_items.RecoverableCapture.export_batch
    for run in range(1, 30):
        source, batches = Dumpster(recoverable={MAIN: {'Deletions': [f'd{n}' for n in range(1000)]}}), []
        with monkeypatch.context() as patch:
            async def until_its_share_is_used_up(self, **kw):
                batches.append(1)
                if len(batches) > 12:
                    patch.setenv('PROVIDER_5XX_GIVE_UP_S', '0')
                return await plain(self, **kw)
            patch.setattr(recoverable_items.RecoverableCapture, 'export_batch', until_its_share_is_used_up)
            b = await go(store, monkeypatch, worker_module, source)
        assert len(dumped(b.stored)) > held       # every run brings more
        exported, held = exported + b.exported, len(dumped(b.stored))
        assert (b.status, b.reason, len(own(b)), b.stamp, b.is_point) == (*(('COMPLETED', None, 44, 2) if held == 1000 else ('PARTIAL', OPEN, 44, 1)), True)
        assert b.gaps == ([] if held == 1000 else [(LEFT, 1, 1000 - held, ['/Recoverable Items/Deletions'])])
        if not b.gaps:
            break
    assert held == 1000 and run > 1 and len(exported) == len(set(exported)) == 1000


TREE_TOO_LARGE = ("The archive's mail is complete, only its Recoverable Items are open: not all of them were read in this backup, "
                  "and a folder of them is too large to be listed in one backup")


def share_of(monkeypatch, listing, seconds=60):
    """``listing()``: whether time is left to list the tree, ``seconds`` for one request; there is always enough for the export."""
    monkeypatch.setattr(recoverable_items.RecoverableCapture, 'listing_seconds', lambda self, shares=1: 60 if shares > 1 else seconds if listing() else 0)
    conf = runner.settings()
    conf.ARCHIVE_FOLDER_CONCURRENCY = 1
    return conf


async def test_a_backup_begins_with_the_folders_of_the_tree_that_the_last_ones_did_not_reach(store, monkeypatch, worker_module):
    """Twelve folders, time for two in each backup: after six all are in, and then the one read longest ago is next."""
    names, read = [*(f'F{n:02}' for n in range(11)), 'F00/In'], []
    tree = {MAIN: {name: [f'{name}-{k}' for k in range(3)] for name in names}}

    async def run(folders=2, **changes):
        source, before = Dumpster(recoverable=tree, **changes), len(read)
        plain = source._get

        async def get(url, params=None, on_activity=None, *, on_page=None):
            if '-ri.F' in url and url.endswith('/items'):
                read.append(url.split('-ri.')[1].split('/')[0])
            return await plain(url, params, on_activity, on_page=on_page)
        source._get = get
        with monkeypatch.context() as patch:
            conf = share_of(patch, lambda: len(read) - before < folders)
            return await go(store, monkeypatch, worker_module, source, conf=conf)
    for n in range(1, 7):
        b = await run()
        assert (b.status, b.reason, len(dumped(b.stored)), [g[0] for g in b.gaps]) == ('PARTIAL', OPEN, 6 * n, [LEFT])
        assert n > 1 or b.gaps[0][1] == 1 + 12 - 2      # Recoverable Items itself; every folder is known before the first is read
    assert len(read) == len(set(read)) == 12
    for n in range(1, 4):
        b = await run()
        assert (b.status, len(dumped(b.stored)), b.exported) == ('PARTIAL', 36, [])
        assert set(read[10 + 2 * n:12 + 2 * n]) == set(read[2 * n - 2:2 * n])
        assert (await run(fails={MAIN + '/M-ri/childFolders': timeout})).status == 'PARTIAL' and len(read) == 12 + 2 * n     # which folders there are: no answer
    b = await run(folders=99)
    assert (b.status, b.reason, b.gaps, len(b.stored), b.exported) == ('COMPLETED', None, [], 80, [])
    assert b.extra['archive_recoverable_capture']['turns'] == {}


@pytest.mark.parametrize('answers', [True, False], ids=['too large', 'no answer'])
async def test_a_folder_that_one_backup_cannot_list_is_named_as_such_and_does_not_keep_the_others_out(store, monkeypatch, worker_module, answers):
    """What came of it is in the backup. The next one begins with it: cut off again, it does not fit, and the others go first from then
    on. If Microsoft sent no page of it, nobody can say that it is too large."""
    tree, read = {MAIN: {'Big': [f'big-{n}' for n in range(6)], **{f'F{n}': [f'f{n}'] for n in range(4)}}}, []
    note, reason = (TOO_LARGE, TREE_TOO_LARGE) if answers else (LEFT, OPEN)

    async def run(fits=False, folders=9):
        source, used_up = Dumpster(recoverable=tree), []
        plain = source._get
        read.clear()

        async def get(url, params=None, on_activity=None, *, on_page=None):
            if '-ri.' in url and url.endswith('/items'):
                read.append(url.split('-ri.')[1].split('/')[0])

            async def first_half(page, link):
                used_up.append(True)
                if answers:
                    await on_page({**page, 'value': page['value'][:3], '@odata.nextLink': url + '?$skip=3'}, link)
                await asyncio.sleep(30)
            return await plain(url, params, on_activity, on_page=first_half if 'ri.Big/items' in url and not fits else on_page)
        source._get = get
        with monkeypatch.context() as patch:
            conf = share_of(patch, lambda: not used_up and len(read) < folders, 60 if answers else 2)
            return await go(store, monkeypatch, worker_module, source, conf=conf)
    first = await run()
    assert (first.status, first.reason, {g[0] for g in first.gaps}) == ('PARTIAL', OPEN, {LEFT}) and read[-1] == 'Big'
    second = await run()
    assert read == ['Big'] and (second.status, second.reason) == ('PARTIAL', reason) and {g['side'] for g in second.api['archiveProviderGaps']} == {'backup'}
    if answers:
        assert (TOO_LARGE, 1, 3, ['/Recoverable Items/Big']) in second.gaps
    for again in range(3):
        b = await run()
        others = answers or again % 2 == 0      # they go first, but one that got no page while it was last is first the next time
        assert read[-1] == 'Big' and len(read) == (5 if others else 1) and (b.status, b.reason) == ('PARTIAL', reason)
        assert dumped(b.stored) == {'f0', 'f1', 'f2', 'f3'} | ({'big-0', 'big-1', 'big-2'} if answers else set())
        if others:
            assert b.gaps == [(note, 1, 3 if answers else 6, ['/Recoverable Items/Big'])]
    if answers:
        b = await run(folders=1)        # not reached this time, but still known
        assert 'Big' not in read and (b.reason, note in [g[0] for g in b.gaps]) == (reason, True)
    b = await run(fits=True)
    assert (b.status, b.reason, b.gaps, len(dumped(b.stored))) == ('COMPLETED', None, [], 10)


async def test_a_failure_of_ours_while_the_tree_is_read_or_published_costs_the_archive_nothing(store, monkeypatch, worker_module):
    await go(store, monkeypatch, worker_module, Dumpster())
    for name in ('compare', 'export_batch', '_show'):
        async def broken(*args, **kw):
            raise RuntimeError('a fault')
        with monkeypatch.context() as patch:
            patch.setattr(*((recoverable_items, name) if name == '_show' else (recoverable_items.RecoverableCapture, name)), broken)
            b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 39), '/Notes': (MAIN, 4)}, many(4)))
        assert (b.status, b.reason, len(own(b)), b.stamp, b.is_point) == ('PARTIAL', OPEN, 43, 1, True), name
        assert [g[0] for g in b.gaps] == [LEFT], name
    b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 39), '/Notes': (MAIN, 4)}, many(4)))
    assert (b.status, b.gaps, len(dumped(b.stored)), len(own(b))) == ('COMPLETED', [], 6, 43)


async def test_rows_whose_backup_retention_takes_meanwhile_are_named_and_read_again(store, monkeypatch, worker_module):
    await go(store, monkeypatch, worker_module, Dumpster(), build='a64217d6')
    last = await go(store, monkeypatch, worker_module, Dumpster())
    source, compare = Dumpster({'/Inbox': (MAIN, 39), '/Notes': (MAIN, 4)}), recoverable_items.RecoverableCapture.compare

    async def then_deleted(self):
        await compare(self)
        async with store.factory.begin() as db:
            await db.execute(text("UPDATE snapshots SET status='PENDING_DELETION' WHERE id=:s"), {'s': last.id})
    with monkeypatch.context() as patch:
        patch.setattr(recoverable_items.RecoverableCapture, 'compare', then_deleted)
        b = await go(store, patch, worker_module, source)
    assert (b.status, b.reason, len(own(b)), dumped(b.stored), b.gaps) == ('PARTIAL', OPEN, 43, set(), [(LEFT, 1, 5, ['/Recoverable Items'])])
    b = await go(store, monkeypatch, worker_module, Dumpster({'/Inbox': (MAIN, 39), '/Notes': (MAIN, 4)}))
    assert (b.status, b.gaps, sorted(b.exported)) == ('COMPLETED', [], ['d1', 'd2', 'd3', 'p1', 'p2'])


# --- two builds, two workers (review 2, 11) ------------------------------------------------------------------------------------


@pytest.mark.parametrize('box', [BOX, {'/Inbox': (MAIN, 40), '/Old': (AUX1, 4)}], ids=['one mailbox', 'several'])
@pytest.mark.parametrize('old', ['731bba0e', 'de18e14b', 'a64217d6'])
async def test_an_older_build_after_a_rollback_does_not_fail_and_nothing_is_exported_twice(store, monkeypatch, worker_module, old, box):
    """They know nothing of the difference and fail a run below 90 % of the best backup of 30 days. a64217d6 goes on from a backup it
    may mistake for one of its own over several mailboxes (archive_read_where_listed), whatever else that one says."""
    await go(store, monkeypatch, worker_module, Dumpster(box), build=old)
    for name, count, new in (('this', 104, 60), (old, 44, 0), (old, 44, 0), ('this', 104, 0), ('this', 104, 0)):
        b = await go(store, monkeypatch, worker_module, Dumpster(box, {AUX1: {}, **many(58)}), build=name)
        assert (name, b.status, len(b.stored), len(b.exported)) == (name, 'COMPLETED', count, new)


async def open_run(store, monkeypatch, worker_module, source):
    """A run whose worker is lost when all of the tree is exported."""
    plain = runner.archive._run_recoverable

    async def then_lost(*args, **kw):
        await plain(*args, **kw)
        raise asyncio.CancelledError
    with monkeypatch.context() as patch:
        patch.setattr(runner.archive, '_run_recoverable', then_lost)
        lost = await go(store, patch, worker_module, source)
    assert lost.status == 'LOST' and not dumped(lost.stored)
    return lost


async def give_up(store, monkeypatch, worker_module, lost):
    """The clean-up of the worker ends a run that nobody goes on with."""
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'recoverable'
    await worker._reap_orphan_snapshots_for_job(str(lost.parts[1].job_id), 'time limit')


MORE = {'/Inbox': (MAIN, 41), '/Notes': (MAIN, 4)}


@pytest.mark.parametrize('after', ['this', 'a64217d6'])
async def test_a_run_the_worker_gives_up_shows_nothing_of_the_tree(store, monkeypatch, worker_module, after):
    """_reap_orphan_snapshots_for_job ends it with the rows it holds, and the next run is measured by them."""
    await go(store, monkeypatch, worker_module, Dumpster(), build='a64217d6')
    lost = await open_run(store, monkeypatch, worker_module, Dumpster(MORE, many(58)))
    await give_up(store, monkeypatch, worker_module, lost)
    async with store.factory() as db:
        assert tuple((await db.execute(text('SELECT status::text, item_count FROM snapshots WHERE id=:s'), {'s': lost.parts[1].id})).one()) == ('PARTIAL', 45)
    for name in (after, 'this', 'this'):
        b = await go(store, monkeypatch, worker_module, Dumpster(MORE, many(58)), build=name)
        assert (name, b.status, len(own(b)), len(dumped(b.stored))) == (name, 'COMPLETED', 45, 60 if name == 'this' else 0)


async def test_retention_finds_nothing_of_the_tree_in_a_run_an_older_build_ended(store, monkeypatch, worker_module):
    """It counts all rows of the backup that inherits those of a deleted one."""
    from shared.retention_cleanup import _delete_snapshots
    first = await go(store, monkeypatch, worker_module, Dumpster(), build='a64217d6')
    lost = await open_run(store, monkeypatch, worker_module, Dumpster(MORE, many(58)))
    b = await go(store, monkeypatch, worker_module, Dumpster(MORE, many(58)), build='a64217d6', resume=lost.parts)
    async with store.factory.begin() as db:
        await db.execute(text('SET CONSTRAINTS ALL DEFERRED'))
        assert await _delete_snapshots(db, {first.id}) == 1
        assert await db.scalar(text('SELECT item_count FROM snapshots WHERE id=:s'), {'s': b.id}) == 45
    for name in ('a64217d6', 'this', 'this'):
        b = await go(store, monkeypatch, worker_module, Dumpster(MORE, many(58)), build=name)
        assert (name, b.status, len(own(b))) == (name, 'COMPLETED', 45)


def scheduler_sweep(factory):
    """_sweep_cancelled_snapshots as the scheduler runs it (importing that module starts its runtime)."""
    import ast
    import pathlib
    from shared.copy_workflow import copy_source_pinned_sql
    names = {'_sweep_cancelled_snapshots', 'CANCELLED_SWEEP_BLOBS_SQL'}
    tree = ast.parse((pathlib.Path(__file__).parents[2] / 'services/backup-scheduler/main.py').read_text())
    body = [n for n in ast.walk(tree) if getattr(n, 'name', None) in names or isinstance(n, ast.Assign) and getattr(n.targets[0], 'id', None) in names]
    scope = {'text': text, 'async_session_factory': factory, 'copy_source_pinned_sql': copy_source_pinned_sql}
    exec(compile(ast.Module(body=body, type_ignores=[]), 'backup-scheduler', 'exec'), scope)
    return scope['_sweep_cancelled_snapshots']


@pytest.mark.parametrize('who', ['scheduler', 'worker and job-service'])
async def test_the_files_of_a_cancelled_run_go_with_it(store, monkeypatch, worker_module, who):
    """Both go by the rows of the run. No file of another backup is touched."""
    from shared.backup_cleanup import cleanup_cancelled_snapshots
    from shared.storage.router import router
    first = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(20)))
    source, deleted = Dumpster(MORE, many(58)), []
    lost = await open_run(store, monkeypatch, worker_module, source)
    stored = {path for path, _ in source.uploads}
    assert len(stored) == 1 + 38

    class Files:
        async def delete(self, container, path):
            deleted.append(path)
        delete_blob = delete
    monkeypatch.setattr(router, 'get_store_by_id', lambda backend: Files())
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE jobs SET status='CANCELLED' WHERE id=:j"), {'j': lost.parts[1].job_id})
        await db.execute(text('UPDATE snapshots SET lease_expires_at=NULL WHERE id=:s'), {'s': lost.parts[1].id})
    for _again in range(2):
        if who == 'scheduler':
            await scheduler_sweep(store.factory)()
        else:
            await cleanup_cancelled_snapshots(job_id=lost.parts[1].job_id, session_factory=store.factory, shard=Files(), container_resolver=lambda item: 'archive')
    assert set(deleted) == stored
    async with store.factory() as db:
        assert await db.scalar(text('SELECT count(*) FROM snapshot_items WHERE snapshot_id=:s'), {'s': lost.parts[1].id}) == 0
    assert len(await rows(store, first.snapshot)) == 66
    b = await go(store, monkeypatch, worker_module, Dumpster(MORE, many(58)))
    assert (b.status, len(own(b)), len(dumped(b.stored))) == ('COMPLETED', 45, 60)


async def test_an_export_of_the_tree_shares_no_file_with_another_backup(store, monkeypatch, worker_module):
    """Until the run ends nothing says that it uses the file: a clean-up of the other one would delete it."""
    source = Dumpster()
    await go(store, monkeypatch, worker_module, source)
    assert {path.rpartition('/')[2][0]: bool(checksum) for path, checksum in source.uploads} == {'i': True, 'd': False, 'p': False}


@pytest.mark.parametrize('where', ['export', 'exported'])
@pytest.mark.parametrize('old', ['731bba0e', 'de18e14b', 'a64217d6'])
async def test_a_run_begun_here_and_finished_by_an_older_build_fails_no_later_run_of_either(store, monkeypatch, worker_module, old, where):
    """Nothing of the tree is in the backup before the transaction that ends the run here, with the mark for older builds. (a64217d6
    takes the mark off an archive in one mailbox when it publishes: an early mark alone would not have helped.)"""
    def lost_after(first=None):
        async def run(*args, **kw):
            if first:
                await first(*args, **kw)
            raise asyncio.CancelledError
        return run
    await go(store, monkeypatch, worker_module, Dumpster(), build=old)
    with monkeypatch.context() as patch:
        patch.setattr(*((recoverable_items.RecoverableCapture, 'export_batch', lost_after()) if where == 'export' else
                        (runner.archive, '_run_recoverable', lost_after(runner.archive._run_recoverable))))
        lost = await go(store, patch, worker_module, Dumpster(recoverable=many(58)))
    assert lost.status == 'LOST' and not dumped(lost.stored)
    async with store.factory() as db:       # nothing that anyone could count, list, restore or delete one by one
        assert await db.scalar(text('SELECT count(*) FROM snapshot_items WHERE snapshot_id=:s'), {'s': lost.parts[1].id}) == 0
    b = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(58)), build=old, resume=lost.parts)
    assert (b.status, len(b.stored), b.count) == ('COMPLETED', 44, 44)
    for name in (old, old, 'this', old, 'this', 'this'):
        b = await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(58)), build=name)
        assert (name, b.status, len(b.stored)) == (name, 'COMPLETED', 104 if name == 'this' else 44)
    assert b.exported == []


async def test_a_backup_that_points_at_one_with_the_tree_says_so_from_then_on(store, monkeypatch, worker_module):
    """An older build may end the run; its rows may one day be this backup's own."""
    async def lost(*args, **kw):
        raise asyncio.CancelledError
    await go(store, monkeypatch, worker_module, Dumpster(recoverable=many(58)))
    with monkeypatch.context() as patch:
        patch.setattr(recoverable_items.RecoverableCapture, 'begin', lost)
        begun = await go(store, patch, worker_module, Dumpster(recoverable=many(58)))
    assert begun.status == 'LOST' and len(dumped(begun.stored)) == 60
    b = await go(store, monkeypatch, worker_module, Dumpster(), build='731bba0e', resume=begun.parts)
    assert b.status == 'COMPLETED' and b.extra['archive_recoverable'] is b.extra['chat_carry_forward_failed'] is True and b.kept['items_recoverable'] == 60


@pytest.mark.parametrize('old', ['731bba0e', 'a64217d6'])
async def test_a_run_begun_by_an_older_build_and_finished_here_has_the_tree_too(store, monkeypatch, worker_module, old):
    source = Dumpster(recoverable=many(58))
    plain = x.dies_at(source, 3)
    lost = await go(store, monkeypatch, worker_module, source, build=old)
    assert lost.status == 'LOST'
    source._get = plain
    b = await go(store, monkeypatch, worker_module, source, resume=lost.parts)
    assert (b.status, b.gaps, len(own(b)), len(dumped(b.stored))) == ('COMPLETED', [], 44, 60)


async def test_a_turn_that_finds_the_archive_itself_unfinished_finishes_it_first(store, monkeypatch, worker_module):
    """An older build took a turn in between and left something open."""
    async def lost(*args, **kw):
        raise asyncio.CancelledError
    with monkeypatch.context() as patch:
        patch.setattr(recoverable_items.RecoverableCapture, 'export_batch', lost)
        begun = await go(store, patch, worker_module, Dumpster())
    assert begun.status == 'LOST'
    async with store.factory.begin() as db:
        p = {'s': begun.parts[1].id}
        await db.execute(text("UPDATE archive_item_work SET state='exporting', receipt_item_id=NULL, receipt='{}' WHERE snapshot_id=:s AND external_id='i.Inbox.7'"), p)
        await db.execute(text("DELETE FROM snapshot_items WHERE snapshot_id=:s AND external_id='i.Inbox.7'"), p)
    b = await go(store, monkeypatch, worker_module, Dumpster(), resume=begun.parts)
    assert (b.status, b.reason, len(own(b)), len(dumped(b.stored)), sorted(b.exported)) == ('COMPLETED', None, 44, 5, ['d1', 'd2', 'd3', 'i.Inbox.7', 'p1', 'p2'])


async def test_a_worker_lost_at_any_request_is_resumed_without_a_loss(store, monkeypatch, worker_module):
    make = lambda: Dumpster(SPREAD, {MAIN: RI, AUX1: {'Deletions': ['aux1-d']}, AUX2: {'Purges': []}})
    whole = make()
    b = await go(store, monkeypatch, worker_module, whole)
    assert (b.status, b.gaps, len(own(b)), len(dumped(b.stored))) == ('COMPLETED', [], 6, 6)
    for request in range(1, len(whole.log) + 1):
        async with store.factory.begin() as db:
            await db.execute(text("UPDATE snapshots SET status='FAILED'"))
        source = make()
        plain = x.dies_at(source, request)
        lost = await go(store, monkeypatch, worker_module, source)
        assert lost.status == 'LOST' and not dumped(lost.stored), request
        first, source._get = source.exported, plain
        b = await go(store, monkeypatch, worker_module, source, resume=lost.parts)
        assert (b.status, b.gaps, len(own(b)), len(dumped(b.stored)), b.count) == ('COMPLETED', [], 6, 6, 12), request
        assert sorted(first + b.exported) == sorted(set(first + b.exported)), request


POLICY = SimpleNamespace(backup_exchange_recoverable=True)


@pytest.mark.parametrize('setting,policy,expected', [
    ('true', None, False), ('true', SimpleNamespace(backup_exchange_recoverable=False), False), ('true', SimpleNamespace(backup_exchange_recoverable=None), False),
    ('true', POLICY, True), ('1', POLICY, True), ('false', POLICY, False), ('0', POLICY, False), (None, POLICY, True), ('', POLICY, True), (None, None, False)])
async def test_the_policy_of_the_primary_mailbox_and_the_setting_switch_it(monkeypatch, worker_module, setting, policy, expected):
    import sys
    asked = {}
    monkeypatch.delenv('ARCHIVE_RECOVERABLE_ITEMS', raising=False)
    if setting is not None:
        monkeypatch.setenv('ARCHIVE_RECOVERABLE_ITEMS', setting)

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
