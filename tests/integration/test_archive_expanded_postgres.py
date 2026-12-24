"""An archive Microsoft has spread over several mailboxes (auto-expanding archive), through the real worker run,
final gate and terminal publish. ``Expanded`` answers as Microsoft answered the customer's archives on 2026-12-23
and as learn.microsoft.com/graph/archive-mailbox-mail-api describes it: the main archive keeps the complete folder
tree, the auxiliary ones hold content.
- Every mailbox has its own id for a folder. A listing names the mailbox that holds the folder (parentMailboxUrl).
- An auxiliary mailbox answers another mailbox's id with its own id for the folder; the main archive does not know an
  auxiliary mailbox's id: 404 ErrorItemNotFound.
- Asked for one folder that lives elsewhere, or for its delta, the main archive redirects; its child folders it lists itself.
- childFolderCount can count a child that childFolders leaves out; childFolders/delta names it.

``old_build`` runs the customer's build before this change (de18e14b), its two archive modules as they were."""
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4
import asyncio
import gzip
import importlib.util
import json
import sys

import httpx
import pytest
from sqlalchemy import select, text

import shared
from shared.archive_capture import ArchiveCapture
from shared.models import ArchiveFolderWork as Folder, Snapshot, SnapshotItem, SnapshotStatus
import test_archive_runner_postgres as runner
from test_archive_capture_postgres import BASE as MAIN, capture
from test_archive_receipt_regressions import worker_module
from test_archive_runner_postgres import Source, archive, settings, store
from test_archive_tm_gaps_postgres import finish

pytestmark = pytest.mark.integration


def mailbox(name):
    return MAIN.replace('MBX:Primary', 'MBX:' + name)


AUX1, AUX2, AUX3 = mailbox('Aux1'), mailbox('Aux2'), mailbox('Aux3')


def missing(url):
    response = httpx.Response(404, request=httpx.Request('GET', url), json={'error': {'code': 'ErrorItemNotFound'}})
    return httpx.HTTPStatusError('404', request=response.request, response=response)


def timeout(url):
    return httpx.ReadTimeout('timed out')


def server_error(url):
    return httpx.HTTPStatusError('500', request=httpx.Request('GET', url), response=httpx.Response(500))


class Expanded(Source):
    """``tree``: path -> (mailbox that holds it, items). ``unlisted``: paths childFolders leaves out. ``ghosts``: path ->
    further mailboxes that list it. ``overcount``: path -> children the main archive counts and nobody names.
    ``fails``: url -> the error it answers (every time). ``uncounted``: paths the main archive neither lists nor counts.
    ``aux_only``: paths created in an auxiliary mailbox, unknown to the main archive. ``undelta``, ``not_in_tree``: paths
    childFolders/delta and the main archive's list of all folders leave out."""

    def __init__(self, tree, *, unlisted=(), ghosts=None, overcount=None, fails=None, one_id=False, redirects=False,
                 uncounted=(), aux_only=(), undelta=(), not_in_tree=()):
        super().__init__()
        self.tree, self.unlisted, self.ghosts, self.overcount = tree, set(unlisted), ghosts or {}, overcount or {}
        self.fails, self.one_id, self.redirects = fails or {}, one_id, redirects
        self.uncounted, self.aux_only, self.undelta, self.not_in_tree = set(uncounted), set(aux_only), set(undelta), set(not_in_tree)
        self.hidden = set()         # paths listed only when hidden folders are asked for
        self.unknown = set()        # ids no mailbox answers (404)
        self.change_key, self.asked, self.log, self.listed = {}, Counter(), [], Counter()

    def tag(self, box):
        return 'X' if self.one_id else {MAIN: 'M'}.get(box) or box.split('MBX:')[1].split('/')[0]

    def id(self, box, path):
        return self.tag(box) + path.replace('/', '.')

    def knows(self, box, path):
        if box == MAIN:
            return not any(path == p or path.startswith(p + '/') for p in self.aux_only)
        return (box in self.ghosts.get(path, ())
                or any(home == box and (p == path or p.startswith(path + '/')) for p, (home, _) in self.tree.items()))

    def below(self, box, path, direct=True):
        return [p for p in self.tree if p.startswith(path + '/') and self.knows(box, p)
                and (not direct or '/' not in p[len(path) + 1:])]

    def counted(self, box, paths):
        return [p for p in paths if box != MAIN or p not in self.uncounted]

    def entry(self, box, path):
        home, items = self.tree[path]
        parent, _, name = path.rpartition('/')
        return {'id': self.id(box, path), 'displayName': name, 'type': 'IPF.Note',
                'parentFolderId': self.id(box, parent) if parent else self.tag(box) + '-top',
                'parentMailboxUrl': home[:-len('/folders')],
                'childFolderCount': len(self.counted(box, self.below(box, path))) + (self.overcount.get(path, 0) if box == MAIN else 0),
                'totalItemCount': items if home == box else 0, **({'isHidden': True} if path in self.hidden else {})}

    def find(self, box, key, url):
        tag, _, rest = key.partition('.')
        path = '/' + rest.replace('.', '/')
        if key in self.unknown or path not in self.tree:
            raise missing(url)
        if tag == self.tag(box) and self.knows(box, path) or self.tree[path][0] == box != MAIN:
            return path
        raise missing(url)

    async def _get(self, url, params=None, on_activity=None, *, on_page=None):
        self.asked[url] += 1
        self.log.append((url, sorted((params or {}).items())))
        if self.hidden and on_page and 'items' not in url and (params or {}).get('includeHiddenFolders') != 'true':
            raise AssertionError('hidden folders not asked for')
        if url in self.fails:
            raise self.fails[url](url)
        box = url[:url.index('/folders') + len('/folders')]
        key, _, tail = url[len(box) + 1:].partition('/')
        end = {'@odata.deltaLink': url + '?$deltatoken=end'}
        top = [p for p in self.tree if p.count('/') == 1 and self.knows(box, p)]
        if key == self.tag(box) + '-top':
            return {'id': key, 'childFolderCount': len(self.counted(box, top))}
        if not key:
            return await on_page({'value': [self.entry(box, p) for p in self.counted(box, top) if p not in self.unlisted]}, url)
        if key == 'delta':
            return await on_page({'value': [self.entry(box, p) for p in self.tree if self.knows(box, p) and p not in self.not_in_tree],
                                  **end}, url)
        path = self.find(box, key, url)
        home = self.tree[path][0]
        served = home if box == MAIN else box
        if not tail:
            return self.entry(served, path)
        if tail == 'childFolders' and served != box and self.redirects:
            return await on_page({'value': [self.entry(served, p) for p in self.below(served, path) if p not in self.unlisted],
                '@odata.context': served.replace('/admin/', '/$metadata#admin/') + f"('{key}')/childFolders"}, url)
        if tail == 'childFolders':
            return await on_page({'value': [self.entry(box, p) for p in self.counted(box, self.below(box, path)) if p not in self.unlisted]}, url)
        if tail == 'childFolders/delta':
            return await on_page({'value': [self.entry(served, p) for p in self.below(served, path, direct=False) if p not in self.undelta],
                                  **end}, url)
        items = [{'id': f'i{path.replace("/", ".")}.{n}', 'changeKey': self.change_key.get((key, n), 'a'), 'size': 3,
                  'type': 'IPM.Note'} for n in range(self.tree[path][1] if served == home else 0)]
        self.listed.update(i['id'] for i in items)
        return await on_page({'value': items, **(end if tail == 'items/delta' else {})}, url)

    @property
    def items(self):
        return sum(n for _, n in self.tree.values())


# User C: three mailboxes, most items outside the first.
C = {'/Inbox': (MAIN, 1),
     '/Old_A': (AUX1, 0), '/Old_A/Sent': (AUX1, 5), '/Old_A/Chats': (AUX1, 4),        # class 1: Chats is counted, not listed
     '/Old_B': (AUX1, 0), '/Old_B/K1': (MAIN, 3), '/Old_B/K2': (MAIN, 3), '/Old_B/K3': (AUX2, 9),   # class 2: children all over
     '/Old_B/Archive': (MAIN, 2), '/Old_B/Archive/G1': (AUX1, 6), '/Old_B/Archive/G2': (AUX1, 7)}  # class 3: 404 at the main archive
# User D: a folder four mailboxes list, with a child that only delta names.
D = {'/Inbox': (MAIN, 1), '/Conversation_History': (AUX1, 8), '/Conversation_History/Team_Chat': (AUX1, 2), '/Other': (AUX2, 1),
     '/More': (AUX3, 1)}


def user_c(**changes):
    return Expanded(C, unlisted=('/Old_A/Chats',), **changes)


def user_d(**changes):
    return Expanded(D, unlisted=('/Conversation_History/Team_Chat',), ghosts={p: (AUX2, AUX3) for p in D if p.startswith('/C')}, **changes)


def _module(name, filename):
    source = gzip.decompress((Path(__file__).parents[1] / 'fixtures/archive_de18e14b' / f'{filename}.gz').read_bytes())
    module = importlib.util.module_from_spec(importlib.util.spec_from_loader(name, None))
    exec(compile(source, f'de18e14b/{filename}', 'exec'), module.__dict__)
    return module


@contextmanager
def old_build(monkeypatch):
    """The real modules of de18e14b."""
    capture_module = _module('shared.archive_capture', 'archive_capture.py')
    with monkeypatch.context() as patch:
        patch.setitem(sys.modules, 'shared.archive_capture', capture_module)
        patch.setattr(shared, 'archive_capture', capture_module)
        worker = _module('archive_backup_de18e14b', 'archive_backup.py')
        patch.setattr(runner, 'archive', worker)
        patch.setattr(runner, 'ArchiveCapture', capture_module.ArchiveCapture)
        yield SimpleNamespace(patch=patch, ArchiveCapture=capture_module.ArchiveCapture, archive=worker)


async def one_by_one(store, monkeypatch, worker_module, source):
    """finish() with one request at a time: the order of the requests is the build's own."""
    conf = settings()
    conf.ARCHIVE_FOLDER_CONCURRENCY = 1
    with monkeypatch.context() as patch:
        patch.setattr(runner, 'settings', lambda: conf)
        return await finish(store, patch, worker_module, source)


def gaps(api):
    return [(g['kind'], g['folders'], g['missing'], g['paths']) for g in api.get('archiveProviderGaps', [])]


def assert_complete(result, snapshot, api, source):
    assert snapshot.delta_tokens_json['folder_failures'] == []
    assert snapshot.status.value == 'COMPLETED' and result['item_count'] == source.items
    assert not {'archive_provider_gaps', 'archive_folder_diagnostics'} & snapshot.extra_data.keys()
    assert not {'archiveProviderGaps', 'archiveGaps'} & api.keys()


async def stored(store, snapshot):
    from shared.snapshot_reuse import items_scope
    async with store.factory() as db:
        return sorted((await db.scalars(select(SnapshotItem.external_id).where(await items_scope(db, snapshot.id),
            SnapshotItem.item_type == 'ARCHIVE_ITEM'))).all())


def every_item(source):
    return sorted(f'i{p.replace("/", ".")}.{n}' for p, (_, count) in source.tree.items() for n in range(count))


async def census(store, snapshot):
    """Every row of the run's census, without what differs between any two runs."""
    async with store.factory() as db:
        return [[{k: v for k, v in row.items() if k not in ('snapshot_id', 'capture_generation', 'receipt_item_id', 'receipt')}
                 for row in (await db.execute(text(f'SELECT * FROM {table} WHERE snapshot_id=:s ORDER BY {order}'), {'s': snapshot.id})).mappings()]
                for table, order in (('archive_folder_work', 'scope_key'), ('archive_item_work', 'scope_key, scope_generation, external_id'))]


async def resume(store, source, ledger, build=SimpleNamespace(ArchiveCapture=ArchiveCapture, archive=archive)):
    """The next worker (or turn) on the same run."""
    again = build.ArchiveCapture(store.factory, ledger.fence)
    await again.begin(MAIN, 'visibility-one')
    walker = build.archive._DurableArchiveWalker(source, again, settings(), lambda *a, **k: None)
    await walker.run()
    await walker.repair()
    return await again.summary(census_only=True)


def ran(result, snapshot, api, source):
    return snapshot.status.value, source.items - result['item_count'], gaps(api)


# --- one mailbox: nothing changes -----------------------------------------------------------------------------------------

ONE = {'/Inbox': (MAIN, 3), '/Projects': (MAIN, 0), '/Projects/A': (MAIN, 2), '/Projects/A/Deep': (MAIN, 1), '/Projects/B': (MAIN, 1),
       '/Notes': (MAIN, 4)}


@pytest.mark.parametrize('shape', [
    {}, {'unlisted': ('/Notes',)}, {'unlisted': ('/Projects/B',)}, {'overcount': {'/Projects': 3}},
    {'overcount': {'/Projects/B': 1}}, {'hidden': ('/Notes', '/Projects/B')}, {'fails': {MAIN + '/M.Projects.A/items': missing}},
    {'fails': {MAIN + '/M.Projects/childFolders': timeout}}, {'fails': {MAIN + '/M.Projects': missing}, 'overcount': {'/Projects': 1}}],
    ids=['ordinary', 'short root', 'delta names it', '5 counted 2 listed', 'delta empty', 'hidden', '404', 'timeout', 'count unreadable'])
async def test_an_archive_in_one_mailbox_is_read_exactly_as_before(store, monkeypatch, worker_module, shape):
    seen = []
    for build in ('de18e14b', 'this'):
        source = Expanded(ONE, **{k: v for k, v in shape.items() if k != 'hidden'})
        source.hidden = set(shape.get('hidden', ()))
        with old_build(monkeypatch) if build == 'de18e14b' else monkeypatch.context():
            result, snapshot, api = await one_by_one(store, monkeypatch, worker_module, source)
        folders, items = await census(store, snapshot)
        for row in folders:     # its number is drawn per run
            for part in row['evidence'].values():
                isinstance(part, dict) and part.pop('providerError', None)
        drawn = {'archive_capture', 'archive_folder_diagnostics', 'archive_sql_waits', 'archive_sql', 'archive_terminal_receipt', 'resource_progress'}
        extra = {k: v for k, v in snapshot.extra_data.items() if k not in drawn}
        kept = {k: v for k, v in snapshot.delta_tokens_json.items() if k != 'failure_breakdown'}
        async with store.factory.begin() as db:     # the second build starts from nothing too
            (await db.get(Snapshot, snapshot.id)).status = SnapshotStatus.FAILED
        seen.append(dict(requests=source.log, folders=folders, items=items, status=snapshot.status.value, gaps=api.get('archiveProviderGaps'),
                         extra=extra, kept=json.loads(json.dumps(kept, default=str)), result={k: v for k, v in result.items() if 'generation' not in k}))
    before, after = seen
    for part in before:
        assert after[part] == before[part], part


# --- several mailboxes: child folders at the mailbox that issued the id, items at home ---------------------------------------


async def test_every_folder_of_an_archive_over_three_mailboxes_is_backed_up_once(store, monkeypatch, worker_module):
    source = user_c()
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert await stored(store, snapshot) == every_item(source)
    assert result['item_count'] == result['new_item_count'] == source.items and result['files_failed'] == 0
    assert set(source.listed.values()) == {1}                       # every item was listed once
    assert snapshot.delta_tokens_json['locations_walked'] == 3


async def test_folders_below_one_the_main_archive_does_not_know_are_backed_up(store, monkeypatch, worker_module):
    """User C's classes 2 and 3 are one defect: the auxiliary mailbox lists a few of the folder's children under its own
    ids and says they live in the main archive, which does not know these ids; what is below them was never read."""
    tree = {p: C[p] for p in ('/Inbox', '/Old_B', '/Old_B/K1', '/Old_B/Archive', '/Old_B/Archive/G1')}
    source = Expanded(tree)
    with old_build(monkeypatch):
        old, snapshot, api = await finish(store, monkeypatch, worker_module, Expanded(tree))
    assert old['item_count'] == 1 and 'archive_folder_gone' in [kind for kind, *_ in gaps(api)]
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert await stored(store, snapshot) == every_item(source)


async def test_an_id_the_main_archive_does_not_know_is_asked_there_once(store, monkeypatch, worker_module):
    source = Expanded({'/P': (AUX1, 0), '/P/Archive': (MAIN, 2), '/P/Archive/G': (AUX1, 6)})
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    there = {url: n for url, n in source.asked.items() if '/Aux1.P.Archive' in url and '.G' not in url}
    assert there == {MAIN + '/Aux1.P.Archive': 1, AUX1 + '/Aux1.P.Archive/childFolders': 1}


async def test_a_folder_four_mailboxes_list_is_asked_for_once_each_and_its_items_are_listed_once(store, monkeypatch, worker_module):
    source = user_d()
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert snapshot.status.value == 'COMPLETED' and await stored(store, snapshot) == every_item(source)
    assert set(source.listed.values()) == {1}
    for box in ('M', 'Aux2', 'Aux3'):       # three placeholders of one folder
        assert source.asked[f'{AUX1}/{box}.Conversation_History'] == 1
        assert not source.asked[f'{AUX1}/{box}.Conversation_History/items']
    # The main archive counts a child its listing leaves out; the folder's own mailbox names as many.
    assert gaps(api) == [('archive_count_gap', 1, 1, ['/Conversation_History'])]


async def test_an_item_changed_during_the_walk_is_no_conflict(store, monkeypatch, worker_module):
    """The mail was read under two ids of its folder; changed in between it was two different mails."""
    def source():
        made = user_d()
        made.change_key = {('M.Conversation_History', 2): 'b'}
        return made
    with old_build(monkeypatch):
        _, snapshot, _ = await finish(store, monkeypatch, worker_module, source())
    assert 'identity_conflict' in snapshot.extra_data['failure_reason']
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source())
    assert result['files_failed'] == 0 and await stored(store, snapshot) == every_item(source())


async def test_a_folder_listed_again_is_looked_up_again_not_read_under_the_other_id(store, monkeypatch, worker_module):
    """The main archive's listing of P is short and is read a second time: what it named the first time is planned anew."""
    source = Expanded({'/P': (MAIN, 1), '/P/K': (AUX1, 3), '/P/L': (MAIN, 1)}, unlisted=('/P/L',))
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert source.asked[MAIN + '/M.P/childFolders'] == 2 and not source.asked[AUX1 + '/M.P.K/items']
    assert set(source.listed.values()) == {1}


@pytest.mark.parametrize('answer', [timeout, server_error, 'no id', 'no mailbox'], ids=['timeout', '500', 'no id', 'no mailbox'])
async def test_a_folder_its_home_does_not_open_is_read_there_as_before(store, monkeypatch, worker_module, answer):
    tree = {'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/Q': (AUX2, 1)}
    seen = []
    for build in ('de18e14b', 'this'):
        source = Expanded(tree, fails={AUX1 + '/M.P': answer} if callable(answer) else {})
        if not callable(answer):
            async def get(url, params=None, on_activity=None, *, on_page=None, plain=source._get):
                got = await plain(url, params, on_activity, on_page=on_page)
                return {k: v for k, v in got.items() if k != {'no id': 'id', 'no mailbox': 'parentMailboxUrl'}[answer]} if url == AUX1 + '/M.P' else got
            source._get = get
        with old_build(monkeypatch) if build == 'de18e14b' else monkeypatch.context():
            result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
        seen.append((snapshot.status.value, result['item_count'], result['files_failed'], gaps(api), await stored(store, snapshot)))
    assert seen[1] == seen[0] == ('COMPLETED', 5, 0, [], every_item(source))
    assert source.asked[AUX1 + '/M.P'] == source.asked[AUX1 + '/M.P/items'] == 1


@pytest.mark.parametrize('status', [500, 502])
async def test_a_deferred_server_error_of_a_home_costs_turns_not_the_folder(store, status):
    """In a provider turn Microsoft's 5xx ends the turn. The question which folder this is must not be asked for ever."""
    from shared import provider_runtime as runtime
    from shared.provider_admission import ProviderRequestContext
    from shared.provider_http import AdmittedHttpClient

    class Limiter:
        async def cooldown(self, context, delay):
            pass
    context = ProviderRequestContext('tenant', 'app', 'exchange', 'mailbox:MBX')
    adapter = AdmittedHttpClient(None, SimpleNamespace(tenant_id='tenant', client_id=f'app-{status}'), limiter=Limiter())
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3)})
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        if url == AUX1 + '/M.P':
            source.asked[url] += 1
            response = httpx.Response(status, request=httpx.Request('GET', url))
            async with runtime.provider_request_scope():
                await adapter._response(response, context, 'GET')
            response.raise_for_status()
        return await plain(url, params, on_activity, on_page=on_page)
    source._get = get
    ledger = await capture(store)
    for _turn in range(10):
        marker = runtime._EXECUTION.set(runtime.ProviderExecution(store.factory, SimpleNamespace(work_id=uuid4())))
        try:
            summary = await resume(store, source, ledger)
            break
        except runtime.ProviderTurnDeferred:
            pass
        finally:
            runtime._EXECUTION.reset(marker)
    else:
        pytest.fail('the walk never got past the folder')
    assert source.asked[AUX1 + '/M.P'] == (1 if status == 500 else 3)
    assert (summary['folders_failed'], summary['folders_noted'], summary['items_enumerated']) == (0, 0, 4)


async def test_a_main_id_the_auxiliary_mailbox_does_not_know_is_noted_as_before(store, monkeypatch, worker_module):
    seen = []
    for build in ('de18e14b', 'this'):
        source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3)})
        source.unknown = {'M.P'}
        with old_build(monkeypatch) if build == 'de18e14b' else monkeypatch.context():
            result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
        gap, = api['archiveProviderGaps']
        seen.append((snapshot.status.value, result['item_count'], [gap[k] for k in ('kind', 'folders', 'httpStatus', 'code', 'paths')]))
    assert seen[1] == seen[0] == ('COMPLETED', 4, ['archive_folder_gone', 1, 404, 'ErrorItemNotFound', ['/P']])


async def test_one_id_in_all_mailboxes_is_one_folder(store, monkeypatch, worker_module):
    """Microsoft's redirect example shows one id in both mailboxes."""
    source = Expanded(C, one_id=True)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert await stored(store, snapshot) == every_item(source)
    assert set(source.listed.values()) == {1}


async def test_an_archive_over_twelve_mailboxes_is_read_completely(store, monkeypatch, worker_module):
    source = Expanded({'/Inbox': (MAIN, 1), **{f'/Year_{i}': (mailbox(f'Part{i}'), 2) for i in range(11)}})
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert snapshot.delta_tokens_json['locations_walked'] == 12


async def test_a_healthy_archive_over_three_mailboxes_costs_one_question_per_folder_that_lives_elsewhere(store, monkeypatch, worker_module):
    source = Expanded({'/Inbox': (MAIN, 2), '/P': (AUX1, 1), '/P/K': (AUX1, 2), '/Q': (AUX2, 3)})
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert source.asked == Counter({
        MAIN: 1, AUX1: 1, AUX2: 1, AUX1 + '/Aux1-top': 1, AUX2 + '/Aux2-top': 1,       # a root all of one mailbox is checked, as before
        MAIN + '/M.P/childFolders': 1, AUX1 + '/Aux1.P/childFolders': 1,
        AUX1 + '/M.P': 1, AUX1 + '/M.P.K': 1, AUX2 + '/M.Q': 1,
        MAIN + '/M.Inbox/items': 1, AUX1 + '/Aux1.P/items': 1, AUX1 + '/Aux1.P.K/items': 1, AUX2 + '/Aux2.Q/items': 1})
    folders, items = await census(store, snapshot)
    assert len(items) == source.items


@pytest.mark.parametrize('redirects', [False, True])
async def test_a_child_folder_only_a_count_shows_is_named(store, monkeypatch, worker_module, redirects):
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3)}, overcount={'/P': 1}, redirects=redirects)
    with old_build(monkeypatch):
        assert ran(*await finish(store, monkeypatch, worker_module, source), source) == ('COMPLETED', 0, [('archive_count_unverified', 1, 1, ['/P'])])
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('COMPLETED', 0, [('archive_count_gap', 1, 1, ['/P'])])
    assert api['archiveProviderGaps'][0]['reason'] == 'Microsoft counts more than it lists'


async def test_a_main_archive_that_does_not_list_a_folder_is_no_clean_backup(store, monkeypatch, worker_module):
    silent = {MAIN + '/M.P/childFolders': timeout}
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/P/K': (AUX1, 1)}, fails=silent)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('COMPLETED', 0, [('archive_count_gap', 1, 1, ['/P'])])     # P's own mailbox names as many
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/P/K': (AUX1, 1), '/P/L': (MAIN, 2)}, fails=silent)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('PARTIAL', 2, [])


async def test_a_redirected_child_listing_is_counted_and_its_folders_are_read_in_their_own_mailbox(store, monkeypatch, worker_module):
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/P/K': (AUX1, 1), '/P/K/L': (AUX1, 2)}, redirects=True)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert set(source.listed.values()) == {1}
    assert [url for url in source.asked if '/M.P.K' in url] == []       # the answer's folders are Aux1's: no row of the main archive


async def test_a_database_shaped_like_user_cs_gets_the_missing_folders_back(store, monkeypatch, worker_module):
    source = user_c()
    with old_build(monkeypatch):
        old, before, api = await finish(store, monkeypatch, worker_module, source)
    assert before.status.value == 'PARTIAL' and old['item_count'] == 10
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert await stored(store, snapshot) == every_item(source)
    assert result['new_item_count'] == source.items - 10                # only what was missing is exported
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert await stored(store, snapshot) == every_item(source) and result['new_item_count'] == 0


async def test_a_worker_lost_at_any_request_is_resumed_without_a_loss(store):
    source = user_c()
    ledger = await capture(store)
    whole = await resume(store, source, ledger)
    assert whole['items_enumerated'] == source.items
    for lost_at in range(1, len(source.log) + 1):
        source = user_c()
        plain = source._get

        async def get(url, params=None, on_activity=None, *, on_page=None):
            if len(source.log) == lost_at - 1:
                source.log.append(('lost', url))
                raise asyncio.CancelledError
            return await plain(url, params, on_activity, on_page=on_page)
        source._get = get
        ledger = await capture(store)
        with pytest.raises(asyncio.CancelledError):
            await resume(store, source, ledger)
        source._get = plain
        summary = await resume(store, source, ledger)
        assert {k: summary[k] for k in ('items_enumerated', 'folders_failed', 'folders_noted', 'scopes_pending')} == {
            k: whole[k] for k in ('items_enumerated', 'folders_failed', 'folders_noted', 'scopes_pending')}, source.log[lost_at - 1]
        async with store.factory() as db:
            rows = (await db.execute(select(Folder.base_url, Folder.folder_id, Folder.phase).where(
                Folder.snapshot_id == ledger.fence.snapshot_id, Folder.phase.in_(('items', 'children'))))).all()
        assert len(rows) == len(set(rows))
