"""An archive Microsoft has spread over several mailboxes (auto-expanding archive), through the real worker run,
final gate and terminal publish. ``Expanded`` answers as Microsoft answered the customer's archives on 2026-12-23
and as learn.microsoft.com/graph/archive-mailbox-mail-api describes it: the main archive keeps the complete folder
tree, the auxiliary ones hold content.
- Every mailbox has its own id for a folder. A listing names the mailbox that holds the folder (parentMailboxUrl).
- An auxiliary mailbox answers another mailbox's id with its own id for the folder; the main archive does not know an
  auxiliary mailbox's id: 404 ErrorItemNotFound.
- Asked for one folder that lives elsewhere, or for its delta, the main archive redirects; its child folders it lists itself.
- childFolderCount can count a child that childFolders leaves out; childFolders/delta names it.

``old_build`` runs an earlier build, its two archive modules as they were: de18e14b, before this change, or 731bba0e, which
the customer runs."""
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4
import asyncio
import gzip
import importlib.util
import sys

import httpx
import pytest
from sqlalchemy import select, text

import shared
from shared.archive_capture import ArchiveCapture
from shared.models import ArchiveFolderWork as Folder, SnapshotItem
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


TRACKED = ' (track-changes)'


class Expanded(Source):
    """``tree``: path -> (mailbox that holds it, items). ``unlisted``: paths childFolders leaves out. ``ghosts``: path ->
    further mailboxes that list it. ``overcount``: path -> children the main archive counts and nobody names.
    ``fails``: url -> the error it answers (every time). ``uncounted``: paths the main archive neither lists nor counts.
    ``aux_only``: paths created in an auxiliary mailbox, unknown to the main archive. ``undelta``, ``not_in_tree``: paths
    childFolders/delta and the main archive's list of all folders leave out. ``calendar``: path -> numbers of the items that its
    first listing, its second, its change listing (items/delta) and the listing with ``Prefer: odata.track-changes`` name."""

    def __init__(self, tree, *, unlisted=(), ghosts=None, overcount=None, fails=None, one_id=False, redirects=False,
                 uncounted=(), aux_only=(), undelta=(), not_in_tree=(), calendar=None):
        super().__init__()
        self.tree, self.unlisted, self.ghosts, self.overcount = tree, set(unlisted), ghosts or {}, overcount or {}
        self.fails, self.one_id, self.redirects = fails or {}, one_id, redirects
        self.uncounted, self.aux_only, self.undelta, self.not_in_tree = set(uncounted), set(aux_only), set(undelta), set(not_in_tree)
        self.calendar = calendar or {}
        self.hidden = set()         # paths listed only when hidden folders are asked for
        self.unknown = set()        # ids no mailbox answers (404)
        self.change_key, self.asked, self.log, self.listed = {}, Counter(), [], Counter()
        self.tree_redirects = None      # the mailbox that answers for the main archive's list of all folders
        self.page_size, self.tree_adds, self.noise = 0, 0, False    # of the list of all folders: pages, other counts, a tombstone and a short context
        self.no_parents = False         # its entries lack parentFolderId, as Microsoft's example shows them
        self.beside = False             # it names Recoverable Items too, beside the top folder ('well known': by its well-known name)
        self.top_of_home = False        # a top-level folder carries its home's parent id
        self.silent_roots = set()       # mailboxes whose top level lists nothing
        self.not_at_home = set()        # paths whose auxiliary mailbox does not know the main archive's id: only the redirect leads there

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
                'parentFolderId': self.id(box, parent) if parent else self.tag(home if self.top_of_home else box) + '-top',
                'parentMailboxUrl': home[:-len('/folders')],
                'childFolderCount': len(self.counted(box, self.below(box, path))) + (self.overcount.get(path, 0) if box == MAIN else 0),
                'totalItemCount': items if home == box else 0, **({'isHidden': True} if path in self.hidden else {})}

    def find(self, box, key, url):
        tag, _, rest = key.partition('.')
        path = '/' + rest.replace('.', '/')
        if key in self.unknown or path not in self.tree or box != MAIN and tag == 'M' and path in self.not_at_home:
            raise missing(url)
        if tag == self.tag(box) and self.knows(box, path) or self.tree[path][0] == box != MAIN:
            return path
        raise missing(url)

    def items_of(self, key, path, listing=0):
        """What one listing of the folder at its home names: 0 the first, 1 the second, 2 items/delta, 3 the one with track-changes."""
        named = self.calendar[path][listing] if path in self.calendar else range(self.tree[path][1])
        return [{'id': f'i{path.replace("/", ".")}.{n}', 'changeKey': self.change_key.get((key, n), 'a'), 'size': 3, 'type': 'IPM.Note'} for n in named]

    async def full_listing(self, url, params, on_page):
        """``items`` with ``Prefer: odata.track-changes`` as measured on 2026-12-24: every page has a deltaLink, and the last page is the empty one."""
        self.asked[url + TRACKED] += 1
        self.log.append((url + TRACKED, sorted((params or {}).items())))
        if url + TRACKED in self.fails:
            raise self.fails[url + TRACKED](url)
        assert url.endswith('/items') == (params == {'$select': 'id,changeKey,size,type'}), params
        folder, _, token = url.partition('/items')
        box, _, key = folder.rpartition('/')
        rows, start = self.items_of(key, self.find(box, key, url), 3), int(token.partition('=')[2] or 0)
        await on_page({'value': rows[start:start + 2], '@odata.deltaLink': f'{folder}/items?$deltatoken={min(start + 2, len(rows))}'}, url)

    async def _get(self, url, params=None, on_activity=None, *, on_page=None):
        from shared.graph_client import _prefer
        if 'track-changes' in _prefer().get('Prefer', ''):
            return await self.full_listing(url, params, on_page)
        self.asked[url] += 1
        self.log.append((url, sorted((params or {}).items())))
        if self.hidden and on_page and 'items' not in url and (params or {}).get('includeHiddenFolders') != 'true':
            raise AssertionError('hidden folders not asked for')
        if url in self.fails:
            raise self.fails[url](url)
        box = url[:url.index('/folders') + len('/folders')]
        key, _, tail = url[len(box) + 1:].partition('?page=')[0].partition('/')
        end = {'@odata.deltaLink': url + '?$deltatoken=end'}
        top = [p for p in self.tree if p.count('/') == 1 and self.knows(box, p)]
        if key == self.tag(box) + '-top':
            return {'id': key, 'childFolderCount': len(self.counted(box, top)), 'parentFolderId': self.tag(box) + '-root'}
        if not key and box in self.silent_roots:
            return await on_page({'value': []}, url)
        if not key:
            return await on_page({'value': [self.entry(box, p) for p in self.counted(box, top) if p not in self.unlisted]}, url)
        if key == 'delta':
            return await self.whole_tree(self.tree_redirects or box if box == MAIN else box, url, on_page)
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
        items = self.items_of(key, path, 2 if tail == 'items/delta' else self.asked[url] > 1) if served == home else []
        self.listed.update(i['id'] for i in items)
        away = {'@odata.context': served.replace('/admin/', '/$metadata#admin/') + f"('{key}')/items"} if served != box else {}
        return await on_page({'value': items, **away, **(end if tail == 'items/delta' else {})}, url)

    async def whole_tree(self, box, url, on_page):
        entries = [{k: v + self.tree_adds if k.endswith('Count') else v for k, v in self.entry(box, p).items()}
                   for p in self.tree if self.knows(box, p) and p not in self.not_in_tree]
        context = {}
        if self.beside:
            entries += [{'id': i, 'displayName': name, 'parentFolderId': parent, 'childFolderCount': 1, 'totalItemCount': 5}
                        for i, name, parent in (('M-ri-1', 'Deletions', 'M-ri'), ('M-ri', 'Recoverable Items', 'M-root'))]
            if self.beside == 'well known':
                entries[-1]['wellKnownName'] = 'archiverecoverableitemsroot'
        if self.no_parents:
            entries = [{k: v for k, v in entry.items() if k != 'parentFolderId'} for entry in entries]
        if self.noise:
            entries = [{'id': 'gone-1', '@removed': {'reason': 'deleted'}}, *entries]
            context = {'@odata.context': 'https://graph.microsoft.com/beta/$metadata#Collection(mailboxFolder)'}
        size = self.page_size or max(1, len(entries))
        while True:             # as the client: one page after another, from the link it was given
            start = int(url.partition('?page=')[2] or 0)
            more = start + size < len(entries)
            link = {'@odata.nextLink': f'{box}/delta?page={start + size}'} if more else {'@odata.deltaLink': box + '/delta?$deltatoken=end'}
            await on_page({'value': entries[start:start + size], **link, **context}, url)
            if not more:
                return
            url = link['@odata.nextLink']
            self.asked[url] += 1
            if url in self.fails:
                raise self.fails[url](url)

    @property
    def items(self):
        return sum(n for _, n in self.tree.values())


# User C: three mailboxes, most items outside the first.
C = {'/Inbox': (MAIN, 1),
     '/Old_A': (AUX1, 0), '/Old_A/Sent': (AUX1, 5), '/Old_A/Chats': (AUX1, 4),        # class 1: Chats is counted, not listed
     '/Old_B': (AUX1, 0), '/Old_B/K1': (MAIN, 3), '/Old_B/K2': (MAIN, 3), '/Old_B/K3': (AUX2, 9),   # class 2: children all over
     '/Old_B/Archive': (MAIN, 2), '/Old_B/Archive/G1': (AUX1, 6), '/Old_B/Archive/G2': (AUX1, 7),   # class 3: 404 at the main archive
     '/Old_B/Lost': (MAIN, 4)}      # the one the main archive counts and leaves out of its listing (22 of 23, 4 of 5)
# User D: a folder four mailboxes list, with a child that only delta names.
D = {'/Inbox': (MAIN, 1), '/Conversation_History': (AUX1, 8), '/Conversation_History/Team_Chat': (AUX1, 2), '/Other': (AUX2, 1),
     '/More': (AUX3, 1)}


def user_c(**changes):
    return Expanded(C, unlisted=('/Old_A/Chats', '/Old_B/Lost'), **changes)


def user_d(**changes):
    return Expanded(D, unlisted=('/Conversation_History/Team_Chat',), ghosts={p: (AUX2, AUX3) for p in D if p.startswith('/C')}, **changes)


def _module(name, filename, build):
    source = gzip.decompress((Path(__file__).parents[1] / f'fixtures/archive_{build}' / f'{filename}.gz').read_bytes())
    module = importlib.util.module_from_spec(importlib.util.spec_from_loader(name, None))
    exec(compile(source, f'{build}/{filename}', 'exec'), module.__dict__)
    return module


@contextmanager
def old_build(monkeypatch, build='de18e14b'):
    """The real modules of ``build``."""
    capture_module = _module('shared.archive_capture', 'archive_capture.py', build)
    with monkeypatch.context() as patch:
        patch.setitem(sys.modules, 'shared.archive_capture', capture_module)
        patch.setattr(shared, 'archive_capture', capture_module)
        worker = _module('archive_backup_' + build, 'archive_backup.py', build)
        patch.setattr(runner, 'archive', worker)
        patch.setattr(runner, 'ArchiveCapture', capture_module.ArchiveCapture)
        yield SimpleNamespace(patch=patch, ArchiveCapture=capture_module.ArchiveCapture, archive=worker)


REFUSED = ('archive_list_refused', 1, 0, ['/'])       # the note of a run whose list of all folders Microsoft refused
UNANSWERED = 'Microsoft did not answer the list of all folders'


def http(status):
    return lambda url: httpx.HTTPStatusError(str(status), request=httpx.Request('GET', url), response=httpx.Response(status))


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


# --- one mailbox ----------------------------------------------------------------------------------------------------------

ONE = {'/Inbox': (MAIN, 3), '/Projects': (MAIN, 0), '/Projects/A': (MAIN, 2), '/Projects/A/Deep': (MAIN, 1), '/Projects/B': (MAIN, 1),
       '/Notes': (MAIN, 4)}        # every shape of it against earlier builds: test_archive_expanded_builds_postgres.py


# --- several mailboxes: child folders at the mailbox that issued the id, items at home ---------------------------------------


async def test_every_folder_of_an_archive_over_three_mailboxes_is_backed_up_once(store, monkeypatch, worker_module):
    source = user_c()
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert await stored(store, snapshot) == every_item(source) and result['new_item_count'] == source.items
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
    assert_complete(result, snapshot, api, source)      # the child its listing leaves out is in the main archive's list of all folders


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


@pytest.mark.parametrize('changes', [{}, {'redirects': True}, {'redirects': True, 'unlisted': ('/Old_A/Chats', '/Old_B/Lost')}], ids=['lists', 'redirects', 'short'])
async def test_one_id_in_all_mailboxes_is_one_folder(store, monkeypatch, worker_module, changes):
    """Microsoft's redirect example shows one id in both mailboxes."""
    source = Expanded(C, one_id=True, **changes)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert await stored(store, snapshot) == every_item(source)
    assert max(source.listed.values()) == (2 if 'unlisted' in changes else 1)       # a short listing is read again, with what it named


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
        MAIN: 1, AUX1: 1, AUX2: 1, MAIN + '/delta': 1, MAIN + '/M-top': 1, AUX1 + '/Aux1-top': 1, AUX2 + '/Aux2-top': 1,       # a root all of one mailbox is checked, as before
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
    silent[MAIN + '/delta'] = timeout
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/P/K': (AUX1, 1)}, fails=silent)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('PARTIAL', 0, [])         # P's own mailbox names as many: that is no answer
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/P/K': (AUX1, 1), '/P/L': (MAIN, 2)}, fails=silent)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('PARTIAL', 2, [])
    silent[MAIN + '/delta'] = missing   # refused, but the listing is still a question left open
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('PARTIAL', 2, [REFUSED])
    del silent[MAIN + '/delta']         # the listing alone does not answer: the list of all folders names both
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)


async def test_a_redirected_child_listing_is_counted_and_its_folders_are_read_in_their_own_mailbox(store, monkeypatch, worker_module):
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/P/K': (AUX1, 1), '/P/K/L': (AUX1, 2)}, redirects=True)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert set(source.listed.values()) == {1}
    assert [url for url in source.asked if url.startswith(MAIN + '/Aux1')] == []     # the answer's folders are Aux1's, not the main archive's


async def test_a_database_shaped_like_user_cs_gets_the_missing_folders_back(store, monkeypatch, worker_module):
    source = user_c()
    with old_build(monkeypatch):
        old, before, api = await finish(store, monkeypatch, worker_module, source)
    assert before.status.value == 'PARTIAL' and old['item_count'] == 10
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert await stored(store, snapshot) == every_item(source)
    assert result['new_item_count'] == source.items - 10                # only what was missing is exported
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert await stored(store, snapshot) == every_item(source) and result['new_item_count'] == 0


@pytest.mark.timeout(900)
@pytest.mark.parametrize('make,lost', [
    (lambda: user_c(), 0), (lambda: user_c(redirects=True), 0), (lambda: below_unknown(), 0), (lambda: below_unknown(fails={MAIN + '/M.A': missing}), 1), (lambda: lives_elsewhere(), 0),
    (lambda: documented(), 0), (lambda: quiet(2, fails={MAIN + '/delta': timeout}), 2),
    (lambda: calendar(first=(0, 2), delta=(3,), tracked=(0, 1, 2, 3)), 1), (lambda: calendar(delta=range(5)), 0), (lambda: calendar(second=range(5)), 0),
    (lambda: Changing({0, 1, 2, 3, 4, 9}, {'/M.Calendar/items': (2, [], [8]), '/M.Calendar': (2, [9], [])}, {4}), 0),        # 4 is lost, 9 is stored though it left
    (lambda: Changing({0, 1, 2, 3, 4}, {'/M.Calendar/items/delta': (1, [], [8])}, {4}), 1)],
    ids=['user C', 'redirects', 'unknown parent', 'no place', 'below one that lives elsewhere', 'through the main archive', 'list unanswered', 'calendar', 'closed by the change listing',
         'closed by the second listing', 'one comes before it and one leaves after it', 'one comes before the change listing'])
async def test_a_worker_lost_at_any_request_is_resumed_without_a_loss(store, monkeypatch, make, lost):
    source = make()
    if isinstance(source, Changing):    # changes by the number of requests: one that is cut off beside the lost one would count too
        conf = settings()
        conf.ARCHIVE_FOLDER_CONCURRENCY = 1
        monkeypatch.setitem(globals(), 'settings', lambda: conf)
    ledger = await capture(store)
    whole = await resume(store, source, ledger)
    assert whole['items_enumerated'] == source.items - lost
    for lost_at in range(1, len(source.log) + 1):
        source = make()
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


# --- several mailboxes: what the main archive counts, its listing and its list of all folders have to name --------------------


async def test_the_main_archives_children_are_read_however_few_the_auxiliary_mailbox_lists(store, monkeypatch, worker_module):
    source = Expanded({'/P': (AUX1, 0), '/P/A': (AUX1, 1), '/P/B': (AUX1, 1), **{f'/P/K{i}': (MAIN, 1) for i in range(20)}})
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert set(source.listed.values()) == {1}


# The main archive counts two children of P and lists one. Aux1 names two as well, but not the same two: it knows '/P/X', which
# only it has. '/P/F' and what is below it live in the main archive, which leaves F out of its listing.
TRAP = {'/Inbox': (MAIN, 1), '/P': (AUX1, 1), '/P/K': (AUX1, 1), '/P/X': (AUX1, 1), '/P/F': (MAIN, 2), '/P/F/G': (MAIN, 3)}


def trap(**changes):
    return Expanded(TRAP, unlisted=('/P/F',), aux_only=('/P/X',), **changes)


async def test_a_folder_the_main_archive_leaves_out_is_never_covered_by_another_mailboxs_count(store, monkeypatch, worker_module):
    source = trap(fails={MAIN + '/delta': missing})         # refused
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('COMPLETED', 5, [('archive_count_gap', 1, 1, ['/P']), REFUSED])


async def test_a_folder_the_main_archive_leaves_out_is_opened_from_its_list_of_all_folders(store, monkeypatch, worker_module):
    source = trap()
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)


async def test_101_folders_answering_404_and_one_timeout_are_a_partial_backup_with_one_failure(store, monkeypatch, worker_module):
    gone = {f'/G{i}': (AUX1, 1) for i in range(101)}
    source = Expanded({'/Inbox': (MAIN, 3), '/Broken': (MAIN, 2), **gone}, fails={MAIN + '/M.Broken/items': timeout})
    source.unknown = {'M' + path.replace('/', '.') for path in gone}
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, result['item_count'], result['files_failed']) == ('PARTIAL', 104, 1)
    assert [(kind, folders) for kind, folders, *_ in gaps(api)] == [('archive_folder_gone', 101)]


async def test_more_than_100_failed_folders_of_several_mailboxes_are_a_partial_backup(store, monkeypatch, worker_module):
    tree = {'/Inbox': (MAIN, 1), '/P': (AUX1, 0), **{f'/P/K{i}': (MAIN, 1) for i in range(101)}}
    source = Expanded(tree, fails={f'{MAIN}/M.P.K{i}/items': timeout for i in range(101)})
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, result['item_count'], result['files_failed']) == ('PARTIAL', 1, 101)
    alone = Expanded({p: (MAIN, n) for p, (_, n) in tree.items()}, fails=source.fails)
    with pytest.raises(runner.archive.EnumerationFailed, match='failure cap'):      # one mailbox: as before
        await finish(store, monkeypatch, worker_module, alone)


@pytest.mark.parametrize('answer,expected', [(None, ('COMPLETED', 0, [])), (missing, ('COMPLETED', 0, [('archive_count_gap', 1, 1, ['/P']), REFUSED]))],
                         ids=['answers', 'refused'])
async def test_a_redirected_child_listing_needs_the_list_of_all_folders(store, monkeypatch, worker_module, answer, expected):
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/P/K': (AUX1, 1)}, redirects=True, fails={MAIN + '/delta': answer} if answer else {})
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == expected


@pytest.mark.parametrize('answer', [timeout, server_error], ids=['timeout', '500'])
@pytest.mark.parametrize('tree,unlisted,lost', [
    ({'/P/K': (AUX1, 2)}, ('/P/K',), 0), ({'/P/K': (MAIN, 2)}, ('/P/K',), 2), ({'/P/K': (AUX2, 1)}, (), 0)],
    ids=['home names as many', 'home names fewer', 'every count is met'])
async def test_a_list_of_all_folders_that_does_not_answer_is_a_question_left_open(store, monkeypatch, worker_module, tree, unlisted, lost, answer):
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), **tree}, unlisted=unlisted, fails={MAIN + '/delta': answer})
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('PARTIAL', lost, [])
    assert UNANSWERED in snapshot.extra_data['failure_reason'] and [f['side'] for f in api['archiveGaps']['folders']][0] == 'backup'
    assert source.asked[MAIN + '/delta'] == 2       # read again once, as every listing
    source.fails.clear()
    assert_complete(*await finish(store, monkeypatch, worker_module, source), source)


async def test_an_empty_archive_whose_list_of_all_folders_does_not_answer_is_not_failed(store, monkeypatch, worker_module):
    source = Expanded({'/Inbox': (MAIN, 0), '/P': (AUX1, 0)}, fails={MAIN + '/delta': timeout})
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == ('PARTIAL', 0, [])
    source.fails[MAIN + '/M.Inbox/items'] = timeout         # a folder is open too: as before
    with pytest.raises(runner.archive.EnumerationFailed, match='no recoverable items'):
        await finish(store, monkeypatch, worker_module, source)


# '/Quiet': the main archive holds it, but neither lists nor counts it. Only its list of all folders names it.
def quiet(items, **changes):
    return Expanded({'/Inbox': (MAIN, 20), '/P': (AUX1, 3), '/Quiet': (MAIN, items)}, uncounted=('/Quiet',), **changes)


async def shown(store, snapshot):
    """(items the backup itself shows, items recorded as removed, a complete inventory?, items Recovery shows of '/Quiet')."""
    from shared.snapshot_reuse import item_in_point_union
    async with store.factory() as db:
        removed = (await db.scalars(text('SELECT external_id FROM snapshot_overlay_removals WHERE snapshot_id=:s ORDER BY 1'), {'s': snapshot.id})).all()
        stamp = await db.scalar(text('SELECT inventory_stamp FROM snapshots WHERE id=:s'), {'s': snapshot.id})
        rows = (await db.scalars(select(SnapshotItem.id).where(SnapshotItem.external_id.like('i.Quiet.%')))).all()
        there = [await item_in_point_union(db, row, snapshot.id) for row in rows]
    return len(await stored(store, snapshot)), removed, stamp == 2, sum(there)


@pytest.mark.parametrize('items', [2, 6], ids=['7 %', 'over 10 %'])
async def test_folders_only_the_unanswered_list_names_are_missing_with_a_reason_and_not_removed(store, monkeypatch, worker_module, items):
    whole = 23 + items
    result, snapshot, api = await finish(store, monkeypatch, worker_module, quiet(items))
    assert_complete(result, snapshot, api, quiet(items))
    for _again in range(2):
        source = quiet(items, fails={MAIN + '/delta': server_error})
        source.tree['/Inbox'] = (MAIN, 19)      # and one mail was deleted
        result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
        assert (snapshot.status.value, result['item_count']) == ('PARTIAL', 22)         # never FAILED by the 90 % check
        assert snapshot.extra_data['failure_reason'].startswith(UNANSWERED)
        assert await shown(store, snapshot) == (whole - 1, ['i.Inbox.19'], False, items)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, quiet(items))
    assert_complete(result, snapshot, api, quiet(items))
    assert result['new_item_count'] == 0


async def test_a_first_backup_whose_list_of_all_folders_does_not_answer_says_so(store, monkeypatch, worker_module):
    source = quiet(6, fails={MAIN + '/delta': server_error})
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('PARTIAL', 6, []) and UNANSWERED + ' (HTTP 500)' in snapshot.extra_data['failure_reason']


@pytest.mark.parametrize('answer', ['404', '403', 'redirected'])
async def test_a_refused_list_of_all_folders_is_noted_and_a_reason_below_90_percent(store, monkeypatch, worker_module, answer):
    def refused(items):
        source = quiet(items, fails={} if answer == 'redirected' else {MAIN + '/delta': http(int(answer))})
        source.tree_redirects = AUX1 if answer == 'redirected' else None
        return source
    status = 308 if answer == 'redirected' else int(answer)
    assert_complete(*await finish(store, monkeypatch, worker_module, quiet(2)), quiet(2))
    result, snapshot, api = await finish(store, monkeypatch, worker_module, refused(2))
    assert ran(result, snapshot, api, refused(2)) == ('COMPLETED', 2, [REFUSED])
    note, = api['archiveProviderGaps']
    assert (note['reason'], note['httpStatus'], note['side']) == ('Microsoft refused the list of all folders', status, 'microsoft')
    assert await shown(store, snapshot) == (25, [], False, 2)
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE snapshots SET status='FAILED'"))
    assert_complete(*await finish(store, monkeypatch, worker_module, quiet(6)), quiet(6))
    result, snapshot, api = await finish(store, monkeypatch, worker_module, refused(6))
    assert (snapshot.status.value, result['item_count'], gaps(api)) == ('PARTIAL', 23, [])
    assert snapshot.extra_data['failure_reason'] == f'Microsoft refused the list of all folders (HTTP {status})'


@pytest.mark.parametrize('page', [{'value': []}, {'value': None}, {'value': [], '@odata.nextLink': 'https://elsewhere.invalid/x'}], ids=['no link', 'no list', 'bad link'])
async def test_a_list_of_all_folders_that_cannot_be_used_is_noted(store, monkeypatch, worker_module, page):
    """It answers the same every time: not a question left open."""
    source = quiet(2)
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        source.asked['the list'] += url == MAIN + '/delta'
        return await (on_page(page, url) if url == MAIN + '/delta' else plain(url, params, on_activity, on_page=on_page))
    source._get = get
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('COMPLETED', 2, [('archive_list_unusable', 1, 0, ['/'])]) and source.asked['the list'] == 2
    assert (api['archiveProviderGaps'][0]['side'], api['archiveProviderGaps'][0]['reason']) == ('microsoft', 'Microsoft answers the list of all folders in a form that cannot be used')


@pytest.mark.parametrize('answer', [timeout, server_error], ids=['timeout', '500'])
async def test_a_gap_is_microsofts_only_when_the_list_of_all_folders_answered(store, monkeypatch, worker_module, answer):
    """Another mailbox names as many children as the main archive counts, but not the same."""
    source = trap(fails={MAIN + '/delta': answer})
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == ('PARTIAL', 5, [])


async def test_a_list_of_all_folders_another_mailbox_answers_is_an_answer(store, monkeypatch, worker_module):
    """learn.microsoft.com/graph/api/mailboxfolder-delta: it can redirect. Asked again it redirects again: that must not
    keep an archive PARTIAL for good which de18e14b completes with a note."""
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3)}, overcount={'/P': 1})
    source.tree_redirects = AUX1
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == ('COMPLETED', 0, [('archive_count_gap', 1, 1, ['/P']), REFUSED])


class Twins(Source):
    """The main archive lists two folders of one name with content in Aux1, which does not know the first (404)."""

    async def _get(self, url, params=None, on_activity=None, *, on_page=None):
        old = [{'id': i, 'displayName': 'Old', 'childFolderCount': 0, 'totalItemCount': 4, 'parentFolderId': 'top',
                'parentMailboxUrl': AUX1[:-len('/folders')]} for i in ('x1', 'x2')]
        if '/x1' in url:
            raise missing(url)
        if on_page is None:
            return {**old[1], 'id': 'own2'} if url.endswith('/x2') else {'id': url.rsplit('/', 1)[-1], 'childFolderCount': 2}
        if url in (MAIN, MAIN + '/delta'):
            return await on_page({'value': old, '@odata.deltaLink': MAIN + '/delta?$deltatoken=end'} if url != MAIN else {'value': old}, url)
        await on_page({'value': [{'id': f'own2-{k}', 'changeKey': 'a', 'size': 3, 'type': 'IPM.Note'} for k in range(4)] if 'own2' in url else []}, url)


async def test_two_folders_with_one_path_get_a_verdict_each_and_the_note_says_what_was_asked(store, monkeypatch, worker_module):
    result, snapshot, api = await finish(store, monkeypatch, worker_module, Twins())
    assert (snapshot.status.value, result['item_count']) == ('COMPLETED', 4)
    gap, = api['archiveProviderGaps']
    assert (gap['kind'], gap['folders'], gap['paths']) == ('archive_folder_gone', 1, ['/Old'])
    assert gap['reason'] == 'Microsoft lists these folders, but the mailbox it names for their content answers HTTP 404'


async def test_the_list_of_all_folders_is_read_once_for_all_short_folders(store, monkeypatch, worker_module):
    tree = {'/Inbox': (MAIN, 1)}
    for i in range(12):
        tree |= {f'/P{i}': (AUX1, 0), f'/P{i}/K': (MAIN, 0), f'/P{i}/K/L': (AUX1, 0), f'/P{i}/K/L/N': (MAIN, 1)}
    source = Expanded(tree, unlisted=[p for p in tree if p.endswith(('/K', '/N'))])
    assert_complete(*await finish(store, monkeypatch, worker_module, source), source)
    assert source.asked[MAIN + '/delta'] == 1


def throttled(seconds):
    """What a provider turn makes of HTTP 429 with Retry-After."""
    from shared import provider_runtime as runtime
    from shared.provider_admission import ProviderDeferred
    error = ProviderDeferred(None, seconds, stage='provider_throttle', status=429)
    deferred = runtime.ProviderTurnDeferred(error)
    deferred.__cause__ = error
    return deferred


async def test_a_throttled_list_of_all_folders_goes_on_where_it_stopped(store):
    from shared import provider_runtime as runtime
    source = user_c()
    source.page_size = 4
    pages = [f'{MAIN}/delta?page={n}' for n in (4, 8)]
    left = dict.fromkeys(pages, 3)      # 429s with Retry-After: each ends the turn, which comes back when told

    def busy(url):
        left[url] -= 1
        if not left[url]:
            del source.fails[url]
        return throttled(299)       # 15 minutes of it in a row would be too long; every page starts anew
    source.fails = dict.fromkeys(pages, busy)
    ledger = await capture(store)
    for _turn in range(12):
        try:
            summary = await resume(store, source, ledger)
            break
        except runtime.ProviderTurnDeferred:
            pass
    assert left == dict.fromkeys(pages, 0)
    assert (summary['folders_failed'], summary['folders_noted'], summary['items_enumerated']) == (0, 0, source.items)
    assert source.asked[MAIN + '/delta'] == 1           # its first page was not read again


async def test_a_list_of_all_folders_that_breaks_off_has_its_first_pages_used(store, monkeypatch, worker_module):
    source = Expanded({'/Quiet': (MAIN, 2), '/Inbox': (MAIN, 20), '/P': (AUX1, 3)}, uncounted=('/Quiet',), fails={MAIN + '/delta?page=1': timeout})
    source.page_size = 1
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == ('PARTIAL', 0, [])


@pytest.mark.parametrize('change', ['other counts', 'a tombstone'])
async def test_what_the_list_of_all_folders_says_besides_changes_no_verdict(store, monkeypatch, worker_module, change):
    def source():
        made = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/P/K': (MAIN, 1), '/Q': (AUX2, 1)}, overcount={'/P': 1})
        return made
    plain = ran(*await finish(store, monkeypatch, worker_module, source()), source())
    assert plain == ('COMPLETED', 0, [('archive_count_gap', 1, 1, ['/P'])])
    other = source()
    other.tree_adds, other.noise = (1, False) if change == 'other counts' else (0, True)
    assert ran(*await finish(store, monkeypatch, worker_module, other), other) == plain


async def test_a_top_level_folder_and_a_child_of_a_folder_without_children_are_found(store, monkeypatch, worker_module):
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/Left_out': (MAIN, 2), '/Left_out/Below': (MAIN, 1), '/P/Uncounted': (MAIN, 2),
                       '/P/Uncounted/Below': (AUX1, 1)}, unlisted=('/Left_out',), uncounted=('/P/Uncounted',))
    assert_complete(*await finish(store, monkeypatch, worker_module, source), source)
    assert source.asked[MAIN + '/delta'] == 1


async def test_a_top_level_folder_nobody_names_is_named(store, monkeypatch, worker_module):
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/Left_out': (MAIN, 2)}, unlisted=('/Left_out',), fails={MAIN + '/delta': missing})
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == ('COMPLETED', 2, [('archive_count_gap', 1, 1, ['/']), REFUSED])
    source.fails = {MAIN + '/delta': timeout}
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == ('PARTIAL', 2, [])


async def test_a_backup_far_below_the_last_one_is_partial_when_it_can_name_folders_and_failed_when_not(store, monkeypatch, worker_module):
    source = user_c()
    assert_complete(*await finish(store, monkeypatch, worker_module, source), source)
    source.redirects, source.fails = True, {MAIN + '/delta': missing}
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert snapshot.status.value == 'PARTIAL' and snapshot.delta_tokens_json['coverage_pct'] < 90
    assert 'Old_B' in snapshot.extra_data['failure_reason'] and 'archiveGaps' in api
    source.redirects, source.fails = False, {}
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert result['new_item_count'] == 0                    # the full backup is still the baseline
    fewer = Expanded({p: C[p] for p in C if not p.startswith('/Old_B/')})
    with pytest.raises(runner.archive.EnumerationFailed, match='below its retained'):
        await finish(store, monkeypatch, worker_module, fewer)


async def test_an_archive_in_one_mailbox_stays_a_baseline_for_the_old_build(store, monkeypatch, worker_module):
    source = Expanded(ONE)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert not {'chat_carry_forward_failed', 'archive_read_where_listed'} & snapshot.extra_data.keys()


DE18E14B_COPY_SOURCE_ELIGIBLE = """s.status::text IN ('COMPLETED','PARTIAL')
           AND s.created_at < (SELECT created_at FROM snapshots WHERE id=:tsid)
           AND s.extra_data->>'cancelled_at' IS NULL
           AND COALESCE(s.extra_data->>'chat_carry_forward_failed','false') <> 'true'
           AND COALESCE(s.extra_data->>'copy_required_failed','false') <> 'true'
           AND NOT EXISTS (
               SELECT 1 FROM copy_workflows cw WHERE cw.target_snapshot_id=s.id
                 AND (cw.state IS DISTINCT FROM 'COMPLETED' OR cw.parent_settle_pending OR EXISTS (
                     SELECT 1 FROM copy_work_tasks ct WHERE ct.workflow_id=cw.id AND ct.capture_attempt=cw.capture_attempt
                       AND ct.state IS DISTINCT FROM 'COMPLETED')))"""


def dies_at(source, request):
    """The worker reading ``source`` is lost at its n-th request."""
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        if len(source.log) == request - 1:
            source.log.append(('lost', url))
            raise asyncio.CancelledError
        return await plain(url, params, on_activity, on_page=on_page)
    source._get = get
    return plain


@pytest.mark.parametrize('first', ['de18e14b', 'this'])
async def test_old_and_new_workers_taking_turns_on_one_run_never_fail_it_or_hide_a_folder(store, monkeypatch, first):
    this = SimpleNamespace(ArchiveCapture=ArchiveCapture, archive=archive)
    with old_build(monkeypatch) as old:
        order = [old, this, old, this] if first == 'de18e14b' else [this, old, this]
        source = user_c()
        await resume(store, source, await capture(store), order[0])
        whole = len(source.log)
        for request in range(1, whole + 1, 5):
            source = user_c()
            ledger = await capture(store)
            plain = dies_at(source, request)
            with pytest.raises(asyncio.CancelledError):
                await resume(store, source, ledger, order[0])
            source._get = plain
            for build in order[1:]:
                summary = await resume(store, source, ledger, build)
            assert summary['scopes_pending'] == 0 and summary['items_enumerated'] == source.items, request


async def test_a_home_folder_taken_back_after_it_vouched_for_another_id_is_not_covered(store):
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3)})
    ledger = await capture(store)
    summary = await resume(store, source, ledger)
    assert (summary['folders_failed'], summary['several_mailboxes']) == (0, True)
    async with store.factory.begin() as db:
        row = await db.scalar(select(Folder).where(Folder.snapshot_id == ledger.fence.snapshot_id, Folder.folder_id == 'Aux1.P', Folder.phase == 'items'))
        row.state = 'excluded'
        await db.execute(text("""DELETE FROM archive_folder_work WHERE snapshot_id=:s AND phase='membership' AND folder_id='Aux1.P'"""), {'s': row.snapshot_id})
    summary = await ledger.summary()
    assert summary['folders_failed'] == 1 and summary['folder_failures'][0]['kind'] == 'required_folder_not_covered'


# --- folders somebody names: opened, or said ------------------------------------------------------------------------------


@pytest.mark.parametrize('listed', ['answers', 'timeout'])
async def test_folders_a_redirected_child_listing_names_are_opened(store, monkeypatch, worker_module, listed):
    """The main archive redirects P's child listing to Aux1, which names K. Which folder P is there times out, and Aux1's own
    listings leave P out: nobody else names K. de18e14b opened it."""
    def source():
        made = Expanded({'/Inbox': (MAIN, 20), '/P': (AUX1, 3), '/P/K': (AUX1, 2), '/P/K/L': (MAIN, 1)}, redirects=True, ghosts={'/P/K/L': (AUX1,)},
                        fails={AUX1 + '/M.P': timeout, AUX1 + '/M.P/childFolders': missing, **({MAIN + '/delta': timeout} if listed == 'timeout' else {})})
        made.silent_roots = {AUX1}
        return made
    made = source()
    result, snapshot, api = await finish(store, monkeypatch, worker_module, made)
    got = await stored(store, snapshot)
    assert {'i.P.K.0', 'i.P.K.1'} <= set(got) and set(made.listed.values()) == {1}
    assert snapshot.status.value == ('PARTIAL' if listed == 'timeout' else 'COMPLETED')
    assert [url for url in made.asked if url.startswith(MAIN + '/Aux1') and url != MAIN + '/Aux1.P.K.L'] == []


async def test_a_folder_whose_home_does_not_say_which_it_is_has_its_children_listed_there_too(store, monkeypatch, worker_module):
    """X exists in Aux1 only, below P, which Aux1's own listings leave out: de18e14b found it by asking Aux1 for the main
    archive's P. When the question which folder P is there gets no answer, that request is still made."""
    seen = []
    for build in ('de18e14b', 'this'):
        source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/P/K': (MAIN, 1), '/P/X': (AUX1, 2)}, aux_only=('/P/X',), fails={AUX1 + '/M.P': timeout})
        source.silent_roots = {AUX1}
        with old_build(monkeypatch) if build == 'de18e14b' else monkeypatch.context():
            result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
        seen.append(set(await stored(store, snapshot)))
    assert {'i.P.X.0', 'i.P.X.1'} <= seen[0] <= seen[1] == set(every_item(source))
    assert_complete(result, snapshot, api, source)


async def test_a_redirected_listing_read_again_counts_its_folders_once(store):
    """Three children, of which the main archive counts four. HTTP 410 on the second page: the listing starts again."""
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'p', 'displayName': 'P', 'childFolderCount': 4, 'totalItemCount': 0, 'parentMailboxUrl': AUX1[:-len('/folders')]}]}, MAIN)
    kid = lambda n: {'id': f'aux-{n}', 'displayName': f'K{n}', 'childFolderCount': 0, 'totalItemCount': 0}
    context = {'@odata.context': AUX1.replace('/admin/', '/$metadata#admin/')}
    first = {'value': [kid(0), kid(1)], **context, '@odata.nextLink': AUX1 + '/p/childFolders?skip=2'}

    async def children():
        async with store.factory.begin() as db:         # only this listing is of interest
            await db.execute(text("UPDATE archive_folder_work SET state='complete' WHERE phase IN ('root','items') AND state='pending'"))
        scope = await ledger.claim_scope()
        await ledger.page(scope, first, scope['next_url'])
        return scope
    await ledger.restart(await children())
    await ledger.page(await children(), {'value': [kid(2)], **context}, first['@odata.nextLink'])
    from shared.archive_capture import _NAMED
    async with store.factory() as db:
        (key, named, at_home), = (await db.execute(text(_NAMED), ledger.params(main=MAIN))).all()
        row = await db.get(Folder, (ledger.fence.snapshot_id, ledger.generation, key))
    assert (row.declared_count, row.observed_count, named, at_home) == (4, 3, 0, 3)     # none of them by the main archive


@pytest.mark.parametrize('names', ['neither', 'list', 'nothing answers', 'refused'])
async def test_a_folder_of_the_main_archive_only_another_mailbox_names_is_never_dropped(store, monkeypatch, worker_module, names):
    """Aux1 lists G and says it lives in the main archive, which does not know Aux1's id for it. That is no loss as long as the
    main archive names G itself."""
    source = Expanded({'/Inbox': (MAIN, 20), '/P': (AUX1, 3), '/G': (MAIN, 2)}, ghosts={'/G': (AUX1,)}, uncounted=('/G',),
                      not_in_tree=() if names == 'list' else ('/G',),
                      fails={'nothing answers': {MAIN + '/delta': server_error}, 'refused': {MAIN + '/delta': http(403)}}.get(names, {}))
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    said = ('archive_folder_gone', 1, None, ['/G'])
    if names == 'list':
        assert_complete(result, snapshot, api, source)
    elif names == 'nothing answers':
        assert ran(result, snapshot, api, source) == ('PARTIAL', 2, [])
        assert UNANSWERED in snapshot.extra_data['failure_reason'] and '1 folder HTTP 404 (G)' in snapshot.extra_data['failure_reason']
    else:
        assert ran(result, snapshot, api, source) == ('COMPLETED', 2, [said] + [REFUSED] * (names == 'refused'))
        gap = api['archiveProviderGaps'][0]
        assert (gap['httpStatus'], gap['code']) == (404, 'ErrorItemNotFound')           # as de18e14b said it


async def test_a_folder_of_the_main_archive_named_there_later_is_said_no_longer(store):
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/G': (MAIN, 2)}, ghosts={'/G': (AUX1,)}, uncounted=('/G',), not_in_tree=('/G',))
    ledger = await capture(store)
    assert (await resume(store, source, ledger))['folders_noted'] == 1
    async with store.factory.begin() as db:         # the same run, a later turn: the main archive lists G after all
        await db.execute(text("UPDATE archive_folder_work SET state='pending', page_ordinal=0, terminal_page=false, next_url=base_url, scope_generation=2 "
                              "WHERE snapshot_id=:s AND phase='root' AND base_url=:m"), {'s': ledger.fence.snapshot_id, 'm': MAIN})
    source.uncounted.clear()
    summary = await resume(store, source, ledger)
    assert (summary['folders_noted'], summary['folders_failed'], summary['items_enumerated']) == (0, 0, 6)


A_B = {'/Inbox': (MAIN, 20), '/P': (AUX1, 3), '/A': (MAIN, 1), '/A/B': (MAIN, 2), '/A/B/C': (MAIN, 1)}


def below_unknown(**changes):
    """The list of all folders names B and C, but not A, which the main archive neither lists nor counts."""
    return Expanded(A_B, uncounted=('/A',), not_in_tree=('/A',), **changes)


async def test_a_folder_below_one_nobody_names_is_opened_through_its_parent(store, monkeypatch, worker_module):
    source = below_unknown()
    assert_complete(*await finish(store, monkeypatch, worker_module, source), source)
    assert source.asked[MAIN + '/M.A'] == 1 and set(source.listed.values()) == {1}


@pytest.mark.parametrize('answer,expected', [
    (missing, ('COMPLETED', 1, [('archive_folder_unplaced', 1, 0, ['/B'])])), (timeout, ('PARTIAL', 4, [])), (server_error, ('PARTIAL', 4, []))],
    ids=['404', 'timeout', '500'])
async def test_a_folder_whose_place_the_main_archive_does_not_say_is_read_and_named(store, monkeypatch, worker_module, answer, expected):
    """It is read under its own name, and C where it belongs, below B. A question left open is asked again by the next run."""
    source = below_unknown(fails={MAIN + '/M.A': answer})
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == expected
    assert source.asked[MAIN + '/M.A'] == 2         # as every request: once more
    if answer is missing:
        assert (api['archiveProviderGaps'][0]['side'], api['archiveProviderGaps'][0]['reason']) == (
            'microsoft', 'Microsoft names these folders in its list of all folders, but not where they belong')
        assert await paths(store, snapshot, 'i.A.') == {'i.A.B.0': '/B', 'i.A.B.1': '/B', 'i.A.B.C.0': '/B/C'}
        assert set(source.listed.values()) == {1}
        result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
        assert ran(result, snapshot, api, source) == expected and result['new_item_count'] == 0
    else:
        assert '(B)' in snapshot.extra_data['failure_reason']


async def paths(store, snapshot, prefix):
    """Item -> path of the folder it was listed in."""
    folders, items = await census(store, snapshot)
    there = {f['scope_key']: f['display_path'] for f in folders if f['state'] != 'excluded'}
    return {i['external_id']: there[i['scope_key']] for i in items if i['external_id'].startswith(prefix)}


def lives_elsewhere():
    source = Expanded({**A_B, '/A': (AUX1, 1)}, uncounted=('/A',), not_in_tree=('/A',))
    source.silent_roots = {AUX1}
    return source


@pytest.mark.parametrize('there', ['listed there', 'not listed there'])
async def test_a_folder_below_one_that_lives_elsewhere_is_read_below_it(store, monkeypatch, worker_module, there):
    """Asked for A, the main archive redirects to Aux1, which answers with its own id for A: that is where A lives, and B lies
    below it. Only when Aux1 itself does not list A its place is unknown."""
    source = lives_elsewhere()
    if there == 'listed there':
        source.silent_roots = set()
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert await stored(store, snapshot) == every_item(source) and set(source.listed.values()) == {1}
    assert await paths(store, snapshot, 'i.A.') == {'i.A.0': '/A', 'i.A.B.0': '/A/B', 'i.A.B.1': '/A/B', 'i.A.B.C.0': '/A/B/C'}
    if there == 'listed there':
        assert_complete(result, snapshot, api, source)
    else:
        assert ran(result, snapshot, api, source) == ('COMPLETED', 0, [('archive_folder_unplaced', 1, 0, ['/A'])])


@pytest.mark.parametrize('answer', ['redirects', '404'])
async def test_a_deleted_folder_is_removed_unless_a_folder_above_one_without_a_place_stays_unread(store, monkeypatch, worker_module, answer):
    """Every folder was read when the note is only about where A lies. After a 404 for A nobody knows what was in it."""
    def source(**more):
        made = lives_elsewhere() if answer == 'redirects' else below_unknown(fails={MAIN + '/M.A': missing})
        made.tree = {**made.tree, **more}
        return made
    await finish(store, monkeypatch, worker_module, source(**{'/Gone': (MAIN, 2)}))
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source())
    assert [kind for kind, *_ in gaps(api)] == ['archive_folder_unplaced']
    assert [i for i in await stored(store, snapshot) if 'Gone' in i] == ([] if answer == 'redirects' else ['i.Gone.0', 'i.Gone.1'])


@pytest.mark.parametrize('home', [MAIN, AUX1], ids=['asked', 'redirected'])
async def test_a_list_of_all_folders_without_parent_ids_still_names_folders(store, monkeypatch, worker_module, home):
    source = Expanded({'/Inbox': (MAIN, 20), '/P': (AUX1, 3), '/P/K': (AUX1, 1), '/Quiet': (home, 2), '/Quiet/Below': (MAIN, 1)}, uncounted=('/Quiet',))
    source.no_parents, source.silent_roots = True, {AUX1}
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    if home == AUX1:
        assert ran(result, snapshot, api, source) == ('COMPLETED', 0, [('archive_folder_unplaced', 1, 0, ['/Quiet'])])
        assert await paths(store, snapshot, 'i.Quiet.') == {'i.Quiet.0': '/Quiet', 'i.Quiet.1': '/Quiet', 'i.Quiet.Below.0': '/Quiet/Below'}
    else:
        assert_complete(result, snapshot, api, source)
    assert set(source.listed.values()) == {1}
    assert source.asked[MAIN + '/M.Quiet'] == 1 and not source.asked[MAIN + '/M.P']      # only folders the run does not know


async def test_a_folder_read_below_one_that_lives_elsewhere_is_named_by_the_main_archive(store, monkeypatch, worker_module):
    """Aux1 lists B too and says it lives in the main archive, which answers 404 to Aux1's id for it. The main archive named B in
    its list of all folders, and there it was read: no note."""
    source = Expanded({'/Inbox': (MAIN, 20), '/P': (AUX1, 3), '/A': (AUX1, 1), '/A/B': (MAIN, 2)}, uncounted=('/A',), not_in_tree=('/A',),
                      ghosts={'/A/B': (AUX1,)})
    assert_complete(*await finish(store, monkeypatch, worker_module, source), source)
    assert source.asked[MAIN + '/Aux1.A.B'] == 1 and set(source.listed.values()) == {1}


async def test_a_folder_without_a_place_does_not_stand_for_a_missing_top_level_folder(store, monkeypatch, worker_module):
    """The main archive counts three folders at the top and names two; B, which has no place, is none of them."""
    source = Expanded({**A_B, '/Left_out': (MAIN, 2)}, uncounted=('/A',), not_in_tree=('/A', '/Left_out'), unlisted=('/Left_out',),
                      fails={MAIN + '/M.A': missing})
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == (
        'COMPLETED', 3, [('archive_count_gap', 1, 1, ['/']), ('archive_folder_unplaced', 1, 0, ['/B'])])


@pytest.mark.parametrize('context', ['https://graph.microsoft.com/beta/$metadata#mailboxFolder/$entity', None], ids=['names no mailbox', 'none'])
async def test_a_parents_answer_says_where_it_lives_by_its_mailbox_url_first(store, monkeypatch, worker_module, context):
    source = below_unknown()
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        answer = await plain(url, params, on_activity, on_page=on_page)
        return {**answer, '@odata.context': context} if url == MAIN + '/M.A' else answer
    source._get = get
    assert_complete(*await finish(store, monkeypatch, worker_module, source), source)
    assert source.asked[MAIN + '/M.A'] == 1


async def test_a_folder_the_list_says_has_no_children_and_names_as_a_parent_is_listed(store, monkeypatch, worker_module):
    source = below_unknown(fails={MAIN + '/M.A': missing})
    entry = source.entry
    source.entry = lambda box, path: {**entry(box, path), **({'childFolderCount': 0} if path == '/A/B' else {})}
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == ('COMPLETED', 1, [('archive_folder_unplaced', 1, 0, ['/B'])])


@pytest.mark.parametrize('beside,why', [
    ('nothing', None), ('well known', None), ('unnamed', None), ('unnamed', timeout), ('unnamed', server_error), ('nothing', timeout), ('well known', timeout)],
    ids=lambda v: v if isinstance(v, str) else getattr(v, '__name__', 'answered the second time'))
async def test_a_timeout_of_the_question_for_the_top_folder_is_no_note_on_recoverable_items(store, monkeypatch, worker_module, beside, why):
    """What lies beside the top folder is left out on purpose; which folders those are only that question says, unless
    Microsoft gives Recoverable Items its well-known name. Asked twice without an answer it is a question left open."""
    def once(url):
        del source.fails[url]
        return timeout(url)
    source = Expanded({'/Inbox': (MAIN, 20), '/P': (AUX1, 3)}, fails={MAIN + '/M-top': why or once})
    source.beside = '' if beside == 'nothing' else beside
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert gaps(api) == [] and [url for url in source.asked if 'M-ri' in url] == []
    if why and beside == 'unnamed':
        assert ran(result, snapshot, api, source) == ('PARTIAL', 0, [])
        assert snapshot.extra_data['failure_reason'].startswith('1 folder ' + ('HTTP 500' if why is server_error else 'enumeration_failed'))
        source.fails.clear()
        result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    else:
        assert source.asked[MAIN + '/M-top'] == 2
    assert_complete(result, snapshot, api, source)


async def test_folders_without_a_place_are_not_opened_where_they_may_be_recoverable_items(store, monkeypatch, worker_module):
    """The main archive refuses to say what lies above its top folder: Recoverable Items cannot be told from other folders."""
    source = Expanded({'/Inbox': (MAIN, 20), '/P': (AUX1, 3)}, fails={MAIN + '/M-top': http(403)})
    source.beside = True
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('COMPLETED', 0, [('archive_folder_unplaced', 2, 0, ['/Deletions', '/Recoverable Items'])])
    assert [url for url in source.asked if 'M-ri' in url] == []


async def test_recoverable_items_are_left_out_on_purpose(store, monkeypatch, worker_module):
    """They lie beside the top folder, below the mailbox root. The product backs them up under a setting of their own."""
    source = below_unknown()
    source.beside = True
    assert_complete(*await finish(store, monkeypatch, worker_module, source), source)
    assert [url for url in source.asked if 'M-ri' in url or 'M-root' in url] == []


@pytest.mark.parametrize('uncounted,two_pages', [((), False), (('/Left_out',), False), ((), True)], ids=['counted', 'not counted', 'two pages'])
async def test_a_top_level_folder_is_found_when_folders_elsewhere_carry_their_homes_parent_id(store, monkeypatch, worker_module, uncounted, two_pages):
    """Whose id parentFolderId is for a top-level folder that lives elsewhere is not documented."""
    source = Expanded({'/P': (AUX1, 3), '/Q': (AUX2, 1), '/Inbox': (MAIN, 20), '/Left_out': (MAIN, 2)}, unlisted=('/Left_out',), uncounted=uncounted)
    source.top_of_home, plain = True, source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        async def halves(page, _url):       # the folders that live elsewhere first, the main archive's own on the second page
            await on_page({'value': page['value'][:2], '@odata.nextLink': MAIN + '?skip=2'}, MAIN)
            await on_page({'value': page['value'][2:]}, MAIN + '?skip=2')
        return await plain(url, params, on_activity, on_page=halves if two_pages and url == MAIN else on_page)
    source._get = get
    assert_complete(*await finish(store, monkeypatch, worker_module, source), source)
    assert source.asked[MAIN + '/M-top'] == 1 and not source.asked[MAIN + '/Aux1-top']


async def test_a_folder_the_main_archive_answers_404_for_does_not_vouch_for_another(store, monkeypatch, worker_module):
    """Aux2 counts K and L below P and lists K. P's home Aux1 names two as well: K, and G of the main archive under an id that
    the main archive does not know."""
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3), '/P/K': (AUX1, 1), '/P/G': (MAIN, 1), '/P/L': (AUX2, 2), '/Q': (AUX2, 1)},
                      unlisted=('/P/L',), undelta=('/P/L',),
                      aux_only=('/P/L',), ghosts={'/P': (AUX2,), '/P/K': (AUX2,), '/P/G': (AUX1,)})
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == ('COMPLETED', 2, [('archive_count_gap', 1, 1, ['/P'])])


# --- a folder its auxiliary mailbox does not know under the main archive's id: the way Microsoft documents ----------------------


def documented(**changes):
    source = Expanded({'/Inbox': (MAIN, 2), '/P': (AUX1, 3)}, **changes)
    source.not_at_home, source.silent_roots = {'/P'}, {AUX1}
    return source


async def test_a_404_at_the_home_mailbox_is_asked_through_the_main_archive(store, monkeypatch, worker_module):
    source = documented()
    with old_build(monkeypatch):
        assert ran(*await finish(store, monkeypatch, worker_module, source), source) == ('COMPLETED', 3, [('archive_folder_gone', 1, None, ['/P'])])
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert await stored(store, snapshot) == every_item(source) and source.asked[MAIN + '/M.P/items'] == 1
    folders, items = await census(store, snapshot)
    assert {i['location'] for i in items if '.P.' in i['external_id']} == {AUX1}        # exported where they are


async def test_the_main_archives_answer_is_followed_page_by_page(store, monkeypatch, worker_module):
    source = documented()
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        base, _, token = url.partition('?skip=')
        if base not in (MAIN + '/M.P/items', AUX1 + '/Aux1.P/items'):
            return await plain(url, params, on_activity, on_page=on_page)
        source.asked[url] += 1
        for start in range(int(token or 0), 3):         # the links are the auxiliary mailbox's, under its own id
            nxt = {'@odata.nextLink': f'{AUX1}/Aux1.P/items?skip={start + 1}'} if start < 2 else {}
            await on_page({'value': [{'id': f'i.P.{start}', 'changeKey': 'a', 'size': 3, 'type': 'IPM.Note'}],
                           '@odata.context': AUX1.replace('/admin/', '/$metadata#admin/'), **nxt}, url)
            url = nxt.get('@odata.nextLink')
    source._get = get
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert await stored(store, snapshot) == every_item(source)


@pytest.mark.parametrize('answer,status', [('empty', 'COMPLETED'), (http(403), 'COMPLETED'), ('bad link', 'COMPLETED'), (timeout, 'PARTIAL')],
                         ids=['empty', '403', 'bad link', 'timeout'])
async def test_a_main_archive_that_does_not_lead_to_the_folder_leaves_the_404(store, monkeypatch, worker_module, answer, status):
    source = documented(fails={MAIN + '/M.P/items': answer} if callable(answer) else {})
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        if url == MAIN + '/M.P/items' and not callable(answer):
            nxt = {'@odata.nextLink': 'https://elsewhere.invalid/x'} if answer == 'bad link' else {}
            return await on_page({'value': [], **nxt}, url)
        return await plain(url, params, on_activity, on_page=on_page)
    source._get = get
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, result['item_count']) == (status, 2)
    if status == 'COMPLETED':
        gap, = api['archiveProviderGaps']
        assert [gap[k] for k in ('kind', 'folders', 'httpStatus', 'code', 'paths')] == ['archive_folder_gone', 1, 404, 'ErrorItemNotFound', ['/P']]


async def test_a_folder_read_through_the_main_archive_that_counts_more_is_noted_not_partial(store, monkeypatch, worker_module):
    source = documented()
    entry = source.entry
    source.entry = lambda box, path: {**entry(box, path), **({'totalItemCount': 5} if box == MAIN and path == '/P' else {})}
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('COMPLETED', 0, [('archive_count_gap', 1, 2, ['/P'])])


# --- the list must not hold the backup --------------------------------------------------------------------------------------


async def test_a_list_of_all_folders_that_is_throttled_without_end_is_given_up_after_15_minutes_of_waiting(store):
    from shared import provider_runtime as runtime
    source = Expanded({'/Inbox': (MAIN, 1), '/P': (AUX1, 3)}, fails={MAIN + '/delta': lambda url: throttled(60)})
    ledger = await capture(store)
    for turn in range(1, 41):
        try:
            summary = await resume(store, source, ledger)
            break
        except runtime.ProviderTurnDeferred:
            pass
    assert turn == 16 and source.asked[MAIN + '/delta'] == 15        # 15 waits of a minute
    assert (summary['folders_failed'], summary['scopes_pending'], summary['items_enumerated']) == (1, 0, 4)     # the export goes on


# --- a folder that counts more items than it lists ------------------------------------------------------------------------


# User C's class 4: 5 counted, 2 listed on every read; the change listing leaves out listed ones too.
def calendar(first=(0, 1), second=None, delta=(1,), tracked=None, **changes):
    second = first if second is None else second
    return Expanded({'/Inbox': (MAIN, 1), '/Calendar': (MAIN, 5)}, calendar={'/Calendar': (first, second, delta, second if tracked is None else tracked)}, **changes)


CALENDAR = MAIN + '/M.Calendar/items'
NOTED = ('COMPLETED', 3, [('archive_count_gap', 1, 3, ['/Calendar'])])


def in_calendar(items):
    return sorted(int(i.rsplit('.', 1)[1]) for i in items if 'Calendar' in i)


async def test_items_only_the_listing_with_track_changes_names_are_stored(store, monkeypatch, worker_module):
    source = calendar(tracked=range(5))
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert await stored(store, snapshot) == every_item(source)
    asked = {url: n for url, n in source.asked.items() if url.endswith(TRACKED)}      # of the folder with the gap only, page by page to the empty one
    assert asked == {CALENDAR + TRACKED: 2, **{f'{CALENDAR}?$deltatoken={n}{TRACKED}': 2 for n in (2, 4, 5)}}        # and again after the count
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert result['new_item_count'] == 0


@pytest.mark.parametrize('shape,found', [
    (dict(first=(0, 1), second=(0, 2), delta=(0,)), [0, 1, 2]), (dict(first=(0, 1), second=(0, 2), delta=(3,)), [0, 1, 2, 3]),
    (dict(first=(0, 1, 2), second=(0, 3, 4), delta=()), [0, 1, 2, 3, 4]), (dict(first=(0, 1), delta=(2, 3, 4)), [0, 1, 2, 3, 4]),
    (dict(first=(0, 1), delta=(0, 1, 2)), [0, 1, 2]), (dict(first=(0, 1), second=(0, 2), delta=(0, 1, 2)), [0, 1, 2])],
    ids=['only the first listing', 'three listings', 'all by two listings', 'all with the change listing', 'the change listing one more', 'confirmed'])
async def test_an_item_any_listing_names_is_stored(store, monkeypatch, worker_module, shape, found):
    """Microsoft named it in this run: whatever the other listings say, it is asked for. The verdict stays: no listing gives all five."""
    source = calendar(**shape)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert in_calendar(await stored(store, snapshot)) == found
    if {*shape['delta']} >= {*shape['first'], *shape.get('second', ())}:       # its own complete change listing names no more: as before
        assert ran(result, snapshot, api, source) == ('COMPLETED', 5 - len(found), [('archive_count_gap', 1, 5 - len(found), ['/Calendar'])])
    else:
        assert ran(result, snapshot, api, source) == ('PARTIAL', 5 - len(found), [])


@pytest.mark.parametrize('why', ['the count changes', 'the count times out', 'the second listing times out'])
async def test_an_item_only_the_first_listing_names_is_stored_when_nothing_more_is_asked(store, monkeypatch, worker_module, why):
    source = calendar(first=(0, 1, 2), second=(0, 1))
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        if why == 'the second listing times out' and url == CALENDAR and source.asked[url] or why == 'the count times out' and url == MAIN + '/M.Calendar':
            raise timeout(url)
        answer = await plain(url, params, on_activity, on_page=on_page)
        return {**answer, 'totalItemCount': 6} if why == 'the count changes' and url == MAIN + '/M.Calendar' and source.asked[url] == 2 else answer
    source._get = get
    _, snapshot, _ = await finish(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, in_calendar(await stored(store, snapshot))) == ('PARTIAL', [0, 1, 2])


async def test_an_item_a_later_listing_names_again_counts(store, monkeypatch, worker_module):
    """The first listing named item 2, the second and the change listing did not. The added question names all five."""
    source = calendar(first=(0, 1, 2), second=(0, 1), delta=(1,), tracked=range(5))
    assert_complete(*await finish(store, monkeypatch, worker_module, source), source)


@pytest.mark.parametrize('other', ['/C', '/D'])         # its key sorts before the calendar's, and after it
async def test_an_item_that_moved_to_another_folder_is_stored_there(store, monkeypatch, worker_module, other):
    """Item 3 keeps its id. The first listing of the calendar still names it, the other folder lists it by then."""
    source = calendar(first=(0, 1, 3), second=(0, 1), delta=(1,))
    source.tree[other] = (MAIN, 1)
    plain = source.items_of
    source.items_of = lambda key, path, listing=0: [{**item, 'id': 'i.Calendar.3'} for item in plain(key, path, listing)] if path == other else plain(key, path, listing)
    _, snapshot, _ = await finish(store, monkeypatch, worker_module, source)
    async with store.factory() as db:
        where = (await db.scalars(select(SnapshotItem.parent_external_id).where(SnapshotItem.snapshot_id == snapshot.id, SnapshotItem.external_id == 'i.Calendar.3'))).all()
    assert where == ['M.' + other[1:]]


class Changing(Expanded):
    """``when``: end of a url (with TRACKED for the added question) -> what happens in the calendar as soon as it is asked for the n-th time:
    (n, items that leave, items that come). ``never``: items no listing names."""

    def __init__(self, items, when, never, **more):
        super().__init__({'/Inbox': (MAIN, 40), '/Calendar': (MAIN, len(items)), **more})
        self.there, self.when, self.never = set(items), when, never

    async def _get(self, url, params=None, on_activity=None, *, on_page=None):
        from shared.graph_client import _prefer
        asked = url + (TRACKED if 'track-changes' in _prefer().get('Prefer', '') else '')
        for tail, (n, leave, come) in self.when.items():
            if asked.endswith(tail) and self.asked[asked] == n - 1:
                self.there = self.there - set(leave) | set(come)
                self.tree['/Calendar'] = (MAIN, len(self.there))
        self.calendar = {'/Calendar': (sorted(self.there - set(self.never)),) * 4}
        return await super()._get(url, params, on_activity, on_page=on_page)


@pytest.mark.parametrize('elsewhere', [{}, {'/X': (AUX1, 3)}], ids=['one mailbox', 'two mailboxes'])
@pytest.mark.parametrize('when', [
    {'/M.Calendar/items': (2, [9], [])}, {'/M.Calendar/items/delta': (1, [9], [])}, {'/M.Calendar/items/delta': (1, [], [8])},
    {'/M.Calendar/items': (2, [], [8]), '/M.Calendar': (2, [9], [])}, {'/M.Calendar/items/delta': (1, [], [8]), '/M.Calendar': (3, [9], [])}, {'/M.Calendar/items/delta': (1, [], [8]), '/M.Calendar/items' + TRACKED: (1, [9], [])}, {'/M.Calendar/items' + TRACKED: (1, [9], [])},
    {'/M.Calendar/items' + TRACKED: (1, [], [8])}, {'/M.Calendar/items' + TRACKED: (2, [], [8])}, {'/M.Calendar': (3, [9], [])},
    {'/M.Calendar/items/delta': (1, [9], [8]), '/M.Calendar/items' + TRACKED: (1, [], [7])},
    {'/M.Calendar/items' + TRACKED: (1, [], [8]), '/M.Calendar': (3, [9], [7]), '/M.Calendar?': (1, [], [])}],
    ids=['one leaves after the first listing', 'before the change listing', 'one comes before the change listing',
         'one comes before the second listing and one leaves after it', 'one comes before the change listing and one leaves before the count',
         'and one leaves after the count', 'one leaves before the added question', 'one comes before it', 'one comes after the count',
         'one leaves before the count', 'one goes, two come', 'both around the count'])
async def test_an_item_that_goes_or_comes_during_the_run_never_stands_for_one_that_is_missing(store, monkeypatch, worker_module, when, elsewhere):
    """Item 4 is counted and never named. As many items as were counted are in the run, but not the same ones."""
    before = Changing({0, 1, 2, 3, 4, 9}, {}, {4}, **elsewhere)
    assert (await finish(store, monkeypatch, worker_module, before))[1].status.value == 'COMPLETED'        # named by the change listing too: a note
    source = Changing({0, 1, 2, 3, 4, 9}, when, {4}, **elsewhere)
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert 4 not in in_calendar(await stored(store, snapshot))
    assert snapshot.status.value == 'PARTIAL' or [g[0] for g in gaps(api)] == ['archive_count_gap'], (snapshot.status.value, gaps(api))


async def test_a_deleted_item_does_not_fill_the_gap_of_a_missing_one(store, monkeypatch, worker_module):
    """The reviewer's shape: the change listing leaves out listed items too, so nothing but the numbers speaks for the folder."""
    source = calendar(first=(0, 1, 2, 3, 9), second=(0, 1, 2, 3), delta=(1, 2, 3))
    entry = source.entry
    source.entry = lambda box, path: {**entry(box, path), **({'totalItemCount': 6} if path == '/Calendar' and not source.asked[CALENDAR] else {})}
    source.items_of = lambda key, path, listing=0: [{'id': f'i{path.replace("/", ".")}.{n}', 'changeKey': 'a', 'size': 3, 'type': 'IPM.Note'}
                                                    for n in (source.calendar[path][listing] if path == '/Calendar' else range(source.tree[path][1]))]
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, in_calendar(await stored(store, snapshot))) == ('PARTIAL', [0, 1, 2, 3, 9])


async def numbers(store, snapshot, path='/Calendar'):
    """(counted, found) of a folder's items, as the run reports them."""
    return next((row['declared_count'], row['observed_count']) for row in (await census(store, snapshot))[0] if row['display_path'] == path and row['phase'] == 'items')


async def test_an_item_only_the_first_listing_named_does_not_make_the_gap_smaller(store, monkeypatch, worker_module):
    _, snapshot, _ = await finish(store, monkeypatch, worker_module, calendar(first=(0, 1, 9), second=(0, 1), delta=(1,)))
    assert (await numbers(store, snapshot), in_calendar(await stored(store, snapshot))) == ((5, 2), [0, 1, 9])


@pytest.mark.parametrize('listing', ['second', 'change'])
async def test_a_count_that_rose_opens_the_gap_though_the_added_question_is_not_answered(store, monkeypatch, worker_module, listing):
    """Item 4 is never named, 8 comes and closes the gap by the number. The count afterwards says 6."""
    when = {'/M.Calendar/items/delta': (1, [], [8])} if listing == 'change' else {'/M.Calendar/items': (2, [], [8]), '/M.Calendar': (2, [9], [])}
    source = Changing({0, 1, 2, 3, 4} | ({9} if listing == 'second' else set()), when, {4})
    source.fails = {CALENDAR + TRACKED: timeout}
    if listing == 'second':         # and another one comes before the count is read again
        source.when['/M.Calendar'] = (2, [9], [])
        plain = source._get

        async def get(url, params=None, on_activity=None, *, on_page=None):
            if url == MAIN + '/M.Calendar' and source.asked[url] == 2:
                source.there |= {7}
                source.tree['/Calendar'] = (MAIN, len(source.there))
            return await plain(url, params, on_activity, on_page=on_page)
        source._get = get
    _, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    counted, found = await numbers(store, snapshot)
    assert (counted, found < counted) == (6 if listing == 'change' else 7, True)
    assert (snapshot.status.value, [g[0] for g in gaps(api)]) == (('COMPLETED', ['archive_count_gap']) if listing == 'change' else ('PARTIAL', []))


async def test_a_change_listing_that_names_more_than_is_counted_leaves_the_refused_listing_noted(store, monkeypatch, worker_module):
    source = calendar(delta=range(5), fails={CALENDAR: missing})
    entry = source.entry
    source.entry = lambda box, path: {**entry(box, path), **({'totalItemCount': 4} if path == '/Calendar' else {})}
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == ('COMPLETED', 0, [('archive_folder_gone', 1, None, ['/Calendar'])])


@pytest.mark.parametrize('answer', [timeout, server_error, http(400)], ids=['timeout', '500', '400'])
async def test_a_gap_the_change_listing_confirms_is_noted_whatever_the_added_question_answers(store, monkeypatch, worker_module, answer):
    source = calendar(delta=(0, 1), fails={CALENDAR + TRACKED: answer})
    assert ran(*await finish(store, monkeypatch, worker_module, source), source) == NOTED


@pytest.mark.parametrize('by', ['second listing', 'change listing'])
@pytest.mark.parametrize('answer', ['names all', 'names fewer', timeout, http(400), 'no count'])
async def test_a_gap_a_listing_closes_stays_closed(store, monkeypatch, worker_module, by, answer):
    """COMPLETED today and rightly so: only an answer that says there is more opens it again."""
    source = calendar(second=range(5) if by == 'second listing' else None, delta=range(5), tracked=(0, 1) if answer == 'names fewer' else range(5),
                      fails={CALENDAR + TRACKED: answer} if callable(answer) else {})
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        if answer == 'no count' and url == MAIN + '/M.Calendar' and source.asked[url] == 2:
            raise timeout(url)
        return await plain(url, params, on_activity, on_page=on_page)
    source._get = get
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert_complete(result, snapshot, api, source)
    assert await stored(store, snapshot) == every_item(source)
    again = answer == 'names fewer'         # the listing that closed it is asked once more
    assert (source.asked[CALENDAR], source.asked[CALENDAR + '/delta']) == ((2 + again, 0) if by == 'second listing' else (2, 1 + again))
    assert source.asked[CALENDAR + TRACKED] == (answer != 'no count')


async def test_an_item_deleted_while_the_folder_is_checked_costs_a_second_check_and_no_gap(store, monkeypatch, worker_module):
    """The change listing closes the gap rightly. Then item 4 is deleted between the count and the listing after it: 5 counted, 4 named."""
    source = calendar(delta=range(5), tracked=range(5))
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        from shared.graph_client import _prefer
        if 'track-changes' in _prefer().get('Prefer', '') and not source.asked[CALENDAR + TRACKED]:
            source.calendar['/Calendar'], source.tree['/Calendar'] = ((0, 1), (0, 1), range(4), range(4)), (MAIN, 4)
        return await plain(url, params, on_activity, on_page=on_page)
    source._get = get
    _, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, gaps(api), in_calendar(await stored(store, snapshot))) == ('COMPLETED', [], [0, 1, 2, 3, 4])
    assert source.asked[CALENDAR + TRACKED] == 2


async def test_an_item_deleted_since_the_folder_was_counted_costs_no_question(store, monkeypatch, worker_module):
    """Both listings name the four items that were counted between them."""
    source = calendar(first=range(4))
    entry = source.entry
    source.entry = lambda box, path: {**entry(box, path), **({'totalItemCount': 4} if path == '/Calendar' and source.asked[CALENDAR] else {})}
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert (snapshot.status.value, gaps(api), in_calendar(await stored(store, snapshot))) == ('COMPLETED', [], [0, 1, 2, 3])
    assert (source.asked[CALENDAR], source.asked[CALENDAR + '/delta'], source.asked[CALENDAR + TRACKED]) == (2, 0, 0)


@pytest.mark.parametrize('why', ['timeout', 'full listing times out', 'full listing refused', 'change listing times out', 'the count times out', 'the count is another folder\'s'])
async def test_a_question_left_open_closes_no_gap(store, monkeypatch, worker_module, why):
    source = calendar(tracked=range(5))
    source.fails = {'timeout': {CALENDAR: timeout}, 'full listing times out': {CALENDAR + TRACKED: timeout}, 'full listing refused': {CALENDAR + TRACKED: http(400)},
                    'change listing times out': {CALENDAR + '/delta': timeout}}.get(why, {})
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        answer = await plain(url, params, on_activity, on_page=on_page)
        if why.startswith('the count') and url == MAIN + '/M.Calendar' and source.asked[url] == 3:
            if why == 'the count times out':
                raise timeout(url)
            return {**answer, 'id': 'another'}
        return answer
    source._get = get
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    lost = {'timeout': 5, 'full listing times out': 3, 'full listing refused': 3}.get(why, 0)
    if why == 'change listing times out':       # the added question alone proves it
        assert_complete(result, snapshot, api, source)
    else:
        assert ran(result, snapshot, api, source) == ('PARTIAL', lost, [])


async def test_an_added_question_that_is_throttled_costs_two_turns_and_no_verdict(store):
    from shared import provider_runtime as runtime
    source = calendar(delta=(0, 1), fails={CALENDAR + TRACKED: lambda url: throttled(60)})
    ledger = await capture(store)
    for turn in range(1, 10):
        try:
            summary = await resume(store, source, ledger)
            break
        except runtime.ProviderTurnDeferred:
            pass
    assert turn == 3 and source.asked[CALENDAR + TRACKED] == 2 and source.asked[CALENDAR + '/delta'] == 1
    assert (summary['folders_failed'], summary['folders_noted'], summary['scopes_pending']) == (0, 1, 0)


@pytest.mark.parametrize('by', ['change listing', 'added question', 'both, and the folder is complete'])
@pytest.mark.parametrize('code,refused', [('ErrorItemNotFound', True), ('ErrorAccessDenied', True), ('ErrorInternalServerError', False), ('ErrorInvalidIdMalformed', False)])
async def test_an_item_microsoft_names_and_never_hands_out_is_noted_when_it_is_refused(store, monkeypatch, worker_module, by, code, refused):
    source = calendar(first=(0, 1, 2), delta=(0, 1, 2) if by == 'added question' else (0, 1, 2, 3), tracked=range(5) if by.startswith('both') else (0, 1, 2, 3))
    source.refuses = {'i.Calendar.3': code}
    for _run in range(2):
        result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
        whole = by.startswith('both')
        gap = [] if whole else [('archive_count_gap', 1, 1, ['/Calendar'])]
        assert in_calendar(await stored(store, snapshot)) == [0, 1, 2] + [4] * whole
        if refused:
            assert ran(result, snapshot, api, source) == ('COMPLETED', 2 - whole, gap + [('archive_item_refused', 1, 1, ['/Calendar'])])
            note = api['archiveProviderGaps'][-1]
            assert (note['side'], note['code'], note['reason']) == ('microsoft', code, 'Microsoft names these items in one of its listings but does not hand them out')
            assert not api.get('archiveItemErrors')
        else:       # not said to be refused: asked again by the next run
            assert snapshot.status.value == 'PARTIAL' and code in snapshot.extra_data['failure_reason']


async def test_an_item_the_ordinary_listing_names_and_microsoft_refuses_stays_a_cause_for_partial(store, monkeypatch, worker_module):
    source = calendar(first=(0, 1, 2), delta=(0, 1, 2, 3))
    source.refuses = {'i.Calendar.1': 'ErrorItemNotFound'}
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert snapshot.status.value == 'PARTIAL' and 'ErrorItemNotFound' in snapshot.extra_data['failure_reason']


@pytest.mark.parametrize('other', ['/C', '/D'])         # its key sorts before the calendar's, and after it
async def test_a_refused_item_that_another_folder_lists_stays_a_cause_for_partial(store, monkeypatch, worker_module, other):
    """The added question names it in the calendar, an ordinary listing in another folder."""
    source = calendar(first=(0, 1, 2), delta=(0, 1, 2), tracked=(0, 1, 2, 3))
    source.tree[other] = (MAIN, 1)
    plain = source.items_of
    source.items_of = lambda key, path, listing=0: [{**item, 'id': 'i.Calendar.3'} for item in plain(key, path, listing)] if path == other else plain(key, path, listing)
    source.refuses = {'i.Calendar.3': 'ErrorItemNotFound'}
    _, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert snapshot.status.value == 'PARTIAL' and 'ErrorItemNotFound' in snapshot.extra_data['failure_reason'], gaps(api)


async def test_an_item_only_the_first_listing_named_and_that_is_gone_is_no_note(store, monkeypatch, worker_module):
    source = calendar(first=(0, 1, 3), second=(0, 1, 2), delta=(1,))
    source.refuses = {'i.Calendar.3': 'ErrorItemNotFound'}
    result, snapshot, api = await finish(store, monkeypatch, worker_module, source)
    assert ran(result, snapshot, api, source) == ('PARTIAL', 2, []) and result['files_failed'] == 1       # the gap, not the item
    assert in_calendar(await stored(store, snapshot)) == [0, 1, 2]
