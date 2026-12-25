"""This build beside the real modules of earlier ones (de18e14b, before it, and 731bba0e, which the customer runs):
- an archive in one mailbox is read exactly as before: requests, rows, status, what is stored and what the user sees;
- an upgrade, a rollback and back again: no backup FAILED, nothing exported twice."""
from contextlib import contextmanager, nullcontext
from types import SimpleNamespace
import json

import pytest
from sqlalchemy import text

import test_archive_expanded_postgres as x
import test_archive_runner_postgres as runner
from shared import archive_recoverable, copy_executor
from test_archive_receipt_regressions import worker_module
from test_archive_runner_postgres import store

pytestmark = [pytest.mark.integration, pytest.mark.timeout(900)]
MAIN, ONE = x.MAIN, x.ONE


# What decides which backup a run compares itself with, in the build of 2026-12-24.
ELIGIBLE = {'a64217d6': x.DE18E14B_COPY_SOURCE_ELIGIBLE.replace("COALESCE(s.extra_data->>'chat_carry_forward_failed','false') <> 'true'",
    "(COALESCE(s.extra_data->>'chat_carry_forward_failed','false') <> 'true' OR s.extra_data->>'archive_read_where_listed' = 'true')")}


@contextmanager
def build(monkeypatch, name):
    with nullcontext() if name == 'this' else x.old_build(monkeypatch, name) as old:
        if old:
            old.patch.setattr(copy_executor, 'COPY_SOURCE_ELIGIBLE', ELIGIBLE.get(name, x.DE18E14B_COPY_SOURCE_ELIGIBLE))

            async def unknown(*args):       # it ends a run without this module
                return {}
            old.patch.setattr(archive_recoverable, 'publish', unknown)
        yield


async def backup(store, monkeypatch, worker_module, source, name):
    """One backup by build ``name``, one request at a time (their order is the build's own): all that it leaves behind."""
    conf = runner.settings()
    conf.ARCHIVE_FOLDER_CONCURRENCY = conf.ARCHIVE_EXPORT_CONCURRENCY = 1
    conf.ARCHIVE_LOCATION_PROBE_CALLS = 3
    source.log = []
    with build(monkeypatch, name), monkeypatch.context() as patch:
        patch.setattr(runner, 'settings', lambda: conf)
        try:
            result, snapshot, api = await x.finish(store, patch, worker_module, source)
        except Exception as exc:
            async with store.factory.begin() as db:
                await db.execute(text("UPDATE snapshots SET status='FAILED' WHERE status='IN_PROGRESS'"))
            return SimpleNamespace(status='FAILED', stored=[], requests=source.log, error=f'{type(exc).__name__}: {exc}',
                                   retryable=getattr(exc, 'retryable', None))
    async with store.factory() as db:
        stamp = await db.scalar(text('SELECT inventory_stamp FROM snapshots WHERE id=:s'), {'s': snapshot.id})
    return SimpleNamespace(status=snapshot.status.value, stored=await x.stored(store, snapshot), requests=source.log, result=result, api=api,
                           extra=snapshot.extra_data, kept=snapshot.delta_tokens_json, stamp=stamp, census=await x.census(store, snapshot))


# Drawn per run, or the id of another run.
DRAWN = {'providerError', 'generation', 'archive_capture_generation', 'request_id', 'prior_snapshot_id', 'archive_capture', 'archive_sql_waits', 'archive_sql',
         'archive_terminal_receipt', 'resource_progress', 'overlay_prior', 'reused_snapshot_id', 'archive_reused_prior', 'archive_reused_partial_prior'}


def seen(value):
    if isinstance(value, SimpleNamespace):
        return json.loads(json.dumps(seen(vars(value)), default=str))
    if isinstance(value, dict):
        return {k: seen(v) for k, v in value.items() if k not in DRAWN}
    return [seen(v) for v in value] if isinstance(value, (list, tuple)) else value


def paged(source, size, **once):
    """Every collection in pages of ``size``. ``once``: end of a page's url -> the status it answers the first time."""
    plain = source._get

    async def get(url, params=None, on_activity=None, *, on_page=None):
        if on_page is None:
            return await plain(url, params, on_activity)
        base, _, token = url.partition('?skip=')
        pages, start = [], int(token or 0)

        async def keep(page, _url):
            pages.append(page)
        await plain(base, params, on_activity, on_page=keep)
        values = [v for page in pages for v in page['value']]
        end = {k: v for k, v in pages[-1].items() if k not in ('value', '@odata.nextLink')}
        while True:
            for tail in [tail for tail in once if url.endswith(tail)]:
                raise x.http(once.pop(tail))(url)
            more = start + size < len(values)
            await on_page({'value': values[start:start + size], **({'@odata.nextLink': f'{base}?skip={start + size}'} if more else end)}, url)
            if not more:
                return
            start += size
            url = f'{base}?skip={start}'
    source._get = get
    return source


def broken(**changes):
    """The entry of one folder with other values; None: without them."""
    source = x.Expanded(ONE)
    plain = source.entry

    def entry(box, path):
        made = {**plain(box, path), **(changes if path == '/Projects/B' else {})}
        return {k: v for k, v in made.items() if v is not None or k == 'id'}
    source.entry = entry
    return source


def hidden():
    source = x.Expanded(ONE)
    source.hidden = {'/Notes', '/Projects/B'}
    return source


BIG = {**ONE, '/Big': (MAIN, 90)}
MANY = {'/Inbox': (MAIN, 3), '/P': (MAIN, 0), **{f'/P/K{i}': (MAIN, 1) for i in range(110)}}
SHAPES = {      # one backup each, or several in a row
    'ordinary, three times': lambda: [x.Expanded(ONE), x.Expanded(ONE), x.Expanded(ONE)],
    'short root': lambda: [x.Expanded(ONE, unlisted=('/Notes',))],
    'delta names it': lambda: [x.Expanded(ONE, unlisted=('/Projects/B',))],
    '5 counted 2 listed': lambda: [x.Expanded(ONE, overcount={'/Projects': 3})],
    'delta empty': lambda: [x.Expanded(ONE, overcount={'/Projects/B': 1})],
    'hidden': lambda: [hidden()],
    '404': lambda: [x.Expanded(ONE, fails={MAIN + '/M.Projects.A/items': x.missing})],
    'timeout': lambda: [x.Expanded(ONE, fails={MAIN + '/M.Projects/childFolders': x.timeout})],
    'count unreadable': lambda: [x.Expanded(ONE, fails={MAIN + '/M.Projects': x.missing}, overcount={'/Projects': 1})],
    'folder added, folder deleted, items added': lambda: [x.Expanded(BIG), x.Expanded({**{p: v for p, v in BIG.items() if p != '/Projects/B'},
        '/New': (MAIN, 2), '/Notes': (MAIN, 6)}), x.Expanded(BIG)],
    'below 90 percent': lambda: [x.Expanded({**ONE, '/Big': (MAIN, 40)}), x.Expanded(ONE)],
    'a 404 and back': lambda: [x.Expanded(BIG), x.Expanded(BIG, fails={MAIN + '/M.Notes/items': x.missing}), x.Expanded(BIG)],
    '110 timeouts': lambda: [x.Expanded(MANY, fails={f'{MAIN}/M.P.K{i}/items': x.timeout for i in range(110)})],
    'pages of 2': lambda: [paged(x.Expanded(ONE), 2)],
    '410 in an item listing': lambda: [paged(x.Expanded(ONE), 2, **{'/M.Notes/items?skip=2': 410})],
    '410 in a child listing': lambda: [paged(x.Expanded(ONE), 2, **{'/M.Projects/childFolders': 410})],
    '410 at the root': lambda: [paged(x.Expanded(ONE), 2, **{'/folders?skip=2': 410})],
    'child without id': lambda: [broken(id=None)],
    'child with a foreign route': lambda: [broken(parentMailboxUrl='https://elsewhere.invalid/x')],
    'child without counts': lambda: [broken(childFolderCount=None, totalItemCount=None)],
    'root 500': lambda: [x.Expanded(ONE, fails={MAIN: x.server_error})],
    'root 403': lambda: [x.Expanded(ONE, fails={MAIN: x.http(403)})],
    'items 403': lambda: [x.Expanded(ONE, fails={MAIN + '/M.Notes/items': x.http(403)})],
    'items 500': lambda: [x.Expanded(ONE, fails={MAIN + '/M.Notes/items': x.server_error})],
    'children 403': lambda: [x.Expanded(ONE, fails={MAIN + '/M.Projects/childFolders': x.http(403)})],
    'the list of all folders would fail': lambda: [x.Expanded(ONE, fails={MAIN + '/delta': x.server_error})],
    'nothing in it': lambda: [x.Expanded({'/Inbox': (MAIN, 0)})],
}


async def in_a_row(store, monkeypatch, worker_module, sources, name):
    runs = [seen(await backup(store, monkeypatch, worker_module, source, name)) for source in sources]
    async with store.factory.begin() as db:     # the next build starts from nothing too
        await db.execute(text("UPDATE snapshots SET status='FAILED'"))
    return runs


# In these the change listing closes a gap by its number of items. That is checked now: one count, one listing, nothing else.
PROVEN = {'404': MAIN + '/M.Projects.A', 'a 404 and back': MAIN + '/M.Notes'}


def without_the_proof(run, folder):
    first = next((n for n, r in enumerate(run['requests']) if x.TRACKED in r[0]), None)
    if first is not None:
        assert run['requests'][first - 1][0] == folder and all(r[0].startswith(folder + '/items') for r in run['requests'] if x.TRACKED in r[0])
        run['requests'] = [r for n, r in enumerate(run['requests']) if x.TRACKED not in r[0] and n != first - 1]
        assert sum(row['evidence'].pop('proof', None) is not None for row in run['census'][0]) == 1
    return run


@pytest.mark.parametrize('shape', SHAPES)
async def test_an_archive_in_one_mailbox_is_read_exactly_as_before(store, monkeypatch, worker_module, shape):
    before, after = [await in_a_row(store, monkeypatch, worker_module, SHAPES[shape](), name) for name in ('de18e14b', 'this')]
    if shape in PROVEN:
        assert sum(any(x.TRACKED in r[0] for r in run['requests']) for run in after) == 1
        after = [without_the_proof(run, PROVEN[shape]) for run in after]
    for old, new in zip(before, after, strict=True):
        for part in old.keys() | new.keys():
            assert new.get(part) == old.get(part), part


SEVERAL = {
    'user C, three times': lambda: [x.user_c(), x.user_c(), x.user_c()],
    'user D, twice': lambda: [x.user_d(), x.user_d()],
    'C, redirected child listings': lambda: [x.user_c(redirects=True), x.user_c(redirects=True)],
    'C, list refused': lambda: [x.user_c(), x.user_c(fails={MAIN + '/delta': x.http(403)})],
    'C, list times out, and back': lambda: [x.user_c(), x.user_c(fails={MAIN + '/delta': x.timeout}), x.user_c()],
    'C, below 90 percent': lambda: [x.user_c(), x.Expanded({**x.C, '/Old_A/Sent': (x.AUX1, 0), '/Old_B/K3': (x.AUX2, 0)})],
}


@pytest.mark.parametrize('shape', [*SHAPES, *SEVERAL])
async def test_without_recoverable_items_every_archive_is_read_exactly_as_by_a64217d6(store, monkeypatch, worker_module, shape):
    make = {**SHAPES, **SEVERAL}[shape]
    before, after = [await in_a_row(store, monkeypatch, worker_module, make(), name) for name in ('a64217d6', 'this')]
    if shape in PROVEN:
        after = [without_the_proof(run, PROVEN[shape]) for run in after]
    for old, new in zip(before, after, strict=True):
        assert old['requests']
        for part in old.keys() | new.keys():
            assert new.get(part) == old.get(part), part


async def test_a_folder_with_a_gap_costs_one_more_question_and_only_it_changes(store, monkeypatch, worker_module):
    """One mailbox, one folder that counts more items than it lists (every run asks it again), beside ordinary ones."""
    def sources():
        return [x.Expanded({**ONE, '/Calendar': (MAIN, 5)}, calendar={'/Calendar': ((0, 1), (0, 1), (1,), (0, 1))}) for _ in range(2)]
    before, after = [await in_a_row(store, monkeypatch, worker_module, sources(), name) for name in ('de18e14b', 'this')]
    for old, new in zip(before, after, strict=True):
        added = [r for r in new['requests'] if x.TRACKED in r[0]]
        assert old['requests'] == [r for r in new['requests'] if r not in added] and [url.partition('?')[0] for url, _ in added] == [
            MAIN + '/M.Calendar/items' + x.TRACKED, MAIN + '/M.Calendar/items']
        for part in ('status', 'stored', 'stamp', 'api'):
            assert new[part] == old[part], part
        (folders, items), (folders2, items2) = old['census'], new['census']
        assert items2 == items and [f for f in folders2 if f['display_path'] != '/Calendar'] == [f for f in folders if f['display_path'] != '/Calendar']


async def test_a_gap_that_never_closes_ends_every_run_as_before(store, monkeypatch, worker_module):
    """PARTIAL with the folder and its numbers, the same requests on every run and nothing exported again."""
    def sources():
        return [x.Expanded({**ONE, '/Calendar': (MAIN, 5)}, calendar={'/Calendar': ((0, 1), (0, 1), (1,), (0, 1))}) for _ in range(5)]
    before, after = [await in_a_row(store, monkeypatch, worker_module, sources(), name) for name in ('a64217d6', 'this')]
    for old, new in zip(before, after, strict=True):
        for part in ('status', 'stored', 'stamp', 'api', 'result'):
            assert new[part] == old[part], part
        assert (new['status'], new['extra']['failure_reason']) == ('PARTIAL', old['extra']['failure_reason']) == ('PARTIAL', '1 folder count_shortfall (Calendar)')
        numbers = [[(c['path'], c['declared'], c['observed']) for c in run['kept']['failure_breakdown']['folder_checks']] for run in (old, new)]
        assert numbers == [[('Calendar', 5, 2)]] * 2
        assert old['requests'] == [r for r in new['requests'] if x.TRACKED not in r[0]] and len(new['requests']) == len(after[0]['requests'])
        assert not MARKS & new['extra'].keys() and 'archive_provider_gaps' not in new['extra']
    assert [run['result']['new_item_count'] for run in after][1:] == [0] * 4


async def test_the_comparison_sees_a_changed_build(store, monkeypatch, worker_module):
    """731bba0e keeps less of a 404 than de18e14b."""
    old, new = [await in_a_row(store, monkeypatch, worker_module, SHAPES['404'](), name) for name in ('731bba0e', 'de18e14b')]
    assert old != new and old[0]['requests'] == new[0]['requests']


BACK_AND_FORTH = ['731bba0e', 'this', 'this', '731bba0e', '731bba0e', 'this', 'de18e14b', 'de18e14b', 'this']


@pytest.mark.parametrize('user,reached,statuses', [('C', 10, ('PARTIAL', 'PARTIAL')), ('D', 13, ('PARTIAL', 'COMPLETED')), ('one mailbox', 11, ('COMPLETED', 'COMPLETED'))])
async def test_upgrade_rollback_and_back(store, monkeypatch, worker_module, user, reached, statuses):
    """731bba0e and de18e14b fail a run below 90 % of the best backup of 30 days. After a rollback they must not measure
    themselves against folders they cannot reach."""
    make = {'C': x.user_c, 'D': x.user_d, 'one mailbox': lambda: x.Expanded(ONE)}[user]
    for step, name in enumerate(BACK_AND_FORTH):
        source = make()
        run = await backup(store, monkeypatch, worker_module, source, name)
        expected = {'this': ('COMPLETED', source.items), '731bba0e': (statuses[0], reached), 'de18e14b': (statuses[1], reached)}[name]
        assert (run.status, len(run.stored)) == expected, step
        assert len(set(run.stored)) == len(run.stored)
        # The upgrade exports what the old build could not reach, and nothing is exported again by any later run.
        assert run.result['new_item_count'] == (reached if step == 0 else source.items - reached if step == 1 else 0), step


def with_calendar(inbox, **more):
    return x.Expanded({**ONE, '/Inbox': (MAIN, inbox), '/Calendar': (MAIN, 5), **more}, calendar={'/Calendar': ((0, 1), (0, 1), (1,), range(5))})


MARKS = {'archive_read_where_listed', 'archive_items_named_elsewhere', 'chat_carry_forward_failed'}


@pytest.mark.parametrize('elsewhere', [{}, {'/X': (x.AUX1, 1)}], ids=['one mailbox', 'two mailboxes'])
@pytest.mark.parametrize('inbox', [3, 60], ids=['more than a tenth', 'less than a tenth'])
async def test_items_only_this_build_finds_in_a_folder_do_not_fail_an_older_build_after_a_rollback(store, monkeypatch, worker_module, inbox, elsewhere):
    """An older build measures itself against this build's backup, unless it is marked. The mark also costs that build its
    baseline if it has none of its own, so it is written only where the older build would fail. a64217d6 knows the mark for
    archives over several mailboxes and accepts it."""
    marks = []
    order = ['731bba0e', 'this', 'this', '731bba0e', 'a64217d6', 'a64217d6', 'this', 'de18e14b', 'de18e14b', 'a64217d6', 'this']
    for step, name in enumerate(order):
        source = with_calendar(inbox, **elsewhere)
        run = await backup(store, monkeypatch, worker_module, source, name)
        found = source.items - (0 if name == 'this' else 3)
        assert (run.status, len(run.stored)) == ('COMPLETED' if name == 'this' else 'PARTIAL', found), (step, name, getattr(run, 'error', None))
        assert run.result['new_item_count'] == (found if step == 0 else 3 if step == 1 else 0), step
        if name == 'this':
            marks.append(MARKS & run.extra.keys())
    spread = {'archive_read_where_listed', 'chat_carry_forward_failed'} if elsewhere else set()
    assert marks == [{'archive_items_named_elsewhere', 'chat_carry_forward_failed'} if inbox == 3 else spread] * 4


def first_names_two_more(inbox, first=(0, 1, 8, 9)):
    """Archive 160 of the random ones, in small: two items leave the calendar between its first and its second listing."""
    source = x.calendar(first=first, second=(0, 1), delta=(0, 1))
    source.tree['/Inbox'] = (MAIN, inbox)
    return source


@pytest.mark.parametrize('inbox,status', [(33, 'COMPLETED'), (31, 'FAILED')], ids=['three of 38 deleted', 'five of 38 deleted'])
@pytest.mark.parametrize('name', ['a64217d6', 'this'])
async def test_items_only_the_first_listing_named_are_no_measure_for_the_next_run(store, monkeypatch, worker_module, name, inbox, status):
    first = await backup(store, monkeypatch, worker_module, first_names_two_more(36), name)
    assert (first.status, len(first.stored)) == ('PARTIAL', 40 if name == 'this' else 38)
    for _run in range(2):
        run = await backup(store, monkeypatch, worker_module, first_names_two_more(inbox, first=(0, 1)), name)
        assert run.status == status, getattr(run, 'error', None)


@pytest.mark.parametrize('elsewhere', [{}, {'/X': (x.AUX1, 1)}], ids=['one mailbox', 'two mailboxes'])
@pytest.mark.parametrize('later', ['times out', 'HTTP 500', 'names no more', 'the second listing names fewer', 'three of 18 are deleted'])
async def test_the_90_percent_check_ends_as_on_a64217d6(store, monkeypatch, worker_module, later, elsewhere):
    """The first backup holds 21 items, 3 of them named by the added question only. What it says later is no measure: neither is the
    archive smaller when it fails, nor whole because of what it names when items are really gone."""
    ends = {}
    for name in ('a64217d6', 'this'):
        for run in range(4):
            source = with_calendar(8, **elsewhere)
            if run and later == 'names no more':
                source.calendar = {'/Calendar': ((0, 1), (0, 1), (1,), (0, 1))}
            elif run and later == 'the second listing names fewer':
                source.calendar = {'/Calendar': ((0, 1), (0,), (1,), (0, 1))}
            elif run and later == 'three of 18 are deleted':
                source.tree['/Inbox'] = (MAIN, 5)
            elif run:
                source.fails = {x.CALENDAR + x.TRACKED: x.timeout if later == 'times out' else x.server_error}
            ends.setdefault(name, []).append(await backup(store, monkeypatch, worker_module, source, name))
        async with store.factory.begin() as db:     # the next build starts from nothing too
            await db.execute(text("UPDATE snapshots SET status='FAILED'"))
    old, new = [[run.status for run in ends[name]] for name in ('a64217d6', 'this')]
    if later == 'three of 18 are deleted':      # over several mailboxes a64217d6 has the gap as a reason; here is none left, and an archive that shrank without one is refused
        assert old[1:] == ['PARTIAL' if elsewhere else 'FAILED'] * 3 and new[1:] == ['FAILED'] * 3
        return
    assert new == ['COMPLETED', *old[1:]] and set(old[1:]) == {'PARTIAL'}, getattr(ends['this'][1], 'error', None)
    for a, b in zip(ends['a64217d6'][1:], ends['this'][1:]):
        assert set(a.stored) <= set(b.stored)


async def test_of_two_equal_measures_the_fuller_backup_is_the_source(store, monkeypatch, worker_module):
    """The run of a64217d6 in between lacks the 3 items of the added question: they are copied from the backup before it."""
    assert [(await backup(store, monkeypatch, worker_module, with_calendar(60), name)).result['new_item_count'] for name in ('this', 'a64217d6', 'this')] == [73, 0, 0]


async def test_only_stored_items_are_left_out_of_the_measure(store, monkeypatch, worker_module):
    source = x.calendar(tracked=(0, 1, 3, 4))
    source.refuses = {'i.Calendar.4': 'ErrorInternalServerError'}       # not in the backup, so not in its size either
    run = await backup(store, monkeypatch, worker_module, source, 'this')
    assert (len(run.stored), run.kept['items_left_out']) == (4, 1)


@pytest.mark.parametrize('other', ['/C', '/D'])         # its key sorts before the calendar's, and after it
async def test_an_item_that_another_folder_lists_stays_in_the_measure(store, monkeypatch, worker_module, other):
    source = x.calendar(first=(0, 1), second=(0, 1), delta=(1,), tracked=(0, 1, 3))
    source.tree[other] = (MAIN, 1)
    plain = source.items_of
    source.items_of = lambda key, path, listing=0: [{**item, 'id': 'i.Calendar.3'} for item in plain(key, path, listing)] if path == other else plain(key, path, listing)
    run = await backup(store, monkeypatch, worker_module, source, 'this')
    assert 'i.Calendar.3' in run.stored and 'items_left_out' not in run.kept


@pytest.mark.parametrize('name', ['731bba0e', 'a64217d6'])
async def test_an_older_build_measures_itself_against_that_backup_as_before(store, monkeypatch, worker_module, name):
    assert (await backup(store, monkeypatch, worker_module, first_names_two_more(36), 'this')).status == 'PARTIAL'
    run = await backup(store, monkeypatch, worker_module, first_names_two_more(36, first=(0, 1)), name)
    assert run.status != 'FAILED' and run.extra['archive_capture']['baseline_count'] == 40
    run = await backup(store, monkeypatch, worker_module, first_names_two_more(36, first=(0, 1)), 'this')     # and this one against theirs
    assert (run.status, run.extra['archive_capture']['baseline_count']) == ('COMPLETED', 38)


@pytest.mark.parametrize('order', [('731bba0e', 'this'), ('731bba0e', 'this', '731bba0e'), ('this', '731bba0e', 'this')], ids=' '.join)
async def test_builds_taking_turns_on_one_run_never_fail_it_or_hide_a_folder(store, monkeypatch, order):
    import asyncio
    import shared.archive_capture as this
    from test_archive_capture_postgres import capture

    async def turn(name, source, ledger):
        with nullcontext(SimpleNamespace(ArchiveCapture=this.ArchiveCapture, archive=runner.archive)) if name == 'this' else x.old_build(monkeypatch, name) as made:
            return await x.resume(store, source, ledger, made)
    source = x.user_c()
    await turn(order[0], source, await capture(store))
    for request in range(1, len(source.log) + 1, 4):
        source = x.user_c()
        ledger, plain = await capture(store), x.dies_at(source, request)
        with pytest.raises(asyncio.CancelledError):
            await turn(order[0], source, ledger)
        source._get = plain
        for name in order[1:]:
            summary = await turn(name, source, ledger)
        assert summary['scopes_pending'] == 0, request
        if order[-1] == 'this':
            assert summary['items_enumerated'] == source.items, request
