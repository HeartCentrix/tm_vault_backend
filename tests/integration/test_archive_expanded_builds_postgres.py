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


@pytest.mark.parametrize('shape', SHAPES)
async def test_an_archive_in_one_mailbox_is_read_exactly_as_before(store, monkeypatch, worker_module, shape):
    before, after = [await in_a_row(store, monkeypatch, worker_module, SHAPES[shape](), name) for name in ('de18e14b', 'this')]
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
    for old, new in zip(before, after, strict=True):
        assert old['requests']
        for part in old.keys() | new.keys():
            assert new.get(part) == old.get(part), part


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
