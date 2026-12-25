"""A rollback while the backup of an archive over several mailboxes is open. This build's worker read its folders and is
stopped; the older build finishes and publishes the run, with every item. Without the mark that keeps an older build from
measuring itself against such a backup, every later run of that build failed (rehearsal 2026-12-24, 731bba0e)."""
import asyncio

import pytest
from sqlalchemy import text

import test_archive_expanded_builds_postgres as builds
import test_archive_expanded_postgres as x
import test_archive_runner_postgres as runner
from test_archive_capture_postgres import capture
from test_archive_receipt_regressions import worker_module
from test_archive_runner_postgres import store

pytestmark = [pytest.mark.integration, pytest.mark.timeout(900)]
MARK = {'archive_read_where_listed', 'chat_carry_forward_failed'}


async def one_run(store, monkeypatch, worker_module, make, *turns):
    """One backup in ``turns`` of (build, where its worker is stopped: at its n-th request, at the first export, or never)."""
    parents = await runner.setup(store)

    async def same(_store):
        return parents

    async def stopped(*_args):
        raise asyncio.CancelledError
    with monkeypatch.context() as patch:
        patch.setattr(runner, 'setup', same)
        for name, stop in turns:
            source = make()
            with builds.build(patch, name):
                if stop is None:
                    return await x.finish(store, patch, worker_module, source)
                with patch.context() as here:
                    if stop == 'export':
                        here.setattr(runner.ArchiveCapture, 'commit_rows', stopped)
                    else:
                        x.dies_at(source, stop)
                    with pytest.raises(asyncio.CancelledError):
                        await runner.run(store, here, source)
    return parents[1]


@pytest.mark.parametrize('name', ['731bba0e', 'de18e14b'])
@pytest.mark.parametrize('begun_by', ['this', 'the old build'])
async def test_a_run_read_here_and_published_by_the_old_build_does_not_fail_that_builds_next_run(store, monkeypatch, worker_module, begun_by, name):
    first = [] if begun_by == 'this' else [(name, 12)]
    result, snapshot, _ = await one_run(store, monkeypatch, worker_module, x.user_c, *first, ('this', 'export'), (name, None))
    assert result['item_count'] == x.user_c().items
    assert len(await x.stored(store, snapshot)) == x.user_c().items
    for _again in range(2):
        after = await builds.backup(store, monkeypatch, worker_module, x.user_c(), name)
        assert after.status != 'FAILED', after.error
    after = await builds.backup(store, monkeypatch, worker_module, x.user_c(), 'this')      # and forward again: that run is the baseline
    assert (after.status, len(after.stored), after.result['new_item_count']) == ('COMPLETED', x.user_c().items, 0)


async def test_a_run_whose_second_mailbox_the_old_build_found_and_read_is_marked_too(store, monkeypatch, worker_module):
    """This build reads nothing in the second mailbox any more, only a folder of the main archive that the old build misses."""
    def make():
        return x.Expanded({'/Inbox': (x.MAIN, 1), '/P': (x.AUX1, 1), '/Quiet': (x.MAIN, 10)}, uncounted=('/Quiet',))
    result, snapshot, _ = await one_run(store, monkeypatch, worker_module, make, ('731bba0e', 'export'), ('this', 'export'), ('731bba0e', None))
    assert result['item_count'] == 12
    after = await builds.backup(store, monkeypatch, worker_module, make(), '731bba0e')
    assert after.status != 'FAILED' and len(after.stored) == 2, after.error


async def test_a_worker_stopped_at_any_request_of_the_walk_leaves_no_backup_the_old_build_fails_against(store, monkeypatch, worker_module):
    source = x.user_c()
    await x.finish(store, monkeypatch, worker_module, source)
    for stop in range(2, len(source.log) + 1, 7):
        async with store.factory.begin() as db:
            await db.execute(text("UPDATE snapshots SET status='FAILED'"))
        await one_run(store, monkeypatch, worker_module, x.user_c, ('this', stop), ('731bba0e', None))
        after = await builds.backup(store, monkeypatch, worker_module, x.user_c(), '731bba0e')
        assert after.status != 'FAILED', (stop, after.error)


@pytest.mark.parametrize('stop', [5, 'export'])
async def test_an_open_run_of_an_archive_in_one_mailbox_carries_no_mark(store, monkeypatch, worker_module, stop):
    snapshot = await one_run(store, monkeypatch, worker_module, lambda: x.Expanded(x.ONE), ('this', stop))
    async with store.factory() as db:
        extra = await db.scalar(text('SELECT extra_data FROM snapshots WHERE id=:s'), {'s': snapshot.id})
    assert extra['archive_capture'] and not MARK & extra.keys()


async def test_the_mark_can_be_written_at_any_time_and_for_more_than_one_reason(store):
    ledger = await capture(store)

    async def marked(*reasons):
        async with store.factory.begin() as db:
            await ledger.lock(db)
            for reason in reasons:
                await ledger.mark_not_for_older_builds(db, *reason)
        async with store.factory() as db:
            row = (await db.execute(text('SELECT extra_data, xmin::text AS version FROM snapshots WHERE id=:s'), {'s': ledger.fence.snapshot_id})).one()
        assert row.extra_data['archive_capture']['generation'] == str(ledger.generation)
        return {k for k, v in row.extra_data.items() if v is True}, row.version
    assert (await marked())[0] == set()
    assert (await marked((), ()))[0] == MARK
    both = await marked(('archive_recoverable',), ())
    assert both[0] == MARK | {'archive_recoverable'}
    assert await marked((), ('archive_recoverable',)) == both       # nothing is written twice
    beyond = await marked(('archive_items_named_elsewhere',))
    assert beyond[0] == both[0] - {'archive_read_where_listed'} | {'archive_items_named_elsewhere'}      # a64217d6 would accept it by that key
    assert await marked(()) == beyond


async def test_a_run_this_build_published_itself_does_not_fail_the_old_builds_next_run(store, monkeypatch, worker_module):
    await builds.backup(store, monkeypatch, worker_module, x.user_c(), 'this')
    assert (await builds.backup(store, monkeypatch, worker_module, x.user_c(), '731bba0e')).status == 'PARTIAL'


@pytest.mark.parametrize('name', ['731bba0e', 'de18e14b'])
@pytest.mark.parametrize('elsewhere', [{}, {'/X': (x.AUX1, 1)}], ids=['one mailbox', 'two mailboxes'])
async def test_a_run_with_items_only_this_build_finds_is_marked_before_it_can_be_taken_over(store, monkeypatch, worker_module, elsewhere, name):
    """More than a tenth of the archive is named only by the added question. The older build publishes the run with them."""
    def make():
        return builds.with_calendar(3, **elsewhere)
    result, snapshot, _ = await one_run(store, monkeypatch, worker_module, make, ('this', 'export'), (name, None))
    assert result['item_count'] == make().items
    for _again in range(2):
        after = await builds.backup(store, monkeypatch, worker_module, make(), name)
        assert after.status == 'PARTIAL' and len(after.stored) == make().items - 3, after.error


@pytest.mark.parametrize('elsewhere', [{}, {'/X': (x.AUX1, 1)}], ids=['one mailbox', 'two mailboxes'])
@pytest.mark.parametrize('inbox', [8, 4], ids=['nothing is deleted', 'four of 18 are deleted'])
async def test_forward_again_after_a64217d6_published_a_run_with_items_only_this_build_finds(store, monkeypatch, worker_module, elsewhere, inbox):
    """a64217d6 publishes the run that this build began, with the 3 items of the added question, and does not say how many they
    are. This build's next run is measured without them on both sides, also when the added question fails that day."""
    def make(size=8):
        return builds.with_calendar(size, **elsewhere)
    result, snapshot, _ = await one_run(store, monkeypatch, worker_module, make, ('this', 'export'), ('a64217d6', None))
    assert (snapshot.status.value, result['item_count']) == ('COMPLETED', make().items)
    fails = make(inbox)
    fails.fails = {x.CALENDAR + x.TRACKED: x.timeout}
    after = [await builds.backup(store, monkeypatch, worker_module, source, 'this') for source in (fails, make(inbox))]
    if inbox == 4:
        assert after[1].status == 'FAILED' and 'absolute coverage baseline' in after[1].error
        return
    assert [run.status for run in after] == ['PARTIAL', 'COMPLETED'], [getattr(run, 'error', None) for run in after]
    assert (len(after[1].stored), after[1].result['new_item_count']) == (make().items, 0)


@pytest.mark.parametrize('name', ['731bba0e', 'a64217d6'])
async def test_a_run_that_took_items_from_the_newest_backup_can_be_finished_by_an_older_build_and_back(store, monkeypatch, worker_module, name):
    """The archive holds less than its fullest backup, and one item that only the backup after it has."""
    def make(new):
        source = x.Expanded({**x.ONE, '/Inbox': (x.MAIN, 30)})
        gone = {'i.Inbox.0', 'i.Inbox.1', 'i.Inbox.2'} if new else set()
        source.tree['/Notes'] = (x.MAIN, 4 + new)
        plain = source.items_of
        source.items_of = lambda key, path, listing=0: [i for i in plain(key, path, listing) if i['id'] not in gone]
        entry = source.entry
        source.entry = lambda box, path: {**entry(box, path), **({'totalItemCount': 27} if path == '/Inbox' and new else {})}
        return source
    await builds.backup(store, monkeypatch, worker_module, make(0), 'this')
    held = await builds.backup(store, monkeypatch, worker_module, make(1), name)
    assert (held.status, held.result['new_item_count']) == ('COMPLETED', 1)
    result, snapshot, _ = await one_run(store, monkeypatch, worker_module, lambda: make(2), ('this', 'export'), (name, None))
    assert (snapshot.status.value, result['new_item_count'], result['files_failed']) == ('COMPLETED', 1, 0)      # Notes.4 was taken over, Notes.5 exported
    after = await builds.backup(store, monkeypatch, worker_module, make(2), 'this')
    assert (after.status, after.result['new_item_count']) == ('COMPLETED', 0)
    assert set(after.stored) == set(await x.stored(store, snapshot)) and len(after.stored) == make(0).items - 3 + 2
