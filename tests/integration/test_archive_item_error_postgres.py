"""exportItems answers 200 with an ``error`` on one entry (shape and codes as read live, 2026-12-22): "later" is
asked again, a refusal keeps Microsoft's code, and the other items of the request never notice."""
import base64
from contextlib import asynccontextmanager
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, text, update

import test_chat_catalogue_postgres as _catalogue
from test_archive_capture_postgres import ArchiveCapture, content_row
from test_archive_runner_postgres import Source, archive, settings, setup
from shared import models, provider_error
from shared import provider_runtime as runtime
from shared.config import settings as config

store = _catalogue.store
pytestmark = pytest.mark.integration
BAD, TOTAL = 'f0-00000007', 45
SERVER_BUSY = {'code': 'ErrorServerBusy', 'message': 'The server cannot service this request right now.'}


@pytest.fixture
def backup(store, monkeypatch):
    """One archive run after another; ``answer(id, nth ask)`` is an entry's error, or None: exported."""
    monkeypatch.setenv('ARCHIVE_APP_LEASE', 'false')
    monkeypatch.setattr(config, 'GRAPH_THROTTLE_BACKOFF_SECONDS', [.05, .1])
    asked = []

    class Backup:
        async def begin(self):
            self.scope = await setup(store)
            asked.clear()

        async def turn(self, answer):
            resource, snapshot, tenant, fence = self.scope

            @asynccontextmanager
            async def export(graph, url, ids, **kwargs):
                asked.append(list(ids))
                errors = {i: answer(i, sum(i in chunk for chunk in asked)) for i in ids}
                for error in errors.values():
                    if isinstance(error, Exception):        # not of one item: the whole answer cannot be read
                        raise error
                yield {'value': [{'itemId': i, 'error': errors[i]} if errors[i] else
                                 {'itemId': i, 'changeKey': 'a', 'data': base64.b64encode(b'abc').decode()} for i in ids]}
            monkeypatch.setattr('shared.archive_provider.export_items_spooled', export)

            async def persist(pairs):
                ledger = ArchiveCapture(store.factory, fence)
                ledger.generation = UUID(snapshot.extra_data['archive_capture']['generation'])
                return await ledger.commit_rows([content_row(store, ledger, iid=item['id']) for item, _ in pairs])
            return await archive.run_archive_backup(Source(count=TOTAL), resource, snapshot, tenant, settings=settings(),
                archive_fence=fence, capture_factory=store.factory, persist_batch=persist)

        async def finish(self):
            async with store.factory.begin() as db:
                await db.execute(update(models.Snapshot).where(models.Snapshot.id == self.scope[1].id)
                                 .values(status=models.SnapshotStatus.PARTIAL, item_count=TOTAL - 1))

        async def row(self):
            async with store.factory() as db:
                return (await db.scalars(select(models.ArchiveItemWork).where(
                    models.ArchiveItemWork.snapshot_id == self.scope[1].id, models.ArchiveItemWork.external_id == BAD))).one()

        async def extra(self):
            async with store.factory() as db:
                return (await db.get(models.Snapshot, self.scope[1].id)).extra_data

        def asks(self):
            return [len(chunk) for chunk in asked if BAD in chunk]

        def others(self):
            return sorted(i for chunk in asked for i in chunk if i != BAD)
    return Backup()


def only(error, until=10 ** 9):
    return lambda item, nth: error if item == BAD and nth <= until else None


ALL_OTHERS = sorted(f'f0-{n:08}' for n in range(TOTAL) if f'f0-{n:08}' != BAD)


async def test_a_busy_item_is_asked_again_and_its_batch_mates_only_once(backup):
    await backup.begin()
    result = await backup.turn(only(SERVER_BUSY, until=3))
    assert (result['item_count'], result['files_failed']) == (TOTAL, 0)
    assert backup.asks()[1:] == [1, 1, 1] and backup.others() == ALL_OTHERS
    row = await backup.row()
    assert (row.state, row.gap_kind) == ('stored', None)
    assert 'archive_folder_diagnostics' not in await backup.extra()


async def test_a_busy_item_is_given_up_only_past_the_wait_cap_with_its_code(backup, monkeypatch):
    monkeypatch.setattr(config, 'GRAPH_MAX_CUMULATIVE_WAIT_SECONDS', .36)
    await backup.begin()
    result = await backup.turn(only(SERVER_BUSY))
    assert (result['item_count'], result['files_failed']) == (TOTAL - 1, 1)
    assert len(backup.asks()) == 5                      # waits .05 + .1 + .1 + .1, the next would pass .36
    row = await backup.row()
    assert (row.state, row.gap_kind) == ('failed', 'export_item_error:ErrorServerBusy')
    assert row.receipt['error']['waited_s'] == pytest.approx(.35)


@pytest.mark.parametrize('error, kind, code, inner', [
    ({'code': 'ItemNotFound', 'message': 'The specified object was not found in the store.'}, 'ItemNotFound', 'ItemNotFound', None),
    ({'code': 'Microsoft.M365.Core.IdSerialization.InvalidIdMalformedException', 'message': 'Format'},
     'InvalidIdMalformedException', 'Microsoft.M365.Core.IdSerialization.InvalidIdMalformedException', None),
    ({'code': 'SomethingNew', 'message': 'secret subject', 'innerError': {'code': 'why'}}, 'SomethingNew', 'SomethingNew', 'why'),
    ({'message': 'secret subject'}, 'unknown', None, None),
])
async def test_a_refused_item_fails_at_once_and_keeps_microsofts_code(backup, error, kind, code, inner):
    await backup.begin()
    result = await backup.turn(only(error))
    assert (result['item_count'], result['files_failed']) == (TOTAL - 1, 1)
    assert len(backup.asks()) == 1 and backup.others() == ALL_OTHERS
    extra, tokens = await backup.extra(), backup.scope[1].delta_tokens_json
    kind, [noted] = 'export_item_error:' + kind, [r['id'] for r in provider_error.noted(backup.scope[1].id)]
    assert [(g['kind'], g['count']) for g in tokens['failure_breakdown']['items']] == [(kind, 1)]
    assert tokens['failure_reason'].startswith('1 item ' + kind)
    assert extra['archive_folder_diagnostics'] == {'folders': [], 'total': 0, 'items': [
        {'kind': kind, 'code': code, 'inner_code': inner, 'items': 1, 'waited_s': 0, 'providerError': noted}]}
    assert 'secret subject' not in str((extra, tokens, (await backup.row()).receipt))


async def test_in_a_provider_turn_a_busy_item_hands_the_slot_back_and_the_next_turn_asks_it_alone(store, backup, monkeypatch):
    monkeypatch.setattr(config, 'GRAPH_THROTTLE_BACKOFF_SECONDS', [2])      # longer than the rest of the export takes
    await backup.begin()
    execution = runtime.ProviderExecution(store.factory, SimpleNamespace(work_id=uuid4()))
    marker = runtime._EXECUTION.set(execution)
    try:
        with pytest.raises(runtime.ProviderTurnDeferred) as handed_back:
            await backup.turn(only(SERVER_BUSY))
    finally:
        await runtime._join_provider_tasks(execution)
        runtime._EXECUTION.reset(marker)
    assert handed_back.value.error.stage == 'archive_item_busy'
    assert (await backup.row()).state == 'export_busy' and backup.others() == ALL_OTHERS
    result = await backup.turn(only(None))
    assert (result['item_count'], result['files_failed']) == (TOTAL, 0)
    assert backup.asks()[1:] == [1] and backup.others() == ALL_OTHERS


async def as_the_older_build_left_it(store, backup):
    async with store.factory.begin() as db:
        await db.execute(text("UPDATE archive_item_work SET gap_kind='export_item_error', receipt='{}' "
                              "WHERE snapshot_id=:s AND external_id=:i"), {'s': backup.scope[1].id, 'i': BAD})


async def test_an_item_an_older_build_failed_is_asked_again_when_its_run_resumes(store, backup):
    await backup.begin()
    await backup.turn(only({'code': 'ItemNotFound'}))
    await as_the_older_build_left_it(store, backup)
    result = await backup.turn(only(None))
    assert (result['item_count'], result['files_failed']) == (TOTAL, 0)
    assert backup.asks()[1:] == [1] and backup.others() == ALL_OTHERS


async def test_a_failed_item_is_asked_again_alone_by_the_next_run(store, backup):
    """Always so (a failed item has no stored row to carry): what an older build left failed needs no repair."""
    await backup.begin()
    await backup.turn(only({'code': 'ItemNotFound'}))
    await as_the_older_build_left_it(store, backup)
    await backup.finish()
    await backup.begin()
    result = await backup.turn(only(None))
    assert (result['item_count'], result['files_failed'], result['new_item_count']) == (TOTAL, 0, 1)
    assert backup.asks() == [1] and backup.others() == []


async def test_a_refused_item_keeps_the_whole_error_and_a_busy_one_is_classified(backup):
    await backup.begin()
    await backup.turn(only({'code': 'SomethingNew', 'message': 'why', 'innerError': {'code': 'deeper', 'request-id': 'r-1'}}))
    [record] = provider_error.noted(backup.scope[1].id)
    assert (record['site'], record['code'], record['message']) == ('archive_export_item', 'SomethingNew', 'why')
    assert record['inner'] == [{'code': 'deeper', 'request-id': 'r-1'}]
    assert record['request']['route'].endswith('/exportItems') and record['resource']['item'] == BAD
    [listed] = (await backup.extra())['archive_folder_diagnostics']['items']
    [gap] = backup.scope[1].delta_tokens_json['failure_breakdown']['items']
    held = (await backup.row()).receipt['error']
    assert {listed['providerError'], gap['providerError'], held['providerError']} == {record['id']}
    await backup.begin()
    await backup.turn(only(SERVER_BUSY, until=1))
    assert not provider_error.noted(backup.scope[1].id)


def unreadable():
    from shared.archive_provider import BrokenExport
    return BrokenExport('archive_export_invalid_base64')


async def test_an_answer_that_broke_off_once_costs_no_item(backup):
    """Real Microsoft, 2026-12-26: one unreadable answer failed its 10 items, and the next run got all of them."""
    await backup.begin()
    result = await backup.turn(only(unreadable(), until=1))
    assert (result['item_count'], result['files_failed']) == (TOTAL, 0)
    assert backup.asks() == [20, 10]
    assert 'archive_folder_diagnostics' not in await backup.extra()


async def test_an_item_whose_answer_always_breaks_off_is_failed_alone_after_two_more_rounds(backup):
    await backup.begin()
    result = await backup.turn(only(unreadable()))
    assert (result['item_count'], result['files_failed']) == (TOTAL - 1, 1)
    assert backup.asks() == [20, 10, 5, 3, 1, 1, 1] or backup.asks() == [20, 10, 5, 2, 1, 1, 1]
    row = await backup.row()
    assert (row.state, row.gap_kind) == ('failed', 'archive_export_invalid_base64')
    [record] = provider_error.noted(backup.scope[1].id)
    assert row.receipt == {'providerError': record['id']}
    # the next run asks for it again, alone
    await backup.finish()
    await backup.begin()
    result = await backup.turn(only(None))
    assert (result['item_count'], result['files_failed']) == (TOTAL, 0) and backup.asks() == [1]
