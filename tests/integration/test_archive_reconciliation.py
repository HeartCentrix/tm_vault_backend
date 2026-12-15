"""Archive coverage reconciliation uses received identities and stable counts."""
import asyncio
import pytest
from types import SimpleNamespace
from uuid import uuid4
from sqlalchemy import select
from test_chat_catalogue_postgres import store
from test_archive_capture_postgres import capture, BASE
from test_archive_runner_postgres import archive, settings
from shared import models

pytestmark = pytest.mark.integration

@pytest.mark.parametrize('mode', ['stable', 'drifting', 'unavailable'])
async def test_parent_count_refresh_requires_bounded_stable_metadata(store, mode):
    ledger = await capture(store)
    calls = []
    class Graph:
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            calls.append(url)
            if url == BASE + '/P':
                if mode == 'unavailable':
                    from shared.provider_read import ProviderReadError
                    raise ProviderReadError('metadata_denied', status=403)
                return {'id': 'P', 'childFolderCount': 3 if mode == 'drifting' and calls.count(url) > 1 else 1}
            if url == BASE:
                page = {'value': [{'id': 'P', 'childFolderCount': 2}]}
            elif url.endswith('/P/childFolders'):
                page = {'value': [{'id': 'C', 'childFolderCount': 0}]}
            else:
                page = {'value': []}
            await on_page(page, url)
    graph = Graph()
    conf = settings()
    conf.ARCHIVE_FOLDER_CONCURRENCY = 1
    walker = archive._DurableArchiveWalker(graph, ledger, conf, lambda: None)
    await walker.run()
    await ledger.repair(read_folder=graph._get)
    await walker.run()
    await ledger.verify_repair_counts(graph._get)
    async with store.factory() as db:
        scope = await db.scalar(select(models.ArchiveFolderWork).where(
            models.ArchiveFolderWork.snapshot_id == ledger.fence.snapshot_id,
            models.ArchiveFolderWork.folder_id == 'P', models.ArchiveFolderWork.phase == 'children'))
        assert scope.observed_count == 1
        assert scope.state == ('complete' if mode == 'stable' else 'unresolved')
    assert calls.count(BASE + '/P/childFolders') == 2
    assert calls.count(BASE + '/P') == (1 if mode == 'unavailable' else 2)
    # Restart/repeated repair may not reset the stored reconciliation allowance.
    await ledger.recover()
    before = len(calls)
    await ledger.repair(read_folder=graph._get)
    await walker.run()
    await ledger.verify_repair_counts(graph._get)
    assert len(calls) == before


async def test_crashes_cannot_exhaust_metadata_reads_then_certify_unverified_coverage(store):
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'P', 'childFolderCount': 0}]}, BASE)
    scope = await ledger.claim_scope()
    await ledger.page(scope, {'value': []}, scope['next_url'])
    async with store.factory.begin() as db:
        row = await db.get(models.ArchiveFolderWork, (ledger.fence.snapshot_id, ledger.generation, scope['scope_key']))
        row.restart_count = 1
        row.evidence = {**row.evidence, 'count_reconciliation': {'before_reads': 1, 'before_done': True,
            'refreshed_count': 0, 'refreshed_route': BASE, 'after_reads': 2}}
    async def forbidden_read(url):
        pytest.fail('crash recovery may not reset exhausted metadata read allowance')
    # Final gate itself must reject incomplete proof, even before verifier runs.
    assert (await ledger.summary())['folders_failed'] == 1
    await ledger.verify_repair_counts(forbidden_read)
    assert (await ledger.summary())['folders_failed'] == 1


async def test_count_metadata_context_qualifies_the_actual_auxiliary_relist(store):
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'P', 'childFolderCount': 0, 'totalItemCount': 1}]}, BASE)
    scope = await ledger.claim_scope()
    await ledger.page(scope, {'value': []}, scope['next_url'])
    context = 'https://graph.microsoft.com/beta/$metadata#admin/exchange/mailboxes/MBX:Aux/folders/$entity'
    aux = BASE.replace('Primary', 'Aux')
    async def metadata(url):
        assert url == BASE + '/P'
        return {'id': 'P', 'totalItemCount': 0, '@odata.context': context}
    await ledger._refresh_count(scope, metadata)
    await ledger.restart(scope)
    relist = await ledger.claim_scope()
    assert relist['scope_key'] == scope['scope_key']
    await ledger.page(relist, {'value': [], '@odata.context': context}, relist['next_url'])
    await ledger._refresh_count(relist, metadata, after=True)
    async with store.factory() as db:
        row = await db.get(models.ArchiveFolderWork, (ledger.fence.snapshot_id, ledger.generation, scope['scope_key']))
        proof = row.evidence['count_reconciliation']
        assert proof['refreshed_route'] == proof['final_route'] == aux
        assert proof['stable'] is True
        assert row.state == 'complete'

@pytest.mark.parametrize('final, kind', [(2, 'count_shortfall'), (3, 'count_changed_during_repair')])
async def test_stable_count_still_short_after_relist_is_a_shortfall_not_a_change(store, final, kind):
    # TM: folders whose count never moved but whose re-read stayed short were labelled
    # count_changed_during_repair. Both stay unresolved gaps; only the label differs.
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'P', 'childFolderCount': 0, 'totalItemCount': 2}]}, BASE)
    scope = await ledger.claim_scope()
    await ledger.page(scope, {'value': [{'id': 'i1', 'changeKey': 'a'}]}, scope['next_url'])
    reads = []
    async def metadata(url):
        reads.append(url)
        return {'id': 'P', 'totalItemCount': 2 if len(reads) == 1 else final}
    await ledger._refresh_count(scope, metadata)
    await ledger.restart(scope)
    relist = await ledger.claim_scope()
    await ledger.page(relist, {'value': [{'id': 'i1', 'changeKey': 'a'}]}, relist['next_url'])
    await ledger.verify_repair_counts(metadata)
    async with store.factory() as db:
        row = await db.get(models.ArchiveFolderWork, (ledger.fence.snapshot_id, ledger.generation, scope['scope_key']))
        assert (row.state, row.gap_kind) == ('unresolved', kind)
        assert row.evidence['count_reconciliation']['stable'] is False
    assert (await ledger.summary())['folders_failed'] == 1


async def test_auxiliary_child_membership_is_distinct_per_received_listing(store):
    ledger = await capture(store)
    aux = BASE.replace('Primary', 'Aux')
    context = 'https://graph.microsoft.com/beta/$metadata#admin/exchange/mailboxes/MBX:Aux/folders'
    class Graph:
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            if url in (BASE, aux):
                page = {'value': [{'id': 'P', 'childFolderCount': 1}]}
            elif url.endswith('/P/childFolders'):
                page = {'value': [{'id': 'C', 'childFolderCount': 0}, {'id': 'C', 'childFolderCount': 0}], '@odata.context': context}
            else:
                page = {'value': [], '@odata.context': context}
            await on_page(page, url)
    conf = settings()
    conf.ARCHIVE_FOLDER_CONCURRENCY = 1
    await archive._DurableArchiveWalker(Graph(), ledger, conf, lambda: None).run()
    async with store.factory() as db:
        scopes = list((await db.scalars(select(models.ArchiveFolderWork).where(
            models.ArchiveFolderWork.snapshot_id == ledger.fence.snapshot_id,
            models.ArchiveFolderWork.folder_id == 'P', models.ArchiveFolderWork.phase == 'children'))).all())
        assert len(scopes) == 2
        assert [scope.observed_count for scope in scopes] == [1, 1]
        assert all(scope.state == 'complete' for scope in scopes)
    assert (await ledger.summary())['folders_failed'] == 0
    async with store.factory.begin() as db:
        target = await db.scalar(select(models.ArchiveFolderWork).where(
            models.ArchiveFolderWork.snapshot_id == ledger.fence.snapshot_id,
            models.ArchiveFolderWork.folder_id == 'C', models.ArchiveFolderWork.phase == 'items'))
        target.state = 'excluded'
    assert (await ledger.summary())['folders_failed'] > 0


async def test_persistent_http_500_on_one_folder_ends_census_partial_not_deferred_forever(store):
    """upg-1: Archive — User 00007 sat IN_PROGRESS at 0 items for 3 h. The provider adapter turns a
    Microsoft HTTP 500 into a turn deferral, which escaped the walker's per-folder tolerance, so each
    turn re-read the same broken folder (TM: 4 archive folders answer 500 every run). It must fail that
    one folder; a sibling folder deferred by the same turn must not be failed with it."""
    import httpx
    from shared import provider_runtime as runtime
    from shared.provider_admission import ProviderRequestContext
    from shared.provider_http import AdmittedHttpClient

    class Limiter:
        async def cooldown(self, context, delay):
            pass
    context = ProviderRequestContext('tenant', 'app', 'exchange', 'mailbox:MBX')
    adapter = AdmittedHttpClient(None, SimpleNamespace(tenant_id='tenant', client_id='app'), limiter=Limiter())
    ledger = await capture(store)
    calls = []

    class Graph:
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            calls.append(url)
            async with runtime.provider_request_scope():
                if url == BASE:
                    page = {'value': [{'id': 'P', 'childFolderCount': 0, 'totalItemCount': 1},
                                      {'id': 'Q', 'childFolderCount': 0, 'totalItemCount': 0}]}
                elif url.endswith('/P/items'):
                    await asyncio.sleep(0)
                    response = httpx.Response(500, request=httpx.Request('GET', url))
                    await adapter._response(response, context, 'GET')
                else:
                    await asyncio.sleep(0.01)
                    page = {'value': []}
            await on_page(page, url)
    conf = settings()
    conf.ARCHIVE_FOLDER_CONCURRENCY = 2
    walker = archive._DurableArchiveWalker(Graph(), ledger, conf, lambda: None)
    finished = False
    for _turn in range(6):
        marker = runtime._EXECUTION.set(runtime.ProviderExecution(store.factory, SimpleNamespace(work_id=uuid4())))
        try:
            await ledger.recover()
            await walker.run()
            await ledger.repair()
            await walker.run()
            finished = True
            break
        except runtime.ProviderTurnDeferred:
            pass
        finally:
            runtime._EXECUTION.reset(marker)
    assert finished, f'archive census never left its broken folder: {calls.count(BASE + "/P/items")} reads'
    assert calls.count(BASE + '/P/items') <= 2
    async with store.factory() as db:
        rows = {(r.folder_id, r.phase): r for r in (await db.scalars(select(models.ArchiveFolderWork).where(
            models.ArchiveFolderWork.snapshot_id == ledger.fence.snapshot_id))).all()}
    assert rows[('P', 'items')].state == 'unresolved'
    assert rows[('P', 'items')].gap_kind == 'provider_server_error'
    assert rows[('P', 'items')].evidence['error']['status'] == 500
    assert rows[('Q', 'items')].state == 'complete'
    assert (await ledger.summary())['folders_failed'] == 1


async def test_reads_our_own_turn_cancelled_do_not_use_up_the_repair_retry(store):
    """fresh-1: each fair-checkpoint deferral cancels in-flight folder reads and the re-claim counted
    as an attempt (children folders re-claimed 16-25 times), so a folder that later really failed got
    no repair retry. An interrupted read is not a failed attempt."""
    from shared.provider_read import ProviderReadError
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'P', 'childFolderCount': 0, 'totalItemCount': 1}]}, BASE)
    for _ in range(3):
        assert (await ledger.claim_scope())['folder_id'] == 'P'
        await ledger.recover()  # our own checkpoint / lease loss cancelled the read
    scope = await ledger.claim_scope()
    await ledger.fail_scope(scope, ProviderReadError('provider_server_error', status=500))
    await ledger.repair()
    retried = await ledger.claim_scope()
    assert retried is not None and retried['scope_key'] == scope['scope_key']


@pytest.mark.parametrize('transient', ['connect', 'http503'])
async def test_transient_metadata_refresh_error_is_retried_before_giving_up(store, transient):
    import httpx
    from shared.provider_read import ProviderReadError
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {'value': [{'id': 'P', 'childFolderCount': 0, 'totalItemCount': 1}]}, BASE)
    scope = await ledger.claim_scope()
    await ledger.page(scope, {'value': []}, scope['next_url'])
    calls = []
    async def metadata(url):
        calls.append(url)
        if len(calls) == 1:
            if transient == 'connect':
                raise httpx.ConnectError('connection reset')
            raise ProviderReadError('provider_unavailable', status=503)
        return {'id': 'P', 'totalItemCount': 0}
    await ledger._refresh_count(scope, metadata)
    async with store.factory() as db:
        row = await db.get(models.ArchiveFolderWork, (ledger.fence.snapshot_id, ledger.generation, scope['scope_key']))
        proof = row.evidence['count_reconciliation']
    assert len(calls) == 2
    assert not proof.get('metadata_unavailable')
    assert proof['refreshed_count'] == 0


async def test_unavailable_metadata_alone_is_not_a_gap_when_the_reread_meets_the_declared_count(store):
    """A restarted listing that now returns every declared child meets the same proof as a first read.
    Unavailable metadata is no evidence of loss; a re-read that is still short stays unresolved."""
    from shared.provider_read import ProviderReadError
    ledger = await capture(store)
    reads = []
    class Graph:
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            if url == BASE + '/P':
                raise ProviderReadError('metadata_denied', status=501)
            if url == BASE:
                page = {'value': [{'id': 'P', 'childFolderCount': 2}]}
            elif url.endswith('/P/childFolders'):
                reads.append(url)
                kids = [{'id': 'C1', 'childFolderCount': 0}, {'id': 'C2', 'childFolderCount': 0}]
                page = {'value': kids[:1] if len(reads) == 1 else kids}
            else:
                page = {'value': []}
            await on_page(page, url)
    graph = Graph()
    conf = settings()
    conf.ARCHIVE_FOLDER_CONCURRENCY = 1
    walker = archive._DurableArchiveWalker(graph, ledger, conf, lambda: None)
    await walker.run()
    await ledger.repair(read_folder=graph._get)
    await walker.run()
    await ledger.verify_repair_counts(graph._get)
    async with store.factory() as db:
        scope = await db.scalar(select(models.ArchiveFolderWork).where(
            models.ArchiveFolderWork.snapshot_id == ledger.fence.snapshot_id,
            models.ArchiveFolderWork.folder_id == 'P', models.ArchiveFolderWork.phase == 'children'))
    assert scope.observed_count == 2
    assert (scope.state, scope.gap_kind) == ('complete', None)
    assert (await ledger.summary())['folders_failed'] == 0


@pytest.mark.parametrize('status,clears_after', [(502, None), (504, None), (502, 2)])
async def test_gateway_error_on_one_folder_is_retried_a_few_turns_then_fails_that_folder(store, status, clears_after):
    """A GET 502/504 with no Retry-After is deferred like a throttle with no cap: a folder that keeps
    answering it stalled the census forever, like the HTTP 500 bug. A few turns, then fail that folder."""
    import httpx
    from shared import provider_runtime as runtime
    from shared.provider_admission import ProviderRequestContext
    from shared.provider_http import AdmittedHttpClient

    class Limiter:
        async def cooldown(self, context, delay):
            pass
    context = ProviderRequestContext('tenant', 'app', 'exchange', 'mailbox:MBX')
    adapter = AdmittedHttpClient(None, SimpleNamespace(tenant_id='tenant', client_id='app'), limiter=Limiter())
    ledger = await capture(store)
    calls = []

    class Graph:
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            calls.append(url)
            async with runtime.provider_request_scope():
                if url == BASE:
                    page = {'value': [{'id': 'P', 'childFolderCount': 0, 'totalItemCount': 0},
                                      {'id': 'Q', 'childFolderCount': 0, 'totalItemCount': 0}]}
                elif url.endswith('/P/items') and (clears_after is None or calls.count(url) <= clears_after):
                    await asyncio.sleep(0)
                    response = httpx.Response(status, request=httpx.Request('GET', url))
                    await adapter._response(response, context, 'GET')
                else:
                    await asyncio.sleep(0.01)
                    page = {'value': []}
            await on_page(page, url)
    conf = settings()
    conf.ARCHIVE_FOLDER_CONCURRENCY = 2
    walker = archive._DurableArchiveWalker(Graph(), ledger, conf, lambda: None)
    finished = False
    for _turn in range(10):
        marker = runtime._EXECUTION.set(runtime.ProviderExecution(store.factory, SimpleNamespace(work_id=uuid4())))
        try:
            await ledger.recover()
            await walker.run()
            await ledger.repair()
            await walker.run()
            finished = True
            break
        except runtime.ProviderTurnDeferred:
            pass
        finally:
            runtime._EXECUTION.reset(marker)
    assert finished, f'archive census never left its {status} folder: {calls.count(BASE + "/P/items")} reads'
    async with store.factory() as db:
        rows = {(r.folder_id, r.phase): r for r in (await db.scalars(select(models.ArchiveFolderWork).where(
            models.ArchiveFolderWork.snapshot_id == ledger.fence.snapshot_id))).all()}
    assert rows[('Q', 'items')].state == 'complete'
    if clears_after:
        assert rows[('P', 'items')].state == 'complete'
        assert (await ledger.summary())['folders_failed'] == 0
    else:
        assert calls.count(BASE + '/P/items') <= 4  # 3 turns, then one repair read
        assert rows[('P', 'items')].state == 'unresolved'
        assert rows[('P', 'items')].gap_kind == 'provider_gateway_error'
        assert rows[('P', 'items')].evidence['error']['status'] == status
        assert (await ledger.summary())['folders_failed'] == 1


async def test_export_receipt_without_change_key_is_not_reported_as_a_source_change(monkeypatch):
    """fresh-1 c87c3f06: all 132,712 archive items failed 'source_changed' and the snapshot held 0 items.
    The simulator's exportItems omits changeKey (Graph returns it); every item failed the content-vs-census
    check under a label that read as a census/restart bug. Still a failure (unproven), named for what it is."""
    from shared.azure_storage import azure_storage_manager
    monkeypatch.setattr(azure_storage_manager, 'get_shard_for_resource', lambda *a: None)
    monkeypatch.setattr(azure_storage_manager, 'get_container_name', lambda *a: 'c')
    failed = []
    class Ledger:
        async def fail_items(self, ids, kind):
            failed.append((tuple(ids), kind))
    persist = archive._make_durable_persist(SimpleNamespace(id=uuid4()), SimpleNamespace(id=uuid4()),
        SimpleNamespace(id=uuid4()), Ledger(), settings())
    item = {'id': 'i1', 'changeKey': 'ck1'}
    assert await persist([(item, {'itemId': 'i1', 'data': 'YWJj'})]) == []
    assert await persist([(item, {'itemId': 'i1', 'changeKey': 'ck2', 'data': 'YWJj'})]) == []
    assert failed == [(('i1',), 'export_change_key_missing'), (('i1',), 'source_changed')]


@pytest.mark.parametrize("blocked", [False, True])
async def test_different_page_size_recovers_short_archive_without_certifying_a_404(store, blocked):
    from shared.provider_read import ProviderReadError
    ledger = await capture(store)
    reads = []

    class Graph:
        async def _get(self, url, params=None, on_activity=None, *, on_page=None):
            if url == BASE:
                page = {"value": [{"id": "p", "totalItemCount": 2, "childFolderCount": 0}]}
            elif url == BASE + "/p":
                if blocked:
                    raise ProviderReadError("metadata_missing", status=404)
                return {"id": "p", "totalItemCount": 2}
            else:
                assert url == BASE + "/p/items"
                reads.append(int(params["$top"]))
                page = {"value": [{"id": "one", "changeKey": "k"}]}
                if reads[-1] < reads[0] and not blocked:
                    page["value"].append({"id": "two", "changeKey": "b"})
            await on_page(page, url)

    graph = Graph()
    walker = archive._DurableArchiveWalker(graph, ledger, settings(), lambda: None)
    await walker.run()
    await ledger.repair(read_folder=graph._get)
    await walker.run()
    await ledger.verify_repair_counts(graph._get)
    summary = await ledger.summary()
    assert len(reads) == 2 and 0 < reads[1] < reads[0]
    if blocked:
        assert summary["folders_failed"] == summary["items_enumerated"] == 1
        assert summary["folder_failures"][0]["kind"] == "count_metadata_unavailable"
        assert summary["folder_failures"][0]["metadata_status"] == "404"
    else:
        assert summary["folders_failed"] == 0
        assert {r["external_id"] for r in await ledger.manifest_batch()} == {"one", "two"}
    assert not await ledger.repair(read_folder=graph._get)


async def test_single_repair_pass_includes_scope_101_and_stops(store):
    from sqlalchemy import update
    ledger = await capture(store)
    root = await ledger.claim_scope()
    await ledger.page(root, {"value": [{"id": str(i), "childFolderCount": 0} for i in range(101)]}, BASE)
    async with store.factory.begin() as db:
        folder = models.ArchiveFolderWork
        await db.execute(update(folder).where(folder.snapshot_id == ledger.fence.snapshot_id, folder.phase == "items")
                         .values(state="unresolved", gap_kind="transient", logical_attempts=1))
    assert await ledger.repair() == 101
    assert not await ledger.repair()
    assert (await ledger.summary(census_only=True))["scopes_pending"] == 101
