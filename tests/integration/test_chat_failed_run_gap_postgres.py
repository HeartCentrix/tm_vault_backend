"""TM finding G: after a chat run fails once it has captured messages, the next restore
point lacked them (12,183 messages). The legacy writer advances each chat's shared drain
cursor as soon as the chat is read, whatever happens to the snapshot, and the next run's
carry-forward source is the last good snapshot, which never had those messages.

Fix: when any attempt since the last good snapshot is not a usable restore point, the next
run reads every chat from that good snapshot's start, not from the shared cursor, and every
chat writes its whole stored inventory into the new snapshot (no sparse skip), so messages the
failed run read are in it even when the chat's claim is lost or its re-read fails. A gap run that
settles PARTIAL without some chat's stored inventory (a failed write, a chat that died or never ran,
an unfinished shard) is not a usable restore point, so the run after it is a gap run too."""
import ast
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import text

from test_chat_catalogue_postgres import store
from shared import models
from shared.snapshot_item_writes import capture_chat_write_scope, chat_write_scope

pytestmark = pytest.mark.integration

import importlib.util
from pathlib import Path
_spec = importlib.util.spec_from_file_location('gap_worker_fixture', Path(__file__).parents[1] / 'workers/test_durable_copy_worker_handoff.py')
_fixture = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_fixture)
worker_module = _fixture.worker_module


async def snapshot(store, *, day=None, status, extra=None, at=None):
    scope = await store.new_scope()
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, scope.snapshot_id)
        snap.status = status
        snap.created_at = snap.started_at = at or datetime(2026, 11, day, 9, 0)
        snap.extra_data = {**(snap.extra_data or {}), **(extra or {})}
    return scope.snapshot_id


async def gap(store, monkeypatch, worker_module, current):
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'gap-check'
    return await worker._chat_resource_gap_since(store.resource, current)


async def test_clean_history_has_no_gap(store, monkeypatch, worker_module):
    await snapshot(store, day=1, status=models.SnapshotStatus.COMPLETED)
    current = await snapshot(store, day=2, status=models.SnapshotStatus.IN_PROGRESS)
    assert await gap(store, monkeypatch, worker_module, current) == (False, None)


@pytest.mark.parametrize('status,extra', [
    (models.SnapshotStatus.FAILED, None),
    (models.SnapshotStatus.IN_PROGRESS, None),            # TM: the failed run stayed IN_PROGRESS
    (models.SnapshotStatus.PARTIAL, {'copy_required_failed': True}),
    (models.SnapshotStatus.COMPLETED, {'cancelled_at': '2026-11-02T10:00:00Z'})])
async def test_unusable_attempt_after_last_good_snapshot_rewinds_to_its_start(store, monkeypatch, worker_module, status, extra):
    await snapshot(store, day=1, status=models.SnapshotStatus.COMPLETED)
    await snapshot(store, day=2, status=status, extra=extra)
    await snapshot(store, day=3, status=models.SnapshotStatus.SKIPPED, extra={'skipped_concurrent': True})
    current = await snapshot(store, day=4, status=models.SnapshotStatus.IN_PROGRESS)
    assert await gap(store, monkeypatch, worker_module, current) == (True, '2026-11-01T08:55:00.000Z')


async def test_failed_first_backup_reads_everything_again(store, monkeypatch, worker_module):
    await snapshot(store, day=1, status=models.SnapshotStatus.FAILED)
    current = await snapshot(store, day=2, status=models.SnapshotStatus.IN_PROGRESS)
    assert await gap(store, monkeypatch, worker_module, current) == (True, None)


async def test_failure_streak_longer_than_the_window_still_rewinds_to_the_last_good_start(store, monkeypatch, worker_module):
    """The check reads the newest 64 attempts; 70 failures since the good one take its fallback."""
    await snapshot(store, day=1, status=models.SnapshotStatus.COMPLETED)
    for n in range(70):
        await snapshot(store, status=models.SnapshotStatus.FAILED, at=datetime(2026, 11, 2, 9, 0) + timedelta(minutes=n))
    current = await snapshot(store, day=4, status=models.SnapshotStatus.IN_PROGRESS)
    assert await gap(store, monkeypatch, worker_module, current) == (True, '2026-11-01T08:55:00.000Z')


async def test_skipped_runs_after_a_good_one_are_no_gap_however_many(store, monkeypatch, worker_module):
    await snapshot(store, day=1, status=models.SnapshotStatus.COMPLETED)
    for n in range(70):
        await snapshot(store, at=datetime(2026, 11, 2, 9, 0) + timedelta(minutes=n),
                       **(dict(status=models.SnapshotStatus.SKIPPED) if n % 2 else
                          dict(status=models.SnapshotStatus.COMPLETED, extra={'skipped_concurrent': True})))
    current = await snapshot(store, day=4, status=models.SnapshotStatus.IN_PROGRESS)
    assert await gap(store, monkeypatch, worker_module, current) == (False, None)


def test_rewound_cursor(worker_module):
    rewind = worker_module._chat_rewound_cursor
    assert rewind('2026-11-03T00:00:00.000Z', False, None) == '2026-11-03T00:00:00.000Z'
    assert rewind('2026-11-03T00:00:00.000Z', True, '2026-11-01T08:55:00.000Z') == '2026-11-01T08:55:00.000Z'
    assert rewind('2026-10-01T00:00:00.000Z', True, '2026-11-01T08:55:00.000Z') == '2026-10-01T00:00:00.000Z'
    assert rewind('2026-11-03T00:00:00.000Z', True, None) is None
    assert rewind('https://graph.microsoft.com/delta', True, '2026-11-01T08:55:00.000Z') is None
    assert rewind(None, True, '2026-11-01T08:55:00.000Z') is None


# ── The restore point after a gap (legacy writer, real _drain_one_chat on PostgreSQL) ──
CHAT = '19:gap@thread.v2'


def _iso(at):
    return at.strftime('%Y-%m-%dT%H:%M:%S.000Z')


@pytest.fixture(scope='module')
def drain_code(worker_module):
    """The real per-chat closure and the two persist closures it calls, lifted out of the handler."""
    tree = ast.parse(Path(worker_module.__file__).read_text())
    fns = [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
           and n.name in {'_build_chat_pointer_rows', '_stream_persist_chat_items', '_drain_one_chat'}]
    for fn in fns:
        fn.body = [ast.Global(names=n.names) if isinstance(n, ast.Nonlocal) else n for n in fn.body]
    return compile(ast.fix_missing_locations(ast.Module(body=fns, type_ignores=[])), worker_module.__file__, 'exec')


class Graph:
    client_id = 'app'

    def __init__(self, messages=(), error=None):
        self.messages, self.error, self.filters = list(messages), error, []

    async def _iter_pages(self, url, params=None):
        self.filters.append((params or {}).get('$filter'))
        if self.error:
            raise self.error
        yield {'value': self.messages}


def message(mid, at):
    return {'id': mid, 'createdDateTime': _iso(at), 'lastModifiedDateTime': _iso(at), 'chatId': CHAT,
            'body': {'content': mid, 'contentType': 'text'}, 'from': {'user': {'id': 'u', 'displayName': 'U'}}}


async def after_earlier_run(store, earlier_status):
    """Last usable snapshot 2 days ago (m1). A run 2 h ago read m2 into the shared store and moved
    the shared cursor, then ended ``earlier_status``. Returns now."""
    now = datetime.utcnow().replace(microsecond=0)
    m1_at, m2_at = now - timedelta(days=3), now - timedelta(hours=2)
    await snapshot(store, at=now - timedelta(days=2), status=models.SnapshotStatus.COMPLETED)
    await snapshot(store, at=now - timedelta(hours=2), status=earlier_status)
    thread = uuid4()
    async with store.factory.begin() as db:
        for table, key in (('chat_threads', 'tenant_id, chat_id'), ('chat_thread_messages', 'chat_thread_id, message_external_id')):
            # What the migrations add on top of the ORM model.
            await db.execute(text(f'CREATE UNIQUE INDEX ON {table} ({key})'))
            await db.execute(text(f'ALTER TABLE {table} ALTER COLUMN id SET DEFAULT gen_random_uuid(), '
                                  'ALTER COLUMN created_at SET DEFAULT NOW()'))
        db.add(models.ChatThread(id=thread, tenant_id=store.tenant, chat_id=CHAT, drain_cursor=_iso(m2_at),
            last_updated_at=m2_at.replace(tzinfo=timezone.utc),
            last_drained_at=(now - timedelta(hours=1)).replace(tzinfo=timezone.utc)))
        await db.flush()
        for mid, at in (('m1', m1_at), ('m2', m2_at)):
            db.add(models.ChatThreadMessage(chat_thread_id=thread, message_external_id=mid, body_content=mid,
                created_date_time=at.replace(tzinfo=timezone.utc), content_size=1, content_hash=mid))
    return now


async def drain_chat(store, monkeypatch, worker_module, drain_code, *, chat_lu, graph, planned=(CHAT,), ok=0,
                     persisted=0, attachments=None):
    """Drain the chat in one USER_CHATS run of the legacy writer. ``planned`` lists the run's chats;
    ``ok`` / ``persisted`` stand for what the run's other chats already landed. Returns the namespace."""
    monkeypatch.setattr(worker_module, 'async_session_factory', store.factory)
    scope = await store.new_scope()
    worker = worker_module.BackupWorker.__new__(worker_module.BackupWorker)
    worker.worker_id = 'gap'
    gap, since = await worker._chat_resource_gap_since(store.resource, scope.snapshot_id)
    ns = dict(worker_module.__dict__)
    ns.update({
        'self': worker, 'settings': SimpleNamespace(CHAT_SPARSE_INCREMENTAL_ENABLED=True, CHAT_INCREMENTAL_FILTER_ENABLED=True),
        '_chat_has_prior_snap': await worker._chat_resource_has_completed_snapshot(store.resource),
        '_chat_gap': gap, '_chat_gap_since': since,
        'tenant': SimpleNamespace(id=store.tenant), 'snapshot': SimpleNamespace(id=scope.snapshot_id),
        'chat_meta': {CHAT: {'displayName': 'Gap chat', 'chatType': 'group', 'topic': 'Gap chat', 'memberNames': []}},
        'chat_last_updated_map': {CHAT: chat_lu}, 'chat_ids_to_drain': list(planned), 'graph_client': SimpleNamespace(GRAPH_URL='https://graph.invalid'),
        '_pick_chat_client': lambda cid: graph, '_shard_scope_fps': {}, 'per_chat_sem': asyncio.Semaphore(1),
        '_streaming_enabled': True, '_interleave_hc': False, '_interleave_att': False, '_hc_tasks': [], '_att_tasks': [],
        '_chat_fanout_cancelled': False, '_persisted_total': persisted, '_persisted_bytes': 0, 'new_failures': {},
        '_progress': {'chats_done': 0, 'msgs': 0}, '_chat_outcomes': {'ok': ok, 'failed': 0, 'suppressed': 0},
        '_chat_att_copy': {'failed': 0}, '_chat_gap_stored_only': {'n': 0}, 'cancel_check_every': 100, 'user_label': 'user', 'job_id': None,
        '_copy_chat_attachment_rows_to_snapshot': attachments or AsyncMock(return_value=0),
    })
    exec(drain_code, ns)
    with chat_write_scope(await capture_chat_write_scope(store.factory, scope.snapshot_id)):
        await ns['_drain_one_chat'](CHAT)
    return ns


async def back_up_chat(store, monkeypatch, worker_module, drain_code, *, chat_lu, graph):
    """One USER_CHATS run of the chat through the legacy writer; returns its snapshot's message ids."""
    ns = await drain_chat(store, monkeypatch, worker_module, drain_code, chat_lu=chat_lu, graph=graph)
    async with store.factory() as db:
        ids = set((await db.execute(text("SELECT external_id FROM snapshot_items WHERE snapshot_id = :s "
                                         "AND item_type = 'TEAMS_CHAT_MESSAGE'"), {'s': ns['snapshot'].id})).scalars())
    return ids, ns['_chat_outcomes'], ns['_chat_gap_since'], ns['_copy_chat_attachment_rows_to_snapshot'].await_count


async def test_retry_with_lost_claim_holds_what_the_failed_run_read(store, monkeypatch, worker_module, drain_code):
    # TM: auto-retry 5 min after the failure; the chat was read < 7 h ago with nothing new, so the claim is lost.
    now = await after_earlier_run(store, models.SnapshotStatus.FAILED)
    graph = Graph()
    ids, outcomes, _, attachment_copies = await back_up_chat(store, monkeypatch, worker_module, drain_code,
                                                             chat_lu=_iso(now - timedelta(hours=2)), graph=graph)
    assert graph.filters == []  # claim lost: Microsoft is not asked again
    assert ids == {'m1', 'm2'} and outcomes['ok'] == 1 and attachment_copies == 1


@pytest.mark.parametrize('fails', [False, True], ids=['re-read', 're-read-fails'])
async def test_retry_that_reads_the_chat_holds_everything_stored(store, monkeypatch, worker_module, drain_code, fails):
    now = await after_earlier_run(store, models.SnapshotStatus.FAILED)
    m3_at = now - timedelta(minutes=10)
    graph = Graph([message('m3', m3_at)], error=RuntimeError('graph down') if fails else None)
    ids, outcomes, since, attachment_copies = await back_up_chat(store, monkeypatch, worker_module, drain_code,
                                                                 chat_lu=_iso(m3_at), graph=graph)
    assert graph.filters == [f'lastModifiedDateTime gt {since}']  # still re-read from the last usable start
    assert ids == ({'m1', 'm2'} if fails else {'m1', 'm2', 'm3'})
    assert outcomes['failed' if fails else 'ok'] == 1 and attachment_copies == 1


@pytest.mark.parametrize('new_message', [False, True], ids=['unchanged', 'new-message'])
async def test_run_after_a_usable_one_stays_sparse(store, monkeypatch, worker_module, drain_code, new_message):
    now = await after_earlier_run(store, models.SnapshotStatus.COMPLETED)
    m3_at = now - timedelta(minutes=10)
    ids, outcomes, _, attachment_copies = await back_up_chat(store, monkeypatch, worker_module, drain_code,
        chat_lu=_iso(m3_at if new_message else now - timedelta(hours=2)), graph=Graph([message('m3', m3_at)]))
    assert ids == ({'m3'} if new_message else set()) and outcomes['ok'] == 1 and attachment_copies == 0


# ── A gap run that settles PARTIAL without every chat's stored inventory keeps the gap open ──
@pytest.fixture(scope='module')
def settle_code(worker_module):
    """The handler's real end-of-drain gate for chats (evaluate_drain_honesty through the
    PARTIAL stamp), lifted out as ``_settle_chat_run()`` returning the run's verdict."""
    tree = ast.parse(Path(worker_module.__file__).read_text())
    outer = next(n for n in ast.walk(tree) if isinstance(n, ast.AsyncFunctionDef) and n.name == '_backup_user_content_parallel')
    starts = lambda s: isinstance(s, ast.Assign) and ast.unparse(s.value).startswith('evaluate_drain_honesty(') and "unit='chat'" in ast.unparse(s.value)
    block = next(b for n in ast.walk(outer) for b in (getattr(n, 'body', None), getattr(n, 'orelse', None))
                 if isinstance(b, list) and any(starts(s) for s in b))
    first = next(i for i, s in enumerate(block) if starts(s))
    last = next(i for i, s in enumerate(block) if i > first and isinstance(s, ast.If)
                and ast.unparse(s.test) == '_chat_honesty_status is SnapshotStatus.PARTIAL')
    fn = ast.AsyncFunctionDef(name='_settle_chat_run', args=ast.arguments(posonlyargs=[], args=[], kwonlyargs=[], kw_defaults=[], defaults=[]),
                              body=block[first:last + 1] + [ast.parse('return _chat_honesty_status').body[0]], decorator_list=[])
    return compile(ast.fix_missing_locations(ast.Module(body=[fn], type_ignores=[])), worker_module.__file__, 'exec')


async def settle(store, settle_code, ns):
    """Run the gate, then settle the snapshot with its verdict (what both finalize sites do)."""
    exec(settle_code, ns)
    verdict = await ns['_settle_chat_run']()
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, ns['snapshot'].id)
        snap.status = models.SnapshotStatus(verdict.value) if verdict else models.SnapshotStatus.COMPLETED
    return snap.status


async def next_run_gap(store, monkeypatch, worker_module):
    return await gap(store, monkeypatch, worker_module, (await store.new_scope()).snapshot_id)


async def boom(*_args, **_kwargs):
    raise RuntimeError('statement timeout')


@pytest.mark.parametrize('miss', ['inventory-write-fails', 'attachment-copy-fails', 'chat-never-ran'])
async def test_gap_run_missing_a_stored_inventory_keeps_the_next_run_a_gap_run(store, monkeypatch, worker_module, drain_code,
                                                                                settle_code, miss):
    now = await after_earlier_run(store, models.SnapshotStatus.FAILED)
    kwargs = dict(chat_lu=_iso(now - timedelta(hours=2)), graph=Graph())  # claim lost: TM's auto-retry
    if miss == 'inventory-write-fails':  # the reviewer's probe: the re-read and then the store write fail
        monkeypatch.setattr(worker_module, '_persist_chat_snapshot_items', boom)
        kwargs = dict(chat_lu=_iso(now - timedelta(minutes=10)), graph=Graph(error=RuntimeError('graph down')),
                      planned=('other', CHAT), ok=1, persisted=5)  # another chat of the run landed
    elif miss == 'attachment-copy-fails':
        kwargs['attachments'] = AsyncMock(side_effect=RuntimeError('statement timeout'))
    else:  # the 12 h timeout (or a dead coroutine) cut the run short
        kwargs['planned'] = (CHAT, 'never-ran')
    ns = await drain_chat(store, monkeypatch, worker_module, drain_code, **kwargs)
    assert await settle(store, settle_code, ns) == models.SnapshotStatus.PARTIAL  # usable, by status alone
    assert await next_run_gap(store, monkeypatch, worker_module) == (True, ns['_chat_gap_since'])


async def test_gap_run_whose_only_loss_is_a_failed_reread_closes_the_gap(store, monkeypatch, worker_module, drain_code, settle_code):
    # The stored inventory landed; the next normal run reads the chat from its own cursor.
    now = await after_earlier_run(store, models.SnapshotStatus.FAILED)
    ns = await drain_chat(store, monkeypatch, worker_module, drain_code, chat_lu=_iso(now - timedelta(minutes=10)),
                          graph=Graph(error=RuntimeError('graph down')))
    assert await settle(store, settle_code, ns) == models.SnapshotStatus.PARTIAL
    assert await next_run_gap(store, monkeypatch, worker_module) == (False, None)


@pytest.mark.parametrize('after_unusable,shards,next_gap', [
    (True, ('COMPLETED', 'FAILED'), True),
    (True, ('COMPLETED', 'IN_PROGRESS'), True),     # settled by the stale sweep while a shard never finished
    (True, ('COMPLETED', 'COMPLETED'), False),
    (False, ('COMPLETED', 'FAILED'), False)])       # a normal run's failed shard does not reopen anything
async def test_partitioned_gap_run_is_usable_only_once_every_shard_completed(store, monkeypatch, worker_module,
                                                                              after_unusable, shards, next_gap):
    await snapshot(store, day=1, status=models.SnapshotStatus.COMPLETED)
    if after_unusable:
        await snapshot(store, day=2, status=models.SnapshotStatus.FAILED)
    run = await snapshot(store, day=3, status=models.SnapshotStatus.IN_PROGRESS)
    assert (await gap(store, monkeypatch, worker_module, run))[0] is after_unusable  # the run's own check
    async with store.factory.begin() as db:
        snap = await db.get(models.Snapshot, run)
        snap.status = models.SnapshotStatus.PARTIAL
        for i, status in enumerate(shards):
            db.add(models.SnapshotPartition(snapshot_id=run, tenant_id=store.tenant, resource_id=store.resource,
                                            job_id=snap.job_id, partition_type='CHATS', partition_index=i, status=status))
    later = await snapshot(store, day=4, status=models.SnapshotStatus.IN_PROGRESS)
    assert await gap(store, monkeypatch, worker_module, later) == (
        (True, '2026-11-01T08:55:00.000Z') if next_gap else (False, None))
