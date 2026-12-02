"""TM finding G: after a chat run fails once it has captured messages, the next restore
point lacked them (12,183 messages). The legacy writer advances each chat's shared drain
cursor as soon as the chat is read, whatever happens to the snapshot, and the next run's
carry-forward source is the last good snapshot, which never had those messages.

Fix: when any attempt since the last good snapshot is not a usable restore point, the next
run reads every chat from that good snapshot's start, not from the shared cursor, and every
chat writes its whole stored inventory into the new snapshot (no sparse skip), so messages the
failed run read are in it even when the chat's claim is lost or its re-read fails."""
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


async def back_up_chat(store, monkeypatch, worker_module, drain_code, *, chat_lu, graph):
    """One USER_CHATS run of the chat through the legacy writer; returns its snapshot's message ids."""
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
        'chat_last_updated_map': {CHAT: chat_lu}, 'chat_ids_to_drain': [CHAT], 'graph_client': SimpleNamespace(GRAPH_URL='https://graph.invalid'),
        '_pick_chat_client': lambda cid: graph, '_shard_scope_fps': {}, 'per_chat_sem': asyncio.Semaphore(1),
        '_streaming_enabled': True, '_interleave_hc': False, '_interleave_att': False, '_hc_tasks': [], '_att_tasks': [],
        '_chat_fanout_cancelled': False, '_persisted_total': 0, '_persisted_bytes': 0, 'new_failures': {},
        '_progress': {'chats_done': 0, 'msgs': 0}, '_chat_outcomes': {'ok': 0, 'failed': 0, 'suppressed': 0},
        '_chat_att_copy': {'failed': 0}, 'cancel_check_every': 100, 'user_label': 'user', 'job_id': None,
        '_copy_chat_attachment_rows_to_snapshot': AsyncMock(return_value=0),
    })
    exec(drain_code, ns)
    with chat_write_scope(await capture_chat_write_scope(store.factory, scope.snapshot_id)):
        await ns['_drain_one_chat'](CHAT)
    async with store.factory() as db:
        ids = set((await db.execute(text("SELECT external_id FROM snapshot_items WHERE snapshot_id = :s "
                                         "AND item_type = 'TEAMS_CHAT_MESSAGE'"), {'s': scope.snapshot_id})).scalars())
    return ids, ns['_chat_outcomes'], since, ns['_copy_chat_attachment_rows_to_snapshot'].await_count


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
