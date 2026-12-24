"""The database goes away while a job is taken in, as in a restart. A message was given two tries, both over within
milliseconds, and then went to the dead letters; their reader could not write it down either and dropped it. The rest
of the job had no message and no row: nothing worked on it any more (rollout rehearsal 2026-12-24, F14)."""
import ast
import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from asyncpg.exceptions import InterfaceError
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from shared import models
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_provider_work_postgres import worker_module  # noqa: F401  (fixture)

pytestmark = pytest.mark.integration


class Gate:
    """The way to the real database. Down: open connections are cut and new ones refused, as in a restart."""

    def __init__(self, host, port):
        self.target, self.server, self.port, self.pipes = (host, port), None, None, set()

    async def _serve(self, reader, writer):
        to_reader, to_writer = await asyncio.open_connection(*self.target)

        async def pipe(source, sink):
            try:
                while data := await source.read(65536):
                    sink.write(data)
                    await sink.drain()
            except OSError:
                pass
            finally:
                sink.close()
        self.pipes |= {writer, to_writer}
        await asyncio.gather(pipe(reader, to_writer), pipe(to_reader, writer))

    async def up(self):
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", self.port or 0)
        self.port = self.server.sockets[0].getsockname()[1]

    def down(self):
        self.server.close()
        for sink in self.pipes:
            sink.transport.abort()
        self.pipes = set()


@pytest.fixture
async def gated(store):
    """``store`` reached through the gate."""
    async with store.factory() as db:
        url = make_url(str(db.bind.url.render_as_string(hide_password=False)))
        schema = await db.scalar(text("SELECT current_schema()"))
    gate = Gate(url.host, url.port or 5432)
    await gate.up()
    engine = create_async_engine(url.set(host="127.0.0.1", port=gate.port), connect_args={
        "server_settings": {"search_path": schema}, "statement_cache_size": 0})
    yield SimpleNamespace(gate=gate, factory=async_sessionmaker(engine, expire_on_commit=False))
    await engine.dispose()
    gate.down()


class Broker:
    """One queue. A rejected message comes back marked as redelivered, or goes to the dead letters."""

    def __init__(self, *bodies):
        self.waiting, self.dead, self.acked, self.is_closed = [(b, False) for b in bodies], [], [], False
        self.connection = self

    async def channel(self):
        return self

    async def set_qos(self, prefetch_count):
        pass

    async def get_queue(self, name):
        return self

    async def close(self):
        pass

    @asynccontextmanager
    async def iterator(self):
        async def messages():
            idle = 0
            while idle < 20:
                if not self.waiting:
                    idle += not self.held
                    await asyncio.sleep(0.05)
                    continue
                idle, (body, again) = 0, self.waiting.pop(0)
                self.held += 1
                yield self.message(body, again)
        self.held = 0
        yield messages()

    def message(self, body, again):
        async def ack():
            self.held -= 1
            self.acked.append(body)

        async def reject(requeue):
            self.held -= 1
            (self.waiting.append((body, True)) if requeue else self.dead.append(body))
        return SimpleNamespace(body=json.dumps(body).encode(), headers={}, redelivered=again, message_id=None,
                               ack=ack, reject=reject)


async def bulk_job(store, members):
    job, rids = uuid4(), [uuid4() for _ in range(members)]
    async with store.factory.begin() as db:
        for rid in rids:
            db.add(models.Resource(id=rid, tenant_id=store.tenant, type=models.ResourceType.USER_CHATS, external_id=str(rid),
                                   display_name="Chats", extra_data={}))
        db.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=store.tenant, status=models.JobStatus.QUEUED,
                          batch_resource_ids=rids))
    return job, rids


def make_worker(module, monkeypatch, factory, broker, backend):
    from shared.storage.router import router
    monkeypatch.setattr(router, "active_backend_id", lambda: str(backend))
    monkeypatch.setenv("PROVIDER_WORK_ENABLED", "true")
    monkeypatch.setattr(module, "async_session_factory", factory)
    monkeypatch.setattr(module, "message_bus", broker)
    worker = module.BackupWorker.__new__(module.BackupWorker)
    worker.worker_id, worker._heartbeat = "outage", SimpleNamespace(worker_uuid=uuid4())
    return worker


@pytest.mark.parametrize("goes_down", ["after the snapshot of the 4th resource", "before the 4th resource"])
async def test_a_job_is_taken_in_whole_although_the_database_restarts(store, gated, monkeypatch, worker_module, goes_down):
    job, rids = await bulk_job(store, 10)
    broker = Broker({"jobId": str(job), "resourceIds": [str(r) for r in rids]})
    worker = make_worker(worker_module, monkeypatch, gated.factory, broker, store.backend)
    create, seen = worker.create_snapshot, []

    async def create_snapshot(resource, *args, **kwargs):
        seen.append(resource.id)
        if len(seen) == 4 and goes_down.startswith("before"):
            restart()
        snapshot = await create(resource, *args, **kwargs)
        if len(seen) == 4 and goes_down.startswith("after"):
            restart()
        return snapshot

    def restart():
        gated.gate.down()
        asyncio.get_running_loop().call_later(5, lambda: asyncio.ensure_future(gated.gate.up()))
    worker.create_snapshot = create_snapshot
    monkeypatch.setattr(worker_module.settings, "MAX_RETRIES", 1)       # away for longer than the retries last
    await asyncio.wait_for(worker.consume_queue("backup.urgent", 4), 60)
    async with store.factory() as db:
        work = list(await db.scalars(select(models.ProviderWork.resource_id).where(models.ProviderWork.job_id == job)))
        snapshots = list(await db.scalars(select(models.Snapshot.resource_id).where(models.Snapshot.job_id == job)))
    assert sorted(work) == sorted(rids) and sorted(snapshots) == sorted(rids)      # each once
    assert broker.dead == [] and len(broker.acked) == 1


async def read_only(store):
    """The same database, as it answers during a switch-over: it reads, but refuses every write."""
    async with store.factory() as db:
        url, schema = db.bind.url, await db.scalar(text("SELECT current_schema()"))
    return create_async_engine(url, connect_args={"statement_cache_size": 0, "server_settings": {
        "search_path": schema, "default_transaction_read_only": "on"}})


async def test_a_job_waits_while_the_database_only_reads(store, monkeypatch, worker_module):
    """A database that is being switched over answers a question and refuses the write: both deliveries were used up."""
    job, rids = await bulk_job(store, 3)
    engine = await read_only(store)
    factories = {True: async_sessionmaker(engine, expire_on_commit=False), False: store.factory}
    switching = True

    class Factory:
        __call__ = lambda self: factories[switching]()
        begin = lambda self: factories[switching].begin()
    broker = Broker({"jobId": str(job), "resourceIds": [str(r) for r in rids]})
    worker = make_worker(worker_module, monkeypatch, Factory(), broker, store.backend)
    monkeypatch.setattr(worker_module.settings, "MAX_RETRIES", 1)       # it lasts longer than the retries

    async def done():
        nonlocal switching
        await asyncio.sleep(5)
        switching = False
    after = asyncio.create_task(done())
    await asyncio.wait_for(worker.consume_queue("backup.urgent", 4), 60)
    await after
    await engine.dispose()
    async with store.factory() as db:
        work = list(await db.scalars(select(models.ProviderWork.resource_id).where(models.ProviderWork.job_id == job)))
    assert sorted(work) == sorted(rids) and broker.dead == [] and len(broker.acked) == 1


@pytest.mark.parametrize("error,sqlstate", [
    ("a pooler without a server", "08006"), ("read-only", "25006"), ("disk full", "53100"), ("too many connections", "53300"),
    ("table locked by a migration", "55P03"), ("stopped by an operator", "57P01"), ("stopped by a crash", "57P02")])
async def test_an_answer_that_passes_does_not_use_up_the_message(store, monkeypatch, worker_module, error, sqlstate):
    from sqlalchemy.exc import DBAPIError
    job, rids = await bulk_job(store, 1)
    broker = Broker({"jobId": str(job), "resourceIds": [str(r) for r in rids]})
    worker = make_worker(worker_module, monkeypatch, store.factory, broker, store.backend)
    real, tries = worker._enqueue_provider_message, []

    async def refused(message):
        tries.append(1)
        if len(tries) < 3:
            raise DBAPIError("INSERT", {}, type("Refused", (Exception,), {"sqlstate": sqlstate})(error))
        return await real(message)
    worker._enqueue_provider_message = refused
    await asyncio.wait_for(worker.consume_queue("backup.urgent", 4), 60)
    assert broker.dead == [] and len(broker.acked) == 1 and len(tries) == 3


async def test_a_fault_of_the_message_itself_is_not_repeated_in_place(store, monkeypatch, worker_module):
    broker = Broker({"jobId": str(uuid4()), "resourceIds": [str(uuid4())]})
    worker = make_worker(worker_module, monkeypatch, store.factory, broker, store.backend)
    tries = []

    async def fails(message):
        tries.append(1)
        raise ValueError("the message is wrong")
    worker._enqueue_provider_message = fails
    await asyncio.wait_for(worker.consume_queue("backup.urgent", 4), 60)
    assert len(broker.dead) == 1 and len(tries) == 2        # once per delivery, as before


async def test_a_message_that_fails_with_the_database_up_still_ends_with_the_dead_letters(store, monkeypatch, worker_module):
    broker = Broker({"jobId": str(uuid4()), "resourceIds": [str(uuid4())]})
    worker = make_worker(worker_module, monkeypatch, store.factory, broker, store.backend)
    tries = []

    async def fails(message):
        tries.append(1)
        raise InterfaceError("connection is closed")
    worker._enqueue_provider_message = fails
    monkeypatch.setattr(worker_module.settings, "MAX_RETRIES", 1)
    await asyncio.wait_for(worker.consume_queue("backup.urgent", 4), 60)
    assert len(broker.dead) == 1 and broker.acked == [] and len(tries) == 4


@pytest.mark.parametrize("state", ["away", "only reads"])
async def test_a_dead_letter_waits_for_the_database_and_is_written_down(store, gated, monkeypatch, state):
    """The scheduler's reader of the dead letters (importing that module starts its runtime)."""
    from typing import List, Optional
    tree = ast.parse((Path(__file__).resolve().parents[2] / "services/backup-scheduler/main.py").read_text())
    node = next(n for n in tree.body if getattr(n, "name", None) == "consume_backup_dlq")
    body = {"jobId": str(uuid4()), "tenantId": str(store.tenant), "type": "FULL"}
    broker, naps = Broker(body), []
    engine = await read_only(store)
    half = async_sessionmaker(engine, expire_on_commit=False)

    async def nap(seconds):
        """The reader's own waits; the database is back after the first."""
        if seconds >= 1:
            naps.append(seconds)
            if state == "away":
                await gated.gate.up()
        await asyncio.sleep(0.01)
    scope = {"asyncio": SimpleNamespace(sleep=nap, gather=asyncio.gather), "json": json, "uuid": __import__("uuid"),
             "Optional": Optional, "List": List, "async_session_factory": lambda: (half if state == "only reads" and not naps else gated.factory)(), "message_bus": SimpleNamespace(channel=broker),
             "backup_dlq_queue_names": lambda: ["backup.urgent.dlq"]}
    exec(compile(ast.Module(body=[node], type_ignores=[]), "backup-scheduler", "exec"), scope)
    if state == "away":
        gated.gate.down()
    await asyncio.wait_for(scope["consume_backup_dlq"](), 60)
    await engine.dispose()
    async with store.factory() as db:
        alerts = list(await db.scalars(select(models.Alert.details)))
    assert [a["job_id"] for a in alerts] == [body["jobId"]] and len(broker.acked) == 1
