"""scripts/tm_findings runs as plain psql files on Taylor Morrison's database. Finding G: a failed
chat run captured messages that the chat set's latest good restore point lacks; the repair copies
those pointer rows into it (no Graph call, no cursor change). The preflight and the G count must
also run on TM's production schema (alembic 0006, tests/fixtures/tm_0006_bootstrap_schema.sql)."""
import importlib.util
import os
import shutil
import sys
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from shared import models
from shared.chat_presentation import list_chat_presentations
from shared.models import Base

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts/tm_findings"
FIXTURE = ROOT / "tests/fixtures/tm_0006_bootstrap_schema.sql"


def _url():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url or not shutil.which("psql"):
        pytest.skip("requires psql and an explicitly disposable PostgreSQL database")
    return make_url(url)


def psql(dsn, script, *, schema=None, commit=False, **variables):
    sql = (SCRIPTS / script).read_text()
    if commit:  # what the operator does: change the last line to COMMIT
        assert sql.rstrip().endswith("ROLLBACK;")
        sql = sql.rstrip()[:-len("ROLLBACK;")] + "COMMIT;\n"
    args = ["psql", dsn, "-X", "-q", "-A", "-F", "|", "-f", "-"]
    for name, value in variables.items():
        args += ["-v", f"{name}={value}"]
    env = {**os.environ, **({"PGOPTIONS": f"-c search_path={schema}"} if schema else {})}
    return subprocess.run(args, input=sql, capture_output=True, text=True, env=env, timeout=300)


def table(result, first_column):
    """The result set whose header starts with ``first_column``, as dicts."""
    assert result.returncode == 0, result.stdout + result.stderr
    lines = result.stdout.splitlines()
    start = next(i for i, line in enumerate(lines) if line.split("|")[0] == first_column)
    header = lines[start].split("|")
    out = []
    for line in lines[start + 1:]:
        if line.startswith("("):
            return out
        out.append(dict(zip(header, line.split("|"))))
    return out


@pytest_asyncio.fixture
async def db():
    url = _url()
    schema = "tm_findings_" + uuid4().hex[:12]
    engine = create_async_engine(url, poolclass=NullPool, connect_args={
        "server_settings": {"search_path": schema}, "statement_cache_size": 0})
    async with engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        await conn.run_sync(Base.metadata.create_all)
        await conn.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS uq_snapshot_items_snap_ext_type "
                                "ON snapshot_items(snapshot_id, external_id, item_type)"))
    try:
        yield SimpleNamespace(factory=async_sessionmaker(engine, expire_on_commit=False), schema=schema,
                              dsn=url.set(drivername="postgresql").render_as_string(hide_password=False))
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        await engine.dispose()


MESSAGE, ATTACHMENT, HOSTED = "TEAMS_CHAT_MESSAGE", "CHAT_ATTACHMENT", "CHAT_HOSTED_CONTENT"


async def seed_resource(factory):
    """One USER_CHATS resource; ``run`` adds a job and snapshot with its rows."""
    tenant, resource, backend = uuid4(), uuid4(), uuid4()
    async with factory.begin() as session:
        org = models.Organization(name="Synthetic", slug=uuid4().hex)
        session.add(org)
        await session.flush()
        session.add(models.Tenant(id=tenant, org_id=org.id, display_name="Synthetic"))
        session.add(models.StorageBackend(id=backend, kind="azure", name=uuid4().hex,
                    endpoint="https://storage.invalid", config={}, secret_ref="synthetic-reference"))
        await session.flush()
        session.add(models.Resource(id=resource, tenant_id=tenant, type=models.ResourceType.USER_CHATS,
                                    external_id="principal", display_name="Chats"))
        await session.flush()

    async def run(day, status, items, extra=None, item_count=0, bytes_total=0, at=None, **snapshot):
        job, snap = uuid4(), uuid4()
        at = at or datetime(2026, 11, day, 9, 0)
        async with factory.begin() as session:
            session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=tenant, resource_id=resource,
                                   status=models.JobStatus.COMPLETED))
            await session.flush()
            session.add(models.Snapshot(id=snap, resource_id=resource, job_id=job, backend_id=backend,
                                        status=status, created_at=at, started_at=at, extra_data=extra or {},
                                        item_count=item_count, bytes_total=bytes_total, **snapshot))
            await session.flush()
            for item_type, external_id, parent, size, metadata in items:
                session.add(models.SnapshotItem(snapshot_id=snap, tenant_id=tenant, backend_id=backend,
                    item_type=item_type, external_id=external_id, parent_external_id=parent, name="n",
                    blob_path=f"blobs/{external_id}", content_size=size, extra_data=metadata or {},
                    created_at=at))
        return job, snap

    return SimpleNamespace(tenant=tenant, resource=resource, run=run)


async def seed_chat_set(factory):
    """Good run day 1, failed run day 2, latest good run day 3, then two runs that look good but
    are not: an old stale-sweep COMPLETED (day 4) and one whose required copy failed (day 5)."""
    base = await seed_resource(factory)
    tenant, resource, run = base.tenant, base.resource, base.run
    C = models.SnapshotStatus
    _, first = await run(1, C.COMPLETED, [(MESSAGE, "m1", "chat-a", 10, None)], item_count=1, bytes_total=10)
    _, unusable = await run(2, C.FAILED, [
        (MESSAGE, "m1", "chat-a", 10, None),
        (MESSAGE, "m2", "chat-a", 100, None),
        (MESSAGE, "m3", "chat-b", 200, None),
        (ATTACHMENT, "m3::att", "m3", 1000, {"chat_id": "chat-b"}),
        (HOSTED, "m4:hc", "m4", 500, None)])          # m4 is a chat-c message the good run holds
    _, good = await run(3, C.COMPLETED, [(MESSAGE, "m1", "chat-a", 10, None), (MESSAGE, "m4", "chat-c", 20, None)],
                        item_count=2, bytes_total=30)
    await run(4, C.COMPLETED, [], extra={"stale_sweep": True})
    failed_copy_job, failed_copy = await run(5, C.COMPLETED, [])
    async with factory.begin() as session:  # flag erased by the old code; the workflow still says FAILED
        session.add(models.CopyWorkflow(tenant_id=tenant, resource_id=resource, job_id=failed_copy_job,
                                        target_snapshot_id=failed_copy, leaf_key=f"snapshot:{failed_copy}",
                                        state="FAILED"))
    return SimpleNamespace(first=first, unusable=str(unusable), good=str(good))


async def good_counters(factory, good):
    async with factory() as session:
        snap = await session.get(models.Snapshot, good)
        rows = await session.scalar(text("SELECT count(*) FROM snapshot_items WHERE snapshot_id = :s"), {"s": good})
        return snap.item_count, snap.bytes_total, rows


async def test_find_counts_missing_rows_and_repair_copies_them_into_the_latest_good_snapshot(db):
    ids = await seed_chat_set(db.factory)
    find = lambda: table(psql(db.dsn, "g_find_affected_chat_sets.sql", schema=db.schema), "tenant_id")

    before = find()
    [row] = [r for r in before if r["unusable_snapshot_id"] == ids.unusable]
    assert row["latest_good_id"] == ids.good
    assert (row["messages_missing"], row["attachments_missing"], row["hosted_contents_missing"]) == ("2", "1", "1")
    assert (row["chats_missing_messages"], row["chats_missing_only_files"]) == ("2", "1")
    [total] = [r for r in before if r["status"] == "TOTAL"]
    assert total["messages_missing"] == "2"

    repair = lambda **kw: psql(db.dsn, "g_repair_chat_set.sql", schema=db.schema,
                               unusable_snapshot_id=ids.unusable, latest_good_id=ids.good, **kw)
    dry = table(repair(), "messages_added")
    assert dry == [{"messages_added": "2", "attachments_added": "1", "hosted_contents_added": "1",
                    "bytes_added": "1800", "item_count": "6", "bytes_total": "1830"}]
    assert await good_counters(db.factory, ids.good) == (2, 30, 2)  # ends with ROLLBACK

    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshots SET extra_data = '{\"chat_inventory_format\": 1}' "
                                   "WHERE id = :s"), {"s": ids.good})
    refused = repair(commit=True)
    assert refused.returncode != 0 and "chat_inventory_format=1" in refused.stderr, refused.stderr
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshots SET extra_data = '{}' WHERE id = :s"), {"s": ids.good})
    assert await good_counters(db.factory, ids.good) == (2, 30, 2)

    assert table(repair(commit=True), "messages_added")[0]["messages_added"] == "2"
    assert await good_counters(db.factory, ids.good) == (6, 1830, 6)
    after = find()
    assert [r for r in after if r["unusable_snapshot_id"] == ids.unusable] == []
    assert [r["messages_missing"] for r in after if r["status"] == "TOTAL"] == ["0"]

    again = table(repair(commit=True), "messages_added")[0]
    assert (again["messages_added"], again["item_count"]) == ("0", "6")


def snapshot_api():
    if "tm_findings_snapshot_api" not in sys.modules:
        spec = importlib.util.spec_from_file_location("tm_findings_snapshot_api",
                                                      ROOT / "services/snapshot-service/main.py")
        sys.modules[spec.name] = module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return sys.modules["tm_findings_snapshot_api"]


async def test_repair_keeps_the_published_chat_presentation_of_the_latest_good_snapshot_readable(db):
    """5b00dad publishes a label per chat with message rows (chat_presentation_format=1); both chat
    readers refuse a chat without one. The repair labels the chats it adds: an earlier published
    label when one exists, else the stored folder path."""
    ids = await seed_chat_set(db.factory)
    published = '{"chat_presentation_format": 1}'
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshots SET extra_data = CAST(:p AS jsonb) WHERE id IN (:a, :b)"),
                              {"p": published, "a": ids.first, "b": ids.good})
        session.add(models.ChatPresentationPlan(snapshot_id=ids.first, state="PUBLISHED",
                                                expected_count=1, published_count=1))
        session.add(models.SnapshotChatPresentation(snapshot_id=ids.first, chat_id="chat-b",
                                                    folder_path="chats/Bob", quality=3, provenance="current_topic"))
        session.add(models.ChatPresentationPlan(snapshot_id=ids.good, state="PUBLISHED",
                                                expected_count=2, published_count=2))
        for chat in ("chat-a", "chat-c"):
            session.add(models.SnapshotChatPresentation(snapshot_id=ids.good, chat_id=chat,
                folder_path=f"chats/{chat.upper()}", quality=3, provenance="current_topic"))
        # A chat created during the gap, never labelled anywhere.
        await session.execute(text(
            "INSERT INTO snapshot_items (id, snapshot_id, tenant_id, backend_id, item_type, external_id, "
            "parent_external_id, name, folder_path, blob_path, content_size, metadata) "
            "SELECT gen_random_uuid(), snapshot_id, tenant_id, backend_id, item_type, 'm5', 'chat-d', 'n', "
            "'chats/Dana', 'blobs/m5', 1, '{}' FROM snapshot_items WHERE snapshot_id = :s AND external_id = 'm3'"),
            {"s": ids.unusable})

    result = psql(db.dsn, "g_repair_chat_set.sql", schema=db.schema, commit=True,
                  unusable_snapshot_id=ids.unusable, latest_good_id=ids.good)

    api = snapshot_api()
    async with db.factory() as session:
        messages = await api.list_snapshot_messages(ids.good, page=1, size=100, chatId=None, folder=None,
                                                    search=None, presentation=False, db=session)
        assert messages["totalElements"] == 5
        chats = {c["chatId"]: c for c in await list_chat_presentations(session, ids.good)}
    assert {chat: (c["folderPath"], c["presentationSource"]) for chat, c in chats.items()} == {
        "chat-a": ("chats/CHAT-A", "captured"), "chat-b": ("chats/Bob", "captured"),
        "chat-c": ("chats/CHAT-C", "captured"), "chat-d": ("chats/Dana", "captured")}
    assert table(result, "chat_labels_added") == [{"chat_labels_added": "2", "chat_labels_total": "4"}]


async def test_stuck_list_holds_only_runs_that_no_live_work_holds(db):
    base = await seed_resource(db.factory)
    now = datetime.now(timezone.utc)
    stuck = lambda **lease: base.run(0, models.SnapshotStatus.IN_PROGRESS, [],
                                     at=(now - timedelta(hours=3)).replace(tzinfo=None), **lease)
    dead = now - timedelta(hours=1)
    _, expired = await stuck(lease_expires_at=dead)
    _, idle = await stuck()                                       # no lease, no row for 3 hours
    await stuck(lease_expires_at=now - timedelta(minutes=5))      # lease only just lapsed
    provider_jobs = [await stuck(lease_expires_at=dead) for _ in range(2)]
    shard_job, shard_snap = await stuck(lease_expires_at=dead)
    async with db.factory.begin() as session:
        session.add(models.ProviderWorkQueue(key="q", scope="TENANT", tenant_id=base.tenant))
        await session.flush()
        for (job, snap), live in zip(provider_jobs, [dict(state="RESUMING", lease_expires_at=now + timedelta(minutes=2)),
                                                     dict(state="WAITING", next_eligible_at=now + timedelta(hours=1))]):
            session.add(models.ProviderWork(leaf_key=f"snapshot:{snap}", tenant_id=base.tenant, resource_id=base.resource,
                job_id=job, snapshot_id=snap, weight=1, tenant_queue_key="q", policy_queue_key="q",
                resource_queue_key="q", parent_lease_token=0, snapshot_lease_token=0, job_lease_token=0, **live))
        session.add(models.SnapshotPartition(snapshot_id=shard_snap, tenant_id=base.tenant, resource_id=base.resource,
            job_id=shard_job, partition_index=0, status="IN_PROGRESS", lease_expires_at=now + timedelta(minutes=2)))

    listed = table(psql(db.dsn, "f_list_stuck_backups.sql", schema=db.schema), "snapshot_id")
    assert {r["snapshot_id"] for r in listed} == {str(expired), str(idle)}


async def test_preflight_and_find_run_on_tm_production_schema_0006():
    url = _url()
    name = "tm0006_findings_" + uuid4().hex[:8]
    admin = create_async_engine(url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    async with admin.connect() as conn:
        await conn.execute(text(f'CREATE DATABASE "{name}"'))
    db_url = url.set(database=name)
    engine = create_async_engine(db_url, poolclass=NullPool, connect_args={"statement_cache_size": 0})
    try:
        async with engine.connect() as conn:
            raw = await conn.get_raw_connection()
            await raw.driver_connection.execute(FIXTURE.read_text())
            await raw.driver_connection.execute("""
                SET search_path = public;  -- the dump cleared it
                INSERT INTO tenants(id, type, display_name, status, extra_data, dr_region_enabled)
                VALUES ('00000000-0000-0000-0000-000000000001', 'M365', 't', 'ACTIVE', '{"legal_hold_enabled": true}', true);
                INSERT INTO sla_policies(id, tenant_id, name, legal_hold_enabled)
                VALUES ('00000000-0000-0000-0000-0000000000a1', '00000000-0000-0000-0000-000000000001', 'hold', true);
                INSERT INTO resources(id, tenant_id, type, external_id, display_name, sla_policy_id, metadata) VALUES
                ('00000000-0000-0000-0000-0000000000b1', '00000000-0000-0000-0000-000000000001', 'USER_CHATS', 'u1', 'u1',
                 '00000000-0000-0000-0000-0000000000a1', '{}'),
                ('00000000-0000-0000-0000-0000000000b2', '00000000-0000-0000-0000-000000000001', 'USER_CHATS', 'u2', 'u2',
                 NULL, '{"chat_inventory_format": 1}');
                INSERT INTO snapshots(id, resource_id, status, created_at) VALUES
                ('00000000-0000-0000-0000-0000000000c1', '00000000-0000-0000-0000-0000000000b1', 'FAILED', '2026-11-02'),
                ('00000000-0000-0000-0000-0000000000c2', '00000000-0000-0000-0000-0000000000b1', 'COMPLETED', '2026-11-03');
                INSERT INTO snapshot_items(snapshot_id, external_id, item_type, name, parent_external_id) VALUES
                ('00000000-0000-0000-0000-0000000000c1', 'm1', 'TEAMS_CHAT_MESSAGE', 'n', 'chat-a');
            """)
        dsn = db_url.set(drivername="postgresql").render_as_string(hide_password=False)

        preflight = psql(dsn, "tm_preflight.sql")
        assert table(preflight, "postgres_version")[0]["postgres_version"]
        [tenant] = table(preflight, "tenant_id")
        assert (tenant["legal_hold_enabled"], tenant["dr_region_enabled"]) == ("true", "t")
        [policy] = table(preflight, "policy_id")
        assert (policy["policy_id"], policy["legal_hold_enabled"], policy["user_chats_resources"]) == (
            "00000000-0000-0000-0000-0000000000a1", "t", "1")
        assert {r["chat_format"]: r["user_chats_resources"] for r in table(preflight, "chat_format")} == {
            "catalogue (1)": "1", "legacy": "1"}

        [row] = [r for r in table(psql(dsn, "g_find_affected_chat_sets.sql"), "tenant_id") if r["status"] != "TOTAL"]
        assert (row["unusable_snapshot_id"], row["latest_good_id"], row["messages_missing"]) == (
            "00000000-0000-0000-0000-0000000000c1", "00000000-0000-0000-0000-0000000000c2", "1")
    finally:
        await engine.dispose()
        async with admin.connect() as conn:
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        await admin.dispose()
