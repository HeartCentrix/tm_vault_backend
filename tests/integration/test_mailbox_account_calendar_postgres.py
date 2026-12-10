"""A room / shared mailbox's calendar (and contacts) are backed up by its own Entra account's Tier-2
children, because the Tier-1 mailbox backup reads mail folders only. Real tenant 2026-12-11: TMV Room 1
had 15 Graph events and no calendar in any backup; its account's USER_CALENDAR was INACCESSIBLE
(license_missing from the entitlement fast path, then covered_by_mailbox from 0047).

0049 puts those existing rows back in the backup fan-out, and Recovery shows the account's calendar
under the room (content-snapshots), while the room's mail tab keeps reading the room's own snapshots."""
import importlib.util
import os
import sys
import uuid
from datetime import datetime
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from shared import models
from shared.database import Base

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
ENTITLEMENT = {"user_id": "u", "license_missing": True, "license_hint": "Exchange Online",
               "probe_status": "entitlement"}


def _migrate(conn):
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    spec = importlib.util.spec_from_file_location("m0049", ROOT / "alembic/versions/0049_mailbox_account_calendar.py")
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    context = MigrationContext.configure(conn)
    with Operations.context(context):
        with context.begin_transaction():
            migration.upgrade()


@pytest.fixture
async def db():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires an explicitly disposable PostgreSQL database")
    name = "mbxcal_" + uuid.uuid4().hex[:12]
    engine = create_async_engine(url, connect_args={"statement_cache_size": 0,
                                                    "server_settings": {"search_path": name}})
    async with engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{name}"'))
        await conn.run_sync(Base.metadata.create_all)
    try:
        yield engine
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA IF EXISTS "{name}" CASCADE'))
        await engine.dispose()


async def _tenant(factory):
    tenant, backend = uuid.uuid4(), uuid.uuid4()
    async with factory.begin() as s:
        org = models.Organization(name="Synthetic", slug=uuid.uuid4().hex)
        s.add(org)
        await s.flush()
        s.add(models.Tenant(id=tenant, org_id=org.id, display_name="Synthetic"))
        s.add(models.StorageBackend(id=backend, kind="azure", name=uuid.uuid4().hex, endpoint="https://storage.invalid",
                                    config={}, secret_ref="synthetic"))
    return tenant, backend


def _res(tenant, rtype, ext, parent=None, status=models.ResourceStatus.DISCOVERED, meta=None):
    return models.Resource(id=uuid.uuid4(), tenant_id=tenant, type=rtype, external_id=ext, display_name=ext,
                           parent_resource_id=parent, status=status, extra_data=meta or {})


async def test_0049_puts_mailbox_account_calendar_and_contacts_back_in_the_backup(db):
    factory = async_sessionmaker(db, expire_on_commit=False)
    tenant, _ = await _tenant(factory)
    T = models.ResourceType
    room, acct = _res(tenant, T.ROOM_MAILBOX, "room"), _res(tenant, T.ENTRA_USER, "room")
    person = _res(tenant, T.ENTRA_USER, "person")
    gone = models.ResourceStatus.INACCESSIBLE
    kids = {
        "cal": _res(tenant, T.USER_CALENDAR, "room:calendar", acct.id, gone, {**ENTITLEMENT, "covered_by_mailbox": True}),
        "contacts": _res(tenant, T.USER_CONTACTS, "room:contacts", acct.id, gone, ENTITLEMENT),
        "mail": _res(tenant, T.USER_MAIL, "room:mail", acct.id, gone, {**ENTITLEMENT, "covered_by_mailbox": True}),
        "person_cal": _res(tenant, T.USER_CALENDAR, "person:calendar", person.id, gone, ENTITLEMENT),
    }
    async with factory.begin() as s:
        s.add_all([room, acct, person])
        await s.flush()
        s.add_all(kids.values())
    for _ in range(2):
        async with db.connect() as conn:
            await conn.run_sync(_migrate)
            await conn.commit()
    async with factory() as s:
        got = {k: (await s.get(models.Resource, r.id, populate_existing=True)) for k, r in kids.items()}
    assert (got["cal"].status, got["cal"].extra_data) == (models.ResourceStatus.DISCOVERED, {"user_id": "u"})
    assert (got["contacts"].status, got["contacts"].extra_data) == (models.ResourceStatus.DISCOVERED, {"user_id": "u"})
    assert got["mail"].status == gone            # the room's Tier-1 backup still covers its mail
    assert got["person_cal"].status == gone      # a person without Exchange really has no calendar


async def test_recovery_shows_the_account_calendar_under_the_room(db):
    spec = importlib.util.spec_from_file_location("mbxcal_snapshot_api", ROOT / "services/snapshot-service/main.py")
    api = importlib.util.module_from_spec(spec)
    sys.modules["mbxcal_snapshot_api"] = api
    spec.loader.exec_module(api)
    factory = async_sessionmaker(db, expire_on_commit=False)
    tenant, backend = await _tenant(factory)
    T = models.ResourceType
    room, acct = _res(tenant, T.ROOM_MAILBOX, "room"), _res(tenant, T.ENTRA_USER, "room")
    cal = _res(tenant, T.USER_CALENDAR, "room:calendar", acct.id)
    mail = _res(tenant, T.USER_MAIL, "room:mail", acct.id, models.ResourceStatus.INACCESSIBLE)
    async with factory.begin() as s:
        s.add_all([room, acct])
        await s.flush()
        s.add_all([cal, mail])
        await s.flush()
        for owner, kind, n in ((cal, "CALENDAR_EVENT", 2), (mail, "EMAIL", 3), (room, "EMAIL", 5)):
            job, snap = uuid.uuid4(), uuid.uuid4()
            s.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=tenant, resource_id=owner.id,
                             status=models.JobStatus.COMPLETED))
            await s.flush()
            s.add(models.Snapshot(id=snap, resource_id=owner.id, job_id=job, backend_id=backend,
                                  status=models.SnapshotStatus.COMPLETED, item_count=n,
                                  created_at=datetime(2026, 12, 11, 12)))
            await s.flush()
            s.add_all(models.SnapshotItem(snapshot_id=snap, tenant_id=tenant, backend_id=backend, external_id=f"{kind}-{i}",
                                          item_type=kind, name="x", content_size=1) for i in range(n))
    async with factory() as s:
        body = await api.get_content_snapshots(resource_id=str(room.id), db=s)
    assert body["byContent"]["calendar"]["childResourceId"] == str(cal.id)
    assert body["byContent"]["calendar"]["itemCount"] == 2
    # Mail stays on the room's own snapshots (the account's old USER_MAIL copy is not shown).
    assert body["byContent"]["mail"] is None
