"""TM scale E2: delta-from-prior ran an anti-join over the prior's whole inventory, in the finalizer
and on every Tier-2 mail shard turn. A small current snapshot now probes the prior per row (same
predicate, same numbers); an unchanged reuse run compares nothing at all."""
from __future__ import annotations

from uuid import uuid4

import pytest
from sqlalchemy import event, text

from test_mail_snapshot_reuse_postgres import _complete, _worker, mail
import shared.models as models

pytestmark = pytest.mark.integration


async def _rows(mail, sid, rows):
    async with mail.factory.begin() as session:
        snap = await session.get(models.Snapshot, sid)
        tenant = (await session.get(models.Resource, snap.resource_id)).tenant_id
        for item_type, external_id, size, digest in rows:
            session.add(models.SnapshotItem(snapshot_id=sid, tenant_id=tenant, item_type=item_type,
                backend_id=snap.backend_id, external_id=external_id, name=external_id,
                content_size=size, content_hash=digest))


async def _delta(mail, sid, count, size, job, **how):
    seen = []
    def record(conn, cursor, statement, parameters, context, executemany):
        seen.append(statement)
    engine = mail.factory.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", record)
    try:
        async with mail.factory() as session:
            resource = (await mail.row(sid)).resource_id
            got = await _worker()._compute_snapshot_delta_from_prior(session, sid, resource, count, size,
                                                                     current_job_id=job, **how)
    finally:
        event.remove(engine, "before_cursor_execute", record)
    return got, [sql for sql in seen if "snapshot_items" in sql]


async def _prior(mail, n=2_000):
    prior, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED, item_count=n + 1, bytes_total=n * 10 + 100)
    await _rows(mail, prior, [("EMAIL", f"message-{i}", 10, None) for i in range(n)]
                + [("ONEDRIVE_FILE", "file-x", 100, "h1")])
    await _complete(mail, prior, 1)
    return prior


async def test_small_current_snapshot_probes_the_prior_per_row(mail):
    await _prior(mail)
    current, job = await mail.snapshot()
    await _rows(mail, current, [("EMAIL", "message-0", 10, None), ("EMAIL", "message-1", 10, None),
                                ("EMAIL", "new-a", 10, None), ("EMAIL", "new-b", 10, None),
                                ("ONEDRIVE_FILE", "file-x", 100, "h2")])
    got, sql = await _delta(mail, current, 5, 140, job)
    assert got == (3, 120)
    assert len(sql) == 1 and "OFFSET 0)" in sql[0]


async def test_full_current_snapshot_keeps_the_anti_join_and_the_same_numbers(mail):
    await _prior(mail)
    current, job = await mail.snapshot()
    await _rows(mail, current, [("EMAIL", f"message-{i}", 10, None) for i in range(2_000)]
                + [("ONEDRIVE_FILE", "file-x", 100, "h1"), ("EMAIL", "new-a", 10, None)])
    got, sql = await _delta(mail, current, 2_002, 20_110, job)
    assert got == (1, 10)
    assert len(sql) == 1 and "OFFSET 0)" not in sql[0]


async def test_in_pieces_the_numbers_are_the_same(mail, monkeypatch):
    """A large mailbox in parts: as one statement it was the longest stretch of the closing step without progress."""
    from shared import mail_overlay
    monkeypatch.setitem(mail_overlay._pieces.__kwdefaults__, "size", 100)
    await _prior(mail)
    current, job = await mail.snapshot()
    await _rows(mail, current, [("EMAIL", f"message-{i}", 10, None) for i in range(2_000)]
                + [("EMAIL_ATTACHMENT", f"message-{i}", 1, None) for i in range(50)]
                + [("ONEDRIVE_FILE", "file-x", 100, "h1"), ("EMAIL", "new-a", 10, None), ("EMAIL", "zz", 10, None)])
    got, sql = await _delta(mail, current, 2_003, 20_170, job, in_pieces=True)
    assert got == (2, 70)
    assert len([q for q in sql if "OFFSET 0)" in q]) >= 4


async def test_unchanged_reuse_run_compares_nothing(mail):
    """A pointer whose root is the prior has the prior's inventory: delta (0, 0) with no scan of it."""
    await _prior(mail)
    pointer, job = await mail.snapshot()
    await mail.reuse(pointer, job)
    got, sql = await _delta(mail, pointer, 2_001, 20_100, job)
    assert got == (0, 0)
    assert sql == []
