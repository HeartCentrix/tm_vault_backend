"""Interleaved row shapes must not split snapshot_items inserts into tiny statements.

Railway 2026-11-05: mail rows alternate email / its attachments (different column sets), and the
bulk insert started a new INSERT at every shape change, so mail wrote ~1.8 rows per statement.
A statement-level trigger appends one protected-size journal event per INSERT statement, so a
10-user run produced 18,635 mail events and the dashboard's backup size lagged the run by over
an hour. Rows are grouped by column set (first-appearance order); chat rows keep their
conflict-key order."""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys
from uuid import uuid4

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
_spec = importlib.util.spec_from_file_location("bw_insert_batching", _ROOT / "workers" / "backup-worker" / "main.py")
_bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_insert_batching"] = _bw
try:
    _spec.loader.exec_module(_bw)
except Exception as exc:  # pragma: no cover - import guard
    pytest.skip(f"backup-worker module failed to import: {exc}", allow_module_level=True)


class Session:
    def __init__(self):
        self.statements = []

    async def execute(self, stmt):
        self.statements.append([{getattr(k, "key", k): v for k, v in row.items()}["external_id"] for row in stmt._multi_values[0]])


def test_interleaved_email_and_attachment_rows_insert_in_one_statement_per_shape():
    snap, tenant = uuid4(), uuid4()
    rows = []
    for n in range(5):
        rows.append({"snapshot_id": snap, "tenant_id": tenant, "external_id": f"m{n}", "item_type": "EMAIL", "name": f"m{n}"})
        rows.append({"snapshot_id": snap, "tenant_id": tenant, "external_id": f"a{n}", "item_type": "EMAIL_ATTACHMENT",
                     "name": f"a{n}", "parent_external_id": f"m{n}", "content_size": 10})
    session = Session()
    assert asyncio.run(_bw._insert_snapshot_items(session, rows)) == 10
    assert session.statements == [["m0", "m1", "m2", "m3", "m4"], ["a0", "a1", "a2", "a3", "a4"]]


def test_progress_counts_rows_actually_inserted_not_conflicting_retries():
    # 2026-12-11 Adele's mail: the heartbeat said items=22,698 while 15,686 rows existed; a re-sent
    # chunk (ON CONFLICT DO NOTHING) was counted again.
    from shared import resource_progress as rp

    class Returning:
        def __init__(self):
            self.seen = set()

        async def execute(self, stmt):
            rows = [{getattr(k, "key", k): v for k, v in row.items()} for row in stmt._multi_values[0]]
            fresh = [r for r in rows if r["external_id"] not in self.seen]
            self.seen |= {r["external_id"] for r in rows}
            return type("R", (), {"all": lambda _self: [(r.get("content_size"),) for r in fresh]})()

    snap, tenant = uuid4(), uuid4()
    rows = [{"snapshot_id": snap, "tenant_id": tenant, "external_id": f"a{n}", "item_type": "EMAIL_ATTACHMENT",
             "name": f"a{n}", "parent_external_id": "m", "content_size": 10} for n in range(4)]
    from sqlalchemy.orm import Session
    session, handle = Returning(), rp.begin_turn("w-insert", snapshot=snap, type="USER_MAIL", name="Mail")
    try:
        with Session() as session.sync_session, session.sync_session.begin():
            asyncio.run(_bw._insert_snapshot_items(session, rows))
            asyncio.run(_bw._insert_snapshot_items(session, rows[:3] + [dict(rows[0], external_id="a9")]))
            assert (rp.current().items, rp.current().bytes) == (0, 0)
    finally:
        rp.end_turn(handle)
    entry = rp._ENTRIES.pop("w-insert")
    assert (entry.items, entry.bytes) == (5, 50)
