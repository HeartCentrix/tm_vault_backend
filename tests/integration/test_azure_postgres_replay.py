"""Exercise Azure PostgreSQL replay on a dedicated test schema with fake object storage."""
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "workers/azure-workload-worker"))
from handlers import postgres_restore_handler as pg

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("damage", [None, "duplicate", "missing", "bad_schema", "truncated", "delta_only"])
async def test_azure_postgres_restore_is_atomic(monkeypatch, damage):
    url = os.getenv("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Requires disposable PostgreSQL")
    url = url.replace("postgresql+asyncpg:", "postgresql:")
    schema = "replay_" + uuid4().hex
    root = "server/second/point/"
    ddl = f'CREATE TABLE "{schema}".t (id int primary key, label text, due date, amount numeric)'
    doc = {"schema": schema, "table": "t", "columns": ["id", "label", "due", "amount"],
           "rows": [{"id": 1, "label": "2026-01-01", "due": "2026-02-01", "amount": "1.01"},
                    {"id": 1 if damage == "duplicate" else 2, "label": "hello", "due": None, "amount": None}]}
    if damage == "truncated":
        del doc["rows"][1]["due"]
    blobs = {root + "schema/sql/test/Tables/t": b"CREATE TABLE" if damage == "bad_schema" else ddl.encode(),
             root + "data/t.sql": b"-- partial delta",
             root + "data/t.json": json.dumps(doc).encode()}
    if damage == "missing":
        blobs[root + "data/t.json"] = None
    if damage == "delta_only":
        del blobs[root + "data/t.json"]

    async def listing(container, name_starts_with):
        for name in blobs:
            if name.startswith(name_starts_with):
                yield name

    async def download(container, name):
        return blobs[name]

    shard = SimpleNamespace(list_blobs=listing, download_blob=download)
    monkeypatch.setattr(pg.azure_storage_manager, "get_default_shard", lambda: shard)
    handler = pg.PostgresRestoreHandler()
    handler._ensure_target_database = AsyncMock()
    admin = await asyncpg.connect(url)
    try:
        await admin.execute(f'CREATE SCHEMA "{schema}"')
        handler._connect = AsyncMock(return_value=await asyncpg.connect(url))
        snap = SimpleNamespace(extra_data={"database_name": "first", "data_prefixes": {"second": root},
                               "table_counts": {"second": 1}, "mode": "AFI_STREAMING"})
        params = {"source_database_name": "second", "target_database_name": "db", "target_server_name": "target"}
        result = await handler.restore(SimpleNamespace(id=uuid4()), snap, params)
        assert result["success"] == (damage is None), result
        if damage:
            assert await admin.fetchval("SELECT to_regclass($1)", schema + ".t") is None
        else:
            assert result["rows_restored"] == 2
            row = await admin.fetchrow(f'SELECT * FROM "{schema}".t WHERE id=1')
            assert (row["label"], str(row["due"]), str(row["amount"])) == ("2026-01-01", "2026-02-01", "1.01")
    finally:
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()
