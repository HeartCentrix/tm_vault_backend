"""0046 restore_item_receipts on an empty schema, applied twice (a fresh install's create_all already
made the table), then archive_restore.ImportReceipts round-trips a job's receipts, the rows go with
their job, and the downgrade drops the table."""
import importlib.util
import os
import sys
import uuid
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "workers" / "restore-worker"))


def _migrate(conn, step):
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    spec = importlib.util.spec_from_file_location("m0046", ROOT / "alembic/versions/0046_restore_item_receipts.py")
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    context = MigrationContext.configure(conn)
    with Operations.context(context):
        with context.begin_transaction():
            getattr(migration, step)()


async def test_0046_applies_twice_and_import_receipts_round_trip():
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires an explicitly disposable PostgreSQL database")
    from archive_restore import ImportReceipts
    name = "receipts_" + uuid.uuid4().hex[:12]
    engine = create_async_engine(url, connect_args={"statement_cache_size": 0,
                                                    "server_settings": {"search_path": name}})
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{name}"'))
            await conn.execute(text("CREATE TABLE jobs (id uuid PRIMARY KEY)"))
        for _ in range(2):
            async with engine.connect() as conn:
                await conn.run_sync(_migrate, "upgrade")
                await conn.commit()

        job, a, b = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
        async with engine.begin() as conn:
            await conn.execute(text("INSERT INTO jobs VALUES (:j)"), {"j": job})
        receipts = ImportReceipts(async_sessionmaker(engine), str(job))
        await receipts.mark(a, "pending")
        await receipts.mark(a, "done", "AAMk-a")
        await receipts.mark(b, "pending")
        rows = await receipts.load()
        assert {k: v[:2] for k, v in rows.items()} == {str(a): ("done", "AAMk-a"), str(b): ("pending", None)}
        assert rows[str(b)][2].tzinfo is not None

        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM jobs"))
        assert await receipts.load() == {}

        async with engine.connect() as conn:
            await conn.run_sync(_migrate, "downgrade")
            await conn.commit()
            assert await conn.scalar(text("SELECT to_regclass('restore_item_receipts')")) is None
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA IF EXISTS "{name}" CASCADE'))
        await engine.dispose()
