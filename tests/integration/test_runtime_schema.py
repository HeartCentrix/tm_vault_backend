"""Runtime boot checks schema without changing it."""
import pytest
from test_chat_catalogue_postgres import store

pytestmark = pytest.mark.integration


async def test_runtime_schema_verification_is_read_only(store, monkeypatch):
    from shared import database
    from sqlalchemy import event
    monkeypatch.setattr(database, 'engine', store.engine)
    monkeypatch.setattr(database.settings, 'DB_SCHEMA', store.schema)
    statements = []
    def capture(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement.lstrip().upper())
    event.listen(store.engine.sync_engine, 'before_cursor_execute', capture)
    try:
        assert await database.verify_runtime_schema()
    finally:
        event.remove(store.engine.sync_engine, 'before_cursor_execute', capture)
    assert statements and all(s.startswith(('SELECT', 'SET LOCAL')) for s in statements)


async def test_runtime_schema_refuses_staging_without_the_discovery_key(store, monkeypatch):
    # Without it every discovery upsert fails and a tenant discovers 0 resources (0045).
    from shared import database
    from sqlalchemy import text
    monkeypatch.setattr(database, 'engine', store.engine)
    monkeypatch.setattr(database.settings, 'DB_SCHEMA', store.schema)
    async with store.engine.begin() as conn:
        await conn.execute(text("ALTER TABLE resource_discovery_staging DROP CONSTRAINT uq_staging_run_resource"))
    assert not await database.verify_runtime_schema()
