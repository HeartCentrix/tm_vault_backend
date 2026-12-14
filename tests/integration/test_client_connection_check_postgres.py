"""When workers were replaced, their unfinished statements kept running
(and holding their snapshot row) for hours: Postgres only notices a gone client when it next writes to it.
A long bounded statement's transaction sets client_connection_check_interval, so it ends instead."""
import asyncio
import os

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

from shared import database

pytestmark = pytest.mark.integration


async def _alive(engine, pid):
    async with engine.connect() as conn:
        return bool(await conn.scalar(text('SELECT count(*) FROM pg_stat_activity WHERE pid=:p'), {'p': pid}))


async def test_a_killed_clients_statement_ends_in_postgres(monkeypatch):
    url = os.getenv('TMVAULT_TEST_DATABASE_URL')
    if not url:
        pytest.skip('TMVAULT_TEST_DATABASE_URL not set')
    monkeypatch.setattr(database, '_client_check_ok', None)
    monkeypatch.setattr(database, 'CLIENT_CHECK_INTERVAL_MS', 300)
    engine = create_async_engine(url, poolclass=NullPool)
    try:
        session = AsyncSession(engine)
        await session.begin()
        await database.set_client_check(session)
        if not database._client_check_ok:
            await session.close()
            pytest.skip('server cannot check its clients (Postgres < 14, or no POLLRDHUP/kqueue)')
        pid = await session.scalar(text('SELECT pg_backend_pid()'))
        sleeping = asyncio.create_task(session.execute(text('SELECT pg_sleep(60)')))
        await asyncio.sleep(0.5)
        raw = (await (await session.connection()).get_raw_connection()).driver_connection
        raw.terminate()          # the socket closes; no cancel request, as when the worker is killed
        for _ in range(50):
            if not await _alive(engine, pid):
                break
            await asyncio.sleep(0.1)
        assert not await _alive(engine, pid)
        sleeping.cancel()
        await asyncio.gather(sleeping, return_exceptions=True)
    finally:
        await engine.dispose()


async def test_the_check_is_transaction_local(monkeypatch):
    """PgBouncer transaction pooling hands the server connection to another client after COMMIT."""
    url = os.getenv('TMVAULT_TEST_DATABASE_URL')
    if not url:
        pytest.skip('TMVAULT_TEST_DATABASE_URL not set')
    monkeypatch.setattr(database, '_client_check_ok', None)
    engine = create_async_engine(url)
    try:
        async with AsyncSession(engine) as session:
            async with session.begin():
                await database.set_client_check(session)
                inside = await session.scalar(text("SELECT current_setting('client_connection_check_interval')"))
            after = await session.scalar(text("SELECT current_setting('client_connection_check_interval')"))
        assert after == '0'
        assert (inside != '0') == bool(database._client_check_ok)
    finally:
        await engine.dispose()
