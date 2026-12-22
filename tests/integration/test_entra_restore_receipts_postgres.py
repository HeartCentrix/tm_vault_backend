"""Resume an Entra create in another interpreter against disposable PostgreSQL."""
import asyncio
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "workers/restore-worker"))
from archive_restore import ImportReceipts
from entra_restore import EntraRestoreEngine

pytestmark = pytest.mark.integration


async def replay(factory, job, source, item_id, target, first):
    item = SimpleNamespace(id=item_id, external_id=source, item_type="ENTRA_DIR_GROUP",
                           extra_data={"raw": {"displayName": "Test"}})
    graph = SimpleNamespace(GRAPH_URL="https://graph.invalid", _post=AsyncMock(return_value={"id": target}))
    engine = EntraRestoreEngine(graph, None, receipts=ImportReceipts(factory, job), include_group_membership=False)
    engine._sieve_section = AsyncMock(return_value={source: (False, None)})
    summary = await engine.run([item])
    assert summary["items"][0]["graph_id"] == target
    assert graph._post.await_count == int(first)


async def child(schema, *ids):
    engine = create_async_engine(os.environ["TMVAULT_TEST_DATABASE_URL"],
                                 connect_args={"server_settings": {"search_path": schema}})
    try:
        await replay(async_sessionmaker(engine), *ids, first=False)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(child(*sys.argv[1:]))
else:
    from test_chat_catalogue_postgres import store
    from shared.models import Snapshot

    async def test_resume_after_process_restart(store):
        scope = await store.new_scope()
        async with store.factory() as session:
            job = (await session.get(Snapshot, scope.snapshot_id)).job_id
        ids = [str(job), str(uuid4()), str(uuid4()), str(uuid4())]
        await replay(store.factory, *ids, first=True)
        process = await asyncio.create_subprocess_exec(sys.executable, __file__, store.schema, *ids)
        assert await process.wait() == 0
