"""The Recoverable Items step of a 33,704-message mailbox failed
with "the number of query arguments cannot exceed 32767": _mail_rows_stored looked the listed ids up
with one bound parameter per id (external_id IN ($3, $4, ...)). The lookup must work at any size."""
from datetime import datetime
import importlib.util
from pathlib import Path
import sys
from uuid import uuid4

import pytest

import test_chat_catalogue_postgres as _catalogue
from shared import models

store = _catalogue.store

pytestmark = pytest.mark.integration
ROOT = Path(__file__).parents[2]


def _worker():
    name = "bw_mail_rows_stored_limit"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, ROOT / "workers" / "backup-worker" / "main.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


async def test_stored_rows_lookup_takes_more_ids_than_postgres_allows_parameters(store, monkeypatch):
    bw = _worker()
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    async with store.factory.begin() as db:
        res = models.Resource(id=uuid4(), tenant_id=store.tenant, type=models.ResourceType.USER_MAIL,
                              external_id="u1:mail", display_name="Mail")
        db.add(res)
        await db.flush()
        snap = models.Snapshot(id=uuid4(), resource_id=res.id, backend_id=store.backend,
                               status=models.SnapshotStatus.IN_PROGRESS, created_at=datetime.utcnow())
        db.add(snap)
        await db.flush()
        db.add(models.SnapshotItem(id=uuid4(), snapshot_id=snap.id, tenant_id=store.tenant, external_id="m-stored",
                                   item_type="EMAIL", name="m", content_hash="h1", backend_id=store.backend))
    ids = [f"id-{i}" for i in range(40_000)] + ["m-stored"]

    assert await bw._mail_rows_stored(snap.id, ids) == {"m-stored": "h1"}
