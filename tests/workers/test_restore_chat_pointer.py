"""An unchanged chat backup reads the inventory of the point it reuses."""
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from shared import snapshot_reuse
from tests.workers.test_restore_folder_scope_escape import _load_main


@pytest.mark.parametrize("pointer", [True, False])
async def test_catalogue_restore_point_follows_the_reused_backup(monkeypatch, pointer):
    api = _load_main()
    picked = SimpleNamespace(id=uuid4(), reuse_chain_root_id=uuid4() if pointer else None,
                             extra_data={"chat_inventory_format": 1})
    session = object()
    rows = AsyncMock(return_value=(api.SnapshotItem, None))
    monkeypatch.setattr(snapshot_reuse, "chat_rows", rows)
    read = await api._point_read(session, picked)
    target = picked.reuse_chain_root_id if pointer else picked.id
    rows.assert_awaited_once_with(session, [target])
    assert read[3] == [target]
