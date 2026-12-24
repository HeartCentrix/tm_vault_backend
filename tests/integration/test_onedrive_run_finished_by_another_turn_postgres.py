"""A OneDrive whose run was interrupted and is listed again by another worker turn: the second listing decides
(cf. test_site_run_finished_by_another_turn_postgres). An edited file was already read again; a deleted, renamed or
emptied one kept the first turn's row, COMPLETED, and the cursor moved on."""
import asyncio
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_onedrive_resume_postgres import setup_worker
from shared import models

pytestmark = pytest.mark.integration


def item(key, etag=1, ctag=1, folder="", **changes):
    return {"id": key, "name": key, "size": 1024, "eTag": f"{key},{etag}", "cTag": f"{key},{ctag}", "file": {},
            "parentReference": {"driveId": "drive-A", "path": f"/drives/drive-A/root:{folder}"}, **changes}


@pytest.mark.parametrize("incremental", [False, True], ids=["first_backup", "from_a_cursor"])
async def test_a_second_turn_stores_what_changed_since_the_first(store, bw, monkeypatch, incremental):
    first = [item(key) for key in ("same", "edited", "renamed", "emptied", "deleted")]
    second = [item("same"), item("edited", 2, 2), item("renamed", 2, folder="/New", name="renamed-v2"),
              item("emptied", 2, 2, size=0)]
    env = await setup_worker(store, bw, monkeypatch, first)
    async with store.factory.begin() as db:
        (await db.get(models.Resource, store.resource)).extra_data = {
            "user_id": "principal-alpha", "drive_id": "drive-A",
            **({"onedrive_delta_link": "https://graph.invalid/delta-old"} if incremental else {})}
        for row in await db.scalars(select(models.SnapshotItem)):
            row.folder_path = "/"
    assert await env.run() == (5, 5120)     # the first turn, stopped after its files

    listing = second + ([{"id": "deleted", "deleted": {"state": "deleted"}, "parentReference": {"driveId": "drive-A"}}]
                        if incremental else [])
    env.graph.GRAPH_URL = "https://graph.invalid"
    env.graph._get = AsyncMock(return_value={"value": listing, "@odata.deltaLink": "https://graph.invalid/delta-new"})
    fetch = env.graph.get_download_urls_batch

    async def current(drive_id, ids, **kwargs):
        found = await fetch(drive_id, ids, **kwargs)
        return {key: (*found[key][:3], next(i for i in second if i["id"] == key)) for key in ids}

    env.graph.get_download_urls_batch = current
    async with store.factory() as db:
        args = [await db.get(model, key) for model, key in ((models.Resource, store.resource),
                (models.Snapshot, env.scope.snapshot_id), (models.Tenant, store.tenant))]
    worker = env.worker
    worker.create_snapshot = AsyncMock(return_value=args[1])
    worker.get_sla_policy = AsyncMock(return_value=None)
    worker._onedrive_backup_semaphore = asyncio.Semaphore(1)
    worker.update_resource_backup_info = AsyncMock()
    worker._seal_copy_handoff = AsyncMock(return_value=None)
    monkeypatch.setattr(bw.settings, "ONEDRIVE_PARTITION_ENABLED", False)
    monkeypatch.setattr(bw, "_raise_if_job_cancelled", AsyncMock())
    await worker._backup_user_content_single(env.graph, *args, {"jobId": str(args[1].job_id)})

    async with store.factory() as db:
        assert (await db.get(models.Snapshot, env.scope.snapshot_id)).status == models.SnapshotStatus.COMPLETED
        rows = {r.external_id: r for r in await db.scalars(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == env.scope.snapshot_id))}
    assert {key: (r.name, r.folder_path, bool(r.blob_path), r.is_deleted) for key, r in rows.items()} == {
        "same": ("same", "/", True, False), "edited": ("edited", "/", True, False),
        "renamed": ("renamed-v2", "/New", True, False), "emptied": ("emptied", "/", False, False),
        "deleted": ("deleted", "/", False, True)}
    assert rows["edited"].extra_data["onedrive_download_source"]["eTag"] == "edited,2"
