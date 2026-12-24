"""A OneDrive whose run was interrupted and is listed again by another worker turn: the last listing decides, and in
one listing the last entry of a file (cf. test_site_run_finished_by_another_turn_postgres). An edited file was already
read again; a deleted, renamed or emptied one kept the first turn's row, COMPLETED, and the cursor moved on."""
import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import select

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_onedrive_resume_postgres import add_partition, setup_worker
from shared import models

pytestmark = pytest.mark.integration
CURSOR = {"onedrive_delta_link": "https://graph.invalid/delta-old"}


def item(key, etag=1, ctag=1, folder="", **changes):
    return {"id": key, "name": key, "size": 1024, "eTag": f"{key},{etag}", "cTag": f"{key},{ctag}", "file": {},
            "parentReference": {"driveId": "drive-A", "path": f"/drives/drive-A/root:{folder}"}, **changes}


def gone(key):
    return {"id": key, "deleted": {"state": "deleted"}, "parentReference": {"driveId": "drive-A"}}


async def list_and_store(env, store, bw, monkeypatch, pages, cursor):
    """One whole turn: the drive's listing, page by page, and its files. Returns this restore point's rows."""
    async with store.factory.begin() as db:
        (await db.get(models.Resource, store.resource)).extra_data = {
            "user_id": "principal-alpha", "drive_id": "drive-A", **cursor}
    answers = [{"value": page, "@odata.nextLink": "https://graph.invalid/next"} for page in pages[:-1]]
    answers.append({"value": pages[-1], "@odata.deltaLink": "https://graph.invalid/delta-new"})
    live = {f["id"]: f for page in pages for f in page}     # what Microsoft holds once the listing is over

    async def current(drive_id, ids, **_):
        return {key: (f"https://download.invalid/{key}", 1024, "", live[key]) for key in ids if "deleted" not in live[key]}

    request = httpx.Request("GET", "https://graph.invalid")
    env.graph.GRAPH_URL, env.graph._get = "https://graph.invalid", AsyncMock(side_effect=answers)
    env.graph.get_download_urls_batch = current
    env.graph.get_download_url = AsyncMock(side_effect=httpx.HTTPStatusError("404", request=request,
                                                                             response=httpx.Response(404, request=request)))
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
        return {r.external_id: r for r in await db.scalars(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == env.scope.snapshot_id))}


def shown(rows):
    return {key: (r.name, r.folder_path, bool(r.blob_path), r.is_deleted) for key, r in rows.items()}


async def back_up_and_start_the_next_run(env, store):
    """The files are in a finished backup, their bytes too."""
    await env.run()
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, env.scope.snapshot_id)).status = models.SnapshotStatus.COMPLETED
    env.scope = await store.new_scope()
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, env.scope.snapshot_id)).extra_data = {}


async def record_deletion(env, store, bw, key):
    async with store.factory() as db:
        snapshot = await db.get(models.Snapshot, env.scope.snapshot_id)
    await env.worker._insert_snapshot_item_rows([bw._onedrive_tombstone_row(snapshot, store.tenant, gone(key))])


@pytest.mark.parametrize("cursor", [{}, CURSOR], ids=["first_backup", "from_a_cursor"])
async def test_a_second_turn_stores_what_changed_since_the_first(store, bw, monkeypatch, cursor):
    env = await setup_worker(store, bw, monkeypatch, [item(k) for k in ("same", "edited", "renamed", "emptied", "deleted")])
    async with store.factory.begin() as db:
        for row in await db.scalars(select(models.SnapshotItem)):
            row.folder_path = "/"
    assert await env.run() == (5, 5120)     # the first turn, stopped after its files
    await record_deletion(env, store, bw, "restored")

    rows = await list_and_store(env, store, bw, monkeypatch, [[
        item("same"), item("edited", 2, 2), item("renamed", 2, folder="/New", name="renamed-v2"),
        item("emptied", 2, 2, size=0), item("restored", 3, 3), *([gone("deleted")] if cursor else [])]], cursor)

    assert shown(rows) == {
        "same": ("same", "/", True, False), "edited": ("edited", "/", True, False),
        "renamed": ("renamed-v2", "/New", True, False), "emptied": ("emptied", "/", False, False),
        "restored": ("restored", "/", True, False), "deleted": ("deleted", "/", False, True)}
    assert rows["edited"].extra_data["onedrive_download_source"]["eTag"] == "edited,2"


@pytest.mark.parametrize("cursor", [{}, CURSOR], ids=["first_backup", "from_a_cursor"])
@pytest.mark.parametrize("pages,expected", [
    ([[item("a", 2, name="renamed")], [gone("a")]], ("a", "/", False, True)),
    ([[item("a", 2, 2, size=0)], [gone("a")]], ("a", "/", False, True)),
    ([[item("a", 2, 2), gone("a")]], ("a", "/", False, True)),
    ([[gone("a")], [item("a", 3)]], ("a", "/", True, False)),
    ([[item("a", 2)], [gone("a")], [item("a", 4, name="back")]], ("back", "/", True, False)),
    ([[item("a", 2)], [item("a", 3, folder="/New", name="twice")]], ("twice", "/New", True, False)),
], ids=["renamed_then_deleted", "emptied_then_deleted", "deleted_on_the_same_page", "deleted_then_restored",
        "deleted_and_back", "renamed_twice"])
async def test_the_last_entry_of_a_listing_decides(store, bw, monkeypatch, cursor, pages, expected):
    """Graph may list a file twice. Review 2026-12-24: live, then deleted, was stored as live in an uninterrupted run."""
    env = await setup_worker(store, bw, monkeypatch, [item("a")])
    await back_up_and_start_the_next_run(env, store)
    rows = await list_and_store(env, store, bw, monkeypatch, [[item("other")], *pages], cursor)
    assert shown(rows) == {"other": ("other", "/", True, False), "a": expected}


@pytest.mark.parametrize("bytes_from", ["a_download", "an_earlier_backup"])
async def test_a_file_deleted_while_its_part_is_read_stays_deleted_and_the_part_completes(store, bw, monkeypatch, bytes_from):
    """The turn that handed the parts out was cut off and lists the drive again. Review 2026-12-24: the part raised, and
    none of its files kept its bytes."""
    files = [item("a"), item("b")]
    env = await setup_worker(store, bw, monkeypatch, files)
    if bytes_from == "an_earlier_backup":
        await back_up_and_start_the_next_run(env, store)
        async with store.factory.begin() as db:
            for f in files:
                db.add(models.SnapshotItem(snapshot_id=env.scope.snapshot_id, tenant_id=store.tenant, name=f["name"],
                    backend_id=store.backend, external_id=f["id"], item_type="ONEDRIVE_FILE", extra_data={"raw": f}))
        await record_deletion(env, store, bw, "a")
    else:
        stream = env.worker._stream_graph_to_backend

        async def deleted_meanwhile(**kwargs):
            if kwargs["metadata"]["source_item_id"] == "a":
                await record_deletion(env, store, bw, "a")
            return await stream(**kwargs)
        env.worker._stream_graph_to_backend = deleted_meanwhile
    bw._bind_partition_lease(await add_partition(store, env.scope, files),
                             {"snapshot_id": env.scope.snapshot_id, "lease_token": 1})
    async with store.factory() as db:
        snapshot, resource, tenant = [await db.get(model, key) for model, key in ((models.Snapshot, env.scope.snapshot_id),
            (models.Resource, store.resource), (models.Tenant, store.tenant))]

    await env.worker._useronedrive_backup_files(env.graph, resource, snapshot, tenant, "drive-A", files)

    async with store.factory() as db:
        rows = await db.scalars(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == env.scope.snapshot_id))
        assert {r.external_id: (bool(r.blob_path), r.is_deleted) for r in rows} == {"a": (False, True), "b": (True, False)}
