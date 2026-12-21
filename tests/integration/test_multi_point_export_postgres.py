"""Repeated points, version picks and Graph IDs local to different resources."""
import pytest
from sqlalchemy import text

from shared import models
from tests.integration.test_folder_download_postgres import archive
from tests.integration.test_mail_overlay_postgres import db  # noqa: F401
from tests.integration.test_recovery_anchor_postgres import restore  # noqa: F401

pytestmark = pytest.mark.integration


async def check(db, restore, points, expected, *, folders=(), ids=(), excluded=()):
    selection = dict(snapshot_ids=list(map(str, points)), item_ids=list(ids),
                     folder_paths=list(folders), excluded_item_ids=list(excluded))
    async with db.factory() as session:
        fetched = await restore.fetch_snapshot_items(session, **selection)
        count = await restore.count_snapshot_items(session, **selection)
    streamed = [row async for batch in restore.stream_snapshot_items_by_group(
        db.factory, batch_size=1, **selection) for row in batch]
    assert sorted(r.blob_path for r in fetched) == sorted(expected)
    assert sorted(r.blob_path for r in streamed) == sorted(expected)
    assert count == len(expected)
    return fetched


async def test_drive_local_ids_survive_repeated_points_and_zip_collisions(db, restore, monkeypatch):
    import shared.database
    monkeypatch.setattr(shared.database, "async_session_factory", db.factory)
    a, b = [await db.resource(models.ResourceType.USER_ONEDRIVE) for _ in range(2)]
    old, _ = await db.snapshot(a, models.SnapshotStatus.COMPLETED)
    other, _ = await db.snapshot(b, models.SnapshotStatus.COMPLETED)
    new, _ = await db.snapshot(a, models.SnapshotStatus.COMPLETED)
    for sid, payload in [(old, "one"), (other, "two"), (new, "new")]:
        await db.item(sid, "same", "FILE", name="Report.txt", folder="Docs", size=3, blob=payload)
    for state in (models.SnapshotStatus.FAILED, models.SnapshotStatus.PENDING_DELETION):
        bad, _ = await db.snapshot(a, state)
        await db.item(bad, "same", "FILE", name="Report.txt", folder="Docs", size=3, blob="bad")
    tip, _ = await db.snapshot(a, models.SnapshotStatus.COMPLETED)
    for folders in ([], ["Docs"]):
        rows = await check(db, restore, [other, old, new, tip, tip], ["new", "two"], folders=folders)
        assert sorted((await archive(rows, tip)).values()) == [b"new", b"two"]
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshot_items SET is_deleted=true WHERE snapshot_id=:s"), {"s": new})
    await check(db, restore, [tip, other], ["two"])
    await check(db, restore, [old, other], ["one", "two"])


@pytest.mark.parametrize("stamp", [None, 1])
async def test_exact_versions_once_with_folder_overlap_and_exclusions(db, restore, stamp):
    resource = await db.resource()
    old, _ = await db.snapshot(resource, models.SnapshotStatus.COMPLETED, inventory_stamp=stamp)
    new, _ = await db.snapshot(resource, models.SnapshotStatus.COMPLETED, inventory_stamp=stamp)
    for sid, label in ((old, "old"), (new, "new")):
        await db.item(sid, "same", blob=label)
        await db.item(sid, "second", blob=label + "-second")
    async with db.factory() as session:
        ids = dict((await session.execute(text("SELECT blob_path, id::text FROM snapshot_items"))).all())
    picks = [new, old, new]
    versions = [ids["old"], ids["old"], ids["new"]]
    await check(db, restore, picks, ["old", "new"], ids=versions)
    await check(db, restore, picks, ["old", "new", "new-second"], ids=versions, folders=["Inbox"])
    await check(db, restore, picks, ["old", "new-second"], ids=versions,
                folders=["Inbox"], excluded=[ids["new"]])


async def test_item_type_is_part_of_identity_even_without_inventory_stamp(db, restore):
    rid = await db.resource()
    sid, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED)
    await db.item(sid, "same", "EMAIL", blob="mail")
    await db.item(sid, "same", "CALENDAR_EVENT", blob="meeting")
    await check(db, restore, [sid, sid], ["mail", "meeting"])


async def test_superseded_legacy_point_cannot_expand_old_folder_again(db, restore):
    rid = await db.resource()
    old, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED)
    await db.item(old, "old-only", blob="removed")
    await db.item(old, "picked", blob="explicit")
    new, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED, inventory_stamp=1)
    await db.item(new, "live", blob="current")
    async with db.factory() as session:
        picked = await session.scalar(text("SELECT id::text FROM snapshot_items WHERE external_id='picked'"))
    await check(db, restore, [old, new], ["explicit", "current"], ids=[picked], folders=["Inbox"])


async def test_automatic_calendar_master_expansion_only_reads_current_owner(db, restore):
    a, b = [await db.resource(models.ResourceType.USER_CALENDAR) for _ in range(2)]
    old, _ = await db.snapshot(a, models.SnapshotStatus.COMPLETED)
    other, _ = await db.snapshot(b, models.SnapshotStatus.COMPLETED)
    tip, _ = await db.snapshot(a, models.SnapshotStatus.COMPLETED)
    for sid, name in [(old, "previous"), (other, "foreign"), (tip, "owner")]:
        await db.item(sid, "master", "CALENDAR_EVENT", blob=name)
    await db.item(tip, "child", "CALENDAR_EVENT", blob="child", metadata={"raw": {"seriesMasterId": "master"}})
    async with db.factory() as session:
        picked = await session.scalar(text("SELECT id::text FROM snapshot_items WHERE external_id='child'"))
    streamed = [r.blob_path async for batch in restore.stream_snapshot_items_by_group(
        db.factory, list(map(str, [old, other, tip])), [picked], batch_size=1) for r in batch]
    assert sorted(streamed) == ["child", "owner"]


@pytest.mark.parametrize("only_parents", [True, False])
async def test_downloaded_eml_only_embeds_the_owning_mailboxes_attachment(db, restore, monkeypatch, only_parents):
    import asyncio
    import base64
    import io
    import sys
    import zipfile
    from email import policy
    from email.parser import BytesParser
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from shared.azure_storage import azure_storage_manager
    from tests.integration.test_folder_download_postgres import Store

    store = Store()
    store.ensure_container = AsyncMock()
    monkeypatch.setattr(azure_storage_manager, "get_default_shard", lambda: store)
    monkeypatch.setattr(azure_storage_manager, "get_shard_by_index", lambda i: store)
    monkeypatch.setattr(azure_storage_manager, "get_shard_for_resource", lambda *args: store)
    monkeypatch.setattr(sys.modules[type(restore).__module__], "async_session_factory", db.factory)
    restore._export_semaphore = asyncio.Semaphore(1)
    points = []
    for name in ("Alice", "Betty"):
        rid = await db.resource()
        sid, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED)
        points.append(str(sid))
        await db.item(sid, "same", "EMAIL", metadata={"raw": {"subject": name, "id": "same"}})
        await db.item(sid, "same::child", "EMAIL_ATTACHMENT", parent="same", folder=None, size=len(name),
                      name="report.txt", metadata={"parent_item_id": "same",
                                                   "inline_b64": base64.b64encode(name.encode()).decode()})
    async with db.factory() as session:
        rows = await restore.fetch_snapshot_items(session, points, [], folder_paths=["Inbox"] if only_parents else [])
        result = await restore.export_as_zip(session, rows, {"jobId": str(uuid4()), "snapshotIds": points},
                                             {"exportFormat": "EML"})
    assert result["exported_count"] == 2
    with zipfile.ZipFile(io.BytesIO(store.data)) as z:
        messages = [BytesParser(policy=policy.default).parsebytes(z.read(path))
                    for path in z.namelist() if path.endswith(".eml")]
    assert sorted(m["Subject"] for m in messages) == ["Alice", "Betty"]
    for msg in messages:
        assert [part.get_payload(decode=True) for part in msg.iter_attachments()] == [msg["Subject"].encode()]
