"""A OneDrive delta deletion is an is_deleted=true ONEDRIVE_FILE row (no blob) with the file's external_id.
Recovery and restore are newest-wins over every restore point up to the selected one: the newest row
decides, so the tombstone hides the file from that point on, and older points still show it."""
import pytest
from sqlalchemy import text

from tests.integration.test_mail_overlay_postgres import db, _load  # noqa: F401
from shared import models

pytestmark = pytest.mark.integration


async def _drive(db):
    rid = await db.resource(models.ResourceType.USER_ONEDRIVE)
    old, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED)
    for f in ("gone", "kept"):
        await db.item(old, f, "ONEDRIVE_FILE", folder="/Documents", blob=f"od/{f}", name=f"{f}.docx")
    new, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED)
    await db.item(new, "gone", "ONEDRIVE_FILE", folder="/Documents", name="gone.docx", size=0)
    await db.item(new, "added", "ONEDRIVE_FILE", folder="/Documents", blob="od/added", name="added.docx")
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshot_items SET is_deleted = true, blob_path = NULL "
                                   "WHERE snapshot_id = :s AND external_id = 'gone'"), {"s": new})
    return old, new


async def test_deleted_file_shows_at_older_points_and_not_from_its_deletion_on(db, monkeypatch):
    api = _load("onedrive_tombstone_api", "services/snapshot-service/main.py")
    monkeypatch.setattr(api, "_count_session_factory", db.factory)
    restore = _load("onedrive_tombstone_restore", "workers/restore-worker/main.py")
    worker = restore.RestoreWorker.__new__(restore.RestoreWorker)
    old, new = await _drive(db)
    seen = {}
    for point in (old, new):
        sid = str(point)
        async with db.factory() as session:
            listed = await api.list_snapshot_onedrive(sid, page=1, size=500, folder=None, search=None, sort=None,
                                                      createdSince=None, modifiedSince=None, db=session)
            folders = await api.get_snapshot_folders(snapshot_id=sid, item_type="ONEDRIVE_FILE", category=None,
                                                     page=1, size=50, db=session)
            ids = await api.list_onedrive_ids_by_prefix(sid, folder_prefix="/", db=session)
            names = dict((await session.execute(text("SELECT id::text, external_id FROM snapshot_items"))).all())
            fetched = await worker.fetch_snapshot_items(session, [sid], [])
            counted = await worker.count_snapshot_items(session, [sid], [])
        streamed = [i async for batch in worker.stream_snapshot_items_by_group(db.factory, [sid], []) for i in batch]
        content = listed["content"] if isinstance(listed, dict) else listed.content
        seen[point] = (sorted(i["externalId"] if isinstance(i, dict) else i.externalId for i in content),
                       [(f["path"], f["count"]) for f in folders["content"]],
                       sorted(names[i] for i in ids["ids"]),
                       sorted(i.external_id for i in fetched), sorted(i.external_id for i in streamed), counted)
    assert seen[old] == (["gone", "kept"], [("/Documents", 2)], ["gone", "kept"], ["gone", "kept"], ["gone", "kept"], 2)
    assert seen[new] == (["added", "kept"], [("/Documents", 2)], ["added", "kept"], ["added", "kept"], ["added", "kept"], 2)


async def test_mixed_delta_filters_never_resurrect_an_old_file(db, monkeypatch):
    api = _load("mixed_delta_api", "services/snapshot-service/main.py")
    monkeypatch.setattr(api, "_count_session_factory", db.factory)
    restore = _load("mixed_delta_restore", "workers/restore-worker/main.py")
    worker = restore.RestoreWorker.__new__(restore.RestoreWorker)
    first, delta = await _drive(db)
    await db.item(first, "moved", "ONEDRIVE_FILE", folder="/Documents", name="old.txt", blob="same")
    await db.item(delta, "moved", "ONEDRIVE_FILE", folder="/Archive/Sub", name="new.txt", blob="same")
    await db.item(first, "edited", "ONEDRIVE_FILE", folder="/Documents", blob="v1",
                  metadata={"raw": {"lastModifiedDateTime": "2025-06-01T00:00:00Z"}})
    await db.item(delta, "edited", "ONEDRIVE_FILE", folder="/Documents", blob="v2",
                  metadata={"raw": {"lastModifiedDateTime": "2020-06-01T00:00:00Z"}})
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshot_items SET folder_path=NULL "
                                   "WHERE snapshot_id=:sid AND is_deleted"), {"sid": delta})
    async with db.factory() as session:
        async def page(point, folder=None, search=None, since=None):
            return await api.list_snapshot_onedrive(str(point), page=1, size=50, folder=folder,
                search=search, sort=None, createdSince=None, modifiedSince=since, db=session)

        for sid, expected in [(first, {"gone": "od/gone", "kept": "od/kept", "edited": "v1", "moved": "same"}),
                              (delta, {"added": "od/added", "kept": "od/kept", "edited": "v2", "moved": "same"})]:
            items = await worker.fetch_snapshot_items(session, [str(sid)], [])
            assert {row.external_id: row.blob_path for row in items} == expected
            assert len(items) == len(expected)
        assert (await page(first, search="old.txt"))["totalElements"] == 1
        assert (await page(delta, search="old.txt"))["totalElements"] == 0
        assert (await page(delta, search="new.txt"))["totalElements"] == 1
        recent = await page(delta, search="edited", since="2024-01-01T00:00:00Z")
        assert recent["totalElements"] == 0 and recent["content"] == []
        documents = await page(delta, folder="/Documents")
        assert documents["totalElements"] == len(documents["content"]) == 3
        for prefix, expected in [("/Documents", {"added", "kept", "edited"}), ("/Archive", {"moved"})]:
            selected = await api.list_onedrive_ids_by_prefix(str(delta), folder_prefix=prefix, db=session)
            assert set(selected["ids"]) == {str(row.id) for row in items if row.external_id in expected}


async def test_search_treats_wildcard_characters_as_literal_file_name_text(db, monkeypatch):
    api = _load("literal_search_api", "services/snapshot-service/main.py")
    monkeypatch.setattr(api, "_count_session_factory", db.factory)
    rid = await db.resource(models.ResourceType.USER_ONEDRIVE)
    point, _ = await db.snapshot(rid, models.SnapshotStatus.COMPLETED)
    names = ["Q1_100%.txt", "Q1x1000.txt", r"Q1\final.txt"]
    for name in names:
        await db.item(point, name, "ONEDRIVE_FILE", name=name, folder="/Reports", blob=name)
    await db.item(point, "other", "ONEDRIVE_FILE", name=names[0], folder="/Other", blob="other")
    async with db.factory() as session:
        for term, expected in [("%", names[0]), ("_", names[0]), ("q1_100%", names[0]), ("\\", names[2])]:
            result = await api.list_snapshot_onedrive(str(point), page=1, size=50, folder="/Reports",
                search=term, sort=None, createdSince=None, modifiedSince=None, db=session)
            assert result["totalElements"] == 1
            assert [row.name for row in result["content"]] == [expected]
