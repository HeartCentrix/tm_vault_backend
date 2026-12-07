"""Recovery's OneDrive table asks for a file's content with the selected restore point's id. On an
incremental point an unchanged file's row belongs to the earlier full snapshot (browse shows it from
the sibling union), and /items/{id}, /content and /attachments returned 404 "Item not found"."""
from __future__ import annotations

import base64

import pytest
from fastapi import HTTPException
from sqlalchemy import text

import shared.models as models
from tests.integration.test_mail_snapshot_reuse_postgres import mail, _snapshot_api  # noqa: F401 (fixture)

pytestmark = pytest.mark.integration


async def _add(mail, sid, external_id, item_type="FILE", **kw):
    async with mail.factory.begin() as session:
        snap = await session.get(models.Snapshot, sid)
        tenant = (await session.get(models.Resource, snap.resource_id)).tenant_id
        row = models.SnapshotItem(snapshot_id=sid, tenant_id=tenant, item_type=item_type, backend_id=snap.backend_id,
                                  external_id=external_id, name=external_id, content_size=4, **kw)
        session.add(row)
    return row


def _inline(data=b"data"):
    return {"inline_b64": base64.b64encode(data).decode()}


async def _stamp(mail, sid):
    """A valid Recovery anchor: mail / archive reads go through restore_point instead of the union."""
    async with mail.factory.begin() as session:
        await session.execute(text("UPDATE snapshots SET inventory_stamp = 1 WHERE id = :s"), {"s": sid})


async def _missing(call):
    with pytest.raises(HTTPException) as exc:
        await call
    assert exc.value.status_code == 404


@pytest.mark.parametrize("item_type,anchored", [("FILE", False), ("ONEDRIVE_FILE", False), ("CALENDAR_EVENT", False),
                                               ("USER_CONTACT", False), ("EMAIL", False), ("EMAIL", True),
                                               ("ARCHIVE_ITEM", True)])
async def test_unchanged_item_of_an_earlier_snapshot_is_served_at_a_later_incremental_point(mail, item_type, anchored):
    api = _snapshot_api()
    full, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)
    if anchored:
        await _stamp(mail, full)
    unchanged = await _add(mail, full, "item-unchanged", item_type=item_type, extra_data=_inline(b"keep"))
    email = await _add(mail, full, "message-1", item_type="EMAIL", extra_data={"raw": {"subject": "s"}})
    await _add(mail, full, "message-1:att", item_type="EMAIL_ATTACHMENT",
               extra_data={"parent_item_id": "message-1", **_inline()})
    incremental, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)
    await _add(mail, incremental, "file-changed", extra_data=_inline())
    async with mail.factory() as db:
        from shared.snapshot_reuse import restore_point
        assert (await restore_point(db, incremental, [item_type]) is not None) == anchored
        assert (await api.get_snapshot_item_detail(str(incremental), str(unchanged.id), db)).id == str(unchanged.id)
        await api.get_item_content(str(incremental), str(unchanged.id), download=True, db=db)
        assert [a["name"] for a in await api.get_item_attachments(str(incremental), str(email.id), db)] == ["message-1:att"]


@pytest.mark.parametrize("anchored", [False, True])
async def test_items_not_visible_at_the_point_still_404(mail, anchored):
    api = _snapshot_api()
    alien, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)   # earlier, but another resource
    full, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)
    if anchored:
        await _stamp(mail, full)
    kind = "ARCHIVE_ITEM" if anchored else "FILE"
    superseded = await _add(mail, full, "file-edited", item_type=kind, extra_data=_inline())
    removed = await _add(mail, full, "file-removed", item_type=kind, extra_data=_inline())
    point, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)
    await _add(mail, point, "file-edited", item_type=kind, extra_data=_inline(b"new"))
    await _add(mail, point, "file-removed", item_type=kind, is_deleted=True)
    later, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)
    future = await _add(mail, later, "file-future", item_type=kind, extra_data=_inline())
    stranger = await _add(mail, alien, "file-stranger", item_type=kind, extra_data=_inline())
    async with mail.factory.begin() as session:
        other = models.Resource(tenant_id=stranger.tenant_id, type=models.ResourceType.USER_ONEDRIVE,
                                external_id="drive-beta", display_name="Other")
        session.add(other)
        await session.flush()
        await session.execute(text("UPDATE snapshots SET resource_id = :r WHERE id = :s"), {"r": other.id, "s": alien})
    async with mail.factory() as db:
        for item in (superseded, removed, future, stranger):
            await _missing(api.get_snapshot_item_detail(str(point), str(item.id), db))
            await _missing(api.get_item_content(str(point), str(item.id), download=True, db=db))
            await _missing(api.get_item_attachments(str(point), str(item.id), db))


async def _resource(mail, tenant, rtype, parent=None):
    async with mail.factory.begin() as session:
        res = models.Resource(tenant_id=tenant, type=rtype, external_id=f"{rtype.value}-{parent}",
                              display_name=rtype.value, parent_resource_id=parent)
        session.add(res)
        await session.flush()
        return res.id


async def _move(mail, sid, resource_id):
    async with mail.factory.begin() as session:
        await session.execute(text("UPDATE snapshots SET resource_id = :r WHERE id = :s"), {"r": resource_id, "s": sid})


async def _cross_resource_point(mail, child_type, via):
    """The user's Tier-2 child of ``child_type`` holds the rows; the selected point belongs to the
    ENTRA_USER parent or to another Tier-2 sibling. Returns (point, child snapshot creator)."""
    point, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)
    async with mail.factory() as session:
        own = await session.get(models.Resource, (await session.get(models.Snapshot, point)).resource_id)
    user = await _resource(mail, own.tenant_id, models.ResourceType.ENTRA_USER)
    async with mail.factory.begin() as session:
        await session.execute(text("UPDATE resources SET parent_resource_id = :p, type = :t WHERE id = :r"),
                              {"p": user, "t": child_type.name, "r": own.id})
    if via == "ENTRA_USER":
        await _move(mail, point, user)
    else:   # the user's Chats point, a chat-catalogue restore point
        await _move(mail, point, await _resource(mail, own.tenant_id, models.ResourceType.USER_CHATS, user))
        async with mail.factory.begin() as session:
            await session.execute(text("UPDATE snapshots SET extra_data = '{\"chat_inventory_format\": 1}' "
                                       "WHERE id = :s"), {"s": point})
    return point, own


@pytest.mark.parametrize("via", ["ENTRA_USER", "USER_CHATS"])
@pytest.mark.parametrize("item_type,child,anchored", [
    ("EMAIL", "USER_MAIL", False), ("EMAIL", "USER_MAIL", True), ("ARCHIVE_ITEM", "USER_ARCHIVE", True),
    ("FILE", "USER_ONEDRIVE", False), ("CALENDAR_EVENT", "USER_CALENDAR", False),
    ("USER_CONTACT", "USER_CONTACTS", False)])
async def test_item_browse_shows_from_the_users_other_resource_is_served(mail, item_type, child, anchored, via):
    """Browse of a point of another of the user's resources swaps to the Tier-2 child of the tab's type
    (snapshot-service _swap_resource, every run, no time cap); detail/content/attachments 404'd."""
    api = _snapshot_api()
    point, own = await _cross_resource_point(mail, models.ResourceType[child], via)
    full, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)        # the child's run, after the point
    if anchored:
        await _stamp(mail, full)
    shown = await _add(mail, full, "item-shown", item_type=item_type, extra_data=_inline(b"keep"))
    email = await _add(mail, full, "message-1", item_type="EMAIL", extra_data={"raw": {"subject": "s"}})
    att = await _add(mail, full, "message-1:att", item_type="EMAIL_ATTACHMENT", blob_path="mail/att",
                     extra_data={"parent_item_id": "message-1", **_inline()})
    async with mail.factory() as db:
        assert (await api.get_snapshot_item_detail(str(point), str(shown.id), db)).id == str(shown.id)
        await api.get_item_content(str(point), str(shown.id), download=True, db=db)
        if item_type == "EMAIL":
            assert [a["name"] for a in await api.get_item_attachments(str(point), str(email.id), db)] == ["message-1:att"]
            await api.get_item_content(str(point), str(att.id), download=True, db=db)


@pytest.mark.parametrize("anchored", [False, True])
async def test_other_resource_items_browse_does_not_show_still_404(mail, anchored):
    api = _snapshot_api()
    kind = "ARCHIVE_ITEM" if anchored else "EMAIL"
    child = models.ResourceType.USER_ARCHIVE if anchored else models.ResourceType.USER_MAIL
    point, own = await _cross_resource_point(mail, child, "USER_CHATS")
    full, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)
    if anchored:
        await _stamp(mail, full)
    superseded = await _add(mail, full, "item-edited", item_type=kind, extra_data=_inline())
    removed = await _add(mail, full, "item-removed", item_type=kind, extra_data=_inline())
    wrong_type = await _add(mail, full, "file-in-mail", item_type="FILE", extra_data=_inline())
    later, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)
    await _add(mail, later, "item-edited", item_type=kind, extra_data=_inline(b"new"))
    await _add(mail, later, "item-removed", item_type=kind, is_deleted=True)
    # The same type in a child of ANOTHER user: browse never swaps there.
    alien, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)
    stranger = await _add(mail, alien, "item-stranger", item_type=kind, extra_data=_inline())
    other_user = await _resource(mail, own.tenant_id, models.ResourceType.ENTRA_USER)
    await _move(mail, alien, await _resource(mail, own.tenant_id, child, other_user))
    async with mail.factory() as db:
        for item in (superseded, removed, wrong_type, stranger):
            await _missing(api.get_snapshot_item_detail(str(point), str(item.id), db))
            await _missing(api.get_item_content(str(point), str(item.id), download=True, db=db))
            await _missing(api.get_item_attachments(str(point), str(item.id), db))


async def test_other_resource_blob_is_read_with_the_rows_own_resource_context(mail, monkeypatch):
    """Shard and container candidates are per resource (type): the user's Mail row is read with the
    mail resource's context, not the Chats point's."""
    api = _snapshot_api()
    point, own = await _cross_resource_point(mail, models.ResourceType.USER_MAIL, "USER_CHATS")
    full, _ = await mail.snapshot(models.SnapshotStatus.COMPLETED)
    att = await _add(mail, full, "message-1:att", item_type="EMAIL_ATTACHMENT", blob_path="mail/att",
                     extra_data={"parent_item_id": "message-1"})
    seen = []

    async def _ctx(db, snapshot_id):
        seen.append(str(snapshot_id))
        return None, None, ()

    async def _blob(shard, tenant_id, candidates, blob_path):
        return b"bytes"

    monkeypatch.setattr(api, "_load_blob_context", _ctx)
    monkeypatch.setattr(api, "_download_item_blob", _blob)
    async with mail.factory() as db:
        await api.get_item_content(str(point), str(att.id), download=True, db=db)
    assert seen == [str(full)]
