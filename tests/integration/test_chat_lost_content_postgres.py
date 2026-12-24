"""A chat file whose bytes are gone from the backup storage: who notices, and when is it asked for again? Over the real
backup entry, the build's own resolver and the real readers; only the HTTP edge, the chat listing and the storage are fakes."""
from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace
from uuid import UUID

import pytest
from sqlalchemy import func, select, text

from shared import models
from shared.chat_capture_graph import StrictChatGraphSource
from test_chat_catalogue_entry_postgres import api, legacy_scope, source_adapter  # noqa: F401  (fixture)
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_chat_catalogue_reads import snapshot_api  # noqa: F401  (fixture)
from test_chat_certificate_lookup_postgres import Files, _files, _over_http
from test_chat_changed_only_postgres import Feed, msg, sliceable, stamp
from test_chat_page_links_postgres import _links, _shown, microsoft  # noqa: F401  (fixture)
from test_chat_reask_postgres import now, weekly

pytestmark = pytest.mark.integration
LINK = _links.TEAM + "/Shared%20Documents/plan.docx"


class Held(dict):
    """The stored objects; a lost one reads as None."""
    def __missing__(self, key):
        return None


@pytest.fixture
async def user(store, source_adapter, microsoft, monkeypatch):
    """A user with two chats; one message of "links" carries a file, stored by a COMPLETED backup."""
    source, storage, feed = source_adapter.source, Files(store.backend), Feed(source_adapter.source)
    storage.objects = Held()
    source.chats[:] = [{"id": "links", "topic": "Links"}]
    source.messages["links"] = [{**msg(n), "chatId": "links"} for n in (1, 2)]
    source.messages["links"][1]["attachments"] = [
        {"id": "plan", "contentType": "reference", "contentUrl": LINK, "name": "plan.docx"}]
    sliceable(source)
    one, single = source.get_message, []

    async def get_message(chat_id, message_id):
        single.append(message_id)
        return await one(chat_id, message_id)
    source.get_message = get_message
    state = SimpleNamespace(source=source, storage=storage, edge=microsoft, scopes=[], single=single, message=source.messages["links"][1])

    def serve(answer=None):
        found = answer or {"id": "plan", "name": "plan.docx", "file": {}, "eTag": "v1", "size": 5, "webUrl": LINK,
            "parentReference": {"driveId": "d"}, "@microsoft.graph.downloadUrl": f"https://{_links.MY}/download"}
        microsoft.answers["driveItem", LINK] = microsoft.answers["graph", "/drives/d/items/plan"] = found

    async def latest(chat_id):
        return max(datetime.fromisoformat(m["lastModifiedDateTime"].replace("Z", "+00:00")) for m in source.messages[chat_id])

    async def unpaused(*args, **kwargs):
        return None
    source.latest_message_change = latest
    monkeypatch.setattr(StrictChatGraphSource, "_pause", unpaused)
    first = [await legacy_scope(store)]
    async with _links.reader("pool-app") as real:
        async def run(*changed, **options):
            _over_http(source, real)
            for cache in (real._site_drives, real._foreign_hosts, real._share_sites):
                cache.clear()
            microsoft.asked.clear(), source.message_calls.clear(), single.clear()
            feed.queue[:] = [list(changed)]
            scope = first.pop() if first else await store.new_scope()
            state.scopes.append(scope)
            state.result = await api().run_chat_catalogue_resource(resource_id=scope.resource_id, snapshot_id=scope.snapshot_id,
                writer_enabled=True, graph_client=object(), session_factory=store.factory, storage=storage, concurrency=1, **options)
            async with store.factory.begin() as session:
                (await session.get(models.Snapshot, scope.snapshot_id)).status = (
                    models.SnapshotStatus.COMPLETED if state.result["outcome"] == "complete" else models.SnapshotStatus.PARTIAL)
            state.files = await _files(store, scope, storage)
            return scope
        state.run, state.serve = run, serve
        serve()
        await run()
        assert state.result["outcome"] == "complete" and state.files == {"plan": (b"bytes", None, None)}
        yield state


def edited(user):
    user.message.update(body={"contentType": "html", "content": "edited"}, lastModifiedDateTime=stamp(now()), etag="edited")
    return dict(user.message)


@pytest.mark.parametrize("route", ["message edited", "weekly check", "weekly check, slices off", "full backup"])
async def test_a_file_missing_in_the_storage_is_downloaded_again_when_its_message_is_read(user, monkeypatch, route):
    user.storage.objects.clear()
    if "weekly" in route:
        weekly(monkeypatch, 0 if "off" in route else None)
    await user.run(*([edited(user)] if "edited" in route else []), full_backup="full" in route)
    assert user.result["outcome"] == "complete", user.result["failure_reason"]
    assert user.files == {"plan": (b"bytes", None, None)}


async def marks(store):
    async with store.factory() as session:
        return {(pin.object_id, pin.owner_kind) for pin in await session.scalars(select(models.ChatCataloguePin))}


async def download(store, user, snapshot_api, monkeypatch):
    """The customer opens the file of the newest backup: its bytes, or the reader's own error."""
    from shared.storage.router import router
    monkeypatch.setattr(router, "get_store_by_id", user.storage.get_store_by_id)
    monkeypatch.setattr(snapshot_api, "async_session_factory", store.factory)
    snapshot_id = user.scopes[-1].snapshot_id
    async with store.factory.begin() as db:
        from shared.snapshot_reuse import items_snapshot_id
        held_by = await items_snapshot_id(db, snapshot_id)
        item = await db.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == held_by,
                                                                 models.SnapshotItem.item_type == "CHAT_ATTACHMENT"))
        response = await snapshot_api.get_item_content(str(held_by), str(item.id), download=False, db=db)
    return b"".join([part async for part in response.body_iterator])


async def failed_download(*args):
    with pytest.raises(Exception, match="missing from storage|checksum|size|length"):
        await download(*args)


def asked(user):
    return [question for question in user.edge.asked if question[0] == "driveItem"]


@pytest.mark.parametrize("damage", ["missing", "other bytes", "cut short"])
async def test_a_file_a_download_did_not_get_is_stored_again_by_the_next_backup(store, user, snapshot_api, monkeypatch, damage):
    """Nothing changed in the chat: only the message with the lost file is read, once."""
    (place, _), = user.storage.objects.items()
    user.storage.objects.pop(place)
    if damage != "missing":
        user.storage.objects[place] = b"BYTES" if damage == "other bytes" else b"by"
    await failed_download(store, user, snapshot_api, monkeypatch)
    lost, = await marks(store)
    assert lost == (UUID(place[1].rsplit("/", 1)[1]), "suspect")
    await user.run()
    assert user.result["outcome"] == "complete", user.result["failure_reason"]
    assert user.single == [user.message["id"]] and user.source.message_calls == [] and asked(user) == [("driveItem", LINK)]
    assert user.files == {"plan": (b"bytes", None, None)} and await marks(store) == {(lost[0], "lost")}
    assert await download(store, user, snapshot_api, monkeypatch) == b"bytes"
    await user.run()   # and that was it: the older backups keep the mark, this file is as any other
    assert user.result["outcome"] == "complete" and user.single == [] and asked(user) == []


async def test_a_download_that_failed_for_another_reason_changes_nothing(store, user, snapshot_api, monkeypatch):
    """The storage did not answer the reader; the next backup finds the bytes intact, although Microsoft lost the file."""
    async def unreachable(*args):
        raise OSError("size unknown: storage unreachable")
        yield
    before, objects = user.files, dict(user.storage.objects)
    with monkeypatch.context() as broken:
        broken.setattr(type(user.storage), "download_stream", unreachable)
        await failed_download(store, user, snapshot_api, monkeypatch)
        assert {kind for _, kind in await marks(store)} == {"suspect"}
        await user.run()   # still unreachable: nothing is known, nothing is asked
        assert user.result["outcome"] == "complete" and user.single == [] and {k for _, k in await marks(store)} == {"suspect"}
    user.serve(_links.MISSING)
    await user.run()
    assert user.result["outcome"] == "complete" and user.single == [] and asked(user) == []
    assert user.files == before and dict(user.storage.objects) == objects and await marks(store) == set()


async def test_a_lost_file_microsoft_no_longer_has_is_a_named_note(store, user, snapshot_api, monkeypatch):
    user.storage.objects.clear()
    await failed_download(store, user, snapshot_api, monkeypatch)
    user.serve(_links.MISSING)
    noted = {"plan": (None, {"reason": "stored_copy_lost", "http_status": 404, "code": "itemNotFound", "link_readings": 1}, None)}
    scope = await user.run()
    assert user.result["outcome"] == "complete" and user.files == noted, user.result["failure_reason"]
    shown, = (await _shown(store, scope))["reasons"]
    assert (shown["reason"], shown["side"], shown["files"]) == ("stored_copy_lost", "backup", 1) and "backup storage" in shown["text"]
    await user.run()
    assert user.result["outcome"] == "complete" and user.single == [] and user.files == noted
    weekly(monkeypatch)   # still asked for as any other recorded file
    await user.run()
    assert user.result["outcome"] == "complete" and asked(user) and user.files == noted
    user.serve()
    await user.run()
    assert user.result["outcome"] == "complete" and user.files == {"plan": (b"bytes", None, None)}


@pytest.mark.parametrize("answer", [(503, "serviceNotAvailable"), (403, "accessDenied")])
async def test_a_lost_file_microsoft_does_not_hand_out_now_is_asked_for_by_every_run(store, user, snapshot_api, monkeypatch, answer):
    """The chat stays complete with what it has; the loss stays known."""
    user.storage.objects.clear()
    await failed_download(store, user, snapshot_api, monkeypatch)
    user.serve(answer)
    for _ in range(2):
        await user.run()
        assert user.result["outcome"] == "complete" and asked(user), user.result["failure_reason"]
    user.serve()
    await user.run()
    assert user.result["outcome"] == "complete" and user.files == {"plan": (b"bytes", None, None)}


async def test_the_same_lost_bytes_in_another_chat_are_stored_again_too(store, user, snapshot_api, monkeypatch):
    """One stored object serves every chat that holds the file: known lost once, asked for wherever it is missing."""
    user.source.chats.append({"id": "other", "topic": "Other"})
    user.source.messages["other"] = [{**msg(7), "chatId": "other", "attachments": list(user.message["attachments"])}]
    await user.run()
    assert user.result["outcome"] == "complete" and len(user.storage.objects) == 1
    user.storage.objects.clear()
    await failed_download(store, user, snapshot_api, monkeypatch)
    await user.run()
    assert user.result["outcome"] == "complete" and sorted(user.single) == sorted([user.message["id"], msg(7)["id"]])
    async with store.factory() as session:
        held = (await session.execute(select(models.ChatItemVersion.chat_id, models.ChatItemVersion.content)
            .join(models.ChatInventoryItem, models.ChatInventoryItem.version_id == models.ChatItemVersion.id)
            .join(models.SnapshotChatInventory, models.SnapshotChatInventory.inventory_id == models.ChatInventoryItem.inventory_id)
            .where(models.SnapshotChatInventory.snapshot_id == user.scopes[-1].snapshot_id,
                   models.ChatItemVersion.item_type == "CHAT_ATTACHMENT"))).all()
    assert {chat: user.storage.objects[content["container"], content["path"]] for chat, content in held} == {
        "links": b"bytes", "other": b"bytes"}


async def test_a_mark_holds_no_object_and_goes_with_it(store, user, snapshot_api, monkeypatch):
    from shared.chat_catalogue_gc import collect_chat_catalogue
    user.storage.objects.clear()
    await failed_download(store, user, snapshot_api, monkeypatch)
    lost, = await marks(store)
    await user.run()
    async with store.factory.begin() as session:   # the backups from before the loss expire
        old = [scope.snapshot_id for scope in user.scopes[:-1]]
        for table in ("snapshot_items", "snapshot_chat_inventories"):
            await session.execute(text(f"DELETE FROM {table} WHERE snapshot_id = ANY(:ids)"), {"ids": old})

    async def delete(container, path):
        user.storage.objects.pop((container, path), None)
    user.storage.delete = delete
    for _ in range(3):
        await collect_chat_catalogue(session_factory=store.factory, storage=user.storage)
    async with store.factory() as session:
        assert (await session.get(models.ChatBlobObject, lost[0])).state == "DELETED"
        assert await session.scalar(select(func.count()).select_from(models.ChatCataloguePin)) == 0
    assert list(user.storage.objects.values()) == [b"bytes"]
