"""A chat file whose bytes are gone from the backup storage: who notices, and when is it asked for again? Over the real
backup entry, the build's own resolver and the real readers; only the HTTP edge, the chat listing and the storage are fakes."""
from __future__ import annotations

import asyncio
from datetime import datetime
import time
from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx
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


def file(name, link, content="bytes"):
    """What Graph says about a file; its download address hands out ``content``."""
    return {"id": name, "name": f"{name}.docx", "file": {}, "eTag": f"v-{content}", "size": len(content), "webUrl": link,
            "parentReference": {"driveId": "d"}, "@microsoft.graph.downloadUrl": f"https://{_links.MY}/content/{content}"}


@pytest.fixture
async def user(store, source_adapter, microsoft, monkeypatch):
    """A user with two chats, stored by a COMPLETED backup: "links" with one file, "more" with another one, which only is
    there as every real container has other objects than a lost one."""
    source, storage, feed = source_adapter.source, Files(store.backend), Feed(source_adapter.source)
    storage.objects = Held()
    source.chats[:] = [{"id": "links", "topic": "Links"}, {"id": "more", "topic": "More"}]
    source.messages["links"] = [{**msg(n), "chatId": "links"} for n in (1, 2)]
    attached = lambda name, link: [{"id": name, "contentType": "reference", "contentUrl": link, "name": f"{name}.docx"}]
    source.messages["links"][1]["attachments"] = attached("plan", LINK)
    more = LINK.replace("plan", "notes")
    source.messages["more"] = [{**msg(3), "chatId": "more", "attachments": attached("notes", more)}]
    microsoft.answers["driveItem", more] = microsoft.answers["graph", "/drives/d/items/notes"] = file("notes", more, "notes")
    sliceable(source)
    one, single, answered = source.get_message, [], type(microsoft).__call__

    def edge(self, request):
        if request.url.path.startswith("/content/"):
            return httpx.Response(200, content=request.url.path.removeprefix("/content/").encode())
        return answered(self, request)
    monkeypatch.setattr(type(microsoft), "__call__", edge)

    async def get_message(chat_id, message_id):
        single.append(message_id)
        return await one(chat_id, message_id)
    source.get_message = get_message
    state = SimpleNamespace(source=source, storage=storage, edge=microsoft, scopes=[], single=single, message=source.messages["links"][1])

    def serve(answer=None):
        microsoft.answers["driveItem", LINK] = microsoft.answers["graph", "/drives/d/items/plan"] = answer or file("plan", LINK)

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
        assert state.result["outcome"] == "complete" and state.files == STORED
        state.place, = (place for place, data in storage.objects.items() if data == b"bytes")
        yield state


STORED = {"plan": (b"bytes", None, None)}


def complete(user, files=None):
    assert user.result["outcome"] == "complete", user.result["failure_reason"]
    assert files is None or user.files == files


def edited(user):
    user.message.update(body={"contentType": "html", "content": "edited"}, lastModifiedDateTime=stamp(now()), etag="edited")
    return dict(user.message)


async def clean_up(store, user):
    """The scheduler's clean-up pass."""
    from shared.chat_catalogue_gc import collect_chat_catalogue

    async def delete(container, path):
        user.storage.objects.pop((container, path), None)
    user.storage.delete = delete
    await collect_chat_catalogue(session_factory=store.factory, storage=user.storage)


async def marks(store):
    async with store.factory() as session:
        return {(pin.object_id, pin.owner_kind) for pin in await session.scalars(select(models.ChatCataloguePin))}


async def due_again(store, hours=25):
    """So much later."""
    async with store.factory.begin() as session:
        await session.execute(text(f"UPDATE chat_catalogue_pins SET created_at = created_at - interval '{hours} hours'"))


async def kinds(store):
    return sorted(kind for _, kind in await marks(store))


async def download(store, user, snapshot_api, monkeypatch, scope=None):
    """The customer opens the file of a backup, the newest unless ``scope`` says so: its bytes, or the reader's own error."""
    from shared.storage.router import router
    monkeypatch.setattr(router, "get_store_by_id", user.storage.get_store_by_id)
    monkeypatch.setattr(snapshot_api, "async_session_factory", store.factory)
    snapshot_id = (scope or user.scopes[-1]).snapshot_id
    async with store.factory.begin() as db:
        from shared.snapshot_reuse import items_snapshot_id
        held_by = await items_snapshot_id(db, snapshot_id)
        item = await db.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == held_by,
            models.SnapshotItem.item_type == "CHAT_ATTACHMENT", models.SnapshotItem.name == "plan.docx"))
        response = await snapshot_api.get_item_content(str(held_by), str(item.id), download=False, db=db)
    return b"".join([part async for part in response.body_iterator])


async def failed_download(*args):
    with pytest.raises(Exception, match="missing from storage|checksum|size|length"):
        await download(*args)


@pytest.fixture
async def lost(store, user, snapshot_api, monkeypatch):
    """The file's object is gone, a download noticed it, and the clean-up pass has asked the storage."""
    del user.storage.objects[user.place]
    await failed_download(store, user, snapshot_api, monkeypatch)
    await clean_up(store, user)
    assert await kinds(store) == ["lost"]
    return user


def asked(user):
    return [question for question in user.edge.asked if question[0] == "driveItem"]


@pytest.mark.parametrize("route", ["message edited", "weekly check", "weekly check, slices off", "full backup"])
async def test_a_file_missing_in_the_storage_is_downloaded_again_when_its_message_is_read(store, user, monkeypatch, route):
    del user.storage.objects[user.place]
    if "weekly" in route:
        weekly(monkeypatch, 0 if "off" in route else None)
    await user.run(*([edited(user)] if "edited" in route else []), full_backup="full" in route)
    complete(user, STORED)
    assert user.storage.objects[user.place] == b"bytes" and await kinds(store) == []


@pytest.mark.parametrize("damage", ["missing", "other bytes", "cut short"])
async def test_a_file_a_download_did_not_get_is_stored_again_by_the_next_backup(store, user, snapshot_api, monkeypatch, damage):
    """Nothing changed in the chat: only the message with the lost file is read, once. The bytes go back to their own place, so
    the backups from before the loss give the file again too."""
    user.storage.objects.pop(user.place)
    if damage != "missing":
        user.storage.objects[user.place] = b"BYTES" if damage == "other bytes" else b"by"
    await failed_download(store, user, snapshot_api, monkeypatch)
    lost = UUID(user.place[1].rsplit("/", 1)[1])
    assert await marks(store) == {(lost, "suspect")}
    await clean_up(store, user)
    assert await marks(store) == {(lost, "lost")}
    await user.run()
    complete(user, STORED)
    assert user.single == [user.message["id"]] and user.source.message_calls == [] and asked(user) == [("driveItem", LINK)]
    assert await marks(store) == set() and user.storage.objects[user.place] == b"bytes" and len(user.storage.objects) == 2
    for scope in user.scopes:
        assert await download(store, user, snapshot_api, monkeypatch, scope) == b"bytes"
    await user.run()
    complete(user)
    assert user.single == [] and asked(user) == []


async def test_a_backup_never_asks_the_storage_about_a_suspicion(store, user, snapshot_api, monkeypatch):
    """That is the clean-up's work: a storage that does not answer must not make every user's backup wait."""
    del user.storage.objects[user.place]
    await failed_download(store, user, snapshot_api, monkeypatch)
    waited = []

    async def hangs(self, container, path):
        waited.append(path)
        await asyncio.sleep(0.5)
        raise OSError("storage does not answer")
    monkeypatch.setattr(type(user.storage), "get_properties", hangs)
    await user.run()
    complete(user)
    assert waited == [] and user.single == [] and await kinds(store) == ["suspect"]


class Volumes:
    """Several storages behind one router; each answers by its own function."""
    kind = "azure_blob"

    def __init__(self, **answers):
        self.answers, self.asked = answers, []

    def get_store_by_id(self, backend):
        return SimpleNamespace(kind=self.kind, backend_id=backend, get_properties=lambda c, p: self.head(str(backend), p),
                               download_stream=lambda c, p: self.read(str(backend), p))

    async def head(self, backend, path):
        self.asked.append((backend, path))
        return await self.answers[backend](path)

    async def read(self, backend, path):
        yield b"abc"


async def suspected(store, *backends, each=3):
    """{backend: [object ids]}, all suspected, oldest first."""
    import hashlib
    from shared.chat_capture_storage import suspect_content
    made = {}
    for backend in backends:
        async with store.factory.begin() as session:
            if await session.get(models.StorageBackend, backend) is None:
                like = await session.get(models.StorageBackend, store.backend)
                session.add(models.StorageBackend(**{c.key: getattr(like, c.key) for c in models.StorageBackend.__table__.columns
                                                     if c.key not in ("id", "name", "is_default")}, id=backend, name=str(backend)))
                await session.flush()
            for _ in range(each):
                one = uuid4()
                made.setdefault(str(backend), []).append(one)
                session.add(models.ChatBlobObject(id=one, tenant_id=store.tenant, backend_id=backend, container="c", state="LIVE",
                    path=f"chat-catalogue/v1/{one}", sha256=hashlib.sha256(b"abc").hexdigest(), size=3))
        for one in made[str(backend)]:
            await suspect_content(store.factory, one)
    return made


async def test_the_clean_up_leaves_a_storage_that_does_not_answer_after_one_question(store, monkeypatch):
    from shared import chat_capture_storage as storage_module
    dead, slow, fine = uuid4(), uuid4(), uuid4()
    made = await suspected(store, dead, slow, fine)

    async def unreachable(path):
        raise OSError("connection refused")

    async def hangs(path):
        await asyncio.sleep(60)

    async def there(path):
        return object()
    monkeypatch.setattr(storage_module, "STORAGE_ANSWER_SECONDS", 0.1)
    volumes = Volumes(**{str(dead): unreachable, str(slow): hangs, str(fine): there})
    began = time.monotonic()
    await storage_module.settle_content_marks(store.factory, volumes)
    assert time.monotonic() - began < 5
    assert sorted(backend for backend, _ in volumes.asked) == sorted([str(dead), str(slow), *[str(fine)] * 3])
    assert {one for one, _ in await marks(store)} == {*made[str(dead)], *made[str(slow)]}   # the healthy storage's are settled
    volumes.asked.clear()
    await storage_module.settle_content_marks(store.factory, volumes)   # the next pass starts with another object
    again = [path for backend, path in volumes.asked if backend == str(dead)]
    assert len(again) == 1 and again != [f"chat-catalogue/v1/{made[str(dead)][0]}"]


async def test_objects_that_can_never_be_read_do_not_hide_a_loss_that_is_over(store):
    """The storage is fine but for these: each stops one pass. More of them than there are passes in an hour."""
    from shared.chat_capture_storage import settle_content_marks
    ids = (await suspected(store, store.backend, each=15))[str(store.backend)]
    async with store.factory.begin() as session:   # known as lost for a day, and back in the storage since
        await session.execute(text("UPDATE chat_catalogue_pins SET owner_kind = 'lost' WHERE id = :id"), {"id": ids[14]})

    async def there(path):
        return object()
    volumes = Volumes(**{str(store.backend): there})

    async def broken(backend, path):
        if str(ids[14]) not in path:
            raise OSError("this object's volume is broken")
        yield b"abc"
    volumes.read = broken
    for n in range(20):
        if n == 12:
            await due_again(store, hours=1)   # the first ones are due again
        await settle_content_marks(store.factory, volumes)
        if n == 0:   # by age, whatever they are
            assert (ids[14], "lost") in await marks(store)
    assert await marks(store) == {(one, "suspect") for one in ids[:14]}


async def test_an_error_of_the_database_ends_the_pass(store, monkeypatch):
    from sqlalchemy.exc import OperationalError
    from shared import chat_capture_storage as storage_module
    await suspected(store, store.backend, each=2)
    asked = []

    async def disconnected(*args):
        asked.append(args)
        raise OperationalError("select", {}, Exception("connection lost"))
    monkeypatch.setattr(storage_module, "prove_content_lost", disconnected)
    with pytest.raises(OperationalError):
        await storage_module.settle_content_marks(store.factory, Volumes())
    assert len(asked) == 1


async def test_a_container_that_is_away_does_not_hold_up_the_others_of_its_storage(store):
    """Several tenants share a storage; one whole container is gone, and none of its objects can be proven lost."""
    from shared.chat_capture_storage import settle_content_marks
    ids = (await suspected(store, store.backend, each=4))[str(store.backend)]
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_blob_objects SET container = 'gone' WHERE id = ANY(:ids)"), {"ids": ids[:3]})

    async def answer(path):
        return object() if path.endswith(str(ids[3])) else None
    volumes = Volumes(**{str(store.backend): answer})
    await settle_content_marks(store.factory, volumes)
    assert await marks(store) == {(one, "suspect") for one in ids[:3]}
    volumes.asked.clear()
    await settle_content_marks(store.factory, volumes)   # not on every pass
    assert volumes.asked == []


async def test_known_losses_nearby_do_not_hide_that_the_container_is_there(store):
    """Four objects on each side are asked for: those known lost cannot tell a loss from a container that is away."""
    from shared.chat_capture_storage import prove_content_lost
    ids = sorted((await suspected(store, store.backend, each=12))[str(store.backend)], key=str)

    async def answer(path):
        return object() if path.endswith(str(ids[0])) else None
    volumes = Volumes(**{str(store.backend): answer})
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_catalogue_pins SET owner_kind = 'lost' WHERE id = ANY(:ids)"), {"ids": ids[1:11]})
    assert await prove_content_lost(store.factory, volumes, ids[11])
    async with store.factory.begin() as session:   # deleted on purpose, maybe not yet everywhere: no witness
        await session.execute(text("UPDATE chat_blob_objects SET state = 'DELETED' WHERE id = :id"), {"id": ids[0]})
    with pytest.raises(Exception, match="stored objects of this container"):
        await prove_content_lost(store.factory, volumes, ids[11])


async def test_a_file_no_pass_can_read_to_its_end_waits_a_day(store):
    from shared.chat_capture_storage import settle_content_marks
    ids = (await suspected(store, store.backend, each=2))[str(store.backend)]
    volumes = Volumes(**{str(store.backend): lambda path: there()})

    async def there():
        return object()

    async def endless(backend, path):
        volumes.asked.append(path)
        while str(ids[0]) in path:
            await asyncio.sleep(0.01)
            yield b"abc"
        yield b"abc"
    volumes.read = endless
    await settle_content_marks(store.factory, volumes, seconds=0.5)
    assert len(await marks(store)) == 2   # the pass is over
    await settle_content_marks(store.factory, volumes, seconds=0.5)
    assert await marks(store) == {(ids[0], "suspect")}   # the next one starts behind it
    volumes.asked.clear()
    for hours in (0, 23):
        await due_again(store, hours=hours)
        await settle_content_marks(store.factory, volumes, seconds=0.5)
        assert volumes.asked == []   # and does not read it again and again


async def test_the_clean_up_is_bounded_in_number_and_time(store):
    from shared.chat_capture_storage import settle_content_marks

    async def there(path):
        await asyncio.sleep(0.05)
        return object()
    await suspected(store, store.backend, each=6)
    volumes = Volumes(**{str(store.backend): there})
    await settle_content_marks(store.factory, volumes, limit=2)
    assert len(volumes.asked) == 2 and len(await marks(store)) == 4
    await settle_content_marks(store.factory, volumes, seconds=0.12)
    assert 1 <= len(volumes.asked) - 2 <= 3 and await marks(store)
    await settle_content_marks(store.factory, volumes)
    assert await marks(store) == set()


async def test_a_download_that_failed_for_another_reason_changes_nothing(store, user, snapshot_api, monkeypatch):
    """The storage did not answer the reader; the clean-up finds the bytes intact, although Microsoft lost the file."""
    async def unreachable(*args):
        raise OSError("size unknown: storage unreachable")
        yield
    before, objects = user.files, dict(user.storage.objects)
    with monkeypatch.context() as broken:
        broken.setattr(type(user.storage), "download_stream", unreachable)
        await failed_download(store, user, snapshot_api, monkeypatch)
        await clean_up(store, user)
        assert await kinds(store) == ["suspect"]
    user.serve(_links.MISSING)
    await clean_up(store, user)
    assert await kinds(store) == ["suspect"]   # an object that could not be read waits an hour
    await due_again(store, hours=1)
    await clean_up(store, user)
    assert await kinds(store) == []
    await user.run()
    complete(user, before)
    assert user.single == [] and asked(user) == [] and dict(user.storage.objects) == objects


@pytest.mark.parametrize("found_by", ["weekly check", "download"])
async def test_a_container_that_is_missing_as_a_whole_is_storage_trouble_not_a_loss(store, user, snapshot_api, monkeypatch, found_by):
    """Deleted and restored later, a wrong bucket name: "no such object" for good content. As before: PARTIAL while it lasts,
    nothing is fetched or stored a second time, and all is well when it is back."""
    kept = dict(user.storage.objects)
    user.storage.objects.clear()
    if found_by == "download":
        await failed_download(store, user, snapshot_api, monkeypatch)
        await clean_up(store, user)
        assert await kinds(store) == ["suspect"]
    weekly(monkeypatch)
    uploads = len(user.storage.uploads)
    await user.run()
    assert user.result["outcome"] == "partial" and len(user.storage.uploads) == uploads and "lost" not in await kinds(store)
    user.storage.objects.update(kept)
    await user.run()
    complete(user, STORED)
    await due_again(store)
    await clean_up(store, user)
    assert await kinds(store) == [] and dict(user.storage.objects) == kept


async def test_an_object_that_is_back_is_no_loss_any_more(store, lost):
    lost.storage.objects[lost.place] = b"bytes"
    await clean_up(store, lost)
    assert await kinds(store) == ["lost"]   # a lost object is looked at once a day
    await due_again(store)
    await clean_up(store, lost)
    assert await kinds(store) == []


async def test_a_saved_copy_that_is_back_stays_when_microsoft_has_no_file_any_more(store, lost):
    """The storage is asked once more before the file is given up."""
    lost.storage.objects[lost.place] = b"bytes"
    lost.serve(_links.MISSING)
    await lost.run()
    complete(lost, STORED)
    assert asked(lost) and await kinds(store) == []


async def test_a_storage_that_does_not_answer_then_gives_nothing_up(store, lost, monkeypatch):
    lost.serve(_links.MISSING)
    with monkeypatch.context() as broken:
        async def unreachable(self, container, path):
            raise OSError("storage does not answer")
        broken.setattr(type(lost.storage), "get_properties", unreachable)
        await lost.run()
    complete(lost, {"plan": (None, None, None)})   # as recorded before, no note
    assert await kinds(store) == ["lost"]


async def test_a_lost_file_microsoft_no_longer_has_is_a_named_note(store, lost, monkeypatch):
    user = lost
    user.serve(_links.MISSING)
    noted = {"plan": (None, {"reason": "stored_copy_lost", "http_status": 404, "code": "itemNotFound", "link_readings": 1}, None)}
    scope = await user.run()
    complete(user, noted)
    shown, = (await _shown(store, scope))["reasons"]
    assert (shown["reason"], shown["side"], shown["files"]) == ("stored_copy_lost", "backup", 1) and "backup storage" in shown["text"]
    await user.run()
    complete(user, noted)
    assert user.single == []
    weekly(monkeypatch)   # still asked for as any other recorded file
    await user.run()
    complete(user, noted)
    assert asked(user)
    user.serve()
    await user.run()
    complete(user, STORED)
    assert user.storage.objects[user.place] == b"bytes" and await kinds(store) == []


@pytest.mark.parametrize("messages", [1, 60])
@pytest.mark.parametrize("refusal", [(403, "accessDenied"), (423, "notAllowed", "resourceLocked")])
async def test_a_lost_file_microsoft_refuses_is_named_at_once_and_asked_for_weekly(store, user, snapshot_api, monkeypatch, refusal, messages):
    """Not one read of every such message, or of the whole chat (more than 50), on every run, and not without a word."""
    held = user.message["attachments"]
    user.source.messages["links"][:] = [{**msg(100 + n), "chatId": "links", "attachments": held} for n in range(messages)]
    await user.run(full_backup=True)
    del user.storage.objects[user.place]
    await failed_download(store, user, snapshot_api, monkeypatch)
    await clean_up(store, user)
    user.serve(refusal)
    await user.run()
    complete(user)
    assert (user.files["plan"][0], user.files["plan"][1]["reason"], user.files["plan"][1]["http_status"]) == (None, "stored_copy_lost", refusal[0])
    noted = user.files
    for _ in range(2):
        await user.run()
        complete(user, noted)
        assert user.single == [] and user.source.message_calls == [] and asked(user) == []
    user.serve()
    weekly(monkeypatch)
    await user.run()
    complete(user, STORED)


@pytest.mark.parametrize("answer", [(503, "serviceNotAvailable"), *((status, code, inner, {"Retry-After": "120"}) for status, code, inner in (
    (429, "activityLimitReached", None), (403, "accessDenied", None), (404, "itemNotFound", None), (423, "notAllowed", "resourceLocked")))])
async def test_a_lost_file_microsoft_does_not_answer_for_now_is_asked_for_by_every_run(store, lost, answer):
    """The chat stays complete with what it has; the loss stays known. A refusal that asks to wait is no verdict."""
    lost.serve(answer)
    for _ in range(2):
        await lost.run()
        complete(lost)
        assert asked(lost) and await kinds(store) == ["lost"]
    lost.serve()
    await lost.run()
    complete(lost, STORED)


async def test_the_same_lost_bytes_in_another_chat_are_stored_again_too(store, user, snapshot_api, monkeypatch):
    """One stored object serves every chat that holds the file: known lost once, back once for all of them."""
    user.source.chats.append({"id": "other", "topic": "Other"})
    user.source.messages["other"] = [{**msg(7), "chatId": "other", "attachments": list(user.message["attachments"])}]
    await user.run()
    complete(user)
    assert len(user.storage.objects) == 2
    del user.storage.objects[user.place]
    await failed_download(store, user, snapshot_api, monkeypatch)
    await clean_up(store, user)
    await user.run()
    complete(user)
    async with store.factory() as session:
        held = (await session.execute(select(models.ChatItemVersion.chat_id, models.ChatItemVersion.content)
            .join(models.ChatInventoryItem, models.ChatInventoryItem.version_id == models.ChatItemVersion.id)
            .join(models.SnapshotChatInventory, models.SnapshotChatInventory.inventory_id == models.ChatInventoryItem.inventory_id)
            .where(models.SnapshotChatInventory.snapshot_id == user.scopes[-1].snapshot_id,
                   models.ChatItemVersion.item_type == "CHAT_ATTACHMENT"))).all()
    assert {chat: user.storage.objects[content["container"], content["path"]] for chat, content in held} == {
        "links": b"bytes", "other": b"bytes", "more": b"notes"}


async def test_a_file_changed_since_is_a_new_object_and_the_mark_goes_with_the_lost_one(store, lost):
    """Other bytes never go into the lost object's place. The older backups keep the loss until they expire."""
    lost.serve(file("plan", LINK, "BYTES"))
    await lost.run()
    complete(lost, {"plan": (b"BYTES", None, None)})
    assert lost.storage.objects[lost.place] is None and await kinds(store) == ["lost"]
    async with store.factory.begin() as session:   # the backups from before the loss expire
        old = [scope.snapshot_id for scope in lost.scopes[:-1]]
        for table in ("snapshot_items", "snapshot_chat_inventories"):
            await session.execute(text(f"DELETE FROM {table} WHERE snapshot_id = ANY(:ids)"), {"ids": old})
    for _ in range(3):
        await clean_up(store, lost)
    async with store.factory() as session:
        assert (await session.get(models.ChatBlobObject, UUID(lost.place[1].rsplit("/", 1)[1]))).state == "DELETED"
    assert await kinds(store) == [] and sorted(lost.storage.objects.values()) == [b"BYTES", b"notes"]


async def test_a_place_that_may_not_be_written_gets_a_new_object_and_the_mark_stays(store, lost, monkeypatch):
    """Object lock, immutable storage: the file is stored all the same."""
    upload = type(lost.storage).upload_from_file

    async def locked(self, container, path, *args, **kwargs):
        if (container, path) == lost.place:
            raise RuntimeError("AccessDenied: object is locked")
        return await upload(self, container, path, *args, **kwargs)
    monkeypatch.setattr(type(lost.storage), "upload_from_file", locked)
    await lost.run()
    complete(lost, STORED)
    assert lost.storage.objects[lost.place] is None and await kinds(store) == ["lost"]


async def test_a_place_that_did_not_take_the_bytes_is_not_trusted(store, lost, monkeypatch):
    upload = type(lost.storage).upload_from_file

    async def garbled(self, container, path, *args, **kwargs):
        info = await upload(self, container, path, *args, **kwargs)
        if (container, path) == lost.place:
            self.objects[container, path] = b"BYTES"
        return info
    monkeypatch.setattr(type(lost.storage), "upload_from_file", garbled)
    await lost.run()
    complete(lost, STORED)
    assert await kinds(store) == ["lost"]


async def test_two_captures_may_bring_the_same_lost_bytes_back_at_once(store, lost, tmp_path):
    import hashlib
    from shared.chat_capture_storage import restore_lost_content
    source = dict(source_drive_id="d", source_item_id="plan", source_etag="v", source_ctag=None)
    (tmp_path / "f").write_bytes(b"bytes")
    spooled = SimpleNamespace(path=str(tmp_path / "f"), size=5, sha256=hashlib.sha256(b"bytes").hexdigest())
    scopes = [await store.new_scope() for _ in range(2)]
    leases = [await store.begin(scope) for scope in scopes]
    (gone, _), = await marks(store)
    first, second = await asyncio.gather(*(restore_lost_content(object_id=gone, scope=scope, lease=lease, spooled=spooled,
        storage=lost.storage, session_factory=store.factory, **source) for scope, lease in zip(scopes, leases)))
    assert first == second and (first.container, first.path) == lost.place
    assert lost.storage.objects[lost.place] == b"bytes" and await kinds(store) == []
    uploads = len(lost.storage.uploads)   # back since this capture looked: nothing to write
    assert first == await restore_lost_content(object_id=gone, scope=scopes[0], lease=leases[0], spooled=spooled, storage=lost.storage,
                                               session_factory=store.factory, **source) and len(lost.storage.uploads) == uploads
    async with store.factory() as session:   # a running capture owns it: the clean-up may not take it away before it is staged
        assert (await session.get(models.ChatBlobObject, gone)).capture_attempt_id == leases[0].attempt_id


async def test_a_capture_that_lost_its_lease_brings_nothing_back(store, lost, tmp_path, monkeypatch):
    """Another worker has the chat by then: its mark stays, and this capture ends instead of storing the file elsewhere."""
    import hashlib
    from shared.chat_capture_storage import restore_lost_content
    from shared.chat_catalogue import ChatCatalogueConflict
    (tmp_path / "f").write_bytes(b"bytes")
    spooled = SimpleNamespace(path=str(tmp_path / "f"), size=5, sha256=hashlib.sha256(b"bytes").hexdigest())
    scope, (gone, _) = await store.new_scope(), *(await marks(store))
    lease, upload = await store.begin(scope), type(lost.storage).upload_from_file

    async def slow(self, *args, **kwargs):
        info = await upload(self, *args, **kwargs)
        async with store.factory.begin() as session:
            await session.execute(text("UPDATE chat_capture_attempts SET expires_at = now() - interval '1 second' WHERE id = :id"), {"id": lease.attempt_id})
        return info
    monkeypatch.setattr(type(lost.storage), "upload_from_file", slow)
    with pytest.raises(ChatCatalogueConflict):
        await restore_lost_content(object_id=gone, scope=scope, lease=lease, spooled=spooled, storage=lost.storage, session_factory=store.factory,
                                   source_drive_id="d", source_item_id="plan", source_etag="v", source_ctag=None)
    assert await marks(store) == {(gone, "lost")}


async def test_a_good_object_with_the_same_bytes_comes_before_a_lost_one(store, lost):
    from shared.chat_capture_storage import same_content_object
    (gone, _), = await marks(store)
    scope, good = await store.new_scope(), uuid4()
    lease = await store.begin(scope)
    async with store.factory.begin() as session:
        obj = await session.get(models.ChatBlobObject, gone)
        same = {"sha256": obj.sha256, "size": obj.size, "encrypted": False}
        found = (await session.execute(same_content_object(scope, **same, or_lost=True))).one()
        assert (found[0].id, found.lost) == (gone, True) and await session.scalar(same_content_object(scope, **same)) is None
        session.add(models.ChatBlobObject(id=good, tenant_id=obj.tenant_id, backend_id=obj.backend_id, container=obj.container, path=obj.path + "-2",
            sha256=obj.sha256, size=obj.size, state="LIVE", capture_attempt_id=lease.attempt_id))
        await session.flush()
        found = (await session.execute(same_content_object(scope, **same, or_lost=True))).one()
        assert (found[0].id, found.lost) == (good, False)


async def test_what_a_mark_means(store, lost):
    """The rules around the marks that no backup run shows."""
    from shared.chat_capture import AskAgain, hash_link_debt
    from shared.chat_capture_storage import lost_content_known, prove_content_lost, suspect_content
    known, = await marks(store)
    await suspect_content(store.factory, known[0])
    assert await marks(store) == {known}                      # a new suspicion does not weaken a proven loss
    assert await lost_content_known(store.factory, store.tenant) is True
    assert await lost_content_known(store.factory, uuid4()) is False   # another tenant's losses are not this one's
    backup = lost.scopes[-1].snapshot_id
    assert await hash_link_debt(store.factory, AskAgain(links=False, lost=True), snapshot_id=backup) == {"links": {lost.message["id"]}}
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_catalogue_pins SET owner_kind = 'suspect'"))
    assert await lost_content_known(store.factory, store.tenant) is False   # a suspicion is no loss, here or in the query
    assert await hash_link_debt(store.factory, AskAgain(links=False, lost=True), snapshot_id=backup) == {}
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_blob_objects SET state = 'DELETED' WHERE id = :id"), {"id": known[0]})

    class Silent:
        def get_store_by_id(self, backend):
            pytest.fail("an object that is retired is nobody's to judge")
    assert await prove_content_lost(store.factory, Silent(), known[0]) is False and await marks(store) == set()

    def no_database():
        raise RuntimeError("database is away")
    await suspect_content(no_database, known[0])              # the reader's own error stands
    await suspect_content(store.factory, "not an id")
    await suspect_content(store.factory, uuid4())             # an object nobody has
    assert await marks(store) == set()
