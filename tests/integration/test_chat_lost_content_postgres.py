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


async def due_again(store):
    """A day later."""
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_catalogue_pins SET created_at = created_at - interval '25 hours'"))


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


async def test_a_lost_file_microsoft_does_not_answer_for_now_is_asked_for_by_every_run(store, lost):
    """The chat stays complete with what it has; the loss stays known."""
    lost.serve((503, "serviceNotAvailable"))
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
