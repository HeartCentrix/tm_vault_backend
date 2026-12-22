"""A raw '#' in a chat file's link (dev tenant 2026-12-22, B-2). Builds up to 731bba0e cut the link there, asked Graph for
another path, and stored the 404 as a settled "not found" with no bytes; the chat was COMPLETE, so no later run asked
again. After the upgrade each such file is asked for once more, from its message alone, never by re-reading the chats."""
from __future__ import annotations

import base64
from contextlib import asynccontextmanager
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import select, text

from test_chat_capture_postgres import Storage
from test_chat_catalogue_entry_postgres import api, legacy_scope, source_adapter  # noqa: F401  (fixture)
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_chat_changed_only_postgres import Feed, T0, msg
from shared import models

pytestmark = pytest.mark.integration
DOCS = "https://tenant.sharepoint.com/sites/T/Docs/"


def with_file(message, *names):
    return {**message, "attachments": [{"id": f"att-{n}", "contentType": "reference", "contentUrl": DOCS + n.replace(" ", "%20"),
                                        "name": n} for n in names]}


@pytest.fixture
def tenant(store, source_adapter, monkeypatch):
    """The real resolver over a Graph that holds ``files``; every message read and every asked link is recorded."""
    from shared import chat_capture, chat_capture_graph
    source, feed = source_adapter.source, Feed(source_adapter.source)
    state = SimpleNamespace(source=source, feed=feed, files={"plan a#b.docx"}, denied=set(), asked=[], single=[],
                            storage=Storage(store.backend), changed_at=T0 + timedelta(minutes=9))
    state.storage.active_backend_id = lambda: str(store.backend)
    source._client = SimpleNamespace(GRAPH_URL="https://graph.microsoft.com/v1.0")
    source._foreign_hosts, source._share_sites, source._site_drives = {}, {}, {}
    source.messages["chat-alpha"] = [msg(1), with_file(msg(2), "plan a#b.docx", "gone.docx"), msg(3)]
    item = {"id": "file", "parentReference": {"driveId": "drive"}, "eTag": "e", "cTag": "c", "size": 3, "file": {}}

    async def graph(url, *, params=None):
        route = url.removeprefix("https://graph.microsoft.com/v1.0")
        if route.startswith("/shares/u!"):
            token = route.split("/")[2][2:]
            state.asked.append(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode().removeprefix(DOCS))
            name = state.asked[-1].replace("%20", " ").replace("%23", "#")
            if name in state.files and "#" not in state.asked[-1]:
                return {**item, "id": f"file-{name}", "name": name}
        elif route.startswith("/drives/drive/items/"):
            return {**item, "id": route.rsplit("/", 1)[1].replace("%20", " ").replace("%23", "#")}
        elif route == "/sites/tenant.sharepoint.com":
            return {"id": "root"}
        error = chat_capture_graph.ChatGraphError("Graph capture metadata failed", status_code=(
            403 if state.asked and state.asked[-1] in state.denied else 404))
        error.code, error.inner_code, error.retry_after = "accessDenied" if error.status_code == 403 else "itemNotFound", None, None
        raise error

    @asynccontextmanager
    async def open_file(_):
        async def chunks():
            yield b"DOC"
        yield chunks(), 3, "application/msword"

    async def latest(_):
        return state.changed_at

    async def get_message(chat_id, message_id):
        state.single.append((chat_id, message_id))
        return deepcopy(next((m for m in source.messages[chat_id] if m["id"] == message_id), None))
    source._json, source.open_file, source.latest_message_change, source.get_message = graph, open_file, latest, get_message

    async def run(scope=None, *, old=False, **changes):
        scope = scope or await store.new_scope()
        with monkeypatch.context() as patch:
            if old:   # 731bba0e: the link cut at its first '#', and the evidence it stored
                exclusion = chat_capture._file_exclusion
                patch.setattr(chat_capture_graph, "hash_readings", lambda url: [url and url.partition("#")[0]], raising=False)
                patch.setattr(chat_capture, "_file_exclusion", lambda error, url=None: {
                    k: v for k, v in exclusion(error).items() if k != "link_readings"})
            result = await api().run_chat_catalogue_resource(resource_id=scope.resource_id, snapshot_id=scope.snapshot_id,
                writer_enabled=True, graph_client=object(), session_factory=store.factory, storage=state.storage, **changes)
        async with store.factory.begin() as session:
            (await session.get(models.Snapshot, scope.snapshot_id)).status = (
                models.SnapshotStatus.COMPLETED if result["outcome"] == "complete" else models.SnapshotStatus.PARTIAL)
            if old:
                await session.execute(text("UPDATE resources SET metadata = (metadata::jsonb - 'chat_hash_links')::json"))
        return scope, result

    async def files(scope, chat_id="chat-alpha"):
        """{file name: (stored bytes or None, exclusion)} of the chat as this backup holds it."""
        from shared.snapshot_reuse import items_snapshot_id
        async with store.factory() as session:
            held_by = await items_snapshot_id(session, scope.snapshot_id)   # an unchanged backup points at another
            rows = (await session.execute(select(models.ChatItemVersion.payload, models.ChatItemVersion.content)
                .join(models.ChatInventoryItem, models.ChatInventoryItem.version_id == models.ChatItemVersion.id)
                .join(models.SnapshotChatInventory, models.SnapshotChatInventory.inventory_id == models.ChatInventoryItem.inventory_id)
                .where(models.SnapshotChatInventory.snapshot_id == held_by, models.SnapshotChatInventory.chat_id == chat_id,
                       models.SnapshotChatInventory.coverage_status == "COMPLETE",
                       models.ChatItemVersion.item_type == "CHAT_ATTACHMENT"))).all()
        return {payload["name"]: (content and state.storage.objects[(content["container"], content["path"])],
                                  payload.get("chat_catalogue_source_exclusion")) for payload, content in rows}

    async def gate(scope):
        async with store.factory() as session:
            return ((await session.get(models.Resource, scope.resource_id)).extra_data or {}).get("chat_hash_links")

    state.run, state.stored, state.gate = run, files, gate
    return state


NOT_FOUND = {"reason": "not_found", "http_status": 404, "code": "itemNotFound"}   # as the old build wrote it
MISSING = {**NOT_FOUND, "link_readings": 1}


async def test_fresh_build_stores_a_file_whose_name_holds_a_hash(store, tenant):
    scope, result = await tenant.run(await legacy_scope(store))
    assert result["outcome"] == "complete"
    assert await tenant.stored(scope) == {"plan a#b.docx": (b"DOC", None), "gone.docx": (None, MISSING)}
    assert "plan%20a" not in tenant.asked and await tenant.gate(scope) == str(scope.snapshot_id)


async def test_upgrade_asks_once_for_a_file_the_old_build_lost_without_reading_the_chat(store, tenant):
    source = tenant.source
    source.chats.append({"id": "other", "topic": "Other"})
    source.messages["other"] = [{**with_file(msg(5), "gone too.docx"), "chatId": "other"}]
    old, result = await tenant.run(await legacy_scope(store), old=True)
    assert result["outcome"] == "complete"
    assert await tenant.stored(old) == {"plan a#b.docx": (None, NOT_FOUND), "gone.docx": (None, NOT_FOUND)}

    source.message_calls.clear(), tenant.asked.clear()
    tenant.feed.queue.extend([[], [], []])
    healed, result = await tenant.run()
    assert result["outcome"] == "complete", result
    assert await tenant.stored(healed) == {"plan a#b.docx": (b"DOC", None), "gone.docx": (None, MISSING)}
    assert source.message_calls == [] and tenant.single == [("chat-alpha", "m2")]   # one message, no page of any chat
    assert "gone%20too.docx" not in tenant.asked
    assert await tenant.stored(old) == {"plan a#b.docx": (None, NOT_FOUND), "gone.docx": (None, NOT_FOUND)}
    assert await tenant.gate(healed) == str(healed.snapshot_id)

    tenant.asked.clear()
    after, result = await tenant.run()
    assert result["outcome"] == "complete" and tenant.asked == [] and len(tenant.single) == 1 and source.message_calls == []
    assert (await tenant.stored(after))["plan a#b.docx"] == (b"DOC", None)


@pytest.fixture
def debt(monkeypatch):
    """Every look-up of such files in the database (one per turn, plus one per chat on the per-chat path)."""
    from shared import chat_capture
    real, asked = chat_capture.hash_link_debt, []

    async def counted(session_factory, **which):
        asked.append(which)
        return await real(session_factory, **which)
    monkeypatch.setattr(chat_capture, "hash_link_debt", counted)
    return asked


async def test_a_file_both_readings_miss_is_settled_and_not_asked_again(store, tenant, debt):
    """Another chat keeps the user's runs PARTIAL. The first run of this build asks for the old build's files and closes
    the check, though it is PARTIAL; the next runs look for nothing and must not bring the old row back."""
    source = tenant.source
    source.messages["chat-alpha"].append(with_file(msg(4), "lost #1.docx"))
    await tenant.run(await legacy_scope(store), old=True)
    source.message_calls.clear()
    source.chats.append({"id": "stuck", "topic": "Stuck"})
    denied = DOCS.replace("/sites/T/", "/sites/U/") + "denied.docx"   # its own site: the site's answer is kept per source
    source.messages["stuck"] = [{**msg(6), "chatId": "stuck", "attachments": [
        {"id": "att", "contentType": "reference", "contentUrl": denied, "name": "denied.docx"}]}]
    tenant.denied.add(denied)
    tenant.feed.queue.extend([[]] * 3)
    want = {"plan a#b.docx": (b"DOC", None), "gone.docx": (None, MISSING),
            "lost #1.docx": (None, {**NOT_FOUND, "link_readings": 2})}
    for run in range(3):
        tenant.asked.clear(), debt.clear()
        scope, result = await tenant.run()
        assert result["outcome"] == "partial" and await tenant.gate(scope) == str(scope.snapshot_id)
        assert bool(debt) is (run == 0)
        assert await tenant.stored(scope) == want
        assert ("lost%20%231.docx" in tenant.asked and "lost%20" in tenant.asked) is (run == 0)
        assert "chat-alpha" not in source.message_calls and sorted(tenant.single) == [("chat-alpha", "m2"), ("chat-alpha", "m4")]


async def test_a_chat_that_changed_during_the_upgrade_is_healed_with_its_change(store, tenant):
    source = tenant.source
    await tenant.run(await legacy_scope(store), old=True)
    source.message_calls.clear()
    tenant.changed_at = T0 + timedelta(days=3)
    edited = msg(3, body="edited", modified=tenant.changed_at)
    source.messages["chat-alpha"][2] = edited
    tenant.feed.queue.append([edited])
    scope, result = await tenant.run()
    assert result["outcome"] == "complete" and source.message_calls == [] and tenant.single == [("chat-alpha", "m2")]
    assert (await tenant.stored(scope))["plan a#b.docx"] == (b"DOC", None)


@pytest.mark.parametrize("gone", [False, True])
async def test_a_former_members_copy_is_healed_without_reading_the_chat_or_kept(store, tenant, gone):
    source = tenant.source
    source.chats[0].update(chatType="group", members=[{"userId": "someone", "visibleHistoryStartDateTime": "0001-01-01T00:00:00Z"}])
    source.messages["chat-alpha"].append({**msg(4), "messageType": "systemEventMessage", "eventDetail": {
        "@odata.type": "#microsoft.graph.membersDeletedEventMessageDetail", "members": [{"id": "principal-alpha"}]}})
    old, result = await tenant.run(await legacy_scope(store), old=True)
    assert result["outcome"] == "complete" and (await tenant.stored(old))["plan a#b.docx"] == (None, NOT_FOUND)
    source.message_calls.clear()
    tenant.changed_at = T0 + timedelta(days=3)   # the others keep writing
    source.messages["chat-alpha"].append(msg(5000))
    if gone:   # Microsoft no longer has the message (or the chat): nothing they already have is given up
        del source.messages["chat-alpha"][1]
    tenant.feed.queue.append([])
    scope, result = await tenant.run()
    assert result["outcome"] == "complete" and source.message_calls == [] and tenant.single == [("chat-alpha", "m2")]
    assert await tenant.stored(scope) == {"plan a#b.docx": (None, NOT_FOUND) if gone else (b"DOC", None),
                                          "gone.docx": (None, NOT_FOUND if gone else MISSING)}


async def test_a_message_deleted_since_is_dropped_like_in_the_weekly_check(store, tenant):
    source = tenant.source
    old, _ = await tenant.run(await legacy_scope(store), old=True)
    source.message_calls.clear()
    del source.messages["chat-alpha"][1]
    tenant.feed.queue.append([])
    scope, result = await tenant.run()
    assert result["outcome"] == "complete" and source.message_calls == [] and await tenant.stored(scope) == {}
    assert len(await tenant.stored(old)) == 2


async def test_a_run_the_old_build_began_does_not_close_the_check(store, tenant):
    """TM upgrades mid-run: chats the old build read are finished by the new one, whose next run must still look."""
    from shared.provider_admission import ProviderDeferred
    from shared.provider_runtime import ProviderTurnDeferred
    scope = await legacy_scope(store)
    calls = []

    async def hand_back():
        calls.append(1)
        if len(calls) == 3:
            raise ProviderTurnDeferred(ProviderDeferred(None, 1, stage="test_wait"))
    with pytest.raises(ProviderTurnDeferred):
        await tenant.run(scope, check_cancelled=hand_back)
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE resources SET metadata = (metadata::jsonb #- '{chat_delta_pending,hash_links}')::json"))
    assert (await tenant.run(scope))[1]["outcome"] == "complete"
    assert await tenant.gate(scope) is None
    tenant.feed.queue.append([])
    following, _ = await tenant.run()
    assert await tenant.gate(following) == str(following.snapshot_id)


async def test_a_fresh_user_who_is_always_partial_never_looks_for_old_files(store, tenant, debt):
    denied = DOCS.replace("/sites/T/", "/sites/U/") + "denied.docx"
    tenant.source.messages["chat-alpha"].append({**msg(4), "attachments": [
        {"id": "att", "contentType": "reference", "contentUrl": denied, "name": "denied.docx"}]})
    tenant.denied.add(denied)
    tenant.feed.queue.append([])
    for scope in (await legacy_scope(store), None):
        scope, result = await tenant.run(scope)
        assert result["outcome"] == "partial" and debt == [] and await tenant.gate(scope) == str(scope.snapshot_id)


async def test_a_partial_backup_of_an_old_build_re_opens_the_check(store, tenant):
    """Rolled back for one run and forward again: the old build lost a file, its run stayed PARTIAL and so moved neither
    the cursor nor the marker. The next run starts from that backup's chats and must look."""
    source = tenant.source
    source.chats.append({"id": "stuck", "topic": "Stuck"})
    denied = DOCS.replace("/sites/T/", "/sites/U/") + "denied.docx"
    source.messages["stuck"] = [{**msg(6), "chatId": "stuck", "attachments": [
        {"id": "att", "contentType": "reference", "contentUrl": denied, "name": "denied.docx"}]}]
    tenant.denied.add(denied)
    source.messages["chat-alpha"][1] = msg(2)
    ours, result = await tenant.run(await legacy_scope(store))
    assert result["outcome"] == "partial"

    async def metadata(value=None):
        async with store.factory.begin() as session:
            resource = await session.get(models.Resource, ours.resource_id)
            if value is not None:
                resource.extra_data = value
            return dict(resource.extra_data)
    before = await metadata()
    tenant.changed_at = datetime.now(timezone.utc).replace(microsecond=0)
    changed = with_file(msg(2, modified=tenant.changed_at), "plan a#b.docx")
    source.messages["chat-alpha"][1] = changed
    tenant.feed.queue.append([changed])
    theirs, result = await tenant.run(old=True)
    assert result["outcome"] == "partial" and (await tenant.stored(theirs))["plan a#b.docx"] == (None, NOT_FOUND)
    await metadata(before)   # 731bba0e keeps both on a PARTIAL run
    tenant.feed.queue.append([])
    healed, _ = await tenant.run()
    assert (await tenant.stored(healed))["plan a#b.docx"] == (b"DOC", None)
