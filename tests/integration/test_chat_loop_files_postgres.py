"""Loop files of a chat over the real backup entry: closed and noted, asked for by every run, stored once open; and what an
upgrade does with chats an older build completed without them. Only the HTTP edge and the chat listing are replaced."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from shared import models
from shared.chat_capture_graph import StrictChatGraphSource
from test_chat_catalogue_entry_postgres import source_adapter  # noqa: F401  (fixture)
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_chat_changed_only_postgres import msg, stamp
from test_chat_lost_content_postgres import user  # noqa: F401  (fixture)
from test_chat_page_links_postgres import _links, _shown, cycle, microsoft  # noqa: F401  (fixtures)
from test_graph_admission_redis import redis_client  # noqa: F401  (fixture)
from test_chat_reask_postgres import now, weekly

sys.modules.setdefault("test_chat_page_links", _links)
_spec = importlib.util.spec_from_file_location("loop_links", Path(__file__).parents[1] / "shared" / "test_chat_loop_links.py")
_loop = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_loop)
AT, CLOSED, CONTAINER = _loop.AT, _loop.CLOSED, _loop.CONTAINER
APP, CARD = _loop.app_link(), _loop.card(_loop.CARD_LINK)

pytestmark = pytest.mark.integration
FILE = {**_loop.FILE, "eTag": "v1", "size": 5, "@microsoft.graph.downloadUrl": f"https://{_links.MY}/download"}


def attached():
    return [{"id": "app", "contentType": "reference", "contentUrl": APP, "name": "Plan.loop"}, dict(CARD)]


def answer(edge, *, opened):
    """The container and every way to its file: closed as Microsoft closes it, or open."""
    edge.answers.update({("driveItem", _loop.CARD_LINK): FILE if opened else _links.NO_SUCH_FILE, AT: _links.REFUSED,
                         ("driveItem", f"{CONTAINER}?nav={_loop.nav()}"): _links.NOT_A_DRIVE_ITEM})
    if opened:
        edge.answers.update({**_loop.OPEN, ("graph", f"/drives/lib/items/{_loop.ITEM}"): FILE})


def by_form(files):
    return {"card" if name.startswith("card:") else name: value for name, value in files.items()}


def notes(files):
    return {name: record and record["reason"] for name, (_, record, _) in by_form(files).items()}


STORED = {"app": (b"bytes", None, None), "card": (b"bytes", None, "Plan.loop")}


@pytest.fixture
async def chat(cycle, microsoft, monkeypatch):
    async def unpaused(*args, **kwargs):
        return None
    monkeypatch.setattr(StrictChatGraphSource, "_pause", unpaused)
    cycle.source.messages["links"][1]["attachments"] = attached()
    answer(microsoft, opened=False)
    yield cycle


async def test_loop_files_are_noted_while_closed_and_stored_by_the_first_run_after_the_grant(chat, microsoft):
    _, result = await chat()
    assert result["outcome"] == "complete" and by_form(chat.files) == dict.fromkeys(STORED, (None, CLOSED, None)), result["failure_reason"]
    _, result = await chat()   # one question for the container, no message and no file
    assert result["outcome"] == "complete" and [q for q in microsoft.asked if q[0] != "host"] == [AT] and chat.single == []
    answer(microsoft, opened=True)
    _, result = await chat()
    assert result["outcome"] == "complete" and len(chat.single) == 1 and by_form(chat.files) == STORED, result["failure_reason"]
    _, result = await chat()
    assert result["outcome"] == "complete" and microsoft.asked == [] and by_form(chat.files) == STORED


@contextmanager
def older_build():
    """Before this change: the app's address is a web page, the card only a card."""
    from shared import chat_capture, chat_capture_graph
    with pytest.MonkeyPatch.context() as patch:
        for module, name in ((chat_capture_graph, "loop_file"), (chat_capture_graph, "loop_app_target"),
                             (chat_capture, "loop_app_target"), (chat_capture, "loop_card_link")):
            patch.setattr(module, name, lambda *_: None)
        yield


@pytest.fixture
async def upgraded(store, chat, monkeypatch):
    """A user whose chat the older build completed: a web link and a card."""
    with older_build():
        assert (await chat())[1]["outcome"] == "complete"
        assert notes(chat.files) == {"app": "external_reference", "card": None}
    yield chat


async def test_an_upgrade_asks_for_nothing_at_once_and_learns_the_container_at_the_weekly_check(upgraded, microsoft, monkeypatch):
    before = upgraded.files
    for _ in range(2):
        _, result = await upgraded()
        assert result["outcome"] == "complete" and microsoft.asked == [] and upgraded.files == before
    with monkeypatch.context() as due:
        weekly(due)
        _, result = await upgraded()
        assert result["outcome"] == "complete", result["failure_reason"]
        assert by_form(upgraded.files) == dict.fromkeys(STORED, (None, CLOSED, None))
    answer(microsoft, opened=True)   # from here on the every-run question has them
    _, result = await upgraded()
    assert result["outcome"] == "complete" and by_form(upgraded.files) == STORED, result["failure_reason"]


@pytest.mark.parametrize("refusal", [(503, "serviceNotAvailable"), (429, "activityLimitReached"), (415, "notSupported")])
async def test_a_completed_chat_stays_complete_when_its_loop_files_are_first_asked_for_in_vain(upgraded, microsoft, monkeypatch, refusal):
    weekly(monkeypatch)
    answer(microsoft, opened=True)
    ways = [question for question, found in microsoft.answers.items() if found is FILE] + [("driveItem", f"{CONTAINER}?nav={_loop.nav()}")]
    microsoft.answers.update(dict.fromkeys(ways, refusal))
    for _ in range(2):
        _, result = await upgraded()
        assert result["outcome"] == "complete", result["failure_reason"]
        assert notes(upgraded.files) == dict.fromkeys(STORED, "loop_unanswered")
        assert by_form(upgraded.files)["app"][1] == {"reason": "loop_unanswered", "http_status": refusal[0], "code": refusal[1]}
    answer(microsoft, opened=True)
    _, result = await upgraded()
    assert result["outcome"] == "complete" and by_form(upgraded.files) == STORED, result["failure_reason"]


async def test_a_new_loop_card_microsoft_does_not_answer_for_leaves_the_chat_open(chat, microsoft):
    microsoft.answers["driveItem", _loop.CARD_LINK] = (503, "serviceNotAvailable")
    _, result = await chat()
    assert result["outcome"] == "partial" and "1 attachments unresolved" in result["failure_reason"]
    answer(microsoft, opened=True)
    _, result = await chat()
    assert result["outcome"] == "complete" and by_form(chat.files) == STORED


async def test_a_stored_card_is_carried_shown_and_resumed_like_any_file(store, user):
    from shared.chat_capture import ChatObservationLedger, _rebuild_first_pass
    answer(user.edge, opened=True)
    user.message.update(attachments=[dict(CARD)], lastModifiedDateTime=stamp(now(-3600)), etag="with a card")
    await user.run(dict(user.message))
    assert user.result["outcome"] == "complete" and by_form(user.files) == {"card": STORED["card"]}, user.result["failure_reason"]
    added = {**msg(500, modified=now()), "chatId": "links", "createdDateTime": stamp(now())}
    user.source.messages["links"].append(added)
    user.edge.asked.clear()
    scope = await user.run(added)   # another message: the card's message is copied, not read
    assert user.result["outcome"] == "complete" and user.source.message_calls == [] and user.edge.asked == []
    assert by_form(user.files) == {"card": STORED["card"]}
    async with store.factory() as session:
        item = await session.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == scope.snapshot_id,
            models.SnapshotItem.item_type == "CHAT_ATTACHMENT", models.SnapshotItem.name != "notes.docx"))   # the other chat's file
        assert item is None or item.name == "Plan.loop"
        names = set(await session.scalars(select(models.SnapshotItem.name).where(models.SnapshotItem.item_type == "CHAT_ATTACHMENT",
                                                                                 models.SnapshotItem.content_size == 5)))
        inventory = await session.scalar(select(models.SnapshotChatInventory.inventory_id).where(
            models.SnapshotChatInventory.snapshot_id == scope.snapshot_id))
    assert "Plan.loop" in names
    with ChatObservationLedger(scope) as ledger:   # a capture spread over several turns
        await _rebuild_first_pass(store.factory, ledger, inventory)
        assert ledger.required_count(0) == ledger.durable_count(0) == 1


FORMS = {"full path": {"id": "f", "contentType": "reference", "contentUrl": _links.LOOP, "name": "Plan.loop"},
         "copy link": {"id": "f", "contentType": "reference", "contentUrl": _loop.CARD_LINK, "name": "Plan.loop"},
         "app address": {"id": "f", "contentType": "reference", "contentUrl": APP, "name": "Plan.loop"}, "card": CARD}


@pytest.mark.parametrize("read_again", ["weekly check", "message edited", "full backup"])
@pytest.mark.parametrize("form", FORMS)
async def test_a_stored_loop_file_stays_when_the_next_reader_s_app_is_refused(store, chat, microsoft, monkeypatch, form, read_again):
    """An administrator opens a container for one app of the pool; the next run reads the chat as another one."""
    message = chat.source.messages["links"][1]
    message["attachments"] = [dict(FORMS[form])]
    answer(microsoft, opened=True)
    microsoft.answers["driveItem", _links.LOOP] = FILE
    _, result = await chat()
    stored = chat.files
    assert result["outcome"] == "complete" and [data for data, *_ in stored.values()] == [b"bytes"], result["failure_reason"]
    answer(microsoft, opened=False)
    microsoft.answers.update({("driveItem", _links.LOOP): _links.NO_SUCH_FILE, ("graph", f"/drives/lib/items/{_loop.ITEM}"): _links.REFUSED})
    said = {"reason": "loop_kept", "http_status": 403, "code": "accessDenied"}   # a newer version would not be seen
    kept = {name: (data, said, current) for name, (data, _, current) in stored.items()}
    rows = []
    with monkeypatch.context() as due:
        weekly(due)
        if "edited" in read_again:
            message.update(body={"content": "edited"}, lastModifiedDateTime=stamp(now()), etag="edited")
        for _ in range(3):
            scope, result = await chat(full_backup="full" in read_again)
            assert result["outcome"] == "complete" and chat.files == kept, result["failure_reason"]
            assert AT in microsoft.asked   # asked for, and refused
            async with store.factory() as session:
                rows.append([await session.scalar(select(func.count()).select_from(table)) for table in (
                    models.ChatItemVersion, models.ChatInventory, models.ChatBlobObject)])
    assert rows[1] == rows[2]
    scope, result = await chat()   # nothing due: the note stays with the file, nobody is asked
    assert result["outcome"] == "complete" and chat.files == kept and [q for q in microsoft.asked if q[0] != "host"] == []
    shown, = (await _shown(store, scope))["reasons"]
    assert (shown["reason"], shown["side"], shown["files"]) == ("loop_kept", "tenant", 1) and "saved version" in shown["text"]
    answer(microsoft, opened=True)
    microsoft.answers["driveItem", _links.LOOP] = FILE
    weekly(monkeypatch)
    _, result = await chat()
    assert result["outcome"] == "complete" and chat.files == stored, result["failure_reason"]


@pytest.mark.parametrize("full", [False, True])
async def test_a_file_microsoft_gives_by_its_link_is_stored_although_its_container_refuses_us(chat, microsoft, full):
    """Reading the files of a container and reading the container are separate rights. A dead link before it changes nothing."""
    gone = _links.LOOP.replace("Plan.loop", "Gone.loop")
    chat.source.messages["links"][1]["attachments"] = [{"id": name, "contentType": "reference", "contentUrl": link, "name": f"{name}.loop"}
                                                       for name, link in (("gone", gone), ("plan", _links.LOOP), ("gone2", gone + "?2"))]
    microsoft.answers.update({("driveItem", gone): _links.NO_SUCH_FILE, ("driveItem", gone + "?2"): _links.NO_SUCH_FILE,
                              ("driveItem", _links.LOOP): {**FILE, "name": "plan.loop"}, ("graph", f"/drives/lib/items/{_loop.ITEM}"): FILE})
    for _ in range(2):
        _, result = await chat(full_backup=full)
        assert result["outcome"] == "complete", result["failure_reason"]
        assert chat.files == {"plan": (b"bytes", None, None), "gone": (None, CLOSED, None), "gone2": (None, CLOSED, None)}
        assert microsoft.asked.count(AT) == 1


async def test_a_stored_file_of_a_onedrive_locked_since_is_a_note(chat, microsoft, monkeypatch):
    """Its owner left: true for every app, so the new backup says it, as before. The older ones have the file."""
    chat.source.messages["links"][1]["attachments"] = [{"id": "pdf", "contentType": "reference", "contentUrl": _links.LOCKED, "name": "plan.pdf"}]
    ways = [("driveItem", _links.LOCKED), ("graph", "/drives/d/items/pdf")]
    microsoft.answers.update(dict.fromkeys(ways, {**FILE, "id": "pdf", "name": "plan.pdf", "parentReference": {"driveId": "d"}}))
    _, result = await chat()
    assert result["outcome"] == "complete" and chat.files == {"pdf": (b"bytes", None, None)}, result["failure_reason"]
    microsoft.answers.update(dict.fromkeys([*ways, ("site at", "/personal/jane_doe_contoso_com")], _links.BLOCKED))
    weekly(monkeypatch)
    _, result = await chat()
    assert result["outcome"] == "complete" and notes(chat.files) == {"pdf": "onedrive_owner_left"}, result["failure_reason"]


async def test_a_loop_file_never_stored_is_still_a_note_and_one_gone_with_its_container_too(chat, microsoft, monkeypatch):
    chat.source.messages["links"][1]["attachments"] = [dict(CARD)]
    answer(microsoft, opened=True)
    _, result = await chat()
    assert by_form(chat.files) == {"card": STORED["card"]}
    answer(microsoft, opened=False)
    microsoft.answers.update({AT: _links.MISSING, ("driveItem", _loop.CARD_LINK): _links.MISSING, ("graph", f"/drives/lib/items/{_loop.ITEM}"): _links.MISSING})
    weekly(monkeypatch)
    _, result = await chat()   # this is an answer about the file: the older backups have it
    assert result["outcome"] == "complete" and notes(chat.files) == {"card": "not_found"}


@pytest.mark.parametrize("form", FORMS)
async def test_each_app_asks_for_itself_whether_a_container_is_open(store, chat, redis_client, monkeypatch, form):
    """The answers are shared by all users of a run: one app's must not be handed to the users read as another."""
    from shared.chat_capture import closed_sites_answering
    from shared.graph_rate_limiter import graph_rate_limiter

    async def shared():
        return redis_client
    monkeypatch.setattr(graph_rate_limiter, "redis", shared)
    chat.source.messages["links"][1]["attachments"] = [dict(FORMS[form])]
    scope, _ = await chat()
    assert notes(chat.files) == {"card" if form == "card" else "f": "loop_component"}
    asked = []

    def source(app):
        async def site_opened(site):
            asked.append((app, site))
            return datetime.now(timezone.utc) if app == "allowed" else None
        return SimpleNamespace(site_opened=site_opened, _initial_app=app)
    for order in (("allowed", "refused"), ("refused", "allowed")):
        asked.clear()
        run = uuid4()
        for _ in range(2):   # the second user of each app reads the first one's answer
            for app in order:
                found = await closed_sites_answering(store.factory, source(app), scope.snapshot_id, run, store.tenant)
                assert found == ((CONTAINER,) if app == "allowed" else ())
        assert asked == [(app, CONTAINER) for app in order]


async def test_a_card_with_an_address_nobody_can_be_asked_about_stays_a_card(chat, microsoft, monkeypatch):
    """Half a character (a lone surrogate) is plain ASCII in the card's JSON. It must not keep a chat open for ever."""
    broken = f"{CONTAINER}?nav={_loop.quote(_loop.nav())}&x=\ud800"
    chat.source.messages["links"][1]["attachments"] = [
        _loop.card(f"https://{_links.HOST}/\ud800"), {"id": "app", "contentType": "reference", "contentUrl": _loop.app_link(broken), "name": "Plan.loop"}]
    with older_build():
        assert (await chat())[1]["outcome"] == "complete"
    weekly(monkeypatch)
    for _ in range(2):
        _, result = await chat()
        assert result["outcome"] == "complete" and notes(chat.files) == {"app": "external_reference", "card": None}, result["failure_reason"]


@pytest.mark.parametrize("name,stored", [("Plan.loop", True), ("Old.FLUID", True), ("salaries.xlsx", False), ("loop", False), (None, False)])
async def test_a_card_stores_a_loop_file_only(chat, microsoft, name, stored):
    """Its address is whatever the sender wrote; the backup may read files the members of the chat may not."""
    pay = _links.TEAM + "/Shared%20Documents/salaries.xlsx"
    chat.source.messages["links"][1]["attachments"] = [_loop.card(pay)]
    microsoft.answers["driveItem", pay] = microsoft.answers["graph", "/drives/hr/items/pay"] = {
        **FILE, "id": "pay", "name": name, "webUrl": pay, "parentReference": {"driveId": "hr"}}
    uploads = len(chat.storage.uploads)
    _, result = await chat()
    assert result["outcome"] == "complete", result["failure_reason"]
    assert by_form(chat.files) == {"card": (b"bytes", None, name) if stored else (None, {"reason": "external_reference"}, None)}
    assert len(chat.storage.uploads) - uploads == stored


async def test_an_old_completed_chat_with_a_card_microsoft_refuses_stays_complete(chat, microsoft, monkeypatch):
    """Any address of SharePoint can stand in a card. In a new message it is open like any refused file, then named."""
    junk = _links.TEAM + "/nothing/there"
    chat.source.messages["links"][1]["attachments"] = [_loop.card(junk)]
    microsoft.answers["driveItem", junk] = _links.NO_SUCH_FILE
    with older_build():
        assert (await chat())[1]["outcome"] == "complete"
    weekly(monkeypatch)
    for _ in range(3):
        _, result = await chat()
        assert result["outcome"] == "complete" and notes(chat.files) == {"card": "loop_unanswered"}, result["failure_reason"]
