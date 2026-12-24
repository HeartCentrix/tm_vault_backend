"""Loop files of a chat over the real backup entry: closed and noted, asked for by every run, stored once open; and what an
upgrade does with chats an older build completed without them. Only the HTTP edge and the chat listing are replaced."""
from __future__ import annotations

from contextlib import contextmanager
import importlib.util
from pathlib import Path
import sys

import pytest

from shared.chat_capture_graph import StrictChatGraphSource
from test_chat_catalogue_entry_postgres import source_adapter  # noqa: F401  (fixture)
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_chat_page_links_postgres import _links, cycle, microsoft  # noqa: F401  (fixtures)
from test_chat_reask_postgres import weekly

sys.modules.setdefault("test_chat_page_links", _links)
_spec = importlib.util.spec_from_file_location("loop_links", Path(__file__).parents[1] / "shared" / "test_chat_loop_links.py")
_loop = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_loop)
AT, CLOSED, CONTAINER = _loop.AT, _loop.CLOSED, _loop.CONTAINER
APP = _loop.app_link()

pytestmark = pytest.mark.integration
FILE = {**_loop.FILE, "eTag": "v1", "size": 5, "@microsoft.graph.downloadUrl": f"https://{_links.MY}/download"}


def attached():
    return [{"id": "app", "contentType": "reference", "contentUrl": APP, "name": "Plan.loop"}]


def answer(edge, *, opened):
    """The container and every way to its file: closed as Microsoft closes it, or open."""
    edge.answers.update({AT: _links.REFUSED,
                         ("driveItem", f"{CONTAINER}?nav={_loop.nav()}"): _links.NOT_A_DRIVE_ITEM})
    if opened:
        edge.answers.update({**_loop.OPEN, ("graph", f"/drives/lib/items/{_loop.ITEM}"): FILE})


def notes(files):
    return {name: record and record["reason"] for name, (_, record, _) in files.items()}


STORED = {"app": (b"bytes", None, None)}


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
    assert result["outcome"] == "complete" and chat.files == dict.fromkeys(STORED, (None, CLOSED, None)), result["failure_reason"]
    _, result = await chat()   # one question for the container, no message and no file
    assert result["outcome"] == "complete" and [q for q in microsoft.asked if q[0] != "host"] == [AT] and chat.single == []
    answer(microsoft, opened=True)
    _, result = await chat()
    assert result["outcome"] == "complete" and len(chat.single) == 1 and chat.files == STORED, result["failure_reason"]
    _, result = await chat()
    assert result["outcome"] == "complete" and microsoft.asked == [] and chat.files == STORED


@contextmanager
def older_build():
    """Before this change: the app's address is a web page."""
    from shared import chat_capture, chat_capture_graph
    with pytest.MonkeyPatch.context() as patch:
        for module, name in ((chat_capture_graph, "loop_file"), (chat_capture_graph, "loop_app_target"),
                             (chat_capture, "loop_app_target")):
            patch.setattr(module, name, lambda *_: None)
        yield


@pytest.fixture
async def upgraded(store, chat, monkeypatch):
    """A user whose chat the older build completed: a web link."""
    with older_build():
        assert (await chat())[1]["outcome"] == "complete"
        assert notes(chat.files) == {"app": "external_reference"}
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
        assert upgraded.files == dict.fromkeys(STORED, (None, CLOSED, None))
    answer(microsoft, opened=True)   # from here on the every-run question has them
    _, result = await upgraded()
    assert result["outcome"] == "complete" and upgraded.files == STORED, result["failure_reason"]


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
        assert upgraded.files["app"][1] == {"reason": "loop_unanswered", "http_status": refusal[0], "code": refusal[1]}
    answer(microsoft, opened=True)
    _, result = await upgraded()
    assert result["outcome"] == "complete" and upgraded.files == STORED, result["failure_reason"]
