"""Users a build up to 731bba0e left PARTIAL on every run (TM 2026-12-22): page links (400), files of a locked OneDrive (423),
Loop components (403). Over the build's own resolver; only the HTTP edge is replaced."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import importlib.util
from pathlib import Path
import sys

import httpx
import pytest
from sqlalchemy import text

from shared.batch_rollup import SNAPSHOT_ISSUE_SQL, snapshot_issue_details
from test_chat_catalogue_entry_postgres import delta_source, legacy_scope, source_adapter
from test_chat_catalogue_postgres import store
from test_chat_certificate_lookup_postgres import Files, _backup, _edge as _lookup_edge, _files, _over_http
from test_chat_changed_only_postgres import msg

sys.modules.setdefault("test_chat_certificate_lookup", _lookup_edge)
_spec = importlib.util.spec_from_file_location("page_links_edge", Path(__file__).parents[1] / "shared" / "test_chat_page_links.py")
_links = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_links)
Edge, JANE, LOCKED, LOOP, PAGE = _links.Edge, _links.JANE, _links.LOCKED, _links.LOOP, _links.PAGE

pytestmark = pytest.mark.integration
LOOPS = LOOP.partition("/Document")[0]
GUID = "f0b1017d-0a72-4b35-9b61-f2fd53615edd"


class Microsoft(Edge):
    def __call__(self, request):
        if request.url.path == "/download":
            return httpx.Response(200, content=b"bytes")
        return super().__call__(request)


@pytest.fixture
def microsoft(monkeypatch):
    from shared.graph_rate_limiter import graph_rate_limiter
    original, edge = httpx.AsyncClient, Microsoft(answers={
        ("driveItem", PAGE): _links.NOT_A_DRIVE_ITEM, ("list", PAGE): _links.listed("webPageLibrary", "/sites/Team/SitePages"),
        ("driveItem", LOCKED): _links.BLOCKED, ("site at", "/personal/jane_doe_contoso_com"): _links.BLOCKED,
        ("users", "startsWith(userPrincipalName,'jane')"): {"value": []}, ("deleted users",): {"value": []},
        ("driveItem", LOOP): _links.REFUSED, ("site at", "/contentstorage/CSP_1"): _links.REFUSED})

    async def unpaced(*args, **kwargs):
        return 0
    monkeypatch.setattr(graph_rate_limiter, "acquire", unpaced)
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **k: original(*a, **dict(k, transport=httpx.MockTransport(edge))))
    return edge


def unlock(edge):
    edge.answers["site at", "/personal/jane_doe_contoso_com"] = {"id": "jane"}
    edge.answers["driveItem", LOCKED] = {"id": "real", "name": "plan.pdf", "file": {}, "eTag": "v1", "size": 5,
        "parentReference": {"driveId": "d"}, "@microsoft.graph.downloadUrl": f"https://{_links.MY}/download"}
    edge.answers["graph", "/drives/d/items/real"] = edge.answers["driveItem", LOCKED]


@contextmanager
def old_build():
    """731bba0e: Microsoft's answer to the link is all there is."""
    from shared import chat_capture, chat_capture_graph
    exclusion = chat_capture._file_exclusion

    async def link_only(self, source_url, error, rejection):
        raise error

    async def not_asked_by_id(self, link, file_id, error):
        raise error
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(chat_capture_graph.StrictChatGraphSource, "_recover_share", link_only)
        patch.setattr(chat_capture_graph.StrictChatGraphSource, "recover_first_share", not_asked_by_id)
        patch.setattr(chat_capture, "_file_exclusion", lambda error, url=None: {
            k: v for k, v in exclusion(error, url).items() if k != "link_readings"})
        yield


async def _shown(store, scope):
    async with store.factory() as db:
        issue = await db.scalar(text(f"SELECT {SNAPSHOT_ISSUE_SQL} FROM (SELECT status, extra_data FROM snapshots WHERE id=:s) ps"),
                                {"s": scope.snapshot_id})
    return snapshot_issue_details(issue, None).get("chatSourceExclusions")


@pytest.fixture
async def cycle(store, source_adapter, microsoft):
    """run(): one backup of the user, whose chat "links" holds one message with the three links; .real: the source over HTTP."""
    source, storage = source_adapter.source, Files(store.backend)
    source.chats.append({"id": "links", "topic": "Links"})
    source.messages["links"] = [{**msg(n), "chatId": "links"} for n in (1, 2)]
    source.messages["links"][1]["attachments"] = [
        {"id": name, "contentType": "reference", "contentUrl": url, "name": name} for name, url in
        (("Home.aspx", PAGE), ("plan.pdf", LOCKED), ("Plan.loop", LOOP))]
    single = source_adapter.single = []

    async def get_message(chat_id, message_id):
        single.append(message_id)
        return dict(next(m for m in source.messages[chat_id] if m["id"] == message_id))
    source.get_message = get_message
    feed, rounds = [], []
    delta_source(source, feed, rounds, [], latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    backup, first = _backup(store, source, storage, rounds, feed), [await legacy_scope(store)]
    async with _links.reader("pool-app") as real:
        def fresh():     # each run has its own source
            _over_http(source, real)
            source.site_opened = getattr(real, "site_opened", None)
            for cache in (real._site_drives, real._foreign_hosts, real._share_sites):
                cache.clear()

        async def run(**changes):
            fresh()
            microsoft.asked.clear(), single.clear(), source.message_calls.clear()
            scope, result = await backup(*(first.pop() for _ in first[:1]), **changes)
            run.files = await _files(store, scope, storage)
            return scope, result
        run.source, run.single, run.storage = source, single, storage
        yield run


async def test_a_user_stuck_on_page_locked_and_loop_links_completes_and_gets_the_file_after_the_unlock(store, cycle, microsoft, caplog):
    source, asked_by_name = cycle.source, lambda: [q for q in microsoft.asked if q[0] != "host"]
    with old_build():
        _, result = await cycle()
        assert result["outcome"] == "partial" and "attachments unresolved" in result["failure_reason"]

    caplog.set_level("INFO")
    healed, result = await cycle()
    assert result["outcome"] == "complete", result["failure_reason"]
    left = {"reason": "onedrive_owner_left", "sub_reason": "no_account", "http_status": 423, "code": "notAllowed",
            "inner_code": "resourceLocked", "site": JANE}
    loop = {"reason": "loop_component", "http_status": 403, "code": "accessDenied", "site": LOOPS}
    page = {"reason": "sharepoint_page", "http_status": 400, "code": "invalidRequest"}
    assert cycle.files == {"Home.aspx": (None, page, None), "plan.pdf": (None, left, None), "Plan.loop": (None, loop, None)}
    shown = await _shown(store, healed)
    assert shown["metadataOnlyItems"] == shown["reasonsTotal"] == 3 and shown["chatsTotal"] == 1
    reasons = {r["reason"]: r for r in shown["reasons"]}
    locked = reasons["onedrive_owner_left"]
    assert locked.pop("firstSeenAt") == locked.pop("lastAskedAt") and "OneDrive" in locked.pop("text")
    assert locked.pop("examples") == [{"chatId": "links", "name": "Links", "count": 1, "files": ["plan.pdf"]}]
    assert locked == {"side": "tenant", "reason": "onedrive_owner_left", "subReason": "no_account", "httpStatus": 423, "code": "notAllowed",
                      "innerCode": "resourceLocked", "host": "sharepoint_my", "site": JANE, "files": 1, "chats": 1, "timesAsked": 1}
    assert {k: v for k, v in reasons["sharepoint_page"].items() if k not in ("text", "examples")} == {
        "side": "none", "reason": "sharepoint_page", "httpStatus": 400, "code": "invalidRequest", "host": "sharepoint", "files": 1, "chats": 1}
    line, = [r.getMessage() for r in caplog.records if "chat_source_held" in r.getMessage() and "onedrive_owner_left" in r.getMessage()]
    for part in ("status=423", "code=notAllowed", "inner_code=resourceLocked", f"site={JANE}", "sub_reason=no_account", "files=1", "times_asked=1", "side=tenant"):
        assert part in line

    # Still locked: one question per locked place, no chat, message or file is read, and the count goes on.
    still, result = await cycle()
    assert result["outcome"] == "complete" and cycle.single == [] and source.message_calls == []
    assert sorted(asked_by_name()) == [("site at", "/contentstorage/CSP_1"), ("site at", "/personal/jane_doe_contoso_com")]
    again = next(r for r in (await _shown(store, still))["reasons"] if r["reason"] == "onedrive_owner_left")
    assert again["timesAsked"] == 2 and again["firstSeenAt"] < again["lastAskedAt"]

    # Unlocked by the customer's administrator: the next run reads that one message and has the file.
    unlock(microsoft)
    opened, result = await cycle()
    assert result["outcome"] == "complete" and cycle.single == [source.messages["links"][1]["id"]] and source.message_calls == []
    assert cycle.files == {"Home.aspx": (None, page, None), "plan.pdf": (b"bytes", None, None), "Plan.loop": (None, loop, None)}
    assert [r["reason"] for r in (await _shown(store, opened))["reasons"]] == ["loop_component", "sharepoint_page"]

    _, result = await cycle()
    assert result["outcome"] == "complete" and cycle.single == []
    assert asked_by_name() == [("site at", "/contentstorage/CSP_1")]


async def test_a_locked_onedrive_of_an_active_user_completes_after_48_hours_and_is_still_asked(store, cycle, microsoft):
    microsoft.answers["users", "startsWith(userPrincipalName,'jane')"] = {"value": [_links.LICENSED]}
    for _ in range(3):
        _, result = await cycle()
        assert result["outcome"] == "partial"
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE chat_capture_attempts SET created_at = created_at - interval '49 hours'"))
    settled, result = await cycle()
    assert result["outcome"] == "complete", result["failure_reason"]
    locked = next(r for r in (await _shown(store, settled))["reasons"] if "OneDrive" in r["text"])
    assert (locked["reason"], locked["owner"], locked["innerCode"], locked["site"]) == (
        "onedrive_locked", "Jane.Doe@contoso.com", "resourceLocked", JANE)
    # A run that had no reason to read the chat says nothing about the lock: the next full read is not PARTIAL again.
    cycle.source.chats.append({"id": "new", "topic": "New"})
    cycle.source.messages["new"] = [{**msg(3), "chatId": "new"}]
    assert (await cycle())[1]["outcome"] == "complete" and cycle.single == [] and "links" not in cycle.source.message_calls
    _, result = await cycle(full_backup=True)
    assert result["outcome"] == "complete" and cycle.files["plan.pdf"][1]["reason"] == "onedrive_locked", result["failure_reason"]
    unlock(microsoft)
    _, result = await cycle()
    assert result["outcome"] == "complete" and cycle.files["plan.pdf"] == (b"bytes", None, None)


async def test_a_reopened_onedrive_that_refuses_the_file_changes_nothing_and_is_asked_once(store, cycle, microsoft):
    assert (await cycle())[1]["outcome"] == "complete"
    microsoft.answers["site at", "/personal/jane_doe_contoso_com"] = {"id": "jane"}
    microsoft.answers["driveItem", LOCKED] = microsoft.answers["drives", "jane"] = _links.REFUSED
    for run in range(2):
        _, result = await cycle()
        assert result["outcome"] == "complete", result["failure_reason"]
        record = cycle.files["plan.pdf"][1]
        assert record["reason"] == "onedrive_owner_left" and record["asked_again"]["http_status"] == 403
        assert bool(cycle.single) is (run == 0)


async def test_a_file_recorded_missing_whose_onedrive_is_locked_now_says_so_at_once(store, cycle, microsoft):
    """The upgrade asks again for it: the lock is Microsoft's newer answer, and no user goes PARTIAL for it."""
    microsoft.answers["users", "startsWith(userPrincipalName,'jane')"] = {"value": [_links.LICENSED]}
    cycle.source.messages["links"][1]["attachments"] = [{"id": GUID, "contentType": "reference", "contentUrl": LOCKED, "name": "plan.pdf"}]
    locked = microsoft.answers.pop(("driveItem", LOCKED))
    with old_build():
        scope, result = await cycle()
        assert result["outcome"] == "complete" and cycle.files[GUID][1]["reason"] == "not_found"
    async with store.factory.begin() as session:
        await session.execute(text("UPDATE resources SET metadata = (metadata::jsonb - 'chat_hash_links' - 'chat_hash_link_runs')::json"))
    microsoft.answers["driveItem", LOCKED] = locked
    _, result = await cycle()
    assert result["outcome"] == "complete" and cycle.files[GUID][1]["reason"] == "onedrive_locked", result["failure_reason"]
    unlock(microsoft)
    _, result = await cycle()
    assert result["outcome"] == "complete" and cycle.files[GUID] == (b"bytes", None, None)


@pytest.mark.parametrize("known", ["first seen now", "recorded by an older build"])
async def test_a_copied_loop_component_is_noted_with_its_container_and_stored_after_the_grant(store, cycle, microsoft, monkeypatch, known):
    """"Copy component" gives /:fl:/g/contentstorage/<container>/<token>. The older build never asked for the container: open for
    48 hours, then a refusal without a cause, and no run asked whether the container had opened."""
    from shared import chat_capture_graph
    copied = f"{LOOPS.replace('/contentstorage', '/:fl:/g/contentstorage')}/IQDtoken"
    noted = {"copied": (None, {"reason": "loop_component", "http_status": 403, "code": "accessDenied", "site": LOOPS}, None)}
    cycle.source.messages["links"][1]["attachments"] = [{"id": "copied", "contentType": "reference", "contentUrl": copied, "name": "Plan.loop"}]
    microsoft.answers["driveItem", copied] = _links.NO_SUCH_FILE
    if known != "first seen now":
        with monkeypatch.context() as older:
            older.setattr(chat_capture_graph, "sharing_site", lambda parsed: None)
            for _ in range(3):
                assert (await cycle())[1]["outcome"] == "partial"
            async with store.factory.begin() as session:
                await session.execute(text("UPDATE chat_capture_attempts SET created_at = created_at - interval '49 hours'"))
            assert (await cycle())[1]["outcome"] == "complete" and cycle.files["copied"][1]["reason"] == "repeated_refusal"
        _, result = await cycle()   # the upgrade itself asks for nothing
        assert result["outcome"] == "complete" and microsoft.asked == [] and cycle.files["copied"][1]["reason"] == "repeated_refusal"
        monkeypatch.setenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "0")   # its weekly check
    _, result = await cycle()
    assert result["outcome"] == "complete" and cycle.files == noted, result["failure_reason"]
    monkeypatch.delenv("CHAT_INCREMENTAL_RECONCILE_HOURS", raising=False)
    _, result = await cycle()
    assert result["outcome"] == "complete" and microsoft.asked == [("site at", "/contentstorage/CSP_1")] and cycle.files == noted
    microsoft.answers["site at", "/contentstorage/CSP_1"] = {"id": "csp"}
    microsoft.answers["driveItem", copied] = microsoft.answers["graph", "/drives/d/items/loop"] = {
        "id": "loop", "name": "Plan.loop", "file": {}, "eTag": "v1", "size": 5, "parentReference": {"driveId": "d"},
        "@microsoft.graph.downloadUrl": f"https://{_links.MY}/download"}
    _, result = await cycle()
    assert result["outcome"] == "complete" and cycle.files == {"copied": (b"bytes", None, None)}, result["failure_reason"]
