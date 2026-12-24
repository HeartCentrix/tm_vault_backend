"""When is a chat file recorded without its bytes asked for again? One row per reason, one test per trigger, over the
build's own resolver and the real backup entry; only the HTTP edge and the chat listing are replaced."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import func, select, text

from shared import models
from shared.chat_capture_graph import StrictChatGraphSource, _share_path
from test_chat_capture_postgres import _age_attempts
from test_chat_catalogue_entry_postgres import api, legacy_scope, source_adapter  # noqa: F401  (fixture)
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_chat_certificate_lookup_postgres import Files, _files, _over_http
from test_chat_changed_only_postgres import Feed, msg, sliceable, stamp
from test_chat_page_links_postgres import _links, microsoft  # noqa: F401  (fixture)

pytestmark = pytest.mark.integration

HOST, MY, TEAM = _links.HOST, _links.MY, _links.TEAM
LINKS = {
    "refused_400": TEAM + "/Odd/a400.docx", "refused_403": TEAM + "/Odd/a403.docx", "refused_423": TEAM + "/Odd/a423.docx",
    "app_content_denied": TEAM + "/Shared%20Documents/denied.docx", "malware": TEAM + "/Shared%20Documents/virus.docx",
    "not_found": TEAM + "/Shared%20Documents/gone.docx", "not_listed": TEAM + "/Shared%20Documents/hidden.docx",
    "external_tenant": "https://fabrikam.sharepoint.com/sites/X/Docs/theirs.docx", "sharepoint_page": _links.PAGE,
    "loop_component": _links.LOOP, "onedrive_owner_left": _links.LOCKED,
    "onedrive_locked": f"https://{MY}/personal/bob_contoso_com/Documents/bob.pdf",
    "site_locked": f"https://{HOST}/sites/Closed/Shared%20Documents/closed.docx"}
SITES = {"loop_component": "/contentstorage/CSP_1", "onedrive_owner_left": "/personal/jane_doe_contoso_com",
         "onedrive_locked": "/personal/bob_contoso_com", "site_locked": "/sites/Closed"}
ALL, NONE = set(LINKS), set()
REACHED = ALL - {"loop_component"}   # an incremental run asks first whether the container opened: closed, it asks nothing about links into it


def item(name, **more):
    return {"id": name, "name": LINKS[name].rsplit("/", 1)[1], "file": {}, "eTag": "v1", "size": 5, "webUrl": LINKS[name],
            "parentReference": {"driveId": "d"}, **more}


def content(name):
    return ("graph", f"/drives/d/items/{name}/content"), ("graph", _share_path(LINKS[name]) + "/content")


def closed():
    """Every file as Microsoft refuses it."""
    lib = "/drives/lib/root"
    refused = {("driveItem", LINKS[name]): answer for name, answer in {
        "refused_400": _links.NOT_A_DRIVE_ITEM, "refused_403": _links.REFUSED, "refused_423": _links.BLOCKED,
        "app_content_denied": item("app_content_denied"), "malware": item("malware"), "not_found": _links.MISSING,
        "not_listed": _links.REFUSED, "external_tenant": _links.REFUSED, "sharepoint_page": _links.NOT_A_DRIVE_ITEM,
        "loop_component": _links.REFUSED, "onedrive_owner_left": _links.BLOCKED, "onedrive_locked": _links.BLOCKED,
        "site_locked": _links.BLOCKED}.items()}
    return {**refused, ("drives", "team"): {"value": [{"id": "lib", "webUrl": TEAM + "/Shared%20Documents"}]},
            ("graph", f"{lib}:/hidden.docx"): _links.REFUSED, ("graph", f"{lib}/children"): {"value": []},
            ("graph", "/sites/fabrikam.sharepoint.com"): _links.NOT_A_DRIVE_ITEM,
            **dict.fromkeys(content("app_content_denied"), _links.REFUSED),
            **dict.fromkeys(content("malware"), (403, "malwareDetected")),
            ("users", "startsWith(userPrincipalName,'bob')"): {"value": [{**_links.LICENSED, "userPrincipalName": "bob@contoso.com"}]},
            **{("site at", path): _links.REFUSED if name == "loop_component" else _links.BLOCKED for name, path in SITES.items()}}


@pytest.fixture
async def user(store, source_adapter, microsoft, monkeypatch):
    """A user whose chat holds one message per reason, every file settled, the last backup COMPLETED."""
    source, storage, feed = source_adapter.source, Files(store.backend), Feed(source_adapter.source)
    source.chats[:] = [{"id": "links", "topic": "Links"}]
    names = list(LINKS)
    messages = source.messages["links"] = [{**msg(n), "chatId": "links", "attachments": [
        {"id": name, "contentType": "reference", "contentUrl": LINKS[name], "name": name}]} for n, name in enumerate(names)]
    slices = sliceable(source)
    microsoft.answers.update(closed())
    edge_call = type(microsoft).__call__

    def edge(self, request):
        answer = self.answers.get(self.question(request)) if request.url.host == "graph.microsoft.com" else None
        if isinstance(answer, type):
            self.asked.append(self.question(request))
            raise answer("no answer", request=request)
        return edge_call(self, request)
    monkeypatch.setattr(type(microsoft), "__call__", edge)

    async def unpaused(*args, **kwargs):
        return None

    async def latest(chat_id):
        return max(datetime.fromisoformat(m["lastModifiedDateTime"].replace("Z", "+00:00")) for m in source.messages[chat_id])
    source.latest_message_change = latest
    monkeypatch.setattr(StrictChatGraphSource, "_pause", unpaused)
    first = [await legacy_scope(store)]
    state = SimpleNamespace(source=source, messages=messages, slices=slices, edge=microsoft)
    async with _links.reader("pool-app") as real:
        async def run(*changed, **options):
            _over_http(source, real)
            source.site_opened = real.site_opened
            for cache in (real._site_drives, real._foreign_hosts, real._share_sites):
                cache.clear()   # each run has its own source
            microsoft.asked.clear(), source.message_calls.clear()
            feed.queue[:] = [list(changed)]
            scope = first.pop() if first else await store.new_scope()
            result = await api().run_chat_catalogue_resource(resource_id=scope.resource_id, snapshot_id=scope.snapshot_id,
                writer_enabled=True, graph_client=object(), session_factory=store.factory, storage=storage, concurrency=1, **options)
            async with store.factory.begin() as session:
                (await session.get(models.Snapshot, scope.snapshot_id)).status = (
                    models.SnapshotStatus.COMPLETED if result["outcome"] == "complete" else models.SnapshotStatus.PARTIAL)
            state.files, state.result = await _files(store, scope, storage), result
            return scope

        def asked():
            """The files asked for by this run."""
            questions = {q[1] for q in microsoft.asked if q[0] == "driveItem"}
            return {name for name, link in LINKS.items() if link in questions}

        def stored():
            held = {name for name, (data, _, _) in state.files.items() if data == b"bytes"}
            assert all(state.files[name][1] is None for name in held)   # the record is gone with it
            return held

        async def rows():
            async with store.factory() as session:
                return [await session.scalar(select(func.count()).select_from(table)) for table in (
                    models.ChatItemVersion, models.ChatInventory)]
        state.run, state.asked, state.stored, state.rows = run, asked, stored, rows
        for _ in range(3):
            await run()
            assert state.result["outcome"] == "partial"
        await _age_attempts(store, 49)
        await run()
        assert state.result["outcome"] == "complete", state.result["failure_reason"]
        assert {name: record["reason"] for name, (_, record, _) in state.files.items()} == {
            name: "repeated_refusal" if name.startswith("refused_") else name for name in LINKS}
        state.settled = state.files
        yield state


def serve(user, *, sites=()):
    """Microsoft hands out every file from now on; a closed site still says so unless it is in ``sites``."""
    for name in LINKS:
        user.edge.answers["driveItem", LINKS[name]] = user.edge.answers["graph", f"/drives/d/items/{name}"] = item(
            name, **{"@microsoft.graph.downloadUrl": f"https://{MY}/download"})
    for name in sites:
        user.edge.answers["site at", SITES[name]] = {"id": name}


def now(seconds=60):
    return datetime.now(timezone.utc).replace(microsecond=0) + timedelta(seconds=seconds)


def new_message(user):
    added = {**msg(500, modified=now()), "chatId": "links", "createdDateTime": stamp(now())}
    user.messages.append(added)
    return added


def edit(user, *names):
    for n, name in enumerate(LINKS):
        if name in names:
            user.messages[n] = {**user.messages[n], "body": {"contentType": "html", "content": "edited"},
                                "lastModifiedDateTime": stamp(now()), "etag": "edited"}
            yield user.messages[n]


def weekly(monkeypatch, pages=None):
    monkeypatch.setenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "0")   # due on every run
    if pages is not None:
        monkeypatch.setenv("CHAT_RECONCILE_SLICE_PAGES", str(pages))


TRIGGERS = {
    "a next run, nothing changed": NONE, "b new message in the chat": NONE, "c its message edited": REACHED,
    "d weekly check due": REACHED, "d weekly check due, slices off": REACHED, "d weekly check due and a new message": REACHED,
    "f requested full backup": ALL, "g site answers again": set(SITES)}


@pytest.mark.parametrize("trigger", TRIGGERS)
async def test_when_a_recorded_file_is_asked_for_again_and_stored(user, monkeypatch, trigger):
    changed, options = [], {}
    serve(user, sites=SITES if trigger[0] == "g" else ())
    if "new message" in trigger:
        changed.append(new_message(user))
    if "edited" in trigger:
        changed.extend(edit(user, *LINKS))
    if "weekly" in trigger:
        weekly(monkeypatch, 0 if "off" in trigger else None)
    if "full backup" in trigger:
        options["full_backup"] = True
    await user.run(*changed, **options)
    assert user.result["outcome"] == "complete", user.result["failure_reason"]
    assert (user.asked(), user.stored()) == (TRIGGERS[trigger], TRIGGERS[trigger])


async def test_an_edit_asks_for_the_files_of_that_message_only(user):
    serve(user)
    await user.run(*edit(user, "refused_403"))
    assert (user.asked(), user.stored()) == ({"refused_403"}, {"refused_403"})


async def test_a_weekly_check_in_slices_asks_when_its_slice_reaches_the_message(user, monkeypatch):
    """A chat longer than CHAT_RECONCILE_SLICE_PAGES is checked over several runs, newest first: once per file and check."""
    user.messages.extend({**msg(100 + n), "chatId": "links"} for n in range(90))   # one page of 50 a run
    await user.run(full_backup=True)
    serve(user)
    weekly(monkeypatch, 1)
    asked = []
    for _ in range(3):
        await user.run()
        assert user.result["outcome"] == "complete" and user.source.message_calls == []
        asked.append(user.asked())
    assert asked[0] == NONE and asked[1] | asked[2] == REACHED and not asked[1] & asked[2] and user.stored() == REACHED


async def test_the_same_answer_at_the_weekly_check_changes_nothing(user, monkeypatch):
    weekly(monkeypatch)
    before, rows = user.files, await user.rows()
    for _ in range(3):
        await user.run()
        assert user.result["outcome"] == "complete", user.result["failure_reason"]
        assert user.asked() == REACHED and user.files == before and await user.rows() == rows
        links = [q[1] for q in user.edge.asked if q[0] == "driveItem"]
        # Once per file and check; the second question for a denied download pins the file's version (_share_stream).
        assert {name: links.count(LINKS[name]) for name in LINKS} == {**dict.fromkeys(LINKS, 1), "app_content_denied": 2, "loop_component": 0}


# No verdict, or another one than the recorded: each a refusal of the edge, or how the connection fails.
ANSWERS = {"429": (429, "activityLimitReached"), "429 wait": (429, "activityLimitReached", None, {"Retry-After": "120"}),
           "503": (503, "serviceNotAvailable"), "401": (401, "unauthenticated"), "another 4xx": (415, "notSupported"),
           "423 wait": (423, "notAllowed", "resourceLocked", {"Retry-After": "120"}),
           "no connection": httpx.ConnectError, "timeout": httpx.ReadTimeout}
VERDICTS = {"403": _links.REFUSED, "404": _links.MISSING}   # a file never recorded before settles on these, or in two days
DOWNLOADS = ("app_content_denied", "malware", "refused_400")


def link_of(*names):
    return {("driveItem", LINKS[name]) for name in names}


def fail(user, answer, links=(), downloads=()):
    """From now on ``answer`` is all Microsoft says to these links, and to these downloads after their link names the file."""
    for name in downloads:
        user.edge.answers["driveItem", LINKS[name]] = item(name)
    questions = link_of(*links) | {q for name in downloads for q in content(name)}
    user.edge.answers.update(dict.fromkeys(questions, {**ANSWERS, **VERDICTS}[answer]))


def kept(user, before):
    assert (user.result["outcome"], user.result["failure_reason"]) == ("complete", None)
    assert user.files == before


@pytest.mark.parametrize("answer", [*ANSWERS, *VERDICTS])
@pytest.mark.parametrize("phase", ["link", "download"])
async def test_only_success_changes_a_recorded_file_at_the_weekly_check(user, monkeypatch, phase, answer):
    """A record stays as it is, whatever Microsoft answers instead of the file: no new version, no user PARTIAL."""
    names = LINKS if phase == "link" else DOWNLOADS
    fail(user, answer, **{phase + "s": names})
    weekly(monkeypatch)
    before, rows = user.files, await user.rows()
    await user.run()
    kept(user, before)
    assert user.asked() == REACHED and await user.rows() == rows
    serve(user)   # and it is still asked for: the next check that gets the file stores it
    await user.run()
    assert user.result["outcome"] == "complete" and user.stored() == REACHED


@pytest.mark.parametrize("answer", ["503", "404"])
@pytest.mark.parametrize("route", ["message edited", "full backup", "weekly, slices off", "weekly and a new message"])
async def test_only_success_changes_a_recorded_file_on_every_route(user, monkeypatch, route, answer):
    fail(user, answer, links=ALL - set(DOWNLOADS), downloads=DOWNLOADS)
    if "weekly" in route:
        weekly(monkeypatch, 0 if "off" in route else None)
    changed = [*edit(user, *LINKS)] if "edited" in route else [new_message(user)] if "new" in route else []
    before = user.files
    await user.run(*changed, full_backup="full" in route)
    kept(user, before)
    assert user.asked() == (ALL if "full" in route else REACHED)


async def test_a_reopened_site_that_does_not_answer_for_the_file_is_asked_again_by_the_next_run(user):
    serve(user, sites=SITES)
    fail(user, "503", links=SITES)
    before = user.files
    for _ in range(2):
        await user.run()
        kept(user, before)
        assert user.asked() == set(SITES)
    serve(user, sites=SITES)
    await user.run()
    assert user.result["outcome"] == "complete" and user.stored() == set(SITES)


async def test_a_reopened_site_that_no_longer_has_the_file_is_asked_once_and_then_weekly(user, monkeypatch):
    serve(user, sites=SITES)
    fail(user, "404", links=ALL)
    before = {name: record["reason"] for name, (_, record, _) in user.files.items()}
    for asked in (set(SITES), NONE):
        await user.run()
        assert user.result["outcome"] == "complete" and user.asked() == asked
        assert {name: record["reason"] for name, (_, record, _) in user.files.items()} == before
    serve(user, sites=SITES)
    weekly(monkeypatch)
    await user.run()
    assert user.result["outcome"] == "complete" and user.stored() == ALL


async def test_a_recorded_file_that_our_storage_refuses_is_a_gap_the_next_run_closes(user, monkeypatch):
    """Microsoft handed it out: the fault is ours, so it is not filed under Microsoft's old answer."""
    serve(user)
    with monkeypatch.context() as broken:
        async def refuse(*args, **kwargs):
            raise OSError("storage is full")
        broken.setattr("shared.chat_capture.upload_capture_content", refuse)
        await user.run(*edit(user, "refused_403"))
        assert user.result["outcome"] == "partial"
    await user.run()
    assert user.result["outcome"] == "complete" and "refused_403" in user.stored()


@pytest.mark.parametrize("answer", ANSWERS)
async def test_a_file_never_recorded_leaves_the_chat_incomplete_on_the_same_failures(user, monkeypatch, answer):
    monkeypatch.setitem(LINKS, "new_link", TEAM + "/Odd/new1.docx")
    monkeypatch.setitem(LINKS, "new_download", TEAM + "/Odd/new2.docx")
    fail(user, answer, links=["new_link"], downloads=["new_download"])
    before, added = user.files, new_message(user)
    added["attachments"] = [{"id": name, "contentType": "reference", "contentUrl": LINKS[name], "name": name}
                            for name in ("new_link", "new_download")]
    await user.run(added)
    assert user.result["outcome"] == "partial" and "2 attachments unresolved" in user.result["failure_reason"]
    assert user.asked() >= {"new_link", "new_download"} and not user.files.keys() & {"new_link", "new_download"}
    assert {name: user.files[name] for name in before} == before   # the recorded ones beside them stand


async def test_the_record_of_this_users_backup_stands_when_another_member_has_the_file(store, user):
    serve(user)
    scope = await user.run(full_backup=True)
    assert user.stored() == ALL
    async with store.factory.begin() as session:   # that backup was another member's
        other = uuid4()
        session.add(models.Resource(id=other, tenant_id=scope.tenant_id, type=models.ResourceType.USER_CHATS,
                                    external_id="other", display_name="Other", extra_data={"user_id": "other"}))
        await session.flush()
        await session.execute(text("UPDATE snapshots SET resource_id=:r WHERE id=:s"), {"r": other, "s": scope.snapshot_id})
        await session.execute(text("UPDATE chat_capture_attempts SET resource_id=:r, principal_id='other' WHERE snapshot_id=:s"),
                              {"r": other, "s": scope.snapshot_id})
    fail(user, "503", links=LINKS)
    await user.run(full_backup=True)
    kept(user, user.settled)


async def test_a_former_members_files_are_not_asked_for_by_the_weekly_check(user, monkeypatch):
    """Their copy of the chat no longer changes and is linked, due or not; a site that answers again and a full backup ask."""
    user.source.chats[0].update(chatType="group", members=[{"userId": "someone", "visibleHistoryStartDateTime": "0001-01-01T00:00:00Z"}])
    user.messages.append({**msg(400), "chatId": "links", "messageType": "systemEventMessage", "eventDetail": {
        "@odata.type": "#microsoft.graph.membersDeletedEventMessageDetail", "members": [{"id": "principal-alpha"}]}})
    await user.run()
    assert user.result["outcome"] == "complete" and user.asked() == REACHED   # read once more, as a former member
    serve(user)
    weekly(monkeypatch)
    await user.run()
    assert user.result["outcome"] == "complete" and user.asked() == user.stored() == NONE
    serve(user, sites=SITES)
    fail(user, "503", links=SITES)
    before = user.files
    await user.run()
    kept(user, before)
    assert user.asked() == set(SITES)
    serve(user, sites=SITES)
    await user.run()
    assert user.result["outcome"] == "complete" and user.asked() == user.stored() == set(SITES)
    await user.run(full_backup=True)
    assert user.result["outcome"] == "complete" and user.stored() == ALL


async def test_files_of_a_chat_read_through_the_export_are_asked_for_only_when_their_message_changes(user, monkeypatch):
    """Microsoft refuses the chat itself (403): only the export's rows modified since the last backup are read, whatever is due."""
    from shared.chat_capture_graph import ChatGraphError
    exported = []

    def refused(*args, **kwargs):
        raise ChatGraphError("Graph capture metadata failed with HTTP 403", status_code=403)

    async def pages(chat_id):
        refused()
        yield

    async def refuse(*args, **kwargs):
        refused()

    async def export_messages(since, until, chats):
        return {"links": [dict(m) for m in exported]}
    user.source.iter_message_pages, user.source.export_messages = pages, export_messages
    for name in ("latest_message_change", "messages_modified_after", "message_slice", "get_message"):
        setattr(user.source, name, refuse)
    serve(user, sites=SITES)
    weekly(monkeypatch)
    for options in ({}, {"full_backup": True}):
        await user.run(**options)
        assert user.result["outcome"] == "complete", user.result["failure_reason"]
        assert user.asked() == user.stored() == NONE
    exported.extend(edit(user, "refused_403"))
    fail(user, "503", downloads=["refused_403"])
    before = user.files
    await user.run()
    kept(user, before)
    serve(user)
    exported[:] = edit(user, "refused_403")
    await user.run()
    assert user.result["outcome"] == "complete" and user.asked() == user.stored() == {"refused_403"}
