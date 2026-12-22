"""Chat links behind which Microsoft gives no file (live answers of 2026-12-22): SharePoint pages, lists and sites answer 400,
Loop components in an embedded container 403, files of a locked OneDrive 423. Each settles on a proof only."""
from __future__ import annotations

import base64
import re
from urllib.parse import unquote, urlsplit

import httpx
import pytest

from shared import chat_capture
from shared.chat_capture_graph import ChatGraphError, StrictChatGraphSource
from shared.chat_catalogue_identity import SOURCE_EXCLUSION_FIELD, SOURCE_UNAVAILABLE_FIELD, source_unavailable_note
from test_chat_certificate_lookup import reader

HOST, MY = "contoso.sharepoint.com", "contoso-my.sharepoint.com"
TEAM = f"https://{HOST}/sites/Team"
PAGE, LISTS = TEAM + "/SitePages/Home.aspx", TEAM + "/Lists/Team%20tasks"
LOOP = f"https://{HOST}/contentstorage/CSP_1/Document%20Library/LoopAppData/Plan.loop"
JANE = f"https://{MY}/personal/jane_doe_contoso_com"
LOCKED = JANE + "/Documents/Microsoft%20Teams%20Chat%20Files/plan.pdf"

NOT_A_DRIVE_ITEM = (400, "invalidRequest")
NO_SUCH_FILE = (403, "accessDenied", "sharesAccessDenied")
REFUSED = (403, "accessDenied")
MISSING = (404, "itemNotFound")
BLOCKED = (423, "notAllowed", "resourceLocked")
LICENSED = {"id": "u", "userPrincipalName": "Jane.Doe@contoso.com", "accountEnabled": True,
            "assignedPlans": [{"service": "SharePoint", "capabilityStatus": "Enabled"}]}


class Edge:
    """Microsoft's answers by question: a tuple is a refusal, anything else the body. Unknown questions answer 404."""

    def __init__(self, **answers):
        self.answers, self.asked = {("host",): {"id": "root"}, ("site at", "/sites/Team"): {"id": "team"},
                                    ("drives", "team"): {"value": []}}, []
        self.answers.update(answers.pop("answers", {}))

    def question(self, request):
        path = request.url.path.removeprefix("/v1.0")
        if share := re.match(r"/shares/u!([\w-]+)(?:/(\w+))?$", path):
            return share[2], base64.urlsafe_b64decode(share[1] + "=" * (-len(share[1]) % 4)).decode()
        if path in (f"/sites/{HOST}", f"/sites/{MY}"):
            return ("host",)
        if site := re.match(r"/sites/[^/:]+:(/.+)$", path):
            return "site at", unquote(site[1])
        if path == "/users":
            return "users", request.url.params["$filter"]
        if path == "/directory/deletedItems/microsoft.graph.user":
            return ("deleted users",)
        if drives := re.match(r"/sites/([^/]+)/drives$", path):
            return "drives", drives[1]
        return "graph", path

    def __call__(self, request):
        if request.url.host == "login.microsoftonline.com":
            return httpx.Response(200, json={"access_token": "t", "expires_in": 3600})
        question = self.question(request)
        self.asked.append(question)
        answer = self.answers.get(question, MISSING)
        if not isinstance(answer, tuple):
            return httpx.Response(200, json=answer)
        status, code, *more = answer
        error = {"code": code, **({"innerError": {"code": more[0]}} if more and more[0] else {})}
        return httpx.Response(status, headers=more[1] if len(more) > 1 else {}, json={"error": error})


@pytest.fixture
def capture(monkeypatch):
    """What a first capture records for a link: its exclusion, or the error that leaves the file open."""
    from shared.graph_rate_limiter import graph_rate_limiter
    original = httpx.AsyncClient

    async def unpaced(*args, **kwargs):
        return 0

    async def no_earlier_capture(*args):
        return None
    monkeypatch.setattr(graph_rate_limiter, "acquire", unpaced)
    monkeypatch.setattr(chat_capture, "_known_file", no_earlier_capture)
    monkeypatch.setattr(StrictChatGraphSource, "_pause", unpaced)

    async def run(edge, *links):
        monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **k: original(*a, **dict(k, transport=httpx.MockTransport(edge))))
        found = []
        async with reader() as source:
            for link in links:
                with pytest.raises(ChatGraphError) as caught:
                    await chat_capture._resolve_attachment(None, None, source, "att", "m", {"contentUrl": link})
                error = caught.value
                settled = chat_capture._source_unavailable(error, "CHAT_ATTACHMENT")
                found.append(chat_capture._file_exclusion(error, link) if settled else error)
        return found if len(links) > 1 else found[0]
    return run


def listed(template, path, drive=True):
    return {"webUrl": f"https://{HOST}{path}", "list": {"template": template}, **({"drive": {"id": "d"}} if drive else {})}


@pytest.mark.parametrize("link,answers,reason", [
    (PAGE, {"list": listed("webPageLibrary", "/sites/Team/SitePages")}, "sharepoint_page"),
    (f"https://{HOST}/SitePages/Home.aspx", {"list": listed("webPageLibrary", "/SitePages")}, "sharepoint_page"),
    (PAGE + "#section", {"list": listed("webPageLibrary", "/sites/Team/SitePages")}, "sharepoint_page"),
    (LISTS, {"list": listed("genericList", "/sites/Team/Lists/Team%20tasks", drive=False)}, "sharepoint_list"),
    (LISTS + "/AllItems.aspx", {"list": listed("events", "/sites/Team/Lists/Team%20tasks", drive=False)}, "sharepoint_list"),
    (TEAM, {"list": NOT_A_DRIVE_ITEM, "site": {"webUrl": TEAM}}, "sharepoint_site"),
    (TEAM + "/", {"list": NOT_A_DRIVE_ITEM, "site": {"webUrl": TEAM}}, "sharepoint_site"),
    (f"https://{HOST}/", {}, "sharepoint_site"),
])
async def test_a_page_list_or_site_link_is_kept_as_a_link(capture, link, answers, reason):
    asked = link.partition("#")[0]
    edge = Edge(answers={("driveItem", asked): NOT_A_DRIVE_ITEM, **{(k, asked.rstrip("/")): v for k, v in answers.items()}})
    assert await capture(edge, link) == {"reason": reason, "http_status": 400, "code": "invalidRequest"}


@pytest.mark.parametrize("answers", [
    {"list": listed("documentLibrary", "/sites/Team/Shared%20Documents")},        # a library holds files
    {"list": NOT_A_DRIVE_ITEM, "site": {"webUrl": TEAM}},                         # something inside the site, not the site
    {"list": REFUSED}, {"list": (503, "serviceNotAvailable")}, {"list": (429, "tooManyRequests", None, {"Retry-After": "120"})},
    {"list": {"webUrl": TEAM + "/x"}},                                            # no template: nothing is proven
])
async def test_a_400_without_that_proof_stays_open(capture, answers):
    link = TEAM + "/Something/x.aspx"
    edge = Edge(answers={("driveItem", link): NOT_A_DRIVE_ITEM, **{(k, link): v for k, v in answers.items()}})
    assert isinstance(await capture(edge, link), ChatGraphError)


async def test_a_page_that_is_gone_is_not_at_the_linked_location(capture):
    """Microsoft answers 403 for it, as for any path that is not there; its page library is a hidden one."""
    link = TEAM + "/SitePages/Gone.aspx"
    drives = {"value": [{"id": "files", "webUrl": TEAM + "/Shared%20Documents"},
                        {"id": "pages", "webUrl": TEAM + "/SitePages", "system": {}},
                        {"id": "theme", "webUrl": TEAM + "/_catalogs/theme", "system": {}}]}
    edge = Edge(answers={("driveItem", link): NO_SUCH_FILE, ("drives", "team"): drives})
    assert await capture(edge, link) == {"reason": "not_found", "http_status": 404, "code": "itemNotFound", "link_readings": 1}
    # The page exists, only the link was refused: it is still a page, never downloaded as a file.
    edge.answers["graph", "/drives/pages/root:/Gone.aspx"] = {
        "id": "p", "name": "Gone.aspx", "file": {}, "parentReference": {"driveId": "pages"}}
    assert (await capture(edge, link))["reason"] == "sharepoint_page"


async def test_a_loop_component_in_a_container_the_app_may_not_open(capture):
    edge = Edge(answers={("driveItem", LOOP): REFUSED, ("site at", "/contentstorage/CSP_1"): REFUSED})
    assert await capture(edge, LOOP) == {"reason": "loop_component", "http_status": 403, "code": "accessDenied",
                                         "site": f"https://{HOST}/contentstorage/CSP_1"}
    edge.answers["site at", "/contentstorage/CSP_1"] = MISSING   # the container is gone
    assert (await capture(edge, LOOP))["reason"] == "not_found"
    edge.answers["site at", "/contentstorage/CSP_1"] = {"id": "csp"}   # access was granted: an ordinary refusal, open
    edge.answers["drives", "csp"] = {"value": []}
    assert isinstance(await capture(edge, LOOP), ChatGraphError)


async def test_a_refused_ordinary_site_is_our_permission_gap_and_stays_open(capture):
    link = TEAM + "/Shared%20Documents/plan.docx"
    edge = Edge(answers={("driveItem", link): REFUSED, ("site at", "/sites/Team"): REFUSED})
    assert isinstance(await capture(edge, link), ChatGraphError)


@pytest.mark.parametrize("users,deleted,sub,owner", [
    ([], [{"id": "12345678-1234-1234-1234-123456789000", "userPrincipalName": "12345678123412341234123456789000Jane.Doe@contoso.com"}],
     "deleted", "Jane.Doe@contoso.com"),
    ([], [], "no_account", None),
    ([{**LICENSED, "userPrincipalName": "jane.other@contoso.com"}], REFUSED, "no_account", None),   # deleted users not readable
    ([{**LICENSED, "accountEnabled": False}], None, "disabled", "Jane.Doe@contoso.com"),
    ([{**LICENSED, "assignedPlans": [{"service": "SharePoint", "capabilityStatus": "Deleted"},
                                     {"service": "exchange", "capabilityStatus": "Enabled"}]}], None, "unlicensed", "Jane.Doe@contoso.com"),
])
async def test_a_file_in_the_locked_onedrive_of_someone_who_left_settles_at_once(capture, users, deleted, sub, owner):
    other = JANE + "/Documents/other.jpg"
    edge = Edge(answers={("driveItem", LOCKED): BLOCKED, ("driveItem", other): BLOCKED, ("site at", "/personal/jane_doe_contoso_com"): BLOCKED,
                         ("users", "startsWith(userPrincipalName,'jane')"): {"value": users}})
    if deleted is not None:
        edge.answers["deleted users",] = deleted if isinstance(deleted, tuple) else {"value": deleted}
    first, second = await capture(edge, LOCKED, other)
    assert first == second == {"reason": "onedrive_owner_left", "sub_reason": sub, "http_status": 423, "code": "notAllowed",
                               "inner_code": "resourceLocked", "site": JANE, **({"owner": owner} if owner else {})}
    asked = [q[0] for q in edge.asked]
    assert asked.count("site at") == asked.count("users") == 1 and asked.count("deleted users") == (deleted is not None)


@pytest.mark.parametrize("users", [{"value": [LICENSED]}, REFUSED, (503, "serviceNotAvailable")])
async def test_a_locked_onedrive_of_an_active_or_unknown_owner_waits_for_the_48_hours(capture, users):
    edge = Edge(answers={("driveItem", LOCKED): BLOCKED, ("site at", "/personal/jane_doe_contoso_com"): BLOCKED,
                         ("users", "startsWith(userPrincipalName,'jane')"): users})
    error = await capture(edge, LOCKED)
    assert error.status_code == 423 and error.inner_code == "resourceLocked"
    assert chat_capture._file_exclusion(error) == {
        "reason": "onedrive_locked", "http_status": 423, "code": "notAllowed", "inner_code": "resourceLocked", "site": JANE,
        **({"owner": "Jane.Doe@contoso.com"} if isinstance(users, dict) else {})}


async def test_a_locked_file_in_an_open_site_is_only_that_file(capture):
    edge = Edge(answers={("driveItem", LOCKED): BLOCKED, ("site at", "/personal/jane_doe_contoso_com"): {"id": "jane"},
                         ("drives", "jane"): {"value": []}})
    error = await capture(edge, LOCKED)
    assert error.status_code == 423 and "site" not in chat_capture._file_exclusion(error)
    assert not any(q[0] == "users" for q in edge.asked)


async def test_a_locked_sharepoint_site_has_no_owner_to_look_up(capture):
    link = TEAM + "/Shared%20Documents/plan.docx"
    edge = Edge(answers={("driveItem", link): BLOCKED, ("site at", "/sites/Team"): BLOCKED})
    error = await capture(edge, link)
    assert error.status_code == 423 and chat_capture._file_exclusion(error)["reason"] == "site_locked"
    assert not any(q[0] == "users" for q in edge.asked)


@pytest.mark.parametrize("answer,opened", [(BLOCKED, False), (REFUSED, False), ({"id": "s"}, True), (MISSING, True)])
async def test_a_locked_site_is_asked_with_one_request(monkeypatch, capture, answer, opened):
    edge, original = Edge(answers={("site at", "/personal/jane_doe_contoso_com"): answer}), httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **k: original(*a, **dict(k, transport=httpx.MockTransport(edge))))
    async with reader() as source:
        assert (await source.site_opened(JANE) is not None) is opened
    assert len(edge.asked) == 1


@pytest.mark.parametrize("reason,words", [
    ("onedrive_owner_left", "OneDrive"), ("onedrive_locked", "OneDrive"), ("site_locked", "SharePoint site"), ("loop_component", "Loop"),
    ("sharepoint_page", "page"), ("sharepoint_list", "list"), ("sharepoint_site", "site")])
def test_an_export_says_why_the_file_is_missing(reason, words):
    note = source_unavailable_note({"name": "plan.pdf", SOURCE_UNAVAILABLE_FIELD: True, SOURCE_EXCLUSION_FIELD: {
        "reason": reason, "http_status": 423, "code": "notAllowed"}})
    assert words in note and "HTTP 423 notAllowed" in note
