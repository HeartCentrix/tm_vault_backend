"""The three Loop forms of a chat: the "Copy component" sharing link, the Loop app's own address and the card. Shapes as
Microsoft gives them (live 2026-12-24, teams-messaging-overview); all of it is text somebody typed or sent."""
from __future__ import annotations

import base64
import json
from urllib.parse import quote, urlencode

import httpx
import pytest

from shared import chat_capture
from shared.chat_capture_graph import ChatGraphError
from test_chat_certificate_lookup import reader
from test_chat_page_links import HOST, MISSING, NO_SUCH_FILE, NOT_A_DRIVE_ITEM, REFUSED, Edge, capture  # noqa: F401  (fixture)

CONTAINER, AT = f"https://{HOST}/contentstorage/CSP_1", ("site at", "/contentstorage/CSP_1")
SHARE = f"https://{HOST}/:fl:/g/contentstorage/CSP_1/IQDtoken"
CLOSED = {"reason": "loop_component", "http_status": 403, "code": "accessDenied", "site": CONTAINER}


@pytest.mark.parametrize("answer", [NO_SUCH_FILE, REFUSED, MISSING, NOT_A_DRIVE_ITEM])
async def test_a_copied_component_in_a_closed_container_names_the_container(capture, answer):
    """Without the site in its record the every-run question (closed_sites_answering) never asks for it."""
    edge = Edge(answers={("driveItem", SHARE): answer, AT: REFUSED})
    assert await capture(edge, SHARE) == CLOSED


@pytest.mark.parametrize("container,reason", [
    (MISSING, "not_found"), ((503, "serviceNotAvailable"), None), ({"id": "csp"}, None)])   # gone; no answer; open, no certificate
async def test_a_copied_component_settles_only_on_an_answer_about_its_container(capture, container, reason):
    edge = Edge(answers={("driveItem", SHARE): NO_SUCH_FILE, AT: container, ("drives", "csp"): {"value": []}})
    found = await capture(edge, SHARE)
    assert found["reason"] == reason if reason else isinstance(found, ChatGraphError)


ITEM = "01FPRDWKXUGPGJ4CVVY5HL42LVQF6EZYHT"
FILE = {"id": ITEM, "name": "Plan.loop", "file": {}, "parentReference": {"driveId": "lib"}}
OPEN = {AT: {"id": "csp"}, ("drives", "csp"): {"value": [{"id": "lib", "webUrl": CONTAINER + "/Document%20Library"}]},
        ("graph", f"/drives/lib/items/{ITEM}"): FILE}


def nav(site="/contentstorage/CSP_1", item=ITEM, **more):
    return base64.b64encode(urlencode({"s": site, "d": "b!x", "f": item, "c": "/", **more}).encode()).decode()


def app_link(address=None, **content):
    """What the Loop app shows for a page; Graph gives it as the file's webUrl."""
    content = {"u": f"{CONTAINER}?nav={quote(nav())}"} if address is None and not content else {"u": address, **content}
    return "https://loop.cloud.microsoft/p/" + quote(base64.b64encode(json.dumps(content).encode()).decode(), safe="")


async def resolved(monkeypatch, edge, link):
    async def none(*args, **kwargs):
        return None
    original = httpx.AsyncClient
    monkeypatch.setattr(chat_capture, "_known_file", none)
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **k: original(*a, **dict(k, transport=httpx.MockTransport(edge))))
    async with reader() as source:
        return await chat_capture._resolve_attachment(None, None, source, "att", "m", {"contentUrl": link})


@pytest.mark.parametrize("link", [app_link(), f"{SHARE}?nav={quote(nav(fluid=1))}"])
async def test_a_loop_address_carries_its_file_and_needs_no_certificate(monkeypatch, capture, link):
    refused = NOT_A_DRIVE_ITEM if "/p/" in link else NO_SUCH_FILE
    asked = f"{CONTAINER}?nav={nav()}" if "/p/" in link else link
    edge = Edge(answers={("driveItem", asked): refused, **OPEN})
    assert await resolved(monkeypatch, edge, link) == FILE
    edge.answers["graph", f"/drives/lib/items/{ITEM}"] = MISSING   # deleted: every library of its container says so
    assert await capture(edge, link) == {"reason": "not_found", "http_status": 404, "code": "itemNotFound", "link_readings": 1}
    edge.answers["graph", f"/drives/lib/items/{ITEM}"] = (503, "serviceNotAvailable")
    assert (await capture(edge, link)).status_code == 503
    edge.answers[AT] = REFUSED
    assert await capture(edge, link) == CLOSED


async def test_a_loop_address_of_another_organization_is_theirs(capture):
    link = app_link(f"https://fabrikam.sharepoint.com/contentstorage/CSP_1?nav={quote(nav())}")
    edge = Edge(answers={("graph", "/sites/fabrikam.sharepoint.com"): NOT_A_DRIVE_ITEM})
    for answer in (NO_SUCH_FILE, MISSING, NOT_A_DRIVE_ITEM):
        edge.answers["driveItem", f"https://fabrikam.sharepoint.com/contentstorage/CSP_1?nav={nav()}"] = answer
        assert await capture(edge, link) == {"reason": "external_tenant"}
    assert {question[0] for question in edge.asked} == {"driveItem", "graph"}   # Graph, about the address; nobody else


def raw(token):
    return "https://loop.cloud.microsoft/p/" + token


@pytest.mark.parametrize("link", [
    "https://loop.cloud.microsoft/", raw(""), raw("not-base64!"), raw(base64.b64encode(b"\xff\xfe").decode()),
    raw(base64.b64encode(b"[" * 5000).decode()), raw(base64.b64encode(b"[]").decode()), raw(base64.b64encode(b'{"u":7}').decode()),
    app_link().replace("/p/", "/c/"), app_link().replace("https:", "http:"), app_link().replace("loop.cloud", "x.loop.cloud"),
    app_link(u=None), app_link(CONTAINER), app_link(f"{CONTAINER}?nav=%%%"),
    app_link(f"{CONTAINER}?nav={quote(nav(item='../../users'))}"), app_link(f"{CONTAINER}?nav={quote(nav(item=''))}"),
    app_link(f"{CONTAINER}?nav={quote(nav(site='/sites/Payroll'))}"),   # the address and its nav name different places
    app_link(f"{CONTAINER}?nav={quote(nav(site='/contentstorage/..'))}"),
    app_link(f"https://evil.example/contentstorage/CSP_1?nav={quote(nav())}"),
    app_link(f"https://evil.example/?x=.sharepoint.com&nav={quote(nav())}"),
    app_link(f"https://{HOST}@evil.example/contentstorage/CSP_1?nav={quote(nav())}"),
    app_link(f"https://evil@{HOST}/contentstorage/CSP_1?nav={quote(nav())}"),
    app_link(f"https://{HOST}:8443/contentstorage/CSP_1?nav={quote(nav())}"),
    app_link(f"http://{HOST}/contentstorage/CSP_1?nav={quote(nav())}"),
    app_link(f"https://{HOST}.evil.example/contentstorage/CSP_1?nav={quote(nav())}"),
    app_link(f"{CONTAINER}\n?nav={quote(nav())}"), app_link(f"{CONTAINER}\\..?nav={quote(nav())}"),
    app_link(f"https://{HOST}/_layouts/15?nav={quote(nav(site='/_layouts/15'))}"),
    app_link(f"{CONTAINER}/../..?nav={quote(nav(site='/contentstorage/CSP_1/../..'))}"),
    app_link(f"{CONTAINER}?nav={quote(nav())}", more="x" * 20000),
    app_link(f"{CONTAINER}?nav={quote(nav())}&x=\ud800")])   # half a character, which nobody can be asked about
async def test_an_address_that_names_no_loop_file_stays_a_web_link(capture, link):
    edge = Edge()
    assert await capture(edge, link) == {"reason": "external_reference"} and edge.asked == []


def card(address, content_type="application/vnd.microsoft.card.fluidEmbedCard", **more):
    return {"id": "rotates", "contentType": content_type, "contentUrl": None, "teamsAppId": "FluidEmbedCard", "name": None,
            "content": json.dumps({"componentUrl": address, "sourceType": "Compose"}, indent=2), **more}


CARD_LINK = f"{SHARE}?nav={quote(nav(fluid=1, a='Teams'))}"


def test_a_loop_card_names_its_component_file_and_stays_a_card():
    from shared.chat_catalogue_identity import metadata_only_attachment, source_reference_url
    from shared.graph_file_reference import loop_card_link
    assert loop_card_link(card(CARD_LINK)) == CARD_LINK and loop_card_link(card(app_link())) == app_link()
    # Rows of builds that kept the card alone stay valid, and the card keeps its content as identity (Graph rotates the id).
    assert metadata_only_attachment(card(CARD_LINK))
    assert chat_capture.stable_attachment_identity(card(CARD_LINK)).startswith("card:")
    assert source_reference_url(card(CARD_LINK)) == SHARE


@pytest.mark.parametrize("attachment", [
    card(CARD_LINK, content_type="application/vnd.microsoft.card.adaptive"), card(None), card(7), card(""), card("Plan"),
    card("https://evil.example/:fl:/g/contentstorage/CSP_1/T"), card(f"http://{HOST}/:fl:/g/contentstorage/CSP_1/T"),
    card(f"https://{HOST}@evil.example/x"), card(f"https://evil@{HOST}/x"), card(f"https://{HOST}.evil.example/x"),
    card(f"https://{HOST}:8443/x"), card(f"https://{HOST}/x\n"), card(f"https://{HOST}\\x"),
    card(f"https://{HOST}/\ud800"), card(f"{SHARE}?nav=\udfff"),
    card("https://loop.cloud.microsoft/p/junk"), card(CARD_LINK, content=None), card(CARD_LINK, content="{"),
    card(CARD_LINK, content="[" * 100000), card(CARD_LINK, content="[]"), {"id": "x", "contentType": None}])
def test_any_other_card_is_only_a_card(attachment):
    from shared.graph_file_reference import loop_card_link
    assert loop_card_link(attachment) is None
