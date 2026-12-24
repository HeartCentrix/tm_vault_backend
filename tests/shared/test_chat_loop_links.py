"""The three Loop forms of a chat: the "Copy component" sharing link, the Loop app's own address and the card. Shapes as
Microsoft gives them (live 2026-12-24, teams-messaging-overview); all of it is text somebody typed or sent."""
from __future__ import annotations

import base64
import json
from urllib.parse import quote, urlencode

import httpx
import pytest

from shared import chat_capture
from shared.chat_capture_graph import EXTERNAL_LINK, ChatGraphError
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
