"""Backup of link attachments (a OneDrive / SharePoint file attached as a link).

Graph v1.0 lists them without the link: its referenceAttachment has no sourceUrl, only beta has. The backup
stored a name and nothing to open, so no restore could bring the attachment back.
"""
import os

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")

import httpx  # noqa: E402
import pytest  # noqa: E402

from shared.graph_client import GraphClient  # noqa: E402
from shared.mail_raw import link_fields  # noqa: E402
from shared.provider_admission import ProviderDeferred  # noqa: E402

FILE = {"id": "f", "@odata.type": "#microsoft.graph.fileAttachment", "name": "a.txt", "size": 3}
LINK = {"id": "r", "@odata.type": "#microsoft.graph.referenceAttachment", "name": "plan.docx", "size": 576}
BETA = {"sourceUrl": "https://contoso-my.sharepoint.com/plan.docx", "providerType": "oneDriveBusiness",
        "permission": "organizationEdit", "isFolder": False}


def _client(v1, beta=None):
    gc = GraphClient("app", "secret", "tenant")
    asked = []

    async def get(url, params=None, **k):
        asked.append((url.split("/")[3], params))
        if "/beta/" not in url:
            return {"value": [dict(a) for a in v1]}
        if isinstance(beta, Exception):
            raise beta
        return {"value": beta}
    gc._get = get
    return gc, asked


async def test_a_mail_with_a_link_attachment_gets_the_link_from_beta():
    gc, asked = _client([FILE, LINK], [{"id": "f"}, {**LINK, **BETA}])
    file, link = await gc.list_message_attachments("u", "m")
    assert [v for v, _ in asked] == ["v1.0", "beta"]
    assert "microsoft.graph.referenceAttachment/sourceUrl" in asked[1][1]["$select"]
    assert link_fields(file) == {} and file == FILE
    assert link_fields(link) == {"source_url": BETA["sourceUrl"],
                                 "link": {k: BETA[k] for k in ("providerType", "permission", "isFolder")}}
    assert "sourceUrl" not in link   # the backup downloads what a listed sourceUrl points to: not wanted here


async def test_a_mail_without_one_costs_no_request():
    gc, asked = _client([FILE])
    assert await gc.list_message_attachments("u", "m") == [FILE]
    assert [v for v, _ in asked] == ["v1.0"]


@pytest.mark.parametrize("error", [httpx.ReadTimeout("slow"), RuntimeError("beta changed")])
async def test_the_attachment_row_is_kept_when_beta_does_not_answer(error):
    gc, _ = _client([FILE, LINK], error)
    assert await gc.list_message_attachments("u", "m") == [FILE, LINK]


async def test_a_throttle_is_waited_out_by_the_caller_as_for_the_list_itself():
    gc, _ = _client([LINK], ProviderDeferred(None, 3))
    with pytest.raises(ProviderDeferred):
        await gc.list_message_attachments("u", "m")
