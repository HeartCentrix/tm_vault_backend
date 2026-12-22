"""What the client asks Graph for a group post's attachments. All of it was read live with an app-only token."""
import os

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

from shared.graph_client import GraphClient  # noqa: E402
from shared.group_post_attachments import LISTED, take_listed  # noqa: E402


async def test_attachments_are_read_through_the_post_and_links_from_beta():
    client, asked = GraphClient("app", "secret", "tenant"), []

    async def get(url, params=None, **k):
        asked.append((url, params["$expand"]))
        return {"id": "p=", "hasAttachments": False, "attachments": [{"id": "a", "@odata.type": "#microsoft.graph.fileAttachment", "name": "a"}]}
    client._get = get
    assert [a["id"] for a in await client.list_group_post_attachments("g", "t=", "p=", content=True)] == ["a"]
    await client.list_group_post_attachments("g", "t=", "p=", content=False, links=True)
    assert asked[0] == ("https://graph.microsoft.com/v1.0/groups/g/threads/t%3D/posts/p%3D", "attachments")
    assert asked[1][0].startswith("https://graph.microsoft.com/beta/") and "referenceAttachment/sourceUrl" in asked[1][1]
    assert "sourceUrl" not in LISTED and "contentBytes" not in LISTED


def test_a_post_keeps_nothing_of_the_listing_and_an_incomplete_one_is_read_by_itself():
    post = {"id": "p", "hasAttachments": False, "attachments": [{"id": "a"}]}
    assert take_listed(post) == [{"id": "a"}] and post == {"id": "p", "hasAttachments": False}
    assert take_listed(post) == []
    assert take_listed({"id": "p", "attachments": [{"id": "a"}], "attachments@odata.nextLink": "more"}) is None
    assert take_listed({"id": "p", "hasAttachments": True}) is None
