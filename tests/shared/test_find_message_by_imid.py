"""GraphClient.find_messages_by_internet_message_id: the folder lookup a mail restore does after an
unconfirmed (5xx / timeout) create, to tell "Microsoft made it" from "resend it"."""
import os

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")

import asyncio  # noqa: E402

from shared.graph_client import GraphClient  # noqa: E402


def test_filters_the_folder_by_internet_message_id_with_quotes_escaped():
    gc = GraphClient.__new__(GraphClient)
    seen = {}

    async def _get(url, params=None, *a, **k):
        seen["url"], seen["params"] = url, params
        return {"value": [{"id": "m1", "createdDateTime": "2026-12-09T13:08:06Z"}]}
    gc._get = _get
    out = asyncio.run(gc.find_messages_by_internet_message_id("u1", "f1", "<a'b@x>"))
    assert out == [{"id": "m1", "createdDateTime": "2026-12-09T13:08:06Z"}]
    assert seen["url"].endswith("/users/u1/mailFolders/f1/messages")
    assert seen["params"]["$filter"] == "internetMessageId eq '<a''b@x>'"
    assert seen["params"]["$select"] == "id,createdDateTime"
