"""Recovery shows a group post with its pictures and attachments, also those a later run than the post's brought."""
import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import text

from shared import azure_storage, models
from shared.database import SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION
from test_chat_catalogue_postgres import store  # noqa: F401 (fixture)

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def api():
    spec = importlib.util.spec_from_file_location(
        "group_post_view_api", Path(__file__).resolve().parents[2] / "services/snapshot-service/main.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("kind", ["M365_GROUP", "TEAMS_CHANNEL"])
async def test_a_post_shows_the_attachments_of_a_later_run_and_their_bytes(store, api, monkeypatch, kind):  # noqa: F811
    manager = azure_storage.azure_storage_manager
    container = manager.get_container_name(str(store.tenant), "group-mailbox")

    async def download(where, path):
        return b"PNG" if (where, path) == (container, "x/logo") else None
    monkeypatch.setattr(manager, "get_shard_for_resource", lambda *a: SimpleNamespace(download_blob=download))
    ids = {"post": uuid4(), "logo": uuid4(), "other": uuid4()}
    async with store.factory.begin() as s:
        await s.execute(text(SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION))
        (await s.get(models.Resource, store.resource)).type = getattr(models.ResourceType, kind)
    runs = []
    for _ in range(3):
        scope = await store.new_scope()
        async with store.factory.begin() as s:
            snapshot = await s.get(models.Snapshot, scope.snapshot_id)
            snapshot.status, snapshot.extra_data = models.SnapshotStatus.COMPLETED, {}   # the store's are chat snapshots
        runs.append(scope.snapshot_id)
    common = dict(tenant_id=store.tenant, backend_id=store.backend, folder_path="group-mailbox/threads/Hi", content_size=3)
    async with store.factory.begin() as s:
        s.add(models.SnapshotItem(id=ids["post"], snapshot_id=runs[0], external_id="p1", item_type="GROUP_MAILBOX_POST", name="Hi",
                                  blob_path="x/post", extra_data={"raw": {"id": "p1"}}, **common))
        for key, parent, run in (("logo", "p1", runs[1]), ("other", "p2", runs[1])):
            s.add(models.SnapshotItem(id=ids[key], snapshot_id=run, external_id=f"{parent}::{key}", parent_external_id=parent,
                item_type="GROUP_MAILBOX_ATTACHMENT", name=key + ".png", blob_path=f"x/{key}", extra_data={
                    "parent_item_id": parent, "content_id": key, "is_inline": True, "resolved": True, "content_type": "image/png",
                    "attachment_kind": "#microsoft.graph.fileAttachment"}, **common))
    async with store.factory() as s:
        found = await api.get_item_attachments(snapshot_id=str(runs[2]), item_id=str(ids["post"]), db=s)
        assert [(a["id"], a["name"], a["contentId"], a["resolved"]) for a in found] == [(str(ids["logo"]), "logo.png", "logo", True)]
        content = await api.get_item_content(snapshot_id=str(runs[2]), item_id=str(ids["logo"]), download=False, db=s)
        assert (content.body, content.media_type) == (b"PNG", "image/png")
