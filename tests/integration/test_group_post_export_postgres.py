"""A downloaded group post is a mail file that shows its pictures and holds its files and links.

It was the post's JSON, without any of them; on the hotfix line it was looked for in the container of the files, so
the download failed. Real selection and export, real database; the object store is a dict by (container, path)."""
from email import message_from_bytes, policy
import hashlib
import importlib.util
import io
from pathlib import Path
import sys
from types import SimpleNamespace
from uuid import uuid4
import zipfile

import pytest

from shared import azure_storage, models
from test_chat_catalogue_postgres import store  # noqa: F401 (fixture)

pytestmark = pytest.mark.integration

_ROOT = Path(__file__).resolve().parents[2]
HTML = '<p>Hi team</p><img src="cid:logo@x">'


@pytest.fixture(scope="module")
def rw():
    directory = str(_ROOT / "workers" / "restore-worker")
    if directory not in sys.path:
        sys.path.insert(0, directory)
    spec = importlib.util.spec_from_file_location("restore_worker_group_post_export", directory + "/main.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class Store:
    kind, shard_index = "seaweedfs", 0

    def __init__(self):
        self.objects = {}

    async def ensure_container(self, container):
        pass

    async def download_blob(self, container, path):
        return self.objects.get((container, path))

    async def head_blob(self, container, path):
        return {"size": 1} if (container, path) in self.objects else None

    async def download_blob_stream(self, container, path, chunk_size=None):
        yield self.objects[container, path]

    async def upload_blob_stream(self, container, path, chunks, *args, **kwargs):
        self.objects[container, path] = b"".join([c async for c in chunks])
        return {"success": True}


@pytest.fixture
async def group(store, rw, monkeypatch):  # noqa: F811
    blobs = Store()
    manager = azure_storage.azure_storage_manager
    for name in ("get_shard_for_item", "get_shard_for_resource", "get_shard_by_index", "get_default_shard"):
        monkeypatch.setattr(manager, name, lambda *a, **k: blobs)
    monkeypatch.setattr("shared.database.async_session_factory", store.factory)
    monkeypatch.setattr(rw, "async_session_factory", store.factory)
    container = manager.get_container_name(str(store.tenant), "group-mailbox")
    async with store.factory.begin() as s:
        (await s.get(models.Resource, store.resource)).type = models.ResourceType.M365_GROUP

    async def settled():
        scope = await store.new_scope()
        async with store.factory.begin() as s:
            snapshot = await s.get(models.Snapshot, scope.snapshot_id)
            snapshot.status, snapshot.extra_data = models.SnapshotStatus.COMPLETED, {}   # the store's are chat snapshots
        return scope.snapshot_id

    async def row(snapshot, key, item_type, name, content=None, parent=None, **meta):
        path = f"{snapshot}/{key}" if content is not None else None
        if item_type == "GROUP_MAILBOX_POST":   # the name posts had before names were bounded
            path = f"{snapshot}/group_post_{'t' * 108}_{key * 76}"
        if path:
            blobs.objects[container, path] = content
        item = uuid4()
        async with store.factory.begin() as s:
            s.add(models.SnapshotItem(id=item, snapshot_id=snapshot, tenant_id=store.tenant, backend_id=store.backend,
                external_id=key, parent_external_id=parent, item_type=item_type, name=name, folder_path="group-mailbox/threads/Hi",
                content_size=len(content or b""), blob_path=path, extra_data={"parent_item_id": parent, "resolved": path is not None, **meta},
                content_checksum=hashlib.sha256(content).hexdigest() if content is not None else None))
        return item

    async def post(snapshot, key="p1", subject="Hi"):
        raw = {"id": key, "subject": subject, "body": {"contentType": "html", "content": HTML}, "hasAttachments": False,
               "from": {"emailAddress": {"name": "Ann", "address": "ann@example.com"}}, "receivedDateTime": "2026-12-01T10:00:00Z"}
        return await row(snapshot, key, "GROUP_MAILBOX_POST", subject, b'{"id": "%s"}' % key.encode(), raw=raw)

    async def attachments(snapshot, key="p1"):
        kind = "#microsoft.graph.fileAttachment"
        return [
            await row(snapshot, f"{key}::a", "GROUP_MAILBOX_ATTACHMENT", "logo.png", b"PNG", key, attachment_kind=kind,
                      content_type="image/png", is_inline=True, content_id="logo@x"),
            await row(snapshot, f"{key}::b", "GROUP_MAILBOX_ATTACHMENT", "plan.pdf", b"PDF", key, attachment_kind=kind,
                      content_type="application/pdf"),
            await row(snapshot, f"{key}::c", "GROUP_MAILBOX_ATTACHMENT", "budget.xlsx", None, key,
                      attachment_kind="#microsoft.graph.referenceAttachment", source_url="https://contoso.sharepoint.com/budget.xlsx"),
            await row(snapshot, f"{key}::d", "GROUP_MAILBOX_ATTACHMENT", "closed.docx", None, key, attachment_kind=kind, refused=403)]

    async def download(items=(), snapshot=None, fmt="ZIP"):
        worker = rw.RestoreWorker.__new__(rw.RestoreWorker)
        worker.worker_id = "test"
        import asyncio
        worker._export_semaphore = asyncio.Semaphore(1)
        async with store.factory() as s:
            picked = await worker.fetch_snapshot_items(s, [str(snapshot)] if snapshot else [], [str(i) for i in items])
            result = await worker.export_as_zip(s, picked, {"jobId": str(uuid4()), "exportFormat": fmt}, {"exportFormat": fmt})
        assert result["output_mode"] == "zip"
        z = zipfile.ZipFile(io.BytesIO(blobs.objects[result["container"], result["blob_path"]]))
        return result, {n: z.read(n) for n in z.namelist() if n != "_MANIFEST.json"}
    return SimpleNamespace(settled=settled, row=row, post=post, attachments=attachments, download=download, blobs=blobs, container=container)


def _parts(eml):
    mail = message_from_bytes(eml, policy=policy.default)
    parts = {p.get_filename(): p for p in mail.walk() if p.get_filename()}
    return mail, parts


@pytest.mark.parametrize("fmt", ["ZIP", "EML", "ORIGINAL"])
async def test_a_downloaded_post_holds_its_picture_its_file_and_its_link(group, fmt):
    """Its attachments may have come with a later run than the post itself."""
    post = await group.post(await group.settled())
    await group.attachments(await group.settled())
    result, files = await group.download([post], fmt=fmt)
    assert list(files) == ["group-mailbox/threads/Hi/Hi.eml"] and (result["exported_count"], result["failed_count"]) == (1, 0)
    mail, parts = _parts(files["group-mailbox/threads/Hi/Hi.eml"])
    assert (mail["Subject"], mail["From"]) == ("Hi", "Ann <ann@example.com>")
    assert HTML in mail.get_body(("html",)).get_content()
    assert parts["logo.png"]["Content-ID"] == "<logo@x>" and parts["logo.png"].get_content() == b"PNG"
    assert parts["plan.pdf"].get_content() == b"PDF"
    assert "URL=https://contoso.sharepoint.com/budget.xlsx" in str(parts["budget.xlsx.url"].get_payload(decode=True))
    assert "403" in str(parts["closed.docx.txt"].get_payload(decode=True))


async def test_a_whole_download_has_every_attachment_once_inside_its_post(group):
    first = await group.settled()
    await group.post(first)
    await group.attachments(first)
    await group.post(first, "p2", "Bye")
    result, files = await group.download(snapshot=first)
    assert sorted(files) == ["group-mailbox/threads/Hi/Bye.eml", "group-mailbox/threads/Hi/Hi.eml"]
    assert len(_parts(files["group-mailbox/threads/Hi/Hi.eml"])[1]) == 4 and result["failed_count"] == 0


async def test_an_attachment_that_cannot_be_read_back_is_counted_and_named(group):
    snapshot = await group.settled()
    post = await group.post(snapshot)
    await group.attachments(snapshot)
    del group.blobs.objects[group.container, f"{snapshot}/p1::b"]
    result, files = await group.download([post])
    mail, parts = _parts(files["group-mailbox/threads/Hi/Hi.eml"])
    assert parts["logo.png"].get_content() == b"PNG" and "plan.pdf" not in parts and "plan.pdf.txt" in parts
    assert result["failed_count"] == 1
