"""A fake Graph with group threads, and the real group backup on a real database (fixture ``group``)."""
import base64
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import unquote

import httpx
import pytest
from sqlalchemy import select, text

from shared import models
from shared.storage_bootstrap import _NOTIFY_TRIGGER_STATEMENTS


MIB = 1024 * 1024


def _file(key, content=b"abc", size=None, **more):
    return {"id": key, "@odata.type": "#microsoft.graph.fileAttachment", "name": key + ".png", "contentType": "image/png",
            "size": size or len(content) + 300, "isInline": False, "contentId": None, "_bytes": content, **more}


def _picture(key):
    return _file(key, b"png " + key.encode(), isInline=True, contentId=key)


LINK = {"id": "link", "@odata.type": "#microsoft.graph.referenceAttachment", "name": "plan.docx", "size": 576,
        "sourceUrl": "https://contoso.sharepoint.com/plan.docx", "providerType": "oneDriveBusiness"}


class Graph:
    def __init__(self, posts):
        """posts: {post id: attachments}, one post to a thread, the first one the oldest."""
        self.posts, self.asked, self.refuse, self.batches = posts, [], {}, 0

    async def get_group_threads(self, group):
        return {"value": [{"id": f"t-{p}", "topic": p, "lastDeliveredDateTime": f"2026-12-01T{i // 60:02}:{i % 60:02}:00Z"}
                          for i, p in enumerate(self.posts)]}

    def _post(self, p, names):
        body = {"id": p, "body": {"contentType": "html", "content": '<img src="cid:logo">'}, "hasAttachments": False}
        if names:
            body["attachments"] = [{k: v for k, v in a.items() if k not in ("_bytes", "sourceUrl", "providerType")}
                                   for a in self.posts[p]]
        return body

    async def batch(self, requests):
        self.batches += 1
        return {r.id: SimpleNamespace(status=200, body={"value": [self._post(unquote(r.id)[2:], "$expand=attachments(" in r.url)]})
                for r in requests}

    def _check(self, *key):
        self.asked.append(key)
        status = self.refuse.get(key[-1])
        if status:
            request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
            raise httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(status, request=request))

    async def list_group_post_attachments(self, group, thread, post, *, content, links=False):
        assert thread == f"t-{post}"
        self._check("post", post)
        return [{**{k: v for k, v in a.items() if k != "_bytes" and (links or k not in ("sourceUrl", "providerType"))},
                 **({"contentBytes": base64.b64encode(a["_bytes"]).decode()} if content and "_bytes" in a else {})}
                for a in self.posts[post]]

    async def get_group_post_attachment_content(self, group, thread, post, attachment):
        self._check("file", attachment)
        return next(a["_bytes"] for a in self.posts[post] if a["id"] == attachment)


class Moody(Graph):
    """``status``: {post: HTTP status of its thread}; ``paged``: posts whose thread has a second page, with ``<post>-2``."""
    status, paged, down = {}, (), None

    async def get_group_threads(self, group):
        if self.down:
            self.refuse = {"threads": self.down}
            self._check("threads")
        return await super().get_group_threads(group)

    async def batch(self, requests):
        out = await super().batch(requests)
        for key, answer in out.items():
            post = key[2:]
            if post in self.status:
                out[key] = SimpleNamespace(status=self.status[post], body={})
            elif post in self.paged:
                answer.body["@odata.nextLink"] = "https://graph.microsoft.com/v1.0/more"
        return out

    async def get_group_thread_posts(self, group, thread):
        post = thread[2:]
        return {"value": [self._post(post, True), {**self._post(post, False), "id": post + "-2"}]}


@pytest.fixture
async def group(store, bw, monkeypatch):  # noqa: F811
    # SeaweedFS takes a name of 255 bytes, S3 and Wasabi a key of 1,024
    objects, state = {}, SimpleNamespace(longest_name=255, refuse_upload="\0")

    async def read(container, path):
        return objects.get(path)

    async def there(container, path):
        return path in objects

    async def upload(container, path, body, shard, **k):
        assert container.startswith("backup-group-mailbox")
        if len(path.rsplit("/", 1)[-1].encode()) > state.longest_name or state.refuse_upload in path:
            return {"success": False, "error": "KeyTooLongError"}
        objects[path] = body
        return {"success": True}
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    monkeypatch.setattr(bw.azure_storage_manager, "get_shard_for_resource", lambda *a: SimpleNamespace(
        backend_id=store.backend, download_blob=read, head_is_encrypted=there))
    monkeypatch.setattr(bw, "upload_blob_with_retry", upload)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "test"
    worker.flush_version_rows, worker._check_snapshot_anomaly = AsyncMock(return_value=0), AsyncMock()
    async with store.factory.begin() as s:
        for ddl in _NOTIFY_TRIGGER_STATEMENTS:   # production fills a row's backend with a trigger where the writer does not
            if "default_snapshot_backend_id" in ddl or "_default_backend ON" in ddl:
                await s.execute(text(ddl))
        s.add(models.SystemConfig(id=1, active_backend_id=store.backend))
        tenant = await s.get(models.Tenant, store.tenant)
        resource = await s.get(models.Resource, store.resource)
        resource.type, resource.extra_data = models.ResourceType.M365_GROUP, {}

    async def run(graph):
        scope = await store.new_scope()
        async with store.factory.begin() as s:
            (await s.get(models.Snapshot, scope.snapshot_id)).extra_data = {}   # the store's are chat snapshots
        async with store.factory() as s:
            snap, res = await s.get(models.Snapshot, scope.snapshot_id), await s.get(models.Resource, store.resource)
        try:
            count, size = await worker.backup_group_mailbox_content(res, tenant, snap, graph)
        except httpx.HTTPStatusError:   # both callers log it and carry on with the group's other parts
            count = size = 0
        async with store.factory() as s:   # as the product ends a run: with the snapshot it held from the start
            await worker.complete_snapshot(s, snap, {"item_count": count, "bytes_added": size})
        async with store.factory.begin() as s:
            rows = (await s.scalars(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == scope.snapshot_id))).all()
            snap = await s.get(models.Snapshot, scope.snapshot_id)
            state.extra = dict(snap.extra_data or {})
            assert snap.status in (models.SnapshotStatus.PARTIAL, models.SnapshotStatus.COMPLETED)
            state.partial = snap.status == models.SnapshotStatus.PARTIAL
            state.refused = (state.extra.get("group_post_attachments") or {}).get("refused", [])
            (await s.get(models.Job, snap.job_id)).status = models.JobStatus.COMPLETED
        assert (count, size) == (len(rows), sum(r.content_size for r in rows if r.blob_path))
        state.files = {r.external_id: r for r in rows if r.item_type == "GROUP_MAILBOX_ATTACHMENT"}
        state.posts = {r.external_id: r for r in rows if r.item_type == "GROUP_MAILBOX_POST"}
        return state.files

    async def as_an_older_build_left_it(graph):
        """Every post stored, no attachment, and the master line's watermark past all of them."""
        await run(graph)
        async with store.factory.begin() as s:
            for row in await s.scalars(select(models.SnapshotItem).where(models.SnapshotItem.item_type == "GROUP_MAILBOX_ATTACHMENT")):
                await s.delete(row)
            res = await s.get(models.Resource, store.resource)
            res.extra_data = {k: v for k, v in (res.extra_data or {}).items() if k == "group_mailbox_watermark"}
        graph.asked.clear()
    state.run, state.objects, state.older = run, objects, as_an_older_build_left_it
    return state
