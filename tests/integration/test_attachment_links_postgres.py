"""Link attachments (a OneDrive / SharePoint file attached as a link) get their link after the run.

Graph v1.0 lists them without the link. Every backup made before knew only their name; the first run after the
upgrade asks beta once for each, 20 mails per request, and later runs ask nothing.
"""
import asyncio
from datetime import timedelta
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import text

from test_chat_catalogue_postgres import store  # noqa: F401 (fixture)
from tests.integration.test_mail_overlay_postgres import _worker_module, db  # noqa: F401 (fixture)
from shared import attachment_links, provider_error
from shared.database import SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION
from shared.graph_batch import BatchReadError, BatchResponse
import shared.models as models
from shared.provider_admission import ProviderDeferred
from shared.provider_runtime import ProviderTurnDeferred
from shared.storage.router import router

pytestmark = pytest.mark.integration

DONE = models.SnapshotStatus.COMPLETED
KIND = "#microsoft.graph.referenceAttachment"
URL = "https://contoso-my.sharepoint.com/"


class Graph:
    """Beta: every asked attachment has a link, except what ``say`` answers for a mail."""

    def __init__(self, say=None):
        self.posts, self.say, self.made = [], say or {}, 0

    async def client(self):
        self.made += 1
        return self

    async def batch(self, requests, *, beta=False):
        assert beta and len(requests) <= 20
        self.posts.append([r.url.split("?")[0] for r in requests])
        out = {}
        for r in requests:
            assert r.method == "GET" and "microsoft.graph.referenceAttachment/sourceUrl" in r.url
            mail = r.url.split("/")[4]
            answer = self.say.get(mail, 200)
            if isinstance(answer, BaseException):
                raise answer
            if callable(answer):
                await answer()
            body = {"value": [{"id": f"{n}", "@odata.type": KIND, "sourceUrl": f"{URL}{mail}/{n}", "isFolder": False,
                               "providerType": "oneDriveBusiness", "permission": "view"} for n in (1, 2)]
                    } if answer == 200 else {"value": []} if answer == "no link" else {}
            out[r.id] = BatchResponse(r.id, 200 if answer == "no link" else answer, {}, body)
        return out


async def _link(db, sid, mail, n=1, item_type="EMAIL_ATTACHMENT", **meta):
    """As builds before this one stored it."""
    await db.item(sid, f"{mail}::{n}", item_type, parent=mail, name="plan.docx", size=576, metadata={
        "parent_item_id": mail, "attachment_kind": KIND, "source_url": None, "resolved": False, **meta})


async def _run(db, rid, seconds=3600, **columns):
    sid, _ = await db.snapshot(rid, DONE, **columns)
    async with db.factory.begin() as s:
        snap = await s.get(models.Snapshot, sid)
        snap.completed_at = snap.started_at + timedelta(seconds=seconds)
    return sid


async def _rows(db, sid):
    async with db.factory() as s:
        return {r.external_id: r.metadata for r in await s.execute(text(
            "SELECT external_id, metadata FROM snapshot_items_effective(:s) WHERE item_type LIKE '%ATTACHMENT'"), {"s": sid})}


async def _note(db, sid):
    async with db.factory() as s:
        return (await s.get(models.Snapshot, sid)).extra_data


async def _ask(db, graph, sid):
    return await attachment_links.store_links(db.factory, graph.client, "u", sid)


async def test_an_unchanged_mailbox_gets_the_links_older_builds_did_not_store(db):  # noqa: F811
    rid = await db.resource()
    base = await _run(db, rid)
    await _link(db, base, "a")
    await _link(db, base, "a", 2)
    await _link(db, base, "b")
    await db.item(base, "b::9", "EMAIL_ATTACHMENT", parent="b", blob="stored",
                  metadata={"attachment_kind": "#microsoft.graph.fileAttachment"})
    now = await _run(db, rid, reuse_of_snapshot_id=base, reuse_chain_root_id=base)
    graph = Graph()
    await _ask(db, graph, now)
    assert [sorted(p) for p in graph.posts] == [["/users/u/messages/a/attachments", "/users/u/messages/b/attachments"]]
    rows = await _rows(db, base)      # shared rows: the restore points of before have the links too
    assert {k: m["source_url"] for k, m in rows.items() if k != "b::9"} == {
        "a::1": URL + "a/1", "a::2": URL + "a/2", "b::1": URL + "b/1"}
    assert rows["a::1"]["link"] == {"providerType": "oneDriveBusiness", "permission": "view", "isFolder": False}
    assert rows["a::1"]["attachment_kind"] == KIND and rows["b::9"] == {"attachment_kind": "#microsoft.graph.fileAttachment"}
    assert (await _note(db, now))["attachment_links"] == {"stored": 3, "left": 0}
    # every later run: no request, not even a client
    later = Graph()
    await _ask(db, later, now)
    await _ask(db, later, await _run(db, rid, reuse_of_snapshot_id=base, reuse_chain_root_id=base))
    assert (later.posts, later.made) == ([], 0)


async def test_a_changed_mailbox_asks_for_its_new_mail_and_for_the_rows_of_its_base(db):  # noqa: F811
    rid = await db.resource()
    base = await _run(db, rid)
    await db.item(base, "old")
    await _link(db, base, "old")
    now = await _run(db, rid, overlay_base_id=base)
    await _link(db, now, "new")
    graph = Graph()
    await _ask(db, graph, now)
    assert len(graph.posts) == 1 and {m["source_url"] for m in (await _rows(db, now)).values()} == {URL + "old/1", URL + "new/1"}
    assert (await _rows(db, base))["old::1"]["source_url"]
    after = await _run(db, rid, overlay_base_id=base)
    await _link(db, after, "newer")
    graph = Graph()
    await _ask(db, graph, after)
    assert graph.posts == [["/users/u/messages/newer/attachments"]]


async def test_a_fresh_build_without_link_attachments_makes_no_request(db):  # noqa: F811
    sid = await _run(db, await db.resource())
    await db.item(sid, "m")
    await db.item(sid, "m::1", "EMAIL_ATTACHMENT", parent="m", blob="x", metadata={"attachment_kind": "#microsoft.graph.fileAttachment"})
    graph = Graph()
    await _ask(db, graph, sid)
    assert (graph.posts, graph.made) == ([], 0) and "attachment_links" not in await _note(db, sid)


async def test_a_mail_that_is_gone_or_refused_is_asked_once_and_counted(db):  # noqa: F811
    sid = await _run(db, await db.resource())
    for mail in ("ok", "gone", "refused", "bare"):
        await _link(db, sid, mail)
    graph = Graph({"gone": 404, "refused": 403, "bare": "no link"})
    await _ask(db, graph, sid)
    rows = await _rows(db, sid)
    assert rows["ok::1"]["source_url"]
    assert {k: rows[f"{k}::1"]["link_asked"] for k in ("gone", "refused", "bare")} == {
        "gone": "mail gone", "refused": "refused 403", "bare": "no link"}
    assert (await _note(db, sid))["attachment_links"] == {"stored": 1, "mail gone": 1, "refused 403": 1, "no link": 1, "left": 0}
    await _ask(db, graph, sid)
    assert len(graph.posts) == 1


async def test_a_server_error_is_asked_again_by_the_next_runs_but_not_for_ever(db):  # noqa: F811
    sid = await _run(db, await db.resource())
    await _link(db, sid, "bad")
    await _link(db, sid, "ok")
    graph = Graph({"bad": 500})
    await _ask(db, graph, sid)
    assert (await _rows(db, sid))["ok::1"]["source_url"]
    assert (await _note(db, sid))["attachment_links"] == {"stored": 1, "left": 1}
    for _ in range(10):
        await _ask(db, graph, sid)
    row = (await _rows(db, sid))["bad::1"]
    assert len(graph.posts) == 5 and row["link_asked"] == "failed 500"
    [noted] = provider_error.noted(sid)   # the row points to Microsoft's answer
    assert row["providerError"] == noted["id"] and noted["status"] == 500


async def test_a_run_asks_no_longer_than_it_took_and_the_next_one_carries_on(db):  # noqa: F811
    rid = await db.resource()
    base = await _run(db, rid)
    for i in range(45):
        await _link(db, base, f"m{i:02}")
    graph, left = Graph(), []
    for _ in range(4):
        sid = await _run(db, rid, seconds=0, reuse_of_snapshot_id=base, reuse_chain_root_id=base)
        await _ask(db, graph, sid)
        left.append(((await _note(db, sid)).get("attachment_links") or {}).get("left"))
    assert [len(p) for p in graph.posts] == [20, 20, 5] and left == [25, 5, 0, None]


@pytest.mark.parametrize("error", [RuntimeError("no connection"), "deferred", "hangs", "partial"])
async def test_a_throttled_request_ends_the_step_and_marks_nothing(db, monkeypatch, error):  # noqa: F811
    sid = await _run(db, await db.resource(), seconds=0)
    await _link(db, sid, "m")
    await _link(db, sid, "n")
    monkeypatch.setattr(attachment_links, "POST_TIMEOUT_S", 0.2)
    ok = BatchResponse("0", 200, {}, {"value": [{"id": "1", "sourceUrl": URL}]})
    graph = Graph({"m": {"hangs": lambda: asyncio.sleep(3600),
        "deferred": ProviderTurnDeferred(ProviderDeferred(None, 60)),   # a BaseException: it must not reopen a settled run
        "partial": BatchReadError("batch_transport", {"0": ok})}.get(error, error)})
    await asyncio.wait_for(_ask(db, graph, sid), 5)
    rows = await _rows(db, sid)
    assert sum(bool(m["source_url"]) for m in rows.values()) == (error == "partial")
    assert not any("link_asked" in m for m in rows.values())
    assert (await _note(db, sid))["attachment_links"]["left"] == (1 if error == "partial" else 2)
    again = Graph()
    await _ask(db, again, sid)
    assert all(m["source_url"] for m in (await _rows(db, sid)).values())


async def test_a_row_postgres_json_cannot_read_does_not_stop_the_step(db):  # noqa: F811
    sid = await _run(db, await db.resource())
    await _link(db, sid, "nul", content_id="a\x00b")
    await _link(db, sid, "ok")
    await _ask(db, Graph(), sid)
    async with db.factory() as s:
        rows = {r[0]: json.loads(r[1]) for r in await s.execute(text(
            "SELECT external_id, metadata::text FROM snapshot_items WHERE snapshot_id = :s"), {"s": sid})}
    assert rows["nul::1"]["source_url"] and rows["nul::1"]["content_id"] == "a\x00b" and rows["ok::1"]["source_url"]


@pytest.mark.parametrize("graph", ["beta", None])
@pytest.mark.parametrize("sharded", [False, True])
async def test_a_backup_ends_with_its_links_stored(store, monkeypatch, sharded, graph):  # noqa: F811
    """The two ways a backup ends. Asking comes after the result is final: without Graph it stays what it is."""
    bw = _worker_module()
    scope = await store.new_scope()
    async with store.factory.begin() as s:
        await s.execute(text(SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION))
        resource = await s.get(models.Resource, scope.resource_id)
        resource.type, resource.extra_data = models.ResourceType.USER_MAIL, {"user_id": "u"}
        job_id = (await s.get(models.Snapshot, scope.snapshot_id)).job_id

    async def capture(*args, **kwargs):
        async with store.factory.begin() as s:
            sid = await s.scalar(text("SELECT id FROM snapshots WHERE job_id = :j"), {"j": job_id})
            s.add(models.SnapshotItem(snapshot_id=sid, tenant_id=store.tenant, backend_id=store.backend, name="plan.docx",
                item_type="EMAIL_ATTACHMENT", external_id="m::1", parent_external_id="m", content_size=576,
                extra_data={"attachment_kind": KIND, "source_url": None}))
        return {"item_count": 1, "bytes_added": 576}
    monkeypatch.setenv("COPY_WORK_ENABLED", "false")
    monkeypatch.setenv("PROVIDER_WORK_ENABLED", "false")
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    monkeypatch.setattr(router, "_active_backend_id", str(store.backend))
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id, worker._heartbeat = "links", SimpleNamespace(worker_uuid=uuid4())
    beta = Graph()
    worker.get_graph_client = AsyncMock(side_effect=[object()] * (not sharded) + [beta if graph else RuntimeError("no app")])
    worker.audit_logger = SimpleNamespace(log=AsyncMock())
    worker.flush_version_rows = AsyncMock(return_value=0)
    worker._check_snapshot_anomaly = AsyncMock()
    worker._backup_user_content_single = capture
    if sharded:
        await capture()
        async with store.factory.begin() as s:
            (await s.get(models.Snapshot, scope.snapshot_id)).extra_data = {"partitioned": True}
            s.add(models.SnapshotPartition(snapshot_id=scope.snapshot_id, job_id=job_id, resource_id=scope.resource_id,
                tenant_id=store.tenant, partition_type="ENTRA_CATEGORIES", partition_index=0, status="COMPLETED"))
        assert await worker._finalize_partitioned_snapshot(scope.snapshot_id) == "COMPLETED"
    else:
        async with store.factory.begin() as s:
            await s.execute(text("DELETE FROM snapshots WHERE id = :s"), {"s": scope.snapshot_id})
        await worker._process_single_backup(job_id, {"jobId": str(job_id)}, str(scope.resource_id))
    async with store.factory() as s:
        row = (await s.execute(text("SELECT s.status::text AS status, i.metadata->>'source_url' AS url FROM snapshot_items i "
                                    "JOIN snapshots s ON s.id = i.snapshot_id WHERE s.job_id = :j"), {"j": job_id})).one()
    assert row == ("COMPLETED", URL + "m/1" if graph else None)
    assert beta.posts == ([["/users/u/messages/m/attachments"]] if graph else [])
