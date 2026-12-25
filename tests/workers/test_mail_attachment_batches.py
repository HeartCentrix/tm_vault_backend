"""Exercise mail attachment batching and its real failure-settlement call site."""
import ast
import asyncio
import base64
import copy
import hashlib
import json
import os
from datetime import datetime
from pathlib import Path
import time
from types import MethodType, SimpleNamespace
from typing import Any, Dict, Iterable, List, Optional, Tuple
import uuid

import httpx
import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

from shared.graph_batch import BatchReadError, BatchResponse
from shared.models import SnapshotItem, SnapshotStatus
from shared.provider_admission import ProviderDeferred
from shared.provider_runtime import ProviderBudgetExhausted, ProviderTurnDeferred


@pytest.fixture
def capture(monkeypatch):
    path = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
    tree = ast.parse(path.read_text())
    names = {"_usermail_backup_attachments", "_record_enumeration_failure",
             "EnumerationFailed", "enumeration_failure_extra_data", "reconcile_enumeration_failure_status",
             "mailbox_batch_concurrency", "_mail_needs_attachments", "_mail_attachment_candidates",
             "_mail_attachment_gap", "_degrade_for_attachment_gap", "_maybe_inline_attachment",
             "small_attachment_reader", "mail_attachment_batch_max_bytes", "gather_bounded", "_raise_chat_control_signal"}
    nodes = [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
             and n.name in names]
    snapshot = SimpleNamespace(id=uuid.uuid4(), status=SnapshotStatus.IN_PROGRESS,
                               extra_data={}, item_count=0, completed_at=None)
    resource = SimpleNamespace(id=uuid.uuid4(), type=SimpleNamespace(value="USER_MAIL"),
                               extra_data={"user_id": "user"}, display_name="Mail")
    tenant = SimpleNamespace(id=uuid.uuid4())

    class Session:
        async def __aenter__(self): return self
        async def __aexit__(self, *args): return False
        async def get(self, model, id_): return snapshot
        async def commit(self): pass

    namespace = dict(asyncio=asyncio, os=os, hashlib=hashlib, time=time, json=json, uuid=uuid,
        datetime=datetime, Dict=Dict, List=List, Optional=Optional, Tuple=Tuple, Any=Any, Iterable=Iterable,
        GraphClient=object, Resource=object, Snapshot=object, Tenant=object,
        SnapshotItem=SnapshotItem, SnapshotStatus=SnapshotStatus,
        SNAPSHOT_DEGRADED_REASON_KEY="degraded_reason",
        RESOURCE_LAST_BACKUP_TERMINAL_STATUSES=("COMPLETED", "PARTIAL", "FAILED"),
        async_session_factory=Session,
        azure_storage_manager=SimpleNamespace(get_shard_for_resource=lambda *args: object(),
                                             get_container_name=lambda *args: "email",
                                             build_blob_path=lambda *parts: "/".join(map(str, parts))),
        # These tests predate blob-backed mail attachments; they keep the old inline threshold.
        _INLINE_ATTACHMENT_MAX_BYTES=256 * 1024, _MAIL_ATTACHMENT_INLINE_MAX_BYTES=256 * 1024,
        _extract_cid_refs_from_body=lambda body: {"inline"}, _MAIL_ATT_BATCH_BYTES=11 * 1024 * 1024,
        ProviderDeferred=ProviderDeferred, ProviderBudgetExhausted=ProviderBudgetExhausted,
        ProviderTurnDeferred=ProviderTurnDeferred,
        JobCancelledMidFlight=type("JobCancelledMidFlight", (Exception,), {}),
        ChatCatalogueWorkLeaseMoved=type("ChatCatalogueWorkLeaseMoved", (Exception,), {}),
        RunAbandoned=type("RunAbandoned", (Exception,), {}),
        SnapshotVanishedError=type("SnapshotVanishedError", (Exception,), {}))
    async def no_parents_done(snapshot_id, ids=()): return set()
    async def mark_nothing(snapshot_id, label, skipped): pass
    async def save_nothing(items): pass
    async def heal_nothing(*args): return []
    async def drop_nothing(snapshot_id, message_ids): return 0
    async def not_before(resource_id, snapshot): return False
    namespace.update(_mail_attachment_parents_done=no_parents_done, _save_mail_attachment_items=save_nothing,
                     _mail_attachments_to_heal=heal_nothing, _drop_unresolved_mail_attachments=drop_nothing,
                     _mark_mail_attachments_skipped=mark_nothing, httpx=httpx,
                     _mail_attachments_failed_before=not_before, MAIL_ATTACHMENTS_FAILED_KEY="mail_attachments_failed")
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), namespace)
    worker = SimpleNamespace(worker_id="test-mail", ledger={})
    worker._shard_failure_ledger = lambda: worker.ledger
    async def patch_snapshot(id_, extra): snapshot.extra_data.update(extra); return True
    worker._patch_snapshot_extra_data = patch_snapshot
    for name in ("_usermail_backup_attachments", "_record_enumeration_failure", "_degrade_for_attachment_gap"):
        setattr(worker, name, MethodType(namespace[name], worker))

    # Execute the production USER_MAIL branch, including its return before finalize.
    branch = next(n for n in ast.walk(tree) if isinstance(n, ast.If)
        and isinstance(n.test, ast.Compare)
        and any(isinstance(c, ast.Constant) and c.value == "USER_MAIL" for c in n.test.comparators)
        and any(isinstance(c, ast.Attribute) and c.attr == "_usermail_backup_attachments" for c in ast.walk(n)))
    branch = copy.deepcopy(branch)
    branch.orelse = []
    entry = ast.parse("async def capture_call(self, graph_client, resource, snapshot, tenant, items_data, message):\n    pass").body[0]
    entry.body = [branch, ast.Return(value=ast.Constant("finalize_reached"))]
    exec(compile(ast.fix_missing_locations(ast.Module(body=[entry], type_ignores=[])), str(path), "exec"), namespace)

    outer = next(n for n in ast.walk(tree) if isinstance(n, ast.For)
        and isinstance(n.target, ast.Name) and n.target.id == "_r"
        and isinstance(n.iter, ast.Name) and n.iter.id == "results"
        and any(isinstance(c, ast.Name) and c.id == "ChatCatalogueWorkLeaseMoved" for c in ast.walk(n)))
    check = ast.parse("def check_results(results):\n    pass").body[0]
    check.body = [copy.deepcopy(outer)]
    exec(compile(ast.fix_missing_locations(ast.Module(body=[check], type_ignores=[])), str(path), "exec"), namespace)
    return worker, resource, snapshot, tenant, namespace


def attachment(id_):
    return {"id": id_, "@odata.type": "#microsoft.graph.fileAttachment", "name": id_,
            "contentType": "text/plain", "size": 3, "contentBytes": "YWJj"}


def response(id_, value=None, **extra):
    return BatchResponse(id_, 200, {}, {"value": [] if value is None else value, **extra})


class Graph:
    def __init__(self, batches, fallback=None):
        self.batches, self.fallback = list(batches), fallback or {}
        self.batch_calls, self.list_calls = [], []

    async def batch(self, requests):
        if all(r.url.endswith("?$select=internetMessageId") for r in requests):
            # internetMessageId lookup for cross-mailbox reuse: none known, so these copies download.
            return {r.id: BatchResponse(r.id, 200, {}, {"id": r.id}) for r in requests}
        if all("/attachments/" in r.url for r in requests):
            return {}   # small-file content batch not served: these tests read each $value
        self.batch_calls.append([r.id for r in requests])
        result = self.batches.pop(0)
        if isinstance(result, BaseException): raise result
        return result

    async def list_message_attachments(self, user_id, message_id):
        self.list_calls.append(message_id)
        result = self.fallback.get(message_id, [])
        if isinstance(result, BaseException): raise result
        return result


async def run_capture(capture, graph, ids):
    worker, resource, snapshot, tenant, _ = capture
    return await worker._usermail_backup_attachments(
        graph, resource, snapshot, tenant, "user", [{"id": id_} for id_ in ids])


async def test_paginated_batch_response_uses_complete_message_listing(capture):
    graph = Graph([{"m": response("m", [attachment("first")], **{"@odata.nextLink": "next"})}],
                  {"m": [attachment("first"), attachment("second")]})
    items, size = await run_capture(capture, graph, ["m"])
    assert {item.external_id for item in items} == {"m::first", "m::second"}
    assert size == 6 and graph.list_calls == ["m"]


async def test_partial_batch_reuses_confirmed_lists_and_fetches_only_missing(capture):
    graph = Graph([BatchReadError("response_byte_limit", {"a": response("a", [attachment("one")])})],
                  {"b": [attachment("two")]})
    items, size = await run_capture(capture, graph, ["a", "b"])
    assert {item.external_id for item in items} == {"a::one", "b::two"}
    assert size == 6 and graph.list_calls == ["b"]


async def test_configured_attachment_batch_size_bounds_each_request(capture, monkeypatch):
    monkeypatch.setenv("USER_MAIL_ATT_BATCH", "1")
    graph = Graph([{id_: response(id_)} for id_ in ("a", "b", "c")])
    assert await run_capture(capture, graph, ["a", "b", "c"]) == ([], 0)
    assert graph.batch_calls == [["a"], ["b"], ["c"]]
    assert graph.list_calls == []


async def test_reuse_probe_batch_never_exceeds_mailbox_concurrency(capture, monkeypatch):
    """fresh-1 final: 20 probe subrequests on one mailbox; Exchange allows 4 per (app, mailbox)."""
    from shared import mail_attachment_reuse as reuse
    async def candidates(tenant_id, imids):
        return {i: [SimpleNamespace(name="n", graph_size=1, content_type="t", is_inline=False)] for i in imids if i}
    monkeypatch.setattr(reuse, "load_candidates", candidates)
    probes = []

    class ProbeGraph(Graph):
        async def batch(self, requests):
            if all(r.url.endswith(f"$select={reuse.METADATA_SELECT}") for r in requests):
                probes.append(len(requests))
            return {r.id: response(r.id) for r in requests}

    worker, resource, snapshot, tenant, _ = capture
    await worker._usermail_backup_attachments(ProbeGraph([]), resource, snapshot, tenant, "user",
        [{"id": f"m{i}", "internetMessageId": f"<{i}@x>"} for i in range(10)])
    assert probes and sum(probes) == 10
    assert max(probes) <= 4
    monkeypatch.setenv("MAIL_ATTACHMENT_PROBE_BATCH_PER_MAILBOX", "2")
    probes.clear()
    await worker._usermail_backup_attachments(ProbeGraph([]), resource, snapshot, tenant, "user",
        [{"id": f"m{i}", "internetMessageId": f"<{i}@x>"} for i in range(10)])
    assert probes == [2] * 5


class SizedGraph(Graph):
    def __init__(self, kind):
        super().__init__([])
        self.kind, self.sizes, self.ids = kind, [], set()

    async def batch(self, requests):
        if all(self.kind(r.url) for r in requests):
            self.sizes.append(len(requests))
            self.ids.update(r.id for r in requests)
        return {r.id: response(r.id) for r in requests}


async def test_internet_message_id_lookup_batch_never_exceeds_mailbox_concurrency(capture):
    graph = SizedGraph(lambda url: url.endswith("?$select=internetMessageId"))
    await run_capture(capture, graph, [f"m{i}" for i in range(10)])
    assert graph.ids == {f"m{i}" for i in range(10)}
    assert max(graph.sizes) <= 4


async def test_attachment_listing_batch_never_exceeds_mailbox_concurrency(capture, monkeypatch):
    monkeypatch.setenv("MAIL_ATTACHMENT_CROSS_MAILBOX_REUSE", "false")
    graph = SizedGraph(lambda url: url.endswith("/attachments?$select=id,name,contentType,size,isInline,microsoft.graph.fileAttachment/contentId"))
    assert await run_capture(capture, graph, [f"m{i}" for i in range(10)]) == ([], 0)
    assert graph.ids == {f"m{i}" for i in range(10)} and graph.list_calls == []
    assert max(graph.sizes) <= 4
    monkeypatch.setenv("MAIL_BATCH_PER_MAILBOX", "2")
    graph = SizedGraph(lambda url: url.endswith("/attachments?$select=id,name,contentType,size,isInline,microsoft.graph.fileAttachment/contentId"))
    await run_capture(capture, graph, [f"m{i}" for i in range(10)])
    assert graph.sizes == [2] * 5


@pytest.mark.parametrize("body", [{}, {"value": {"not": "a collection"}}])
async def test_malformed_batch_collection_is_not_cached_as_complete(capture, body):
    graph = Graph([{"m": BatchResponse("m", 200, {}, body)}], {"m": [attachment("full")]})
    items, size = await run_capture(capture, graph, ["m"])
    assert [item.external_id for item in items] == ["m::full"]
    assert graph.list_calls == ["m"]


@pytest.mark.parametrize("landed,initial,expected", [
    (0, SnapshotStatus.IN_PROGRESS, SnapshotStatus.FAILED),
    (1, SnapshotStatus.IN_PROGRESS, SnapshotStatus.FAILED),
    (1, SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL),
])
async def test_required_listing_failure_cannot_reach_completed_finalize(capture, landed, initial, expected):
    worker, resource, snapshot, tenant, ns = capture
    snapshot.item_count = landed
    snapshot.status = initial
    graph = Graph([{}], {"m": httpx.ReadError("provider details must not reach the reason")})
    result = await ns["capture_call"](worker, graph, resource, snapshot, tenant,
        [("EMAIL", "subject", "m", {"raw": {"id": "m", "hasAttachments": True}})],
        {"partitionId": None})
    assert result == {"item_count": 0, "bytes_added": 0, "failed": True}
    assert snapshot.status == expected and snapshot.status != SnapshotStatus.COMPLETED
    assert "attachment" in snapshot.extra_data["degraded_reason"]
    assert "provider details" not in snapshot.extra_data["degraded_reason"]


async def test_a_part_names_a_list_it_cannot_read_and_stores_the_rest(capture):
    worker, resource, snapshot, tenant, ns = capture
    marked, reasons = [], []

    async def mark(snapshot_id, label, skipped): marked.append(skipped)
    async def stamp(snapshot_id, reason, extra=None): reasons.append(reason)
    worker._stamp_snapshot_degraded, ns["_mark_mail_attachments_skipped"] = stamp, mark
    graph = Graph([{"n": response("n", [attachment("file")])}], {"m": httpx.ReadError("provider details")})
    result = await ns["capture_call"](worker, graph, resource, snapshot, tenant,
        [("EMAIL", "subject", i, {"raw": {"id": i, "hasAttachments": True}}) for i in "mn"], {"partitionId": "part"})
    assert result == "finalize_reached" and worker.ledger == {}
    assert reasons == ["attachments of 1 message(s) not read: required mail attachment listing failed: ReadError"]
    assert [sorted(s) for s in marked if s] == [["m"]]


@pytest.mark.parametrize("stage", ["batch", "list", "content", "mime", "mime_result"])
@pytest.mark.parametrize("kind", ["defer", "deadline", "turn_defer", "cancel"])
async def test_mail_capture_propagates_control_flow(capture, stage, kind):
    error = {"defer": ProviderDeferred(None, 60), "deadline": ProviderBudgetExhausted("deadline"),
             "turn_defer": ProviderTurnDeferred(ProviderDeferred(None, 60)), "cancel": asyncio.CancelledError()}[kind]
    graph = Graph([error if stage == "batch" else {}], {"m": error})
    messages = [{"id": "m"}]
    async def fail(*args, **kwargs): raise error
    if stage == "content":
        att = attachment("binary")
        del att["contentBytes"]
        graph.batches = [{"m": response("m", [att])}]
        graph.get_message_attachment_content = fail
    elif stage in ("mime", "mime_result"):
        graph.batches = [{"m": response("m")}]
        async def results(*args, **kwargs): return {"m": error}
        graph.get_messages_mime_concurrent = fail if stage == "mime" else results
        messages[0]["body"] = {"content": "<img src='cid:inline'>"}
    worker, resource, snapshot, tenant, _ = capture
    with pytest.raises(type(error)):
        await worker._usermail_backup_attachments(graph, resource, snapshot, tenant, "user", messages)


@pytest.mark.parametrize("malformed", [{"not": "a list"}, ["not an attachment"]])
async def test_malformed_fallback_listing_is_an_enumeration_failure(capture, malformed):
    graph = Graph([{}], {"m": malformed})
    with pytest.raises(capture[-1]["EnumerationFailed"]):
        await run_capture(capture, graph, ["m"])


@pytest.mark.parametrize("kind", ["defer", "deadline", "turn_defer", "cancel"])
def test_outer_resource_collector_propagates_control_flow(capture, kind):
    error = {"defer": ProviderDeferred(None, 60), "deadline": ProviderBudgetExhausted("deadline"),
             "turn_defer": ProviderTurnDeferred(ProviderDeferred(None, 60)), "cancel": asyncio.CancelledError()}[kind]
    with pytest.raises(type(error)):
        capture[-1]["check_results"]([{"item_count": 1}, error])


async def test_failed_content_download_keeps_an_unresolved_row(capture):
    """A content download error used to return no row at all, so the attachment gap check
    saw nothing and the snapshot settled COMPLETED with the attachment missing."""
    att = attachment("binary")
    del att["contentBytes"]
    graph = Graph([{"m": response("m", [att])}])

    async def fail(*args, **kwargs):
        raise RuntimeError("download failed")

    graph.get_message_attachment_content = fail
    items, size = await run_capture(capture, graph, ["m"])
    assert [item.external_id for item in items] == ["m::binary"]
    assert items[0].extra_data["resolved"] is False and size == 0
    assert capture[-1]["_mail_attachment_gap"](items) == 1


async def test_failed_bulk_mime_fetch_falls_back_to_the_single_message_fetch(capture):
    """Railway 2026-11-04 21:41: the bulk MIME pre-fetch failed 4 of 16 messages of one mailbox and
    they were never fetched again, so their inline images were missed, although Microsoft served
    every one of that mailbox's 172 MIME sources when fetched singly (read-only probe)."""
    graph = Graph([{"m": response("m")}])
    single = []

    async def bulk(user_id, message_ids):
        return {"m": RuntimeError("bulk fetch failed")}

    async def one(user_id, message_id):
        single.append(message_id)
        return b"MIME"

    graph.get_messages_mime_concurrent, graph.get_message_mime_source = bulk, one
    worker, resource, snapshot, tenant, _ = capture
    await worker._usermail_backup_attachments(graph, resource, snapshot, tenant, "user",
                                              [{"id": "m", "body": {"content": "<img src='cid:inline'>"}}])
    assert single == ["m"]


async def test_a_message_gone_since_listed_is_skipped_once_not_fetched_every_turn(capture):
    """Taylor Morrison 03 (build 0adac3b): 69 messages deleted after they were listed 404ed on the single
    MIME fetch on every turn for two days (7,934 [MIME-FETCH] 404 lines in 95 min). The bulk 404 and the
    single 404 are two answers: the message is marked skipped and no later turn fetches it again."""
    worker, resource, snapshot, tenant, ns = capture
    marked = {}

    async def mark(snapshot_id, label, skipped):
        marked.update(skipped)

    async def done(snapshot_id, ids=()):
        return {i for i in ids if i in marked}

    ns.update(_mark_mail_attachments_skipped=mark, _mail_attachment_parents_done=done,
              _parse_mime_inline_parts=lambda mime: [])
    gone = httpx.HTTPStatusError("404 Not Found", request=httpx.Request("GET", "https://graph.invalid"),
                                 response=httpx.Response(404))
    single = []

    async def bulk(user_id, ids):
        return {i: gone if i == "gone" else b"MIME" for i in ids}

    async def one(user_id, message_id):
        single.append(message_id)
        raise gone

    cid = {"content": "<img src='cid:inline'>"}
    msgs = [{"id": "gone", "body": cid}, {"id": "nomatch", "body": cid}, {"id": "deleted", "hasAttachments": True}]
    graph = Graph([{"gone": response("gone"), "nomatch": response("nomatch"),
                    "deleted": BatchResponse("deleted", 404, {}, {"error": {"code": "ErrorItemNotFound"}})}])
    graph.get_messages_mime_concurrent, graph.get_message_mime_source = bulk, one
    for _turn in range(2):
        items, _ = await worker._usermail_backup_attachments(graph, resource, snapshot, tenant, "user", msgs)
    assert marked == {"gone": "source_gone_404", "nomatch": "cid_not_in_mime", "deleted": "attachment_list_404"}
    assert single == ["gone"] and graph.list_calls == ["deleted"]   # the second turn asked Graph nothing
    assert snapshot.status == SnapshotStatus.IN_PROGRESS and "degraded_reason" not in snapshot.extra_data


async def test_mail_attachment_bytes_go_to_blob_storage_not_the_row(capture, monkeypatch):
    """Railway 2026-11-06 incremental #1: attachments <=256 KB rode in metadata.inline_b64, 95% of
    the bytes every changed mailbox copied forward (Rohit 247 MB of 261 MB, 245 s of copy). New
    captures, file and cid-only MIME images alike, store their bytes in blob storage."""
    worker, resource, snapshot, tenant, ns = capture
    ns["_MAIL_ATTACHMENT_INLINE_MAX_BYTES"] = 0  # production default
    stored = {}

    async def put(container, path, content, shard, **kwargs):
        stored[path] = content
        return {"success": True, "blob_path": path}

    async def put_dedup(tenant_id, content_hash, container, path, content, shard, **kwargs):
        return await put(container, path, content, shard)

    import shared.azure_storage as storage
    monkeypatch.setattr(storage, "upload_blob_with_dedup", put_dedup)
    ns["upload_blob_with_retry"] = put
    logo = b"\x89PNG" + b"x" * 4096
    ns["_parse_mime_inline_parts"] = lambda mime: [
        {"content_id": "inline", "payload": logo, "content_type": "image/png", "filename": None}]
    small = attachment("notes")
    large = {**attachment("report"), "contentBytes": base64.b64encode(b"r" * 2048).decode()}
    graph = Graph([{"m": response("m", [small, large])}])

    async def mime(user_id, ids):
        return {"m": b"MIME"}

    graph.get_messages_mime_concurrent = mime
    items, size = await worker._usermail_backup_attachments(
        graph, resource, snapshot, tenant, "user", [{"id": "m", "body": {"content": "<img src='cid:inline'>"}}])
    by_id = {item.external_id: item for item in items}
    assert set(by_id) == {"m::notes", "m::report", "m::mime::inline"}
    expected = {"m::notes": b"abc", "m::report": b"r" * 2048, "m::mime::inline": logo}
    for external_id, content in expected.items():
        item = by_id[external_id]
        assert item.extra_data.get("inline_b64") is None
        assert item.extra_data["resolved"] is True and item.blob_path
        assert stored[item.blob_path] == content
        assert item.content_hash == item.content_checksum == hashlib.sha256(content).hexdigest()
        assert item.content_size == len(content)
    assert by_id["m::mime::inline"].extra_data["content_id"] == "inline"
    assert size == sum(len(c) for c in expected.values())


async def test_failed_content_download_is_repaired_before_the_mailbox_settles(capture):
    """Azure 32-user rehearsal: 39k attachment rows stayed resolved=false and the mailbox settled
    PARTIAL. The next incremental only carries those rows forward, so the run itself must retry."""
    atts = [attachment("binary"), attachment("ok")]
    del atts[0]["contentBytes"]
    graph = Graph([{"m": response("m", atts)}])
    calls = []

    async def flaky(user_id, msg_id, att_id):
        calls.append(att_id)
        if len(calls) == 1:
            raise RuntimeError("429 budget spent")
        return b"abc"

    graph.get_message_attachment_content = flaky
    items, size = await run_capture(capture, graph, ["m"])
    assert sorted(item.external_id for item in items) == ["m::binary", "m::ok"]
    assert all(item.extra_data["resolved"] for item in items)
    assert capture[-1]["_mail_attachment_gap"](items) == 0
    assert calls == ["binary", "binary"]


def _http_error(status, code="ErrorItemNotFound"):
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x/$value")
    return httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(
        status, json={"error": {"code": code}}, request=request))


@pytest.mark.parametrize("status, code, permanent", [
    (429, "", False), (503, "", False), (404, "ErrorItemNotFound", True), (410, "ErrorItemNotFound", True),
    (404, "MailboxNotEnabledForRESTAPI", False)])
async def test_a_failed_download_is_retryable_unless_microsoft_refused_it_for_good(capture, status, code, permanent):
    """A 429 that outlasted the retries is fetched again by the next run (the heal reads resolved=false
    rows); a file that is gone is not asked for again every run. A mailbox that is away for a while also
    answers 404: its files are still there."""
    att = attachment("binary")
    del att["contentBytes"]
    graph = Graph([{"m": response("m", [att])}, {"m": response("m", [att])}])

    async def fail(*args, **kwargs):
        raise _http_error(status, code)

    graph.get_message_attachment_content = fail
    items, _ = await run_capture(capture, graph, ["m"])
    assert items[0].extra_data["resolved"] is False
    assert bool(items[0].extra_data.get("permanent")) is permanent


async def test_carried_failed_rows_are_dropped_before_their_messages_are_fetched(capture):
    """The carry copied the prior's resolved=false row into this snapshot before the attachment phase;
    it must go first, or the refetched row is skipped as a conflict and the message stays 'done'."""
    worker, resource, snapshot, tenant, ns = capture
    calls = []

    async def drop(snapshot_id, message_ids):
        calls.append((snapshot_id, sorted(message_ids)))
        return 1

    async def parents_done(snapshot_id, ids=()):
        assert calls, "carried rows must be dropped before the done-set is read"
        return set()
    ns["_drop_unresolved_mail_attachments"], ns["_mail_attachment_parents_done"] = drop, parents_done
    graph = Graph([{"m1": response("m1", [attachment("a")]), "m2": response("m2", [attachment("b")])}])
    items, _ = await run_capture(capture, graph, ["m1", "m2"])
    assert calls == [(snapshot.id, ["m1", "m2"])]
    assert sorted(i.external_id for i in items) == ["m1::a", "m2::b"]


async def test_paused_turn_keeps_finished_messages_and_resume_skips_them(capture):
    """A pause (pace wait, 429, mailbox limit) threw away every message's attachments and the
    resumed turn started again from the first message: big attachment-heavy mailboxes never
    finished (fresh-1 2026-12-04: 11 turns, 0 attachments saved)."""
    worker, resource, snapshot, tenant, ns = capture
    saved = []

    async def save(items): saved.extend(items)
    async def parents_done(snapshot_id, ids=()): return {i.extra_data["parent_item_id"] for i in saved}
    ns["_save_mail_attachment_items"], ns["_mail_attachment_parents_done"] = save, parents_done
    slow = attachment("b")
    del slow["contentBytes"]
    pause = [ProviderDeferred(None, 30)]

    async def content(user_id, message_id, attachment_id):
        if pause:
            raise pause.pop()
        return b"xyz"

    first = Graph([{"m1": response("m1", [attachment("a")]), "m2": response("m2", [slow])}])
    first.get_message_attachment_content = content
    with pytest.raises(ProviderDeferred):
        await run_capture(capture, first, ["m1", "m2"])
    assert [i.external_id for i in saved] == ["m1::a"]

    second = Graph([{"m2": response("m2", [slow])}])
    second.get_message_attachment_content = content
    items, _ = await run_capture(capture, second, ["m1", "m2"])
    assert second.batch_calls == [["m2"]]
    assert [i.external_id for i in items] == ["m2::b"] and items[0].extra_data["resolved"] is True


async def test_large_attachment_is_listed_without_content_and_fetched_alone(capture, monkeypatch):
    """First real tenant (2026-12-06): a mailbox with a 25 MB attachment took 24.5 min (others ~40 s).
    Its $batch listing pulled the bytes inline as base64 (response_byte_limit, then batch_transport
    twice at ~3 min each). Listings now ask for metadata only (contentId via the fileAttachment cast,
    probed live: 1.3 KB for that message) and each file's bytes come from its own $value."""
    monkeypatch.setenv("MAIL_ATTACHMENT_CROSS_MAILBOX_REUSE", "false")
    big = {"id": "big", "@odata.type": "#microsoft.graph.fileAttachment", "name": "big.bin",
           "contentType": "application/octet-stream", "size": 26214605, "contentId": None, "isInline": False}
    urls, fetched = [], []

    class LiveGraph(Graph):
        async def batch(self, requests):
            urls.extend(r.url for r in requests)
            if any("$select=" not in r.url for r in requests):
                raise BatchReadError("response_byte_limit", {})   # inline base64 of 25 MB
            return {r.id: response(r.id, [big]) for r in requests}

    async def content(user_id, message_id, attachment_id):
        fetched.append(attachment_id)
        return b"z" * 1024

    graph = LiveGraph([])
    graph.get_message_attachment_content = content
    items, size = await run_capture(capture, graph, ["m"])
    assert urls == ["/users/user/messages/m/attachments?$select=id,name,contentType,size,isInline,"
                    "microsoft.graph.fileAttachment/contentId"]
    assert fetched == ["big"] and graph.list_calls == []
    assert [i.external_id for i in items] == ["m::big"] and items[0].extra_data["resolved"] is True


async def test_single_message_listing_asks_for_metadata_only(monkeypatch):
    from shared.graph_client import GraphClient
    gc, seen = GraphClient("app", "secret", "tenant"), []

    async def get(url, params=None, **kw):
        seen.append(params)
        return {"value": []}
    monkeypatch.setattr(gc, "_get", get)
    await gc.list_message_attachments("user", "m")
    assert seen == [{"$top": "100", "$select": "id,name,contentType,size,isInline,"
                                               "microsoft.graph.fileAttachment/contentId"}]


class ContentGraph:
    """Metadata listings (3bf8d70) carry no contentBytes; small files come back in $batch, large via $value."""
    def __init__(self, sizes, refuse=()):
        self.sizes, self.refuse = sizes, set(refuse)
        self.content_batches, self.values = [], []

    async def batch(self, requests):
        if all("/attachments?$select=" in r.url for r in requests):
            return {r.id: response(r.id, [
                {"id": aid, "@odata.type": "#microsoft.graph.fileAttachment", "name": aid,
                 "contentType": "application/octet-stream", "size": size}
                for aid, size in self.sizes.items()]) for r in requests}
        if all("/attachments/" in r.url for r in requests):
            self.content_batches.append([r.url.rsplit("/", 1)[-1] for r in requests])
            return {r.id: BatchResponse(r.id, 403, {}, {}) if r.url.rsplit("/", 1)[-1] in self.refuse else
                    BatchResponse(r.id, 200, {}, {"contentBytes": base64.b64encode(
                        r.url.rsplit("/", 1)[-1].encode()).decode()}) for r in requests}
        return {r.id: BatchResponse(r.id, 200, {}, {"id": r.id}) for r in requests}

    async def get_message_attachment_content(self, user_id, message_id, att_id):
        self.values.append(att_id)
        return att_id.encode()


async def test_small_file_attachments_come_back_in_batches_of_the_mailbox_cap(capture, monkeypatch):
    monkeypatch.setenv("MAIL_BATCH_PER_MAILBOX", "20")
    graph = ContentGraph({f"a{i}": 1000 for i in range(20)})
    items, size = await run_capture(capture, graph, ["m"])
    assert [len(b) for b in graph.content_batches] == [20] and graph.values == []
    assert all(i.extra_data["resolved"] for i in items) and len(items) == 20
    monkeypatch.delenv("MAIL_BATCH_PER_MAILBOX")
    graph = ContentGraph({f"a{i}": 1000 for i in range(20)})
    await run_capture(capture, graph, ["m"])
    assert [len(b) for b in graph.content_batches] == [4] * 5 and graph.values == []


async def test_a_large_file_attachment_streams_from_its_value_never_inline(capture):
    graph = ContentGraph({"big": 5 * 1024 * 1024})
    items, size = await run_capture(capture, graph, ["m"])
    assert graph.content_batches == [] and graph.values == ["big"]
    assert items[0].extra_data["resolved"]


async def test_attachment_batches_stay_under_the_response_byte_budget(capture, monkeypatch):
    monkeypatch.setenv("MAIL_BATCH_PER_MAILBOX", "20")
    graph = ContentGraph({f"a{i}": 3 * 1024 * 1024 for i in range(4)})
    await run_capture(capture, graph, ["m"])
    assert sorted(len(b) for b in graph.content_batches) == [1, 3] and graph.values == []


async def test_a_refused_batched_attachment_falls_back_to_its_value(capture):
    graph = ContentGraph({"ok": 10, "no": 10}, refuse={"no"})
    items, size = await run_capture(capture, graph, ["m"])
    assert graph.values == ["no"] and all(i.extra_data["resolved"] for i in items)


async def test_malformed_batched_file_falls_back_to_its_value(capture):
    class MalformedContentGraph(ContentGraph):
        async def batch(self, requests):
            result = await super().batch(requests)
            if all("/attachments/" in r.url for r in requests):
                return {r.id: BatchResponse(r.id, 200, {}, {"contentBytes": "!!!!!!!!"}) for r in requests}
            return result

    graph = MalformedContentGraph({"file": 4})
    items, _ = await run_capture(capture, graph, ["m"])
    assert graph.values == ["file"]
    assert items[0].content_size == 4


async def test_batch_turn_pause_does_not_fetch_peers_individually(capture):
    class PausedContentGraph(ContentGraph):
        async def batch(self, requests):
            if all("/attachments/" in r.url for r in requests):
                raise ProviderTurnDeferred(SimpleNamespace(next_eligible_at=None))
            return await super().batch(requests)

    graph = PausedContentGraph({"a": 1, "b": 1})
    with pytest.raises(ProviderTurnDeferred):
        await run_capture(capture, graph, ["m"])
    assert graph.values == []


async def test_attachment_downloads_start_a_bounded_number_of_messages_at_once(capture, monkeypatch):
    """fresh-1 2026-12-07 (41f5c0c): a 2,552-message attachment backlog started every message at once.
    Hundreds of downloads queued on the 2/s mailbox pace; past PROVIDER_PACE_WAIT_S (60 s) the turn
    deferred before any message had all its files, so nothing was saved and every resumed turn
    started the same backlog again (4 mailboxes, 0 attachments saved in 90 min)."""
    monkeypatch.setenv("MAIL_ATTACHMENT_CROSS_MAILBOX_REUSE", "false")
    monkeypatch.setenv("USER_MAIL_ATT_CONCURRENCY", "8")
    ids = [f"m{i}" for i in range(40)]
    ref = lambda i: {"id": f"r{i}", "@odata.type": "#microsoft.graph.referenceAttachment", "name": "link",
                     "size": 0, "sourceUrl": f"https://x/{i}"}
    graph = Graph([{m: response(m, [ref(m)]) for m in ids[i:i + 4]} for i in range(0, 40, 4)])
    live = {"now": 0, "peak": 0}

    async def fetch(url):
        live["now"] += 1
        live["peak"] = max(live["peak"], live["now"])
        await asyncio.sleep(0.001)
        live["now"] -= 1
        return b"doc"

    graph.fetch_shared_url_content = fetch
    items, _ = await run_capture(capture, graph, ids)
    assert len(items) == 40
    assert live["peak"] <= 8


async def test_backlog_is_listed_and_saved_a_chunk_at_a_time(capture, monkeypatch):
    """fresh-1 2026-12-07: each turn listed the whole 2.5k-message backlog (minutes) before downloading
    anything, so a 429 during the listing ended the turn with nothing saved, and the next turn listed
    it all again. Each chunk is now listed, downloaded and saved before the next one starts."""
    monkeypatch.setenv("MAIL_ATTACHMENT_CROSS_MAILBOX_REUSE", "false")
    monkeypatch.setenv("USER_MAIL_ATT_CHUNK", "2")
    worker, resource, snapshot, tenant, ns = capture
    saved = []

    async def save(items): saved.extend(items)
    async def parents_done(snapshot_id, ids=()): return {i.extra_data["parent_item_id"] for i in saved}
    ns["_save_mail_attachment_items"], ns["_mail_attachment_parents_done"] = save, parents_done
    ids = ["m1", "m2", "m3", "m4", "m5"]

    class Throttled(Graph):
        async def batch(self, requests):
            self.batch_calls.append([r.id for r in requests])
            if any(r.id == "m5" for r in requests):
                raise ProviderDeferred(None, 2)   # 429 while listing the backlog's tail
            return {r.id: response(r.id, [attachment(f"{r.id}a")]) for r in requests}

    first = Throttled([])
    with pytest.raises(ProviderDeferred):
        await run_capture(capture, first, ids)
    assert sorted(i.external_id for i in saved) == ["m1::m1a", "m2::m2a", "m3::m3a", "m4::m4a"]

    second = Graph([{"m5": response("m5", [attachment("m5a")])}])
    items, _ = await run_capture(capture, second, ids)
    assert second.batch_calls == [["m5"]]
    assert sorted(i.external_id for i in saved) == ["m1::m1a", "m2::m2a", "m3::m3a", "m4::m4a", "m5::m5a"]


async def test_duplicate_attachment_does_not_wait_forever_on_a_cancelled_upload(capture, monkeypatch):
    """Copies of one file share one upload (in-phase hash dedup). A cancelled first upload never
    settled the shared future, so every copy waited on it forever and the turn never ended."""
    monkeypatch.setenv("MAIL_ATTACHMENT_CROSS_MAILBOX_REUSE", "false")
    worker, resource, snapshot, tenant, ns = capture
    big = base64.b64encode(b"q" * (300 * 1024)).decode()   # above the inline threshold: goes to blob
    same = lambda id_: {**attachment(id_), "contentBytes": big, "size": 300 * 1024}

    async def upload(*args, **kwargs):
        await asyncio.sleep(0.01)          # the copy joins while the first upload is in flight
        raise asyncio.CancelledError()     # first upload cut short (task cancelled)

    import shared.azure_storage as storage
    monkeypatch.setattr(storage, "upload_blob_with_dedup", upload)
    graph = Graph([{"m1": response("m1", [same("a")]), "m2": response("m2", [same("b")])}])
    # The cut-short upload's cancellation ends the call; before, the copy hung it (TimeoutError here).
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run_capture(capture, graph, ["m1", "m2"]), 5)


async def test_small_reader_serves_its_own_file_after_an_abandoned_caller(capture):
    """A caller cancelled while queued left its file at the head of the queue; the next lock holder
    sent that one instead of its own and then waited for a batch nobody would send."""
    ns = capture[-1]
    release, calls = asyncio.Event(), []

    class G:
        async def batch(self, requests):
            calls.append([r.url.rsplit("/", 1)[1] for r in requests])
            if len(calls) == 1:
                await release.wait()
            return {r.id: BatchResponse(r.id, 200, {}, {"contentBytes": "YWJj"}) for r in requests}

    read = ns["small_attachment_reader"](G(), "user", 1, asyncio.Semaphore(8))
    first = asyncio.ensure_future(read("m", "z", 3))
    await asyncio.sleep(0.01)
    abandoned = asyncio.ensure_future(read("m", "a", 3))
    mine = asyncio.ensure_future(read("m", "b", 3))
    await asyncio.sleep(0.01)
    abandoned.cancel()
    release.set()
    assert await asyncio.wait_for(mine, 2) == b"abc"
    assert await first == b"abc"


async def test_refused_attachment_upload_is_logged(capture, monkeypatch, capsys):
    """fresh-1 2026-12-07 19:51+: storage full ("no free volumes left"); every upload came back
    unsuccessful, 623 attachments settled unresolved and not one line said why."""
    monkeypatch.setenv("MAIL_ATTACHMENT_CROSS_MAILBOX_REUSE", "false")
    big = base64.b64encode(b"q" * (300 * 1024)).decode()

    async def refused(*args, **kwargs):
        return {"success": False, "error": "no free volumes left"}

    import shared.azure_storage as storage
    monkeypatch.setattr(storage, "upload_blob_with_dedup", refused)
    graph = Graph([{"m1": response("m1", [{**attachment("a"), "contentBytes": big, "size": 300 * 1024}])}])
    items, _ = await run_capture(capture, graph, ["m1"])
    assert items[0].extra_data["resolved"] is False
    assert "no free volumes left" in capsys.readouterr().out


async def test_a_failed_mime_part_marks_the_mail_snapshot_partial(capture):
    from unittest.mock import AsyncMock

    worker, resource, snapshot, tenant, ns = capture
    worker._stamp_snapshot_degraded = AsyncMock(return_value=True)
    graph = Graph([{"m": response("m")}])
    graph.get_messages_mime_concurrent = AsyncMock(return_value={"m": b"mime"})
    graph.get_message_mime_source = AsyncMock(return_value=b"mime")
    ns["_parse_mime_inline_parts"] = lambda data: [{"content_id": "inline", "payload": b"data"}]
    await worker._usermail_backup_attachments(graph, resource, snapshot, tenant, "user",
                                              [{"id": "m", "body": {"content": "<img src='cid:inline'>"}}])
    worker._stamp_snapshot_degraded.assert_awaited_once()
    assert worker._stamp_snapshot_degraded.await_args.args[0] == snapshot.id


ATTACHED_MIME = b"From: a@example.com\r\nSubject: hello\r\nContent-Type: text/plain\r\n\r\ninner body"


async def test_an_attached_email_is_stored_as_its_mime_not_an_empty_json(capture):
    """F-M4: the listing carries no nested item, so an itemAttachment was stored as b"{}" and marked
    resolved. Its $value (MIME) is stored as an .eml file every restore / export path attaches."""
    import base64
    fwd = {"id": "fwd", "@odata.type": "#microsoft.graph.itemAttachment", "name": "Fwd: hello", "size": 900}
    graph = Graph([{"m": response("m", [fwd])}])

    async def value(user_id, msg_id, att_id):
        assert (msg_id, att_id) == ("m", "fwd")
        return ATTACHED_MIME

    graph.get_message_attachment_content = value
    items, size = await run_capture(capture, graph, ["m"])
    ed = items[0].extra_data
    assert ed["resolved"] is True
    assert size == len(ATTACHED_MIME)
    assert base64.b64decode(ed["inline_b64"]) == ATTACHED_MIME
    assert items[0].name == "Fwd: hello.eml"
    assert ed["content_type"] == "message/rfc822"
    assert ed["attachment_kind"] == "#microsoft.graph.fileAttachment"
    assert ed["item_attachment"] is True


async def test_an_attached_email_that_cannot_be_read_is_a_gap(capture):
    fwd = {"id": "fwd", "@odata.type": "#microsoft.graph.itemAttachment", "name": "Fwd", "size": 900}
    graph = Graph([{"m": response("m", [fwd])}])

    async def fail(*args, **kwargs):
        raise _http_error(503)

    graph.get_message_attachment_content = fail
    items, _ = await run_capture(capture, graph, ["m"])
    assert items[0].extra_data["resolved"] is False
    assert capture[-1]["_mail_attachment_gap"](items) == 1


async def test_a_link_attachment_costs_the_capture_no_request_and_no_download(capture):
    """v1.0 has no link: shared/attachment_links.py asks for it after the run. The linked file belongs to a drive."""
    ref = {"id": "r", "@odata.type": "#microsoft.graph.referenceAttachment", "name": "plan.docx", "size": 576}
    graph = Graph([{"m": response("m", [ref, attachment("a")]), "n": response("n", [attachment("b")])}])

    async def fetch(url):
        raise AssertionError("downloaded the linked file")
    graph.fetch_shared_url_content = fetch
    items, _ = await run_capture(capture, graph, ["m", "n"])
    row = next(i for i in items if i.external_id == "m::r")
    assert len(items) == 3 and row.name == "plan.docx" and row.blob_path is None and not row.extra_data["resolved"]
    assert row.extra_data["attachment_kind"].endswith("referenceAttachment") and not row.extra_data["source_url"]

