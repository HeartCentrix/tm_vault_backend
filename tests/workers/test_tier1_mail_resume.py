"""Shared / room mailboxes (Tier-1 handler): a turn resumed after a pause keeps what an earlier turn
of the same snapshot stored instead of uploading every message and fetching every attachment again.

Same failure as USER_MAIL on the test VM 2026-12-05 (each pause restarted the work and the restart
drew the next throttle). The folder-skip / re-queue SQL is pinned against Postgres in
tests/integration/test_mail_overlay_postgres.py.
"""
import asyncio
import pytest
import hashlib
import importlib.util
import json
import os
import pathlib
import sys
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from types import SimpleNamespace

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

_PATH = pathlib.Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py"
_spec = importlib.util.spec_from_file_location("tier1_mail_resume_worker", _PATH)
_bw = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = _bw
_spec.loader.exec_module(_bw)


def _msg(mid, att=False):
    return {"id": mid, "subject": mid, "hasAttachments": att, "_source_mailbox": "primary",
            "_source_folder_id": "F", "_full_folder_path": "/Inbox"}


def _hash(m):
    return hashlib.sha256(json.dumps(m).encode()).hexdigest()


def _persist(monkeypatch, items, *, stored, done, attachment_only=(), store_attachments=True):
    uploads, att_calls = [], []

    async def carry(**kw):
        return kw["items"], 0

    async def upload(container, path, data, shard, max_retries=3):
        uploads.append(path.rsplit("/", 1)[-1])
        return {"success": True}

    async def upsert(session, rows):
        pass

    async def rows_stored(snapshot_id, ids):
        return {i: stored[i] for i in ids if i in stored}

    async def parents_done(snapshot_id, ids=()):
        return set(done)

    @asynccontextmanager
    async def session_factory():
        yield SimpleNamespace()

    monkeypatch.setattr(_bw, "_carry_unchanged_secondary_mail", carry)
    monkeypatch.setattr(_bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", upsert)
    monkeypatch.setattr(_bw, "_mail_rows_stored", rows_stored)
    monkeypatch.setattr(_bw, "_mail_attachment_parents_done", parents_done)
    monkeypatch.setattr(_bw, "async_session_factory", session_factory)
    monkeypatch.setattr(_bw.azure_storage_manager, "get_shard_for_resource", lambda *a: object())
    monkeypatch.setattr(_bw.azure_storage_manager, "get_container_name", lambda *a: "email")
    monkeypatch.setattr(_bw.azure_storage_manager, "build_blob_path", lambda *parts: "/".join(map(str, parts)))
    monkeypatch.setattr(_bw._mail_raw, "externalize_allowed", lambda shard: False)

    worker = _bw.BackupWorker.__new__(_bw.BackupWorker)
    worker.worker_id = "test"

    async def attachments(graph, resource, snapshot, tenant, container, shard, msgs, failed_out=None, held_out=None):
        att_calls.extend(m["id"] for m in msgs)
        return 0, 0

    worker._backup_message_attachments = attachments
    snapshot = SimpleNamespace(id=uuid.uuid4(), job_id=uuid.uuid4())
    asyncio.run(worker._persist_tier1_mail_items(
        None, SimpleNamespace(id=uuid.uuid4()), snapshot, SimpleNamespace(id=uuid.uuid4()), items,
        attachment_only=attachment_only, store_attachments=store_attachments))
    return uploads, att_calls


def test_resumed_turn_keeps_stored_messages_and_their_attachments(monkeypatch):
    a, b, c, d = _msg("a", True), _msg("b", True), _msg("c"), _msg("d", True)
    changed = dict(c, subject="edited since the earlier turn")
    uploads, att_calls = _persist(
        monkeypatch, [a, b, changed, d],
        stored={"a": _hash(a), "b": _hash(b), "c": _hash(c)},   # d is new this turn
        done={"a"})                                              # a's attachments already stored
    assert sorted(uploads) == ["c", "d"]          # unchanged a, b not uploaded again; edited c is
    assert sorted(att_calls) == ["b", "d"]        # a's attachments not fetched again


def test_attachment_only_messages_get_attachments_but_no_message_upload(monkeypatch):
    waiting, healed = _msg("w"), _msg("h", True)
    uploads, att_calls = _persist(monkeypatch, [], stored={}, done=set(), attachment_only=[waiting, healed])
    assert uploads == []
    assert sorted(att_calls) == ["h", "w"]


def test_each_messages_attachments_are_saved_before_the_phase_ends(monkeypatch):
    """A turn killed mid-phase (deploy, restart, lost lease) used to lose every attachment of the
    phase: one upsert ran at the very end. Test VM 2026-12-05: 0 rows after 10 min on 1,792 messages."""
    saved = []

    async def upsert(session, rows):
        saved.extend(r["external_id"] for r in rows)

    @asynccontextmanager
    async def session_factory():
        yield SimpleNamespace()

    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", upsert)
    monkeypatch.setattr(_bw, "async_session_factory", session_factory)
    seen_when_m2_listed = []

    async def list_message_attachments(mailbox, msg_id):
        if msg_id == "m2":
            await asyncio.sleep(0.05)              # m1 finishes first
            seen_when_m2_listed.extend(saved)
        return [{"id": "a", "name": "a", "@odata.type": "#microsoft.graph.referenceAttachment", "size": 1}]

    graph = SimpleNamespace(list_message_attachments=list_message_attachments)
    asyncio.run(_bw.BackupWorker._backup_message_attachments(
        SimpleNamespace(worker_id="t"), graph, SimpleNamespace(external_id="mbx"), SimpleNamespace(id="s"),
        SimpleNamespace(id="t"), "container", None, [{"id": "m1"}, {"id": "m2"}]))
    assert seen_when_m2_listed == ["m1::a"]
    assert sorted(saved) == ["m1::a", "m2::a"]


def test_folder_pages_are_stored_as_they_arrive_not_held():
    """A shared mailbox's first backup held every message in memory until all folders were read,
    so a pause in that step lost everything read so far."""
    pages = [{"value": [_msg("a"), {"id": "gone", "@removed": {}}]},
             {"value": [_msg("b")], "@odata.deltaLink": "cursor"}]

    class Graph:
        GRAPH_URL = "https://graph.example/v1.0"
        async def _iter_pages(self, url, params=None, headers=None):
            for p in pages:
                yield p

    stored = []

    async def on_page(msgs):
        stored.append([m["id"] for m in msgs])

    worker = _bw.BackupWorker.__new__(_bw.BackupWorker)
    worker.worker_id = "t"
    res = asyncio.run(worker._drain_tier1_folder_delta(Graph(), "u", "F", None, on_page=on_page))
    assert stored == [["a"], ["b"]]
    assert res["messages"] == [] and res["count"] == 2 and res["ok"] and res["delta_token"] == "cursor"
    assert res["tombstoned"] == {"gone"}


def test_inline_image_messages_get_their_attachments(monkeypatch):
    inline = dict(_msg("inline"), body={"content": '<img src="cid:logo">'})
    plain = dict(_msg("plain"), body={"content": "text"})
    _, att_calls = _persist(monkeypatch, [inline, plain], stored={}, done=set())
    assert att_calls == ["inline"]


def test_store_without_attachments_defers_them(monkeypatch):
    _, att_calls = _persist(monkeypatch, [_msg("a", True)], stored={}, done=set(), store_attachments=False)
    assert att_calls == []


def test_attachment_requests_stay_within_exchanges_per_mailbox_limit(monkeypatch):
    state = {"now": 0, "max": 0}

    async def list_message_attachments(mailbox, msg_id):
        state["now"] += 1
        state["max"] = max(state["max"], state["now"])
        await asyncio.sleep(0.01)
        state["now"] -= 1
        return []

    async def upsert(session, rows):
        pass

    async def mark_empty(snapshot_id, label, skipped):
        assert len(skipped) == 20 and set(skipped.values()) == {"attachment_list_empty"}

    monkeypatch.setattr(_bw, "_mark_mail_attachments_skipped", mark_empty)

    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", upsert)
    graph = SimpleNamespace(list_message_attachments=list_message_attachments)

    def run():
        state.update(now=0, max=0)
        asyncio.run(_bw.BackupWorker._backup_message_attachments(
            SimpleNamespace(worker_id="t"), graph, SimpleNamespace(external_id="mbx"), SimpleNamespace(id="s"),
            SimpleNamespace(id="t"), "container", None, [{"id": f"m{i}"} for i in range(20)]))
        return state["max"]

    monkeypatch.delenv("MAIL_BATCH_PER_MAILBOX", raising=False)
    assert run() == 4
    monkeypatch.setenv("MAIL_BATCH_PER_MAILBOX", "2")
    assert run() == 2


def test_attachment_step_spreads_over_independently_paced_streams(monkeypatch):
    """GraphClient paces per instance: one shared mailbox = one stream (test VM 2026-12-05: 0.35
    requests in flight against Exchange's 4). MAILBOX_ATTACHMENT_STREAMS gives the step more streams
    on the same app, each with its own pacing, still under the per-mailbox cap."""
    used = []

    class Graph:
        _policy_cached = "shared-pacing"
        async def list_message_attachments(self, mailbox, msg_id):
            used.append((id(self), getattr(self, "_policy_cached", None)))
            return []

    async def upsert(session, rows):
        pass

    async def mark_empty(snapshot_id, label, skipped):
        assert len(skipped) == 6 and set(skipped.values()) == {"attachment_list_empty"}

    monkeypatch.setattr(_bw, "_mark_mail_attachments_skipped", mark_empty)

    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", upsert)

    def run():
        used.clear()
        g = Graph()
        g._policy_cached = "original"
        asyncio.run(_bw.BackupWorker._backup_message_attachments(
            SimpleNamespace(worker_id="t"), g, SimpleNamespace(external_id="mbx"), SimpleNamespace(id="s"),
            SimpleNamespace(id="t"), "container", None, [{"id": f"m{i}"} for i in range(6)]))
        return used

    monkeypatch.delenv("MAILBOX_ATTACHMENT_STREAMS", raising=False)
    calls = run()
    assert len({c[0] for c in calls}) == 2                         # default: 2 streams
    assert sum(1 for c in calls if c[1] == "original") == 3        # the clone has its own pacing
    monkeypatch.setenv("MAILBOX_ATTACHMENT_STREAMS", "1")
    assert len({c[0] for c in run()}) == 1
    monkeypatch.setenv("MAILBOX_ATTACHMENT_STREAMS", "9")
    assert len({c[0] for c in run()}) == 4                         # never above Exchange's 4 per mailbox


def test_a_pause_during_the_attachment_step_ends_the_turn_and_fails_nothing(monkeypatch):
    """Test VM 2026-12-05: a turn pause (BaseException) slipped past `except Exception`, every remaining
    message was counted failed, its folders 'held back' and the snapshot stamped degraded: a false PARTIAL."""
    from shared.provider_runtime import ProviderTurnDeferred
    saved = []

    async def upsert(session, rows):
        saved.extend(r["external_id"] for r in rows)

    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", upsert)

    async def list_message_attachments(mailbox, msg_id):
        if msg_id == "m2":
            await asyncio.sleep(0.01)
            raise ProviderTurnDeferred(SimpleNamespace(next_eligible_at=None, stage="app_pace_wait"))
        return [{"id": "a", "name": "a", "@odata.type": "#microsoft.graph.referenceAttachment", "size": 1}]

    graph = SimpleNamespace(list_message_attachments=list_message_attachments)
    failed = set()
    monkeypatch.setenv("MAILBOX_ATTACHMENT_STREAMS", "1")
    import pytest as _pt
    with _pt.raises(ProviderTurnDeferred):
        asyncio.run(_bw.BackupWorker._backup_message_attachments(
            SimpleNamespace(worker_id="t"), graph, SimpleNamespace(external_id="mbx"), SimpleNamespace(id="s"),
            SimpleNamespace(id="t"), "container", None, [{"id": "m1"}, {"id": "m2"}], failed_out=failed))
    assert saved == ["m1::a"] and failed == set()      # m1 kept for the resumed turn; nothing failed


def test_small_file_attachments_are_read_in_batches_large_ones_from_value(monkeypatch):
    """Listings are metadata only (3bf8d70), so every file cost its own $value. Small files come back
    with contentBytes in $batch again (within the per-mailbox cap); a large one still streams alone."""
    import base64
    batches, values = [], []

    async def list_message_attachments(mailbox, msg_id):
        return [{"id": f"{msg_id}-{k}", "name": k, "@odata.type": "#microsoft.graph.fileAttachment",
                 "size": 5 * 1024 * 1024 if k == "big" else 100} for k in ("s1", "s2", "big")]

    async def batch(requests):
        batches.append([r.url.rsplit("/", 1)[-1] for r in requests])
        return {r.id: SimpleNamespace(status=200, body={"contentBytes": base64.b64encode(b"x").decode()})
                for r in requests}

    async def get_message_attachment_content(mailbox, msg_id, att_id):
        values.append(att_id)
        return b"big"

    async def upload(*a, **k):
        return {"success": True}

    async def upsert(session, rows):
        pass

    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", upsert)
    monkeypatch.setattr(_bw, "upload_blob_with_retry", upload)
    monkeypatch.setenv("MAILBOX_ATTACHMENT_STREAMS", "1")
    graph = SimpleNamespace(list_message_attachments=list_message_attachments, batch=batch,
                            get_message_attachment_content=get_message_attachment_content)
    count, size = asyncio.run(_bw.BackupWorker._backup_message_attachments(
        SimpleNamespace(worker_id="t"), graph, SimpleNamespace(external_id="mbx", id="r"), SimpleNamespace(id="s"),
        SimpleNamespace(id="t"), "container", None, [{"id": f"m{i}"} for i in range(4)]))
    assert sorted(values) == [f"m{i}-big" for i in range(4)]
    assert sorted(a for b in batches for a in b) == sorted(f"m{i}-s{k}" for i in range(4) for k in (1, 2))
    assert max(map(len, batches)) <= 4 and count == 12


# ── A pause inside a folder resumes from the next page, not the folder's first ──────────────────

class _Pages:
    """A folder's delta walk: page n carries a nextLink "next-n", the last one the deltaLink."""
    GRAPH_URL = "https://graph.example/v1.0"

    def __init__(self, n=3, tomb_on=None, fail_url=None, fail_status=400):
        self.n, self.tomb_on, self.fail_url, self.fail_status, self.urls = n, tomb_on, fail_url, fail_status, []

    async def _iter_pages(self, url, params=None, headers=None):
        self.urls.append((url, params))
        if url == self.fail_url:
            import httpx
            raise httpx.HTTPStatusError(f"{self.fail_status}", request=httpx.Request("GET", "https://g"),
                                        response=httpx.Response(self.fail_status))
        start = int(url.rsplit("-", 1)[1]) if url.startswith("next-") else 0
        for i in range(start, self.n):
            page = {"value": [_msg(f"m{i}")]}
            if i == self.tomb_on:
                page["value"].append({"id": "gone", "@removed": {}})
            page["@odata.nextLink" if i < self.n - 1 else "@odata.deltaLink"] = (
                f"next-{i + 1}" if i < self.n - 1 else "cursor")
            yield page


def _drain(graph, saved=None, resume=None):
    events = []

    async def on_page(msgs):
        events.append(("page", [m["id"] for m in msgs]))

    async def on_cursor(link, *, fresh, restarted):
        events.append(("cursor", link, fresh, restarted))

    worker = _bw.BackupWorker.__new__(_bw.BackupWorker)
    worker.worker_id = "t"
    res = asyncio.run(worker._drain_tier1_folder_delta(
        graph, "u", "F", saved, on_page=on_page, on_cursor=on_cursor, resume=resume))
    return res, events


def test_each_next_page_is_reported_once_the_page_before_it_is_stored():
    """Shared inbox, tmv-a 2026-12-10: a restart 220k messages into one folder read all 220k again."""
    res, events = _drain(_Pages())
    assert events == [("page", ["m0"]), ("cursor", "next-1", True, False),
                      ("page", ["m1"]), ("cursor", "next-2", True, False), ("page", ["m2"])]
    assert res["ok"] and res["delta_token"] == "cursor"


def test_no_place_is_saved_once_the_walk_has_seen_a_deletion():
    """Deletions are applied at the end of the walk: a resume past one would carry the message forward."""
    _, events = _drain(_Pages(tomb_on=0))
    assert [e for e in events if e[0] == "cursor"] == []


def test_a_resumed_walk_starts_at_the_saved_next_page():
    graph = _Pages()
    res, events = _drain(graph, saved="saved-delta", resume={"next": "next-2", "rows": 2, "fresh": False})
    assert graph.urls == [("next-2", None)]
    assert events == [("page", ["m2"])] and res["ok"] and res["delta_token"] == "cursor"
    assert not res.get("restarted") and not res["evicted"]


def test_a_walk_resumed_after_an_eviction_is_still_a_fresh_read():
    res, events = _drain(_Pages(), saved="saved-delta", resume={"next": "next-1", "rows": 1, "fresh": True})
    assert res["evicted"] and ("cursor", "next-2", True, False) in events


def test_an_expired_next_page_reads_the_folder_from_its_start_again():
    graph = _Pages(fail_url="next-2")
    res, events = _drain(graph, resume={"next": "next-2", "rows": 2, "fresh": True})
    assert [u for u, _ in graph.urls] == ["next-2", f"{graph.GRAPH_URL}/users/u/mailFolders/F/messages/delta"]
    assert res["ok"] and res["restarted"] and ("cursor", "next-1", True, True) in events


def test_a_throttled_or_failing_next_page_keeps_the_saved_place_for_the_next_turn():
    graph = _Pages(fail_url="next-2", fail_status=503)
    res, events = _drain(graph, resume={"next": "next-2", "rows": 2, "fresh": True})
    assert [u for u, _ in graph.urls] == ["next-2"]
    assert not res["ok"] and not res.get("restarted") and events == []


def test_attachments_are_saved_while_later_messages_are_still_being_listed(monkeypatch):
    """tmv-a 2026-12-10: the shared inbox's attachment step started 5,644 message tasks at once; the
    $batch sender waited for a mailbox slot behind every listing, so nothing was saved for 15+ minutes
    (and a pause would have lost all of it). Messages now go through in a bounded window."""
    import base64
    events = []

    async def upsert(session, rows):
        events.extend(("save", r["external_id"].split("::")[0]) for r in rows)

    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", upsert)
    monkeypatch.setattr(_bw, "upload_blob_with_retry", lambda *a, **k: asyncio.sleep(0, {"success": True}))
    monkeypatch.setenv("MAILBOX_ATTACHMENT_STREAMS", "1")

    async def list_message_attachments(mailbox, msg_id):
        events.append(("list", msg_id))
        await asyncio.sleep(0.001)
        return [{"id": "a", "name": "a", "@odata.type": "#microsoft.graph.fileAttachment", "size": 10}]

    async def batch(requests):
        await asyncio.sleep(0.001)
        return {r.id: SimpleNamespace(status=200, body={"contentBytes": base64.b64encode(b"x").decode()})
                for r in requests}

    graph = SimpleNamespace(list_message_attachments=list_message_attachments, batch=batch)
    msgs = [{"id": f"m{i:03d}"} for i in range(200)]
    asyncio.run(_bw.BackupWorker._backup_message_attachments(
        SimpleNamespace(worker_id="t"), graph, SimpleNamespace(external_id="mbx", id="r"), SimpleNamespace(id="s"),
        SimpleNamespace(id="t"), "container", None, msgs))
    first_save = events.index(("save", "m000"))
    last_list = events.index(("list", "m199"))
    assert first_save < last_list, "no message was saved before every message had been listed"
    assert sum(1 for e in events if e[0] == "save") == 200


def test_a_message_whose_attachment_list_is_empty_is_skipped_not_requeued(monkeypatch):
    """Taylor Morrison 03, shared / room mailboxes: Graph answers a deleted message's attachment list with
    a 404 (read as no attachments), so the message got no row and every resumed turn queued it again.
    It is marked skipped instead; a message with attachments is not."""
    marked = {}

    async def mark(snapshot_id, label, skipped):
        marked.update(skipped)

    async def upsert(session, rows):
        pass

    @asynccontextmanager
    async def session_factory():
        yield SimpleNamespace()

    monkeypatch.setattr(_bw, "_mark_mail_attachments_skipped", mark)
    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", upsert)
    monkeypatch.setattr(_bw, "async_session_factory", session_factory)

    async def list_message_attachments(mailbox, msg_id):
        return [] if msg_id == "gone" else [
            {"id": "a", "name": "a", "@odata.type": "#microsoft.graph.itemAttachment", "size": 1}]

    async def attached_message(*args):
        return b"Subject: kept\r\n\r\nmessage"

    async def upload(*args, **kwargs):
        return {"success": True}

    monkeypatch.setattr(_bw, "upload_blob_with_retry", upload)
    graph = SimpleNamespace(list_message_attachments=list_message_attachments,
                            get_message_attachment_content=attached_message)
    count, _ = asyncio.run(_bw.BackupWorker._backup_message_attachments(
        SimpleNamespace(worker_id="t"), graph, SimpleNamespace(external_id="mbx", id="r"), SimpleNamespace(id="s"),
        SimpleNamespace(id="t"), "container", None, [{"id": "gone", "hasAttachments": True}, {"id": "kept"}]))
    assert count == 1
    assert marked == {"gone": "attachment_list_empty"}


# ── F-M4: Tier-1 attached e-mails / events are stored, not metadata only ──

def _tier1_attachments(monkeypatch, value, *, capture_failures=True, message=None, ids=("fwd",)):
    rows, uploads = [], {}

    async def upsert(session, batch):
        rows.extend(batch)

    async def upload(container, path, data, shard, max_retries=3):
        uploads[path] = data
        return {"success": True}

    @asynccontextmanager
    async def session_factory():
        yield SimpleNamespace()

    monkeypatch.setattr(_bw, "_bulk_upsert_snapshot_items", upsert)
    monkeypatch.setattr(_bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(_bw, "async_session_factory", session_factory)
    monkeypatch.setenv("MAILBOX_ATTACHMENT_STREAMS", "1")

    async def listing(mailbox, msg_id):
        return [{"id": aid, "name": "Fwd: hello", "@odata.type": "#microsoft.graph.itemAttachment", "size": 900}
                for aid in ids]

    async def batch(requests):
        return {}

    graph = SimpleNamespace(list_message_attachments=listing, get_message_attachment_content=value, batch=batch)
    w = SimpleNamespace(worker_id="tier1-test")
    failed = set()
    asyncio.run(_bw.BackupWorker._backup_message_attachments(
        w, graph, SimpleNamespace(external_id="mbx", id="r", display_name="Room"),
        SimpleNamespace(id="s", created_at=datetime(2026, 12, 14, 4, 5, 6)), SimpleNamespace(id="t"),
        "email", None, [message or {"id": "m1"}],
        failed_out=failed if capture_failures else None))
    return w, rows, uploads, failed


def test_tier1_attached_email_is_stored_as_mime(monkeypatch):
    mime = b"From: a@example.com\r\nSubject: hello\r\n\r\ninner"

    async def value(mailbox, msg_id, att_id):
        return mime

    _, rows, uploads, failed = _tier1_attachments(monkeypatch, value)
    assert failed == set()
    assert len(rows) == 1
    assert rows[0]["blob_path"]
    assert uploads[rows[0]["blob_path"]] == mime
    assert rows[0]["name"] == "Fwd: hello.eml"
    assert rows[0]["extra_data"]["content_type"] == "message/rfc822"
    assert rows[0]["extra_data"]["attachment_kind"] == "#microsoft.graph.fileAttachment"


def test_retry_reuses_the_snapshot_path_without_overwriting_changed_content(monkeypatch):
    async def value(*args):
        return content

    content = b"original"
    _, first, _, _ = _tier1_attachments(monkeypatch, value)
    _, retry, _, _ = _tier1_attachments(monkeypatch, value)
    content = b"replacement"
    _, changed, _, _ = _tier1_attachments(monkeypatch, value)
    assert first[0]["blob_path"] == retry[0]["blob_path"]
    assert first[0]["blob_path"] != changed[0]["blob_path"]
    assert first[0]["blob_path"] == f"t/r/s/20261214T040506/att_{first[0]['content_hash'][:40]}"


def test_tier1_attached_email_read_failure_fails_the_message(monkeypatch):
    async def value(mailbox, msg_id, att_id):
        raise RuntimeError("unavailable")

    _, rows, _, failed = _tier1_attachments(monkeypatch, value)
    assert failed == {"m1"}
    assert rows == []


def test_parallel_mailbox_cannot_ignore_a_failed_attachment(monkeypatch):
    async def value(*args):
        raise RuntimeError("unavailable")

    with pytest.raises(_bw.EnumerationFailed):
        _tier1_attachments(monkeypatch, value, capture_failures=False)


def test_omitted_known_attachment_reaches_the_caller(monkeypatch):
    async def value(*args):
        pytest.fail("a mismatched list must stop before reads")

    msg = {"id": "m1", "_tmvAttachmentHint": {"ids": ["different"], "minimum": 1}}
    _, rows, _, failed = _tier1_attachments(monkeypatch, value, message=msg)
    assert rows == []
    assert failed == {"m1"}
    with pytest.raises(_bw.EnumerationFailed):
        _tier1_attachments(monkeypatch, value, capture_failures=False, message=msg)


def test_partial_siblings_cannot_mark_a_parent_complete_on_resume(monkeypatch):
    async def value(mailbox, msg_id, att_id):
        if att_id == "missing":
            raise RuntimeError("unavailable")
        return b"Subject: first sibling\r\n\r\nmessage"

    _, rows, _, failed = _tier1_attachments(monkeypatch, value, ids=("first", "missing"))
    assert failed == {"m1"}
    assert rows == []


def test_provider_pause_is_not_converted_to_an_attachment_failure():
    from shared.provider_admission import ProviderDeferred
    from shared.provider_runtime import ProviderBudgetExhausted

    for reason in (ProviderDeferred(None, 2, stage="provider_batch_throttle"),
                   ProviderBudgetExhausted("time budget")):
        failed = set()
        with pytest.raises(type(reason)) as caught:
            _bw._settle_mail_attachment_results([{"id": "m"}], [reason], failed)
        assert caught.value is reason
        assert not failed


def test_failed_skip_marker_commit_is_not_acknowledged(monkeypatch, capsys):
    from shared import mail_turn_resume

    async def stage(session, snapshot_id, skipped):
        return {"cid_not_in_mime": 1}

    async def fail():
        raise RuntimeError("private database detail")

    @asynccontextmanager
    async def factory():
        yield SimpleNamespace(commit=fail)

    monkeypatch.setattr(_bw, "async_session_factory", factory)
    monkeypatch.setattr(mail_turn_resume, "skip_message_attachments", stage)
    with pytest.raises(_bw.EnumerationFailed, match="attachment.*receipt"):
        asyncio.run(_bw._mark_mail_attachments_skipped("s", "mailbox", {"m": "cid_not_in_mime"}))
    assert "private database detail" not in capsys.readouterr().out


def test_missing_mail_confirmation_cannot_hide_a_known_file():
    from shared.mail_raw import require_attachment_list
    with pytest.raises(ValueError):
        require_attachment_list({"hasAttachments": True, "_tmvAttachmentHint": {"ids": ["a"], "minimum": 1}},
                                [], ValueError)
