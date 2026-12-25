"""Channel incrementals missed replies added under OLD roots: the saved deltaLink returns changed root
messages only. Graph's channel delta also takes ``$filter=lastModifiedDateTime gt X``, which returns every
REPLY CHAIN (root plus replies) created or changed after X (chatmessage-delta docs; probed live 2026-12-07:
200, "TMV Big Thread" 877 roots since 2020, 0 since the last run). Incrementals now ask for the chains changed
since the last run and re-read only those roots' replies, so the cost follows activity, not history."""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
_spec = importlib.util.spec_from_file_location("bw_channel_incr", _REPO_ROOT / "workers" / "backup-worker" / "main.py")
_bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_channel_incr"] = _bw
try:
    _spec.loader.exec_module(_bw)
except Exception as exc:  # pragma: no cover
    pytest.skip(f"backup-worker module failed to import: {exc}", allow_module_level=True)

from shared.graph_client import GraphClient  # noqa: E402

BASE = "https://graph.microsoft.com/v1.0/teams/t/channels/c/messages/delta"


def _client(calls, pages):
    g = GraphClient.__new__(GraphClient)
    g.GRAPH_URL = "https://graph.microsoft.com/v1.0"

    async def get(url, params=None, **kw):
        calls.append((url, params))
        page = pages.pop(0)
        if isinstance(page, Exception):
            raise page
        return page
    g._get = get
    return g


def test_incremental_asks_for_reply_chains_changed_since_the_last_run():
    calls = []
    g = _client(calls, [{"value": [{"id": "r1"}], "@odata.nextLink": "next"},
                        {"value": [{"id": "r2"}], "@odata.deltaLink": "dl"}])
    out = asyncio.run(g.get_channel_messages("t", "c", delta_token="old-dl", modified_since="2026-12-06T12:00:00Z"))
    assert calls == [(BASE, {"$top": "50", "$filter": "lastModifiedDateTime gt 2026-12-06T12:00:00Z"}),
                     ("next", None)]
    assert [m["id"] for m in out["value"]] == ["r1", "r2"] and out["@odata.deltaLink"] == "dl"


def test_a_refused_filter_falls_back_to_the_saved_token():
    calls = []
    req = httpx.Request("GET", BASE)
    g = _client(calls, [httpx.HTTPStatusError("400", request=req, response=httpx.Response(400, request=req)),
                        {"value": [], "@odata.deltaLink": "dl"}])
    asyncio.run(g.get_channel_messages("t", "c", delta_token="old-dl", modified_since="2026-12-06T12:00:00Z"))
    assert calls[1] == ("old-dl", None)


def _key(row):
    return row.snapshot_id, row.external_id, row.item_type


def _fake_insert(rows):
    """_insert_snapshot_items without Postgres: ON CONFLICT DO NOTHING on the unique key."""
    async def insert(session, new):
        for row in map(lambda r: SimpleNamespace(**r), new):
            if _key(row) not in {_key(r) for r in rows}:
                rows.append(row)
        return len(new)
    return insert


class _Sess:
    def __init__(self, stored, rows):
        self.stored, self.rows = stored, rows

    async def __aenter__(self):
        return self

    async def __aexit__(self, *e):
        return False

    def add_all(self, rows):
        # Models uq_snapshot_items_snap_ext_type: a plain INSERT of a stored row fails.
        if {_key(r) for r in rows} & {_key(r) for r in self.rows}:
            from sqlalchemy.exc import IntegrityError
            raise IntegrityError("INSERT", None, Exception("uq_snapshot_items_snap_ext_type"))
        self.rows.extend(rows)

    async def commit(self):
        pass

    async def get(self, model, rid, **kwargs):
        return self.stored

    async def scalar(self, *args):
        return True         # the run is not cancelled: it may move its cursor


def test_drain_rereads_replies_of_changed_chains_only_and_advances_the_watermark(monkeypatch):
    last_backup = datetime(2026, 12, 6, 10, 0, 0)
    saved = {"channel_delta_tokens": {"c1": "dl-c1", "c2": "dl-c2"},
             "channel_modified_since": {"c1": "2026-12-06T09:50:00Z"},
             "channel_history_listed": {"c1": True, "c2": True}}
    stored, rows, seen, batched = SimpleNamespace(extra_data={**saved}), [], {}, []

    class _Graph:
        async def get_channel_messages(self, team_id, ch_id, delta_token=None, modified_since=None):
            seen[ch_id] = (delta_token, modified_since)
            # c1: an OLD root whose chain gained a reply since the last run.
            return {"value": [{"id": f"{ch_id}-old-root"}] if ch_id == "c1" else [], "@odata.deltaLink": f"new-{ch_id}"}

        async def batch(self, requests):
            batched.extend(r.url for r in requests)
            return {r.id: SimpleNamespace(status=200, body={"value": [{"id": "old-reply"}, {"id": "new-reply"}]})
                    for r in requests}

    async def upload(*a, **k):
        return {"success": True}

    monkeypatch.setattr(_bw, "async_session_factory", lambda: _Sess(stored, rows))
    monkeypatch.setattr(_bw, "_insert_snapshot_items", _fake_insert(rows))
    monkeypatch.setattr(_bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(_bw.azure_storage_manager, "get_shard_for_resource", lambda *a: None)
    monkeypatch.setattr(_bw.azure_storage_manager, "get_container_name", lambda *a: "c")
    monkeypatch.setattr(_bw.azure_storage_manager, "build_blob_path", lambda *a: "/".join(map(str, a)))
    resource = SimpleNamespace(id=uuid.uuid4(), display_name="Team", extra_data=saved, last_backup_at=last_backup)
    started = datetime.now(timezone.utc)
    items, size, failed = asyncio.run(_bw.drain_team_channels(
        "w", resource, SimpleNamespace(id=uuid.uuid4()), SimpleNamespace(id=uuid.uuid4(), backend_id=None),
        _Graph(), "team", [{"id": "c1", "displayName": "A"}, {"id": "c2", "displayName": "B"}]))
    assert seen["c1"] == ("dl-c1", "2026-12-06T09:50:00Z")
    # Upgrade: a channel saved before watermarks existed resumes a day before the last backup.
    assert seen["c2"] == ("dl-c2", "2026-12-05T10:00:00Z")
    assert batched == ["/teams/team/channels/c1/messages/c1-old-root/replies"]
    assert {r.external_id for r in rows} == {"c1-old-root", "old-reply", "new-reply"} and items == 3 and not failed
    marks = stored.extra_data["channel_modified_since"]
    for ch in ("c1", "c2"):
        mark = datetime.strptime(marks[ch], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        assert started - timedelta(minutes=11) <= mark <= started
    assert stored.extra_data["channel_delta_tokens"] == {"c1": "new-c1", "c2": "new-c2"}


def test_both_channel_handlers_use_the_one_drain():
    src = (_REPO_ROOT / "workers" / "backup-worker" / "main.py").read_text()
    assert src.count("await drain_team_channels(") == 2
    assert src.count("await fetch_channel_replies(") == 1


def _env(monkeypatch, stored, rows, fail_upload=lambda path: False):
    async def upload(container, path, body, shard, *a, **k):
        return {"success": not fail_upload(path)}
    monkeypatch.setattr(_bw, "async_session_factory", lambda: _Sess(stored, rows))
    monkeypatch.setattr(_bw, "_insert_snapshot_items", _fake_insert(rows))
    monkeypatch.setattr(_bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(_bw.azure_storage_manager, "get_shard_for_resource", lambda *a: None)
    monkeypatch.setattr(_bw.azure_storage_manager, "get_container_name", lambda *a: "c")
    monkeypatch.setattr(_bw.azure_storage_manager, "build_blob_path", lambda *a: "/".join(map(str, a)))

    async def roots_done(snapshot_id, ch_id):
        return {r.external_id for r in rows if r.snapshot_id == snapshot_id and r.item_type == "TEAMS_MESSAGE"
                and (r.extra_data or {}).get("channelId") == ch_id}
    monkeypatch.setattr(_bw, "_channel_roots_done", roots_done, raising=False)


class _FailingGraph:
    """Channel A raises on read; channel B reads but one message's upload fails; C is fine."""

    async def get_channel_messages(self, team_id, ch_id, delta_token=None, modified_since=None):
        if ch_id == "a":
            raise RuntimeError("Graph 503 after retries")
        return {"value": [{"id": f"{ch_id}-1"}, {"id": f"{ch_id}-2"}], "@odata.deltaLink": f"new-{ch_id}"}

    async def batch(self, requests):
        return {r.id: SimpleNamespace(status=200, body={"value": []}) for r in requests}

    async def list_channel_messages(self, team_id, ch_id):
        return await self.get_channel_messages(team_id, ch_id)


def test_a_failed_channel_is_reported_and_keeps_its_cursor(monkeypatch):
    stored, rows = SimpleNamespace(extra_data={}), []
    _env(monkeypatch, stored, rows, fail_upload=lambda path: path.endswith("_msg_b-2"))
    resource = SimpleNamespace(id=uuid.uuid4(), display_name="Team", extra_data={})
    items, size, failed = asyncio.run(_bw.drain_team_channels(
        "w", resource, SimpleNamespace(id=uuid.uuid4()), SimpleNamespace(id=uuid.uuid4(), backend_id=None),
        _FailingGraph(), "team", [{"id": ch, "displayName": ch.upper()} for ch in "abc"]))
    assert failed == ["A", "B"]
    assert set(stored.extra_data["channel_delta_tokens"]) == {"c"}
    assert set(stored.extra_data["channel_modified_since"]) == {"c"}


def test_requested_full_lists_old_roots_and_keeps_the_previous_cursor_for_an_incomplete_channel(monkeypatch):
    old_since = "2026-01-02T12:00:00Z"
    saved = {
        "channel_delta_tokens": {"a": "old-a", "b": "old-b", "other": "keep"},
        "channel_modified_since": {"a": old_since, "b": old_since, "other": old_since},
    }
    stored, rows, calls, failed = SimpleNamespace(extra_data=saved), [], [], []
    _env(monkeypatch, stored, rows)

    class Graph:
        async def get_teams_channels(self, team_id):
            return {"value": [{"id": ch, "displayName": ch.upper()} for ch in ("a", "b", "other")]}

        async def list_channel_messages(self, team_id, ch_id):
            calls.append(("full", ch_id))
            return {"value": [{"id": ch_id + "-old-root"}]}

        async def get_channel_messages(self, team_id, ch_id, delta_token=None, modified_since=None):
            calls.append(("delta", ch_id))
            return {"value": [], "@odata.deltaLink": "next-" + ch_id}

        async def batch(self, requests):
            return {r.id: SimpleNamespace(status=403 if r.id.startswith("b") else 200, body={"value": []})
                    for r in requests}

        async def get_channel_messages_replies(self, team_id, ch_id, root):
            request = httpx.Request("GET", BASE)
            raise httpx.HTTPStatusError("403", request=request, response=httpx.Response(403, request=request))

    async def stamp(snapshot, channels):
        failed.extend(channels)

    worker = SimpleNamespace(worker_id="w", _stamp_channels_failed=stamp)
    resource = SimpleNamespace(id=uuid.uuid4(), display_name="Team", external_id="team",
                               type=SimpleNamespace(value="TEAMS_CHANNEL"), extra_data=saved)
    asyncio.run(_bw.BackupWorker._backup_teams_resource(
        worker, resource, SimpleNamespace(id=uuid.uuid4()), SimpleNamespace(id=uuid.uuid4(), backend_id=None),
        Graph(), uuid.uuid4(), message={"type": "FULL", "partitionFilter": {"channelIds": ["a", "b"]}}))

    assert calls == [("full", "a"), ("full", "b")]
    assert {r.external_id for r in rows} == {"a-old-root", "b-old-root"}
    assert len(failed) == 1 and failed[0].startswith("B")
    assert stored.extra_data["channel_delta_tokens"] == {"b": "old-b", "other": "keep"}
    assert stored.extra_data["channel_modified_since"]["a"] != old_since
    assert all(stored.extra_data["channel_modified_since"][ch] == old_since for ch in ("b", "other"))
    assert stored.extra_data["channel_reply_retry"] == {"b": {"b-old-root": 1}}


def test_a_resumed_full_turn_skips_channels_it_stored_and_settles_complete(monkeypatch):
    """Real tenant (snapshot 4069bf13): a FULL run stored General, then TMV Big Thread hit provider_throttle.
    Every resumed turn of the same snapshot re-listed General and re-inserted its rows (UniqueViolation
    uq_snapshot_items_snap_ext_type), so General was named failed and the snapshot settled PARTIAL though
    its data was complete. A resumed turn now reads a stored channel from its new watermark only, and a
    row it already stored is skipped, not a failure."""
    from shared.provider_runtime import ProviderTurnDeferred

    stored, rows, calls, stamped = SimpleNamespace(extra_data={}), [], [], []
    _env(monkeypatch, stored, rows)
    throttled = [True]

    class Graph:
        async def get_teams_channels(self, team_id):
            return {"value": [{"id": "a", "displayName": "General"}, {"id": "b", "displayName": "Big Thread"}]}

        async def list_channel_messages(self, team_id, ch_id):
            calls.append(("full", ch_id))
            if ch_id == "b" and throttled[0]:
                raise ProviderTurnDeferred(SimpleNamespace(next_eligible_at=None))
            return {"value": [{"id": f"{ch_id}-root"}]}

        async def get_channel_messages(self, team_id, ch_id, delta_token=None, modified_since=None):
            calls.append(("since", ch_id))
            return {"value": [{"id": f"{ch_id}-root"}]}  # still inside the watermark slack

        async def batch(self, requests):
            return {r.id: SimpleNamespace(status=200, body={"value": []}) for r in requests}

    async def stamp(snapshot, channels):
        stamped.extend(channels)

    worker = SimpleNamespace(worker_id="w", _stamp_channels_failed=stamp)
    resource = SimpleNamespace(id=uuid.uuid4(), display_name="Team", external_id="team",
                               type=SimpleNamespace(value="TEAMS_CHANNEL"), extra_data={})
    snapshot = SimpleNamespace(id=uuid.uuid4(), backend_id=None,
                               started_at=datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=1))

    def turn():
        asyncio.run(_bw.BackupWorker._backup_teams_resource(
            worker, resource, SimpleNamespace(id=uuid.uuid4()), snapshot, Graph(), uuid.uuid4(),
            message={"type": "FULL", "partitionFilter": {"channelIds": ["a", "b"]}}))

    with pytest.raises(ProviderTurnDeferred):
        turn()
    resource.extra_data, throttled[0] = stored.extra_data, False
    calls.clear()
    turn()
    assert sorted(calls) == [("full", "b"), ("since", "a")]
    assert stamped == []
    assert sorted(r.external_id for r in rows) == ["a-root", "b-root"]


def test_a_resumed_group_turn_keeps_its_channel_rows(monkeypatch):
    """The M365_GROUP path writes a TEAMS_CHANNEL_INFO row per channel up front; a resumed turn of the
    same snapshot wrote them again and the UniqueViolation dropped the group's whole channel backup."""
    stored, rows = SimpleNamespace(extra_data={}), []
    _env(monkeypatch, stored, rows)

    class Graph(_FailingGraph):
        async def get_teams_channels(self, team_id):
            return {"value": [{"id": "c", "displayName": "General"}]}

    worker = SimpleNamespace(worker_id="w", _stamp_channels_failed=None)
    snapshot = SimpleNamespace(id=uuid.uuid4(), backend_id=None, extra_data={})
    for _ in range(2):
        asyncio.run(_bw.BackupWorker._backup_team_channels(
            worker, SimpleNamespace(id=uuid.uuid4(), display_name="G", extra_data=dict(stored.extra_data)),
            SimpleNamespace(id=uuid.uuid4()), snapshot, Graph(), "team"))
    assert sorted((r.external_id, r.item_type) for r in rows) == [
        ("c", "TEAMS_CHANNEL_INFO"), ("c-1", "TEAMS_MESSAGE"), ("c-2", "TEAMS_MESSAGE")]


async def test_full_channel_partition_keeps_the_requested_mode_after_claim(monkeypatch):
    snapshot, resource, tenant = (SimpleNamespace(id=uuid.uuid4()) for _ in range(3))
    snapshot.extra_data = {}
    resource.display_name = "Team"
    persisted, published, drained = {}, [], []

    class Session(_Sess):
        def add(self, row):
            persisted[str(row.id)] = {key: getattr(row, key) for key in (
                "job_id", "snapshot_id", "tenant_id", "resource_id", "partition_type",
                "partition_index", "payload", "shard_unit_count",
            )}

    async def publish(queue, message, **kwargs):
        published.append(message)

    async def claim(partition_id, worker_id):
        return persisted[str(partition_id)]

    async def no_op(*args, **kwargs):
        pass

    async def drain(client, resource, snapshot, tenant, message):
        drained.append((message["type"], message["partitionFilter"]["channelIds"]))
        return {"item_count": 0, "bytes_added": 0}

    worker = SimpleNamespace(worker_id="w", _bin_pack_groups_channels=lambda channels, _: [["a"], ["b"]],
                             _claim_partition=claim, _emit_partition_audit=no_op, get_graph_client=no_op,
                             _mark_partition_terminal=no_op, _finalize_partitioned_snapshot=no_op,
                             backup_teams_single=drain)
    worker._partition_family = AsyncMock(return_value=(0, None))
    worker._acquire_tenant_slot = lambda *args: asyncio.sleep(0, asyncio.Semaphore(1))
    worker.get_graph_client = lambda *args, **kwargs: asyncio.sleep(0, object())
    monkeypatch.setattr(_bw, "_is_job_cancelled", no_op)
    monkeypatch.setattr(_bw, "async_session_factory", lambda: Session(snapshot, []))
    monkeypatch.setattr(_bw.message_bus, "publish", publish)

    await _bw.BackupWorker._fanout_groups_partitions(
        worker, snapshot=snapshot, resource=resource, tenant=tenant, channels=[{"id": "a"}, {"id": "b"}],
        team_id="team", job_id=uuid.uuid4(), force_full=True,
    )
    for message in published:
        await _bw.BackupWorker._process_groups_partition_message(worker, message)
    assert drained == [("FULL", ["a"]), ("FULL", ["b"])]


def test_group_channels_with_a_failed_channel_settle_partial_naming_it(monkeypatch):
    stored, rows, stamped = SimpleNamespace(extra_data={}), [], []
    _env(monkeypatch, stored, rows)

    class _Graph(_FailingGraph):
        async def get_teams_channels(self, team_id):
            return {"value": [{"id": "a", "displayName": "Design"}, {"id": "c", "displayName": "General"}]}

    async def stamp(snapshot_id, reason):
        stamped.append(reason)
        return True
    worker = SimpleNamespace(worker_id="w", _stamp_snapshot_degraded=stamp)
    worker._stamp_channels_failed = _bw.BackupWorker._stamp_channels_failed.__get__(worker)
    snapshot = SimpleNamespace(id=uuid.uuid4(), backend_id=None, extra_data={})
    resource = SimpleNamespace(id=uuid.uuid4(), display_name="Team", extra_data={})
    asyncio.run(_bw.BackupWorker._backup_team_channels(
        worker, resource, SimpleNamespace(id=uuid.uuid4()), snapshot, _Graph(), "team"))
    assert len(stamped) == 1 and "Design" in stamped[0] and "General" not in stamped[0]
    assert snapshot.extra_data["degraded_reason"] == stamped[0]


def test_both_channel_handlers_report_failed_channels():
    src = (_REPO_ROOT / "workers" / "backup-worker" / "main.py").read_text()
    assert src.count("await self._stamp_channels_failed(snapshot, ch_failed)") == 2


def test_channel_inline_images_are_captured_once_with_a_readable_route(monkeypatch):
    """First real tenant: "TMV Big Thread" had 442 inline images stored only as hostedContents URLs in
    the message JSON. Their bytes are now captured as CHAT_HOSTED_CONTENT rows (the chat row shape),
    stored once per content (tenant dedup) and fetched from Graph URLs we build, never the HTML's."""
    stored, rows, fetched, dedup = SimpleNamespace(extra_data={}), [], [], []
    _env(monkeypatch, stored, rows)
    channel_id = "19:" + "a" * 32 + "@thread.tacv2"
    root_id, reply_id = "1796600000000", "1796600060000"
    hosted_id = "d2Vi" * 53
    g = f"https://graph.microsoft.com/v1.0/teams/team/channels/{channel_id}/messages"
    root_url = f"{g}/{root_id}/hostedContents/aGM9/$value"
    reply_url = f"{g}/{root_id}/replies/{reply_id}/hostedContents/{hosted_id}/$value"
    root = {"id": root_id, "body": {"contentType": "html", "content":
            f'<img src="{root_url}"><img src="{root_url}">'}}
    reply = {"id": reply_id, "replyToId": root_id, "body": {"contentType": "html", "content":
             f'<img src="https://invalid.example/hostedContents/{hosted_id}/$value">'}}

    class _Graph:
        async def list_channel_messages(self, team_id, ch_id):
            return {"value": [root]}

        async def batch(self, requests):
            return {r.id: SimpleNamespace(status=200, body={"value": [reply]}) for r in requests}

        async def get_hosted_content(self, chat_id, message_id, hc_id, *, url=None):
            fetched.append(url)

            async def chunks():
                yield b"png-" + hc_id.encode()
            return chunks(), "image/png", 7

    import shared.azure_storage as storage

    async def put_dedup(tenant_id, content_hash, container, path, content, shard, **kw):
        dedup.append((content_hash, path))
        if len(path.rsplit("/", 1)[-1].encode()) > 255:
            return {"success": False, "error": "simulated filer filename limit"}
        return {"success": True, "blob_path": path}
    monkeypatch.setattr(storage, "upload_blob_with_dedup", put_dedup)
    backend = uuid.uuid4()
    resource = SimpleNamespace(id=uuid.uuid4(), display_name="Team", extra_data={})
    items, size, failed = asyncio.run(_bw.drain_team_channels(
        "w", resource, SimpleNamespace(id=uuid.uuid4()), SimpleNamespace(id=uuid.uuid4(), backend_id=backend),
        _Graph(), "team", [{"id": channel_id, "displayName": "General"}]))
    assert not failed
    assert fetched == [root_url, reply_url]
    assert items == 4
    hosted = {r.external_id: r for r in rows if r.item_type == "CHAT_HOSTED_CONTENT"}
    assert set(hosted) == {f"{root_id}:aGM9", f"{reply_id}:{hosted_id}"} and len(dedup) == 2
    h = hosted[f"{reply_id}:{hosted_id}"]
    assert h.parent_external_id == reply_id and h.blob_path and h.backend_id == backend
    assert h.content_checksum == h.content_hash and h.content_size == len(b"png-" + hosted_id.encode())
    assert h.extra_data["chat_id"] == channel_id and h.extra_data["container"] == "c"
    assert h.extra_data["source_resource_id"] == str(resource.id) and h.extra_data["content_type"] == "image/png"


def test_list_channel_messages_reads_every_root_page():
    calls = []
    g = _client(calls, [{"value": [{"id": "r1"}], "@odata.nextLink": "next"}, {"value": [{"id": "r2"}]}])
    out = asyncio.run(g.list_channel_messages("t", "c"))
    assert calls == [("https://graph.microsoft.com/v1.0/teams/t/channels/c/messages", {"$top": "50"}), ("next", None)]
    assert [m["id"] for m in out["value"]] == ["r1", "r2"]


def test_first_backup_lists_all_history_then_incrementals_use_the_filtered_delta(monkeypatch):
    """Channel delta only reaches ~8 months back, so a channel's FIRST backup lists every root
    (GET .../messages, all history); its watermark then makes later runs filtered-delta cheap."""
    stored, rows, calls = SimpleNamespace(extra_data={}), [], []

    class _Graph:
        async def list_channel_messages(self, team_id, ch_id):
            calls.append(("list", ch_id))
            return {"value": [{"id": "old-root", "createdDateTime": "2019-03-01T00:00:00Z"}, {"id": "new-root"}]}

        async def get_channel_messages(self, team_id, ch_id, delta_token=None, modified_since=None):
            calls.append(("delta", ch_id, delta_token, modified_since))
            return {"value": [], "@odata.deltaLink": "dl"}

        async def batch(self, requests):
            return {r.id: SimpleNamespace(status=200, body={"value": []}) for r in requests}

    _env(monkeypatch, stored, rows)
    run = lambda extra: asyncio.run(_bw.drain_team_channels(
        "w", SimpleNamespace(id=uuid.uuid4(), display_name="Team", extra_data=extra),
        SimpleNamespace(id=uuid.uuid4()), SimpleNamespace(id=uuid.uuid4(), backend_id=None),
        _Graph(), "team", [{"id": "c1", "displayName": "General"}]))
    items, size, failed = run({})
    assert calls == [("list", "c1")] and items == 2 and not failed
    assert stored.extra_data["channel_history_listed"] == {"c1": True}
    mark = stored.extra_data["channel_modified_since"]["c1"]
    calls.clear()
    run(dict(stored.extra_data))
    assert calls == [("delta", "c1", None, mark)]
    assert stored.extra_data["channel_delta_tokens"] == {"c1": "dl"}


def test_an_upgraded_channel_lists_its_history_once_then_follows_activity(monkeypatch):
    """94a3b99/5b00dad baselined channels through /messages/delta (~8 months back) and left only a token.
    Such a channel takes the all-history listing once; the marker then keeps later runs on the delta."""
    saved = {"channel_delta_tokens": {"c1": "old-dl"}}
    stored, rows, calls = SimpleNamespace(extra_data=dict(saved)), [], []

    class _Graph:
        async def list_channel_messages(self, team_id, ch_id):
            calls.append("list")
            return {"value": [{"id": "2019-root"}]}

        async def get_channel_messages(self, team_id, ch_id, delta_token=None, modified_since=None):
            calls.append(("delta", delta_token))
            return {"value": [], "@odata.deltaLink": "dl2"}

        async def batch(self, requests):
            return {r.id: SimpleNamespace(status=200, body={"value": [{"id": "old-reply"}]}) for r in requests}

    _env(monkeypatch, stored, rows)
    for _ in range(3):
        res = SimpleNamespace(id=uuid.uuid4(), display_name="Team", extra_data=dict(stored.extra_data),
                              last_backup_at=datetime(2026, 12, 6))
        _, _, failed = asyncio.run(_bw.drain_team_channels(
            "w", res, SimpleNamespace(id=uuid.uuid4()), SimpleNamespace(id=uuid.uuid4(), backend_id=None),
            _Graph(), "team", [{"id": "c1", "displayName": "General"}]))
        assert not failed
    assert calls == ["list", ("delta", "old-dl"), ("delta", "dl2")]
    assert {r.external_id for r in rows} >= {"2019-root", "old-reply"}
    assert stored.extra_data["channel_history_listed"] == {"c1": True}


def test_a_history_listing_with_reply_errors_is_retried_next_run(monkeypatch):
    stored, rows = SimpleNamespace(extra_data={"channel_delta_tokens": {"c1": "old-dl"}}), []
    _env(monkeypatch, stored, rows)
    state = {"ok": False}
    graph, batched = _flaky_reply_graph(lambda: state["ok"], failure_status=503)
    _drain(graph, dict(stored.extra_data))
    assert not stored.extra_data.get("channel_history_listed")
    state["ok"] = True
    batched.clear()
    _, _, failed = _drain(graph, dict(stored.extra_data))
    assert not failed and sorted(batched[0]) == ["bad", "good"]   # listed again: both roots
    assert stored.extra_data["channel_history_listed"] == {"c1": True}


def test_a_permanently_unreadable_root_does_not_relist_the_channel_forever(monkeypatch):
    stored, rows = SimpleNamespace(extra_data={"channel_delta_tokens": {"c1": "old-dl"}}), []
    _env(monkeypatch, stored, rows)
    graph, batched = _flaky_reply_graph(failure_status=403)
    for _ in range(4):
        _drain(graph, dict(stored.extra_data))
    # Listed while the root was pending (3 runs), then recorded inaccessible and the delta took over.
    assert [sorted(b) for b in batched] == [["bad", "good"]] * 3
    assert stored.extra_data["channel_history_listed"] == {"c1": True}
    assert "bad" in stored.extra_data["channel_reply_inaccessible"]["c1"]


def _flaky_reply_graph(readable_bad=lambda: False, failure_status=403):
    req = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
    batched = []

    class _Graph:
        async def list_channel_messages(self, team_id, ch_id):
            return {"value": [{"id": "good"}, {"id": "bad"}]}

        async def get_channel_messages(self, team_id, ch_id, delta_token=None, modified_since=None):
            return {"value": [], "@odata.deltaLink": "dl"}   # quiet incremental

        async def batch(self, requests):
            batched.append([r.id for r in requests])
            ok = lambda mid: mid != "bad" or readable_bad()
            return {r.id: SimpleNamespace(status=200 if ok(r.id) else failure_status,
                                          body={"value": [{"id": f"{r.id}-reply"}]} if ok(r.id) else {})
                    for r in requests}

        async def get_channel_messages_replies(self, team_id, ch_id, mid):
            raise httpx.HTTPStatusError(str(failure_status), request=req,
                                        response=httpx.Response(failure_status, request=req))
    return _Graph(), batched


def _drain(graph, extra, **more):
    return asyncio.run(_bw.drain_team_channels(
        "w", SimpleNamespace(id=uuid.uuid4(), display_name="Team", extra_data=extra),
        SimpleNamespace(id=uuid.uuid4()), SimpleNamespace(id=uuid.uuid4(), backend_id=None),
        graph, "team", [{"id": "c1", "displayName": "General"}], **more))


def test_an_unreadable_reply_chain_is_retried_then_recorded_inaccessible(monkeypatch):
    """A root whose replies stay unreadable is kept for the next run (channel PARTIAL naming it) even when
    the next delta does not return it; after 3 runs in a row it is recorded inaccessible with a reason."""
    stored, rows = SimpleNamespace(extra_data={"channel_history_listed": {"c1": True}}), []
    _env(monkeypatch, stored, rows)
    graph, batched = _flaky_reply_graph()
    items, size, failed = _drain(graph, dict(stored.extra_data))
    assert {r.external_id for r in rows} == {"good", "bad", "good-reply"}
    assert len(failed) == 1 and "General" in failed[0] and "1 thread" in failed[0]
    assert stored.extra_data["channel_reply_retry"] == {"c1": {"bad": 1}}
    assert "c1" in stored.extra_data["channel_modified_since"]   # the rest of the channel moved on
    rows.clear(); batched.clear()
    items, size, failed = _drain(graph, dict(stored.extra_data))
    assert batched == [["bad"]] and rows == [] and len(failed) == 1
    assert stored.extra_data["channel_reply_retry"] == {"c1": {"bad": 2}}
    items, size, failed = _drain(graph, dict(stored.extra_data))
    assert failed == [] and not stored.extra_data["channel_reply_retry"]
    why = stored.extra_data["channel_reply_inaccessible"]["c1"]["bad"]
    assert "403" in why and "3 runs" in why


def test_a_reply_chain_readable_on_retry_is_stored_and_forgotten(monkeypatch):
    stored, rows = SimpleNamespace(extra_data={"channel_history_listed": {"c1": True}}), []
    _env(monkeypatch, stored, rows)
    state = {"ok": False}
    graph, batched = _flaky_reply_graph(lambda: state["ok"])
    _drain(graph, dict(stored.extra_data))
    rows.clear(); state["ok"] = True
    items, size, failed = _drain(graph, dict(stored.extra_data))
    assert [(r.external_id, r.item_type) for r in rows] == [("bad-reply", "TEAMS_MESSAGE_REPLY")]
    assert not failed and not stored.extra_data["channel_reply_retry"]


async def test_concurrent_channel_shards_preserve_each_others_cursors(monkeypatch):
    from copy import deepcopy

    saved = {"channel_delta_tokens": {"a": "old-a", "b": "old-b"}, "channel_history_listed": {"a": True, "b": True}}
    stored = SimpleNamespace(extra_data=deepcopy(saved))
    _env(monkeypatch, stored, [])
    lock = asyncio.Lock()
    both_read = asyncio.Event()
    read_count = 0

    class CursorSession(_Sess):
        def __init__(self):
            super().__init__(stored, [])
            self.locked = False

        async def get(self, model, rid, *, with_for_update=False, populate_existing=False):
            nonlocal read_count
            if with_for_update:
                await lock.acquire()
                self.locked = True
            self.row = SimpleNamespace(extra_data=deepcopy(stored.extra_data))
            if not self.locked:
                read_count += 1
                if read_count == 2:
                    both_read.set()
                await both_read.wait()
            return self.row

        async def commit(self):
            stored.extra_data = self.row.extra_data
            if self.locked:
                lock.release()

    class Graph:
        async def get_channel_messages(self, team_id, ch_id, **kwargs):
            return {"value": [], "@odata.deltaLink": f"new-{ch_id}"}

    monkeypatch.setattr(_bw, "async_session_factory", CursorSession)
    resource = SimpleNamespace(id=uuid.uuid4(), display_name="Team", extra_data=saved)
    tenant = SimpleNamespace(id=uuid.uuid4())
    snapshot = SimpleNamespace(id=uuid.uuid4())
    await asyncio.gather(*(
        _bw.drain_team_channels("w", resource, tenant, snapshot, Graph(), "team", [{"id": ch_id}])
        for ch_id in ("a", "b")
    ))
    assert stored.extra_data["channel_delta_tokens"] == {"a": "new-a", "b": "new-b"}
    assert set(stored.extra_data["channel_modified_since"]) == {"a", "b"}


@pytest.mark.parametrize("status", [429, 503])
def test_transient_reply_failures_remain_retryable(monkeypatch, status):
    stored, rows = SimpleNamespace(extra_data={"channel_history_listed": {"c1": True}}), []
    _env(monkeypatch, stored, rows)
    state = {"readable": False}
    graph, batched = _flaky_reply_graph(lambda: state["readable"], failure_status=status)
    for _ in range(4):
        _, _, failed = _drain(graph, dict(stored.extra_data))
        assert len(failed) == 1
    assert batched[-1] == ["bad"]
    assert not stored.extra_data.get("channel_reply_inaccessible")

    state["readable"] = True
    rows.clear()
    _, _, failed = _drain(graph, dict(stored.extra_data))
    assert not failed
    assert [row.external_id for row in rows] == ["bad-reply"]


@pytest.mark.parametrize("status", [404, 410])
def test_a_gone_reply_root_is_recorded_inaccessible_after_the_retry_cap(monkeypatch, status):
    """A root whose /replies answers 404/410 (e.g. purged by retention) counts toward the retry cap
    like a 403, so the team stops settling PARTIAL once the cap is reached."""
    stored, rows = SimpleNamespace(extra_data={}), []
    _env(monkeypatch, stored, rows)
    graph, batched = _flaky_reply_graph(failure_status=status)
    for _ in range(2):
        _, _, failed = _drain(graph, dict(stored.extra_data))
        assert len(failed) == 1
    assert stored.extra_data["channel_reply_retry"] == {"c1": {"bad": 2}}
    _, _, failed = _drain(graph, dict(stored.extra_data))
    assert failed == [] and not stored.extra_data["channel_reply_retry"]
    assert str(status) in stored.extra_data["channel_reply_inaccessible"]["c1"]["bad"]
    batched.clear()
    _, _, failed = _drain(graph, dict(stored.extra_data))
    assert failed == [] and batched == []


@pytest.mark.parametrize("control", ["turn", "deadline"])
def test_channel_provider_control_leaves_the_cursor_unchanged(monkeypatch, control):
    from shared.provider_runtime import ProviderBudgetExhausted, ProviderTurnDeferred

    stored, rows = SimpleNamespace(extra_data={}), []
    _env(monkeypatch, stored, rows)
    error = (ProviderTurnDeferred(SimpleNamespace(next_eligible_at=None)) if control == "turn"
             else ProviderBudgetExhausted())

    class Graph:
        async def list_channel_messages(self, team_id, ch_id):
            return {"value": [{"id": "root"}]}

        async def batch(self, requests):
            raise error

        async def get_channel_messages_replies(self, team_id, ch_id, root_id):
            return {"value": []}

    with pytest.raises(type(error)):
        _drain(Graph(), {})
    assert not rows
    assert not stored.extra_data


async def test_exhausted_backup_does_not_advance_sibling_channel_cursor(monkeypatch):
    from shared.provider_runtime import ProviderBudgetExhausted

    saved = {"channel_delta_tokens": {"a": "old-a", "b": "old-b"}, "channel_history_listed": {"a": True, "b": True}}
    stored = SimpleNamespace(extra_data=dict(saved))
    _env(monkeypatch, stored, [])

    class Graph:
        async def get_channel_messages(self, team_id, ch_id, **kwargs):
            if ch_id == "a":
                raise ProviderBudgetExhausted()
            return {"value": [], "@odata.deltaLink": "new-b"}

    resource = SimpleNamespace(id=uuid.uuid4(), display_name="Team", extra_data=saved)
    with pytest.raises(ProviderBudgetExhausted):
        await _bw.drain_team_channels("w", resource, SimpleNamespace(id=uuid.uuid4()),
                                      SimpleNamespace(id=uuid.uuid4()), Graph(), "team",
                                      [{"id": "a"}, {"id": "b"}])
    assert stored.extra_data["channel_delta_tokens"] == {"a": "old-a", "b": "old-b"}


def test_a_big_channel_keeps_the_roots_a_throttled_turn_stored(monkeypatch):
    """Real tenant (tmv-a, 2026-12-10): "TMV Big Thread" (917 roots, 3125 replies, ~13 min to read) hit
    provider_wait every turn before its rows were written, so each resumed turn re-read it from the
    first root and threw the work away again: the TEAMS_CHANNEL snapshot never settled. Roots are now
    stored as they are read, and a resumed turn of the same snapshot reads only the roots not yet stored."""
    from shared.provider_runtime import ProviderTurnDeferred

    stored, rows, asked = SimpleNamespace(extra_data={}), [], []
    _env(monkeypatch, stored, rows)
    roots = [{"id": f"r{i:03}"} for i in range(120)]
    throttled = [True]

    class Graph:
        async def list_channel_messages(self, team_id, ch_id):
            return {"value": list(roots)}

        async def batch(self, requests):
            ids = [r.id for r in requests]
            if throttled[0] and "r060" in ids:
                raise ProviderTurnDeferred(SimpleNamespace(next_eligible_at=None))
            asked.extend(ids)
            return {i: SimpleNamespace(status=200, body={"value": [{"id": f"{i}-reply"}]}) for i in ids}

    resource = SimpleNamespace(id=uuid.uuid4(), display_name="Team", extra_data={})
    started = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=20)
    snapshot = SimpleNamespace(id=uuid.uuid4(), backend_id=None, started_at=started)

    def turn():
        return asyncio.run(_bw.drain_team_channels(
            "w", resource, SimpleNamespace(id=uuid.uuid4()), snapshot, Graph(), "team",
            [{"id": "b", "displayName": "Big Thread"}], force_full=True))

    with pytest.raises(ProviderTurnDeferred):
        turn()
    kept = {r.external_id for r in rows if r.item_type == "TEAMS_MESSAGE"}
    assert kept and "r060" not in kept
    resource.extra_data, throttled[0] = stored.extra_data, False
    asked.clear()
    items, size, failed = turn()
    assert not failed and not kept & set(asked)
    assert {r.external_id for r in rows if r.item_type == "TEAMS_MESSAGE"} == {m["id"] for m in roots}
    assert len([r for r in rows if r.item_type == "TEAMS_MESSAGE_REPLY"]) == 120
    # Replies added to a kept root between turns are read by the next incremental: the watermark
    # dates from the snapshot's first turn, not this one.
    mark = datetime.strptime(stored.extra_data["channel_modified_since"]["b"], "%Y-%m-%dT%H:%M:%SZ")
    assert mark <= started


def test_replies_recorded_inaccessible_are_named_by_every_run_until_they_can_be_read(monkeypatch):
    """After the third refusal the channel settled COMPLETED and no run said again that these replies are in no backup."""
    stored, rows = SimpleNamespace(extra_data={"channel_history_listed": {"c1": True}}), []
    _env(monkeypatch, stored, rows)
    state = {"ok": False}
    graph, _ = _flaky_reply_graph(lambda: state["ok"])

    def named(listed=()):
        gaps = _bw.CaptureGaps()

        async def changed(team_id, ch_id, delta_token=None, modified_since=None):
            return {"value": [{"id": i} for i in listed], "@odata.deltaLink": "dl"}

        graph.get_channel_messages = changed
        _, _, failed = _drain(graph, dict(stored.extra_data), gaps=gaps)
        return failed, gaps.note(), gaps.owed

    for _ in range(2):
        failed, note, _ = named(["bad"])
        assert failed and note == {}   # still asked for: the channel is PARTIAL
    refused = {"capture_gaps": {"part_not_read_403": {"count": 1, "names": ["Replies in channel General"]}}}
    assert named(["bad"]) == ([], refused, 0)
    assert named() == ([], refused, 0)   # a quiet run
    state["ok"] = True
    assert named(["bad"]) == ([], {}, 0) and not stored.extra_data["channel_reply_inaccessible"]


@pytest.mark.parametrize("status,size,kind", [(404, 3, "part_not_read_404"), (200, 99_000_000, "too_large")])
def test_a_channel_picture_left_out_is_named(monkeypatch, status, size, kind):
    stored, rows = SimpleNamespace(extra_data={"channel_history_listed": {"c1": True}}), []
    _env(monkeypatch, stored, rows)
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")

    class _Graph:
        async def list_channel_messages(self, team_id, ch_id):
            return {"value": [{"id": "m1", "body": {"content": '<img src="https://graph/hostedContents/h1/$value">'}}], "@odata.deltaLink": "dl"}

        async def batch(self, requests):
            return {r.id: SimpleNamespace(status=200, body={"value": []}) for r in requests}

        async def get_hosted_content(self, ch_id, mid, hc_id, url=None):
            if status != 200:
                raise httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(status, request=request))

            async def stream():
                yield b"x"
            return stream(), "image/png", size

    gaps = _bw.CaptureGaps()
    _, _, failed = _drain(_Graph(), dict(stored.extra_data), gaps=gaps)
    assert not failed and [r.external_id for r in rows] == ["m1"] and gaps.owed == 0
    ((found, row),) = gaps.note()["capture_gaps"].items()
    assert found == kind and row["count"] == 1 and "Picture in channel General" in row["names"][0]
