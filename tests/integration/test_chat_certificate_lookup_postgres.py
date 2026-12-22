"""P-3 upgrade in place: users left PARTIAL by the skipped certificate lookup (dev tenant 2026-12-22: two chats with 8
opaque sharing links each, every run, no feed cursor), over the build's own resolver; only the HTTP edge is replaced."""
from __future__ import annotations

from datetime import datetime, timezone
import importlib.util
from pathlib import Path

import httpx
import pytest
from sqlalchemy import select, text

from shared import models
from test_chat_capture_postgres import Storage
from test_chat_catalogue_entry_postgres import api, delta_cursor, delta_source, legacy_scope, source_adapter
from test_chat_catalogue_postgres import store

_spec = importlib.util.spec_from_file_location(
    "certificate_lookup_edge", Path(__file__).parents[1] / "shared" / "test_chat_certificate_lookup.py")
_edge = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_edge)
certificate, reader = _edge.certificate, _edge.reader

pytestmark = pytest.mark.integration


DELETED = "0" * 8 + _edge.GUID[8:]


class Microsoft(_edge.Microsoft):
    """Three links in one chat: the file exists, was deleted, or its whole site is gone. The shares API says 404 to all."""

    def __call__(self, request):
        path = request.url.path
        if path == "/download":
            return httpx.Response(200, content=b"bytes")
        if path.endswith((":/personal/left", "/items/" + DELETED)):
            self.requests.append(("gone", path))
            return httpx.Response(404, json={"error": {"code": "itemNotFound"}})
        if "/_api/" in path and "DELETED" in str(request.url):
            return httpx.Response(200, json={"IsSharingLink": True, "ObjectType": 1, "ObjectUniqueId": DELETED})
        return super().__call__(request)


@pytest.fixture
def microsoft(monkeypatch):
    from shared.graph_rate_limiter import graph_rate_limiter
    edge, original = Microsoft(), httpx.AsyncClient

    async def unpaced(*args, **kwargs):
        return 0
    monkeypatch.setattr(graph_rate_limiter, "acquire", unpaced)
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **k: original(*a, **dict(k, transport=httpx.MockTransport(edge))))
    return edge


class Files(Storage):
    def active_backend_id(self):
        return self.backend_id


def _over_http(source, real):
    """The fake chat listing, with every file question answered by the build's own source."""
    for name in ("resolve_file", "recover_first_share", "refresh_file", "open_file"):
        setattr(source, name, getattr(real, name))


def _links(*names):
    at = {"exists": "owner/EXISTS", "deleted": "owner/DELETED", "left": "left/OPAQUE"}
    return [{"id": "with-files", "body": {"content": "see files"}, "attachments": [
        {"id": name, "contentType": "reference", "name": "plan.xlsx" if name == "exists" else f"{name}.xlsx",
         "contentUrl": f"https://{_edge.HOST}/:x:/g/personal/{at[name]}"} for name in names]}]


def _backup(store, source, storage, rounds, feed):
    async def cycle(scope=None):
        scope = scope or await store.new_scope()
        if rounds:
            feed.append(set())
        result = await api().run_chat_catalogue_resource(resource_id=scope.resource_id, snapshot_id=scope.snapshot_id,
            writer_enabled=True, graph_client=object(), session_factory=store.factory, storage=storage, concurrency=1)
        async with store.factory.begin() as session:
            (await session.get(models.Snapshot, scope.snapshot_id)).status = (
                models.SnapshotStatus.COMPLETED if result["outcome"] == "complete" else models.SnapshotStatus.PARTIAL)
        return scope, result
    return cycle


async def _capture_errors(store, chat):
    async with store.factory() as session:
        history = (await session.scalars(select(models.ChatCaptureAttempt.evidence_history).where(
            models.ChatCaptureAttempt.chat_id == chat).order_by(models.ChatCaptureAttempt.created_at.desc()).limit(1))).one()
    return [error for event in history or [] for error in event.get("capture_errors") or ()]


async def test_a_user_left_partial_by_the_skipped_lookup_completes_on_the_next_run(store, source_adapter, certificate, microsoft):
    from shared.chat_capture_graph import ChatFileLookupIncomplete
    source, storage = source_adapter.source, Files(store.backend)
    source.chats.append({"id": "links", "topic": "Old links"})
    source.messages["links"] = _links("exists", "deleted", "left")
    feed, rounds = [], []
    delta_source(source, feed, rounds, [], latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    cycle = _backup(store, source, storage, rounds, feed)

    async def skipped(link, name, error):    # 731bba0e..ffc0d305: the reader is not the certificate's app
        raise ChatFileLookupIncomplete("sharing_certificate", error)
    async with reader("pool-app") as real:
        _over_http(source, real)
        source.recover_first_share = skipped
        first, result = await cycle(await legacy_scope(store))
        for _ in range(2):
            assert result["outcome"] == "partial"
            _, result = await cycle()
        old = await _capture_errors(store, "links")
        assert {(e["graph_id"], e["lookup_stage"], e["status_code"], e["provider_code"]) for e in old} == {
            (name, "sharing_certificate", None, "itemNotFound") for name in ("exists", "deleted", "left")}
        assert await delta_cursor(store, first.resource_id) is None and storage.uploads == []

        source.recover_first_share = real.recover_first_share      # the upgrade; nothing else changes
        source.message_calls.clear()
        upgraded, result = await cycle()
        assert result["outcome"] == "complete", result
        assert set(source.message_calls) == {"links"}              # only the chat with the open links is read
        assert list(storage.objects.values()) == [b"bytes"]        # the file that was missing all along
        async with store.factory() as session:
            from shared.batch_rollup import SNAPSHOT_ISSUE_SQL, snapshot_issue_details
            issue = await session.scalar(text(f"SELECT {SNAPSHOT_ISSUE_SQL} FROM (SELECT status, extra_data FROM snapshots "
                                              "WHERE id=:s) ps"), {"s": upgraded.snapshot_id})
        chat, = snapshot_issue_details(issue, None)["chatSourceExclusions"]["chats"]
        assert (chat["chatId"], chat["name"], sorted(chat["examples"])) == ("links", "Old links", ["deleted.xlsx", "left.xlsx"])
        assert chat["reasons"] == [{"reason": "not_found", "httpStatus": 404, "code": "itemNotFound",
                                    "host": "sharepoint_my", "count": 2}]
        assert (await delta_cursor(store, first.resource_id))["snapshot_id"] == str(upgraded.snapshot_id)

        source.message_calls.clear()
        microsoft.requests.clear()
        _, result = await cycle()
        assert result["outcome"] == "complete" and source.message_calls == [] and microsoft.requests == []


async def test_without_any_certificate_the_run_says_so_until_one_is_configured(store, source_adapter, certificate, microsoft):
    """No app holds the certificate: Microsoft was never asked where the file is, and it may exist. Never settled,
    however long it lasts; the customer reads what is missing, and the first run after it is configured completes."""
    source, storage = source_adapter.source, Files(store.backend)
    source.messages["chat-alpha"] = _links("exists", "left")
    feed, rounds = [], []
    delta_source(source, feed, rounds, [], latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    cycle = _backup(store, source, storage, rounds, feed)
    certificate(False)
    async with reader("pool-app") as real:
        _over_http(source, real)
        _, result = await cycle(await legacy_scope(store))
        for _ in range(3):
            async with store.factory.begin() as session:
                await session.execute(text("UPDATE chat_capture_attempts SET created_at = created_at - interval '49 hours'"))
            scope, result = await cycle()
            assert result["outcome"] == "partial"
            async with store.factory() as session:
                reason = await session.scalar(select(models.SnapshotChatInventory.failure_reason).where(
                    models.SnapshotChatInventory.snapshot_id == scope.snapshot_id))
            assert reason == "attachments unresolved: 1 (sharePointCertificateNotConfigured)"
        certificate(True)
        assert (await cycle())[1]["outcome"] == "complete"
        assert list(storage.objects.values()) == [b"bytes"]
