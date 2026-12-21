"""TM 2026-12-22: 18 of 20 worker log streams had lost their oldest lines, so every fact the TM evidence needed
must be in the database, bounded: per attempt (grouped failures, attachment classes), per chat turn (phases,
counts, waits, feed and probe disagreement, refused chats, export sweep) and per archive run."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

import pytest
from sqlalchemy import select

from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_chat_catalogue_entry_postgres import delta_source, legacy_scope, source_adapter  # noqa: F401  (fixture)
from test_chat_export_fallback_postgres import blocked_source
from shared import models

pytestmark = pytest.mark.integration
OLD = datetime(2020, 1, 1, tzinfo=timezone.utc)


def h(chat_id):
    return hashlib.sha256(chat_id.encode()).hexdigest()[:16]


async def turns(store, snapshot_id):
    async with store.factory() as session:
        return (await session.get(models.Snapshot, snapshot_id)).extra_data.get("chat_turns") or []


def locked_file(source):
    from shared.chat_capture_graph import ChatGraphError

    async def locked(url):
        error = ChatGraphError("Graph capture metadata failed with HTTP 423", status_code=423)
        error.code, error.inner_code, error.request_id, error.retry_after = "notAllowed", "resourceLocked", "req-423", None
        raise error
    source.resolve_file = locked


async def test_attempt_keeps_grouped_failures_and_its_attachment_classes(store, source_adapter):
    source = source_adapter.source
    source.messages["chat-alpha"] = [{"id": "m1", "body": {"content": "see"}, "attachments": [
        {"id": "ref", "contentType": "reference", "contentUrl": "https://contoso.sharepoint.com/sites/T/Plan.docx",
         "name": "Plan.docx"},
        {"id": "card", "contentType": "application/vnd.microsoft.card.adaptive", "content": "{}", "contentUrl": None}]}]
    locked_file(source)
    delta_source(source, [], [], [], latest_at=OLD)
    scope = await legacy_scope(store)
    assert (await source_adapter.run(scope))["outcome"] == "partial"
    async with store.factory() as session:
        history = [e for a in (await session.scalars(select(models.ChatCaptureAttempt).where(
            models.ChatCaptureAttempt.snapshot_id == scope.snapshot_id))).all() for e in a.evidence_history or []]
    entry = next(e for e in history if "capture_error_groups" in e)
    group = entry["capture_error_groups"]["groups"][0]
    assert (group["status_code"], group["provider_code"], group["provider_inner_code"], group["content_type"], group["link"]) == (
        423, "notAllowed", "resourceLocked", "reference", "contoso.sharepoint.com|sites|3||<100|docx")
    assert entry["capture_error_groups"]["total"] == 2   # both passes
    assert entry["capture_errors"][0]["provider_request_id"] == "req-423"
    assert entry["attachment_shapes"] == {
        "application/vnd.microsoft.card.adaptive|url=0|content=1|inline|": 1,
        "reference|url=1|content=0|unresolved|contoso.sharepoint.com|sites|3||<100|docx": 1}
    assert "Plan" not in json.dumps(entry) and "/sites/T" not in json.dumps(entry)


async def test_every_turn_records_its_phases_counts_and_waits(store, source_adapter):
    """731bba0e logged chat_turn_phases on the final turn only, and only to a rotating log."""
    from shared.provider_admission import ProviderDeferred
    from shared.provider_runtime import ProviderTurnDeferred
    delta_source(source_adapter.source, [], [], [], latest_at=OLD)
    calls = []

    async def hand_back_at_the_first_chat():
        calls.append(1)
        if len(calls) == 3:
            raise ProviderTurnDeferred(ProviderDeferred(None, 1, stage="test_wait"))
    scope = await legacy_scope(store)
    with pytest.raises(ProviderTurnDeferred):
        await source_adapter.run(scope, check_cancelled=hand_back_at_the_first_chat)
    assert (await source_adapter.run(scope))["outcome"] == "complete"
    first, last = await turns(store, scope.snapshot_id)
    assert first["end"] == "deferred:test_wait" and last["end"] == "finished"
    assert {"list", "delta"} <= set(first["phases"]) and {"list", "capture", "final_list", "finish"} <= set(last["phases"])
    assert last["chats"] == 1 and last["processed"] == 1 and last["paths"] == {"full": 1}
    assert first["feed"]["mode"] == "started" and last["feed"]["mode"] == "pending"   # the turn reuses its run's round
    assert last["incomplete"] == 0 and last["cursor_promoted"] is True
    for field in ("requests", "retry_after_s", "pace_s", "admission_s", "probes", "s", "at"):
        assert field in last, field


async def test_turn_records_cap_and_count_what_they_drop(store, source_adapter, monkeypatch):
    monkeypatch.setenv("CHAT_TURN_RECORDS_MAX", "2")
    delta_source(source_adapter.source, [], [], [], latest_at=OLD)
    scope = await legacy_scope(store)
    for _ in range(3):
        await source_adapter.run(scope)
    async with store.factory() as session:
        extra = (await session.get(models.Snapshot, scope.snapshot_id)).extra_data
    assert len(extra["chat_turns"]) == 2 and extra["chat_turns_dropped"] == 1


async def test_a_change_the_feed_did_not_report_is_counted_and_sampled(store, source_adapter, monkeypatch):
    """Dev tenant 2026-12-22: the token-resumed feed did not report a message edit for 12+ minutes while a
    fresh window feed did. The per-chat check that overrules the feed is the evidence, kept per turn."""
    monkeypatch.setenv("CHAT_INCREMENTAL_OVERLAP_MIN", "0")
    source = source_adapter.source
    source.chats.append({"id": "chat-beta", "topic": "Beta"})
    source.messages["chat-beta"] = [{"id": "message-beta", "body": {"content": "b"}, "attachments": []}]
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=OLD)
    await source_adapter.run(await legacy_scope(store))
    edited_at = datetime.now(timezone.utc)

    async def latest(chat_id):
        checks.append(chat_id)
        return edited_at if chat_id == "chat-beta" else OLD
    source.latest_message_change = latest
    feed.append(set())
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    turn = (await turns(store, second.snapshot_id))[-1]
    assert turn["feed"]["mode"] == "resumed" and turn["feed"]["changed"] == 0 and turn["feed"]["cursor_at"]
    assert turn["probe_changed"] == 1 and turn["feed_missed"] == 1 and turn["linked"] == 1
    assert turn["feed_missed_samples"][0]["chat"] == h("chat-beta")
    assert turn["feed_missed_samples"][0]["changed_at"] == edited_at.isoformat()
    feed.append({"chat-beta"})
    third = await store.new_scope()
    await source_adapter.run(third)
    turn = (await turns(store, third.snapshot_id))[-1]
    assert turn["feed"]["changed_hashes"] == [h("chat-beta")] and turn["feed_missed"] == 0


async def test_refused_chats_and_the_export_sweep_are_recorded_per_turn(store, source_adapter):
    blocked_source(source_adapter, [], refused=("x-tenant", "removed"))
    delta_source(source_adapter.source, [], [], [], latest_at=OLD)
    scope = await legacy_scope(store)
    assert (await source_adapter.run(scope))["outcome"] == "complete"
    turn = (await turns(store, scope.snapshot_id))[-1]
    refused = {r["chat"]: r for r in turn["refused_chats"]}
    assert refused[h("x-tenant")] | {"chat": None} == {"chat": None, "type": "oneOnOne", "elsewhere": True,
                                                         "status": 403, "code": None, "inner": None, "export_rows": 0}
    assert refused[h("removed")]["type"] == "group" and refused[h("removed")]["elsewhere"] is False
    export = turn["export"]
    assert export["chats"] == 2 and export["rows"] == 0 and export["empty"] == 2 and export["since"].startswith("2016")
    assert export["s"] >= 0 and export["until"]
    assert turn["paths"].get("refused") == 2

