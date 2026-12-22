"""Chats Microsoft refuses to read directly (403: another organization's tenant, or a chat the user
can no longer access) are captured from the user's Teams export (/users/{id}/chats/getAllMessages).
qfion probe 2026-12-04: a cross-tenant 1:1 answered /chats/{id}/messages 403 InsufficientPrivileges
while getAllMessages (lastModifiedDateTime gt X and lt Y; both bounds required) returned its 5 rows."""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select

from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)
from test_chat_catalogue_entry_postgres import delta_source, legacy_scope, source_adapter  # noqa: F401  (fixture)
from test_chat_catalogue_reads import load
from test_chat_overlay_postgres import settle
from shared import models

pytestmark = pytest.mark.integration

T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)


def row(chat_id, mid, minutes, *, body=None, modified=None, sender="home-user", tenant="home-tenant", **extra):
    created = T0 + timedelta(minutes=minutes)
    return {"id": mid, "chatId": chat_id, "messageType": "message", "replyToId": None, "attachments": [],
            "createdDateTime": created.isoformat().replace("+00:00", "Z"),
            "lastModifiedDateTime": (modified or created).isoformat().replace("+00:00", "Z"),
            "body": {"content": body or mid},
            "from": {"user": {"id": sender, "tenantId": tenant, "userIdentityType": "aadUser"}}, **extra}


def blocked_source(source_adapter, export, *, refused=("x-tenant", "removed"), status=403):
    """Graph as probed: direct reads of ``refused`` chats 403 (or ``status``), the export holds their rows."""
    from shared.chat_capture_graph import ChatGraphError
    source = source_adapter.source
    source.home_tenant_id = "home-tenant"
    source.chats += [{"id": "x-tenant", "topic": None, "chatType": "oneOnOne", "tenantId": "other-tenant"},
                     {"id": "removed", "topic": "Old project", "chatType": "group", "tenantId": "home-tenant"}]
    original_pages, original_latest = source.iter_message_pages, source.latest_message_change
    denied = lambda: ChatGraphError(f"Graph capture metadata failed with HTTP {status}", status_code=status)

    async def pages(chat_id):
        if chat_id in refused:
            raise denied()
        async for page in original_pages(chat_id):
            yield page

    async def latest(chat_id):
        if chat_id in refused:
            raise denied()
        return await original_latest(chat_id)

    async def hosted(chat_id, message_id):
        if chat_id in refused:
            raise denied()
        if False:
            yield {}

    @asynccontextmanager
    async def open_hosted(chat_id, message_id, hcid):
        raise denied()
        yield

    sweeps = []

    async def export_messages(since, until, chats):
        sweeps.append((since, until, set(chats)))
        found = {}
        for record in export:
            modified = datetime.fromisoformat(record["lastModifiedDateTime"].replace("Z", "+00:00"))
            if record["chatId"] in chats and since < modified < until:
                found.setdefault(record["chatId"], []).append(dict(record))
        return found
    source.iter_message_pages, source.latest_message_change = pages, latest
    source.iter_hosted_contents, source.open_hosted, source.export_messages = hosted, open_hosted, export_messages
    return sweeps


async def scope_record(store, snapshot_id):
    async with store.factory() as session:
        return (await session.get(models.Snapshot, snapshot_id)).extra_data["chat_catalogue_scopes"]["resource"]


async def chat_items(store, snapshot_id, chat_id):
    async with store.factory() as session:
        rows = (await session.execute(select(models.ChatItemVersion.graph_id, models.SnapshotItem.extra_data)
            .join(models.ChatItemVersion, models.ChatItemVersion.id == models.SnapshotItem.chat_version_id)
            .where(models.SnapshotItem.snapshot_id == snapshot_id))).all()
    return {graph_id for graph_id, extra in rows if (extra or {}).get("chat_id") == chat_id}


async def test_refused_chats_are_captured_from_one_export_sweep(store, source_adapter):
    export = [row("x-tenant", "x1", 1, body="old"), row("x-tenant", "x1", 1, body="edited", modified=T0 + timedelta(hours=1)),
              row("x-tenant", "x2", 2, sender="guest", tenant="other-tenant"),
              row("x-tenant", "x3", 3, messageType="systemEventMessage", **{"from": None}),
              row("removed", "r1", 4), row("chat-alpha", "a-export", 5)]
    sweeps = blocked_source(source_adapter, export)
    scope = await legacy_scope(store)
    result = await source_adapter.run(scope)
    assert result["outcome"] == "complete"
    record = await scope_record(store, scope.snapshot_id)
    assert record["export_fallback_chats"] == ["removed", "x-tenant"]
    assert record["external_tenant_chats"] == [] and record["incomplete_chats"] == []
    assert record["inaccessible_chats"] == [] and record["inaccessible_chat_count"] == 0
    assert record["completed_chats"] == record["planned_chats"] == 3
    assert len(sweeps) == 1 and sweeps[0][2] == {"removed", "x-tenant"}   # one sweep shared by both chats
    assert await chat_items(store, scope.snapshot_id, "x-tenant") == {"x1", "x2", "x3"}
    assert await chat_items(store, scope.snapshot_id, "removed") == {"r1"}
    async with store.factory() as session:
        history = await session.scalar(select(models.ChatCaptureAttempt.evidence_history).where(
            models.ChatCaptureAttempt.snapshot_id == scope.snapshot_id, models.ChatCaptureAttempt.chat_id == "x-tenant",
            models.ChatCaptureAttempt.state == "PUBLISHED"))
        bodies = [payload["body"]["content"] for payload in (await session.scalars(select(models.ChatItemVersion.payload)
                  .where(models.ChatItemVersion.graph_id == "x1"))).all()]
    assert any(entry.get("source") == "export_fallback" for entry in history)
    assert bodies == ["edited"]   # the newest version of a message listed twice



async def test_a_left_group_chat_microsoft_refuses_keeps_its_export_rows(store, source_adapter):
    """A group chat the user left whose direct read Microsoft refuses: the export (getAllMessages) is the
    user's own view, so its rows are kept as returned, not hidden by the former-member trim."""
    export = [row("removed", "r1", 4), row("removed", "r2", 5)]
    blocked_source(source_adapter, export, refused=("removed",))
    source_adapter.source.chats = [chat for chat in source_adapter.source.chats if chat["id"] != "x-tenant"]
    for chat in source_adapter.source.chats:
        if chat["id"] == "removed":
            chat["members"] = [{"userId": "someone-else", "displayName": "Other",
                                "visibleHistoryStartDateTime": "0001-01-01T00:00:00Z"}]
    scope = await legacy_scope(store)
    result = await source_adapter.run(scope)
    assert result["outcome"] == "complete"
    assert (await scope_record(store, scope.snapshot_id))["export_fallback_chats"] == ["removed"]
    assert await chat_items(store, scope.snapshot_id, "removed") == {"r1", "r2"}

def test_export_records_dedupe_order_and_window():
    from shared.chat_capture import export_records
    rows = [row("c", "m1", 1), row("c", "m2", 5), row("c", "m1", 1, body="new", modified=T0 + timedelta(hours=2)),
            row("c", "m0", 0)]
    assert [r["id"] for r in export_records(rows, None)] == ["m2", "m1", "m0"]   # newest created first
    assert export_records(rows, None)[1]["body"]["content"] == "new"
    assert [r["id"] for r in export_records(rows, T0 + timedelta(hours=1))] == ["m1"]


async def test_refused_chat_with_an_empty_full_export_sweep_is_inaccessible_not_incomplete(store, source_adapter, caplog):
    """Owner decision 2026-12-04: Graph cannot prove such a chat empty (qfion: lastMessagePreview null and no export
    rows on chats holding a message), so it is named inaccessible, like a chat hosted elsewhere, not left out."""
    from shared.chat_capture import _EXPORT_EPOCH
    sweeps = blocked_source(source_adapter, [])
    scope = await legacy_scope(store)
    with caplog.at_level(logging.INFO):
        assert (await source_adapter.run(scope))["outcome"] == "complete"
    record = await scope_record(store, scope.snapshot_id)
    assert record["incomplete_chats"] == [] and record["external_tenant_chats"] == ["x-tenant"]
    assert record["inaccessible_chats"] == [{"chat_id": "removed", "reason":
        "Microsoft refused access; its Teams export shows no messages to this user "
        "(HTTP 403; group chat hosted in this organization)"}]
    assert record["inaccessible_chat_count"] == 1 and record["complete"]
    assert record["export_fallback_chats"] == [] and len(sweeps) == 1 and sweeps[0][0] == _EXPORT_EPOCH
    assert "chat_inaccessible chat=removed reason=refused_export_empty" in caplog.text


async def test_refused_chat_stays_incomplete_when_the_export_sweep_fails(store, source_adapter):
    from shared.chat_capture_graph import ChatGraphError
    blocked_source(source_adapter, [])

    async def broken(since, until, chats):
        raise ChatGraphError("Graph export failed with HTTP 500", status_code=500)
    source_adapter.source.export_messages = broken
    scope = await legacy_scope(store)
    assert (await source_adapter.run(scope))["outcome"] == "partial"
    record = await scope_record(store, scope.snapshot_id)
    assert [c["chat_id"] for c in record["incomplete_chats"]] == ["removed"] and record["external_tenant_chats"] == ["x-tenant"]
    assert record["inaccessible_chats"] == [] and record["inaccessible_chat_count"] == 0


async def test_flag_off_keeps_the_old_behaviour(store, source_adapter, monkeypatch):
    monkeypatch.setenv("CHAT_EXPORT_FALLBACK_ENABLED", "false")
    sweeps = blocked_source(source_adapter, [row("x-tenant", "x1", 1), row("removed", "r1", 2)])
    scope = await legacy_scope(store)
    assert (await source_adapter.run(scope))["outcome"] == "partial"
    record = await scope_record(store, scope.snapshot_id)
    assert [c["chat_id"] for c in record["incomplete_chats"]] == ["removed"] and record["external_tenant_chats"] == ["x-tenant"]
    assert sweeps == []


async def test_next_run_reads_only_the_window_since_the_last_capture(store, source_adapter):
    """Incremental: the export is swept from the fallback capture's read time, and a message absent from
    that window (the export keeps deleted messages only ~21 days) is never taken as deleted."""
    export = [row("x-tenant", "x1", 1), row("x-tenant", "x2", 2), row("removed", "r1", 3)]
    sweeps = blocked_source(source_adapter, export)
    first = await legacy_scope(store)
    assert (await source_adapter.run(first))["outcome"] == "complete"
    await settle(store, first.snapshot_id)
    full_since = sweeps[0][0]
    export[:] = [row("x-tenant", "x3", 10, modified=datetime.now(timezone.utc))]
    second = await store.new_scope()
    assert (await source_adapter.run(second))["outcome"] == "complete"
    assert len(sweeps) == 2 and sweeps[1][0] > full_since + timedelta(days=365)
    assert await chat_items(store, second.snapshot_id, "x-tenant") == {"x1", "x2", "x3"}
    assert await chat_items(store, second.snapshot_id, "removed") == {"r1"}   # unchanged: prior kept
    assert (await scope_record(store, second.snapshot_id))["export_fallback_chats"] == ["removed", "x-tenant"]


async def test_empty_refused_chat_is_swept_from_the_last_sweep_not_from_2016(store, source_adapter, monkeypatch):
    """TM 2026-12-21: chats Microsoft refuses (403) with no prior capture made every cycle sweep the user's
    whole export from 2016 (7,991 sweeps, 0 rows each). The history up to the last empty sweep is known
    empty: the next run sweeps from there. The whole history is swept again once per
    CHAT_INCREMENTAL_RECONCILE_HOURS (the weekly full read of every chat), and a message that shows up is kept."""
    from shared.chat_capture import _EXPORT_EPOCH
    export = []
    sweeps = blocked_source(source_adapter, export, refused=("removed",))

    async def run():
        scope = await store.new_scope() if sweeps else await legacy_scope(store)
        assert (await source_adapter.run(scope))["outcome"] == "complete"
        await settle(store, scope.snapshot_id)
        return scope
    await run()
    await run()
    assert sweeps[0][0] == _EXPORT_EPOCH
    assert sweeps[0][1] - timedelta(minutes=15) <= sweeps[1][0] < sweeps[0][1]   # from the last empty sweep
    monkeypatch.setenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "0")
    await run()
    monkeypatch.delenv("CHAT_INCREMENTAL_RECONCILE_HOURS")
    assert sweeps[2][0] == _EXPORT_EPOCH                                           # the periodic whole-history sweep
    export.append(row("removed", "r-new", 0, modified=datetime.now(timezone.utc)))
    latest = await run()
    assert sweeps[3][0] > _EXPORT_EPOCH + timedelta(days=365)
    assert await chat_items(store, latest.snapshot_id, "removed") == {"r-new"}     # what appears is kept


async def test_recovery_browses_a_fallback_chat_like_any_other(store, source_adapter):
    blocked_source(source_adapter, [row("x-tenant", "x1", 1, body="hello"),
                                    row("x-tenant", "x2", 2, body="from vendor", sender="guest", tenant="other-tenant")],
                   refused=("x-tenant",))
    scope = await legacy_scope(store)
    assert (await source_adapter.run(scope))["outcome"] == "complete"
    await settle(store, scope.snapshot_id)
    api = load("export_fallback_snapshot_api", "services/snapshot-service/main.py")
    async with store.factory() as db:
        snapshot = await api._catalogue_snapshot(db, scope.snapshot_id)
        response = await api._catalogue_message_response(db, snapshot, page=1, size=50, chat_id="x-tenant")
    assert response["totalElements"] == 2
    assert {m["externalId"] for m in response["content"]} == {"x1", "x2"}


async def test_hosted_image_the_export_names_is_recorded_missing_not_a_failed_chat(store, source_adapter):
    url = "https://graph.microsoft.com/v1.0/chats/x-tenant/messages/x1/hostedContents/hc-1/$value"
    blocked_source(source_adapter, [row("x-tenant", "x1", 1, body=f'<img src="{url}">')], refused=("x-tenant",))
    scope = await legacy_scope(store)
    assert (await source_adapter.run(scope))["outcome"] == "complete"
    record = await scope_record(store, scope.snapshot_id)
    assert record["export_fallback_chats"] == ["x-tenant"] and record["source_unavailable_items"] == 1
    from sqlalchemy import text
    from shared.batch_rollup import SNAPSHOT_ISSUE_SQL, snapshot_issue_details
    async with store.factory() as db:
        issue = await db.scalar(text(f"SELECT {SNAPSHOT_ISSUE_SQL} FROM "
            "(SELECT 'COMPLETED' AS status, extra_data FROM snapshots WHERE id=:s) ps"),
            {"s": scope.snapshot_id})
    details = snapshot_issue_details(issue, None)
    shown = details["chatSourceExclusions"]
    assert shown["metadataOnlyItems"] == 1 and shown["fileBytesCaptured"] is False
    assert [c["chatId"] for c in shown["chats"]] == ["x-tenant"] and sum(r["count"] for r in shown["chats"][0]["reasons"]) == 1
    assert [c["chatId"] for c in details["chatGaps"]["exportFallback"]] == ["x-tenant"] and not details["chatGaps"]["inaccessible"]


async def test_upgrade_tries_chats_an_older_backup_listed_hosted_elsewhere(store, source_adapter, monkeypatch):
    """TM upgrade: a backup from before the fallback lists the cross-tenant chat hosted elsewhere and the delta
    feed shows it unchanged. The next run still tries the export once; a chat whose sweep came back empty is
    then skipped like before (test_delta_run_skips_known_hosted_elsewhere_chats_and_already_linked_chats)."""
    monkeypatch.setenv("CHAT_EXPORT_FALLBACK_ENABLED", "false")
    sweeps = blocked_source(source_adapter, [row("x-tenant", "x1", 1)], refused=("x-tenant",))
    source = source_adapter.source
    latest = source.latest_message_change
    feed, rounds, checks = [set(), set()], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    source.latest_message_change = latest
    old = await legacy_scope(store)
    assert (await source_adapter.run(old))["outcome"] == "complete"
    async with store.factory.begin() as session:
        snapshot = await session.get(models.Snapshot, old.snapshot_id)
        record = dict(snapshot.extra_data["chat_catalogue_scopes"]["resource"])
        for key in ("export_fallback_chats", "export_fallback_empty", "incomplete_chats"):
            record.pop(key)   # written by a build without the fallback
        snapshot.extra_data = {**snapshot.extra_data, "chat_catalogue_scopes": {"resource": record}}
        snapshot.status = models.SnapshotStatus.COMPLETED
    assert record["external_tenant_chats"] == ["x-tenant"] and sweeps == []
    monkeypatch.setenv("CHAT_EXPORT_FALLBACK_ENABLED", "true")
    upgraded = await store.new_scope()
    assert (await source_adapter.run(upgraded))["outcome"] == "complete"
    record = await scope_record(store, upgraded.snapshot_id)
    assert record["export_fallback_chats"] == ["x-tenant"] and record["external_tenant_chats"] == []
    assert len(sweeps) == 1


async def test_rejected_export_fallback_is_not_retried_every_turn(store, source_adapter, monkeypatch):
    """fresh-1 2026-12-05: a refused 26k-message meeting chat went to the export sweep every turn, its
    publish was rejected every time (FAILED 'chat_export_fallback rejected', evidence = provenance only), so
    the refused-this-run rule never matched and the backup re-read it for good. Once per snapshot run."""
    from shared import chat_capture
    sweeps = blocked_source(source_adapter, [row("removed", "r1", 4)], refused=("removed",))
    source_adapter.source.chats = [chat for chat in source_adapter.source.chats if chat["id"] != "x-tenant"]

    async def rejecting(*, scope, session_factory, lease, label, provenance, **_):
        return await chat_capture._reject(scope, session_factory, lease, label, provenance)  # validation disagreed
    monkeypatch.setattr(chat_capture, "_publish_staged", rejecting)
    scope = await legacy_scope(store)
    for _turn in range(3):
        assert (await source_adapter.run(scope))["outcome"] == "partial"
        assert [c["chat_id"] for c in (await scope_record(store, scope.snapshot_id))["incomplete_chats"]] == ["removed"]
    assert len(sweeps) == 1   # the export was tried once this run, not every turn


def graph_requests(source, *, deferrals):
    """The export's own Graph requests through the real StrictChatGraphSource paging (getAllMessages sweep,
    hostedContents listing) over a fake HTTP client. ``deferrals``: {path fragment: [seconds, ...]}, each a
    provider deferral (Microsoft 429 Retry-After / admission wait) raised through provider_request_scope
    before the request is answered; a listing of the refused chat's hosted contents then answers 403."""
    import httpx
    from types import SimpleNamespace
    from shared.chat_capture_graph import StrictChatGraphSource
    from shared.provider_admission import ProviderDeferred
    from shared.provider_runtime import provider_request_scope
    export, raised = source.export_messages, []

    class Http:
        async def get(self, url, *, params=None, **_):
            for fragment, waits in deferrals.items():
                if fragment in url and waits:
                    raised.append((fragment, waits[0]))
                    async with provider_request_scope():
                        raise ProviderDeferred(None, waits.pop(0), stage="provider_throttle", status=429)
            if "hostedContents" in url:
                return httpx.Response(403, json={"error": {"code": "Forbidden"}})
            window = params["$filter"]
            since, until = (datetime.strptime(part.split(" ")[-1], "%Y-%m-%dT%H:%M:%S.000Z").replace(tzinfo=timezone.utc)
                            for part in window.split(" and "))
            rows = [row for rows in (await export(since, until, {"x-tenant", "removed"})).values() for row in rows]
            return httpx.Response(200, json={"value": rows})

    async def http():
        return Http()

    async def token():
        return "token"

    async def unpaced(_url):
        return None
    source._client = SimpleNamespace(GRAPH_URL="https://graph.microsoft.com/v1.0", _get_shared_http=http)
    source._context, source._pace = token, unpaced
    source.export_messages = StrictChatGraphSource.export_messages.__get__(source)
    source.iter_hosted_contents = StrictChatGraphSource.iter_hosted_contents.__get__(source)

    async def no_delta(*_, **__):
        raise RuntimeError("no delta sweep in these tests")
    source.changed_chats_since = source.message_delta = no_delta
    return raised


async def interrupted_attempts(store, snapshot_id):
    async with store.factory() as session:
        return list((await session.scalars(select(models.ChatCaptureAttempt.chat_id).where(
            models.ChatCaptureAttempt.snapshot_id == snapshot_id,
            models.ChatCaptureAttempt.failure_reason == "chat_export_fallback interrupted"))).all())


async def test_export_fallback_waits_out_handed_back_requests_and_finishes_in_the_same_turn(store, source_adapter):
    """fresh-1 2026-12-05/06: a 26k-row refused chat's export capture was cut short by every rate wait that handed
    the turn back, dropped its staged rows and restarted at page 1 next turn, three times, then stayed PARTIAL.
    Once started it now waits each deferral out in place (the sweep's and the capture's own requests) and finishes."""
    url = "https://graph.microsoft.com/v1.0/chats/x-tenant/messages/x1/hostedContents/hc-1/$value"
    blocked_source(source_adapter, [row("x-tenant", "x1", 1, body=f'<img src="{url}">'), row("x-tenant", "x2", 2)],
                   refused=("x-tenant",))
    source_adapter.source.chats = [chat for chat in source_adapter.source.chats if chat["id"] != "removed"]
    raised = graph_requests(source_adapter.source, deferrals={"getAllMessages": [0.05], "hostedContents": [0.05] * 4})
    scope = await legacy_scope(store)
    result = await source_adapter.run(scope)
    assert result["outcome"] == "complete"
    assert [fragment for fragment, _ in raised] == ["getAllMessages"] + ["hostedContents"] * 4
    record = await scope_record(store, scope.snapshot_id)
    assert record["export_fallback_chats"] == ["x-tenant"] and record["incomplete_chats"] == []
    assert await chat_items(store, scope.snapshot_id, "x-tenant") == {"x1", "x2", "hc-1"}   # hc-1: recorded unavailable
    assert record["source_unavailable_items"] == 1
    assert await interrupted_attempts(store, scope.snapshot_id) == []   # nothing staged was dropped


async def test_export_fallback_keeps_its_capture_lease_while_it_waits(store, source_adapter, monkeypatch):
    """Waiting a deferral out in place outlasts no lease: the capture lease keeps being renewed meanwhile."""
    from shared import chat_capture
    url = "https://graph.microsoft.com/v1.0/chats/x-tenant/messages/x1/hostedContents/hc-1/$value"
    blocked_source(source_adapter, [row("x-tenant", "x1", 1, body=f'<img src="{url}">')], refused=("x-tenant",))
    source_adapter.source.chats = [chat for chat in source_adapter.source.chats if chat["id"] != "removed"]
    graph_requests(source_adapter.source, deferrals={"hostedContents": [0.4]})
    monkeypatch.setattr(chat_capture._CaptureLeaseKeeper, "interval", 0.05)
    renew, renewals = chat_capture.catalogue.renew_capture, []

    async def counted(session, **kwargs):
        renewals.append(1)
        return await renew(session, **kwargs)
    monkeypatch.setattr(chat_capture.catalogue, "renew_capture", counted)
    scope = await legacy_scope(store)
    assert (await source_adapter.run(scope))["outcome"] == "complete"
    assert len(renewals) >= 4


async def test_export_fallback_cut_short_by_a_handed_back_turn_is_retried_next_turn(store, source_adapter, monkeypatch):
    """fresh-1 2026-12-05: a turn hand-back that reaches the export capture (its in-place waits outlasted
    GRAPH_MAX_CUMULATIVE_WAIT_SECONDS) was recorded as 'chat_export_fallback rejected', so the once-per-run rule
    never retried it and the chat stayed PARTIAL every run. It is 'interrupted': the next turn retries it."""
    from shared import chat_capture
    from shared.provider_admission import ProviderDeferred
    from shared.provider_runtime import ProviderTurnDeferred
    sweeps = blocked_source(source_adapter, [row("removed", "r1", 4)], refused=("removed",))
    source_adapter.source.chats = [chat for chat in source_adapter.source.chats if chat["id"] != "x-tenant"]
    publish, calls = chat_capture._publish_staged, []

    async def handed_back_once(**kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise ProviderTurnDeferred(ProviderDeferred(None, 1))
        return await publish(**kwargs)
    monkeypatch.setattr(chat_capture, "_publish_staged", handed_back_once)
    scope = await legacy_scope(store)
    with pytest.raises(ProviderTurnDeferred):
        await source_adapter.run(scope)
    assert await interrupted_attempts(store, scope.snapshot_id) == ["removed"]
    result = await source_adapter.run(scope)
    assert result["outcome"] == "complete"
    assert (await scope_record(store, scope.snapshot_id))["incomplete_chats"] == []
    assert len(sweeps) == 2


async def test_export_fallback_interrupted_every_turn_stops_after_three_tries(store, source_adapter, monkeypatch):
    """A chat whose export capture is really interrupted every turn (shutdown, deploy, crash loop) must not restart
    from page 1 for good: three interrupted tries in one run, then it waits for the next backup."""
    import asyncio
    from shared import chat_capture
    sweeps = blocked_source(source_adapter, [row("removed", "r1", 4)], refused=("removed",))
    source_adapter.source.chats = [chat for chat in source_adapter.source.chats if chat["id"] != "x-tenant"]

    async def shut_down(**_):
        raise asyncio.CancelledError()
    monkeypatch.setattr(chat_capture, "_publish_staged", shut_down)
    scope = await legacy_scope(store)
    for _turn in range(3):
        with pytest.raises(asyncio.CancelledError):
            await source_adapter.run(scope)
    assert await interrupted_attempts(store, scope.snapshot_id) == ["removed"] * 3
    for _turn in range(2):
        assert (await source_adapter.run(scope))["outcome"] == "partial"
        assert [c["chat_id"] for c in (await scope_record(store, scope.snapshot_id))["incomplete_chats"]] == ["removed"]
    assert len(sweeps) == 3


async def test_export_fallback_cut_short_three_times_on_a_chat_hosted_elsewhere_is_named_incomplete(
        store, source_adapter, monkeypatch):
    """fresh-1 2026-12-06: the 26k-row meeting chat is hosted in another tenant; after three interrupted export
    tries the snapshot listed it as hosted elsewhere and reported complete. Microsoft let us read it (the export
    ran), so it is ours to finish: named incomplete, snapshot PARTIAL, read again next backup."""
    import asyncio
    from shared import chat_capture
    blocked_source(source_adapter, [row("x-tenant", "x1", 4)], refused=("x-tenant",))
    source_adapter.source.chats = [chat for chat in source_adapter.source.chats if chat["id"] != "removed"]

    async def shut_down(**_):
        raise asyncio.CancelledError()
    monkeypatch.setattr(chat_capture, "_publish_staged", shut_down)
    scope = await legacy_scope(store)
    for _turn in range(3):
        with pytest.raises(asyncio.CancelledError):
            await source_adapter.run(scope)
    assert (await source_adapter.run(scope))["outcome"] == "partial"
    record = await scope_record(store, scope.snapshot_id)
    assert [c["chat_id"] for c in record["incomplete_chats"]] == ["x-tenant"]
    assert "x-tenant" not in (record.get("external_tenant_chats") or [])


def meeting_chat_404(source_adapter, export, status=404):
    """TM finding 05: Graph answers a meeting chat's /chats/{id}/messages with 404 NotFound on every read."""
    sweeps = blocked_source(source_adapter, export, refused=("meeting",), status=status)
    source = source_adapter.source
    source.chats = [chat for chat in source.chats if chat["id"] not in ("x-tenant", "removed")]
    source.chats.append({"id": "meeting", "topic": "Weekly sync", "chatType": "meeting", "tenantId": "home-tenant"})
    return sweeps


@pytest.mark.parametrize("status", [404, 410])
async def test_meeting_chat_graph_answers_404_is_captured_from_the_export(store, source_adapter, status):
    """Its messages (and its inline image's id) come from the user's Teams export, stored in that chat."""
    url = "https://graph.microsoft.com/v1.0/chats/meeting/messages/m1/hostedContents/hc-1/$value"
    sweeps = meeting_chat_404(source_adapter, [row("meeting", "m1", 1, body=f'<img src="{url}">'), row("meeting", "m2", 2)],
                              status)
    scope = await legacy_scope(store)
    assert (await source_adapter.run(scope))["outcome"] == "complete"
    record = await scope_record(store, scope.snapshot_id)
    assert record["export_fallback_chats"] == ["meeting"] and record["incomplete_chats"] == []
    assert record["source_unavailable_items"] == 1 and len(sweeps) == 1
    assert await chat_items(store, scope.snapshot_id, "meeting") >= {"m1", "m2"}


async def test_meeting_chat_without_a_message_thread_is_named_not_partial(store, source_adapter):
    """404 and nothing in the export: a meeting chat nobody wrote in. Named, not a failed or PARTIAL chat."""
    meeting_chat_404(source_adapter, [])
    scope = await legacy_scope(store)
    assert (await source_adapter.run(scope))["outcome"] == "complete"
    record = await scope_record(store, scope.snapshot_id)
    assert record["incomplete_chats"] == [] and record["complete"]
    assert record["inaccessible_chats"] == [{"chat_id": "meeting", "reason":
        "Microsoft has no message thread for this chat (404/410 Not Found, e.g. a meeting chat nobody wrote in); "
        "its Teams export shows no messages to this user (HTTP 404; meeting chat hosted in this organization)"}]
