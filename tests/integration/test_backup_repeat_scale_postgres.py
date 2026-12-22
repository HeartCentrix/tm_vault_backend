"""Reproduce large archive settlement and the second repeat after a partial chat run.

Run only against a disposable PostgreSQL instance. Graph responses here are simulated.
"""
from datetime import datetime, timedelta, timezone
import os
from time import monotonic

import pytest
from sqlalchemy import func, select, text

from shared import models
from shared.archive_capture import archive_final_gate
from shared.chat_capture import _reconcile_due
from shared.chat_capture_graph import ChatGraphError
from test_archive_capture_postgres import capture, content_row, observed_item
from test_chat_catalogue_entry_postgres import delta_cursor, delta_source, legacy_scope, source_adapter, store  # noqa: F401

pytestmark = [pytest.mark.integration, pytest.mark.skipif(
    os.getenv("TMVAULT_REPEAT_SCALE") != "1", reason="opt in with TMVAULT_REPEAT_SCALE=1")]


@pytest.mark.timeout(900)
async def test_teams_two_repeats_with_one_denied_attachment(store, source_adapter, monkeypatch):
    """The 6,444 verified chats are eligible outside their weekly full check. One remains unresolved: only it is read
    again, although the feed moves on with every PARTIAL run (a chat's baseline is its own COMPLETE publication there)."""
    monkeypatch.setenv("CHAT_INCREMENTAL_RECONCILE_HOURS", "168")
    source = source_adapter.source
    feed, rounds, checks = [], [], []
    delta_source(source, feed, rounds, checks, latest_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
    source.messages.clear()
    source.chats.clear()
    start = datetime.now(timezone.utc)
    for i in range(6444):
        cid = next(key for key in (f"ok-{i}-{n}" for n in range(10))
                   if not _reconcile_due(key, start, None, start + timedelta(minutes=15)))
        source.chats.append({"id": cid, "topic": cid})
        source.messages[cid] = [{"id": f"msg-{i}", "body": {"content": "example"}, "attachments": []}]
    first = await legacy_scope(store)
    assert (await source_adapter.run(first, concurrency=6))["outcome"] == "complete"
    async def inventory(db, snapshot_id):
        rows = (await db.execute(text("""
            SELECT external_id, chat_version_id FROM snapshot_items_effective(:s)
            WHERE item_type='TEAMS_CHAT_MESSAGE'"""), {"s": snapshot_id})).all()
        assert len(rows) == len({key for key, _ in rows})
        return set(rows)

    async with store.factory.begin() as db:
        original = await inventory(db, first.snapshot_id)
        assert len(original) == 6444
        (await db.get(models.Snapshot, first.snapshot_id)).status = models.SnapshotStatus.COMPLETED

    async def refused(url):
        raise ChatGraphError("test refusal", status_code=403)

    source.resolve_file = refused
    source.chats.append({"id": "failed", "topic": "unresolved"})
    source.messages["failed"] = [{"id": "new", "body": {"content": "test"}, "attachments": [
        {"id": "file", "contentType": "reference", "contentUrl": "https://test.sharepoint.com/sites/a/file.pdf"}]}]
    link = (await delta_cursor(store, first.resource_id))["link"]
    for repeat in (1, 2):
        feed.append(set())
        source.message_calls.clear()
        checks.clear()
        scope = await store.new_scope()
        t = monotonic()
        result = await source_adapter.run(scope, concurrency=6)
        elapsed = monotonic() - t
        assert result["outcome"] == "partial" and "1 attachments unresolved" in result["failure_reason"]
        assert set(source.message_calls) == {"failed"} and len(set(checks)) == len(checks) == 6444
        async with store.factory.begin() as db:
            visible = await inventory(db, scope.snapshot_id)
            assert original <= visible and len(visible) <= 6445
            history = await db.scalars(select(models.ChatCaptureAttempt.evidence_history).where(
                models.ChatCaptureAttempt.snapshot_id == scope.snapshot_id))
            linked = sum("delta_unchanged_since_snapshot" in str(row) for row in history)
            # Refused on fewer than 3 runs, all within 48 h: open. Its answer is kept for the next run's count.
            (denied,) = (await db.scalars(select(models.ChatCaptureAttempt.evidence_history).where(
                models.ChatCaptureAttempt.snapshot_id == scope.snapshot_id, models.ChatCaptureAttempt.chat_id == "failed"))).all()
            errors = [e for entry in denied for e in entry.get("capture_errors") or ()]
            assert errors and {(e["graph_id"], e["status_code"], e.get("settled_as")) for e in errors} == {("file", 403, None)}
            assert not await db.scalar(select(func.count()).select_from(models.ChatItemVersion).where(
                models.ChatItemVersion.chat_id == "failed", models.ChatItemVersion.item_type == "CHAT_ATTACHMENT"))
            (await db.get(models.Snapshot, scope.snapshot_id)).status = models.SnapshotStatus.PARTIAL
        print(dict(repeat=repeat, seconds=round(elapsed, 3), probes=len(checks), linked=linked))
        saved = await delta_cursor(store, first.resource_id)
        assert linked == 6444 and saved["snapshot_id"] == str(scope.snapshot_id)
        assert rounds[-1] == link != saved["link"]   # resumed where the run before stopped
        link = saved["link"]


@pytest.mark.parametrize("count,copies", [(55404, 55403), (145963, 257)])
async def test_archive_gate_with_fresh_and_analyzed_rows(store, count, copies):
    """One synthetic receipt per identity. Copy receipts have an empty attachment manifest."""
    ledger = await capture(store)
    await observed_item(ledger)
    await ledger.classify(None)
    assert await ledger.commit_rows([content_row(store, ledger)])
    sid = ledger.fence.snapshot_id
    async with store.factory.begin() as db:
        await db.execute(text("""
            INSERT INTO snapshot_items(id,snapshot_id,tenant_id,external_id,parent_external_id,item_type,name,
                content_hash,content_size,blob_path,backend_id,metadata,backup_version,is_deleted)
            SELECT gen_random_uuid(),t.snapshot_id,t.tenant_id,'z'||lpad(g::text,7,'0'),t.parent_external_id,
                t.item_type,t.name,t.content_hash,t.content_size,t.blob_path,t.backend_id,t.metadata,t.backup_version,false
            FROM snapshot_items t CROSS JOIN generate_series(1,CAST(:n AS int)-1) g
            WHERE t.snapshot_id=:s AND t.external_id='i'"""), {"n": count, "s": sid})
        await db.execute(text("""
            INSERT INTO archive_item_work(snapshot_id,capture_generation,scope_key,scope_generation,external_id,
                location,folder_id,change_key,item_type,size,display_path,page_ordinal,state,receipt_item_id,receipt)
            SELECT a.snapshot_id,a.capture_generation,a.scope_key,a.scope_generation,i.external_id,a.location,
                a.folder_id,a.change_key,a.item_type,a.size,a.display_path,a.page_ordinal,'stored',i.id,
                CASE WHEN substring(i.external_id FROM 2)::int<=:nc THEN (a.receipt::jsonb ||
                  jsonb_build_object('kind','copy','attachments',jsonb_build_object('count',0,
                    'sha256','e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855')))::json
                ELSE a.receipt END
            FROM archive_item_work a JOIN snapshot_items i ON i.snapshot_id=a.snapshot_id AND i.external_id LIKE 'z%'
            WHERE a.snapshot_id=:s AND a.external_id='i'"""), {"nc": copies, "s": sid})
    for analyze in (False, True):
        if analyze:
            async with store.factory.begin() as db:
                await db.execute(text("ANALYZE archive_item_work, snapshot_items, archive_folder_work"))
        start = monotonic()
        async with store.factory.begin() as db:
            await db.execute(text("SET LOCAL statement_timeout='7s'"))
            snap = await db.get(models.Snapshot, sid)
            result = await archive_final_gate(db, snap, generation=ledger.generation)
            assert result["files_succeeded"] == count and result["files_failed"] == 0
        print(dict(rows=count, analyzed=analyze, seconds=round(monotonic() - start, 3)))
