"""Each incremental retries unresolved mail once without resetting folder cursors."""

import pytest
from sqlalchemy import select

from shared import models
from shared.mail_turn_resume import skip_message_attachments
from test_mail_overlay_postgres import db
from test_copy_worker_handoff_postgres import bw

pytestmark = pytest.mark.integration
COMPLETE = models.SnapshotStatus.COMPLETED
TOKENS = {"inbox": "old-delta", "sent": "keep"}


async def plan(db, monkeypatch, bw, sid, tokens=None):
    monkeypatch.setattr(bw, "async_session_factory", db.factory)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "recheck-test"
    async with db.factory() as session:
        snapshot = await session.get(models.Snapshot, sid)
    retry = {}
    assert await worker._record_mail_bootstrap_origin(
        snapshot, dict(tokens or TOKENS), TOKENS.keys(), cursor_read_ok=True, recheck=retry
    ) == (tokens or TOKENS)
    return retry.get("messages", {})


async def stage(db, sid, folders=TOKENS, removed=()):
    from shared.mail_snapshot_reuse import stage_attachment_rechecks
    async with db.factory.begin() as session:
        row = await session.get(models.Snapshot, sid)
        state = row.extra_data["mail_attachment_recheck"]
        messages = await stage_attachment_rechecks(session, row, state, folders, removed)
        return {m.external_id: m.extra_data for m in messages}


async def message(db, sid, mid="miss", version="one", folder="inbox", skip=None):
    meta = {"raw": {"id": mid, "parentFolderId": folder, "changeKey": version, "hasAttachments": True}}
    if skip:
        meta["attachments_skipped"] = skip
    await db.item(sid, mid, metadata=meta)


async def legacy(db, rid, reason="attachment_list_empty"):
    prior, _ = await db.snapshot(rid, COMPLETE)
    await message(db, prior, skip=reason)
    async with db.factory.begin() as session:
        row = await session.get(models.Snapshot, prior)
        row.extra_data = {"mail_attachment_gaps_tracked": True, "mail_attachments_skipped": {reason: 1}}
    return prior


@pytest.mark.parametrize("reason", ["attachment_list_empty", "attachment_list_404", "cid_not_in_mime",
                                    "source_gone_404", "mime_refused_403"])
async def test_prior_skip_targets_one_parent_and_keeps_folder_cursors_on_redelivery(db, monkeypatch, bw, reason):
    rid = await db.resource()
    prior = await legacy(db, rid, reason)
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == {"miss": "inbox"}
    again = {"inbox": "sibling-cursor", "sent": "current"}
    assert await plan(db, monkeypatch, bw, target, again) == {"miss": "inbox"}
    async with db.factory() as session:
        assert (await session.get(models.Snapshot, prior)).extra_data["mail_attachments_skipped"] == {reason: 1}
        assert (await session.get(models.Snapshot, target)).extra_data["mail_bootstrap_origin"]["cursor_free"] is False


@pytest.mark.parametrize("case", ["overlay", "copy", "reuse", "one-shot"])
async def test_skip_survives_pre_upgrade_history(db, monkeypatch, bw, case):
    rid = await db.resource()
    prior = await legacy(db, rid)
    if case == "overlay":
        await db.snapshot(rid, COMPLETE, overlay_base_id=prior)
    elif case == "copy":
        copied, _ = await db.snapshot(rid, COMPLETE)
        await message(db, copied, skip="attachment_list_empty")
    elif case == "one-shot":
        async with db.factory.begin() as session:
            row = await session.get(models.Snapshot, prior)
            row.extra_data = {**row.extra_data, "mail_attachment_recheck": {"folders": ["inbox"]}}
        ptr, _ = await db.snapshot(rid, COMPLETE, reuse_of_snapshot_id=prior, reuse_chain_root_id=prior)
        async with db.factory.begin() as session:
            (await session.get(models.Snapshot, ptr)).extra_data = {"mail_attachment_recheck": {}}
    else:
        await db.snapshot(rid, COMPLETE, reuse_of_snapshot_id=prior, reuse_chain_root_id=prior)
    other, _ = await db.snapshot(await db.resource())
    assert await plan(db, monkeypatch, bw, other) == {}
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == {"miss": "inbox"}


@pytest.mark.parametrize("mid,version", [("miss", "one"), ("miss", "two"), ("new", "one")])
async def test_every_skipped_message_stays_due_even_if_unchanged(db, monkeypatch, bw, mid, version):
    rid = await db.resource()
    await legacy(db, rid)
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == {"miss": "inbox"}
    await message(db, target, mid, version)
    async with db.factory.begin() as session:
        reasons = {mid: "attachment_list_404"}
        assert await skip_message_attachments(session, target, reasons) == {"attachment_list_404": 1}
        assert await skip_message_attachments(session, target, reasons) == {}
        (await session.get(models.Snapshot, target)).status = COMPLETE
    later, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, later) == {mid: "inbox"}


async def test_missing_then_readable_does_not_loop_or_reopen_after_success(db, monkeypatch, bw):
    from shared.mail_snapshot_reuse import reuse_unchanged_mail_snapshot
    rid = await db.resource()
    first = await legacy(db, rid)
    await message(db, first, "healthy")
    for turn in range(4):
        retry, job = await db.snapshot(rid)
        assert await plan(db, monkeypatch, bw, retry) == {"miss": "inbox"}
        assert not await stage(db, retry, {"sent"})
        claimed = await stage(db, retry)
        assert list(claimed) == ["miss"]
        assert "attachments_skipped" not in claimed["miss"]
        assert await stage(db, retry) == claimed  # crash before the request
        async with db.factory.begin() as session:
            assert not await reuse_unchanged_mail_snapshot(
                session, resource_id=rid, target_snapshot_id=retry, current_job_id=job)
            if turn < 3:
                assert await skip_message_attachments(session, retry, {"miss": "attachment_list_empty"})
        if turn == 3:
            await db.item(retry, "miss::file", "EMAIL_ATTACHMENT", parent="miss")
        assert await stage(db, retry) == {}  # redelivery after the durable result
        async with db.factory.begin() as session:
            (await session.get(models.Snapshot, retry)).status = COMPLETE
    clean, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, clean) == {}


async def test_a_refusal_without_a_proven_cause_points_to_microsofts_answer_until_it_is_asked_again(db, monkeypatch, bw):
    rid = await db.resource()
    target, _ = await db.snapshot(rid)
    await message(db, target)
    await message(db, target, "gone")
    async with db.factory.begin() as session:
        assert await skip_message_attachments(session, target, {"miss": "mime_refused_400", "gone": "source_gone_404"},
                                              {"miss": "0123456789ab"}) == {"mime_refused_400": 1, "source_gone_404": 1}
        (await session.get(models.Snapshot, target)).status = COMPLETE
    async with db.factory() as session:
        held = {i.external_id: i.extra_data for i in await session.scalars(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == target))}
    assert held["miss"]["providerError"] == "0123456789ab" and "providerError" not in held["gone"]
    later, _ = await db.snapshot(rid)
    assert set(await plan(db, monkeypatch, bw, later)) == {"miss", "gone"}
    claimed = await stage(db, later)
    assert set(claimed) == {"miss", "gone"} and not any("providerError" in meta for meta in claimed.values())


async def test_current_skip_queued_once_without_changing_current_turn(db, monkeypatch, bw):
    rid = await db.resource()
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == {}
    await message(db, target)
    async with db.factory.begin() as session:
        await skip_message_attachments(session, target, {"miss": "attachment_list_empty"})
    assert await plan(db, monkeypatch, bw, target) == {}
    async with db.factory.begin() as session:
        (await session.get(models.Snapshot, target)).status = COMPLETE
    later, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, later) == {"miss": "inbox"}


@pytest.mark.parametrize("checkpoint", [None, "mail_drained_folders", "copy_mail_checkpoint_tokens"])
async def test_folder_receipt_alone_cannot_close_partial_attachment_retry(db, monkeypatch, bw, checkpoint):
    rid = await db.resource()
    prior = await legacy(db, rid)
    retry, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, retry) == {"miss": "inbox"}
    async with db.factory.begin() as session:
        row = await session.get(models.Snapshot, retry)
        row.overlay_base_id = prior
        row.status = models.SnapshotStatus.PARTIAL
        if checkpoint:
            value = {"fresh": True, "token": "stored"} if checkpoint == "mail_drained_folders" else "stored"
            row.extra_data = {**row.extra_data, checkpoint: {"inbox": value}}
    later, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, later) == {"miss": "inbox"}


async def test_overlay_removal_does_not_hide_new_skip_with_same_id(db, monkeypatch, bw):
    rid = await db.resource()
    base = await legacy(db, rid)
    overlay, _ = await db.snapshot(rid, COMPLETE, overlay_base_id=base)
    await message(db, overlay, "remaining", skip="attachment_list_empty")
    async with db.factory.begin() as session:
        session.add(models.SnapshotOverlayRemoval(snapshot_id=overlay, item_type="EMAIL", external_id="miss"))
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == {"remaining": "inbox"}
    await message(db, target)
    async with db.factory.begin() as session:
        await skip_message_attachments(session, target, {"miss": "attachment_list_empty"})
        (await session.get(models.Snapshot, target)).status = COMPLETE
    later, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, later) == {"miss": "inbox"}


async def test_parallel_shards_keep_both_folders_and_ignore_rolled_back_skips(db, monkeypatch, bw):
    import asyncio
    rid = await db.resource()
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == {}
    for fid in TOKENS:
        await message(db, target, fid, folder=fid)

    async def record(fid):
        async with db.factory.begin() as session:
            return await skip_message_attachments(session, target, {fid: "attachment_list_empty"})

    async with db.factory() as session:
        await skip_message_attachments(session, target, {"sent": "cid_not_in_mime"})
        await session.rollback()
    assert await asyncio.gather(*(record(fid) for fid in TOKENS)) == [{"attachment_list_empty": 1}] * 2
    async with db.factory.begin() as session:
        row = await session.get(models.Snapshot, target)
        assert row.extra_data["mail_attachments_skipped"] == {"attachment_list_empty": 2}
        row.status = COMPLETE
    later, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, later) == {"inbox": "inbox", "sent": "sent"}


async def test_never_restore_deleted_or_superseded_parent(db, monkeypatch, bw):
    rid = await db.resource()
    await legacy(db, rid)
    target, _ = await db.snapshot(rid)
    await plan(db, monkeypatch, bw, target)
    assert not await stage(db, target, removed={"miss"})
    await message(db, target, version="two")
    assert not await stage(db, target)
    async with db.factory() as session:
        from sqlalchemy import select
        row = await session.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == target))
        assert row.extra_data["raw"]["changeKey"] == "two"


async def test_body_and_blob_receipt_survive_recheck_without_mutating_history(db, monkeypatch, bw):
    from sqlalchemy import select
    rid = await db.resource()
    prior = await legacy(db, rid)
    async with db.factory.begin() as session:
        row = await session.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == prior))
        row.extra_data = {**row.extra_data, "raw": {**row.extra_data["raw"], "body": {"content": "a\0b"}}}
        row.blob_path = "stored/body"
        row.content_checksum = "c" * 64
    target, _ = await db.snapshot(rid)
    await plan(db, monkeypatch, bw, target)
    staged = await stage(db, target)
    assert staged["miss"]["raw"]["body"]["content"] == "a\0b"
    async with db.factory() as session:
        before = await session.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == prior))
        after = await session.scalar(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == target))
        assert before.extra_data["attachments_skipped"] == "attachment_list_empty"
        assert after.blob_path == before.blob_path and after.content_checksum == before.content_checksum
        assert "attachments_skipped" not in after.extra_data


async def test_durable_child_wins_over_stale_marker(db, monkeypatch, bw):
    rid = await db.resource()
    prior = await legacy(db, rid)
    await db.item(prior, "miss::a", "EMAIL_ATTACHMENT", parent="miss")
    target, _ = await db.snapshot(rid)
    await plan(db, monkeypatch, bw, target)
    assert not await stage(db, target)


async def test_interrupted_retry_remains_due_without_an_attachment_receipt(db, monkeypatch, bw):
    rid = await db.resource()
    await legacy(db, rid)
    first, _ = await db.snapshot(rid)
    await plan(db, monkeypatch, bw, first)
    assert list(await stage(db, first)) == ["miss"]
    async with db.factory.begin() as session:
        (await session.get(models.Snapshot, first)).status = models.SnapshotStatus.PARTIAL
    again, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, again) == {"miss": "inbox"}
    assert list(await stage(db, again)) == ["miss"]


@pytest.mark.parametrize("moved", ["lease", "resource"])
async def test_retry_requires_current_lease_and_same_resource(db, monkeypatch, bw, moved):
    from shared.mail_snapshot_reuse import stage_attachment_rechecks
    rid = await db.resource()
    await legacy(db, rid)
    target, _ = await db.snapshot(rid)
    await plan(db, monkeypatch, bw, target)
    async with db.factory() as session:
        snapshot = await session.get(models.Snapshot, target)
    selected = snapshot.extra_data["mail_attachment_recheck"]
    if moved == "lease":
        async with db.factory.begin() as session:
            (await session.get(models.Snapshot, target)).lease_token += 1
    else:
        selected["source"] = str(await legacy(db, await db.resource()))
    async with db.factory() as session:
        with pytest.raises(RuntimeError, match="lost its snapshot or source"):
            await stage_attachment_rechecks(session, snapshot, selected, TOKENS, set())
    assert not await db.effective(target)
