"""An earlier attachment skip must get one fresh folder read on upgrade."""

import pytest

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
    return await worker._record_mail_bootstrap_origin(
        snapshot, dict(tokens or TOKENS), TOKENS.keys(), cursor_read_ok=True)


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
async def test_prior_skip_reopens_only_that_folder_even_on_redelivery(db, monkeypatch, bw, reason):
    rid = await db.resource()
    prior = await legacy(db, rid, reason)
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == {"sent": "keep"}
    again = {"inbox": "sibling-cursor", "sent": "current"}
    assert await plan(db, monkeypatch, bw, target, again) == {"sent": "current"}
    async with db.factory() as session:
        assert (await session.get(models.Snapshot, prior)).extra_data["mail_attachments_skipped"] == {reason: 1}
        assert (await session.get(models.Snapshot, target)).extra_data["mail_bootstrap_origin"]["cursor_free"] is False


@pytest.mark.parametrize("case", ["overlay", "copy", "reuse"])
async def test_skip_survives_pre_upgrade_history(db, monkeypatch, bw, case):
    rid = await db.resource()
    prior = await legacy(db, rid)
    if case == "overlay":
        await db.snapshot(rid, COMPLETE, overlay_base_id=prior)
    elif case == "copy":
        copied, _ = await db.snapshot(rid, COMPLETE)
        await message(db, copied, skip="attachment_list_empty")
    else:
        await db.snapshot(rid, COMPLETE, reuse_of_snapshot_id=prior, reuse_chain_root_id=prior)
    other, _ = await db.snapshot(await db.resource())
    assert await plan(db, monkeypatch, bw, other) == TOKENS
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == {"sent": "keep"}


@pytest.mark.parametrize("mid,version,retry", [("miss", "one", False), ("miss", "two", True),
                                                ("new", "one", True)])
async def test_repeat_refusal_stops_but_new_skip_gets_its_own_retry(db, monkeypatch, bw, mid, version, retry):
    rid = await db.resource()
    await legacy(db, rid)
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == {"sent": "keep"}
    await message(db, target, mid, version)
    async with db.factory.begin() as session:
        reasons = {mid: "attachment_list_404"}
        assert await skip_message_attachments(session, target, reasons) == {"attachment_list_404": 1}
        assert await skip_message_attachments(session, target, reasons) == {}
        (await session.get(models.Snapshot, target)).status = COMPLETE
    later, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, later) == ({"sent": "keep"} if retry else TOKENS)


async def test_current_skip_queued_once_without_changing_current_turn(db, monkeypatch, bw):
    rid = await db.resource()
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == TOKENS
    await message(db, target)
    async with db.factory.begin() as session:
        await skip_message_attachments(session, target, {"miss": "attachment_list_empty"})
    assert await plan(db, monkeypatch, bw, target) == TOKENS
    async with db.factory.begin() as session:
        (await session.get(models.Snapshot, target)).status = COMPLETE
    later, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, later) == {"sent": "keep"}


@pytest.mark.parametrize("checkpoint", [None, "mail_drained_folders", "copy_mail_checkpoint_tokens"])
async def test_partial_only_consumes_rechecks_with_a_durable_folder_receipt(db, monkeypatch, bw, checkpoint):
    rid = await db.resource()
    prior = await legacy(db, rid)
    retry, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, retry) == {"sent": "keep"}
    async with db.factory.begin() as session:
        row = await session.get(models.Snapshot, retry)
        row.overlay_base_id = prior
        row.status = models.SnapshotStatus.PARTIAL
        if checkpoint:
            value = {"fresh": True, "token": "stored"} if checkpoint == "mail_drained_folders" else "stored"
            row.extra_data = {**row.extra_data, checkpoint: {"inbox": value}}
    later, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, later) == (TOKENS if checkpoint else {"sent": "keep"})


async def test_overlay_removal_does_not_hide_new_skip_with_same_id(db, monkeypatch, bw):
    rid = await db.resource()
    base = await legacy(db, rid)
    overlay, _ = await db.snapshot(rid, COMPLETE, overlay_base_id=base)
    await message(db, overlay, "remaining", skip="attachment_list_empty")
    async with db.factory.begin() as session:
        session.add(models.SnapshotOverlayRemoval(snapshot_id=overlay, item_type="EMAIL", external_id="miss"))
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == {"sent": "keep"}
    await message(db, target)
    async with db.factory.begin() as session:
        await skip_message_attachments(session, target, {"miss": "attachment_list_empty"})
        (await session.get(models.Snapshot, target)).status = COMPLETE
    later, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, later) == {"sent": "keep"}


async def test_parallel_shards_keep_both_folders_and_ignore_rolled_back_skips(db, monkeypatch, bw):
    import asyncio
    rid = await db.resource()
    target, _ = await db.snapshot(rid)
    assert await plan(db, monkeypatch, bw, target) == TOKENS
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
    assert await plan(db, monkeypatch, bw, later) == {}
