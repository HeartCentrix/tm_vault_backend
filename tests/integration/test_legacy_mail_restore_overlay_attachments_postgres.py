"""Legacy mail restore (MAIL_RESTORE_V2 off) reads a message's attachments from its snapshot's inventory."""
import pytest

from tests.integration.test_mail_overlay_postgres import db, _load  # noqa: F401
from shared import models

pytestmark = pytest.mark.integration
OK = models.SnapshotStatus.COMPLETED


@pytest.mark.parametrize("source", ["inline", "mailbox", "corrupt"])
async def test_legacy_mail_restore_finds_base_attachments_of_an_overlay_owned_message(db, monkeypatch, source):
    """MAIL_RESTORE_V2 off: a message the overlay re-owns (moved/changed) keeps its attachment row in the base."""
    import base64
    import hashlib
    from shared import database
    from shared.storage.router import router
    from types import SimpleNamespace
    from sqlalchemy import select
    rid = await db.resource()
    base, _ = await db.snapshot(rid, OK, item_count=1)
    await db.item(base, "m", "EMAIL")
    inline = source == "inline"
    await db.item(base, "m::1", "EMAIL_ATTACHMENT", parent="m", name="a.txt", size=2,
                  blob=None if inline else "original/file", metadata=(
                      {"parent_item_id": "m", "inline_b64": base64.b64encode(b"hi").decode()} if inline else {}))
    # Other parents in the same source inventory must never be replayed for m.
    await db.item(base, "other::2", "EMAIL_ATTACHMENT", parent="other", name="other.txt",
                  metadata={"parent_item_id": "other", "inline_b64": "YWJj"})
    async with db.factory.begin() as session:
        row = await session.scalar(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == base, models.SnapshotItem.external_id == "m::1"))
        row.content_checksum = hashlib.sha256(b"hi").hexdigest()

    class Storage:
        def shard_for(self, tenant, resource):
            assert (tenant, resource) == (str(db.tenant), str(rid))
            return self

        async def download(self, container, path):
            assert path == "original/file"
            if container.startswith("backup-mailbox-"):
                return b"no" if source == "corrupt" else b"hi"

    monkeypatch.setattr(database, "async_session_factory", db.factory)
    monkeypatch.setattr(router, "_backends", {str(db.backend): Storage()})
    overlay, _ = await db.snapshot(rid, OK, item_count=1, overlay_base_id=base)
    await db.item(overlay, "m", "EMAIL", folder="Archive", metadata={"raw": {"subject": "s"}, "attachments_skipped": "prior_skip"})
    posted = []

    class Graph:
        async def json_create_non_draft_message(self, *a):
            return "new"

        async def patch_sender_extended_properties(self, *a, **k):
            pass

        async def patch_original_timestamps(self, *a, **k):
            pass

        async def post_small_attachment(self, user, mid, body):
            posted.append((body["name"], base64.b64decode(body["contentBytes"])))

    restore = _load("retention_fold_restore", "workers/restore-worker/main.py")
    worker = restore.RestoreWorker.__new__(restore.RestoreWorker)
    worker.worker_id = "t"
    async with db.factory() as session:
        item = (await session.execute(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == overlay))).scalar_one()
        failed = await worker._restore_email_to_mailbox(
            Graph(), SimpleNamespace(external_id="u", type=SimpleNamespace(value="MAILBOX")), item, session)
    assert failed == restore.MailAttachmentResult(int(source == "corrupt"), False)
    assert posted == ([] if source == "corrupt" else [("a.txt", b"hi")])
