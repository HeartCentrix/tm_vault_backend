"""Verify event files, legacy repair and recovery through real worker settlement."""
import asyncio
import base64
import hashlib
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import select

import test_chat_catalogue_postgres as catalogue
import test_copy_worker_handoff_postgres as handoff
from shared import copy_workflow, database, models
from shared.graph_batch import BatchResponse
from shared.provider_runtime import ProviderWorkRunner
from shared.storage.router import router

store = catalogue.store
bw = handoff.bw
pytestmark = pytest.mark.integration



class Calendar:
    GRAPH_URL = "https://graph.test/v1.0"
    delta = GRAPH_URL + "/users/member/calendarView/delta"

    def __init__(self):
        self.requests = []
        self.files = []
        self.revision = "first"

    async def _get(self, url, params=None):
        assert url.endswith("/calendars")
        return {"value": [{"id": "cal", "name": "Calendar", "isDefaultCalendar": True}]}

    async def _iter_pages(self, url, params=None):
        event = {"id": "event", "subject": "Event", "type": "singleInstance",
                 "hasAttachments": False, "changeKey": self.revision}
        if url.startswith(self.delta):
            self.requests.append(url)
            changed = not url.endswith("?token=" + self.revision)
            yield {"value": [event] if changed else [],
                   "@odata.deltaLink": self.delta + "?token=" + self.revision}
            return
        assert "/events?" in url
        if "$expand=" in url:
            event["attachments"] = [{"id": "file", "isInline": True}]
        yield {"value": [event]}

    async def list_event_attachments(self, mailbox, event_id, *, calendar_id):
        assert (mailbox, event_id, calendar_id) == ("member", "event", "cal")
        self.files.append(self.revision)
        return [{"id": "file", "@odata.type": "#microsoft.graph.fileAttachment", "name": "part.png",
                 "isInline": True, "contentId": "image", "size": len(self.revision),
                 "contentBytes": base64.b64encode(self.revision.encode()).decode()}]


async def test_event_repair_does_not_advance_on_failed_upload(store, bw, monkeypatch):
    monkeypatch.setenv("PROVIDER_WORK_ENABLED", "true")
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    # Progress updates import the factory at call time. Keep them on this test loop and schema.
    monkeypatch.setattr(database, "async_session_factory", store.factory)
    monkeypatch.setattr(copy_workflow, "async_session_factory", store.factory)
    monkeypatch.setattr(router, "_active_backend_id", str(store.backend))
    async with store.factory.begin() as db:
        resource = await db.get(models.Resource, store.resource)
        resource.type = models.ResourceType.USER_CALENDAR
        resource.extra_data = {"user_id": "member"}
        resource.status = models.ResourceStatus.ACTIVE

    graph = Calendar()
    uploads = {}
    fail = False

    async def upload(container, path, payload, shard, **kwargs):
        if fail:
            return {"success": False}
        uploads[path] = payload
        return {"success": True}

    monkeypatch.setattr(bw.azure_storage_manager, "get_shard_for_resource", lambda *_: object())
    monkeypatch.setattr(bw, "upload_blob_with_retry", upload)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "calendar-recovery"
    worker._heartbeat = None
    worker.audit_logger = SimpleNamespace(log=AsyncMock())
    worker.get_graph_client = AsyncMock(return_value=graph)
    runner = ProviderWorkRunner(store.factory, worker.resume_provider_work, worker._settle_provider_parent)

    async def capture(kind, outcome, token, *, stored):
        job_id = uuid4()
        async with store.factory.begin() as db:
            db.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=store.tenant,
                              resource_id=store.resource, status=models.JobStatus.RUNNING))
        async with asyncio.timeout(10):
            intake = await worker.process_backup_message({
                "jobId": str(job_id), "tenantId": str(store.tenant),
                "resourceId": str(store.resource), "type": kind,
            })
            assert intake["provider_waiting"]
            await runner.run_once()
            assert await runner.run_once() is None
        async with store.factory() as db:
            job = await db.get(models.Job, job_id)
            snapshot = (await db.scalars(select(models.Snapshot).where(
                models.Snapshot.job_id == job_id))).one()
            work = (await db.scalars(select(models.ProviderWork).where(
                models.ProviderWork.job_id == job_id))).one()
            assert job.status.value == snapshot.status.value == work.state == outcome
            assert not work.parent_settle_pending

            items = list(await db.scalars(select(models.SnapshotItem).where(
                models.SnapshotItem.snapshot_id == snapshot.id)))
            meta = (await db.get(models.Resource, store.resource)).extra_data
            assert meta["calendar_delta_tokens"] == {"cal": graph.delta + "?token=" + token}
            assert not meta.get("calendar_delta_tokens_pending")
            if not stored:
                assert not items
                return
            assert len(items) == 2
            event, file = sorted(items, key=lambda row: row.item_type)
            assert event.item_type == "CALENDAR_EVENT"
            assert event.extra_data["event_attachments_checked"] is True
            assert event.extra_data["event_attachment_ids"] == ["file"]
            assert event.extra_data["raw"]["changeKey"] == token
            assert file.item_type == "EVENT_ATTACHMENT"
            assert file.parent_external_id == event.external_id
            assert file.backend_id == store.backend
            assert file.extra_data["content_id"] == "image"
            assert file.extra_data["is_inline"] is True
            assert uploads[file.blob_path] == token.encode()
            assert file.content_checksum == hashlib.sha256(token.encode()).hexdigest()
            return event.id

    original = await capture("FULL", "COMPLETED", "first", stored=True)
    # An older build saved only the revision. The next delta can be empty.
    async with store.factory.begin() as db:
        event = await db.get(models.SnapshotItem, original)
        event.extra_data = {"raw": event.extra_data["raw"]}
    await capture("INCREMENTAL", "COMPLETED", "first", stored=True)
    await capture("INCREMENTAL", "COMPLETED", "first", stored=False)
    graph.revision = "second"
    fail = True
    await capture("INCREMENTAL", "PARTIAL", "first", stored=False)
    fail = False
    await capture("INCREMENTAL", "COMPLETED", "second", stored=True)
    assert graph.requests[3:] == [graph.delta + "?token=first"] * 2
    assert graph.files == ["first", "first", "second", "second"]


class LinkCalendar(Calendar):
    """The event has a file and a link to a OneDrive file; v1.0 lists the link without its address."""
    asked = ()

    async def list_event_attachments(self, mailbox, event_id, *, calendar_id):
        return [*await super().list_event_attachments(mailbox, event_id, calendar_id=calendar_id),
                {"id": "ref", "@odata.type": "#microsoft.graph.referenceAttachment", "name": "plan.docx", "size": 576}]

    async def batch(self, requests, *, beta=False):
        self.asked += (beta, *(r.url.split("?")[0] for r in requests))
        return {r.id: BatchResponse(r.id, 200, {}, {"value": [{"id": "file"}, {
            "id": "ref", "sourceUrl": "https://x/plan.docx", "providerType": "oneDriveBusiness"}]}) for r in requests}


async def test_an_event_with_a_link_attachment_is_stored_whole_and_older_backups_catch_up(store, bw, monkeypatch):
    """Such an event was left out of the backup, its files too, and the run was PARTIAL every time. Older
    builds stored the event and the link attachment's name."""
    monkeypatch.setenv("PROVIDER_WORK_ENABLED", "false")
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    monkeypatch.setattr(router, "_active_backend_id", str(store.backend))
    monkeypatch.setattr(bw.azure_storage_manager, "get_shard_for_resource", lambda *_: object())
    monkeypatch.setattr(bw, "upload_blob_with_retry", AsyncMock(return_value={"success": True}))
    async with store.factory.begin() as db:
        resource = await db.get(models.Resource, store.resource)
        resource.type, resource.status = models.ResourceType.USER_CALENDAR, models.ResourceStatus.ACTIVE
        resource.extra_data = {"user_id": "member"}
    graph = LinkCalendar()
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id, worker._heartbeat = "calendar-links", None
    worker.audit_logger = SimpleNamespace(log=AsyncMock())
    worker.get_graph_client = AsyncMock(return_value=graph)

    async def capture(kind):
        job_id = uuid4()
        async with store.factory.begin() as db:
            db.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=store.tenant,
                              resource_id=store.resource, status=models.JobStatus.RUNNING))
        await worker.process_backup_message({"jobId": str(job_id), "tenantId": str(store.tenant),
                                             "resourceId": str(store.resource), "type": kind})
        async with store.factory() as db:
            snapshot = (await db.scalars(select(models.Snapshot).where(models.Snapshot.job_id == job_id))).one()
            assert snapshot.status == models.SnapshotStatus.COMPLETED, snapshot.extra_data
            return {row.external_id: row for row in await db.scalars(
                select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == snapshot.id))}

    def whole(rows):
        link = rows["event::ref"]
        return (set(rows) == {"event", "event::file", "event::ref"} and link.blob_path is None and link.name == "plan.docx"
                and link.extra_data["source_url"] == "https://x/plan.docx"
                and link.extra_data["link"] == {"providerType": "oneDriveBusiness"})
    first = await capture("FULL")
    assert whole(first) and graph.asked == (True, "/users/member/events/event/attachments")
    async with store.factory.begin() as db:   # as an older build stored them
        event, link = [await db.get(models.SnapshotItem, first[k].id) for k in ("event", "event::ref")]
        event.extra_data = {"raw": event.extra_data["raw"]}
        link.extra_data = {"parent_item_id": "event", "attachment_kind": "#microsoft.graph.referenceAttachment", "source_url": None}
    assert whole(await capture("INCREMENTAL"))
    assert await capture("INCREMENTAL") == {} and len(graph.asked) == 4


async def test_expiry_and_throttling_leave_siblings_and_newer_owners_alone(store, bw, monkeypatch):
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    # Progress updates import the factory at call time. Keep them on this test loop and schema.
    monkeypatch.setattr(database, "async_session_factory", store.factory)
    owner = bw.pending_cursor_owner_key(bw.CALENDAR_DELTA_TOKENS_PENDING_KEY)
    other = str(uuid4())
    async with store.factory.begin() as db:
        row = await db.get(models.Resource, store.resource)
        row.extra_data = {
            "calendar_delta_tokens": {"old": "expired", "current": "new"},
            "calendar_delta_tokens_pending": {"current": "pending"}, owner: other,
            "calendar_events_swept_at": {"retry": "old", "current": "keep"},
            "calendar_subcalendar_fetched_at": {"retry": "old"},
        }
    await bw._stage_calendar_state(
        store.resource, uuid4(), {"old": "expired", "current": "stale"}, {"old", "current"},
        retry_calendars={"retry"}, incomplete=True, deltas={"old": "incomplete"},
        sub_fetched={"retry": "ignore"}, swept={"retry": "ignore"},
    )
    async with store.factory() as db:
        meta = (await db.get(models.Resource, store.resource)).extra_data
        assert meta["calendar_delta_tokens"] == {"current": "new"}
        assert meta["calendar_delta_tokens_pending"] == {"current": "pending"}
        assert meta[owner] == other
        assert meta["calendar_events_swept_at"] == {"current": "keep"}
        assert meta["calendar_subcalendar_fetched_at"] == {}


async def test_replayed_attachment_must_match_the_committed_file(store, bw):
    scope = await store.new_scope()
    row = dict(snapshot_id=scope.snapshot_id, tenant_id=store.tenant, backend_id=store.backend,
               item_type="EVENT_ATTACHMENT", name="image.png", external_id="event::attachment",
               blob_path="original", content_size=4, content_checksum=hashlib.sha256(b"same").hexdigest())
    async with store.factory() as db:
        await bw._bulk_upsert_snapshot_items(db, [row])
        # A replay may upload the same bytes under a new timestamped path.
        await bw._bulk_upsert_snapshot_items(db, [dict(row, blob_path="retry")])
        changed = dict(row, content_checksum=hashlib.sha256(b"diff").hexdigest())
        with pytest.raises(RuntimeError, match="event attachment replay"):
            await bw._bulk_upsert_snapshot_items(db, [changed])
        await db.rollback()
        original = (await db.scalars(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == scope.snapshot_id))).one()
        assert original.content_checksum == row["content_checksum"]
        assert original.blob_path == "original"
