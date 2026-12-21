"""Microsoft 365 download audit and Activity round trips without live storage."""
from datetime import datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest
from shared import models
from test_file_download_s3_postgres import drive, _load, fetch, DOCX
from test_azure_download_audit_postgres import USER, send_body
from test_job_cancel_busy_archive_postgres import js

pytestmark = pytest.mark.integration


async def check_feed(drive, monkeypatch, sid, status, family="FILE"):
    audit = _load("download_audit_api", "services/audit-service/main.py")
    monkeypatch.setattr(audit, "async_session_factory", drive.factory)
    first, last = drive.audits
    assert first["action"] == family + "_DOWNLOAD_STARTED"
    assert first["outcome"] == "IN_PROGRESS"
    terminal, outcome = {
        "Done": ("_DOWNLOADED", "SUCCESS"), "Failed": ("_DOWNLOAD_FAILED", "FAILURE"),
        "Canceled": ("_DOWNLOAD_CANCELLED", "CANCELLED"),
    }[status]
    assert last["action"] == family + terminal and last["outcome"] == outcome
    assert first["details"]["download_id"] == last["details"]["download_id"]
    for event in drive.audits:
        assert event["actor_id"] == USER["id"] and event["actor_email"] == USER["email"]
        assert event["resource_id"] == str(drive.resource)
        assert event["tenant_id"] == str(drive.tenant)
        assert event["snapshot_id"] == str(sid)
        assert event["resource_type"] == "USER_ONEDRIVE"
        await audit.create_audit_event(event)
    for group in ("batch", "job"):
        params = dict(tenantId=str(drive.tenant), serviceType="m365", operation="DOWNLOAD",
                      start_date=None, end_date=None, status=None, group=group, page=1, size=10)
        data = await audit.list_activities(**params)
        row, = data["items"]
        assert row["actorEmail"] == USER["email"]
        assert row["status"] == status and row["finish_time"] and data["total"] == 1
        for override in ({"serviceType": "azure"}, {"tenantId": str(uuid4())}, {"status": "In Progress"}):
            assert (await audit.list_activities(**{**params, **override}))["total"] == 0


@pytest.mark.parametrize("item_type", ["ONEDRIVE_FILE", "SHAREPOINT_FILE", "EMAIL_ATTACHMENT",
                                       "CHAT_ATTACHMENT", "ONENOTE_RESOURCE", "FILE_VERSION"])
async def test_file_download(drive, monkeypatch, item_type):
    sid = await drive.snapshot(5)
    item = await drive.item(sid, "doc", item_type, DOCX, {})
    async with drive.factory() as db:
        await drive.api.snapshot_item_content(str(sid), str(item), False, db, USER)
    assert not drive.audits
    response = await fetch(drive, sid, item, USER)
    assert response.status_code == 200 and response.content == DOCX
    await check_feed(drive, monkeypatch, sid, "Done")
    assert drive.audits[-1]["details"]["byteSize"] == len(DOCX)
    assert drive.audits[-1]["details"]["itemId"] == str(item)


@pytest.mark.parametrize("kind", ["EMAIL_ATTACHMENT", "CHAT_ATTACHMENT"])
async def test_missing_attachment_is_not_a_successful_json_download(drive, monkeypatch, kind):
    sid = await drive.snapshot(5)
    item = await drive.item(sid, "missing", kind, None, {})
    response = await fetch(drive, sid, item, USER)
    assert response.status_code == 502
    await check_feed(drive, monkeypatch, sid, "Failed")


async def test_interrupted_file_download(drive, monkeypatch):
    sid = await drive.snapshot(5)
    item = await drive.item(sid, "doc", "FILE", DOCX, {})
    async with drive.factory() as db:
        response = await drive.api.snapshot_item_content(str(sid), str(item), True, db, USER)
        assert [e["outcome"] for e in drive.audits] == ["IN_PROGRESS"]
        with pytest.raises(BrokenPipeError):
            await send_body(response, disconnect=True)
    await check_feed(drive, monkeypatch, sid, "Canceled")


async def test_export_transfer_scoped_to_downloader_with_no_probe_duplicates(drive, js, monkeypatch):
    sid = await drive.snapshot(5)
    jid = uuid4()
    async with drive.factory.begin() as db:
        db.add(models.Job(id=jid, tenant_id=drive.tenant, resource_id=drive.resource,
            type=models.JobType.EXPORT, status=models.JobStatus.COMPLETED, completed_at=datetime.utcnow(),
            spec={"snapshotIds": [str(sid)], "userId": str(uuid4())},
            result={"container": "exports", "blob_path": "export.zip"}))
    from shared.azure_storage import azure_storage_manager

    async def head(*args):
        return {"size": len(DOCX)}

    async def read(*args):
        yield DOCX

    monkeypatch.setattr(azure_storage_manager, "get_default_shard",
                        lambda: SimpleNamespace(head_blob=head, download_blob_stream=read))
    downloader = {**USER, "tenant_ids": [str(drive.tenant)], "roles": ["RESTORE_OPERATOR"]}
    async with drive.factory() as db:
        await js.download_export_zip(str(jid), db, downloader, probe=True)
        assert not drive.audits
        await send_body(await js.download_export_zip(str(jid), db, downloader))
    await check_feed(drive, monkeypatch, sid, "Done", "EXPORT")
    assert drive.audits[-1]["job_id"] == str(jid)


async def test_unfinished_export(drive, js, monkeypatch):
    sid = await drive.snapshot(5)
    jid = uuid4()
    async with drive.factory.begin() as db:
        db.add(models.Job(id=jid, tenant_id=drive.tenant, resource_id=drive.resource,
                          type=models.JobType.EXPORT, status=models.JobStatus.RUNNING,
                          spec={"snapshotIds": [str(sid)]}))
    downloader = {**USER, "tenant_ids": [str(drive.tenant)], "roles": ["RESTORE_OPERATOR"]}
    async with drive.factory() as db:
        with pytest.raises(js.HTTPException) as exc:
            await js.download_export_zip(str(jid), db, downloader)
    assert exc.value.status_code == 409
    await check_feed(drive, monkeypatch, sid, "Failed", "EXPORT")
    assert drive.audits[-1]["details"]["reason"] == "NOT_READY"


async def test_storage_disconnect_after_first_chunk_is_a_failure(drive, monkeypatch):
    from fastapi.responses import StreamingResponse
    from starlette.background import BackgroundTask
    from unittest.mock import AsyncMock

    sid = await drive.snapshot(5)
    item = await drive.item(sid, "doc", "CHAT_ATTACHMENT", DOCX, {})
    release = AsyncMock()

    async def read():
        yield DOCX[:3]
        raise ConnectionResetError()

    async def content(*args, **kwargs):
        return StreamingResponse(read(), background=BackgroundTask(release))

    monkeypatch.setattr(drive.api, "get_item_content", content)
    async with drive.factory() as db:
        response = await drive.api.snapshot_item_content(str(sid), str(item), True, db, USER)
        with pytest.raises(Exception):
            await send_body(response)
    release.assert_awaited_once()
    await check_feed(drive, monkeypatch, sid, "Failed")
    assert drive.audits[-1]["details"]["bytes_sent"] == 3
