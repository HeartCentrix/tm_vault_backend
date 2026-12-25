"""Activity drilldown must show live progress for an IN_PROGRESS resource.

The chat path publishes snapshots.item_count / bytes_total while running and settles
new_item_count / bytes_added only at the end, so the drilldown (which prefers the
delta columns) showed "Chats 0 —" against 1,231 items in the database
(Railway, 2026-11-04). In-progress rows must display what has been captured so far.
"""
import importlib.util
import os
import pathlib
import sys
from uuid import uuid4

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

import pytest
from sqlalchemy import text

from test_chat_catalogue_postgres import store
from shared import models

pytestmark = pytest.mark.integration

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
_SVC_DIR = _REPO_ROOT / "services" / "audit-service"
for path in (_REPO_ROOT, _SVC_DIR):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))
_spec = importlib.util.spec_from_file_location("audit_main_children_under_test", _SVC_DIR / "main.py")
_as = importlib.util.module_from_spec(_spec)
sys.modules["audit_main_children_under_test"] = _as
_spec.loader.exec_module(_as)


async def test_in_progress_child_shows_items_and_bytes_so_far(store, monkeypatch):
    scope = await store.new_scope()
    batch_id = str(uuid4())
    parent_id, child_id, job_id, snap_id = uuid4(), uuid4(), uuid4(), uuid4()
    async with store.factory.begin() as session:
        tenant_id = await session.scalar(text("SELECT tenant_id FROM resources WHERE id=:id"), {"id": scope.resource_id})
        session.add(models.Resource(id=parent_id, tenant_id=tenant_id, type=models.ResourceType.ENTRA_USER,
                                    external_id="aad-user", display_name="Bhavya"))
        await session.flush()
        session.add(models.Resource(id=child_id, tenant_id=tenant_id, type=models.ResourceType.USER_CHATS,
                                    external_id="aad-user", display_name="Chats", parent_resource_id=parent_id))
        await session.flush()
        session.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=tenant_id, resource_id=child_id,
                               status=models.JobStatus.RUNNING, spec={"batch_id": batch_id},
                               batch_resource_ids=[parent_id, child_id]))
        await session.flush()
        session.add(models.Snapshot(id=snap_id, resource_id=child_id, job_id=job_id, backend_id=scope.backend_id,
                                    status=models.SnapshotStatus.IN_PROGRESS, type=models.SnapshotType.FULL,
                                    item_count=1231, new_item_count=0, bytes_total=78419186, bytes_added=0))
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    body = await _as.get_batch_children(batch_id)
    children = [c for r in body["resources"] for c in (r.get("children") or [])]
    chats = next(c for c in children if c["type"] == "USER_CHATS")
    assert chats["status"] == "IN_PROGRESS"
    assert chats["itemCount"] == 1231
    assert chats["bytesAdded"] == 78419186
    # A chat catalogue run publishes its running new/changed count; Activity shows that, not the total.
    async with store.factory.begin() as session:
        (await session.get(models.Snapshot, snap_id)).extra_data = {"chat_inventory_format": 1, "chat_live_new_items": 20}
    chats = next(c for r in (await _as.get_batch_children(batch_id))["resources"] for c in (r.get("children") or [])
                 if c["type"] == "USER_CHATS")
    assert (chats["itemCount"], chats["itemCountTotal"]) == (20, 1231)


async def test_parentless_resources_of_any_type_are_listed_in_the_drilldown(store, monkeypatch):
    # Railway 2026-11-06: a batch of 6 TEAMS_CHANNEL + 16 M365_GROUP expanded to nothing — only five
    # types were top-level and everything else waited for a parent user it never had.
    scope = await store.new_scope()
    batch_id = str(uuid4())
    channel_id, group_id, job_id = uuid4(), uuid4(), uuid4()
    async with store.factory.begin() as session:
        tenant_id = await session.scalar(text("SELECT tenant_id FROM resources WHERE id=:id"), {"id": scope.resource_id})
        session.add(models.Resource(id=channel_id, tenant_id=tenant_id, type=models.ResourceType.TEAMS_CHANNEL,
                                    external_id="team-1", display_name="Axsaro"))
        session.add(models.Resource(id=group_id, tenant_id=tenant_id, type=models.ResourceType.M365_GROUP,
                                    external_id="group-1", display_name="QFION"))
        await session.flush()
        session.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=tenant_id, resource_id=channel_id,
                               status=models.JobStatus.RUNNING, spec={"batch_id": batch_id},
                               batch_resource_ids=[channel_id, group_id]))
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    body = await _as.get_batch_children(batch_id)
    assert sorted((r["type"], r["displayName"]) for r in body["resources"]) == [
        ("M365_GROUP", "QFION"), ("TEAMS_CHANNEL", "Axsaro")]


async def test_partial_job_reason_reaches_the_drilldown_and_the_activity_rows(store, monkeypatch):
    # TM #35: the operator must see why a backup is PARTIAL, per resource and on the row.
    from sqlalchemy import update
    from shared.batch_rollup import job_issues_sql
    scope = await store.new_scope()
    batch_id = str(uuid4())
    user_id, mail_id, cal_id, job_id = uuid4(), uuid4(), uuid4(), uuid4()
    async with store.factory.begin() as session:
        tenant_id = await session.scalar(text("SELECT tenant_id FROM resources WHERE id=:id"), {"id": scope.resource_id})
        session.add(models.Resource(id=user_id, tenant_id=tenant_id, type=models.ResourceType.ENTRA_USER,
                                    external_id="aad-u", display_name="Han Kim"))
        await session.flush()
        for rid, rtype, name in ((mail_id, models.ResourceType.USER_MAIL, "Mail — Han Kim"),
                                 (cal_id, models.ResourceType.USER_CALENDAR, "Calendar — Han Kim")):
            session.add(models.Resource(id=rid, tenant_id=tenant_id, type=rtype, external_id="aad-u",
                                        display_name=name, parent_resource_id=user_id))
        await session.flush()
        session.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=tenant_id, resource_id=mail_id,
                               status=models.JobStatus.PARTIAL, spec={"batch_id": batch_id},
                               batch_resource_ids=[user_id, mail_id, cal_id]))
        await session.flush()
        session.add(models.Snapshot(resource_id=mail_id, job_id=job_id, backend_id=scope.backend_id,
                                    status=models.SnapshotStatus.PARTIAL, type=models.SnapshotType.INCREMENTAL,
                                    extra_data={"degraded_reason": "older", "failure_reason": "2 folder walk(s) failed"}))
        session.add(models.Snapshot(resource_id=cal_id, job_id=job_id, backend_id=scope.backend_id,
                                    status=models.SnapshotStatus.COMPLETED, type=models.SnapshotType.INCREMENTAL,
                                    extra_data={"failure_reason": "not an issue"}))
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    body = await _as.get_batch_children(batch_id)
    children = {c["type"]: c for r in body["resources"] for c in (r.get("children") or [])}
    assert children["USER_MAIL"]["reason"] == "2 folder walk(s) failed"
    assert "reason" not in children["USER_CALENDAR"]
    async with store.factory() as session:
        row = (await session.execute(text(job_issues_sql("j.id = :jid")), {"jid": job_id})).one()
        none = (await session.execute(text(job_issues_sql("j.id = :jid")), {"jid": uuid4()})).one()
    assert (row.issue_count, row.issue_name, row.issue_reason) == (1, "Mail — Han Kim", "2 folder walk(s) failed")
    assert none.issue_count == 0

    async with store.factory.begin() as session:
        await session.execute(update(models.Snapshot).where(
            models.Snapshot.job_id == job_id, models.Snapshot.resource_id == mail_id
        ).values(status=models.SnapshotStatus.FAILED, extra_data={"failure_reason": "403 Forbidden private"}))
    from shared import job_outcome

    async def shown():
        body = await _as.get_batch_children(batch_id)
        return next(c for r in body["resources"] for c in (r.get("children") or []) if c["type"] == "USER_MAIL")["reason"]
    assert await shown() == "403 Forbidden private"   # decision D1, as on master
    monkeypatch.setattr(job_outcome, "SHOW_RECORDED_REASON", False)   # the dev-ak side
    reason = await shown()
    assert "Access denied" in reason and "private" not in reason


async def test_partial_drilldown_shows_folder_and_chat_breakdown(store, monkeypatch):
    # TM: a reason per chat and per folder behind every Partial, and how many items it affects.
    from shared.batch_rollup import ISSUE_LIST_CAP
    scope = await store.new_scope()
    batch_id = str(uuid4())
    user_id, archive_id, chats_id, mail_id, job_id = uuid4(), uuid4(), uuid4(), uuid4(), uuid4()
    breakdown = {"items": [{"kind": "identity_conflict", "count": 214880,
                            "top_paths": [{"path": "Junk Email", "count": 52324}]}],
                 "folders": [{"kind": "count_shortfall", "status": None, "count": 18, "paths": ["Inbox"]},
                             {"kind": "folder_unreadable", "status": "404", "count": 6, "paths": ["Old"]}]}
    many = [{"chat_id": f"c{i:03}", "reason": "attachments unresolved"} for i in range(ISSUE_LIST_CAP + 5)]
    async with store.factory.begin() as session:
        tenant_id = await session.scalar(text("SELECT tenant_id FROM resources WHERE id=:id"), {"id": scope.resource_id})
        session.add(models.Resource(id=user_id, tenant_id=tenant_id, type=models.ResourceType.ENTRA_USER,
                                    external_id="aad-p", display_name="Pat"))
        await session.flush()
        for rid, rtype in ((archive_id, models.ResourceType.USER_ARCHIVE), (chats_id, models.ResourceType.USER_CHATS),
                           (mail_id, models.ResourceType.USER_MAIL)):
            session.add(models.Resource(id=rid, tenant_id=tenant_id, type=rtype, external_id="aad-p",
                                        display_name=rtype.value, parent_resource_id=user_id))
        await session.flush()
        session.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=tenant_id, resource_id=archive_id,
                               status=models.JobStatus.PARTIAL, spec={"batch_id": batch_id},
                               batch_resource_ids=[user_id, archive_id, chats_id, mail_id]))
        await session.flush()
        session.add(models.Snapshot(resource_id=archive_id, job_id=job_id, backend_id=scope.backend_id,
                                    status=models.SnapshotStatus.PARTIAL, type=models.SnapshotType.INCREMENTAL,
                                    extra_data={"failure_reason": "214,880 items identity_conflict",
                                                "archive_failure_breakdown": breakdown}))
        session.add(models.Snapshot(resource_id=chats_id, job_id=job_id, backend_id=scope.backend_id,
                                    status=models.SnapshotStatus.PARTIAL, type=models.SnapshotType.INCREMENTAL,
                                    extra_data={"failure_reason": "56 of 612 chats incomplete", "chat_catalogue_scopes": {
                                        "p1": {"incomplete_chats": many, "incomplete_chat_count": len(many),
                                               "inaccessible_chats": [], "export_fallback_chats": ["f1"],
                                               "chat_names": {"c000": "Ana, Bo", "f1": "Standup"},
                                               "external_tenant_chats": ["x1"], "selection_sha256": "not-sent"},
                                        "p2": {"incomplete_chats": [{"chat_id": "z", "reason": "changed during capture"}],
                                               "incomplete_chat_count": 1}}}))
        session.add(models.Snapshot(resource_id=mail_id, job_id=job_id, backend_id=scope.backend_id,
                                    status=models.SnapshotStatus.COMPLETED, type=models.SnapshotType.INCREMENTAL,
                                    extra_data={"mail_attachments_skipped": {"message_gone": 3}}))
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    children = {c["type"]: c for r in (await _as.get_batch_children(batch_id))["resources"] for c in r.get("children") or []}
    archive = children["USER_ARCHIVE"]["archiveGaps"]
    assert [g.pop("side") for g in archive["items"] + archive["folders"]] == ["backup", "backup", "microsoft"]   # the 404
    assert archive == breakdown
    chats = children["USER_CHATS"]["chatGaps"]
    assert chats["incompleteCount"] == ISSUE_LIST_CAP + 6 and chats["incompleteTotal"] == ISSUE_LIST_CAP + 6
    assert len(chats["incomplete"]) == ISSUE_LIST_CAP
    first = chats["incomplete"][0]
    assert first.pop("text") and first == {"chatId": "c000", "name": "Ana, Bo", "reason": "attachments unresolved", "side": "backup"}
    assert chats["exportFallback"] == [{"chatId": "f1", "name": "Standup", "reason": None, "side": "none"}]
    assert chats["inaccessibleTotal"] == 0 and "not-sent" not in str(chats)
    assert (chats["externalTenantTotal"], chats["externalTenant"][0]["chatId"]) == (1, "x1")
    assert "archiveGaps" not in children["USER_CHATS"] and "chatGaps" not in children["USER_ARCHIVE"]
    assert children["USER_MAIL"]["attachmentsSkipped"] == {"message_gone": 3} and "reason" not in children["USER_MAIL"]


async def test_partial_batch_and_job_rows_in_the_activity_list_say_why(store, monkeypatch):
    scope = await store.new_scope()
    batch_id, mail_id, job_id, single_id = uuid4(), uuid4(), uuid4(), uuid4()
    async with store.factory.begin() as session:
        tenant_id = await session.scalar(text("SELECT tenant_id FROM resources WHERE id=:id"), {"id": scope.resource_id})
        session.add(models.Resource(id=mail_id, tenant_id=tenant_id, type=models.ResourceType.USER_MAIL,
                                    external_id="aad-m", display_name="Mail — Han Kim"))
        session.add(models.BackupBatch(id=batch_id, tenant_id=tenant_id, source="scheduler",
                                       scope_user_ids=[mail_id], status="PARTIAL"))
        await session.flush()
        for jid, spec in ((job_id, {"batch_id": str(batch_id)}), (single_id, {})):
            session.add(models.Job(id=jid, type=models.JobType.BACKUP, tenant_id=tenant_id, resource_id=mail_id,
                                   status=models.JobStatus.PARTIAL, spec=spec, batch_resource_ids=[mail_id]))
            await session.flush()
            session.add(models.Snapshot(resource_id=mail_id, job_id=jid, backend_id=scope.backend_id,
                                        status=models.SnapshotStatus.PARTIAL, type=models.SnapshotType.INCREMENTAL,
                                        extra_data={"failure_reason": "MS 500 on 4 folders"}))
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    monkeypatch.setattr(_as.settings, "BATCH_ROW_REDESIGN_ENABLED", True)  # production default

    async def rows(group):
        body = await _as.list_activities(tenantId=str(tenant_id), serviceType=None, start_date=None, end_date=None,
                                         operation=None, status=None, page=1, size=50, group=group)
        return {item["id"]: item["details"] for item in body["items"]}
    batch_rows, job_rows = await rows("batch"), await rows("job")
    assert batch_rows[str(batch_id)].endswith("· Mail — Han Kim: MS 500 on 4 folders"), batch_rows
    assert job_rows[str(single_id)] == "Partial · Mail — Han Kim: MS 500 on 4 folders", job_rows


async def test_batch_activity_lists_restore_and_export_jobs(store, monkeypatch):
    """Azure 32-user rehearsal: the default (batch) feed hid a COMPLETED restore
    that group=job showed, so the UI's Restore filter had zero rows."""
    scope = await store.new_scope()
    restore_id, export_id, bulk_id = uuid4(), uuid4(), uuid4()
    async with store.factory.begin() as session:
        tenant_id = await session.scalar(text("SELECT tenant_id FROM resources WHERE id=:id"), {"id": scope.resource_id})
        name = await session.scalar(text("SELECT display_name FROM resources WHERE id=:id"), {"id": scope.resource_id})
        session.add(models.Job(id=restore_id, type=models.JobType.RESTORE, tenant_id=tenant_id,
                               resource_id=scope.resource_id, status=models.JobStatus.COMPLETED, spec={}))
        session.add(models.Job(id=export_id, type=models.JobType.EXPORT, tenant_id=tenant_id,
                               resource_id=scope.resource_id, status=models.JobStatus.PARTIAL, spec={}))
        session.add(models.Job(id=bulk_id, type=models.JobType.RESTORE, tenant_id=tenant_id,
                               resource_id=None, status=models.JobStatus.RUNNING, spec={}))
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    monkeypatch.setattr(_as.settings, "BATCH_ROW_REDESIGN_ENABLED", True)  # production default

    async def rows(operation, status=None):
        body = await _as.list_activities(tenantId=str(tenant_id), serviceType=None, start_date=None, end_date=None,
                                         operation=operation, status=status, page=1, size=50, group="batch")
        assert body["total"] == len(body["items"])
        return {item["id"]: (item["operation"], item["status"], item["object"]) for item in body["items"]}

    everything = await rows(None)
    assert everything[str(restore_id)] == ("RESTORE", "Done", name or "Bulk Operation")
    assert everything[str(export_id)][:2] == ("EXPORT", "Partial")
    assert everything[str(bulk_id)] == ("RESTORE", "In Progress", "Bulk Operation")
    assert set(await rows("RESTORE")) == {str(restore_id), str(bulk_id)}
    assert set(await rows("restore", "Done")) == {str(restore_id)}
    assert set(await rows("EXPORT")) == {str(export_id)}
    assert not {str(restore_id), str(export_id)} & set(await rows("BACKUP"))


async def test_children_say_first_backup_and_chat_list_done(store, monkeypatch):
    # Full/Incremental truth = history: a resource with no earlier COMPLETED/PARTIAL snapshot is a first backup.
    # snapshots.type and spec.fullBackup lie (a first mail backup is typed INCREMENTAL), so neither is used.
    from datetime import datetime, timedelta
    scope = await store.new_scope()
    user_id, mail_id, chats_id = uuid4(), uuid4(), uuid4()
    old_job, failed_job, new_job = uuid4(), uuid4(), uuid4()
    t0 = datetime(2026, 12, 1)
    async with store.factory.begin() as session:
        tenant_id = await session.scalar(text("SELECT tenant_id FROM resources WHERE id=:id"), {"id": scope.resource_id})
        session.add(models.Resource(id=user_id, tenant_id=tenant_id, type=models.ResourceType.ENTRA_USER,
                                    external_id="aad-f", display_name="Adele"))
        await session.flush()
        for rid, rtype in ((mail_id, models.ResourceType.USER_MAIL), (chats_id, models.ResourceType.USER_CHATS)):
            session.add(models.Resource(id=rid, tenant_id=tenant_id, type=rtype, external_id="aad-f",
                                        display_name=rtype.value, parent_resource_id=user_id))
        await session.flush()
        for jid in (old_job, failed_job, new_job):
            session.add(models.Job(id=jid, type=models.JobType.BACKUP, tenant_id=tenant_id, resource_id=mail_id,
                                   status=models.JobStatus.COMPLETED, spec={"batch_id": str(jid)},
                                   batch_resource_ids=[user_id, mail_id, chats_id]))
        await session.flush()
        # Mail: settled backup at t0 -> the later one is incremental. Chats: only a FAILED earlier attempt.
        session.add(models.Snapshot(resource_id=mail_id, job_id=old_job, backend_id=scope.backend_id, created_at=t0,
                                    status=models.SnapshotStatus.COMPLETED, type=models.SnapshotType.INCREMENTAL))
        session.add(models.Snapshot(resource_id=chats_id, job_id=failed_job, backend_id=scope.backend_id, created_at=t0,
                                    status=models.SnapshotStatus.FAILED, type=models.SnapshotType.INCREMENTAL))
        t1 = t0 + timedelta(days=1)
        session.add(models.Snapshot(resource_id=mail_id, job_id=new_job, backend_id=scope.backend_id, created_at=t1,
                                    status=models.SnapshotStatus.COMPLETED, type=models.SnapshotType.INCREMENTAL))
        session.add(models.Snapshot(resource_id=chats_id, job_id=new_job, backend_id=scope.backend_id, created_at=t1,
                                    status=models.SnapshotStatus.IN_PROGRESS, type=models.SnapshotType.INCREMENTAL,
                                    extra_data={"chat_list_done_at": "2026-12-02T00:00:00"}))
    monkeypatch.setattr(_as, "async_session_factory", store.factory)

    async def kids(job):
        body = await _as.get_batch_children(str(job))
        return {c["type"]: c for r in body["resources"] for c in (r.get("children") or [])}
    first, later = await kids(old_job), await kids(new_job)
    assert first["USER_MAIL"]["firstBackup"] is True      # typed INCREMENTAL, still the first backup
    assert later["USER_MAIL"]["firstBackup"] is False
    assert later["USER_CHATS"]["firstBackup"] is True     # a FAILED attempt is not a backup
    assert later["USER_CHATS"]["chatListDone"] is True
    assert later["USER_MAIL"]["chatListDone"] is False


async def test_chat_list_stamp_merges_once_and_only_while_running(store, monkeypatch):
    from shared.chat_catalogue_entry import stamp_chat_list_done
    scope = await store.new_scope()
    batch_id = str(uuid4())
    chats_id, job_id, snap_id, done_id = uuid4(), uuid4(), uuid4(), uuid4()
    async with store.factory.begin() as session:
        tenant_id = await session.scalar(text("SELECT tenant_id FROM resources WHERE id=:id"), {"id": scope.resource_id})
        session.add(models.Resource(id=chats_id, tenant_id=tenant_id, type=models.ResourceType.USER_CHATS,
                                    external_id="aad-c", display_name="Chats"))
        await session.flush()
        session.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=tenant_id, resource_id=chats_id,
                               status=models.JobStatus.RUNNING, spec={"batch_id": batch_id}, batch_resource_ids=[chats_id]))
        await session.flush()
        session.add(models.Snapshot(id=snap_id, resource_id=chats_id, job_id=job_id, backend_id=scope.backend_id,
                                    status=models.SnapshotStatus.IN_PROGRESS, type=models.SnapshotType.INCREMENTAL,
                                    extra_data={"chat_live_new_items": 7}))
        session.add(models.Snapshot(id=done_id, resource_id=chats_id, job_id=job_id,
                                    backend_id=scope.backend_id, status=models.SnapshotStatus.COMPLETED,
                                    type=models.SnapshotType.INCREMENTAL, extra_data={}))
    async def extra(sid):
        async with store.factory() as session:
            return (await session.get(models.Snapshot, sid)).extra_data

    await stamp_chat_list_done(store.factory, snap_id)
    first = await extra(snap_id)
    assert first["chat_live_new_items"] == 7 and first["chat_list_done_at"]   # merged, other writers' keys kept
    await stamp_chat_list_done(store.factory, snap_id)                       # every resumed turn re-lists
    assert (await extra(snap_id))["chat_list_done_at"] == first["chat_list_done_at"]
    await stamp_chat_list_done(store.factory, done_id)                       # settled backups are left alone
    assert "chat_list_done_at" not in (await extra(done_id) or {})


async def test_running_chat_backup_with_nothing_new_shows_0_not_the_inherited_total(store, monkeypatch):
    # Real tenant 2026-12-09 (Pradeep): a no-change incremental chat run read "1 backed up so far" (the total
    # inherited from the prior backup), then settled at 0. Once listing is done, no live counter means 0 new.
    from datetime import datetime, timedelta
    scope = await store.new_scope()
    user_id, chats_id, old_job, new_job = uuid4(), uuid4(), uuid4(), uuid4()
    t0 = datetime(2026, 12, 1)
    async with store.factory.begin() as session:
        tenant_id = await session.scalar(text("SELECT tenant_id FROM resources WHERE id=:id"), {"id": scope.resource_id})
        session.add(models.Resource(id=user_id, tenant_id=tenant_id, type=models.ResourceType.ENTRA_USER,
                                    external_id="aad-p", display_name="Pradeep"))
        await session.flush()
        session.add(models.Resource(id=chats_id, tenant_id=tenant_id, type=models.ResourceType.USER_CHATS,
                                    external_id="aad-p", display_name="chats", parent_resource_id=user_id))
        await session.flush()
        for jid in (old_job, new_job):
            session.add(models.Job(id=jid, type=models.JobType.BACKUP, tenant_id=tenant_id, resource_id=chats_id,
                                   status=models.JobStatus.COMPLETED, spec={"batch_id": str(jid)},
                                   batch_resource_ids=[user_id, chats_id]))
        await session.flush()
        session.add(models.Snapshot(resource_id=chats_id, job_id=old_job, backend_id=scope.backend_id, created_at=t0,
                                    status=models.SnapshotStatus.COMPLETED, type=models.SnapshotType.INCREMENTAL,
                                    item_count=1, new_item_count=1))
        session.add(models.Snapshot(resource_id=chats_id, job_id=new_job, backend_id=scope.backend_id,
                                    created_at=t0 + timedelta(days=1), status=models.SnapshotStatus.IN_PROGRESS,
                                    type=models.SnapshotType.INCREMENTAL, item_count=1,
                                    extra_data={"chat_list_done_at": "2026-12-02T00:00:00"}))
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    body = await _as.get_batch_children(str(new_job))
    chats = next(c for r in body["resources"] for c in (r.get("children") or []) if c["type"] == "USER_CHATS")
    assert chats["chatListDone"] is True
    assert chats["itemCount"] == 0


async def test_single_resource_backup_row_expands_to_that_resource(store, monkeypatch):
    # Real tenant 2026-12-09: "Backup now" on one resource (POST /backups/trigger) makes a job with no
    # batch_id and empty batch_resource_ids. Its Activity row (id = job id) opened an empty drilldown,
    # hiding the Full/Incremental tag, "No changes" and the chat states for every per-resource run.
    scope = await store.new_scope()
    user_id, chats_id, job_id = uuid4(), uuid4(), uuid4()
    async with store.factory.begin() as session:
        tenant_id = await session.scalar(text("SELECT tenant_id FROM resources WHERE id=:id"), {"id": scope.resource_id})
        session.add(models.Resource(id=user_id, tenant_id=tenant_id, type=models.ResourceType.ENTRA_USER,
                                    external_id="aad-a", display_name="Alex"))
        await session.flush()
        session.add(models.Resource(id=chats_id, tenant_id=tenant_id, type=models.ResourceType.USER_CHATS,
                                    external_id="aad-a", display_name="Chats — Alex", parent_resource_id=user_id))
        await session.flush()
        session.add(models.Job(id=job_id, type=models.JobType.BACKUP, tenant_id=tenant_id, resource_id=chats_id,
                               status=models.JobStatus.COMPLETED, spec={"triggered_by": "MANUAL"},
                               batch_resource_ids=[]))
        await session.flush()
        session.add(models.Snapshot(resource_id=chats_id, job_id=job_id, backend_id=scope.backend_id,
                                    status=models.SnapshotStatus.COMPLETED, type=models.SnapshotType.INCREMENTAL,
                                    item_count=120, new_item_count=0))
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    body = await _as.get_batch_children(str(job_id))
    assert [(r["type"], r["status"], r["itemCount"]) for r in body["resources"]] == [("USER_CHATS", "COMPLETED", 0)]
