"""asyncpg/Postgres cap a statement at 32,767 bind parameters. A list bound one parameter per id
(``.in_(ids)``) fails once a resource's history, a tenant or a user's chats grow past that; these
paths bind the list as one array parameter instead (scale check B[5], G[8], CHATPATH[0])."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import insert, text

from tests.integration.test_mail_overlay_postgres import db, _load  # noqa: F401
from shared import models

pytestmark = pytest.mark.integration

N = 32_800   # > 32,767


async def _history(db, kind=models.ResourceType.USER_ONEDRIVE):
    """One resource with N restore points, each holding one file of its own. Returns (resource, newest)."""
    rid = await db.resource(kind)
    start = datetime(2016, 1, 1)
    snaps = [dict(id=uuid4(), resource_id=rid, backend_id=db.backend, status=models.SnapshotStatus.COMPLETED,
                  type=models.SnapshotType.INCREMENTAL, item_count=1, created_at=start + timedelta(hours=i),
                  started_at=start + timedelta(hours=i)) for i in range(N)]
    async with db.factory.begin() as session:
        await session.execute(insert(models.Snapshot), snaps)
        await session.execute(text(
            "INSERT INTO snapshot_items (id, snapshot_id, tenant_id, backend_id, item_type, external_id, name, "
            "folder_path, content_size, blob_path, is_deleted, metadata, created_at) "
            "SELECT gen_random_uuid(), s.id, :t, :b, 'ONEDRIVE_FILE', 'f-' || s.id, 'f', '/Documents', 1, "
            "'od/' || s.id, false, '{}', s.created_at FROM snapshots s WHERE s.resource_id = :r"),
            {"t": db.tenant, "b": db.backend, "r": rid})
    return rid, snaps[-1]["id"]


async def test_recovery_reads_a_resource_with_more_restore_points_than_the_bind_limit(db, monkeypatch):
    api = _load("bind_limit_snapshot_api", "services/snapshot-service/main.py")
    monkeypatch.setattr(api, "_count_session_factory", db.factory)
    rid, newest = await _history(db)
    sid = str(newest)
    async with db.factory() as session:
        folders = await api.get_snapshot_folders(snapshot_id=sid, item_type="ONEDRIVE_FILE", category=None,
                                                 page=1, size=50, db=session)            # sibling fingerprint
        everything = await api.list_onedrive_ids_by_prefix(sid, folder_prefix="/", db=session)
        documents = await api.list_onedrive_ids_by_prefix(sid, folder_prefix="/Documents", db=session)
        found = await api.search_snapshot_items(str(rid), query=None, item_type=None, folder_path=None,
                                                snapshot_id=None, page=1, size=5, db=session)
        archive_folders = await api._serve_archive_folders(session, sid, "mail")
        archive_items = await api._serve_archive_items(session, sid, page=1, size=5, category="mail")
    assert [(f["path"], f["count"]) for f in folders["content"]] == [("/Documents", N)]
    assert len(everything["ids"]) == len(documents["ids"]) == found.totalElements == N
    assert archive_folders["content"] == [] and archive_items["totalElements"] == 0

    async with db.factory.begin() as session:
        await session.execute(text("UPDATE resources SET type = 'POWER_BI' WHERE id = :r"), {"r": rid})
    async with db.factory() as session:
        assert len(await api._get_power_bi_assembled_items(session, sid)) == N
    bw = _load("bind_limit_backup_worker", "workers/backup-worker/main.py")
    monkeypatch.setattr(bw, "async_session_factory", db.factory)
    state = await bw.BackupWorker._get_power_bi_previous_state(SimpleNamespace(worker_id="t"), rid)
    assert state["latest_snapshot_id"] == sid


async def test_restore_reads_a_resource_with_more_restore_points_than_the_bind_limit(db):
    restore = _load("bind_limit_restore_worker", "workers/restore-worker/main.py")
    worker = restore.RestoreWorker.__new__(restore.RestoreWorker)
    worker.worker_id = "t"
    rid, newest = await _history(db)
    sid = str(newest)
    async with db.factory.begin() as session:   # an occurrence whose series master is in another restore point
        occurrence = (await session.execute(text(
            "UPDATE snapshot_items SET item_type = 'CALENDAR_EVENT', "
            "metadata = '{\"raw\": {\"seriesMasterId\": \"master\"}}' WHERE snapshot_id = :s RETURNING id"),
            {"s": newest})).scalar_one()
        await session.execute(text(
            "UPDATE snapshot_items SET item_type = 'CALENDAR_EVENT', external_id = 'master' WHERE id = "
            "(SELECT id FROM snapshot_items WHERE snapshot_id <> :s ORDER BY created_at LIMIT 1)"), {"s": newest})
    async with db.factory() as session:
        fetched = await worker.fetch_snapshot_items(session, [sid], [])
        counted = await worker.count_snapshot_items(session, [sid], [])
    streamed = [i async for batch in worker.stream_snapshot_items_by_group(db.factory, [sid], [str(occurrence)])
                for i in batch]
    assert len(fetched) == counted == N
    assert sorted(i.external_id for i in streamed) == sorted([f"f-{newest}", "master"])


async def test_mass_job_planning_more_resources_than_the_bind_limit(db, monkeypatch):
    bw = _load("bind_limit_backup_worker", "workers/backup-worker/main.py")
    monkeypatch.setattr(bw, "async_session_factory", db.factory)
    job = uuid4()
    async with db.factory.begin() as session:
        session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=db.tenant,
                               status=models.JobStatus.QUEUED))
    # None of these resources exists: the coordinator stops after the one lookup.
    assert await bw.BackupWorker._process_mass_backup(SimpleNamespace(worker_id="t"), job, {},
                                                      [str(uuid4()) for _ in range(N)]) is None


async def test_tier2_gap_sweep_over_more_users_than_the_bind_limit(db):
    from shared.tier2_discovery import find_users_missing_tier2
    users = [dict(id=uuid4(), tenant_id=db.tenant, type=models.ResourceType.ENTRA_USER,
                  external_id=f"u-{i}", display_name="u") for i in range(N)]
    async with db.factory.begin() as session:
        await session.execute(insert(models.Resource), users)
    async with db.factory() as session:
        swept = await find_users_missing_tier2(session, require_sla=False)
        scoped = await find_users_missing_tier2(session, [u["id"] for u in users], require_sla=False)
    assert len(swept) == len(scoped) == N


async def test_legacy_user_level_skip_over_more_chats_than_the_bind_limit(db, monkeypatch):
    bw = _load("bind_limit_backup_worker", "workers/backup-worker/main.py")
    monkeypatch.setattr(bw, "async_session_factory", db.factory)
    drained = datetime(2026, 11, 1, tzinfo=timezone.utc).isoformat()
    async with db.factory.begin() as session:
        await session.execute(text(
            "INSERT INTO chat_threads (id, tenant_id, chat_id, drain_cursor, created_at, updated_at) "
            "SELECT gen_random_uuid(), :t, 'chat-' || g, :c, now(), now() FROM generate_series(1, :n) g"),
            {"t": db.tenant, "c": drained, "n": N})
    chats = [f"chat-{g}" for g in range(1, N + 1)]
    unchanged = dict.fromkeys(chats, datetime(2026, 10, 1, tzinfo=timezone.utc).isoformat())
    assert await bw.BackupWorker._chat_user_all_unchanged(SimpleNamespace(worker_id="t"), str(db.tenant),
                                                          unchanged, chats) is True


async def test_cancel_teardown_of_a_job_with_more_snapshots_than_the_bind_limit(db):
    """A cancelled whole-tenant manual job holds one snapshot per resource (TM: ~36.7k)."""
    from shared.backup_cleanup import cleanup_cancelled_snapshots
    job, rids = uuid4(), [uuid4() for _ in range(N)]
    async with db.factory.begin() as session:
        session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=db.tenant,
                               status=models.JobStatus.CANCELLED))
        await session.flush()
        await session.execute(insert(models.Resource), [dict(id=rid, tenant_id=db.tenant, type=models.ResourceType.MAILBOX,
                              external_id=str(rid), display_name="m") for rid in rids])
        await session.execute(insert(models.Snapshot), [dict(resource_id=rid, job_id=job, backend_id=db.backend,
                              status=models.SnapshotStatus.IN_PROGRESS) for rid in rids])
    stats = await cleanup_cancelled_snapshots(job_id=job, session_factory=db.factory, shard=None,
                                              container_resolver=None)
    async with db.factory() as session:
        left = (await session.execute(text("SELECT status::text, count(*) FROM snapshots WHERE job_id = :j "
                                           "GROUP BY 1"), {"j": job})).all()
    assert stats["snapshots"] == N and [tuple(r) for r in left] == [("FAILED", N)]   # torn down


async def test_unpaged_legacy_conversation_list_of_more_chats_than_the_bind_limit(db):
    """Recovery's unpaged conversation list of a legacy (non-catalogue) chat snapshot binds its captured
    labels' chat ids; one parameter per chat failed past 32,767 chats."""
    from shared.chat_presentation import list_chat_presentations
    rid, sid = await db.resource(models.ResourceType.USER_CHATS), uuid4()
    async with db.factory.begin() as session:
        session.add(models.Snapshot(id=sid, resource_id=rid, backend_id=db.backend, status=models.SnapshotStatus.COMPLETED,
                                    extra_data={"chat_presentation_format": 1}))
        await session.flush()
        session.add(models.ChatPresentationPlan(snapshot_id=sid, state="PUBLISHED", expected_count=N, published_count=N))
        await session.flush()
        for statement in (
            "INSERT INTO snapshot_items (id, snapshot_id, tenant_id, backend_id, item_type, external_id, name, folder_path, "
            "content_size, blob_path, is_deleted, metadata, created_at) SELECT gen_random_uuid(), :s, :t, :b, "
            "'TEAMS_CHAT_MESSAGE', 'm-' || g, 'm', 'chats/c-' || g, 1, 'c/' || g, false, "
            "json_build_object('chat_id', 'c-' || g), now() FROM generate_series(1, :n) g",
            "INSERT INTO snapshot_chat_presentations (snapshot_id, chat_id, folder_path, quality, provenance, conflicted, "
            "policy_version) SELECT :s, 'c-' || g, 'chats/c-' || g, 1, 'captured', false, 1 FROM generate_series(1, :n) g"):
            await session.execute(text(statement), {"s": sid, "t": db.tenant, "b": db.backend, "n": N})
    async with db.factory() as session:
        groups = await list_chat_presentations(session, sid)
    assert len(groups) == N and {g["presentationSource"] for g in groups} == {"captured"}
