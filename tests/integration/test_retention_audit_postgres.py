"""A scheduled sweep must account for only the retention writes that committed."""

import pytest
from sqlalchemy import select, update, text

from shared import models as m, retention_cleanup as rc
from tests.integration.test_mail_overlay_postgres import db  # noqa: F401
from test_retention_policy_postgres import _history
from test_item_retention_postgres import _resource, _mail, OK, OLD
from test_job_status_partial_postgres import _as

pytestmark = pytest.mark.integration


async def _events(db):
    async with db.factory() as session:
        return (await session.scalars(select(m.AuditEvent).where(m.AuditEvent.tenant_id == db.tenant))).all()


@pytest.mark.parametrize("enabled", [True, False])
async def test_scheduled_run_correlates_actions_in_list_and_csv(db, monkeypatch, enabled):
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", enabled)
    monkeypatch.setattr(_as, "async_session_factory", db.factory)
    pid, ids = await _history(db)
    await _history(db, legal_hold_enabled=True)
    rid = await _resource(db)
    sid, _ = await db.snapshot(rid, OK, item_count=1)
    await _mail(db, sid, "private subject", OLD)
    await rc.enforce_retention_all_tenants(db.factory)
    rows = await _events(db)
    events = {event.action: event for event in rows}
    run = events["RETENTION_RUN"]
    assert run.outcome == "SUCCESS" and run.details["held"] == 1
    assert run.details["dry_run"] is (not enabled)
    assert run.details["checked_resources"] == 3
    assert all(event.details["run_id"] == run.details["run_id"] for event in rows)
    if enabled:
        assert len(rows) == 3
        assert run.details["deleted_snapshots"] == run.details["expired_items"] == 1
        deletion = events["RETENTION_SNAPSHOT_DELETED"]
        assert deletion.snapshot_id == ids[1] and deletion.details["policy_id"] == str(pid)
        assert deletion.details["rule"]["retention_days"] == 1
        expired = events["RETENTION_ITEMS_EXPIRED"]
        assert expired.snapshot_id == sid and expired.details["rule"]["item_retention_days"] == 30
        assert expired.details["policy_name"] == "Synthetic"
    else:
        assert len(rows) == 1
        assert run.details["would_delete"] == run.details["would_expire_items"] == 1
        assert run.details["deleted_snapshots"] == 0
    async with db.factory.begin() as session:
        session.add(m.AuditEvent(action="UNRELATED", tenant_id=db.tenant))
    page = await _as.list_audit_events(str(db.tenant), "RETENTION", None, None, None, None, None, 1, 1)
    assert page["total"] == len(rows) and len(page["items"]) == 1
    response = await _as.export_audit_csv(str(db.tenant), "RETENTION", None, None)
    body = "".join([part async for part in response.body_iterator])
    assert body.count(run.details["run_id"]) == len(rows)
    assert "UNRELATED" not in body and "private subject" not in body
    await rc.enforce_retention_all_tenants(db.factory)
    run_id = run.details["run_id"]
    page = await _as.list_audit_events(None, None, None, None, None, None, None, 1, 10, run_id)
    assert page["total"] == len(rows)
    assert all(item["details"]["run_id"] == run_id for item in page["items"])
    scoped = await _as.export_audit_csv(None, None, None, None, retentionRunId=run_id)
    assert "".join([part async for part in scoped.body_iterator]) == body


async def test_failure_after_checkpoint_excludes_rolled_back_batch(db, monkeypatch):
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", True)
    monkeypatch.setattr(rc, "RETENTION_COMMIT_EVERY", 1)
    _, first = await _history(db)
    _, second = await _history(db)
    original = rc._delete_snapshots
    calls = []

    async def interrupt(session, ids, **kwargs):
        count = await original(session, ids, **kwargs)
        calls.extend(ids)
        if len(calls) > 1:
            raise RuntimeError("private provider details")
        return count

    monkeypatch.setattr(rc, "_delete_snapshots", interrupt)
    results = await rc.enforce_retention_all_tenants(db.factory)
    assert "error" in results[str(db.tenant)]
    rows = await _events(db)
    run, = [e for e in rows if e.action == "RETENTION_RUN"]
    deletion, = [e for e in rows if e.action == "RETENTION_SNAPSHOT_DELETED"]
    assert run.outcome == "FAILURE" and run.details["deleted_snapshots"] == 1
    assert run.details["run_id"] == deletion.details["run_id"]
    assert "private" not in str(run.details)
    assert deletion.snapshot_id == calls[0] and set(calls) == {first[1], second[1]}
    async with db.factory() as session:
        assert await session.get(m.Snapshot, calls[1]) is not None


async def test_deferred_run_is_visible_without_a_deletion(db, monkeypatch):
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", True)
    _, ids = await _history(db)
    async with db.factory.begin() as session:
        await session.execute(update(m.Snapshot).where(m.Snapshot.id == ids[1])
                              .values(status=m.SnapshotStatus.IN_PROGRESS))
    await rc.enforce_retention_all_tenants(db.factory)
    run, = await _events(db)
    assert run.outcome == "WARNING" and run.details["deferred_snapshots"] == 1
    assert run.details["deleted_snapshots"] == 0


async def test_missing_policy_is_reported(db):
    await rc.enforce_retention_all_tenants(db.factory)
    run, = await _events(db)
    assert run.outcome == "WARNING" and run.details["no_policies"]


async def test_suppressed_delete_cannot_leave_false_audit_or_destroy_items(db, monkeypatch):
    monkeypatch.setattr(rc.settings, "RETENTION_DELETE_ENABLED", True)
    _, ids = await _history(db)
    before = await db.effective(ids[1])
    assert before
    async with db.factory.begin() as session:
        await session.execute(text("""
            CREATE FUNCTION suppress_delete() RETURNS trigger LANGUAGE plpgsql
            AS $$ BEGIN RETURN NULL; END; $$
        """))
        await session.execute(text("""
            CREATE TRIGGER skip_delete BEFORE DELETE ON snapshots
            FOR EACH ROW EXECUTE FUNCTION suppress_delete()
        """))
    await rc.enforce_retention_all_tenants(db.factory)
    run, = await _events(db)
    assert run.outcome == "FAILURE" and run.details["deleted_snapshots"] == 0
    assert await db.effective(ids[1]) == before
