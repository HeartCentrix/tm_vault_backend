"""Actor attribution through both ingest paths, history and CSV."""
import csv
import io
from uuid import uuid4

import pytest
from sqlalchemy import select

from shared import models as m
from test_job_status_partial_postgres import store, _as

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("source", ["directory", "signin"])
async def test_graph_distinguishes_people_apps_and_unknown_actors(store, monkeypatch, source):
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    person, app = str(uuid4()), str(uuid4())
    email = "operator@example.invalid"
    timestamp = "2026-11-30T23:45:00-02:00"
    if source == "directory":
        logs = [
            {"initiatedBy": {"user": {"id": person, "userPrincipalName": email}, "app": None}},
            {"initiatedBy": {"app": {"servicePrincipalId": app, "displayName": "Sync"}, "user": None}},
            {"initiatedBy": None, "targetResources": [{"id": person}]},
        ]
        for row in logs:
            row.update(activityDateTime=timestamp, result="success")
    else:
        logs = [
            {"userId": person, "userPrincipalName": email, "appId": app},
            {"servicePrincipalId": app, "servicePrincipalName": "Sync"},
            {"appId": app},
        ]
        for row in logs:
            row.update(createdDateTime=timestamp, status={"errorCode": 0})
    for i, row in enumerate(logs):
        row["id"] = f"{source}-{i}"
    hits = []

    class Graph:
        def __init__(self, **kwargs):
            pass

        async def fetch(self, filter_expr, top):
            hits.append(filter_expr)
            return logs

        get_directory_audit_logs = fetch
        get_sign_in_logs = fetch

        async def aclose(self):
            hits.append("closed")

    monkeypatch.setattr(_as, "GraphClient", Graph)
    for expected in (3, 0):
        result = await _as.ingest_graph_audit_logs(str(store.tenant), 1, source)
        assert result["ingested"] == expected
    assert hits[0].startswith("createdDateTime" if source == "signin" else "activityDateTime")
    assert hits.count("closed") == 2
    action = "GRAPH_" + source.upper()
    page = await _as.list_audit_events(str(store.tenant), action, None, None, None, None, None, 1, 10)
    records = {event["actor_type"]: event for event in page["items"]}
    assert records["USER"]["actor_id"] == person and records["USER"]["actor_email"] == email
    assert records["APPLICATION"]["actor_id"] == app and not records["APPLICATION"]["actor_email"]
    assert not records["UNKNOWN"]["actor_id"]
    assert all(e["occurred_at"] == "2026-12-01T01:45:00" and e["outcome"] == "SUCCESS" for e in page["items"])
    export = await _as.export_audit_csv(str(store.tenant), action, "2026-11-01", "2027-01-01", actorType="APPLICATION")
    row, = csv.DictReader(io.StringIO("".join([part async for part in export.body_iterator])))
    assert row["Actor ID"] == app and row["Actor Type"] == "APPLICATION"


async def test_unresolved_actors_never_become_system_or_drop_event(store, monkeypatch):
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    for fields in ({}, {"actor_type": "typo"}, {"actor_type": "USER", "actor_id": "invalid"}):
        await _as.create_audit_event({"action": "TEST", **fields})
    async with store.factory() as session:
        events = (await session.scalars(select(m.AuditEvent).where(m.AuditEvent.action == "TEST"))).all()
        assert len(events) == 3
        assert all(event.actor_type == "UNKNOWN" and event.actor_id is None for event in events)


@pytest.mark.parametrize("redesign", [True, False])
async def test_backup_initiator_survives_both_activity_views_and_csv(store, monkeypatch, redesign):
    from test_job_status_partial_postgres import _partial_batch
    from uuid import UUID
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    monkeypatch.setattr(_as.settings, "BATCH_ROW_REDESIGN_ENABLED", redesign)
    bid = await _partial_batch(store)
    email = "initiator@example.invalid"
    async with store.factory.begin() as session:
        session.add(m.BackupBatch(id=UUID(bid), source="manual_user", tenant_id=store.tenant,
                                  scope_user_ids=[store.resource], actor_email=email, status="PARTIAL"))
    params = dict(tenantId=str(store.tenant), serviceType=None, operation="BACKUP", status=None,
                  start_date=None, end_date=None, group="batch")
    row, = (await _as.list_activities(**params, page=1, size=10))["items"]
    assert row["actorEmail"] == email
    report = await _as.export_activity_csv(**params)
    record, = csv.DictReader(io.StringIO("".join([part async for part in report.body_iterator])))
    assert record["Requested By"] == email


async def test_requester_is_distinct_from_later_operators_and_unverified_spec(store, monkeypatch):
    monkeypatch.setattr(_as, "async_session_factory", store.factory)
    job_id = uuid4()
    email = "requested@example.invalid"
    async with store.factory.begin() as db:
        db.add(m.Job(id=job_id, tenant_id=store.tenant, resource_id=store.resource, type=m.JobType.RESTORE,
                     status=m.JobStatus.COMPLETED, spec={"userEmail": "spoofed@example.invalid"}))
        for action, outcome, actor in [
            ("RESTORE_TRIGGERED", "FAILURE", "denied@example.invalid"),
            ("RESTORE_CANCELLED", "CANCELLED", "other@example.invalid"),
            ("RESTORE_TRIGGERED", "IN_PROGRESS", email),
        ]:
            db.add(m.AuditEvent(action=action, actor_type="USER", job_id=job_id, tenant_id=store.tenant,
                                actor_email=actor, outcome=outcome))
    for group in ("batch", "job"):
        params = dict(tenantId=str(store.tenant), serviceType=None, operation="RESTORE", status=None,
                      start_date=None, end_date=None, group=group)
        row, = (await _as.list_activities(**params, page=1, size=10))["items"]
        assert row["actorEmail"] == email
        report = await _as.export_activity_csv(**params)
        record, = csv.DictReader(io.StringIO("".join([part async for part in report.body_iterator])))
        assert record["Requested By"] == email
