"""Protection confirmation covers linked resources and their current assignments."""
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from shared import models
from shared.schemas import BulkAssignRequest
from test_file_download_s3_postgres import drive, _load

pytestmark = pytest.mark.integration


async def test_preview_guard_checks_membership_and_linked_policy_before_writing(drive, monkeypatch):
    api = _load("protection_assign", "services/resource-service/main.py")
    notify = AsyncMock()
    enqueue = AsyncMock()
    monkeypatch.setattr(api, "notify_scheduler_reschedule", notify)
    monkeypatch.setattr(api, "_enqueue_tier2_for_entra_users", enqueue)
    policy, user, mailbox = uuid4(), uuid4(), uuid4()
    async with drive.factory.begin() as db:
        db.add(models.SlaPolicy(id=policy, tenant_id=drive.tenant, name="Daily"))
        for rid, kind in [(user, "ENTRA_USER"), (mailbox, "MAILBOX")]:
            db.add(models.Resource(id=rid, tenant_id=drive.tenant, external_id="person",
                                   type=models.ResourceType(kind), display_name="Person"))

    async def change(policy_id, **kwargs):
        req = BulkAssignRequest(filter={"tenantId": str(drive.tenant), "types": ["ENTRA_USER"]},
                                policyId=policy_id, guardScope=True, **kwargs)
        async with drive.factory() as db:
            return await api.bulk_assign_policy(req, db=db)

    preview = await change(str(policy), dryRun=True)
    assert preview["matched"] == 1 and preview["targetCount"] == 2
    async with drive.factory.begin() as db:
        assert (await db.get(models.Resource, user)).sla_policy_id is None
        linked = await db.get(models.Resource, mailbox)
        assert linked.sla_policy_id is None
        linked.sla_policy_id = policy

    with pytest.raises(HTTPException) as stale:
        await change(str(policy), expectedScope=preview["scopeToken"])
    assert stale.value.status_code == 409
    async with drive.factory() as db:
        assert (await db.get(models.Resource, user)).sla_policy_id is None
    notify.assert_not_awaited()
    enqueue.assert_not_awaited()

    preview = await change(str(policy), dryRun=True)
    result = await change(str(policy), expectedScope=preview["scopeToken"])
    assert result["assigned"] == 2
    notify.assert_awaited_once()
    enqueue.assert_awaited_once()
    removal = await change("", dryRun=True)
    with pytest.raises(HTTPException) as required:
        await change("")
    assert required.value.status_code == 400
    async with drive.factory.begin() as db:
        old = await db.get(models.Resource, user)
        old.type = models.ResourceType.TODO
        db.add(models.Resource(tenant_id=drive.tenant, external_id="replacement",
                               type=models.ResourceType.ENTRA_USER, display_name="Person"))
    with pytest.raises(HTTPException) as swapped:
        await change("", expectedScope=removal["scopeToken"])
    assert swapped.value.status_code == 409
    missing = str(uuid4())
    async with drive.factory() as db:
        assert (await db.get(models.Resource, user)).sla_policy_id == policy
        result = await api.bulk_assign_policy(BulkAssignRequest(resourceIds=[str(user), missing], policyId=""), db=db)
    assert result == {"assigned": 0, "unassigned": 2, "not_found": [missing]}


async def test_guarded_unassign_across_chunks(drive, monkeypatch):
    api = _load("protection_unassign", "services/resource-service/main.py")
    notify = AsyncMock()
    monkeypatch.setattr(api, "notify_scheduler_reschedule", notify)
    policy = uuid4()
    async with drive.factory.begin() as db:
        db.add(models.SlaPolicy(id=policy, tenant_id=drive.tenant, name="Daily"))
        await db.flush()
        db.add_all(models.Resource(tenant_id=drive.tenant, type=models.ResourceType.SHAREPOINT_SITE,
                                   display_name=f"Site {i}", external_id=str(i), sla_policy_id=policy)
                   for i in range(1001))

    options = dict(filter={"tenantId": str(drive.tenant), "types": ["SHAREPOINT_SITE"], "sla": str(policy)},
                   policyId="", guardScope=True)
    async with drive.factory() as db:
        preview = await api.bulk_assign_policy(BulkAssignRequest(**options, dryRun=True), db=db)
    assert preview["targetCount"] == preview["matched"] == 1001
    async with drive.factory() as db:
        result = await api.bulk_assign_policy(BulkAssignRequest(**options, expectedScope=preview["scopeToken"]), db=db)
    assert result["unassigned"] == 1001 and result["assigned"] == 0
    async with drive.factory() as db:
        repeat = await api.bulk_assign_policy(BulkAssignRequest(**options, dryRun=True), db=db)
    assert repeat["matched"] == 0
    notify.assert_awaited_once()
