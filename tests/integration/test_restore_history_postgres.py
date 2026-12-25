"""Restore history must count only jobs readable by the current subject."""
from datetime import datetime
from uuid import uuid4

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from shared.models import Job, JobType, Resource
from test_chat_catalogue_postgres import store  # noqa: F401
from test_job_cancel_busy_archive_postgres import js  # noqa: F401

pytestmark = pytest.mark.integration


@pytest.fixture
def history(js, store):
    subject = {"id": str(uuid4()), "email": "owner@example.invalid",
               "roles": [], "tenant_ids": [str(store.tenant)]}

    async def session():
        async with store.factory() as db:
            yield db

    # Same FastAPI dependencies and validation, without service startup or a broker.
    app = FastAPI()
    app.get("/history")(js.get_restore_history)
    app.dependency_overrides[js.get_db] = session
    app.dependency_overrides[js.get_current_user_from_token] = lambda: subject

    async def read(**params):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            return await client.get("/history", params=params)

    return subject, read


async def test_history_filters_before_counting_and_paging(store, history):
    user, read = history
    ids = sorted([uuid4() for _ in range(5)], reverse=True)
    async with store.factory.begin() as db:
        resource = await db.get(Resource, store.resource)
        resource.email = user["email"]
        for idx, jid in enumerate(ids):
            db.add(Job(id=jid, tenant_id=store.tenant, type=JobType.RESTORE,
                       resource_id=None if idx == 1 else store.resource,
                       spec={"restore_type": "EXPORT_ZIP" if idx == 3 else "IN_PLACE",
                             "userId": user["id"], "private": "hidden"},
                       result={"private": "hidden"}, created_at=datetime(2026, 1, 2)))
        db.add(Job(tenant_id=store.tenant, type=JobType.BACKUP, resource_id=store.resource))
    for page, expected in enumerate([[ids[0], ids[2]], [ids[4]], []], 1):
        result = await read(page=page, size=2, tenantId=str(store.tenant))
        assert result.status_code == 200
        data = result.json()
        assert data["tenantId"] == str(store.tenant)
        assert (data["number"], data["size"], data["totalElements"], data["totalPages"]) == (page, 2, 3, 2)
        assert [row["id"] for row in data["content"]] == list(map(str, expected))
        for row in data["content"]:
            assert set(row) == {"id", "status", "createdAt", "restoreType"}
            assert row["restoreType"] == "IN_PLACE"
    assert (await read(tenantId=str(uuid4()))).json()["totalElements"] == 0
    user["email"] = "different@example.invalid"
    assert (await read()).json()["totalElements"] == 0
    user["roles"] = ["RESTORE_OPERATOR"]
    assert (await read()).json()["totalElements"] == 4
    user["tenant_ids"] = [str(uuid4())]
    assert (await read(tenantId=str(store.tenant))).json()["totalElements"] == 0
    user.clear()
    assert (await read()).status_code == 401


@pytest.mark.parametrize("params", [{"page": 0}, {"size": 0}, {"size": 101}, {"tenantId": "bad"}])
async def test_history_validates_bounds(history, params):
    _, read = history
    assert (await read(**params)).status_code == 422
