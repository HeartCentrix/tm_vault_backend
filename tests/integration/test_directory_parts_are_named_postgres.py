"""Directory objects whose parts were not read: a user's profile, contacts, calendar, manager and groups, a BitLocker key, a
Conditional Access policy, an app. Each was a line in the worker's log and the run said COMPLETED."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import select, text

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from shared import models
from shared.graph_client import GraphClient
from shared.storage_bootstrap import _NOTIFY_TRIGGER_STATEMENTS

pytestmark = pytest.mark.integration
S, T = models.SnapshotStatus, models.ResourceType
USER = "https://graph.test/users/u"


def _error(status, code="x"):
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
    return httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(
        status, request=request, json={"error": {"code": code}}))


@pytest.fixture
async def back_up(store, bw, monkeypatch):
    async with store.factory.begin() as s:
        for ddl in _NOTIFY_TRIGGER_STATEMENTS:   # production fills a row's backend with a trigger where the writer does not
            if "default_snapshot_backend_id" in ddl or "_default_backend ON" in ddl:
                await s.execute(text(ddl))
        s.add(models.SystemConfig(id=1, active_backend_id=store.backend))
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    monkeypatch.setattr(bw.azure_storage_manager, "get_shard_for_resource", lambda *a: None)
    monkeypatch.setattr(bw, "upload_blob_with_retry", AsyncMock(return_value={"success": True}))
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "test"
    worker.flush_version_rows, worker._check_snapshot_anomaly = AsyncMock(return_value=0), AsyncMock()
    worker.update_resource_backup_info, worker.get_sla_policy = AsyncMock(), AsyncMock(return_value=None)
    worker._owned_elsewhere = AsyncMock(return_value=False)

    async def run(kind, answers, handler="backup_entra_single", extra=None):
        """One backup against the real client: {url: JSON or an error}, a list that is not named is empty."""
        graph = GraphClient.__new__(GraphClient)
        graph.GRAPH_URL = "https://graph.test"

        async def get(url, params=None, **_):
            answer = answers.get(url, {"value": []})
            if isinstance(answer, Exception):
                raise answer
            return dict(answer)

        graph._get = get
        scope = await store.new_scope()
        async with store.factory.begin() as s:
            resource = await s.get(models.Resource, store.resource)
            resource.type, resource.external_id, resource.display_name, resource.extra_data = kind, "u", "Thing", extra or {}
            (await s.get(models.Snapshot, scope.snapshot_id)).extra_data = {}
        async with store.factory() as s:
            resource, snapshot, tenant = [await s.get(m, i) for m, i in (
                (models.Resource, store.resource), (models.Snapshot, scope.snapshot_id), (models.Tenant, store.tenant))]
        result = await getattr(worker, handler)(graph, resource, snapshot, tenant, {})
        async with store.factory() as s:
            await worker.complete_snapshot(s, snapshot, result)
        async with store.factory() as s:
            row = await s.get(models.Snapshot, scope.snapshot_id)
            types = list(await s.scalars(select(models.SnapshotItem.item_type).where(models.SnapshotItem.snapshot_id == row.id)))
        return SimpleNamespace(status=row.status, types=sorted(types), reason=(row.extra_data or {}).get("degraded_reason"),
                               gaps={k: g["names"] for k, g in ((row.extra_data or {}).get("capture_gaps") or {}).items()})
    return run


WHOLE = {USER: {"id": "u"}, USER + "/contacts": {"value": [{"id": "c"}]}, USER + "/manager": {"id": "m"},
         USER + "/calendarView/delta": {"value": [{"id": "e", "type": "occurrence"}], "@odata.deltaLink": "d"},
         USER + "/directReports": {"value": [{"id": "r"}]}, USER + "/memberOf": {"value": [{"id": "g"}]}}
PARTS = {"": "Profile", "/contacts": "Contacts", "/calendarView/delta": "Calendar", "/manager": "Manager",
         "/directReports": "Direct reports", "/memberOf": "Group memberships"}


@pytest.mark.parametrize("path,name", PARTS.items(), ids=PARTS.values())
async def test_a_part_of_a_user_that_was_not_read_is_named(back_up, path, name):
    busy = await back_up(T.ENTRA_USER, {**WHOLE, USER + path: _error(503)})
    assert (busy.status, busy.gaps, len(busy.types)) == (S.PARTIAL, {"part_not_read_503": [name]}, 5) and name in busy.reason
    refused = await back_up(T.ENTRA_USER, {**WHOLE, USER + path: _error(403)})
    assert (refused.status, refused.gaps, len(refused.types)) == (S.COMPLETED, {"part_not_read_403": [name]}, 5)


async def test_a_user_with_nothing_missing_has_no_note(back_up):
    whole = await back_up(T.ENTRA_USER, WHOLE)
    assert (whole.status, whole.gaps, len(whole.types)) == (S.COMPLETED, {}, 6)
    none = _error(404, "MailboxNotEnabledForRESTAPI")
    bare = await back_up(T.ENTRA_USER, {USER: {"id": "u"}, USER + "/contacts": none, USER + "/calendarView/delta": none,
                                        USER + "/manager": _error(404, "Request_ResourceNotFound")})
    assert (bare.status, bare.gaps, bare.types) == (S.COMPLETED, {}, ["USER_PROFILE"])


@pytest.mark.parametrize("part", PARTS)
async def test_a_stop_inside_a_user_part_ends_the_turn(back_up, bw, part):
    with pytest.raises(bw.JobCancelledMidFlight):
        await back_up(T.ENTRA_USER, {**WHOLE, USER + part: bw.JobCancelledMidFlight("cancelled")})


async def test_calendar_events_are_kept_when_microsoft_gives_no_cursor(back_up):
    run = await back_up(T.ENTRA_USER, {**WHOLE, USER + "/calendarView/delta": {"value": [{"id": "e", "type": "occurrence"}]}})
    assert "CALENDAR_EVENT" in run.types


@pytest.mark.parametrize("answer,gap", [(_error(403), "part_not_read_403"), ({"id": "u"}, "part_not_read"), ({"id": "u", "key": "k"}, None)])
async def test_a_bitlocker_key_that_is_not_in_the_backup_is_named(back_up, answer, gap):
    run = await back_up(T.ENTRA_BITLOCKER_KEY, {"https://graph.test/informationProtection/bitlocker/recoveryKeys/u": answer}, "backup_bitlocker_key")
    assert (run.status, run.gaps) == (S.COMPLETED, {gap: ["Recovery key"]} if gap else {}) and run.types == ["BITLOCKER_RECOVERY_KEY"]


async def test_a_policy_microsoft_no_longer_has_is_not_shown_as_read_today(back_up):
    gone = {"https://graph.test/identity/conditionalAccess/policies/u": _error(404)}
    run = await back_up(T.ENTRA_CONDITIONAL_ACCESS, gone, "backup_conditional_access", {"raw": {"id": "u", "state": "enabled"}})
    assert run.types == ["CONDITIONAL_ACCESS_POLICY"] and run.gaps == {"part_not_read_404": ["Current definition of Thing"]}


@pytest.mark.parametrize("kind", [T.ENTRA_APP, T.ENTRA_SERVICE_PRINCIPAL, T.ENTRA_DEVICE])
async def test_an_object_that_left_the_directory_is_named(back_up, kind):
    run = await back_up(kind, {})
    assert (run.status, run.gaps, run.types) == (S.COMPLETED, {"part_not_read_404": ["Thing"]}, [])
