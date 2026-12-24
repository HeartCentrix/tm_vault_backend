"""Planner, To Do, Power Apps and Power Automate: what a backup could not read or store is named. Before, an item our storage
did not take was dropped and the run said COMPLETED; what Microsoft refused for good made every run PARTIAL, without a name."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import select, text

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from shared import models
from shared.power_platform_client import PowerPlatformClient
from shared.storage_bootstrap import _NOTIFY_TRIGGER_STATEMENTS

pytestmark = pytest.mark.integration
S, T = models.SnapshotStatus, models.ResourceType


def _error(status):
    request = httpx.Request("GET", "https://graph.microsoft.com/v1.0/x")
    return httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(status, request=request))


@pytest.fixture
async def back_up(store, bw, monkeypatch):
    async with store.factory.begin() as s:
        for ddl in _NOTIFY_TRIGGER_STATEMENTS:   # production fills a row's backend with a trigger where the writer does not
            if "default_snapshot_backend_id" in ddl or "_default_backend ON" in ddl:
                await s.execute(text(ddl))
        s.add(models.SystemConfig(id=1, active_backend_id=store.backend))
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    monkeypatch.setattr(bw.azure_storage_manager, "get_shard_for_resource", lambda *a: None)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "test"
    worker.flush_version_rows, worker._check_snapshot_anomaly = AsyncMock(return_value=0), AsyncMock()

    async def run(kind, client, lost="\0", extra=None):
        """One backup; storage refuses every blob whose path has ``lost`` in it."""
        async def upload(container, path, *a, **k):
            return {"success": lost not in path, "error": "storage down"}

        monkeypatch.setattr(bw, "upload_blob_with_retry", upload)
        worker.get_power_platform_client = lambda tenant: client
        scope = await store.new_scope()
        async with store.factory.begin() as s:
            resource = await s.get(models.Resource, store.resource)
            resource.type, resource.display_name = kind, "Thing"
            resource.extra_data = extra or {"environment_id": "env", "app_id": "x", "flow_id": "x"}
            (await s.get(models.Snapshot, scope.snapshot_id)).extra_data = {}
        async with store.factory() as s:
            resource, snapshot, tenant = [await s.get(m, i) for m, i in (
                (models.Resource, store.resource), (models.Snapshot, scope.snapshot_id), (models.Tenant, store.tenant))]
        result = await worker._backup_metadata_only(client, resource, snapshot, tenant, {})
        async with store.factory() as s:
            await worker.complete_snapshot(s, snapshot, result)
        async with store.factory() as s:
            row = await s.get(models.Snapshot, scope.snapshot_id)
            types = list(await s.scalars(select(models.SnapshotItem.item_type).where(models.SnapshotItem.snapshot_id == row.id)))
        return SimpleNamespace(status=row.status, types=sorted(types), reuse=row.reuse_of_snapshot_id,
                               gaps={k: (g["count"], g["names"]) for k, g in ((row.extra_data or {}).get("capture_gaps") or {}).items()})
    return run


def _planner(**changes):
    calls = dict(get_planner_plans_for_group=[{"id": "P1", "title": "Launch"}], get_planner_buckets=[{"id": "B1", "name": "Doing"}],
                 get_planner_tasks=[{"id": "T1", "title": "ship"}], get_planner_task_details=None)
    return SimpleNamespace(**{name: AsyncMock(return_value={"value": value} if value is not None else {"id": "T1"},
                                              side_effect=changes.get(name)) for name, value in calls.items()})


def _todo(tasks=({"id": "T1", "title": "milk"},), **changes):
    calls = dict(get_user_todo_lists=[{"id": "L1", "displayName": "Groceries"}], get_user_todo_tasks=list(tasks),
                 get_user_todo_task_checklist=[{"id": "c"}], get_user_todo_task_linked_resources=[{"id": "l"}])
    return SimpleNamespace(**{name: AsyncMock(return_value={"value": value}, side_effect=changes.get(name)) for name, value in calls.items()})


LISTS = [(T.PLANNER, _planner, "get_planner_buckets", "Buckets of plan Launch"), (T.PLANNER, _planner, "get_planner_tasks", "Tasks of plan Launch"),
         (T.PLANNER, _planner, "get_planner_task_details", "Details of task ship"), (T.TODO, _todo, "get_user_todo_tasks", "Tasks of list Groceries"),
         (T.TODO, _todo, "get_user_todo_task_checklist", "Checklist of task milk"),
         (T.TODO, _todo, "get_user_todo_task_linked_resources", "Links of task milk")]


@pytest.mark.parametrize("kind,graph,call,name", LISTS, ids=[c[2] for c in LISTS])
async def test_a_list_that_was_not_read_is_named(back_up, kind, graph, call, name):
    busy = await back_up(kind, graph(**{call: _error(503)}))
    assert (busy.status, busy.gaps) == (S.PARTIAL, {"part_not_read_503": (1, [name])})
    refused = await back_up(kind, graph(**{call: _error(403)}))
    assert (refused.status, refused.gaps) == (S.COMPLETED, {"part_not_read_403": (1, [name])})
    unclear = await back_up(kind, graph(**{call: _error(400)}))   # proves nothing: PARTIAL, as before
    assert (unclear.status, unclear.gaps) == (S.PARTIAL, {"part_not_read_400": (1, [name])})


@pytest.mark.parametrize("kind,graph,lost,name", [
    (T.PLANNER, _planner, "plan_P1", "Plan Launch"), (T.PLANNER, _planner, "bucket_B1", "Bucket Doing"),
    (T.PLANNER, _planner, "_details", "Details of task ship"), (T.TODO, _todo, "list_L1", "List Groceries"),
    (T.TODO, _todo, "_checklist", "Checklist of task milk")])
async def test_an_item_our_storage_did_not_take_makes_the_run_partial(back_up, kind, graph, lost, name):
    run = await back_up(kind, graph(), lost)
    assert (run.status, run.gaps) == (S.PARTIAL, {"part_unfinished": (1, [name])})
    whole = await back_up(kind, graph())
    assert (whole.status, whole.gaps, len(whole.types)) == (S.COMPLETED, {}, 4)


async def test_a_feature_microsoft_refuses_is_one_note_every_run_and_unchanged_runs_still_cost_nothing(back_up):
    """300 tasks whose details are closed: one row with a count and ten names, and the second run points at the first."""
    def graph():
        plan = _planner(get_planner_task_details=_error(403))
        plan.get_planner_tasks.return_value = {"value": [{"id": f"T{i}", "title": f"t{i}"} for i in range(300)]}
        return plan
    first, second = [await back_up(T.PLANNER, graph()) for _ in range(2)]
    for run in (first, second):
        ((kind, (count, names)),) = run.gaps.items()
        assert (run.status, kind, count, len(names)) == (S.COMPLETED, "part_not_read_403", 300, 10)
    assert len(first.types) == 302 and second.types == []


async def test_files_attached_to_a_task_are_said_not_to_be_stored(back_up):
    run = await back_up(T.TODO, _todo([{"id": "T1", "title": "milk", "hasAttachments": True}]))
    assert (run.status, run.gaps) == (S.COMPLETED, {"not_supported": (1, ["Attached files of task milk"])})


def _platform(package, connections=200):
    client = PowerPlatformClient("a", "b", "c")
    client.get_app = client.get_flow = AsyncMock(return_value={"properties": {}})
    client.export_app_package = client.export_flow_package = AsyncMock(
        return_value=None if isinstance(package, Exception) else package, side_effect=package if isinstance(package, Exception) else None)
    client._get = AsyncMock(return_value={"value": [{"id": "c"}]}, side_effect=None if connections == 200 else _error(connections))
    return client


@pytest.mark.parametrize("kind,what", [(T.POWER_APPS, "app"), (T.POWER_AUTOMATE, "flow")])
async def test_a_package_that_is_not_in_the_backup_is_named(back_up, kind, what):
    name = [f"Package of {what} Thing"]
    assert (await back_up(kind, _platform(b"zip"))).gaps == {}
    for package, status, gap in ((_error(403), S.COMPLETED, "part_not_read_403"), (None, S.COMPLETED, "part_not_read"),
                                 (_error(503), S.PARTIAL, "part_not_read_503"), (TimeoutError("slow"), S.PARTIAL, "part_unfinished")):
        run = await back_up(kind, _platform(package))
        assert (run.status, run.gaps) == (status, {gap: (1, name)}), package
    lost = await back_up(kind, _platform(b"zip"), "_package.zip")
    assert (lost.status, lost.gaps) == (S.PARTIAL, {"part_unfinished": (1, name)})


async def test_connections_microsoft_does_not_list_for_a_flow_are_named(back_up):
    run = await back_up(T.POWER_AUTOMATE, _platform(b"zip", 404))
    assert (run.status, run.gaps) == (S.COMPLETED, {"part_not_read_404": (1, ["Connections of flow Thing"])})
    lost = await back_up(T.POWER_AUTOMATE, _platform(b"zip"), "_connections")
    assert (lost.status, lost.gaps) == (S.PARTIAL, {"part_unfinished": (1, ["Connections of flow Thing"])})


async def test_an_object_none_of_which_could_be_stored_does_not_pass_for_an_empty_backup(back_up):
    with pytest.raises(RuntimeError, match="metadata upload failed"):
        await back_up(T.COPILOT, None, "metadata", {"a": 1})
