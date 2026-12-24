"""What a Power BI workspace backup could not read is named, and never taken for deleted. No live Microsoft requests."""
from datetime import datetime, timedelta
import json
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import select, text

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from test_files_left_out_are_named_postgres import backends
from shared import models
from shared.batch_rollup import snapshot_issue_details

pytestmark = pytest.mark.integration


def _answer(status):
    request = httpx.Request("GET", "https://api.powerbi.com/v1.0/myorg/groups/g")
    return httpx.HTTPStatusError("no", request=request, response=httpx.Response(status, request=request))


@pytest.fixture
async def workspace(store, bw, monkeypatch, backends):
    objects, scan = {}, {"workspaces": [{"id": "g", "name": "Workspace", "users": [{"id": "u"}], "datasets": [
        {"id": "m", "name": "Model A", "upstreamDataflows": [{"targetDataflowId": "d"}]}]}]}
    client = NS(refresh_token=None, scan_workspaces=AsyncMock(return_value=scan),
                get_item_definition=AsyncMock(return_value={"definition": {"parts": [{"path": "a", "payload": "e30="}]}}),
                get_dataset_datasources=AsyncMock(return_value=[{"id": "s"}]), get_dataset_refresh_schedule=AsyncMock(return_value={"days": []}),
                list_reports_in_group=AsyncMock(return_value=[]), list_dashboards_in_group=AsyncMock(return_value=[]),
                list_datasets_in_group=AsyncMock(return_value=[{"id": "m", "name": "Model A"}]),
                list_dataflows_in_group=AsyncMock(return_value=[{"objectId": "d", "name": "Flow"}]))
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id, worker.get_power_bi_client = "test", lambda _: client

    async def upload(container, path, body, shard):
        objects[path] = body
        return {"success": True}

    monkeypatch.setattr(bw, "azure_storage_manager", NS(get_shard_for_resource=lambda *a: None, get_container_name=lambda *a: "power-bi",
                                                        build_blob_path=lambda *a: "/".join(a)))
    monkeypatch.setattr(bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    source = NS(id=store.resource, display_name="Workspace", external_id="g", extra_data={"workspace_id": "g"})

    start, runs = datetime.utcnow().replace(hour=0, minute=0, second=0) - timedelta(days=6), []   # each key's time of day is fixed

    async def capture(hours=8, **message):
        """One more run, ``hours`` after the last one."""
        runs.append((runs[-1] if runs else start) + timedelta(hours=hours))
        client.get_item_definition.reset_mock()
        scope = await store.new_scope()
        async with store.factory.begin() as session:
            snap = await session.get(models.Snapshot, scope.snapshot_id)
            snap.extra_data, snap.created_at = {}, runs[-1]
            await worker.backup_power_bi_workspace(None, source, snap, NS(id=store.tenant), message)
            owed = (snap.delta_tokens_json or {}).get("files_failed", 0)
            snap.status = models.SnapshotStatus.PARTIAL if owed else models.SnapshotStatus.COMPLETED
        known = (await worker._get_power_bi_previous_state(source.id))["items"]
        gaps = {k: (g["count"], g["names"]) for k, g in (snap.extra_data.get("capture_gaps") or {}).items()}
        async with store.factory() as session:
            rows = (await session.scalars(select(models.SnapshotItem).where(models.SnapshotItem.snapshot_id == scope.snapshot_id))).all()
        shown = snapshot_issue_details({"status": snap.status.value, "capture_gaps": snap.extra_data.get("capture_gaps")}, None) if gaps else {}
        return NS(gaps=gaps, owed=owed, known=set(known), items=known, extra=snap.extra_data, id=snap.id, kind=snap.type.value,
                  rows={f"{r.item_type}:{r.external_id}": r for r in rows}, shown=shown,
                  asked=sorted(c.args[1] for c in client.get_item_definition.await_args_list),
                  defined={i.external_id: json.loads(objects[i.blob_path])["definition"] for i in known.values()
                           if i.item_type in ("POWER_BI_REPORT", "POWER_BI_SEMANTIC_MODEL")})

    return NS(client=client, capture=capture, objects=objects, scan=scan["workspaces"][0], store=store)


@pytest.mark.parametrize("answer,gap,owed", [({}, "part_not_read", 0), (403, "part_not_read_403", 0), (503, "part_not_read_503", 1)])
async def test_a_definition_microsoft_does_not_give_is_named(workspace, answer, gap, owed):
    if isinstance(answer, int):
        workspace.client.get_item_definition.side_effect = _answer(answer)
    else:
        workspace.client.get_item_definition.return_value = answer
    run = await workspace.capture()
    assert run.gaps == {gap: (1, ["Model A"])} and run.owed == owed


PART, OTHER = [{"definition": {"parts": [{"path": "a", "payload": p}]}} for p in ("e30=", "W10=")]


def _reports(workspace, count):
    workspace.scan["reports"] = [{"id": f"r{n}", "name": f"Report {n}", "modifiedDateTime": "2026-01-01"} for n in range(count)]


async def test_a_definition_is_read_when_the_listing_changes_and_else_once_a_day(workspace):
    """a64217d6 read it on a change of the listing only: a layout saved without one was in no backup until the weekly full
    run. Reading all of them at every run asked for 50 definitions three times a day."""
    _reports(workspace, 59)
    first = await workspace.capture()
    assert len(first.asked) == 60
    workspace.client.get_item_definition.return_value = OTHER   # saved without a word in the listing
    day = [await workspace.capture() for _ in range(3)]
    assert sorted(sum((run.asked for run in day), [])) == first.asked and all(10 <= len(run.asked) <= 30 for run in day)
    assert set(map(json.dumps, day[-1].defined.values())) == {json.dumps(OTHER["definition"])}
    assert (await workspace.capture(hours=0.01)).asked == []
    workspace.scan["reports"][7]["modifiedDateTime"] = "2026-02-02"
    changed = await workspace.capture(hours=0.01)
    assert changed.asked == ["r7"] and "POWER_BI_REPORT:r7" in changed.rows


@pytest.mark.parametrize("full", [False, True])
@pytest.mark.parametrize("answer,gap,owed", [(429, "part_not_read_429", 1), (403, "part_not_read_403", 0), (None, "part_unfinished", 1)])
async def test_a_failed_read_does_not_replace_a_good_definition(workspace, answer, gap, owed, full):
    """The newest restore point got a row without the definition: "definition payload missing" at the restore."""
    good = await workspace.capture()
    workspace.scan["datasets"][0]["configuredBy"] = "someone else"
    workspace.client.get_item_definition.side_effect = _answer(answer) if answer else httpx.ReadError("reset")
    run = await workspace.capture(forceFullBackup=full)
    assert run.gaps == {gap: (1, ["Model A"])} and run.owed == owed and run.kind == ("FULL" if full else "INCREMENTAL")
    assert run.defined == {"m": PART["definition"]} and ("POWER_BI_SEMANTIC_MODEL:m" in run.rows) == full
    assert run.items["POWER_BI_SEMANTIC_MODEL:m"].blob_path == good.items["POWER_BI_SEMANTIC_MODEL:m"].blob_path
    workspace.client.get_item_definition.side_effect, workspace.client.get_item_definition.return_value = None, OTHER
    after = await workspace.capture(hours=0.01)   # whatever its time of day
    assert after.asked == ["m"] and after.defined == {"m": OTHER["definition"]} and after.gaps == {}
    assert (await workspace.capture(hours=0.01)).asked == []


async def test_a_daily_read_that_failed_is_made_up_for_by_the_next_run(workspace):
    await workspace.capture()
    workspace.client.get_item_definition.side_effect = _answer(503)
    run = await workspace.capture(hours=24)
    assert run.asked == ["m"] and run.gaps == {"part_not_read_503": (1, ["Model A"])} and run.rows == {} and run.defined == {"m": PART["definition"]}
    workspace.client.get_item_definition.side_effect = None
    assert [(await workspace.capture(hours=0.01)).asked for _ in range(2)] == [["m"], []]


async def test_a_definition_that_never_came_is_said_by_every_run_and_asked_for_once_a_day(workspace):
    workspace.client.get_item_definition.side_effect = _answer(403)
    runs = [await workspace.capture() for _ in range(4)]
    assert [run.gaps for run in runs] == [{"part_not_read_403": (1, ["Model A"])}] * 4
    assert sum(len(run.asked) for run in runs[1:]) == 1 and [len(run.rows) for run in runs[1:]] == [0, 0, 0]
    workspace.client.get_item_definition.side_effect = None
    assert (await workspace.capture(hours=24)).defined == {"m": PART["definition"]}


@pytest.mark.parametrize("status", [401, 403])
async def test_a_closed_admin_api_is_the_tenants_setting(workspace, status):
    """Without the setting every workspace said at every run "1 item not finished by the backup, which tries again"."""
    workspace.client.scan_workspaces.side_effect = _answer(status)
    for _ in range(2):
        run = await workspace.capture()
        assert run.owed == 0 and run.gaps == {"power_bi_admin_setting": (1, ["Permissions and lineage"])}
        (row,) = run.shown["archiveItemErrors"]
        assert row["side"] == "tenant" and "read-only admin APIs" in row["reason"] and "again" not in row["reason"]


async def test_a_right_that_is_missing_for_good_does_not_make_the_run_partial(workspace):
    """The client has asked with a new token too. COMPLETED on a64217d6, which lost the parts without a word."""
    refused = RuntimeError("Could not acquire Power BI/Fabric token")
    refused.__cause__ = _answer(400)
    workspace.client.get_dataset_datasources.side_effect = _answer(401)
    workspace.client.get_item_definition.side_effect = refused
    run = await workspace.capture()
    assert run.owed == 0 and run.gaps == {"permission_missing": (2, ["Data sources of Model A", "Model A"])}
    assert run.shown["archiveItemErrors"][0]["side"] == "tenant"
    refused.__cause__ = httpx.ConnectError("no route")   # no answer from the sign-in: ours to ask again
    assert (await workspace.capture(hours=24)).owed == 1


async def test_a_failed_fabric_operation_is_microsofts_answer(workspace):
    workspace.client.get_item_definition.side_effect = RuntimeError("Power BI/Fabric LRO failed")
    run = await workspace.capture()
    assert run.owed == 0 and run.gaps == {"part_not_read": (1, ["Model A"])}


async def test_records_of_an_earlier_format_are_read_in_full_once(workspace):
    first = await workspace.capture()
    assert (await workspace.capture()).kind == "INCREMENTAL"
    async with workspace.store.factory.begin() as session:
        await session.execute(text("UPDATE snapshots SET extra_data = (extra_data::jsonb || '{\"incremental_strategy_version\": 1}')::json"))
    run = await workspace.capture()
    assert first.kind == run.kind == "FULL" and run.extra["full_reason"] == "strategy_version_changed"


async def test_dataflows_are_not_gone_because_their_list_failed(workspace):
    client = workspace.client
    client.scan_workspaces.side_effect = _answer(403)   # then the lists of the workspace are read
    assert "POWER_BI_DATAFLOW:d" in (await workspace.capture()).known
    client.list_dataflows_in_group.side_effect = _answer(503)
    run = await workspace.capture()
    assert "POWER_BI_DATAFLOW:d" in run.known and run.gaps["part_not_read_503"] == (1, ["List of dataflows"])
    client.list_dataflows_in_group.side_effect, client.list_dataflows_in_group.return_value = None, []
    assert "POWER_BI_DATAFLOW:d" not in (await workspace.capture()).known


async def test_a_scan_of_another_workspace_is_not_this_one(workspace):
    workspace.scan["id"] = "other"
    run = await workspace.capture()
    assert "POWER_BI_WORKSPACE:g" in run.known and "POWER_BI_WORKSPACE:other" not in run.known
    assert run.gaps == {"part_not_read": (1, ["Permissions and lineage"])} and run.owed == 0


@pytest.mark.parametrize("status,owed", [(403, 0), (503, 3)])
async def test_lists_and_settings_that_cannot_be_read_are_named_and_delete_nothing(workspace, status, owed):
    before = await workspace.capture()
    assert before.gaps == {} and {"POWER_BI_PERMISSIONS:g:permissions", "POWER_BI_LINEAGE:m:lineage", "POWER_BI_DATASOURCE:m:datasources",
                                  "POWER_BI_REFRESH_SCHEDULE:m:refresh-schedule"} <= before.known
    client, refusal = workspace.client, _answer(status)
    for call in (client.scan_workspaces, client.list_dataflows_in_group, client.get_dataset_datasources, client.get_dataset_refresh_schedule):
        call.side_effect = refusal
    run = await workspace.capture()
    lists = ["List of dataflows", "Data sources of Model A", "Refresh schedule of Model A"]
    assert run.gaps == ({"part_not_read_503": (4, lists + ["Permissions and lineage"])} if owed else
                        {"part_not_read_403": (3, lists), "power_bi_admin_setting": (1, ["Permissions and lineage"])})
    assert run.owed == owed and before.known <= run.known
    for call in (client.scan_workspaces, client.list_dataflows_in_group, client.get_dataset_datasources, client.get_dataset_refresh_schedule):
        call.side_effect = None
    client.scan_workspaces.return_value = {"workspaces": [{"id": "g", "name": "Workspace"}]}   # read again, and the model is gone
    assert "POWER_BI_LINEAGE:m:lineage" not in (await workspace.capture()).known
