"""What a Power BI workspace backup could not read is named, and never taken for deleted. No live Microsoft requests."""
import json
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock

import httpx
import pytest

from test_chat_catalogue_postgres import store
from test_copy_worker_handoff_postgres import bw
from shared import models

pytestmark = pytest.mark.integration


def _answer(status):
    request = httpx.Request("GET", "https://api.powerbi.com/v1.0/myorg/groups/g")
    return httpx.HTTPStatusError("no", request=request, response=httpx.Response(status, request=request))


@pytest.fixture
async def workspace(store, bw, monkeypatch):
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

    async def capture():
        scope = await store.new_scope()
        async with store.factory.begin() as session:
            snap = await session.get(models.Snapshot, scope.snapshot_id)
            snap.extra_data = {}
            await worker.backup_power_bi_workspace(None, source, snap, NS(id=store.tenant), {})
            snap.status = models.SnapshotStatus.COMPLETED
        known = (await worker._get_power_bi_previous_state(source.id))["items"]
        gaps = {k: (g["count"], g["names"]) for k, g in (snap.extra_data.get("capture_gaps") or {}).items()}
        return NS(gaps=gaps, owed=(snap.delta_tokens_json or {}).get("files_failed", 0), known=set(known), items=known)

    return NS(client=client, capture=capture, objects=objects)


@pytest.mark.parametrize("answer,gap,owed", [({}, "part_not_read", 0), (403, "part_not_read_403", 0), (503, "part_not_read_503", 1)])
async def test_a_definition_microsoft_does_not_give_is_named(workspace, answer, gap, owed):
    if isinstance(answer, int):
        workspace.client.get_item_definition.side_effect = _answer(answer)
    else:
        workspace.client.get_item_definition.return_value = answer
    run = await workspace.capture()
    assert run.gaps == {gap: (1, ["Model A"])} and run.owed == owed


async def test_a_changed_definition_is_stored_when_the_listing_looks_the_same(workspace):
    await workspace.capture()
    workspace.client.get_item_definition.return_value = {"definition": {"parts": [{"path": "a", "payload": "W10="}]}}
    run = await workspace.capture()
    stored = json.loads(workspace.objects[run.items["POWER_BI_SEMANTIC_MODEL:m"].blob_path])
    assert "W10=" in json.dumps(stored) and run.gaps == {}


@pytest.mark.parametrize("status,owed", [(403, 0), (503, 3)])
async def test_lists_and_settings_that_cannot_be_read_are_named_and_delete_nothing(workspace, status, owed):
    before = await workspace.capture()
    assert before.gaps == {} and {"POWER_BI_PERMISSIONS:g:permissions", "POWER_BI_LINEAGE:m:lineage", "POWER_BI_DATASOURCE:m:datasources",
                                  "POWER_BI_REFRESH_SCHEDULE:m:refresh-schedule"} <= before.known
    client, refusal = workspace.client, _answer(status)
    for call in (client.scan_workspaces, client.list_dataflows_in_group, client.get_dataset_datasources, client.get_dataset_refresh_schedule):
        call.side_effect = refusal
    run = await workspace.capture()
    assert run.gaps == {f"part_not_read_{status}": (4, ["List of dataflows", "Data sources of Model A", "Refresh schedule of Model A",
                                                        "Permissions and lineage"])}
    assert run.owed == owed and before.known <= run.known
    for call in (client.scan_workspaces, client.list_dataflows_in_group, client.get_dataset_datasources, client.get_dataset_refresh_schedule):
        call.side_effect = None
    client.scan_workspaces.return_value = {"workspaces": [{"id": "g", "name": "Workspace"}]}   # read again, and the model is gone
    assert "POWER_BI_LINEAGE:m:lineage" not in (await workspace.capture()).known
