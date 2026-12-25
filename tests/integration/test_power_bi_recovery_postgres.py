"""Synthetic Fabric workspace capture, incremental assembly and restore receipts."""
import json
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import ANY, AsyncMock

import httpx
import pytest

from test_chat_catalogue_postgres import store
from test_chat_catalogue_reads import load
from test_copy_worker_handoff_postgres import bw
from shared import models

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("case", ["resume", "corrupt", "missing_id", "ambiguous", "missing_definition", "refused_definition", "busy_definition"])
async def test_power_bi_workspace_replay(store, bw, monkeypatch, case):
    gap = {"missing_definition": "part_not_read", "refused_definition": "part_not_read_403", "busy_definition": "part_not_read_503"}.get(case)
    objects = {}
    source = NS(id=store.resource, display_name="Workspace", external_id="source", extra_data={})
    tenant = NS(id=store.tenant)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "test"
    artifacts = [worker._build_power_bi_artifact_descriptor(
        item_type=kind, external_id=key, name=name, folder_path="items",
        artifact={"id": key, "name": name, **extra}, fabric_item_type=fabric,
        definition_supported=True, restore_supported=True)
        for kind, key, name, fabric, extra in (
            ("POWER_BI_REPORT", "r", "Report A", "Report", {"datasetId": "m"}),
            ("POWER_BI_SEMANTIC_MODEL", "m", "Model A", "SemanticModel", {}))]
    worker._collect_power_bi_artifacts = AsyncMock(return_value=(
        artifacts, {"admin_scan_available": True, "governance_complete": True}))
    definitions = {key: {"parts": [{"path": key + ".json", "payload": "e30="}]} for key in ("r", "m")}

    async def fetch(workspace, item, **kwargs):
        if item == "m" and case == "missing_definition":
            return {}
        if item == "m" and gap:
            answer = httpx.Response(int(gap[-3:]), request=httpx.Request("POST", "https://api.fabric.microsoft.com/v1/x"))
            raise httpx.HTTPStatusError("no", request=answer.request, response=answer)
        return {"definition": definitions[item]}

    async def upload(container, path, body, shard):
        objects[path] = body
        return {"success": True}

    async def download(container, path):
        return objects[path]

    backend = NS(download_blob=download)
    manager = NS(get_shard_for_resource=lambda *args: backend, get_shard_for_item=lambda row: backend,
                 get_container_name=lambda *args: "power-bi", build_blob_path=lambda *args: "/".join(args))
    client = NS(refresh_token=None, get_item_definition=fetch)
    worker.get_power_bi_client = lambda _: client
    monkeypatch.setattr(bw, "azure_storage_manager", manager)
    monkeypatch.setattr(bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(bw, "async_session_factory", store.factory)

    async with store.factory.begin() as session:
        resource = await session.get(models.Resource, source.id)
        resource.type = models.ResourceType.POWER_BI
        resource.extra_data = {"workspace_id": source.external_id}

    async def capture(full=False):
        scope = await store.new_scope()
        async with store.factory.begin() as session:
            snap = await session.get(models.Snapshot, scope.snapshot_id)
            snap.extra_data = {}
            result = await worker.backup_power_bi_workspace(None, source, snap, tenant, {"fullBackup": full})
            snap.status = models.SnapshotStatus.COMPLETED
        return snap, result

    snap, result = await capture()
    assert result["item_count"] == 2
    if gap:
        # named; the run is only owed (PARTIAL) when Microsoft was busy, not when it refused or sent nothing usable
        assert snap.extra_data["capture_gaps"].pop(gap) == {"count": 1, "names": ["Model A"], "providerError": ANY}
        assert snap.extra_data["capture_gaps"] == {}
        assert (snap.delta_tokens_json or {}).get("files_failed", 0) == int(case == "busy_definition")
    else:
        assert "capture_gaps" not in snap.extra_data
        _, unchanged = await capture()
        assert unchanged["item_count"] == 0
        definitions["r"]["parts"][0]["payload"] = "W10="
        # The list of the workspace does not show such a change: each definition is asked for once a day.
        monkeypatch.setattr(bw, "_once_a_day", lambda *_: True)
        snap, changed = await capture()
        assert changed["item_count"] == 1

    state = await worker._get_power_bi_previous_state(source.id)
    items = list(state["items"].values())
    assert len(items) == 2
    assert all(item.backend_id == store.backend for item in items)
    model = next(item for item in items if item.external_id == "m")
    if case == "corrupt":
        objects[model.blob_path] = objects[model.blob_path].replace(b"e30=", b"W10=")
    elif not gap:
        assert json.loads(objects[model.blob_path])["definition"] == definitions["m"]

    monkeypatch.syspath_prepend(str(Path(__file__).parents[2] / "workers/restore-worker"))
    rw = load("power_bi_replay_worker", "workers/restore-worker/main.py")
    from archive_restore import ImportReceipts
    reader = rw.RestoreWorker.__new__(rw.RestoreWorker)
    async with store.factory() as session:
        point = await reader.fetch_snapshot_items(session, [str(snap.id)], [])
        assert {r.id for r in point} == {r.id for r in items}
        api = load("power_bi_snapshot_api", "services/snapshot-service/main.py")
        listing = await api.list_snapshot_items(str(snap.id), page=1, size=1000, itemType=None, db=session)
        assert {item.id for item in listing.content} == {str(item.id) for item in point}
        assert all(item.blobPath for item in listing.content)
        assert sum(item.metadata["restore_supported"] for item in listing.content) == (
            1 if gap else 2
        )
    if case == "resume":
        # Deletions remove the earlier version from the assembled point.
        artifacts.pop(0)
        deleted, _ = await capture()
        async with store.factory() as session:
            live = await reader.fetch_snapshot_items(session, [str(deleted.id)], [])
            assert [r.external_id for r in live] == ["m"]
            assert not await reader.fetch_snapshot_items(session, [str(deleted.id)], [], folder_paths=["items"],
                                                         excluded_item_ids=[str(model.id)])
        artifacts.clear()
        empty, _ = await capture(full=True)
        async with store.factory() as session:
            assert not await reader.fetch_snapshot_items(session, [str(empty.id)], [])
            historical = await reader.fetch_snapshot_items(session, [str(snap.id)], [])
            assert {r.id for r in historical} == {r.id for r in items}
    monkeypatch.setattr(rw, "azure_storage_manager", manager)
    monkeypatch.setattr(rw, "with_item_resource", AsyncMock(side_effect=lambda row: row))
    target = NS(id=source.id, external_id="target", type="POWER_BI", extra_data={})
    existing = [{"id": key, "type": "SemanticModel", "displayName": "Model A"}
                for key in ("x", "y")] if case == "ambiguous" else []
    client.list_fabric_items = AsyncMock(return_value=existing)
    client.create_item = AsyncMock(side_effect=[{} if case == "missing_id" else {"id": "new-m"}, {"id": "new-r"}])
    client.update_item_definition = AsyncMock()
    client.rebind_report_in_group = AsyncMock(side_effect=[RuntimeError("interrupted"), None])
    receipts = ImportReceipts(store.factory, snap.job_id)

    async def restore(resume=False):
        restorer = rw.RestoreWorker.__new__(rw.RestoreWorker)
        restorer.get_power_bi_client = lambda _: client
        restorer._job_receipts = lambda: receipts
        monkeypatch.setattr(rw, "job_resumed", lambda: resume)
        return await restorer._restore_power_bi_items(None, target, items, tenant)

    result = await restore()
    client.update_item_definition.assert_not_awaited()
    if case != "resume":
        assert result["failed_count"] == 2 and result["restored_count"] == 0
        assert result["manual_actions"]
        assert client.create_item.await_count == int(case == "missing_id")
        client.rebind_report_in_group.assert_not_awaited()
        return
    assert result["failed_count"] == result["restored_count"] == 1
    result = await restore(True)
    assert result["restored_count"] == 2 and not result["failed_count"]
    assert client.create_item.await_count == 2
    assert [call.kwargs["definition"] for call in client.create_item.await_args_list] == [
        definitions["m"], definitions["r"]]
    assert client.rebind_report_in_group.await_count == 2
    client.rebind_report_in_group.assert_awaited_with("target", "new-r", "new-m")
    assert all(row[0] == "done" for row in (await receipts.load()).values())


@pytest.mark.parametrize("status,owed", [(403, 0), (503, 1)])
async def test_a_dataflow_list_that_cannot_be_read_is_named_and_deletes_nothing(store, bw, monkeypatch, status, owed):
    """The workspace is still backed up. What the last backup knows of its dataflows is not marked as deleted."""
    answer = httpx.Response(status, request=httpx.Request("GET", "https://api.powerbi.com/v1.0/myorg/groups/g/dataflows"))
    dataflows = AsyncMock(return_value=[{"objectId": "d", "name": "Flow"}])
    one = AsyncMock(return_value={"definition": {"parts": [{"path": "a", "payload": "e30="}]}})
    client = NS(refresh_token=None, scan_workspaces=AsyncMock(side_effect=RuntimeError("no admin")), get_item_definition=one,
                list_reports_in_group=AsyncMock(return_value=[]), list_dashboards_in_group=AsyncMock(return_value=[]),
                list_datasets_in_group=AsyncMock(return_value=[]), list_dataflows_in_group=dataflows)
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id, worker.get_power_bi_client = "test", lambda _: client
    monkeypatch.setattr(bw, "azure_storage_manager", NS(get_shard_for_resource=lambda *args: None, get_container_name=lambda *args: "power-bi",
                                                        build_blob_path=lambda *args: "/".join(args)))
    monkeypatch.setattr(bw, "upload_blob_with_retry", AsyncMock(return_value={"success": True}))
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    source = NS(id=store.resource, display_name="Workspace", external_id="g", extra_data={"workspace_id": "g"})

    async def capture():
        scope = await store.new_scope()
        async with store.factory.begin() as session:
            snap = await session.get(models.Snapshot, scope.snapshot_id)
            snap.extra_data = {}
            await worker.backup_power_bi_workspace(None, source, snap, NS(id=store.tenant), {})
            snap.status = models.SnapshotStatus.COMPLETED
        return snap

    # The admin scan is closed here: that is named by every run, and nothing else.
    assert [g["names"] for g in (await capture()).extra_data["capture_gaps"].values()] == [["Permissions and lineage"]]
    dataflows.side_effect = httpx.HTTPStatusError("no", request=answer.request, response=answer)
    snap = await capture()
    assert snap.extra_data["capture_gaps"][f"part_not_read_{status}"]["names"] == ["List of dataflows"]
    assert (snap.delta_tokens_json or {}).get("files_failed", 0) == owed
    assert "POWER_BI_DATAFLOW:d" in (await worker._get_power_bi_previous_state(source.id))["items"]
    dataflows.side_effect, dataflows.return_value = None, []
    await capture()
    assert "POWER_BI_DATAFLOW:d" not in (await worker._get_power_bi_previous_state(source.id))["items"]   # read, and gone
