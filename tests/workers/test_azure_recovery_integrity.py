"""Offline handler and worker checks with simulated Azure, ODBC and job state."""
import importlib.util
from contextlib import nullcontext
from pathlib import Path
import sys
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

ROOT = Path(__file__).resolve().parents[2] / "workers/azure-workload-worker"
pytestmark = pytest.mark.asyncio


@pytest.fixture
def azure(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    for module in ("pyodbc", "azure.mgmt.sql.aio", "azure.mgmt.compute.aio",
                   "azure.mgmt.compute.models", "azure.mgmt.network.aio",
                   "handlers.vm_handler", "handlers.sql_handler", "azure.mgmt.rdbms.postgresql.aio",
                   "azure.mgmt.rdbms.postgresql_flexibleservers.aio"):
        monkeypatch.setitem(sys.modules, module, Mock())

    def load(name, path):
        spec = importlib.util.spec_from_file_location(name, ROOT / path)
        mod = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, mod)
        spec.loader.exec_module(mod)
        return mod

    vm = load("handlers.vm_restore_handler", "handlers/vm_restore_handler.py")
    sql = load("handlers.sql_restore_handler", "handlers/sql_restore_handler.py")
    load("handlers.postgres_handler", "handlers/postgres_handler.py")
    main = load("offline_azure_recovery", "main.py")
    blobs = {}

    async def listing(name_starts_with):
        for name in blobs:
            if name.startswith(name_starts_with):
                yield NS(name=name)

    shard = Mock(account_name="synthetic", kind="azure_blob")
    shard.get_async_client.return_value.get_container_client.return_value.list_blobs = listing
    monkeypatch.setattr(vm.azure_storage_manager, "get_default_shard", lambda: shard)
    monkeypatch.setattr(vm, "get_arm_credential", Mock())
    monkeypatch.setattr(sql, "get_arm_credential", Mock())

    def client(**params):
        return nullcontext(NS(download_blob=lambda: NS(readall=lambda: blobs[params["blob_name"]])))

    monkeypatch.setattr("azure.storage.blob.BlobClient", client)
    return NS(vm=vm, sql=sql, main=main, blobs=blobs, tenant=NS(id=uuid4(), subscription_id="test"))


async def test_vm_requires_exact_vhd_before_any_import(azure):
    vm = azure.vm.VmRestoreHandler()
    compute = Mock()
    compute.disks.begin_create_or_update = AsyncMock(return_value=NS(result=AsyncMock(return_value=NS(id="disk"))))
    azure.vm.ComputeManagementClient.return_value = compute
    config = {"vm_name": "Source", "os_disk": {"name": "real-name", "os_type": "Windows"},
              "data_disks": [{"name": "Data", "lun": 3}]}
    vm._load_vm_config = AsyncMock(return_value=config)
    snap = NS(id=uuid4(), blob_path="Source/point/")
    azure.blobs.update({"Source/point/data-Data2.vhd": b"x", "Source/point/os-Source-os-disk.vhd": b"y"})
    with pytest.raises(ValueError, match="No VHD"):
        await vm._create_disks_from_backup(compute, "rg", "target", config, snap, azure.tenant)
    assert not (await vm.restore_disk(azure.tenant, snap, "Data", {}))["success"]
    compute.disks.begin_create_or_update.assert_not_awaited()
    azure.blobs["Source/point/data-Data.vhd"] = b"z"
    disks = await vm._create_disks_from_backup(compute, "rg", "target", config, snap, azure.tenant)
    assert disks[1]["lun"] == 3
    assert (await vm.restore_disk(azure.tenant, snap, "Source-os-disk", {}))["success"]
    assert (await vm.restore_disk(azure.tenant, snap, "real-name", {}))["success"]
    calls = [c.kwargs["disk"] for c in compute.disks.begin_create_or_update.await_args_list]
    assert calls[1]["creation_data"]["source_uri"].endswith("/data-Data.vhd")
    assert "os_type" not in calls[1]
    assert all(calls[i]["os_type"] == "Windows" for i in (0, 2, 3))


@pytest.mark.parametrize("case", ["full", "schema_only", "comments", "rejected", "truncated", "delta", "missing"])
async def test_sql_transaction(azure, case):
    sql = azure.sql.SqlRestoreHandler()
    sql._ensure_database = AsyncMock()
    azure.sql.settings = NS(MICROSOFT_CLIENT_ID="test", MICROSOFT_CLIENT_SECRET="synthetic")
    azure.sql.SqlManagementClient.return_value.databases.get = AsyncMock(return_value=NS(status="Online"))
    conn = azure.sql.pyodbc.connect.return_value
    cursor = conn.cursor.return_value
    if case == "rejected":
        cursor.execute.side_effect = [None, None, RuntimeError("row rejected")]
    snap = NS(extra_data={"schema_blob": "schema/", "data_blob_prefix": "data",
                          "mode": "AFI_STREAMING", "tables_exported": 1})
    azure.blobs["schema/sql/dbo/Tables/t"] = b"-- only" if case == "comments" else b"CREATE TABLE t (i int)"
    if case != "missing":
        azure.blobs["data/dbo.t.sql"] = b"-- delta"
        if case != "delta":
            azure.blobs["data/dbo.t.json"] = (b'{"table":"t","columns":["i"],"rows":[[1],{}]}' if case == "truncated"
                                              else b'{"table":"t","columns":["i"],"rows":[[1],{"i":2}]}')
    fn = sql.restore_schema_only if case in ("schema_only", "comments") else sql.restore_full
    result = await fn(azure.tenant, snap, {"target_server_name": "target", "target_database_name": "db",
                                        "target_resource_group": "rg", "configure_firewall": False})
    if case in ("full", "schema_only"):
        assert result["success"], result
        assert result["rows_restored"] == (2 if case == "full" else 0)
        assert cursor.execute.call_count == (3 if case == "full" else 1)
        conn.commit.assert_called_once()
    else:
        assert not result["success"]
        conn.commit.assert_not_called()
        if case in ("comments", "truncated", "rejected"):
            conn.rollback.assert_called_once()


@pytest.mark.parametrize("mode,success", [("SCHEMA_ONLY", True), ("DATA_ONLY", False), ("INVALID", False)])
async def test_worker_propagates_mode_and_terminal_audit(azure, mode, success):
    main = azure.main
    worker = main.AzureWorkloadWorker()
    worker._audit_restore_event = AsyncMock()
    worker.pg_restore_handler.restore = AsyncMock(return_value={"success": success})
    sid, rid = uuid4(), uuid4()
    job = NS(status=main.JobStatus.QUEUED, type=main.JobType.RESTORE, resource_id=rid,
             tenant_id=azure.tenant.id, spec={"snapshot_ids": [str(sid)], "azureRestoreMode": mode})
    resource = NS(tenant_id=azure.tenant.id, display_name="test", type="AZURE_POSTGRESQL")
    session = NS(get=AsyncMock(side_effect=[job, resource, NS(resource_id=rid), azure.tenant, job]),
                 scalar=AsyncMock(return_value=main.JobStatus.RUNNING), commit=AsyncMock())
    main.async_session_factory = lambda: nullcontext(session)
    await worker.process_restore_message("azure.restore.postgres", {
        "jobId": str(uuid4()), "snapshotIds": [str(sid)], "spec": {"azureRestoreMode": mode}})
    if mode == "INVALID":
        worker.pg_restore_handler.restore.assert_not_awaited()
    else:
        assert worker.pg_restore_handler.restore.await_args.args[2]["mode"] == mode
    assert job.status == (main.JobStatus.COMPLETED if success else main.JobStatus.FAILED)
    assert job.progress_pct == 100
    assert [c.kwargs["action"] for c in worker._audit_restore_event.await_args_list] == [
        "RESTORE_RUNNING", "RESTORE_COMPLETED" if success else "RESTORE_FAILED"]


async def test_partial_pg_capture_keeps_only_recoverable_databases(azure, monkeypatch):
    main = azure.main
    worker = main.AzureWorkloadWorker()
    handler = worker.pg_handler
    monkeypatch.setattr(sys.modules["handlers.postgres_handler"], "update_job_pct", AsyncMock())
    job = NS(status=main.JobStatus.QUEUED, spec={})
    resource = NS(type="AZURE_POSTGRESQL", id=uuid4(), tenant_id=azure.tenant.id,
                  extra_data={"server_name": "srv", "database_name": "bad"}, external_id="srv",
                  azure_resource_group="rg", azure_subscription_id="sub", storage_bytes=0,
                  last_backup_at=None, display_name="test")
    session = NS(get=AsyncMock(side_effect=[job, resource]), add=Mock(),
                 execute=AsyncMock(return_value=NS(scalar_one_or_none=lambda: azure.tenant)), commit=AsyncMock(),
                 refresh=AsyncMock(), no_autoflush=nullcontext())
    main.async_session_factory = lambda: nullcontext(session)
    handler._list_server_databases = AsyncMock(return_value=["bad", "good"])
    probe = NS(fetch=AsyncMock(return_value=[{"datname": "template0"}]), close=AsyncMock())
    handler._get_azure_ad_connection = AsyncMock(side_effect=[probe, RuntimeError("denied"), NS(close=AsyncMock())])
    handler._capture_configuration = AsyncMock(return_value={})
    handler._stream_tables = AsyncMock(return_value={"tables_count": 3, "total_bytes": 10})
    handler._capture_schema = AsyncMock(return_value={"prefix": "schema/"})
    handler._persist_snapshot_items_multi = AsyncMock()
    await worker.process_backup_message({"jobId": str(uuid4()), "resourceId": str(resource.id)})
    snap = session.add.call_args.args[0]
    assert snap.status == main.SnapshotStatus.PARTIAL
    assert job.status == main.JobStatus.PARTIAL
    assert resource.last_backup_at is None and resource.last_backup_status == "PARTIAL"
    assert snap.extra_data["failed_databases"] == ["bad"]
    assert snap.extra_data["database_name"] == "good"
    assert snap.extra_data["table_counts"] == {"good": 3}
    assert list(snap.extra_data["data_prefixes"]) == ["good"]
    assert handler._get_azure_ad_connection.await_count == 3


async def test_sql_pitr_uses_snapshot_source_and_waits_for_destination_id(azure):
    handler = azure.sql.SqlRestoreHandler()
    snap = NS(extra_data={"subscription_id": "original", "server_name": "src",
                          "resource_group": "rg", "database_name": "db"})
    params = {"target_subscription_id": "other", "target_server_name": "dest",
              "target_database_name": "recovered", "restore_point": "2026-01-01T00:00:00Z"}
    result = AsyncMock(return_value=NS(id="database-id"))
    begin = AsyncMock(return_value=NS(result=result))
    azure.sql.SqlManagementClient.return_value.databases.begin_create_or_update = begin
    response = await handler.restore_pitr(azure.tenant, snap, params)
    assert response["database_id"] == "database-id"
    assert begin.await_args.kwargs["server_name"] == "dest"
    assert begin.await_args.kwargs["parameters"]["source_database_id"] == (
        "/subscriptions/original/resourceGroups/rg/providers/Microsoft.Sql/servers/src/databases/db")
    with pytest.raises(ValueError, match="differs"):
        await handler.restore_pitr(azure.tenant, snap, dict(params, source_database_name="wrong"))
    begin.assert_awaited_once()
    result.return_value = NS(id=None)
    with pytest.raises(ValueError, match="no database ID"):
        await handler.restore_pitr(azure.tenant, snap, params)


async def test_vm_recovery_requires_network_and_attaches_exact_disks(azure):
    handler = azure.vm.VmRestoreHandler()
    compute = azure.vm.ComputeManagementClient.return_value
    network = azure.vm.NetworkManagementClient.return_value
    compute.disks.begin_create_or_update = AsyncMock(side_effect=[
        NS(result=AsyncMock(return_value=NS(id=name))) for name in ("os", "data")])
    compute.virtual_machines.begin_create_or_update = AsyncMock(
        return_value=NS(result=AsyncMock(return_value=NS(id="vm", name="restored"))))
    network.network_interfaces.begin_create_or_update = AsyncMock(
        return_value=NS(result=AsyncMock(return_value=NS(id="nic"))))
    handler._load_vm_config = AsyncMock(return_value={"vm_name": "src", "os_disk": {"os_type": "Linux"},
                                                     "data_disks": [{"name": "d", "lun": 2}]})
    handler._load_network_config = AsyncMock(return_value={})
    snap = NS(id=uuid4(), blob_path="src/point/")
    azure.blobs.update({"src/point/os-src-os-disk.vhd": b"x", "src/point/data-d.vhd": b"y"})
    assert not (await handler.restore_vm(azure.tenant, snap, {}))["success"]
    compute.disks.begin_create_or_update.assert_not_awaited()
    handler._load_network_config.return_value = {"network_interfaces": [
        {"name": "net", "primary": None, "ip_configurations": [{"subnet_id": "subnet"}]}]}
    result = await handler.restore_vm(azure.tenant, snap, {})
    assert result["success"], result
    params = compute.virtual_machines.begin_create_or_update.await_args.kwargs["parameters"]
    assert params["network_profile"]["network_interfaces"] == [{"id": "nic", "primary": True}]
    assert params["storage_profile"]["os_disk"]["managed_disk"]["id"] == "os"
    disk, = params["storage_profile"]["data_disks"]
    assert disk["managed_disk"]["id"] == "data" and disk["lun"] == 2
