"""An explicit SharePoint full backup re-reads libraries and lists."""
from __future__ import annotations

import ast
import asyncio
import copy
import importlib.util
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest


WORKER = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
spec = importlib.util.spec_from_file_location("sharepoint_full_worker", WORKER)
worker = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = worker
spec.loader.exec_module(worker)


class EndOfIntake(Exception):
    """Stop after the provider reads, before the downstream backup writes."""


class Session:
    def __init__(self, snapshot, resource):
        self.snapshot = snapshot
        self.resource = resource
        self.added = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        pass

    async def get(self, model, key):
        if model is worker.Snapshot:
            return self.snapshot
        assert model is worker.Resource
        return self.resource

    def add(self, row):
        self.added.append(row)

    async def scalar(self, *args):
        return True         # the run is not cancelled: it may move its cursor

    async def execute(self, statement, params=None):
        if params is not None:
            if "permissions_unread" in str(statement):  # files whose permissions this run could not read: none
                assert set(params) == {"sid", "drives"}
                return SimpleNamespace(all=lambda: [])
            assert "FROM snapshot_partitions" in str(statement)
            assert set(params) == {"sid"}
            return SimpleNamespace(all=lambda: [])
        return SimpleNamespace(first=lambda: True)

    async def commit(self):
        pass


class Site:
    def __init__(self, *, issue_cursors=False):
        self.drive_reads = {}
        self.list_reads = []
        self.issue_cursors = issue_cursors

    async def get_sharepoint_subsites(self, site):
        return {"value": [{"id": "subsite"}]}

    async def list_sharepoint_site_drives(self, site):
        return [{"id": f"{site}-drive"}]

    async def iter_sharepoint_site_all_drive_items(self, site, tokens, holder, *, allowed_drive_ids):
        drive_id = f"{site}-drive"
        token = tokens.get(drive_id)
        self.drive_reads[site] = token
        for item in (["changed"] if token else ["unchanged", "changed"]):
            yield {"id": f"{site}-{item}", "_drive_id": drive_id}
        if self.issue_cursors:
            holder[drive_id] = {"deltaLink": f"new-{site}-cursor"}

    async def get_sharepoint_site_lists(self, site, *, strict_rest):
        return {
            "_site_web_url": f"https://fixture.example/sites/{site}",
            "value": [{"id": f"{site}-{key}", "list": {"template": "genericList"},
                       "_rest_signature": {"kind": key}} for key in ("unchanged", "edited")],
        }

    async def get_sharepoint_person_fields(self, host, url, list_id):
        return []

    async def iter_sharepoint_list_items_via_rest(self, host, url, list_id, *, modified_since=None, person_fields):
        self.list_reads.append((list_id, modified_since))
        for item in ([2] if modified_since else [1, 2]):
            yield {"Id": item}


@pytest.fixture
def setup(monkeypatch):
    resource = SimpleNamespace(
        id=uuid.uuid4(), external_id="root", display_name="Fixture",
        extra_data={
            "delta_token": "legacy-root",
            "subsite_delta_tokens": {"subsite": "legacy-subsite"},
            "drive_delta_tokens_by_site": {
                "root": {"root-drive": "legacy-drive"},
                "subsite": {"subsite-drive": "subsite-drive-cursor"},
            },
        },
    )
    snapshot = SimpleNamespace(id=uuid.uuid4(), extra_data={})
    tenant = SimpleNamespace(id=uuid.uuid4())
    worker_instance = worker.BackupWorker.__new__(worker.BackupWorker)
    worker_instance.worker_id = "sharepoint-full-test"
    worker_instance.get_sla_policy = AsyncMock(return_value=None)
    worker_instance._load_sharepoint_drive_deltas = AsyncMock(return_value={"root-drive": "table-cursor"})
    worker_instance._previous_sp_rest_rows = AsyncMock(return_value={})
    worker_instance._previous_sp_lists = AsyncMock(return_value=(uuid.uuid4(), {}))
    worker_instance._copy_forward_sp_list_rows = AsyncMock(return_value=2)
    worker_instance._should_partition_sharepoint = lambda drives: False
    monkeypatch.setattr(worker.azure_storage_manager, "get_shard_for_resource", lambda *args: None)
    monkeypatch.setattr(worker, "sp_list_reusable", lambda sig, *_: "old" if sig["kind"] == "unchanged" else None)
    monkeypatch.setattr(worker, "sp_list_changed_since", lambda sig, *_: ("old", "watermark"))
    session = Session(snapshot, resource)
    monkeypatch.setattr(worker, "async_session_factory", lambda: session)
    return worker_instance, resource, snapshot, tenant, session


@pytest.mark.asyncio
@pytest.mark.parametrize("message, force_full", [
    ({}, False), ({"forceFullBackup": True}, True), ({"type": "FULL"}, True),
])
async def test_provider_intake_on_populated_site(setup, monkeypatch, message, force_full):
    instance, resource, snapshot, tenant, _ = setup
    saved = copy.deepcopy(resource.extra_data)
    graph = Site()
    drive_items = []

    async def drain(producers, queue_specs):
        await asyncio.gather(*producers)
        drive_queue = queue_specs[0][0]
        while not drive_queue.empty():
            drive_items.append(drive_queue.get_nowait()["id"])
        raise EndOfIntake

    monkeypatch.setattr(worker, "drain_sp_pipeline", drain)
    with pytest.raises(EndOfIntake):
        await instance.backup_sharepoint(graph, resource, snapshot, tenant, message)

    assert resource.extra_data == saved
    if force_full:
        assert graph.drive_reads == {"root": None, "subsite": None}
        assert sorted(drive_items) == ["root-changed", "root-unchanged", "subsite-changed", "subsite-unchanged"]
        assert set(graph.list_reads) == {
            (f"{site}-{key}", None) for site in ("root", "subsite") for key in ("unchanged", "edited")
        }
        instance._copy_forward_sp_list_rows.assert_not_awaited()
        # The table is read for the permissions an earlier run could not get; its cursors are not used (drive_reads above).
        instance._load_sharepoint_drive_deltas.assert_awaited_once_with(resource.id)
    else:
        assert graph.drive_reads == {"root": "table-cursor", "subsite": "subsite-drive-cursor"}
        assert sorted(drive_items) == ["root-changed", "subsite-changed"]
        assert set(graph.list_reads) == {("root-edited", "watermark"), ("subsite-edited", "watermark")}
        assert instance._copy_forward_sp_list_rows.await_count == 4


@pytest.mark.asyncio
async def test_failed_full_drive_keeps_its_old_cursor(setup, monkeypatch):
    instance, resource, snapshot, tenant, _ = setup
    instance._mark_sp_lists_complete = AsyncMock()
    instance._tombstone_unseen_library_files = AsyncMock(return_value=0)
    instance._tombstone_library_files_of_earlier_turns = AsyncMock(return_value=0)
    instance._backup_sp_rest_row = AsyncMock()
    instance._upsert_sharepoint_drive_delta = AsyncMock()
    instance.backup_single_file = AsyncMock(
        side_effect=lambda _r, _t, _s, item, *_: {
            "success": item["id"] != "root-unchanged",
        },
    )
    monkeypatch.setattr(worker.settings, "BACKUP_CONCURRENCY", 1)
    graph = Site(issue_cursors=True)
    result = await instance.backup_sharepoint(
        graph, resource, snapshot, tenant, {"forceFullBackup": True},
    )
    assert graph.drive_reads == {"root": None, "subsite": None}
    assert result["files_failed"] == 1
    instance._upsert_sharepoint_drive_delta.assert_awaited_once_with(
        resource.id, "subsite-drive", "new-subsite-cursor",
    )
    assert resource.extra_data["drive_delta_tokens_by_site"] == {
        "root": {"root-drive": "legacy-drive"},
        "subsite": {"subsite-drive": "new-subsite-cursor"},
    }
    assert resource.extra_data["delta_token"] == "legacy-root"


def _replayed_message(row):
    # Run the same message reconstruction used by the partition consumer.
    handler = next(node for node in ast.walk(ast.parse(WORKER.read_text()))
                   if isinstance(node, ast.AsyncFunctionDef) and node.name == "_process_sharepoint_partition_message")
    envelope = next(node for node in handler.body if isinstance(node, ast.AnnAssign)
                    and isinstance(node.target, ast.Name) and node.target.id == "synth_msg")
    scope = {
        "Dict": dict, "Any": object, "job_id": row.job_id, "resource_id": row.resource_id,
        "tenant_id": row.tenant_id, "partition_id": row.id, "payload": row.payload,
        "shard_drive_ids": row.payload["drive_ids"], "partition_index": row.partition_index,
        "total_partitions": 1,
    }
    exec(compile(ast.Module(body=[envelope], type_ignores=[]), str(WORKER), "exec"), scope)
    return scope["synth_msg"]


@pytest.mark.asyncio
@pytest.mark.parametrize("force_full", [False, True])
async def test_fanout_preserves_full_intent_across_persisted_shard_replay(setup, monkeypatch, force_full):
    instance, resource, snapshot, tenant, session = setup
    instance._should_partition_sharepoint = lambda drives: True
    publish = AsyncMock()
    monkeypatch.setattr(worker.message_bus, "publish", publish)
    result = await instance.backup_sharepoint(
        Site(), resource, snapshot, tenant,
        {"jobId": str(uuid.uuid4()), "forceFullBackup": force_full},
    )
    assert result["partitioned"]
    row, = session.added
    assert publish.await_count == 1
    assert worker.is_force_full_backup_message(_replayed_message(row)) is force_full
    assert row.payload["owns_site_inventory"]
    row.payload.pop("force_full", None)
    assert not worker.is_force_full_backup_message(_replayed_message(row))
