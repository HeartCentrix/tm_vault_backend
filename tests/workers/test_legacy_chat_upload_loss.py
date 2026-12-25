"""Legacy TEAMS_CHAT (_backup_single_chat): an upload that failed (exception or failed result) was
dropped in silence and the per-user delta link still advanced, so the message was lost for good and
the run read COMPLETED. Any loss now degrades the snapshot and holds the link."""
from contextlib import asynccontextmanager
import asyncio
import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock
import uuid

import pytest


@pytest.fixture(scope="module")
def bw():
    path = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
    spec = importlib.util.spec_from_file_location("bw_legacy_chat_loss", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class _Session:
    def __init__(self, added):
        self.added = added

    def add_all(self, rows):
        self.added.extend(rows)

    async def merge(self, obj):
        return obj

    async def scalar(self, *args):
        return True         # the run is not cancelled: it may move its cursor

    async def commit(self):
        pass


@pytest.mark.parametrize("failure", [RuntimeError("blob 503"), {"success": False, "error": "quota"},
                                     None, asyncio.CancelledError(), "db_down"])
async def test_a_lost_upload_degrades_the_snapshot_and_holds_the_delta_link(bw, monkeypatch, failure):
    added = []

    @asynccontextmanager
    async def factory():
        yield _Session(added)

    async def upload(container, blob_path, data, shard):
        if blob_path.endswith("_msg_m2") and not healthy:
            if isinstance(failure, BaseException):
                raise failure
            return failure
        return {"success": True}

    monkeypatch.setattr(bw, "async_session_factory", factory)
    monkeypatch.setattr(bw, "upload_blob_with_retry", upload)
    monkeypatch.setattr(bw, "azure_storage_manager", SimpleNamespace(
        get_shard_for_resource=lambda *a: None, get_container_name=lambda *a: "c",
        build_blob_path=lambda *a: "/".join(a)))
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "legacy-chat"
    worker._get_chat_participant_user_id = AsyncMock(return_value="u1")
    msgs = [{"id": f"m{i}", "chatId": "c1", "body": {"content": "hi"}} for i in (1, 2, 3)]
    worker._get_cached_user_chat_messages = AsyncMock(return_value=(msgs, "https://graph/delta/next"))
    worker._stamp_snapshot_degraded = AsyncMock(return_value=failure != "db_down")
    resource = SimpleNamespace(id=uuid.uuid4(), external_id="c1", display_name="Chat",
                               extra_data={"chat_delta_tokens": {"u1": "https://graph/delta/old"}})
    snapshot = SimpleNamespace(id=uuid.uuid4())

    healthy = False
    args = resource, SimpleNamespace(id=uuid.uuid4()), snapshot, object()
    if isinstance(failure, asyncio.CancelledError):
        with pytest.raises(asyncio.CancelledError):
            await worker._backup_single_chat(*args)
        worker._stamp_snapshot_degraded.assert_not_awaited()
    elif failure == "db_down":
        with pytest.raises(RuntimeError, match="record"):
            await worker._backup_single_chat(*args)
    else:
        stored, _ = await worker._backup_single_chat(*args)
        assert stored == 2 and sorted(r.external_id for r in added) == ["m1", "m3"]
        assert worker._stamp_snapshot_degraded.await_args.args[0] == snapshot.id
    assert resource.extra_data["chat_delta_tokens"] == {"u1": "https://graph/delta/old"}

    healthy = True
    added.clear()
    snapshot.id = uuid.uuid4()
    worker._stamp_snapshot_degraded.reset_mock()
    stored, _ = await worker._backup_single_chat(*args)
    assert stored == 3 and sorted(r.external_id for r in added) == ["m1", "m2", "m3"]
    assert worker._get_cached_user_chat_messages.await_args.kwargs["delta_token"] == "https://graph/delta/old"
    assert resource.extra_data["chat_delta_tokens"]["u1"] == "https://graph/delta/next"
    worker._stamp_snapshot_degraded.assert_not_awaited()


async def test_exports_reuse_only_the_same_users_same_source_checkpoint(bw):
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker._chat_export_cache, worker._chat_export_cache_ttl = {}, 300
    read = AsyncMock(side_effect=[
        {"value": [{"id": key}], "@odata.deltaLink": key} for key in ("A", "B", "C", "D")
    ])
    graph = SimpleNamespace(tenant_id="one", get_all_chat_messages_for_user_delta=read)
    for tenant, cursor, expected in [("one", "new", "A"), ("one", "new", "A"), ("one", "old", "B"),
                                     ("one", None, "C"), ("two", None, "D")]:
        graph.tenant_id = tenant
        rows, token = await worker._get_cached_user_chat_messages(graph, "u", cursor)
        assert rows == [{"id": expected}] and token == expected
    assert read.await_count == 4


@pytest.mark.parametrize("has_user", [False, True])
async def test_an_unresolved_participant_or_missing_delta_receipt_is_not_success(bw, monkeypatch, has_user):
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id = "fixture"
    worker._get_chat_participant_user_id = AsyncMock(return_value="u" if has_user else None)
    worker._get_cached_user_chat_messages = AsyncMock(return_value=([], None))
    worker._stamp_snapshot_degraded = AsyncMock(return_value=True)
    monkeypatch.setattr(bw, "azure_storage_manager", SimpleNamespace(
        get_shard_for_resource=lambda *a: None, get_container_name=lambda *a: "c"))
    resource = SimpleNamespace(id=uuid.uuid4(), external_id="c", display_name="Chat",
                               extra_data={"chat_delta_tokens": {"u": "old"}})
    snapshot = SimpleNamespace(id=uuid.uuid4())
    assert await worker._backup_single_chat(resource, SimpleNamespace(id=uuid.uuid4()), snapshot, object()) == (0, 0)
    assert resource.extra_data["chat_delta_tokens"] == {"u": "old"}
    worker._stamp_snapshot_degraded.assert_awaited_once()
    assert worker._stamp_snapshot_degraded.await_args.args[0] == snapshot.id


async def test_provider_pause_does_not_issue_a_second_full_export(bw):
    from shared.provider_runtime import ProviderBudgetExhausted

    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker._chat_export_cache, worker._chat_export_cache_ttl = {}, 300
    read = AsyncMock(side_effect=ProviderBudgetExhausted("wait"))
    graph = SimpleNamespace(tenant_id="one", get_all_chat_messages_for_user_delta=read)
    with pytest.raises(ProviderBudgetExhausted):
        await worker._get_cached_user_chat_messages(graph, "u", "old")
    read.assert_awaited_once()
    assert not worker._chat_export_cache
