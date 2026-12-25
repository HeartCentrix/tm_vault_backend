"""A group thread Graph did not answer for, or a thread longer than one page, was left out of the backup: the run said
COMPLETED and moved its watermark past the thread, so no later run read it either."""
import pytest

from group_mailbox_fakes import Moody, group  # noqa: F401 (fixture)
from shared import models
from test_chat_catalogue_postgres import store  # noqa: F401 (fixture)
from test_copy_worker_handoff_postgres import bw  # noqa: F401 (fixture)

pytestmark = pytest.mark.integration


async def _watermark(store):
    async with store.factory() as s:
        return (await s.get(models.Resource, store.resource)).extra_data.get("group_mailbox_watermark")


async def test_a_thread_graph_did_not_answer_for_is_partial_and_read_again(group, store):  # noqa: F811
    graph = Moody({"p1": [], "p2": [], "p3": []})
    graph.status = {"p2": 503}
    await group.run(graph)
    assert set(group.posts) == {"p1", "p3"} and group.partial
    graph.status = {}
    await group.run(graph)
    assert "p2" in group.posts and not group.partial
    assert await _watermark(store) == "2026-12-01T00:02:00Z"
    await group.run(graph)
    assert group.posts == {}


@pytest.mark.parametrize("status", [400, 403, 404, 410])
async def test_a_thread_microsoft_refuses_is_named_and_does_not_hold_the_others_up(group, store, status):  # noqa: F811
    graph = Moody({"p1": [], "p2": []})
    graph.status = {"p1": status}
    await group.run(graph)
    assert set(group.posts) == {"p2"} and not group.partial and await _watermark(store) == "2026-12-01T00:01:00Z"
    assert group.refused == [f"thread 'p1' (HTTP {status})"]


@pytest.mark.parametrize("status", [401, 429, 500, 503])
async def test_a_thread_that_may_answer_next_time_makes_the_run_partial(group, status):  # noqa: F811
    graph = Moody({"p1": [], "p2": []})
    graph.status = {"p1": status}
    await group.run(graph)
    assert set(group.posts) == {"p2"} and group.partial and group.refused == []


async def test_a_thread_longer_than_a_page_is_stored_whole(group):  # noqa: F811
    graph = Moody({"p1": []})
    graph.paged = ("p1",)
    await group.run(graph)
    assert set(group.posts) == {"p1", "p1-2"}


@pytest.mark.parametrize("status,refused", [(503, []), (403, ["all group posts (HTTP 403)"])])
async def test_a_group_whose_threads_cannot_be_listed(group, status, refused):  # noqa: F811
    graph = Moody({"p1": []})
    graph.down = status
    await group.run(graph)
    assert group.partial == (not refused) and group.refused == refused


async def test_the_end_of_the_turns_budget_is_no_gap_of_the_group(group, bw, store, monkeypatch):  # noqa: F811
    """And a listing that failed says it was noted, so the group does not name it a second time."""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from shared.provider_runtime import ProviderBudgetExhausted
    worker = bw.BackupWorker.__new__(bw.BackupWorker)
    worker.worker_id, worker._stamp_snapshot_degraded, worker._patch_snapshot_extra_data = "test", AsyncMock(), AsyncMock()
    monkeypatch.setattr(bw, "async_session_factory", store.factory)
    scope = await store.new_scope()
    for error, noted in ((ProviderBudgetExhausted("spent"), False), (RuntimeError("reset"), True)):
        async with store.factory() as s:
            args = [await s.get(m, i) for m, i in ((models.Resource, store.resource), (models.Tenant, store.tenant),
                                                   (models.Snapshot, scope.snapshot_id))]
        with pytest.raises(type(error)) as raised:
            await worker.backup_group_mailbox_content(*args, SimpleNamespace(get_group_threads=AsyncMock(side_effect=error)))
        assert getattr(raised.value, "gap_noted", False) == noted and worker._stamp_snapshot_degraded.await_count == noted
