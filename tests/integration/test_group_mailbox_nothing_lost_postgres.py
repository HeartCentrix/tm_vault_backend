"""A group thread Graph did not answer for, or a thread longer than one page, was left out of the backup: the run said
COMPLETED and moved its watermark past the thread, so no later run read it either."""
import httpx
import pytest
from sqlalchemy import select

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


async def test_a_thread_microsoft_refuses_does_not_hold_the_others_up(group, store):  # noqa: F811
    graph = Moody({"p1": [], "p2": []})
    graph.status = {"p1": 404}
    await group.run(graph)
    assert set(group.posts) == {"p2"} and not group.partial and await _watermark(store) == "2026-12-01T00:01:00Z"


async def test_a_thread_longer_than_a_page_is_stored_whole(group):  # noqa: F811
    graph = Moody({"p1": []})
    graph.paged = ("p1",)
    await group.run(graph)
    assert set(group.posts) == {"p1", "p1-2"}


@pytest.mark.parametrize("status,partial", [(503, True), (403, False)])
async def test_a_group_whose_threads_cannot_be_listed_does_not_say_complete(group, store, bw, status, partial):  # noqa: F811
    graph = Moody({"p1": []})
    graph.down = status
    with pytest.raises(httpx.HTTPStatusError):   # both callers log it and carry on with the group's other parts
        await group.run(graph)
    async with store.factory() as s:
        extra = await s.scalar(select(models.Snapshot.extra_data).order_by(models.Snapshot.created_at.desc()).limit(1))
    assert bool((extra or {}).get(bw.SNAPSHOT_DEGRADED_REASON_KEY)) == partial
