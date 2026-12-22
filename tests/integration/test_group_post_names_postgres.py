"""A group post is stored whatever length of name the storage takes, and once stored it stays where it is.

Its name was made of the thread's id and the post's, 272 characters. SeaweedFS refuses more than 255 bytes, so no post was
stored there. S3 and Wasabi take it: those posts are found by the path their row records, never by the name.
"""
import pytest
from sqlalchemy import select

from group_mailbox_fakes import Graph, Moody, _file, _picture, group  # noqa: F401 (fixture)
from shared import models
from test_chat_catalogue_postgres import store  # noqa: F401 (fixture)
from test_copy_worker_handoff_postgres import bw  # noqa: F401 (fixture)

pytestmark = pytest.mark.integration
P1, P2 = ("AAQkAG" + c * 146 for c in "xy")   # as long as Microsoft's
S3 = 1024


async def _post_rows(store):  # noqa: F811
    async with store.factory() as s:
        return {(r.external_id, r.blob_path) for r in await s.scalars(
            select(models.SnapshotItem).where(models.SnapshotItem.item_type == "GROUP_MAILBOX_POST"))}


async def _as_the_customers_build_left_it(group, store, graph):  # noqa: F811
    """Threads stored and the watermark past them; each post under its long name, where the storage takes one."""
    longest, group.longest_name = group.longest_name, S3
    await group.run(graph)
    group.longest_name = longest
    async with store.factory.begin() as s:
        for row in list(await s.scalars(select(models.SnapshotItem).where(models.SnapshotItem.item_type != "GROUP_MAILBOX_THREAD"))):
            content = group.objects.pop(row.blob_path)
            if row.item_type == "GROUP_MAILBOX_POST" and longest == S3:
                row.blob_path = f"{row.blob_path.rsplit('/', 1)[0]}/group_post_{row.extra_data['threadId']}_{row.external_id}"
                group.objects[row.blob_path] = content
            else:
                await s.delete(row)
        res = await s.get(models.Resource, store.resource)
        res.extra_data = {"group_mailbox_watermark": res.extra_data["group_mailbox_watermark"]}


async def test_a_post_with_ids_as_long_as_microsofts_is_stored(group):  # noqa: F811
    await group.run(Graph({P1: [_picture("logo")], P2: []}))
    assert set(group.posts) == {P1, P2} and len(group.files) == 1 and not group.partial
    assert all(group.objects[p.blob_path] for p in group.posts.values())
    assert len({p.blob_path for p in group.posts.values()}) == 2


async def test_posts_the_storage_never_took_all_come_with_the_next_run(group, store):  # noqa: F811
    graph = Graph({P1: [_picture("logo")], P2: []})
    await _as_the_customers_build_left_it(group, store, graph)
    assert await _post_rows(store) == set()
    await group.run(graph)
    assert set(group.posts) == {P1, P2} and len(group.files) == 1 and not group.partial
    await group.run(graph)
    assert group.posts == {} and group.files == {} and len(await _post_rows(store)) == 2


async def test_posts_stored_under_the_long_name_are_not_stored_again(group, store):  # noqa: F811
    group.longest_name = S3
    graph = Graph({P1: [_picture("logo")], P2: []})
    await _as_the_customers_build_left_it(group, store, graph)
    rows, objects = await _post_rows(store), dict(group.objects)
    assert len(rows) == 2 and all(len(path.rsplit("/", 1)[1]) > 255 and path in objects for _, path in rows)
    for _ in range(2):
        await group.run(graph)
        assert group.posts == {} and not group.partial
    assert await _post_rows(store) == rows and objects.items() <= group.objects.items()
    assert ["/group_att_" in path for path in set(group.objects) - set(objects)] == [True]


async def test_only_the_missing_post_of_a_thread_is_stored(group, store):  # noqa: F811
    group.longest_name = S3
    graph = Moody({P1: [_picture("logo")]})
    graph.paged = (P1,)
    await _as_the_customers_build_left_it(group, store, graph)
    async with store.factory.begin() as s:
        await s.delete(await s.scalar(select(models.SnapshotItem).where(models.SnapshotItem.external_id == P1 + "-2")))
    await group.run(graph)
    assert set(group.posts) == {P1 + "-2"} and len(group.files) == 1 and not group.partial
    assert len(await _post_rows(store)) == 2


@pytest.mark.parametrize("older", [False, True])
async def test_a_post_the_storage_does_not_take_makes_the_run_partial_until_it_does(group, store, older):  # noqa: F811
    graph = Graph({"p1": [], "p2": []})
    if older:
        await _as_the_customers_build_left_it(group, store, graph)
    group.refuse_upload = "_p1"
    await group.run(graph)
    assert set(group.posts) == {"p2"} and group.partial and "post upload failed" in group.extra["degraded_reason"]
    group.refuse_upload = "\0"
    await group.run(graph)
    assert "p1" in group.posts and not group.partial


async def test_an_older_posts_attachment_that_failed_is_a_tracked_backlog(group):  # noqa: F811
    """The customer's build says COMPLETED for this group; catching up must not make it PARTIAL."""
    graph = Graph({"p1": [_file("big", size=9 * 1024 * 1024)]})
    await group.older(graph)
    graph.refuse = {"big": 503}
    assert await group.run(graph) == {} and not group.partial and group.extra["group_post_attachments"]["left"] == 1
    graph.refuse = {}
    assert set(await group.run(graph)) == {"p1::big"} and not group.partial
