"""Group posts keep their attachments: files, the pictures in their text and links.

Graph says ``hasAttachments: false`` for a post whose only attachments are pictures in the text (all 17 posts of the
test tenant, 118 pictures) and refuses the attachment list to application permissions. Real backup, real database;
only Graph and the object store are fakes.
"""
import pytest
from sqlalchemy import select

from group_mailbox_fakes import LINK, MIB, Graph, Moody, _file, _picture, group  # noqa: F401 (fixture)
from shared import models
from test_chat_catalogue_postgres import store  # noqa: F401 (fixture)
from test_copy_worker_handoff_postgres import bw  # noqa: F401 (fixture)

pytestmark = pytest.mark.integration


async def test_a_new_post_is_stored_with_its_file_its_picture_and_its_link(group):  # noqa: F811
    mail = {"id": "mail", "@odata.type": "#microsoft.graph.itemAttachment", "name": "Fwd", "size": 900, "_bytes": b"MIME"}
    graph = Graph({"p1": [_picture("logo"), _file("small")], "p2": [_file("big", b"B" * 9, size=9 * MIB), mail, LINK]})
    rows = await group.run(graph)
    assert set(rows) == {"p1::logo", "p1::small", "p2::big", "p2::mail", "p2::link"} and not group.partial
    assert {k: group.objects[r.blob_path] for k, r in rows.items() if r.blob_path} == {
        "p1::logo": b"png logo", "p1::small": b"abc", "p2::big": b"B" * 9, "p2::mail": b"MIME"}
    logo, forwarded, link = (rows[k] for k in ("p1::logo", "p2::mail", "p2::link"))
    assert (logo.extra_data["content_id"], logo.extra_data["is_inline"], logo.extra_data["resolved"]) == ("logo", True, True)
    assert logo.parent_external_id == logo.extra_data["parent_item_id"] == "p1"
    assert (forwarded.name, forwarded.extra_data["content_type"]) == ("Fwd.eml", "message/rfc822")
    assert (link.name, link.extra_data["source_url"], link.extra_data["link"]) == (
        "plan.docx", LINK["sourceUrl"], {"providerType": "oneDriveBusiness"})
    assert all("attachments" not in p.extra_data["raw"] for p in group.posts.values())
    # one request for the small post; the other one: its link, then each file by itself
    assert sorted(graph.asked) == [("file", "big"), ("file", "mail"), ("post", "p1"), ("post", "p2")]


async def test_the_next_run_reads_none_of_them_again(group):  # noqa: F811
    graph = Graph({"p1": [_picture("logo")], "p2": [LINK]})
    await group.run(graph)
    graph.asked.clear()
    assert await group.run(graph) == {} and graph.asked == []
    graph.posts["p3"] = [_picture("new")]
    assert set(await group.run(graph)) == {"p3::new"} and graph.asked == [("post", "p3")]


async def test_posts_an_older_build_stored_get_their_attachments_once(group):  # noqa: F811
    graph = Graph({"p1": [_picture("logo")], "p2": [], "p3": [_file("f"), LINK]})
    await group.older(graph)
    assert set(await group.run(graph)) == {"p1::logo", "p3::f", "p3::link"} and group.posts == {}
    assert not group.partial and group.extra["group_post_attachments"]["left"] == 0
    graph.asked.clear()
    batches = graph.batches
    assert await group.run(graph) == {} and await group.run(graph) == {} and graph.asked == []
    assert graph.batches - batches <= 2


async def test_catching_up_takes_no_longer_than_the_run_itself_and_the_next_runs_carry_on(group, monkeypatch):  # noqa: F811
    from shared import group_post_attachments
    graph = Graph({f"p{i:02}": [_picture(f"c{i:02}")] for i in range(50)})
    await group.older(graph)
    clock = iter(range(10 ** 6))   # every look at the clock is a second later: the run is over before one round is
    monkeypatch.setattr(group_post_attachments, "now", lambda: next(clock))
    got, left = [], []
    for _ in range(12):
        got.append(len(await group.run(graph)))
        left.append((group.extra.get("group_post_attachments") or {}).get("left", 0))
        if not left[-1]:
            break
    assert sum(got) == 50 and len(got) > 1 and max(got) < 50 and left[-1] == 0
    assert left == sorted(left, reverse=True) and len(graph.asked) == 50


@pytest.mark.parametrize("status,older", [(403, False), (400, False), (403, True)])
async def test_a_refused_attachment_is_named_and_not_asked_for_again(group, status, older):  # noqa: F811
    graph = Graph({"p1": [_file("big", size=9 * MIB), _file("closed", size=9 * MIB)]})
    if older:
        await group.older(graph)
    graph.refuse = {"closed": status}
    rows = await group.run(graph)
    assert rows["p1::big"].blob_path and rows["p1::closed"].blob_path is None
    assert rows["p1::closed"].extra_data["refused"] == status and rows["p1::closed"].name == "closed.png"
    note = group.extra["group_post_attachments"]
    assert (note["refused"], note["refused_count"]) == ([f"closed.png (HTTP {status})"], 1) and not group.partial
    graph.asked.clear()
    assert await group.run(graph) == {} and graph.asked == []


async def test_an_attachment_that_failed_makes_the_run_partial_and_comes_with_the_next(group):  # noqa: F811
    graph = Graph({"p1": [_file("big", size=9 * MIB)], "p2": [_picture("logo")]})
    graph.refuse = {"big": 503}
    assert set(await group.run(graph)) == {"p2::logo"} and group.partial
    graph.refuse = {}
    assert set(await group.run(graph)) == {"p1::big"} and not group.partial


async def test_catching_up_also_brings_the_posts_an_older_build_lost(group, store):  # noqa: F811
    graph = Moody({"p1": [_picture("logo")], "p2": []})
    graph.paged = ("p1",)
    await group.older(graph)
    async with store.factory.begin() as s:
        for row in await s.scalars(select(models.SnapshotItem).where(models.SnapshotItem.external_id == "p1-2")):
            await s.delete(row)
    assert set(await group.run(graph)) == {"p1::logo"} and "p1-2" in group.posts and not group.partial
    await group.run(graph)
    assert group.posts == {} and group.files == {}
