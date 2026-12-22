"""A user's chat backup holds only messages from periods the user was a member (qfion 2026-12-04:
messages sent after a user left a group chat were saved into that user's backup)."""
from __future__ import annotations

from uuid import uuid4

import pytest
from sqlalchemy import select

from test_chat_catalogue_postgres import store  # noqa: I001 (sets the test environment first)
from test_chat_catalogue_reads import export_scope, snapshot_api  # noqa: F401
from shared import chat_catalogue_entry, models
from test_chat_shared_capture_owner import Source as _Source, members, message

pytestmark = pytest.mark.integration

X, L = "principal-x", "principal-l"
GROUP = "19:group@thread.v2"
FULL = "0001-01-01T00:00:00Z"
DELETED = "#microsoft.graph.membersDeletedEventMessageDetail"
ADDED = "#microsoft.graph.membersAddedEventMessageDetail"


def event(mid, created, kind, shared=None):
    detail = {"@odata.type": kind, "members": [{"id": L, "userIdentityType": "aadUser"}],
              "initiator": {"user": {"id": L}}}
    if shared:
        detail["visibleHistoryStartDateTime"] = shared
    return {**message(mid, created), "messageType": "systemEventMessage", "eventDetail": detail}


LEFT = [message("after-leave", "2026-12-04T10:05:00Z"), event("leave", "2026-12-04T10:01:52Z", DELETED),
        message("before-leave", "2026-12-04T09:00:00Z")]
REJOINED = [message("after-rejoin", "2026-12-04T12:00:00Z"),
            event("rejoin", "2026-12-04T11:00:00.458Z", ADDED, shared="2026-12-04T11:00:00.238Z"), *LEFT]


class Source(_Source):
    def __init__(self, principal, members_, messages):
        super().__init__(principal, [GROUP])
        self.members_, self.messages = members_, messages

    async def iter_chats(self):
        yield {"id": GROUP, "chatType": "group", "topic": GROUP, "members": self.members_}

    async def iter_message_pages(self, chat_id):
        self.reads.append(chat_id)
        yield list(self.messages)

    async def latest_message_change(self, chat_id):
        self.reads.append("latest:" + chat_id)
        return chat_catalogue_entry._graph_time(self.messages[0]["createdDateTime"])


def member(user, start=FULL):
    return {"userId": user, "displayName": user, "visibleHistoryStartDateTime": start}


async def backed_up(store, snap):
    from shared.chat_catalogue import materialize_chat_items
    async with store.factory() as session:
        rows = await materialize_chat_items(session, list((await session.scalars(select(models.SnapshotItem).where(
            models.SnapshotItem.snapshot_id == snap, models.SnapshotItem.item_type == "TEAMS_CHAT_MESSAGE"))).all()))
    return {row.extra_data["raw"]["id"] for row in rows}


@pytest.fixture
def backup(store, members):
    sources, snapshot, job, _ = members

    async def run(principal, source, *, resource=None, batch=None, full=False):
        sources[principal] = source
        resource, snap = await snapshot(principal, batch or await job(), resource)
        result = await chat_catalogue_entry.run_chat_catalogue_resource(
            resource_id=resource, snapshot_id=snap, writer_enabled=True, graph_client=object(),
            session_factory=store.factory, storage=_storage(store), concurrency=2, full_backup=full)
        assert result["outcome"] == "complete"
        return resource, snap, await backed_up(store, snap)
    return run, job


def _storage(store):
    from test_chat_shared_capture_owner import members_storage
    return members_storage(store)


async def test_user_who_left_keeps_messages_up_to_the_leave_only(store, backup):
    run, _ = backup
    _, _, ids = await run(L, Source(L, [member(X)], LEFT), full=True)
    assert ids == {"leave", "before-leave"}


async def test_user_who_left_copies_only_their_part_of_a_members_capture(store, backup):
    run, job = backup
    batch = await job()
    _, _, x_ids = await run(X, Source(X, [member(X)], LEFT), batch=batch, full=True)
    l_source = Source(L, [member(X)], LEFT)
    _, l_snap, l_ids = await run(L, l_source, batch=batch, full=True)
    assert x_ids == {"after-leave", "leave", "before-leave"}           # other members keep full history
    assert l_ids == {"leave", "before-leave"}
    async with store.factory() as session:
        attempt = await session.scalar(select(models.ChatCaptureAttempt).where(
            models.ChatCaptureAttempt.snapshot_id == l_snap, models.ChatCaptureAttempt.state == "PUBLISHED"))
    assert any(e.get("derived_from_principal") == X for e in attempt.evidence_history)


async def test_existing_backup_is_untouched_and_the_next_run_after_leaving_is_trimmed(store, backup):
    run, _ = backup
    resource, before_snap, before = await run(L, Source(L, [member(X), member(L)], LEFT))
    assert before == {"after-leave", "leave", "before-leave"}
    _, _, after = await run(L, Source(L, [member(X)], LEFT), resource=resource)
    assert after == {"leave", "before-leave"}
    assert await backed_up(store, before_snap) == before
    # Once trimmed, a former member's view no longer changes: later runs reuse it without reading the chat.
    later_source = Source(L, [member(X)], [message("much-later", "2026-12-05T10:00:00Z"), *LEFT])
    _, _, later = await run(L, later_source, resource=resource)
    assert later == {"leave", "before-leave"} and GROUP not in later_source.reads


async def test_rejoined_user_sees_from_the_rejoin_again(store, backup):
    run, _ = backup
    resource, _, gone = await run(L, Source(L, [member(X)], LEFT))
    assert gone == {"leave", "before-leave"}
    rejoined = [member(X), member(L, "2026-12-04T11:00:00.238Z")]
    _, _, back = await run(L, Source(L, rejoined, REJOINED), resource=resource)
    assert back == {"after-rejoin", "rejoin"}         # Teams shows a re-added member history from its start only
    shared = [member(X), member(L, "2026-12-04T10:03:00Z")]
    _, _, with_history = await run(L, Source(L, shared, REJOINED), resource=resource)
    assert with_history == {"after-rejoin", "rejoin", "after-leave"}


@pytest.mark.parametrize("donor", [False, True])
async def test_a_former_members_chat_microsoft_refuses_fails_like_any_refused_chat(store, backup, members, donor):
    from shared.chat_capture_graph import ChatGraphError
    sources, snapshot, job, _ = members

    class Refused(Source):
        async def iter_message_pages(self, chat_id):
            self.reads.append(chat_id)
            raise ChatGraphError("The chat is no longer accessible.", status_code=403)
            yield []

    batch = await job()
    if donor:
        run, _ = backup
        await run(X, Source(X, [member(X)], LEFT), batch=batch, full=True)
    sources[L] = Refused(L, [member(X)], LEFT)
    resource, snap = await snapshot(L, batch)
    result = await chat_catalogue_entry.run_chat_catalogue_resource(
        resource_id=resource, snapshot_id=snap, writer_enabled=True, graph_client=object(),
        session_factory=store.factory, storage=_storage(store), concurrency=2, full_backup=True)
    assert result["outcome"] != "complete" and await backed_up(store, snap) == set()


@pytest.mark.parametrize("donor", [False, True])
async def test_former_member_without_event_evidence_keeps_no_undated_messages(store, backup, donor):
    run, job = backup
    batch = await job()
    undated = {"id": "undated", "body": {"content": "unknown date"}, "attachments": []}
    rows = [message("recent", "2026-12-04T10:00:00Z"), undated]
    if donor:
        _, _, captured = await run(X, Source(X, [member(X)], rows), batch=batch, full=True)
        assert captured == {"recent", "undated"}
    _, _, ids = await run(L, Source(L, [member(X)], rows), batch=batch, full=True)
    assert ids == set()


@pytest.mark.parametrize("keeps_prior", [True, False])
async def test_departed_export_never_inherits_the_prior_unrestricted_inventory(
        store, backup, snapshot_api, export_scope, monkeypatch, keeps_prior):
    from shared.chat_capture_graph import ChatGraphError
    monkeypatch.setattr(chat_catalogue_entry, "DEPARTED_EXPORT_KEEPS_PRIOR", keeps_prior)

    class ExportOnly(Source):
        async def iter_message_pages(self, chat_id):
            raise ChatGraphError("Membership read refused", status_code=403)
            yield []

        async def export_messages(self, since, until, chats):
            assert chats == {GROUP}
            return {GROUP: [{**LEFT[-1], "chatId": GROUP}]}

    run, _ = backup
    resource, _, before = await run(L, Source(L, [member(X), member(L)], LEFT), full=True)
    assert "after-leave" in before
    _, snap, visible = await run(L, ExportOnly(L, [member(X)], LEFT), resource=resource, full=True)
    if keeps_prior:   # decision D4, as on master: nothing the backup had is lost
        assert visible == before
        return
    assert visible == {"before-leave"}
    async with store.factory.begin() as db:
        (await db.get(models.Snapshot, snap)).status = models.SnapshotStatus.COMPLETED
        await db.flush()
        browse = await snapshot_api.list_snapshot_messages(
            str(snap), page=1, size=10, chatId=GROUP, folder=None, search=None, db=db)
        assert [row["externalId"] for row in browse["content"]] == ["before-leave"]
        search = await snapshot_api.search_snapshot_items(str(resource), query="after-leave",
            item_type=None, folder_path=None, snapshot_id=str(snap), page=1, size=10, db=db)
        assert search.totalElements == 0
        export = await export_scope.resolve(db, resource_id=resource, snapshot_ids=[snap],
                                            thread_path=None, item_ids=[], chat_id=GROUP)
        assert [row.extra_data["raw"]["id"] for row in export.messages] == ["before-leave"]
