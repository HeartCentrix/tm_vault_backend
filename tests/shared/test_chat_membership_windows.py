"""A user's chat backup holds only messages from periods the user was a member of the chat.

qfion 2026-12-04: a user left a group chat; it stayed in /users/{id}/chats and app-permission
/chats/{id}/messages returned the 3 messages sent after the leave, which the user cannot see in
Teams (getAllMessages, the user's own view, stops at the leave event). They were backed up."""
import os
from datetime import datetime

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

from shared.chat_catalogue_entry import _departed, _visibility_filter, membership_windows

ME, OTHER = "user-me", "user-other"
ADDED = "#microsoft.graph.membersAddedEventMessageDetail"
DELETED = "#microsoft.graph.membersDeletedEventMessageDetail"


def event(mid, created, kind, who=ME, shared=None):
    detail = {"@odata.type": kind, "members": [{"id": who, "userIdentityType": "aadUser"}],
              "initiator": {"user": {"id": who}}}
    if shared is not None:
        detail["visibleHistoryStartDateTime"] = shared
    return {"id": mid, "createdDateTime": created, "messageType": "systemEventMessage", "eventDetail": detail}


def msg(mid, created):
    return {"id": mid, "createdDateTime": created, "messageType": "message"}


def at(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


GROUP = {"id": "19:g@thread.v2", "chatType": "group",
         "members": [{"userId": OTHER, "visibleHistoryStartDateTime": "0001-01-01T00:00:00Z"}]}


def visible(windows, messages):
    excluded, _ = _visibility_filter(GROUP, ME, None, None, windows)
    return [m["id"] for m in messages if not excluded(m)]


def test_messages_after_the_user_left_are_not_in_their_backup():
    stream = [msg("after", "2026-12-04T10:05:00Z"), event("left", "2026-12-04T10:01:52.392Z", DELETED),
              msg("before", "2026-12-04T09:00:00Z")]
    windows = membership_windows(stream, ME)
    assert windows == [(None, at("2026-12-04T10:01:52.392Z"))]
    assert visible(windows, stream) == ["left", "before"]   # the leave event itself stays, as Teams shows it


def test_removal_by_someone_else_and_left_variants_close_the_window_too():
    removed = event("removed", "2026-12-04T10:00:00Z", DELETED)
    removed["eventDetail"]["initiator"] = {"user": {"id": OTHER}}
    assert membership_windows([removed], ME) == [(None, at("2026-12-04T10:00:00Z"))]
    left = event("left", "2026-12-04T10:00:00Z", "#microsoft.graph.membersLeftEventMessageDetail")
    assert membership_windows([left], ME) == [(None, at("2026-12-04T10:00:00Z"))]


def test_rejoin_includes_from_the_rejoin_and_not_the_gap():
    stream = [event("left-2", "2026-12-04T12:00:00Z", DELETED), msg("rejoined-talk", "2026-12-04T11:30:00Z"),
              event("rejoin", "2026-12-04T11:00:00.458Z", ADDED, shared="2026-12-04T11:00:00.238Z"),
              msg("gap", "2026-12-04T10:30:00Z"), event("left", "2026-12-04T10:00:00Z", DELETED),
              msg("first", "2026-12-04T09:00:00Z")]
    windows = membership_windows(stream, ME)
    assert windows == [(None, at("2026-12-04T10:00:00Z")),
                       (at("2026-12-04T11:00:00.238Z"), at("2026-12-04T12:00:00Z"))]
    assert visible(windows, stream) == ["left-2", "rejoined-talk", "rejoin", "left", "first"]


def test_rejoin_with_shared_history_includes_what_teams_shared():
    stream = [event("left-2", "2026-12-04T12:00:00Z", DELETED),
              event("rejoin", "2026-12-04T11:00:00Z", ADDED, shared="2026-12-04T10:15:00Z"),
              msg("gap-shared", "2026-12-04T10:30:00Z"), msg("gap-hidden", "2026-12-04T10:10:00Z"),
              event("left", "2026-12-04T10:00:00Z", DELETED), msg("first", "2026-12-04T09:00:00Z")]
    assert visible(membership_windows(stream, ME), stream) == ["left-2", "rejoin", "gap-shared", "left", "first"]
    everything = [event("left-2", "2026-12-04T12:00:00Z", DELETED),
                  event("rejoin", "2026-12-04T11:00:00Z", ADDED, shared="0001-01-01T00:00:00Z"),
                  msg("gap", "2026-12-04T10:30:00Z"), event("left", "2026-12-04T10:00:00Z", DELETED)]
    assert visible(membership_windows(everything, ME), everything) == ["left-2", "rejoin", "gap", "left"]


def test_added_later_sees_from_the_shared_start_and_other_members_events_are_ignored():
    stream = [event("other-left", "2026-12-04T13:00:00Z", DELETED, who=OTHER),
              event("left", "2026-12-04T12:00:00Z", DELETED),
              event("added", "2026-12-04T11:00:00Z", ADDED, shared="2026-12-04T11:00:00Z"),
              msg("before-added", "2026-12-04T10:00:00Z")]
    assert membership_windows(stream, ME) == [(at("2026-12-04T11:00:00Z"), at("2026-12-04T12:00:00Z"))]


def test_no_membership_event_for_a_former_member_hides_everything():
    """Not a member and nothing says when they were one: nothing is provably theirs to keep."""
    stream = [msg("a", "2026-12-04T10:00:00Z"), event("other", "2026-12-04T09:00:00Z", ADDED, who=OTHER)]
    assert membership_windows(stream, ME) == []
    assert visible([], stream) == []


def test_former_member_filter_hash_differs_from_the_member_filter_and_keeps_the_configured_filter():
    member = dict(GROUP, members=GROUP["members"] + [{"userId": ME, "visibleHistoryStartDateTime": "0001-01-01T00:00:00Z"}])
    assert _visibility_filter(member, ME, None, None)[1] is None
    left = _visibility_filter(GROUP, ME, None, None, [(None, at("2026-12-04T10:00:00Z"))])[1]
    assert left and left == _visibility_filter(GROUP, ME, None, None, [])[1]   # stable before windows are read
    assert left != _visibility_filter(GROUP, ME, None, "f" * 64, [])[1]
    configured, _ = _visibility_filter(GROUP, ME, lambda raw: raw["id"] == "hidden", "f" * 64,
                                       [(None, at("2026-12-04T10:00:00Z"))])
    assert configured(msg("hidden", "2026-12-04T09:00:00Z")) and not configured(msg("kept", "2026-12-04T09:00:00Z"))


def test_only_a_former_member_of_a_group_chat_listed_here_is_windowed():
    member = dict(GROUP, members=GROUP["members"] + [{"userId": ME.upper()}])
    assert _departed(GROUP, ME, "home") and not _departed(member, ME, "home")
    assert not _departed(dict(GROUP, chatType="oneOnOne"), ME, "home")    # 1:1 members never change
    assert not _departed(dict(GROUP, members=[]), ME, "home")             # membership unknown
    assert not _departed(dict(GROUP, tenantId="other"), ME, "home")      # another tenant lists us differently


def test_former_member_cannot_place_an_undated_message_inside_a_window():
    unknown = [msg("missing", None), msg("invalid", "unavailable")]
    assert visible([], unknown) == []
    assert visible([(None, at("2026-12-04T10:00:00Z"))], unknown) == []
