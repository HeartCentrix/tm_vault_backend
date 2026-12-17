from shared.chat_catalogue_entry import _capture_order


def test_members_of_shared_chats_start_on_different_chats():
    """Railway 2026-11-04: every member walked chats in the same sorted order, so the members
    of a group chat captured it simultaneously and each uploaded the same 180 objects."""
    chats = [f"19:chat-{n}@thread.v2" for n in range(20)]
    alpha, beta = _capture_order(chats, "principal-alpha"), _capture_order(chats, "principal-beta")
    assert sorted(alpha) == sorted(beta) == sorted(chats)
    assert alpha != beta and alpha[0] != beta[0]
    assert alpha == _capture_order(list(reversed(chats)), "principal-alpha")  # stable per member


def group(*members):
    return {"id": "19:group@thread.v2", "chatType": "group", "members": [
        {"userId": user, "visibleHistoryStartDateTime": start} for user, start in members]}


def test_member_who_sees_the_most_history_captures_a_shared_chat():
    """Railway 2026-11-04: 71 of 77 repeat chat captures were a member who joined earlier
    re-capturing a chat a later member had already captured (a later member's capture
    lacks the earlier history, so it cannot be copied). Every member's worker picks the
    same capturer from the chat's member list: the earliest join among members backed up
    in this run."""
    from shared.chat_catalogue_entry import _capture_owner
    chat = group(("X", "0001-01-01T00:00:00Z"), ("Y", "2026-03-01T00:00:00Z"), ("Z", "2026-06-01T00:00:00Z"))
    run = {"x", "y", "z"}
    assert [_capture_owner(chat, me, run - {me.lower()}) for me in ("X", "Y", "Z")] == ["x", "x", "x"]
    assert _capture_owner(chat, "Z", {"y"}) == "y"      # X not backed up in this run
    assert _capture_owner(chat, "Z", set()) == "z"      # nobody else: capture it yourself


def test_members_with_the_same_history_agree_on_one_capturer():
    from shared.chat_catalogue_entry import _capture_owner
    chat = group(("X", "0001-01-01T00:00:00Z"), ("W", "0001-01-01T00:00:00Z"))
    assert _capture_owner(chat, "X", {"w"}) == _capture_owner(chat, "W", {"x"})


def test_one_current_member_can_cover_for_an_owner_that_has_not_started():
    from shared.chat_catalogue_entry import _capture_owner

    chat = group(("X", None), ("Y", "2026-03-01T00:00:00Z"), ("Z", "2026-06-01T00:00:00Z"),
                 ("outside", None))
    run = {"x", "y", "z", "departed"}
    assert {_capture_owner(chat, me, run - {me}, skip_owner="x") for me in run} == {"y"}
    assert _capture_owner(group(("X", None)), "departed", {"x"}, skip_owner="x") is None
    tied = group(("X", None), ("Y", None), ("Z", None))
    assert _capture_owner(tied, "Y", {"x", "z"}, skip_owner="x") == _capture_owner(
        tied, "Z", {"x", "y"}, skip_owner="x")


def test_a_member_captures_the_shared_chats_others_wait_for_first():
    chats = [f"19:chat-{n}@thread.v2" for n in range(20)]
    owned = {chats[7], chats[13]}
    order = _capture_order(chats, "principal-alpha", first=owned)
    assert set(order[:2]) == owned and sorted(order) == sorted(chats)
    assert order[2:] == [c for c in _capture_order(chats, "principal-alpha") if c not in owned]


def test_someone_who_left_the_chat_never_captures_it_for_members():
    """Railway 2026-11-04: a chat still in Narendra's list no longer listed him as a member. His
    worker picked him by the tie hash, Ranjeet's worker (not seeing him) picked Ranjeet, and the
    copy check refuses a non-member donor, so both captured. A current member captures; the
    former member copies from it."""
    from shared.chat_catalogue_entry import _capture_owner
    chat = group(("R", "0001-01-01T00:00:00Z"), ("Q", "0001-01-01T00:00:00Z"))
    for left in ("n1", "n2", "n3", "n4"):  # whatever the tie hash would say
        assert _capture_owner(chat, left, {"r"}) == "r" == _capture_owner(chat, "R", {left})
    assert _capture_owner(chat, "N1", set()) == "n1"  # no member in this run: capture it yourself


def test_owner_selection_reads_only_actual_members():
    from shared.chat_catalogue_entry import _capture_owner

    class PeerMap(dict):
        def __iter__(self):
            raise AssertionError("per-chat enumeration of the tenant")

        def keys(self):
            raise AssertionError("per-chat tenant copy")

    class Members(list):
        scans = 0

        def __iter__(self):
            self.scans += 1
            return super().__iter__()

    peers = PeerMap({str(i): i for i in range(6000)})
    chat = group(("Me", "2026-03-01T00:00:00Z"), ("5", "2026-01-01T00:00:00Z"),
                 ("outside", None), ("Me", "0001-01-01T00:00:00Z"))
    chat["members"] = Members(chat["members"])
    assert _capture_owner(chat, "me", peers) == "5"
    assert chat["members"].scans == 1
    assert _capture_owner(chat, "me", peers, skip_owner="5") == "me"
    assert chat["members"].scans == 2
    assert _capture_owner(group(("outside", None)), "Me", peers) == "me"
