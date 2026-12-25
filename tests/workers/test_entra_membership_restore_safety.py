"""Entra directory restore never infers membership removals from Graph inventory."""
import pathlib
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "workers" / "restore-worker"))

from entra_restore import EntraOutcome, EntraRestoreEngine

BASE = "https://graph.microsoft.com/v1.0"
GROUP = "10000000-0000-0000-0000-000000000000"
MISSING = "20000000-0000-0000-0000-000000000000"
PRESENT = "30000000-0000-0000-0000-000000000000"
ALSO_PRESENT = "40000000-0000-0000-0000-000000000000"
TARGET = f"{BASE}/groups/{GROUP}/members"


async def run_membership(monkeypatch, kind, raw, pages):
    graph = Mock(GRAPH_URL=BASE, _post=AsyncMock(), _delete=AsyncMock())
    requested = []

    async def read_pages(url, params=None):
        requested.append((url, params))
        for page in pages:
            if isinstance(page, Exception):
                raise page
            yield page

    graph._iter_pages = read_pages
    monkeypatch.setattr("shared.graph_batch.batch_requests", AsyncMock(return_value=[
        {"status": 200, "body": {"value": [{"id": PRESENT}]}},
    ]))
    engine = EntraRestoreEngine(graph, None)
    engine._sieve_section = AsyncMock(return_value={GROUP: (True, "fixture")})
    engine._dispatch_one = AsyncMock(return_value=EntraOutcome(
        "snapshot-item", GROUP, kind, "unchanged",
    ))
    item = SimpleNamespace(id="snapshot-item", item_type=kind, external_id=GROUP,
                           extra_data={"fingerprint": "fixture", "raw": raw})
    return graph, requested, await engine.run([item])


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,raw", [
    ("ENTRA_DIR_GROUP", {}),
    ("ENTRA_DIR_GROUP", {"_members": [{"id": MISSING}, {}]}),
    ("ENTRA_DIR_GROUP", {"_members_complete": True, "_members": [{"id": MISSING}, {}]}),
    ("ENTRA_DIR_GROUP", "malformed"),
])
async def test_missing_or_unproven_source_membership_never_mutates_target(monkeypatch, kind, raw):
    graph, requested, summary = await run_membership(monkeypatch, kind, raw, [])
    graph._delete.assert_not_awaited()
    graph._post.assert_not_awaited()
    assert not requested
    assert summary["members_skipped"] == 1


@pytest.mark.asyncio
async def test_group_membership_replays_only_positive_difference_after_all_target_pages(monkeypatch):
    graph, requested, summary = await run_membership(
        monkeypatch, "ENTRA_DIR_GROUP",
        {"_members_complete": True, "_members": [{"id": MISSING}, {"id": ALSO_PRESENT}]},
        [
            {"value": [{"id": PRESENT}], "@odata.nextLink": f"{TARGET}?page=2"},
            {"value": [{"id": ALSO_PRESENT}]},
        ],
    )

    graph._delete.assert_not_awaited()
    graph._post.assert_awaited_once_with(f"{TARGET}/$ref", {"@odata.id": f"{BASE}/directoryObjects/{MISSING}"})
    assert requested == [(TARGET, {"$select": "id"})]
    assert summary["members_added"] == 1
    assert summary["members_preserved"] == 1
    assert summary["members_removed"] == summary["members_failed"] == summary["members_skipped"] == 0


@pytest.mark.asyncio
async def test_trusted_empty_membership_still_preserves_existing_members(monkeypatch):
    graph, requested, summary = await run_membership(
        monkeypatch, "ENTRA_DIR_GROUP", {"_members_complete": True, "_members": []},
        [{"value": [{"id": PRESENT}]}],
    )
    graph._post.assert_not_awaited()
    graph._delete.assert_not_awaited()
    assert requested == [(TARGET, {"$select": "id"})]
    assert summary["members_preserved"] == 1
    assert summary["members_added"] == summary["members_removed"] == summary["members_failed"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("tail", [RuntimeError("Graph denied access"), {"value": [{}]}, None, "repeated"])
async def test_incomplete_target_membership_never_mutates_target(monkeypatch, tail):
    partial = {"value": [{"id": PRESENT}], "@odata.nextLink": f"{TARGET}?page=2"}
    pages = [partial]
    if tail is not None:
        pages.append(partial if tail == "repeated" else tail)
    graph, requested, summary = await run_membership(
        monkeypatch, "ENTRA_DIR_GROUP", {"_members_complete": True, "_members": [{"id": MISSING}]}, pages,
    )

    graph._delete.assert_not_awaited()
    graph._post.assert_not_awaited()
    assert requested == [(TARGET, {"$select": "id"})]
    assert summary["members_failed"] == 1


@pytest.mark.asyncio
async def test_admin_unit_without_captured_membership_is_informational_not_a_gap(monkeypatch):
    # backup_entra_directory never captures AU members, so the row has no _members.
    graph, requested, summary = await run_membership(monkeypatch, "ENTRA_DIR_ADMIN_UNIT", {"id": GROUP}, [])
    graph._delete.assert_not_awaited()
    graph._post.assert_not_awaited()
    assert not requested
    assert summary["members_not_captured"] == 1
    assert summary["members_skipped"] == summary["members_failed"] == 0


@pytest.mark.asyncio
async def test_legacy_group_membership_without_completeness_flag_is_replayed_additively(monkeypatch):
    # 5b00dad / 94a3b99 rows carry _members without _members_complete.
    graph, requested, summary = await run_membership(
        monkeypatch, "ENTRA_DIR_GROUP", {"_members": [{"id": MISSING}, {"id": ALSO_PRESENT}]},
        [{"value": [{"id": PRESENT}, {"id": ALSO_PRESENT}]}],
    )
    graph._delete.assert_not_awaited()
    graph._post.assert_awaited_once_with(f"{TARGET}/$ref", {"@odata.id": f"{BASE}/directoryObjects/{MISSING}"})
    assert requested == [(TARGET, {"$select": "id"})]
    assert summary["members_added"] == 1
    assert summary["members_preserved"] == 1
    assert summary["members_legacy_additive"] == 1
    assert summary["members_skipped"] == summary["members_failed"] == summary["members_removed"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("resume", [False, True])
async def test_rebind_recreated_user_and_nested_group_to_group_and_admin_unit(resume):
    from uuid import uuid4
    user, nested, root, unit, failed = [str(uuid4()) for _ in range(5)]
    targets = {source: str(uuid4()) for source in (user, nested, root, unit)}

    def row(kind, source, *members):
        raw = {"id": source, "displayName": "test", "_members_complete": True,
               "_members": [{"id": member} for member in members]}
        return SimpleNamespace(id=str(uuid4()), external_id=source, item_type="ENTRA_DIR_" + kind,
                               extra_data={"raw": raw})

    items = [row("GROUP", root, user.upper(), nested, failed, PRESENT), row("USER", user),
             row("GROUP", nested), row("USER", failed), row("ADMIN_UNIT", unit, nested, user)]
    graph = Mock(GRAPH_URL=BASE, _post=AsyncMock(), _delete=AsyncMock())

    async def pages(url, params):
        yield {"value": [{"id": PRESENT}]}

    graph._iter_pages = pages
    prior = {it.id: ("done", targets[it.external_id], None)
             for it in items if resume and it.external_id in targets}
    receipts = SimpleNamespace(load=AsyncMock(return_value=prior), mark=AsyncMock())
    engine = EntraRestoreEngine(graph, None, receipts=receipts)
    engine._sieve_section = AsyncMock(return_value={it.external_id: (False, None) for it in items})
    engine._create_dispatch = AsyncMock(side_effect=lambda kind, raw: targets.get(raw["id"]))
    summary = await engine.run(items)
    assert summary["failed"] == 1
    assert summary["members_skipped"] == 1
    assert summary["members_added"] == 4
    assert engine._create_dispatch.await_count == (1 if resume else 5)
    actual = {(c.args[0], c.args[1]["@odata.id"]) for c in graph._post.await_args_list}
    assert actual == {(f"{BASE}/{path}/{targets[container]}/members/$ref",
                       f"{BASE}/directoryObjects/{targets[member]}")
                      for path, container in (("groups", root), ("directory/administrativeUnits", unit))
                      for member in (user, nested)}
    graph._delete.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("missing,recreated,added,failed,kept,waits", [
    (3, True, 1, 0, 1, 3),      # 2026-12-23, real tenant: a new group answered 404 for 3-6 s, every restore lost its members
    (99, True, 0, 1, 1, 5),     # never appears: reported, after a bounded wait
    (99, False, 0, 1, 0, 0),    # nothing was created: no replication to wait for
])
async def test_members_of_a_recreated_group_wait_until_microsoft_knows_it(monkeypatch, missing, recreated, added, failed, kept,
                                                                              waits):
    from uuid import uuid4
    group, member, target = [str(uuid4()) for _ in range(3)]
    item = SimpleNamespace(id=str(uuid4()), external_id=group, item_type="ENTRA_DIR_GROUP", extra_data={"raw": {
        "id": group, "displayName": "test", "_members_complete": True, "_members": [{"id": member}]}})
    calls = {"n": 0}

    def not_found():
        calls["n"] += 1
        if calls["n"] <= missing:
            raise RuntimeError("404 Request_ResourceNotFound")

    async def pages(url, params):
        if calls["n"] < 2:       # the group itself is unknown at first, then only the write is refused
            not_found()
        yield {"value": [{"id": PRESENT}]}

    graph = Mock(GRAPH_URL=BASE, _post=AsyncMock(side_effect=lambda *a: not_found()), _patch=AsyncMock(), _delete=AsyncMock())
    graph._iter_pages = pages
    sleep = AsyncMock()
    monkeypatch.setattr("asyncio.sleep", sleep)
    engine = EntraRestoreEngine(graph, None)
    engine._sieve_section = AsyncMock(return_value={group: (not recreated, None)})
    engine._create_dispatch = AsyncMock(return_value=target)
    summary = await engine.run([item])
    assert (summary["members_added"], summary["members_failed"], summary["members_preserved"]) == (added, failed, kept)
    assert sleep.await_count == waits


@pytest.mark.asyncio
@pytest.mark.parametrize("deleted", [True, False])
async def test_a_recreated_group_gets_its_owners_back(monkeypatch, deleted):
    """The backup has them (raw["_owners"]) and nothing ever put them back: a restored group had no owner."""
    from uuid import uuid4
    group, target, gone, stays = [str(uuid4()) for _ in range(4)]
    owner_new = str(uuid4())
    items = [SimpleNamespace(id=str(uuid4()), external_id=group, item_type="ENTRA_DIR_GROUP", extra_data={"raw": {
                 "id": group, "displayName": "g", "_members_complete": True, "_members": [], "_owners": [{"id": gone}, {"id": stays}]}}),
             SimpleNamespace(id=str(uuid4()), external_id=gone, item_type="ENTRA_DIR_USER", extra_data={"raw": {"id": gone, "displayName": "u"}})]
    answers = [RuntimeError("404 Request_ResourceNotFound"), RuntimeError("404 Request_ResourceNotFound")]
    owners = set()

    async def post(url, body):
        if answers:
            raise answers.pop(0)
        owners.add((url, body["@odata.id"].rsplit("/", 1)[1]))

    async def pages(url, params):
        yield {"value": []}
    graph = Mock(GRAPH_URL=BASE, _post=AsyncMock(side_effect=post), _patch=AsyncMock(), _delete=AsyncMock())
    graph._iter_pages = pages
    monkeypatch.setattr("asyncio.sleep", AsyncMock())
    engine = EntraRestoreEngine(graph, None)
    engine._sieve_section = AsyncMock(return_value={group: (not deleted, None), gone: (False, None)})
    engine._create_dispatch = AsyncMock(side_effect=lambda kind, raw: target if kind == "ENTRA_DIR_GROUP" else owner_new)
    summary = await engine.run(items)
    # a group that was not deleted keeps the owners it has now
    assert owners == ({(f"{BASE}/groups/{target}/owners/$ref", o) for o in (owner_new, stays)} if deleted else set())
    assert (summary["members_failed"], summary["members_added"]) == (0, 2 if deleted else 0)


@pytest.mark.asyncio
async def test_an_owner_that_cannot_be_added_is_reported(monkeypatch):
    from uuid import uuid4
    group = str(uuid4())
    item = SimpleNamespace(id=str(uuid4()), external_id=group, item_type="ENTRA_DIR_GROUP", extra_data={"raw": {
        "id": group, "displayName": "g", "_members_complete": True, "_members": [], "_owners": [{"id": str(uuid4())}]}})

    async def pages(url, params):
        yield {"value": []}
    graph = Mock(GRAPH_URL=BASE, _post=AsyncMock(side_effect=RuntimeError("404")), _patch=AsyncMock(), _delete=AsyncMock())
    graph._iter_pages = pages
    sleep = AsyncMock()
    monkeypatch.setattr("asyncio.sleep", sleep)
    engine = EntraRestoreEngine(graph, None)
    engine._sieve_section = AsyncMock(return_value={group: (False, None)})
    engine._create_dispatch = AsyncMock(return_value=str(uuid4()))
    summary = await engine.run([item])
    assert summary["members_failed"] == 1 and sum(c.args[0] for c in sleep.await_args_list) <= 31


def _refusal(status):
    import httpx
    request = httpx.Request("POST", BASE)
    return httpx.HTTPStatusError(str(status), request=request, response=httpx.Response(status, request=request))


async def _no_page(url, params):
    yield {"value": []}


@pytest.mark.asyncio
@pytest.mark.parametrize("group_exists", [True, False])
@pytest.mark.parametrize("found", [True, False])
async def test_a_user_microsoft_lets_nobody_change_is_still_put_back_into_the_group(found, group_exists):
    """An administrator or a user of the customer's own directory is there, only its update is refused. One that could not
    be made again is nowhere."""
    from uuid import uuid4
    user, group = str(uuid4()), str(uuid4())
    items = [SimpleNamespace(id=str(uuid4()), external_id=ext, item_type="ENTRA_DIR_" + kind, extra_data={"raw": {
        "id": ext, "displayName": "x", "_members_complete": True, "_members": [{"id": user}]}}) for kind, ext in (("USER", user), ("GROUP", group))]
    graph = Mock(GRAPH_URL=BASE, _post=AsyncMock(), _patch=AsyncMock(), _iter_pages=_no_page)
    engine = EntraRestoreEngine(graph, None)
    engine._sieve_section = AsyncMock(side_effect=lambda kind, rows: {user: (found, None), group: (group_exists, None)})
    engine._patch_dispatch = AsyncMock(side_effect=lambda kind, ext, raw: (_ for _ in ()).throw(_refusal(403)) if ext == user else None)
    engine._create_dispatch = AsyncMock(side_effect=lambda kind, raw: (_ for _ in ()).throw(_refusal(403)) if raw["id"] == user else str(uuid4()))
    summary = await engine.run(items)
    assert (summary["failed"], summary.get("members_added"), summary.get("members_skipped")) == ((1, 1, 0) if found else (1, 0, 1))
    assert [c.args[1]["@odata.id"] for c in graph._post.await_args_list] == ([f"{BASE}/directoryObjects/{user}"] if found else [])


@pytest.mark.asyncio
@pytest.mark.parametrize("kinds,options", [(["Unified"], ["WelcomeEmailDisabled"]), (["DynamicMembership", "Unified"], ["WelcomeEmailDisabled"]),
                                           ([], None), (None, None)])
async def test_a_recreated_microsoft_365_group_writes_no_welcome_mail(kinds, options):
    """Every member the restore adds would get one; it can be switched off only when the group is made
    (learn.microsoft.com/graph/group-set-options). Other groups have no such mail and do not take the option."""
    from shared.graph_entra import create_group
    graph = Mock(GRAPH_URL=BASE, _post=AsyncMock(return_value={"id": "new"}))
    assert await create_group(graph, {"id": GROUP, "displayName": "g", "groupTypes": kinds, "mailEnabled": bool(kinds)}) == "new"
    assert graph._post.await_args.args[1].get("resourceBehaviorOptions") == options


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,relation", [("GROUP", "members"), ("GROUP", "owners"), ("ADMIN_UNIT", "members")])
async def test_a_refused_member_is_asked_for_once_while_the_others_wait(monkeypatch, kind, relation):
    from collections import Counter
    from uuid import uuid4
    unit, refused, late, bad = [str(uuid4()) for _ in range(4)]
    raw = {"id": unit, "displayName": "x", "_members_complete": True, "_members": [], f"_{relation}": [{"id": i} for i in (refused, late, bad)]}
    asked = Counter()

    async def post(url, body):
        who = body["@odata.id"].rsplit("/", 1)[1]
        asked[who] += 1
        if who == refused:
            raise _refusal(403)
        if asked[who] < 3:       # not known yet: Microsoft says 404 or 400
            raise _refusal(404 if who == late else 400)
    monkeypatch.setattr("asyncio.sleep", AsyncMock())
    engine = EntraRestoreEngine(Mock(GRAPH_URL=BASE, _post=AsyncMock(side_effect=post), _iter_pages=_no_page), None)
    engine._sieve_section = AsyncMock(return_value={unit: (False, None)})
    engine._create_dispatch = AsyncMock(return_value=str(uuid4()))
    summary = await engine.run([SimpleNamespace(id="row", external_id=unit, item_type="ENTRA_DIR_" + kind, extra_data={"raw": raw})])
    assert asked == {refused: 1, late: 3, bad: 3}
    assert (summary["members_added"], summary["members_failed"]) == (2, 1)


@pytest.mark.asyncio
async def test_a_member_list_microsoft_refuses_is_asked_for_once(monkeypatch):
    from uuid import uuid4
    group, reads = str(uuid4()), []

    async def pages(url, params):
        reads.append(url)
        raise _refusal(403)
        yield
    monkeypatch.setattr("asyncio.sleep", AsyncMock())
    engine = EntraRestoreEngine(Mock(GRAPH_URL=BASE, _post=AsyncMock(), _iter_pages=pages), None)
    engine._sieve_section = AsyncMock(return_value={group: (False, None)})
    engine._create_dispatch = AsyncMock(return_value=str(uuid4()))
    summary = await engine.run([SimpleNamespace(id="row", external_id=group, item_type="ENTRA_DIR_GROUP", extra_data={"raw": {
        "id": group, "displayName": "x", "_members_complete": True, "_members": [{"id": PRESENT}]}})])
    assert len(reads) == 1 and summary["members_failed"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("busy,retry_after,waited", [(429, "12", 12), (429, None, 1), (503, "5", 5), (500, None, 1), (429, "3600", 60)])
@pytest.mark.parametrize("kind,relation", [("GROUP", "members"), ("GROUP", "owners"), ("ADMIN_UNIT", "members"), ("GROUP", "list")])
async def test_a_member_microsoft_was_too_busy_for_is_asked_for_again(monkeypatch, kind, relation, busy, retry_after, waited):
    """Busy is no refusal. Microsoft's own waiting time counts, up to a minute."""
    from uuid import uuid4
    group, member, answers = str(uuid4()), str(uuid4()), [busy]

    def answer():
        if answers:
            error = _refusal(answers.pop())
            if retry_after:
                error.response.headers["Retry-After"] = retry_after
            raise error

    async def pages(url, params):
        if relation == "list":
            answer()
        yield {"value": []}
    sleep = AsyncMock()
    monkeypatch.setattr("asyncio.sleep", sleep)
    engine = EntraRestoreEngine(Mock(GRAPH_URL=BASE, _post=AsyncMock(side_effect=lambda *a: answer()), _iter_pages=pages), None)
    engine._sieve_section = AsyncMock(return_value={group: (False, None)})
    engine._create_dispatch = AsyncMock(return_value=str(uuid4()))
    raw = {"id": group, "displayName": "x", "_members_complete": True, "_members": [], f"_{relation}": [{"id": member}]}
    if relation == "list":
        raw["_members"] = raw.pop("_list")
    summary = await engine.run([SimpleNamespace(id="row", external_id=group, item_type="ENTRA_DIR_" + kind, extra_data={"raw": raw})])
    assert (summary["members_added"], summary["members_failed"]) == (1, 0)
    assert [c.args[0] for c in sleep.await_args_list] == [waited]


@pytest.mark.asyncio
async def test_a_microsoft_that_stays_busy_is_waited_for_a_bounded_time(monkeypatch):
    from uuid import uuid4
    group, error = str(uuid4()), _refusal(429)
    error.response.headers["Retry-After"] = "3600"
    sleep = AsyncMock()
    monkeypatch.setattr("asyncio.sleep", sleep)
    engine = EntraRestoreEngine(Mock(GRAPH_URL=BASE, _post=AsyncMock(side_effect=error), _iter_pages=_no_page), None)
    engine._sieve_section = AsyncMock(return_value={group: (False, None)})
    engine._create_dispatch = AsyncMock(return_value=str(uuid4()))
    summary = await engine.run([SimpleNamespace(id="row", external_id=group, item_type="ENTRA_DIR_GROUP", extra_data={"raw": {
        "id": group, "displayName": "x", "_members_complete": True, "_members": [{"id": PRESENT}]}})])
    assert summary["members_failed"] == 1 and sum(c.args[0] for c in sleep.await_args_list) == 300
