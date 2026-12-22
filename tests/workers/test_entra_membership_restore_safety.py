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
