"""A restarted Entra restore job never creates the same directory object twice."""
import pathlib
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "workers" / "restore-worker"))

import entra_restore
from entra_restore import EntraRestoreEngine

BASE = "https://graph.microsoft.com/v1.0"
GONE = "10000000-0000-0000-0000-000000000000"   # the backed-up group, deleted from the tenant
SINCE = datetime.now(timezone.utc) - timedelta(minutes=10)


class Receipts:
    def __init__(self, rows=None):
        self.rows = dict(rows or {})
        self.log = []

    async def load(self):
        return dict(self.rows)

    async def mark(self, item_id, state, target=None):
        self.log.append((item_id, state, target))
        self.rows[item_id] = (state, target, datetime.now(timezone.utc))


def _group():
    return SimpleNamespace(id="item-1", item_type="ENTRA_DIR_GROUP", external_id=GONE,
                           extra_data={"raw": {"id": GONE, "displayName": "Finance", "mailNickname": "fin"}})


def _engine(receipts, listed=(), post=None, since=SINCE):
    graph = Mock(GRAPH_URL=BASE)
    graph._post = post or AsyncMock(return_value={"id": "new-1"})
    graph._get = AsyncMock(return_value={"value": list(listed)})
    engine = EntraRestoreEngine(graph, None, receipts=receipts, since=since,
                                include_group_membership=False)
    engine._sieve_section = AsyncMock(return_value={GONE: (False, None)})
    return graph, engine


def _creates(graph):
    return [c for c in graph._post.await_args_list if c.args[0] == f"{BASE}/groups"]


@pytest.mark.asyncio
async def test_entra_create_is_receipted_pending_before_the_post_and_done_after():
    receipts = Receipts()
    graph, engine = _engine(receipts, since=None)
    summary = await engine.run([_group()])
    assert len(_creates(graph)) == 1
    assert receipts.log == [("item-1", "pending", None), ("item-1", "done", "new-1")]
    assert summary["created"] == 1


@pytest.mark.asyncio
async def test_resumed_entra_run_reuses_the_object_its_first_run_created():
    receipts = Receipts({"item-1": ("done", "made-earlier", SINCE)})
    graph, engine = _engine(receipts)
    summary = await engine.run([_group()])
    assert _creates(graph) == []
    assert summary["items"][0]["graph_id"] == "made-earlier"
    assert summary["failed"] == 0


@pytest.mark.asyncio
async def test_resumed_entra_run_finds_the_in_flight_create_instead_of_creating_it_again(monkeypatch):
    monkeypatch.setattr(entra_restore, "_INFLIGHT_WAIT_S", 0, raising=False)
    receipts = Receipts({"item-1": ("pending", None, SINCE)})
    landed = {"id": "landed-1", "displayName": "Finance", "mailNickname": "fin", "createdDateTime": datetime.now(timezone.utc).isoformat()}
    graph, engine = _engine(receipts, listed=[landed])
    summary = await engine.run([_group()])
    assert _creates(graph) == []
    assert summary["items"][0]["graph_id"] == "landed-1"
    assert receipts.rows["item-1"][:2] == ("done", "landed-1")


@pytest.mark.asyncio
async def test_in_flight_lookup_ignores_a_same_name_object_that_predates_the_job(monkeypatch):
    monkeypatch.setattr(entra_restore, "_INFLIGHT_WAIT_S", 0, raising=False)
    receipts = Receipts({"item-1": ("pending", None, SINCE)})
    old = {"id": "someone-elses", "displayName": "Finance", "mailNickname": "fin", "createdDateTime": "2020-01-01T00:00:00Z"}
    graph, engine = _engine(receipts, listed=[old])
    summary = await engine.run([_group()])
    assert not _creates(graph)
    assert summary["failed"] == 1


@pytest.mark.asyncio
async def test_pending_create_without_a_visible_result_is_not_blindly_repeated(monkeypatch):
    monkeypatch.setattr(entra_restore, "_INFLIGHT_WAIT_S", 0, raising=False)
    receipts = Receipts({"item-1": ("pending", None, SINCE)})
    graph, engine = _engine(receipts)
    result = await engine.run([_group()])
    assert not _creates(graph)
    assert result["failed"] == 1
    assert receipts.rows["item-1"][0] == "pending"


@pytest.mark.asyncio
async def test_a_create_microsoft_refused_is_not_left_pending():
    bad = httpx.HTTPStatusError("400", request=httpx.Request("POST", f"{BASE}/groups"),
                                response=httpx.Response(400, request=httpx.Request("POST", f"{BASE}/groups")))
    receipts = Receipts()
    graph, engine = _engine(receipts, post=AsyncMock(side_effect=bad), since=None)
    summary = await engine.run([_group()])
    assert summary["failed"] == 1
    assert receipts.rows["item-1"][0] == "failed"


@pytest.mark.asyncio
async def test_receipt_write_failure_stops_create():
    receipts = Receipts()
    receipts.mark = AsyncMock(side_effect=RuntimeError("unavailable"))
    graph, engine = _engine(receipts, since=None)
    result = await engine.run([_group()])
    assert not _creates(graph)
    assert result["failed"] == 1


@pytest.mark.asyncio
async def test_unreadable_receipts_stop_resume():
    receipts = Receipts()
    receipts.load = AsyncMock(side_effect=RuntimeError("unavailable"))
    graph, engine = _engine(receipts)
    with pytest.raises(RuntimeError, match="unavailable"):
        await engine.run([_group()])
    assert not _creates(graph)


@pytest.mark.asyncio
@pytest.mark.parametrize("aliases", [["other"], ["fin", "fin"], [None]])
async def test_pending_group_needs_a_unique_recent_name_and_alias(monkeypatch, aliases):
    monkeypatch.setattr(entra_restore, "_INFLIGHT_WAIT_S", 0)
    receipts = Receipts({"item-1": ("pending", None, SINCE)})
    listed = [{"id": str(n), "displayName": "Finance", "mailNickname": alias,
               "createdDateTime": datetime.now(timezone.utc).isoformat()} for n, alias in enumerate(aliases)]
    graph, engine = _engine(receipts, listed=listed)
    result = await engine.run([_group()])
    assert not _creates(graph)
    assert result["failed"] == result["needs_review"] == 1
    assert receipts.rows["item-1"][0] == "pending"


@pytest.mark.asyncio
async def test_pending_group_backed_up_without_an_alias_is_found_by_the_alias_its_create_gave_it(monkeypatch):
    """The directory backup keeps no mailNickname for a group (measured on a real tenant), so the create makes one up."""
    monkeypatch.setattr(entra_restore, "_INFLIGHT_WAIT_S", 0)
    group = _group()
    del group.extra_data["raw"]["mailNickname"]
    receipts = Receipts()
    graph, engine = _engine(receipts, post=AsyncMock(side_effect=httpx.ReadError("worker killed")), since=None)
    await engine.run([group])
    sent = _creates(graph)[0].args[1]
    assert receipts.rows["item-1"][0] == "pending"
    landed = {"id": "landed-1", "displayName": sent["displayName"], "mailNickname": sent["mailNickname"],
              "createdDateTime": datetime.now(timezone.utc).isoformat()}
    graph, engine = _engine(receipts, listed=[landed])
    result = await engine.run([group])
    assert not _creates(graph)
    assert (result["created"], result["failed"], result["needs_review"]) == (1, 0, 0)


@pytest.mark.asyncio
async def test_an_unconfirmed_creation_is_reported_by_name(monkeypatch):
    from shared.restore_passes import bind_job, failed_items
    monkeypatch.setattr(entra_restore, "_INFLIGHT_WAIT_S", 0)
    bind_job("job", None)
    graph, engine = _engine(Receipts({"item-1": ("pending", None, SINCE)}))
    group = _group()
    group.name = "Finance"
    await engine.run([group])
    (named,) = failed_items()
    assert (named["item_id"], named["name"]) == ("item-1", "Finance") and "destination review" in named["reason"]
