"""nudge_enrichment (shared/archive_enrichment.py): what browsing an archive asks the enrichment-worker for.

Given a page of SnapshotItems, publish ``enrich.priority`` exactly once per DISTINCT resource
that still has ARCHIVE_ITEM rows to convert, naming them. Read-only over the DB, idempotent, and
MUST never raise — a nudge failure must not break a browse. DI-shaped: the publisher is
injected so this is unit-tested with fakes (no message bus, no giant worker
module import)."""
from __future__ import annotations

import pathlib
import sys

import pytest

_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from shared import archive_enrichment as eng  # noqa: E402


class _Item:
    def __init__(self, item_type, snapshot_id, extra_data=None):
        self.id = f"{snapshot_id}-{id(self)}"
        self.item_type = item_type
        self.snapshot_id = snapshot_id
        self.extra_data = extra_data or {}


class _Snap:
    def __init__(self, resource_id):
        self.resource_id = resource_id


class _FakeSession:
    """Resolves ``get(Snapshot, snapshot_id) -> _Snap(resource_id)`` from a map."""

    def __init__(self, snap_to_resource):
        self._map = snap_to_resource

    async def get(self, _model, sid):
        rid = self._map.get(sid)
        return _Snap(rid) if rid is not None else None


class _RecordingPublish:
    def __init__(self, raises=False):
        self.calls = []
        self._raises = raises

    async def __call__(self, routing_key, message, priority=5):
        self.calls.append((routing_key, message, priority))
        if self._raises:
            raise RuntimeError("broker down")


@pytest.mark.asyncio
async def test_nudges_once_per_distinct_unenriched_resource():
    session = _FakeSession({"s1": "rA", "s2": "rB"})
    items = [
        _Item("ARCHIVE_ITEM", "s1", {}),                        # rA, pending
        _Item("ARCHIVE_ITEM", "s2", {"enrich_status": "failed"}),  # rB, retry
    ]
    pub = _RecordingPublish()
    nudged = await eng.nudge_enrichment(session, items, pub)

    assert nudged == ["rA", "rB"]
    assert len(pub.calls) == 2
    assert {c[1]["resourceId"] for c in pub.calls} == {"rA", "rB"}


@pytest.mark.asyncio
async def test_skips_when_all_enriched_or_processing():
    session = _FakeSession({"s1": "rA", "s2": "rB"})
    items = [
        _Item("ARCHIVE_ITEM", "s1", {"enrich_status": "enriched"}),
        _Item("ARCHIVE_ITEM", "s2", {"enrich_status": "processing"}),
    ]
    pub = _RecordingPublish()
    nudged = await eng.nudge_enrichment(session, items, pub)

    assert nudged == []
    assert pub.calls == []


@pytest.mark.asyncio
async def test_ignores_non_archive_items():
    session = _FakeSession({"s1": "rA"})
    items = [
        _Item("EMAIL", "s1", {}),
        _Item("CALENDAR_EVENT", "s1", {}),
    ]
    pub = _RecordingPublish()
    nudged = await eng.nudge_enrichment(session, items, pub)

    assert nudged == []
    assert pub.calls == []


@pytest.mark.asyncio
async def test_dedupes_by_resource():
    # two un-enriched archive rows in the SAME snapshot → ONE nudge for that resource
    session = _FakeSession({"s1": "rA"})
    items = [
        _Item("ARCHIVE_ITEM", "s1", {}),
        _Item("ARCHIVE_ITEM", "s1", {"enrich_status": "failed"}),
    ]
    pub = _RecordingPublish()
    nudged = await eng.nudge_enrichment(session, items, pub)

    assert nudged == ["rA"]
    assert len(pub.calls) == 1
    assert pub.calls[0][1]["itemIds"] == [i.id for i in items]


@pytest.mark.asyncio
async def test_what_the_parser_gave_up_is_not_asked_for_on_every_opening():
    from shared.archive_fts import PARSER_VERSION
    given_up = _Item("ARCHIVE_ITEM", "s1", {"enrich_status": "failed", "fts_version": PARSER_VERSION})
    pub = _RecordingPublish()
    assert await eng.nudge_enrichment(_FakeSession({"s1": "rA"}), [given_up], pub) == [] == pub.calls


@pytest.mark.asyncio
async def test_a_request_names_a_bounded_number_of_items():
    pub = _RecordingPublish()
    await eng.nudge_enrichment(_FakeSession({"s1": "rA"}), [_Item("ARCHIVE_ITEM", "s1")] * (eng.NUDGE_MAX + 5), pub)
    assert len(pub.calls[0][1]["itemIds"]) == eng.NUDGE_MAX


@pytest.mark.asyncio
async def test_body_shape_and_priority():
    session = _FakeSession({"s1": "rA"})
    items = [_Item("ARCHIVE_ITEM", "s1", {})]
    pub = _RecordingPublish()
    await eng.nudge_enrichment(session, items, pub)

    routing_key, message, priority = pub.calls[0]
    assert routing_key == "enrich.priority"
    assert message == {"resourceId": "rA", "restoreType": "ARCHIVE_ENRICH", "itemIds": [items[0].id]}
    assert priority == 9


@pytest.mark.asyncio
async def test_never_raises_when_publish_throws():
    session = _FakeSession({"s1": "rA"})
    items = [_Item("ARCHIVE_ITEM", "s1", {})]
    pub = _RecordingPublish(raises=True)
    # must swallow the broker error — a nudge must never break a browse/export
    nudged = await eng.nudge_enrichment(session, items, pub)

    assert nudged == []  # nothing confirmed nudged
    assert len(pub.calls) == 1  # but the attempt was made


@pytest.mark.asyncio
async def test_no_nudge_where_no_enrichment_worker_runs(monkeypatch):
    """TM runs no enrichment-worker: every nudge sat in enrich.priority forever and the
    queue grew without bound. ARCHIVE_ENRICH_NUDGE_ENABLED=false publishes nothing."""
    monkeypatch.setenv("ARCHIVE_ENRICH_NUDGE_ENABLED", "false")
    pub = _RecordingPublish()
    nudged = await eng.nudge_enrichment(_FakeSession({"s1": "rA"}), [_Item("ARCHIVE_ITEM", "s1", {})], pub)
    assert nudged == [] and pub.calls == []


def test_tm_ships_the_enrichment_worker_on_demand_only():
    """TM runs the enrichment-worker so the requests of browsing are consumed (the queue grew without
    one). ENRICH_BULK_ENABLED means nothing to this build; it stays "false" for a rollback, where the
    earlier worker would copy every archive through its owner's mailbox."""
    import yaml
    k8s = _ROOT / "deploy/taylor-morrison/k8s"
    cm = yaml.safe_load((k8s / "10-configmap.yaml").read_text())["data"]
    workers = {d["metadata"]["name"]: d for d in yaml.safe_load_all((k8s / "50-workers.yaml").read_text())
               if d and d.get("kind") == "Deployment"}
    w = workers["enrichment-worker"]["spec"]["template"]["spec"]["containers"][0]
    assert {"secretRef": {"name": "tmvault-secrets"}} in w["envFrom"]
    assert "tmvault-enrichment-worker" in w["image"]
    assert "enrichment-worker\tworkers/enrichment-worker/Dockerfile" in (k8s / "build-images.sh").read_text()
    assert cm["ARCHIVE_ENRICH_NUDGE_ENABLED"] == "true"
    assert cm["ENRICH_BULK_ENABLED"] == "false"
