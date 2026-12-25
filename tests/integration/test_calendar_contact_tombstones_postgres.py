"""A calendar event or contact deleted in M365 must disappear from the newest restore point.

Calendar and contacts snapshots are sparse: Recovery and restore union every restore point up to the selected
one, newest row per external_id winning. A deletion therefore has to be stored as an is_deleted row (no blob)
with the item's external_id, and every reader must dedup newest-wins FIRST and drop is_deleted rows AFTER.

Railway 2026-11-06: deleting one occurrence of "Daily Sync-ups" reached the delta as the re-expanded series
(131 occurrences, 0 is_deleted rows), and single-event / contact deletes were stored as ordinary rows."""
import pathlib
import re

import httpx
import pytest
from sqlalchemy import text

from tests.integration.test_mail_overlay_postgres import db, _load  # noqa: F401
from shared import models

pytestmark = pytest.mark.integration
OK = models.SnapshotStatus.COMPLETED


async def _tomb(db, sid, ext, item_type):
    await db.item(sid, ext, item_type, folder="Calendar/Calendar", size=0, metadata={"raw": {"id": ext, "@removed": {}}})
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshot_items SET is_deleted = true WHERE snapshot_id = :s "
                                   "AND external_id = :e"), {"s": sid, "e": ext})


def _ev(ext, **raw):
    return {"raw": {"id": ext, "subject": ext, **raw}}


def _readers(monkeypatch, db):
    api = _load("caltomb_api", "services/snapshot-service/main.py")
    monkeypatch.setattr(api, "_count_session_factory", db.factory)
    restore = _load("caltomb_restore", "workers/restore-worker/main.py")
    return api, restore.RestoreWorker.__new__(restore.RestoreWorker)


async def _restored(db, worker, sid):
    sid = str(sid)
    async with db.factory() as session:
        fetched = sorted(i.external_id for i in await worker.fetch_snapshot_items(session, [sid], []))
        counted = await worker.count_snapshot_items(session, [sid], [])
    streamed = sorted([i.external_id async for b in worker.stream_snapshot_items_by_group(db.factory, [sid], [])
                       for i in b])
    assert fetched == streamed and counted == len(fetched)
    return fetched


async def test_calendar_deletions_hide_events_from_their_deletion_on(db, monkeypatch):
    api, worker = _readers(monkeypatch, db)
    rid = await db.resource(models.ResourceType.USER_CALENDAR)
    old, _ = await db.snapshot(rid, OK, item_count=1)
    await db.item(old, "M", "CALENDAR_EVENT", folder="Calendar/Calendar", metadata=_ev("M", type="seriesMaster"))
    for ext in ("o1", "o2"):
        await db.item(old, ext, "CALENDAR_EVENT", folder="Calendar/Calendar",
                      metadata=_ev(ext, type="occurrence", seriesMasterId="M"))
    for ext in ("ev1", "ev2"):
        await db.item(old, ext, "CALENDAR_EVENT", folder="Calendar/Calendar", metadata=_ev(ext))
    mid, _ = await db.snapshot(rid, OK, item_count=1)
    await _tomb(db, mid, "ev1", "CALENDAR_EVENT")          # single event deleted
    await _tomb(db, mid, "o1", "CALENDAR_EVENT")           # one occurrence of the series deleted
    new, _ = await db.snapshot(rid, OK, item_count=1)
    await _tomb(db, new, "M", "CALENDAR_EVENT")            # whole series deleted
    await _tomb(db, new, "o2", "CALENDAR_EVENT")
    await db.item(new, "ev1", "CALENDAR_EVENT", folder="Calendar/Calendar", metadata=_ev("ev1"))  # re-created

    async def view(sid):
        async with db.factory() as session:
            body = await api.list_snapshot_calendar(str(sid), page=1, size=1000, search=None, db=session)
        return sorted(e["externalId"] for e in body["content"])
    expected = {old: ["M", "ev1", "ev2", "o1", "o2"], mid: ["M", "ev2", "o2"], new: ["ev1", "ev2"]}
    assert {s: (await view(s), await _restored(db, worker, s)) for s in expected} == \
        {s: (ids, ids) for s, ids in expected.items()}


async def test_contact_deletion_hides_the_contact_from_its_deletion_on(db, monkeypatch):
    api, worker = _readers(monkeypatch, db)
    rid = await db.resource(models.ResourceType.USER_CONTACTS)
    old, _ = await db.snapshot(rid, OK, item_count=1)
    for ext in ("c1", "c2"):
        await db.item(old, ext, "USER_CONTACT", folder="Contacts", metadata={"raw": {"id": ext, "displayName": ext}})
    new, _ = await db.snapshot(rid, OK, item_count=1)
    await _tomb(db, new, "c1", "USER_CONTACT")

    async def view(sid):
        async with db.factory() as session:
            body = await api.list_snapshot_contacts(str(sid), page=1, size=500, folder=None, search=None, db=session)
        return sorted(c["externalId"] for c in body["content"]), body["totalElements"]
    assert (await view(old), await _restored(db, worker, old)) == ((["c1", "c2"], 2), ["c1", "c2"])
    assert (await view(new), await _restored(db, worker, new)) == ((["c2"], 1), ["c2"])


def test_delta_deletions_are_stored_as_is_deleted_rows_unless_switched_off(monkeypatch):
    bw = _load("caltomb_bw", "workers/backup-worker/main.py")
    removed_event = {"raw": {"id": "e", "@removed": {"reason": "deleted"}}, "removed": True, "is_deleted": True}
    removed_contact = {"raw": {"id": "c", "@removed": True}}
    assert bw._records_deletion("CALENDAR_EVENT", removed_event)
    assert bw._records_deletion("USER_CONTACT", removed_contact)
    assert not bw._records_deletion("CALENDAR_EVENT", _ev("e"))
    assert not bw._records_deletion("USER_CONTACT", {"raw": {"id": "c"}})
    assert not bw._records_deletion("EMAIL", {"raw": {"id": "m", "@removed": {}}})
    monkeypatch.setenv("CALENDAR_RECORD_DELETIONS", "false")
    monkeypatch.setenv("CONTACTS_RECORD_DELETIONS", "0")
    assert not bw._records_deletion("CALENDAR_EVENT", removed_event)
    assert not bw._records_deletion("USER_CONTACT", removed_contact)
    # the content persist step stamps the column from it
    flat = re.sub(r"\s+", " ", (pathlib.Path(__file__).parents[2] / "workers/backup-worker/main.py").read_text())
    assert '"is_deleted": _records_deletion(item_type, extra),' in flat


class _Graph:
    GRAPH_URL = "https://graph.microsoft.com/v1.0"

    def __init__(self, instances):
        self.instances, self.urls = instances, []

    async def _iter_pages(self, url, params=None):
        self.urls.append(url)
        series = url.split("/events/")[1].split("/instances")[0]
        if series not in self.instances:
            raise httpx.HTTPStatusError("404", request=httpx.Request("GET", url),
                                        response=httpx.Response(404, request=httpx.Request("GET", url)))
        yield {"value": [{"id": i} for i in self.instances[series]]}


async def test_series_change_and_series_delete_tombstone_the_occurrences_graph_no_longer_has(db, monkeypatch):
    bw = _load("caltomb_bw", "workers/backup-worker/main.py")
    monkeypatch.setattr(bw, "async_session_factory", db.factory)
    rid = await db.resource(models.ResourceType.USER_CALENDAR)
    old, _ = await db.snapshot(rid, OK, item_count=1)

    def occ(ext, series, day):
        return _ev(ext, type="occurrence", seriesMasterId=series, start={"dateTime": f"{day}T09:00:00.0000000"})
    await db.item(old, "M", "CALENDAR_EVENT", folder="Calendar/Calendar", metadata=_ev("M", type="seriesMaster"))
    for ext, day in (("m1", "2026-11-02"), ("m2", "2026-11-03"), ("m3", "2026-11-04"), ("m-old", "2020-01-01"),
                     ("m-gone", "2026-11-05")):
        await db.item(old, ext, "CALENDAR_EVENT", folder="Calendar/Calendar", metadata=occ(ext, "M", day))
    await db.item(old, "N", "CALENDAR_EVENT", folder="Calendar/Calendar", metadata=_ev("N", type="seriesMaster"))
    for ext, day in (("n1", "2026-11-02"), ("n2", "2026-11-03")):
        await db.item(old, ext, "CALENDAR_EVENT", folder="Calendar/Calendar", metadata=occ(ext, "N", day))
    await db.item(old, "solo", "CALENDAR_EVENT", folder="Calendar/Calendar", metadata=_ev("solo"))
    earlier, _ = await db.snapshot(rid, OK, item_count=1)
    await _tomb(db, earlier, "m-gone", "CALENDAR_EVENT")    # already deleted: not tombstoned again
    cur, _ = await db.snapshot(rid)

    # This run: series M re-expanded without m1 (one occurrence deleted, no @removed); series N deleted, Graph
    # reported only n1 as @removed. M's instances omit m1 and the out-of-window m-old; N's master is gone (404).
    def row(ext, extra):
        return ("CALENDAR_EVENT", ext, ext, extra, "Calendar/Calendar")
    run = [row("m2", {**occ("m2", "M", "2026-11-03"), "seriesMasterId": "M"}),
           row("m3", {**occ("m3", "M", "2026-11-04"), "seriesMasterId": "M"}),
           row("n1", {"raw": {"id": "n1", "@removed": {"reason": "deleted"}}, "removed": True, "is_deleted": True})]
    graph = _Graph({"M": ["m2", "m3"]})
    tombs = await bw._calendar_series_tombstones(graph, "user-1", rid, cur, run,
                                                 "2024-11-06T00:00:00Z", "2027-11-06T00:00:00Z")
    assert sorted(t[2] for t in tombs) == ["N", "m1", "n2"]
    assert all(bw._records_deletion(t[0], t[3]) and t[0] == "CALENDAR_EVENT" for t in tombs)
    assert sorted(u.split("/events/")[1].split("/")[0] for u in graph.urls) == ["M", "N"]
    # a Graph failure other than 404 tombstones nothing for that series
    graph = _Graph({})
    graph._iter_pages = _boom
    assert await bw._calendar_series_tombstones(graph, "user-1", rid, cur, run,
                                                "2024-11-06T00:00:00Z", "2027-11-06T00:00:00Z") == []


async def _boom(url, params=None):
    raise httpx.HTTPStatusError("503", request=httpx.Request("GET", url),
                                response=httpx.Response(503, request=httpx.Request("GET", url)))
    yield {}


async def test_a_stored_series_master_without_cancellations_is_not_reported_unchanged(db, monkeypatch):
    """Masters stored before cancellation capture (TM 94a3b99/5b00dad), or whose lookup failed, have no
    cancelledOccurrences key: report no changeKey for them so the sweep keeps the row and looks them up once."""
    bw = _load("caltomb_bw", "workers/backup-worker/main.py")
    monkeypatch.setattr(bw, "async_session_factory", db.factory)
    rid = await db.resource(models.ResourceType.USER_CALENDAR)
    old, _ = await db.snapshot(rid, OK, item_count=1)
    for ext, raw in (("legacy", {"type": "seriesMaster"}),
                     ("captured", {"type": "seriesMaster", "cancelledOccurrences": []}),
                     ("solo", {"type": "singleInstance"})):
        await db.item(old, ext, "CALENDAR_EVENT", folder="Calendar/Calendar",
                      metadata={**_ev(ext, changeKey="v1", **raw), "event_attachments_checked": True})
    await db.item(old, "unproven", "CALENDAR_EVENT", folder="Calendar/Calendar",
                  metadata=_ev("unproven", type="singleInstance", changeKey="v1", hasAttachments=False))
    cur, _ = await db.snapshot(rid)
    assert await bw._stored_calendar_change_keys(rid, cur, ["legacy", "captured", "solo", "unproven"]) == \
        {"captured": "v1", "solo": "v1"}


async def test_a_complete_full_contacts_walk_tombstones_contacts_it_no_longer_sees(db, monkeypatch):
    """A full Contacts walk restarts delta from scratch, so a contact deleted since the last run never comes back
    as @removed. Contacts the newest earlier restore point shows live but the walk did not return get is_deleted
    rows (keeping their folder), so Recovery and restore hide them from this restore point on."""
    api, worker = _readers(monkeypatch, db)
    bw = _load("caltomb_bw", "workers/backup-worker/main.py")
    monkeypatch.setattr(bw, "async_session_factory", db.factory)
    rid = await db.resource(models.ResourceType.USER_CONTACTS)
    old, _ = await db.snapshot(rid, OK, item_count=1)
    for ext, folder in (("live", "Contacts"), ("gone", "Friends"), ("was-deleted", "Contacts"),
                        ("binned", "Deleted Items"), ("purged", "Recoverable Items")):
        await db.item(old, ext, "USER_CONTACT", folder=folder, metadata={"raw": {"id": ext, "displayName": ext}})
    mid, _ = await db.snapshot(rid, OK, item_count=1)
    await _tomb(db, mid, "was-deleted", "USER_CONTACT")
    failed, _ = await db.snapshot(rid, models.SnapshotStatus.FAILED, item_count=1)
    await db.item(failed, "never-kept", "USER_CONTACT", folder="Contacts", metadata={"raw": {"id": "never-kept"}})
    cur, _ = await db.snapshot(rid)
    async with db.factory() as session:
        snapshot = await session.get(models.Snapshot, cur)

    tombs = await bw._unseen_contact_tombstones(snapshot, {"live"})
    assert [(t[0], t[2], t[4]) for t in tombs] == [("USER_CONTACT", "gone", "Friends")]
    assert all(bw._records_deletion(t[0], t[3]) for t in tombs)
    for item_type, name, ext, extra, folder in tombs:     # what the persist step writes for each row
        await db.item(cur, ext, item_type, folder=folder, size=0, name=name, metadata=extra)
        async with db.factory.begin() as session:
            await session.execute(text("UPDATE snapshot_items SET is_deleted = true WHERE snapshot_id = :s "
                                       "AND external_id = :e"), {"s": cur, "e": ext})
    async with db.factory.begin() as session:
        await session.execute(text("UPDATE snapshots SET status = 'COMPLETED' WHERE id = :s"), {"s": cur})
    assert await _restored(db, worker, cur) == ["binned", "live", "purged"]
    assert await _restored(db, worker, old) == ["binned", "gone", "live", "purged", "was-deleted"]

    monkeypatch.setenv("CONTACTS_RECORD_DELETIONS", "false")    # legacy switch: no tombstones at all
    assert await bw._unseen_contact_tombstones(snapshot, {"live"}) == []


async def test_a_series_picked_by_hand_brings_its_changed_days_of_that_restore_point(db, monkeypatch):
    """The changed days of a series are rows of their own: picked alone, the series came back without them, unsaid."""
    _, worker = _readers(monkeypatch, db)
    main = type(worker).__init__.__globals__
    monkeypatch.setitem(main, "async_session_factory", db.factory)
    rid, other = [await db.resource(models.ResourceType.USER_CALENDAR) for _ in range(2)]

    async def day(sid, ext, subject, series="M"):
        await db.item(sid, ext, "CALENDAR_EVENT", folder="Calendar/Calendar",
                      metadata=_ev(ext, type="exception", seriesMasterId=series, subject=subject))
    old, _ = await db.snapshot(rid, OK, item_count=1)
    await db.item(old, "M", "CALENDAR_EVENT", folder="Calendar/Calendar", metadata=_ev("M", type="seriesMaster"))
    await day(old, "moved", "first version")
    await day(old, "undone", "changed back later")
    await day(old, "foreign", "of another series", series="N")
    picked, _ = await db.snapshot(rid, OK, item_count=1)
    await day(picked, "moved", "second version")
    await _tomb(db, picked, "undone", "CALENDAR_EVENT")
    newer, _ = await db.snapshot(rid, OK, item_count=1)
    await day(newer, "moved", "third version")
    theirs, _ = await db.snapshot(other, OK, item_count=1)   # the same series in somebody else's calendar
    await day(theirs, "theirs", "somebody else's")
    async with db.factory() as session:
        resource = await session.get(models.Resource, rid)
        series = [i for i in await worker.fetch_snapshot_items(session, [str(picked)], []) if i.external_id == "M"]
        message = {"snapshotIds": [str(picked), str(theirs)], "itemIds": [str(series[0].id)]}
        found = await worker._changed_days_by_series(session, resource, series, message, {})
        whole = await worker._changed_days_by_series(session, resource, series, {"snapshotIds": [str(picked)]}, {})
    assert {k: [i.extra_data["raw"]["subject"] for i in v] for k, v in found.items()} == {"M": ["second version"]}
    assert whole == {"M": []}      # nothing picked by hand: the rows in hand are all there are, no query
