"""Calendar backup keeps every series master and every event outside the calendarView window;
restore rebuilds a series from its master instead of posting each occurrence too.

Railway 2026-11-05 (full 10-user run vs direct Graph): stored occurrences referenced 159 recurring
series but only 60 series masters were stored, so 99 series could not be restored or exported as
series; and events older than 2 years or more than 1 year ahead (the calendarView window) were not
backed up at all (holiday calendars: 70 stored vs 94-154 in Graph).

Helpers are loaded by AST (not import) to avoid the workers' heavy import side effects."""
from __future__ import annotations

import ast
import asyncio
import pathlib
import re
from types import SimpleNamespace

_ROOT = pathlib.Path(__file__).resolve().parents[2]


def _load(path, name, *dependencies):
    tree = ast.parse((_ROOT / path).read_text())
    ns: dict = {"re": re}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in (name, *dependencies):
            exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), ns)
    return ns[name]


rows_for = _load("workers/backup-worker/main.py", "_calendar_series_and_single_rows")
children_to_skip = _load("workers/restore-worker/main.py", "_series_children_restored_by_master")


class Graph:
    GRAPH_URL = "https://graph.microsoft.com/v1.0"

    def __init__(self, events):
        self.events, self.urls = events, []

    async def _iter_pages(self, url, params=None):
        self.urls.append(url)
        yield {"value": self.events}


def test_backup_adds_series_masters_and_events_outside_the_window_once():
    graph = Graph([
        {"id": "M1", "type": "seriesMaster", "subject": "Daily standup", "recurrence": {"pattern": {}}},
        {"id": "OLD", "type": "singleInstance", "subject": "Kickoff 2021"},
        {"id": "IN", "type": "singleInstance", "subject": "Already in the view"},
    ])
    seen = {"IN", "occ-1"}
    rows = asyncio.run(rows_for(graph, "user-1", "cal-1", "Calendar", seen))
    assert [r[2] for r in rows] == ["M1", "OLD"]
    assert rows[0][0] == "CALENDAR_EVENT" and rows[0][4] == "Calendar/Calendar"
    assert rows[0][3]["type"] == "seriesMaster" and rows[0][3]["raw"]["recurrence"]
    # No date window: the plain events list returns every master and single event.
    assert graph.urls == ["https://graph.microsoft.com/v1.0/users/user-1/calendars/cal-1/events?$top=500&$expand=attachments($select=id,isInline,size)"]
    assert {"M1", "OLD"} <= seen


def test_restore_skips_children_whose_master_is_restored_with_them():
    def item(i, ext, raw):
        return SimpleNamespace(id=i, external_id=ext, item_type="CALENDAR_EVENT", raw=raw)
    items = [
        item(1, "M1", {"type": "seriesMaster"}),
        item(2, "occ-1", {"type": "occurrence", "seriesMasterId": "M1"}),
        item(3, "exc-1", {"type": "exception", "seriesMasterId": "M1"}),
        item(4, "occ-9", {"type": "occurrence", "seriesMasterId": "M9"}),   # master not backed up
        item(5, "single", {"type": "singleInstance"}),
    ]
    assert children_to_skip(items, lambda it: it.raw) == {2, 3}



drop_unchanged = _load("workers/backup-worker/main.py", "_drop_unchanged_calendar_rows")


def test_calendar_rows_already_stored_unchanged_are_not_stored_again():
    # Sub-calendars have no delta, so each 24 h refresh re-pulls the whole window, and the events
    # sweep re-lists every master and single event (Railway 2026-11-05: 550 unchanged events
    # re-stored for 10 users in one refresh; TM: 38,223 events in one calendar). Recovery and
    # restore read the newest stored copy, so an unchanged event needs no new row.
    def row(eid, raw):
        return ("CALENDAR_EVENT", "s", eid, {"raw": {"id": eid, **raw}}, "Calendar/Holidays")
    rows = [
        row("SAME", {"type": "singleInstance", "changeKey": "k1"}),
        row("EDITED", {"type": "seriesMaster", "changeKey": "k2-new"}),
        row("OCC", {"type": "occurrence", "changeKey": "k3"}),
        row("NEW", {"type": "singleInstance", "changeKey": "k4"}),
        row("STUB", {"type": "occurrence"}),               # delta occurrence stub: no changeKey
        row("GONE", {"@removed": {"reason": "deleted"}}),  # tombstone
    ]
    stored = {"SAME": "k1", "EDITED": "k2-old", "OCC": "k3", "STUB": None, "GONE": "k9"}
    assert [r[2] for r in drop_unchanged(rows, stored)] == ["EDITED", "NEW", "STUB", "GONE"]


event_to_ics = _load(
    "workers/restore-worker/main.py", "_event_to_ics",
    "_ics_escape", "_ics_datetime", "_ics_recurrence_rule", "_ics_cancelled_occurrences",
    "_calendar_cancelled_dates",
)


def test_ics_export_preserves_daily_series_end_date():
    event = {
        "id": "master", "type": "seriesMaster", "cancelledOccurrences": [],
        "start": {"dateTime": "2026-11-10T08:30:00", "timeZone": "UTC"},
        "end": {"dateTime": "2026-11-10T09:00:00", "timeZone": "UTC"},
        "recurrence": {
            "pattern": {"type": "daily", "interval": 1},
            "range": {"type": "endDate", "startDate": "2026-11-10",
                      "endDate": "2026-11-14", "recurrenceTimeZone": "UTC"},
        },
    }
    lines = event_to_ics(event).splitlines()
    assert "RRULE:FREQ=DAILY;INTERVAL=1;UNTIL=20261114T235959Z" in lines


def test_ics_export_preserves_numbered_weekly_rule():
    event = {
        "id": "master", "type": "seriesMaster", "cancelledOccurrences": [],
        "start": {"dateTime": "2026-11-10T08:30:00", "timeZone": "UTC"},
        "recurrence": {
            "pattern": {"type": "weekly", "interval": 2, "daysOfWeek": ["tuesday", "thursday"],
                        "firstDayOfWeek": "monday"},
            "range": {"type": "numbered", "numberOfOccurrences": 7},
        },
    }
    lines = event_to_ics(event).splitlines()
    assert "RRULE:FREQ=WEEKLY;INTERVAL=2;BYDAY=TU,TH;WKST=MO;COUNT=7" in lines
    assert not any(line.startswith("RRULE:") for line in event_to_ics({**event, "recurrence": None}).splitlines())


def test_ics_export_preserves_relative_yearly_rule():
    event = {
        "id": "master", "type": "seriesMaster", "cancelledOccurrences": [],
        "start": {"dateTime": "2026-11-25T08:30:00", "timeZone": "UTC"},
        "recurrence": {
            "pattern": {"type": "relativeYearly", "interval": 1, "month": 11,
                        "daysOfWeek": ["wednesday"], "index": "last"},
            "range": {"type": "noEnd"},
        },
    }
    assert "RRULE:FREQ=YEARLY;INTERVAL=1;BYDAY=WE;BYSETPOS=-1;BYMONTH=11" in event_to_ics(event).splitlines()



def test_ics_export_uses_the_recurrence_zone_for_end_date_or_counts_local_dates():
    event = {
        "id": "master", "type": "seriesMaster", "cancelledOccurrences": [],
        "start": {"dateTime": "2026-03-05T08:30:00", "timeZone": "America/Los_Angeles"},
        "recurrence": {
            "pattern": {"type": "daily", "interval": 2},
            "range": {"type": "endDate", "startDate": "2026-03-05", "endDate": "2026-03-10"},
        },
    }
    assert "RRULE:FREQ=DAILY;INTERVAL=2;UNTIL=20260311T065959Z" in event_to_ics(event).splitlines()
    event["start"]["timeZone"] = "Pacific Standard Time"
    assert "RRULE:FREQ=DAILY;INTERVAL=2;COUNT=3" in event_to_ics(event).splitlines()


async def test_bulk_ics_exports_series_once_and_keeps_exceptions_and_unpaired_occurrences(monkeypatch):
    import importlib.util
    import io
    import sys
    import zipfile

    path = _ROOT / "workers/restore-worker/main.py"
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location("rw_ics_bulk", path)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)

    archive_bytes = None

    class Store:
        async def upload_blob(self, container, path, content, **kwargs):
            nonlocal archive_bytes
            archive_bytes = content
            return {"success": True}

    monkeypatch.setattr(module.azure_storage_manager, "get_default_shard", lambda: Store())
    worker = module.RestoreWorker.__new__(module.RestoreWorker)
    worker.worker_id = "test-worker"

    def event(event_id, kind, subject, *, snapshot_id="selected-restore-point", **kwargs):
        raw = {"id": event_id, "type": kind, "subject": subject,
               "start": {"dateTime": "2026-11-10T08:30:00", "timeZone": "UTC"}, **kwargs}
        return SimpleNamespace(id=event_id, external_id=event_id, name=subject,
                               snapshot_id=snapshot_id, item_type="CALENDAR_EVENT",
                               extra_data={"raw": raw}, blob_path=None)

    items = [
        event("first", "occurrence", "Series", seriesMasterId="master"),
        event("master", "seriesMaster", "Series", cancelledOccurrences=[], recurrence={
            "pattern": {"type": "daily", "interval": 1}, "range": {"type": "noEnd"},
        }),
        event("moved", "exception", "Series", seriesMasterId="master",
              originalStart="2026-11-12T08:30:00.0000000Z"),
        event("orphan", "occurrence", "Other series", seriesMasterId="not-selected"),
        event("legacy", "seriesMaster", "Legacy series", recurrence={
            "pattern": {"type": "daily", "interval": 1}, "range": {"type": "noEnd"},
        }),
        event("legacy-child", "occurrence", "Legacy child", seriesMasterId="legacy"),
    ]
    result = await worker.export_as_zip(
        None, items, {"jobId": "ics-test", "snapshotIds": ["selected-restore-point"]}, {"exportFormat": "ICS"},
    )
    assert result["failed_count"] == 0
    assert result["exported_count"] == 5
    with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
        assert len(set(archive.namelist())) == 5
        entries = [archive.read(member).decode().splitlines() for member in archive.infolist()]
    events = {next(line[4:] for line in lines if line.startswith("UID:")): lines for lines in entries}
    assert set(events) == {"master", "moved", "orphan", "legacy", "legacy-child"}
    assert "EXDATE:20261112T083000Z" in events["master"]

    # A later point inherits an unchanged master. Canceling an occurrence changes the
    # master's changeKey (checked live on Graph), so the backup re-captures it then:
    # an inherited master's cancellation list is still complete, and the series
    # must still export as one recurring event, not as a single meeting.
    result = await worker.export_as_zip(
        None, items, {"jobId": "ics-test", "snapshotIds": ["later-restore-point"]}, {"exportFormat": "ICS"},
    )
    assert result["exported_count"] == 5
    with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
        entries = [archive.read(member).decode().splitlines() for member in archive.infolist()]
    events = {next(line[4:] for line in lines if line.startswith("UID:")): lines for lines in entries}
    assert "RRULE:FREQ=DAILY;INTERVAL=1" in events["master"]
    assert "EXDATE:20261112T083000Z" in events["master"]



def test_ics_never_expands_a_series_without_authoritative_cancellations():
    event = {
        "id": "master", "type": "seriesMaster",
        "start": {"dateTime": "2026-11-10T08:30:00", "timeZone": "UTC"},
        "recurrence": {"pattern": {"type": "daily", "interval": 1},
                       "range": {"type": "noEnd", "recurrenceTimeZone": "UTC"}},
    }
    for proof in ({}, {"cancelledOccurrences": None}, {"cancelledOccurrences": ["opaque-id"]},
                  {"cancelledOccurrences": ["OID.other-master.2026-11-12"]},
                  {"cancelledOccurrences": ["OID.master.2026-02-30"]}):
        assert "RRULE:" not in event_to_ics({**event, **proof})

    captured = {**event, "cancelledOccurrences": ["OID.master.2026-11-12"]}
    text = event_to_ics(captured)
    assert "RRULE:FREQ=DAILY;INTERVAL=1" in text
    assert "EXDATE:20261112T083000Z" in text

    captured["recurrence"]["range"]["recurrenceTimeZone"] = "America/Los_Angeles"
    assert "RRULE:" not in event_to_ics(captured)

    captured["start"]["timeZone"] = "America/Los_Angeles"
    assert "EXDATE;TZID=America/Los_Angeles:20261112T083000" in event_to_ics(captured)


def test_ics_cancellation_for_all_day_series_has_date_value_type():
    event = {
        "id": "master", "type": "seriesMaster", "isAllDay": True,
        "start": {"dateTime": "2026-11-10T00:00:00", "timeZone": "UTC"},
        "end": {"dateTime": "2026-11-11T00:00:00", "timeZone": "UTC"},
        "cancelledOccurrences": ["OID.master.2026-11-12"],
        "recurrence": {"pattern": {"type": "daily", "interval": 1},
                       "range": {"type": "endDate", "endDate": "2026-11-15",
                                 "recurrenceTimeZone": "UTC"}},
    }
    lines = event_to_ics(event).splitlines()
    assert "DTSTART;VALUE=DATE:20261110" in lines
    assert "DTEND;VALUE=DATE:20261111" in lines
    assert "RRULE:FREQ=DAILY;INTERVAL=1;UNTIL=20261115" in lines
    assert "EXDATE;VALUE=DATE:20261112" in lines


series_members = _load(
    "workers/restore-worker/main.py", "_ics_series_members",
    "_ics_escape", "_ics_datetime", "_ics_recurrence_rule", "_ics_cancelled_occurrences",
    "_calendar_cancelled_dates", "_ics_moved_exclusion",
)


def _ics_rows(*events):
    return [SimpleNamespace(id=raw["id"], external_id=raw["id"], snapshot_id="point",
                            item_type="CALENDAR_EVENT", extra_data={"raw": raw}) for raw in events]


def test_ics_keeps_occurrences_of_a_utc_projected_series_from_another_zone():
    # Graph projects start to UTC; the series is 9am Central and crosses DST.
    # A UTC RRULE would put every post-DST meeting an hour early.
    master = {
        "id": "master", "type": "seriesMaster", "subject": "Standup", "cancelledOccurrences": [],
        "start": {"dateTime": "2026-10-05T14:00:00.0000000", "timeZone": "UTC"},
        "originalStartTimeZone": "Central Standard Time",
        "recurrence": {"pattern": {"type": "weekly", "interval": 1, "daysOfWeek": ["monday"]},
                       "range": {"type": "noEnd", "recurrenceTimeZone": "Central Standard Time"}},
    }
    after_dst = {"id": "after-dst", "type": "occurrence", "seriesMasterId": "master",
                 "start": {"dateTime": "2026-11-09T15:00:00", "timeZone": "UTC"}}
    covered, exclusions = series_members(_ics_rows(master, after_dst), lambda it: it.extra_data["raw"])
    assert covered == set()
    assert "RRULE:" not in event_to_ics(master, excluded_starts=exclusions.get("master", ()))
    assert "DTSTART:20261109T150000Z" in event_to_ics(after_dst).splitlines()


def test_ics_matching_zone_series_still_gets_rule_and_exclusions():
    master = {
        "id": "master", "type": "seriesMaster", "subject": "Standup",
        "cancelledOccurrences": ["OID.master.2026-10-12"],
        "start": {"dateTime": "2026-10-05T09:00:00", "timeZone": "America/Chicago"},
        "recurrence": {"pattern": {"type": "weekly", "interval": 1, "daysOfWeek": ["monday"]},
                       "range": {"type": "noEnd", "recurrenceTimeZone": "America/Chicago"}},
    }
    child = {"id": "child", "type": "occurrence", "seriesMasterId": "master",
             "start": {"dateTime": "2026-11-09T09:00:00", "timeZone": "America/Chicago"}}
    covered, exclusions = series_members(_ics_rows(master, child), lambda it: it.extra_data["raw"])
    assert covered == {"child"}
    lines = event_to_ics(master, excluded_starts=exclusions.get("master", ())).splitlines()
    assert "RRULE:FREQ=WEEKLY;INTERVAL=1;BYDAY=MO;WKST=SU" in lines
    assert "EXDATE;TZID=America/Chicago:20261012T090000" in lines


def test_ics_malformed_recurrence_zone_does_not_abort_export():
    master = {
        "id": "master", "type": "seriesMaster", "cancelledOccurrences": [],
        "start": {"dateTime": "2026-10-05T14:00:00", "timeZone": "UTC"},
        "recurrence": {"pattern": {"type": "daily", "interval": 1},
                       "range": {"type": "endDate", "startDate": "2026-10-05", "endDate": "2026-10-09",
                                 "recurrenceTimeZone": "tzone://Microsoft/Custom"}},
    }
    series_members(_ics_rows(master), lambda it: it.extra_data["raw"])
    assert "SUMMARY:(no subject)" in event_to_ics(master)


def test_calendar_unsupported_expansion_falls_back_before_first_page_only():
    import httpx
    import pytest

    class Unsupported(Graph):
        async def _iter_pages(self, url, params=None):
            self.urls.append(url)
            if "$expand" in url:
                if self.events:
                    yield {"value": self.events}
                request = httpx.Request("GET", url)
                raise httpx.HTTPStatusError("bad request", request=request, response=httpx.Response(400, request=request))
            yield {"value": [{"id": "event"}]}

    graph = Unsupported([])
    assert [r[2] for r in asyncio.run(rows_for(graph, "u", "default", "work", set()))] == ["event"]
    assert len(graph.urls) == 2 and "$expand" not in graph.urls[1]
    graph = Unsupported([{"id": "first"}])
    with pytest.raises(httpx.HTTPStatusError):
        asyncio.run(rows_for(graph, "u", "default", "work", set()))
    assert len(graph.urls) == 1
