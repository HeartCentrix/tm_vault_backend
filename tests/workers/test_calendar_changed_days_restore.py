"""Moved, edited and cancelled days of a recurring series come back as they were.

Until 2026-12-24 a restore recreated only the series: a moved or edited day (Graph type "exception") returned at its old
time with its old text, and the job said COMPLETED (real tenant, 2026-12-23). An all-day series came back with days two or
three days long.

Real restore code and real GraphClient; only the HTTP edge is a fake Exchange calendar. A series is built in it, changed,
read back as the backup stores it, restored into an empty calendar, and both calendars are compared.
"""
from __future__ import annotations

import asyncio
import base64
import importlib.util
import json
import os
import pathlib
import sys
import uuid
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from urllib.parse import unquote
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx
import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")

_ROOT = pathlib.Path(__file__).resolve().parents[2]
_WORKER = _ROOT / "workers" / "restore-worker"
for _p in (str(_ROOT), str(_WORKER)):
    if _p not in sys.path:
        sys.path.insert(0, _p)
from shared import restore_passes  # noqa: E402
from shared.graph_client import GraphClient  # noqa: E402

_spec = importlib.util.spec_from_file_location("rw_calendar_changed_days", _WORKER / "main.py")
rw = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = rw
_spec.loader.exec_module(rw)
import calendar_restore  # noqa: E402

ZONES = {"UTC": "UTC", "Pacific Standard Time": "America/Los_Angeles", "New Zealand Standard Time": "Pacific/Auckland",
         "Romance Standard Time": "Europe/Paris", "Eastern Standard Time": "America/New_York"}
CUSTOM = "tzone://Microsoft/Custom"
UTC = timezone.utc
KEY = restore_passes.RESTORE_KEY_PROP


def _utc(at, zone=None):
    """The instant of a Graph dateTimeTimeZone, or of a "...Z" text."""
    if isinstance(at, dict):
        at, zone = at["dateTime"], at["timeZone"]
    return datetime.fromisoformat(at[:19]).replace(tzinfo=ZoneInfo(ZONES[zone or "UTC"])).astimezone(UTC)


def _iso(at):
    return at.strftime("%Y-%m-%dT%H:%M:%S.0000000")


class Exchange:
    """Series as Microsoft was seen to keep them (2026-12-24): every occurrence keeps the wall time of the zone in the
    recurrence, whatever zone the start is given in, also across daylight saving; an all-day series whose start is given in
    another zone gets longer days; a changed day keeps its planned date in occurrenceId, which $select loses; neither the
    backup's rows nor plain answers have originalStart; no day may be moved onto or past its neighbour."""

    def __init__(self, refuse=None):
        self.series, self.requests, self.refuse, self.files = {}, [], refuse or {}, []

    # ---- the calendar ----
    def create(self, body):
        sid = f"series-{uuid.uuid4().hex[:6]}"
        step = {"weekly": timedelta(weeks=1), "daily": timedelta(days=1)}[body["recurrence"]["pattern"]["type"]]
        name = body["recurrence"]["range"]["recurrenceTimeZone"]
        zone, all_day = ZoneInfo(ZONES[name]), body.get("isAllDay")
        first, last = (datetime.fromisoformat(body[k]["dateTime"][:19]) if all_day
                       else _utc(body[k]).astimezone(zone).replace(tzinfo=None) for k in ("start", "end"))
        if all_day and body["start"]["timeZone"] != name:
            last += timedelta(days=1)
        days = []
        for n in range(body["recurrence"]["range"]["numberOfOccurrences"]):
            start, end = ((w + n * step).replace(tzinfo=UTC if all_day else zone).astimezone(UTC) for w in (first, last))
            days.append({"id": f"{sid}/{n}", "own": {}, "day": (first + n * step).date(), "planned": start,
                         "start": start, "end": end})
        self.series[sid] = {"body": body, "days": days, "cancelled": [], "zone": UTC if all_day else zone}
        return sid

    def _day(self, eid):
        for sid, s in self.series.items():
            for d in s["days"]:
                if d["id"] == eid:
                    return s, d
        return None, None

    def change(self, eid, body):
        s, d = self._day(eid)
        if "start" in body:
            start, end = _utc(body["start"]), _utc(body["end"])
            if body.get("isAllDay", s["body"].get("isAllDay")):
                start, end = (datetime.fromisoformat(body[k]["dateTime"][:19]).replace(tzinfo=UTC) for k in ("start", "end"))
            row = s["days"].index(d)
            before, after = s["days"][:row], s["days"][row + 1:]
            date_of = lambda at: at.astimezone(s["zone"]).date()  # noqa: E731
            if any(date_of(o["start"]) >= date_of(start) for o in before) or any(date_of(o["start"]) <= date_of(start) for o in after):
                return "ErrorOccurrenceCrossingBoundary"
            d["start"], d["end"] = start, end
        d["own"].update({k: v for k, v in body.items() if k not in ("start", "end")})

    def view(self):
        """What a person sees: every day with its time, length and text (the restore's banner left out)."""
        def text(body):
            return (body or {}).get("content", "").rsplit("</div>", 1)[-1]
        return sorted((d["start"].isoformat(), str(d["end"] - d["start"]), merged.get("subject"),
                       (merged.get("location") or {}).get("displayName"), merged.get("showAs"), bool(merged.get("isAllDay")),
                       text(merged.get("body")))
                      for s in self.series.values() for d in s["days"]
                      for merged in [{**s["body"], **d["own"]}])

    # ---- as the backup stores it: Graph's answer, times in UTC ----
    def backup(self, sid, **extra):
        s = self.series[sid]
        base = {**s["body"], "id": "old", "type": "seriesMaster",
                "cancelledOccurrences": [f"OID.old.{d}" for d in s["cancelled"]], "organizer": {"emailAddress": PERSON},
                "attendees": [{"emailAddress": PERSON, "type": "required", "status": {"response": "accepted"}}], **extra}
        rows, first = [], self.first(sid)
        rows.append({**base, "start": {"dateTime": _iso(first[0]), "timeZone": "UTC"},
                     "end": {"dateTime": _iso(first[1]), "timeZone": "UTC"}})
        for n, d in enumerate(s["days"]):
            times = {"start": {"dateTime": _iso(d["start"]), "timeZone": "UTC"}, "end": {"dateTime": _iso(d["end"]), "timeZone": "UTC"},
                     "seriesMasterId": "old", "id": f"old-{n}"}
            changed = d["own"] or d.get("moved")
            rows.append({k: v for k, v in {**base, **d["own"], **times, "type": "exception",
                                           "occurrenceId": f"OID.old.{d['day']}"}.items()
                         if k not in ("recurrence", "cancelledOccurrences")} if changed else {**times, "type": "occurrence"})
        return [SimpleNamespace(id=uuid.uuid4(), external_id=r["id"], name=r.get("subject") or "Series", item_type="CALENDAR_EVENT",
                                snapshot_id=SNAPSHOT, folder_path="Calendar/Calendar",
                                extra_data={"raw": r, "event_attachment_ids": []}) for r in rows]

    def first(self, sid):
        body = self.series[sid]["body"]
        if body.get("isAllDay"):
            return tuple(datetime.fromisoformat(body[k]["dateTime"][:19]) for k in ("start", "end"))
        return _utc(body["start"]), _utc(body["end"])

    # ---- HTTP ----
    def __call__(self, request):
        path = unquote(request.url.path).split("/users/u/events", 1)[1].strip("/")
        body = json.loads(request.content) if request.content else {}
        self.requests.append((request.method, path, body))
        for (method, part), answers in self.refuse.items():
            if method == request.method and part in json.dumps(body) + path and answers:
                return httpx.Response(answers.pop(0), json={"error": {"code": "ErrorTest", "message": "no"}})
        if request.method == "GET" and not path:
            return httpx.Response(200, json={"value": [
                {"id": sid, "singleValueExtendedProperties": [p for p in s["body"].get("singleValueExtendedProperties", [])
                                                               if p["id"] == KEY]} for sid, s in self.series.items()]})
        if request.method == "GET" and path.endswith("/instances"):
            sid = path.rsplit("/", 1)[0]
            zone = (request.headers.get("prefer") or 'outlook.timezone="UTC"').split('"')[1]
            lo, hi = (datetime.fromisoformat(request.url.params[k]) for k in ("startDateTime", "endDateTime"))
            s = self.series[sid]
            show = {"UTC": UTC}.get(zone) or ZoneInfo(ZONES[zone])
            all_day = s["body"].get("isAllDay")
            select = request.url.params.get("$select")
            return httpx.Response(200, json={"value": [
                {"id": d["id"], "type": "exception" if d["own"] or d["start"] != d["planned"] else "occurrence", "seriesMasterId": sid,
                 "start": {"dateTime": _iso(d["start"] if all_day else d["start"].astimezone(show)), "timeZone": zone},
                 **({} if select else {"occurrenceId": f"OID.{sid}.{d['day']}"})}
                for d in s["days"] if d["start"] < hi and d["end"] > lo]})
        if request.method == "GET" and path.endswith("/attachments"):
            return httpx.Response(200, json={"value": [
                {"id": name, "name": name, "@odata.type": "#microsoft.graph.fileAttachment", "isInline": False,
                 "contentBytes": base64.b64encode(b"file").decode()} for owner, name in self.files if f"{owner}/attachments" == path]})
        if request.method == "GET":
            s = self.series[path]
            return httpx.Response(200, json={"id": path, "type": "seriesMaster",
                                             "cancelledOccurrences": [f"OID.{path}.{d}" for d in s["cancelled"]]})
        if request.method == "POST" and path.endswith("/attachments"):
            self.files.append((path.rsplit("/", 1)[0], body["name"]))
            return httpx.Response(201, json={"id": "file"})
        if request.method == "POST":
            if CUSTOM in json.dumps(body):       # real tenant, 2026-12-25
                return httpx.Response(400, json={"error": {"code": "TimeZoneNotSupportedException", "message": "A valid TimeZone value"}})
            return httpx.Response(201, json={"id": self.create(body)})
        if request.method == "PATCH":
            error = self.change(path, body)
            return httpx.Response(400, json={"error": {"code": error}}) if error else httpx.Response(200, json={"id": path})
        assert request.method == "DELETE"
        s, d = self._day(path)
        s["days"].remove(d)
        s["cancelled"].append(d["day"])
        return httpx.Response(204)


PERSON = {"name": "Ann", "address": "ann@example.com"}
RESOURCE, SNAPSHOT, TENANT = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()


def _weekly(first, last, zone, count=5, **more):
    return {"subject": "Stand-up", "body": {"contentType": "html", "content": "agenda"}, "showAs": "busy",
            "location": {"displayName": "Room 1"}, "start": {"dateTime": first, "timeZone": zone},
            "end": {"dateTime": last, "timeZone": zone},
            "recurrence": {"pattern": {"type": "weekly", "interval": 1, "daysOfWeek": ["monday"]},
                           "range": {"type": "numbered", "startDate": first[:10], "numberOfOccurrences": count,
                                     "recurrenceTimeZone": zone}}, **more}


def _at(first, last, zone="Pacific Standard Time"):
    return {"start": {"dateTime": first, "timeZone": zone}, "end": {"dateTime": last, "timeZone": zone}}


def _restore(target, items, resumed=False, files=(), to_other=False):
    async def go():
        graph = GraphClient("app", "secret", "tenant")
        http = httpx.AsyncClient(transport=httpx.MockTransport(target))

        async def shared():
            return http

        async def token():
            return "token"
        graph._get_shared_http, graph._get_token = shared, token
        rows = {SNAPSHOT: SimpleNamespace(resource_id=RESOURCE), TENANT: SimpleNamespace(id=TENANT),
                RESOURCE: SimpleNamespace(id=RESOURCE, tenant_id=TENANT, type=SimpleNamespace(value="USER_CALENDAR"),
                                          external_id="u:calendar", extra_data={"user_id": "u"})}

        class Session:
            async def get(self, model, key):
                return rows.get(key)

            async def execute(self, statement):
                return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: list(files)))
        worker = rw.RestoreWorker.__new__(rw.RestoreWorker)
        worker.worker_id = "calendar"

        async def client(tenant):
            return graph

        async def content(row):
            return b"file"
        worker.get_graph_client, worker._download_blob_content = client, content
        restore_passes.bind_job("job", None, resumed=resumed)
        result = await (worker.restore_cross_resource(Session(), items, {}, {"targetResourceId": str(RESOURCE)}) if to_other
                        else worker.restore_in_place(Session(), items, {}, {}))
        result["manual_actions"] = [*result["manual_actions"], *restore_passes.item_notes()]      # as process_restore_message does
        return result, rw.decide_restore_terminal_status("IN_PLACE", result).status.value, restore_passes.failed_items()
    return asyncio.run(go())


@pytest.fixture(autouse=True)
def _no_waits(monkeypatch):
    async def sleep(_):
        return None
    monkeypatch.setattr(asyncio, "sleep", sleep)
    yield
    restore_passes.bind_job(None, None)


def _changed_series():
    """Mondays 17:30 in Los Angeles (Tuesday in UTC), across the end of daylight saving on 1 November."""
    source = Exchange()
    sid = source.create(_weekly("2026-10-19T17:30:00", "2026-10-19T18:00:00", "Pacific Standard Time"))
    days = [d["id"] for d in source.series[sid]["days"]]
    assert source.change(days[1], _at("2026-10-28T08:00:00", "2026-10-28T09:15:00")) is None                      # moved, longer
    assert source.change(days[2], {"subject": "Review", "location": {"displayName": "Room 9"}, "showAs": "tentative",
                                   "body": {"contentType": "html", "content": "numbers"},
                                   **_at("2026-11-02T17:30:00", "2026-11-02T18:00:00")}) is None                  # edited only
    source.series[sid]["days"][1]["moved"] = True
    source(httpx.Request("DELETE", f"https://graph.microsoft.com/v1.0/users/u/events/{days[3]}"))
    return source, sid


def test_moved_edited_and_cancelled_days_come_back_as_they_were():
    source, sid = _changed_series()
    target = Exchange()
    result, status, failed = _restore(target, source.backup(sid))
    assert target.view() == source.view()
    assert (status, result["restored_count"], result["failed_count"], failed) == ("COMPLETED", 1, 0, [])


def test_changed_days_also_come_back_in_another_users_calendar():
    source, sid = _changed_series()
    target = Exchange()
    _, status, failed = _restore(target, source.backup(sid), to_other=True)
    assert target.view() == source.view() and (status, failed) == ("COMPLETED", [])


def test_neighbouring_days_of_a_daily_series_are_not_mixed_up():
    source = Exchange()
    daily = _weekly("2026-10-05T09:00:00", "2026-10-05T09:15:00", "Pacific Standard Time")
    daily["recurrence"]["pattern"] = {"type": "daily", "interval": 1}
    sid = source.create(daily)
    for n, hour in ((1, 7), (2, 15), (3, 11)):
        day = source.series[sid]["days"][n]
        assert source.change(day["id"], {"subject": f"at {hour}", **_at(f"2026-10-0{5 + n}T{hour:02}:00:00", f"2026-10-0{5 + n}T{hour:02}:30:00")}) is None
    target = Exchange()
    _, status, failed = _restore(target, source.backup(sid))
    assert target.view() == source.view() and (status, failed) == ("COMPLETED", [])


def test_the_restore_invites_nobody():
    source, sid = _changed_series()
    items = source.backup(sid)
    moved = next(i for i in items if i.external_id == "old-1").extra_data["raw"]
    moved["attendees"] = [{"emailAddress": {"name": "Bo", "address": "bo@example.com"}}]   # invited to that day only
    target = Exchange()
    _, status, _ = _restore(target, items)
    assert [r for r in target.requests if "attendees" in r[2] or "organizer" in r[2]] == [] and status == "COMPLETED"
    # who was invited is in the text of the series and of a day with guests of its own
    assert "ann@example.com" in json.dumps([r[2] for r in target.requests if r[0] == "POST"])
    assert "bo@example.com" in json.dumps([r[2] for r in target.requests if r[0] == "PATCH"])


@pytest.mark.parametrize("zone", ["New Zealand Standard Time", "Pacific Standard Time", "UTC"])
def test_a_moved_day_of_an_all_day_series(zone):
    source = Exchange()
    sid = source.create(_weekly("2026-09-14T00:00:00", "2026-09-15T00:00:00", zone, isAllDay=True))
    day = source.series[sid]["days"][2]
    assert source.change(day["id"], {**_at("2026-09-30T00:00:00", "2026-10-02T00:00:00", zone), "isAllDay": True}) is None
    day["moved"] = True
    for row in (items := source.backup(sid)):
        assert row.extra_data["raw"]["start"]["timeZone"] == "UTC"      # as Microsoft answers, whatever the zone
    target = Exchange()
    result, status, _ = _restore(target, items)
    assert target.view() == source.view() and ("2026-09-30T00:00:00+00:00" in [v[0] for v in target.view()])
    assert (status, result["failed_count"]) == ("COMPLETED", 0)


def test_days_moved_past_each_others_old_place():
    """14 October became the 22nd and the 21st became the 27th: the first is refused until the second has moved."""
    source = Exchange()
    sid = source.create(_weekly("2026-10-14T09:00:00", "2026-10-14T10:00:00", "UTC", count=3))
    one, two, _ = source.series[sid]["days"]
    assert source.change(two["id"], _at("2026-10-27T09:00:00", "2026-10-27T10:00:00", "UTC")) is None
    assert source.change(one["id"], _at("2026-10-22T09:00:00", "2026-10-22T10:00:00", "UTC")) is None
    one["moved"] = two["moved"] = True
    target = Exchange()
    _, status, failed = _restore(target, source.backup(sid))
    assert target.view() == source.view() and (status, failed) == ("COMPLETED", [])


def test_a_day_microsoft_refuses_is_named_and_the_rest_is_restored():
    source, sid = _changed_series()
    target = Exchange(refuse={("PATCH", "Review"): [403] * 9})
    result, status, failed = _restore(target, source.backup(sid))
    assert status == "PARTIAL" and result["failed_count"] == 1
    assert [(f["name"], f["external_id"]) for f in failed] == [("Review", "old-2")]
    assert "HTTP 403" in failed[0]["reason"] and "2026-11-02" in failed[0]["reason"]
    assert [v for v in target.view() if v[2] == "Stand-up" and v[0].startswith("2026-10-28T15:00")]   # the moved one is back


@pytest.mark.parametrize("answers", [[412], [503, 412]])
def test_a_change_that_overlaps_exchanges_own_write_is_sent_again(answers):
    source, sid = _changed_series()
    target = Exchange(refuse={("PATCH", "Review"): answers})
    _, status, failed = _restore(target, source.backup(sid))
    assert target.view() == source.view() and (status, failed) == ("COMPLETED", [])


@pytest.mark.parametrize("answered", [False, True])
@pytest.mark.parametrize("stopped_after", range(1, 9))
def test_a_restore_killed_at_any_request_and_resumed(stopped_after, answered):
    source, sid = _changed_series()
    items, target = source.backup(sid), Exchange()

    class Killed(BaseException):
        pass

    def dies(request):
        if len(target.requests) == stopped_after - 1:
            if answered:
                target(request)
            raise Killed
        return target(request)
    try:
        _restore(dies, items)
    except Killed:
        pass
    result, status, failed = _restore(target, items, resumed=True)
    assert target.view() == source.view() and len(target.series) == 1
    assert (status, result["restored_count"], failed) == ("COMPLETED", 1, [])


@pytest.mark.parametrize("listed", [True, False], ids=["", "row of an older build"])
def test_the_own_file_of_a_changed_day_is_attached_to_that_day(listed):
    source, sid = _changed_series()
    items = source.backup(sid)
    day = next(i for i in items if i.external_id == "old-2")
    del day.extra_data["event_attachment_ids"]      # older builds stored the files without a list of them
    if listed:
        day.extra_data["event_attachment_ids"] = ["f"]
    row = SimpleNamespace(id="row", external_id="old-2::f", name="numbers.xlsx", blob_path="b", content_size=4,
                          extra_data={"attachment_kind": "#microsoft.graph.fileAttachment"})
    target = Exchange()
    _, status, _ = _restore(target, items, files=[row])
    [(owner, name)] = target.files
    assert name == "numbers.xlsx" and target._day(owner)[1]["day"] == date(2026, 11, 2) and status == "COMPLETED"
    _restore(target, items, files=[row], resumed=True)      # killed after it: the file is there already
    assert len(target.files) == 1


def test_a_day_without_files_costs_nothing_for_them():
    class Files(list):
        read = 0

        def __iter__(self):
            self.read += 1
            return super().__iter__()
    source, sid = _changed_series()
    target, files = Exchange(), Files()
    _restore(target, source.backup(sid), files=files)
    assert files.read == 1 and not [r for r in target.requests if r[1].endswith("/attachments")]     # the series' own


def test_a_link_attachment_refused_while_exchange_writes_is_sent_again():
    source, sid = _changed_series()
    items = source.backup(sid)
    items[0].extra_data["event_attachment_ids"] = ["f"]
    row = SimpleNamespace(id="row", external_id="old::f", name="plan.docx", blob_path=None, content_size=0, extra_data={
        "attachment_kind": "#microsoft.graph.referenceAttachment", "source_url": "https://x.test/plan.docx", "link": {}})
    target = Exchange(refuse={("POST", "/attachments"): [412, 429]})
    _, status, failed = _restore(target, items, files=[row])
    assert [n for _, n in target.files] == ["plan.docx"] and (status, failed) == ("COMPLETED", [])


# ---- a changed day the series no longer has: its row can still be in the backup ----

def test_a_day_that_was_moved_and_later_cancelled_stays_cancelled():
    source, sid = _changed_series()
    items = source.backup(sid)
    moved = items[2].extra_data["raw"]
    assert moved["type"] == "exception"
    source(httpx.Request("DELETE", f"https://graph.microsoft.com/v1.0/users/u/events/{source.series[sid]['days'][1]['id']}"))
    items[0].extra_data["raw"]["cancelledOccurrences"].append(moved["occurrenceId"])
    target = Exchange()
    result, status, failed = _restore(target, items)
    assert target.view() == source.view() and (status, failed, result["manual_actions"]) == ("COMPLETED", [], [])


def _rescheduled(first, last):
    """Mondays 08:00 with one moved day, later moved as a whole: Microsoft then forgets the moved day (real tenant, 2026-12-24)."""
    before, now = Exchange(), Exchange()
    old = before.create(_weekly("2026-10-19T08:00:00", "2026-10-19T08:30:00", "UTC"))
    day = before.series[old]["days"][1]
    assert before.change(day["id"], {"subject": "Moved", **_at("2026-10-28T08:00:00", "2026-10-28T08:30:00", "UTC")}) is None
    stale = [i for i in before.backup(old) if i.extra_data["raw"]["type"] == "exception"]
    items = now.backup(now.create(_weekly(first, last, "UTC")))
    return now, items, stale


def test_a_changed_day_of_a_series_that_has_it_as_a_plain_day_again_is_left_alone():
    now, items, stale = _rescheduled("2026-10-19T15:00:00", "2026-10-19T15:30:00")
    target = Exchange()
    result, status, _ = _restore(target, items + stale)
    assert target.view() == now.view() and (status, result["manual_actions"]) == ("COMPLETED", [])


def test_a_changed_day_of_a_date_the_series_no_longer_has_is_left_out_and_said():
    now, items, stale = _rescheduled("2026-10-20T08:00:00", "2026-10-20T08:30:00")
    stale[0].external_id = "gone"       # on other weekdays every day gets a new id
    target = Exchange()
    result, status, failed = _restore(target, items + stale)
    assert target.view() == now.view() and (status, result["failed_count"], failed) == ("COMPLETED", 0, [])
    [note] = result["manual_actions"]
    assert "Moved, 2026-10-26" in note


def test_a_lookup_microsoft_does_not_answer_is_no_missing_day():
    source, sid = _changed_series()
    target = Exchange(refuse={("GET", "/instances"): [404] * 9})
    _, status, failed = _restore(target, source.backup(sid))
    assert status == "PARTIAL" and [f["external_id"] for f in failed] == ["old-1", "old-2"]


@pytest.mark.parametrize("days", [1, -1])
def test_many_days_moved_into_each_others_place_take_a_few_requests_each(days):
    source, n = Exchange(), 40
    daily = _weekly("2026-10-05T09:00:00", "2026-10-05T09:15:00", "UTC", count=n)
    daily["recurrence"]["pattern"] = {"type": "daily", "interval": 1}
    sid = source.create(daily)
    for d in source.series[sid]["days"]:
        d["start"], d["end"], d["moved"] = d["start"] + timedelta(days=days), d["end"] + timedelta(days=days), True
    target = Exchange()
    _, status, _ = _restore(target, source.backup(sid))
    assert target.view() == source.view() and status == "COMPLETED" and len(target.requests) < 6 * n


@pytest.mark.parametrize("zone", ["tzone://Microsoft/Utc", "tzone://Microsoft/Other"])
def test_an_all_day_series_in_a_zone_only_outlook_knows_is_sent_as_before(zone):
    times = {"start": {"dateTime": "2026-09-14T00:00:00.0000000", "timeZone": "UTC"}, "end": {"dateTime": "2026-09-15T00:00:00.0000000", "timeZone": "UTC"}}
    raw = {"id": "old", "type": "seriesMaster", "isAllDay": True, "cancelledOccurrences": [], **times,
           "recurrence": {"pattern": {"type": "weekly", "interval": 1, "daysOfWeek": ["monday"]},
                          "range": {"type": "noEnd", "startDate": "2026-09-14", "recurrenceTimeZone": zone}}}
    item = SimpleNamespace(id=uuid.uuid4(), external_id="old", name="Holiday", item_type="CALENDAR_EVENT", snapshot_id=SNAPSHOT,
                           folder_path=None, extra_data={"raw": raw, "event_attachment_ids": []})
    seen = []

    def answer(request):
        seen.append(json.loads(request.content))
        return httpx.Response(201, json={"id": "new"})
    _restore(answer, [item])
    assert {k: seen[0][k] for k in times} == times


def test_a_changed_day_whose_date_the_backup_lacks_is_named():
    source, sid = _changed_series()
    items = source.backup(sid)
    for row in items:
        row.extra_data["raw"].pop("occurrenceId", None)
    _, status, failed = _restore(Exchange(), items)
    assert status == "PARTIAL" and [f["name"] for f in failed] == ["Stand-up", "Review"]
    assert all("the backup does not say which day it was" in f["reason"] for f in failed)


def test_a_series_with_times_is_sent_exactly_as_before():
    """Its start in UTC is right: Microsoft repeats it in the zone of the recurrence, also across daylight saving."""
    source, sid = _changed_series()
    items, target = source.backup(sid), Exchange()
    _restore(target, items)
    created = next(r[2] for r in target.requests if r[0] == "POST")
    raw = items[0].extra_data["raw"]
    assert [created[k] for k in ("start", "end", "recurrence")] == [raw[k] for k in ("start", "end", "recurrence")]


def test_a_single_event_is_sent_exactly_as_before():
    raw = {"id": "one", "type": "singleInstance", "subject": "Once", "originalStartTimeZone": "Pacific Standard Time",
           "originalEndTimeZone": "Pacific Standard Time", **_at("2026-11-02T17:30:00", "2026-11-02T18:00:00", "UTC")}
    item = SimpleNamespace(id=uuid.uuid4(), external_id="one", name="Once", item_type="CALENDAR_EVENT", snapshot_id=SNAPSHOT,
                           folder_path=None, extra_data={"raw": raw, "event_attachment_ids": []})
    seen = []

    def answer(request):
        seen.append((request.method, json.loads(request.content)))
        return httpx.Response(201, json={"id": "new"})
    _, status, _ = _restore(answer, [item])
    [(method, body)] = seen
    assert (method, body["start"], body["end"], status) == ("POST", raw["start"], raw["end"], "COMPLETED")


# ---- a series in a time zone somebody made himself: Microsoft hands it out as tzone://Microsoft/Custom and refuses it back ----

def _custom_zone(first="2026-09-28T17:30:00", last="2026-09-28T18:00:00", zone="Pacific Standard Time", count=10, neighbour="Pacific Standard Time",
                 **more):
    """(the calendar, its backup rows): one series whose zone is lost, and one other series of the calendar in ``neighbour``."""
    source = Exchange()
    sid = source.create(_weekly(first, last, zone, count=count, **more))
    items = source.backup(sid, originalStartTimeZone=CUSTOM, originalEndTimeZone=CUSTOM)
    items[0].extra_data["raw"]["recurrence"] = json.loads(json.dumps(source.series[sid]["body"]["recurrence"]).replace(zone, CUSTOM))
    if neighbour:
        other = Exchange()
        rows = other.backup(other.create(_weekly("2026-09-29T09:00:00", "2026-09-29T09:30:00", neighbour, count=3)))
        for row in rows:
            raw = row.extra_data["raw"]
            row.external_id = raw["id"] = raw["id"].replace("old", "other")
            raw["seriesMasterId"] = "other" if raw["type"] != "seriesMaster" else None
            raw["cancelledOccurrences"] = []
        items += rows
    return source, sid, items


def _of(target, subject_of):
    return [v for v in target.view() if v[0] in {w[0] for w in subject_of.view()}]


def test_a_series_in_a_lost_zone_comes_back_in_the_zone_its_days_fit():
    source, sid, items = _custom_zone()          # 28 September to 30 November: the clock changes on 1 November
    target = Exchange()
    _, status, failed = _restore(target, items)
    assert (status, failed) == ("COMPLETED", []) and _of(target, source) == source.view()
    zones = [r[2]["recurrence"]["range"]["recurrenceTimeZone"] for r in target.requests if r[0] == "POST"]
    assert zones == ["Pacific Standard Time"] * 2 and CUSTOM not in json.dumps([r[2] for r in target.requests])


def test_its_moved_and_cancelled_days_come_back_too_also_after_an_interruption():
    source = Exchange()
    sid = source.create(_weekly("2026-09-28T17:30:00", "2026-09-28T18:00:00", "Pacific Standard Time", count=10))
    days = [d["id"] for d in source.series[sid]["days"]]
    assert source.change(days[1], _at("2026-10-07T08:00:00", "2026-10-07T09:15:00")) is None
    source.series[sid]["days"][1]["moved"] = True
    source(httpx.Request("DELETE", f"https://graph.microsoft.com/v1.0/users/u/events/{days[3]}"))
    _, _, neighbours = _custom_zone()
    items = [*source.backup(sid), *(i for i in neighbours if i.external_id.startswith("other"))]
    items[0].extra_data["raw"]["recurrence"] = json.loads(json.dumps(source.series[sid]["body"]["recurrence"]).replace("Pacific Standard Time", CUSTOM))
    fresh = json.dumps([i.extra_data for i in items])
    target = Exchange()

    class Killed(BaseException):
        pass

    def dies(request):
        if len(target.requests) == 2:
            raise Killed
        return target(request)
    with pytest.raises(Killed):
        _restore(dies, items)
    for item, extra in zip(items, json.loads(fresh)):       # the next run reads its rows again
        item.extra_data = extra
    _, status, failed = _restore(target, items, resumed=True)
    assert (status, failed) == ("COMPLETED", []) and _of(target, source) == source.view()


@pytest.mark.parametrize("case", [
    pytest.param({"first": "2026-09-28T10:00:00", "last": "2026-09-28T10:30:00", "neighbour": "Romance Standard Time"},
                 id="the only zone of the calendar changes its clock a week earlier"),
    pytest.param({"neighbour": None}, id="no zone in the calendar"),
    pytest.param({"count": 3}, id="no clock change between its days"),
])
def test_a_series_whose_zone_nobody_can_tell_is_named(case):
    """Half of the year would be an hour wrong, without a word."""
    source, sid, items = _custom_zone(**case)
    target = Exchange()
    _, status, failed = _restore(target, items)
    assert status in ("PARTIAL", "FAILED") and [f["external_id"] for f in failed] == ["old"] and "400" in failed[0]["reason"]
    assert len(target.series) == (0 if "neighbour" in case and not case["neighbour"] else 1)


def test_a_series_in_a_lost_zone_needs_no_package_the_restore_worker_does_not_ask_for(monkeypatch):
    """tzlocal knows the Windows names, but is there only because APScheduler brings it. Without it the import failed the whole job."""
    for name in ("tzlocal", "tzlocal.windows_tz", "apscheduler", "tzdata"):
        monkeypatch.setitem(sys.modules, name, None)        # its import raises
    source, sid, items = _custom_zone()
    target = Exchange()
    _, status, failed = _restore(target, items)
    assert (status, failed) == ("COMPLETED", []) and _of(target, source) == source.view() and len(target.series) == 2


@pytest.mark.parametrize("error", [ZoneInfoNotFoundError("No time zone found"), PermissionError(13, "Permission denied"), ValueError("not a zone file")],
                         ids=lambda e: type(e).__name__)
def test_a_machine_without_zone_data_names_the_series_and_restores_the_rest(monkeypatch, error):
    def none(name):
        raise error
    monkeypatch.setattr(calendar_restore, "ZoneInfo", none)
    source, sid, items = _custom_zone()
    target = Exchange()
    _, status, failed = _restore(target, items)
    assert status == "PARTIAL" and [f["external_id"] for f in failed] == ["old"] and "400" in failed[0]["reason"]
    assert [s["body"]["recurrence"]["range"]["recurrenceTimeZone"] for s in target.series.values()] == ["Pacific Standard Time"]


def test_the_names_of_the_zones_that_change_their_clock():
    """All of Unicode's list (tzlocal has it, in the test packages), each under its present name: the image of the restore worker
    has no files for old ones such as Europe/Kiev."""
    win_tz = pytest.importorskip("tzlocal.windows_tz").win_tz
    days = [datetime(2015, 1, 1, tzinfo=UTC) + timedelta(days=7 * n) for n in range(1100)]      # until 2036

    def clock(name):
        return [day.astimezone(ZoneInfo(name)).utcoffset() for day in days]
    clocks = {name: clock(iana) for name, iana in win_tz.items()}
    assert {name: clock(iana) for name, iana in calendar_restore._CLOCK_CHANGING_ZONES.items()} == {n: c for n, c in clocks.items() if len(set(c)) > 1}
    present = {line.split("\t")[2].strip() for line in open("/usr/share/zoneinfo/zone.tab") if not line.startswith("#")}
    assert set(calendar_restore._CLOCK_CHANGING_ZONES.values()) <= present


@pytest.mark.parametrize("start", [None, {}, {"dateTime": "2026-10-12T17:30:00.0000000", "timeZone": "Pacific Standard Time"}])
def test_a_day_without_a_usable_time_does_not_stop_the_restore(start):
    source, sid, items = _custom_zone()
    items[3].extra_data["raw"]["start"] = start
    _, status, failed = _restore(Exchange(), items)
    assert status == "PARTIAL" and [f["external_id"] for f in failed] == ["old"]      # the other series is back


def test_a_zone_that_changes_its_clock_on_the_same_day_does_as_well_unless_the_date_differs():
    """09:00 in New York is 06:00 in Los Angeles all year. But 01:00 on Tuesday is still Monday there: every day would move."""
    source, sid, items = _custom_zone("2026-09-29T09:00:00", "2026-09-29T09:30:00", "Eastern Standard Time")
    target = Exchange()
    _, status, failed = _restore(target, items)
    assert (status, failed) == ("COMPLETED", []) and _of(target, source) == source.view()
    source, sid, items = _custom_zone("2026-09-29T01:00:00", "2026-09-29T01:30:00", "Eastern Standard Time")
    target = Exchange()
    _, status, failed = _restore(target, items)
    assert status == "PARTIAL" and [f["external_id"] for f in failed] == ["old"] and len(target.series) == 1


def test_an_all_day_series_in_a_lost_zone_has_no_clock_to_miss():
    source, sid, items = _custom_zone("2026-09-14T00:00:00", "2026-09-15T00:00:00", isAllDay=True, neighbour=None)
    target = Exchange()
    _, status, failed = _restore(target, items)
    assert (status, failed) == ("COMPLETED", []) and target.view() == source.view()
    assert CUSTOM not in json.dumps([r[2] for r in target.requests])

