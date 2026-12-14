"""Cancellation lookups all hit one mailbox: Exchange runs at most 4 per (app, mailbox) and 429s the rest,
so the $batch is cut to MAIL_BATCH_PER_MAILBOX sub-requests. A failed lookup leaves the master without
cancelledOccurrences, so the next sweep looks it up again."""
import asyncio
import importlib.util
import os
import pathlib
import sys
from types import SimpleNamespace

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_REPO = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPO))
_spec = importlib.util.spec_from_file_location("bw_cal_cap", _REPO / "workers" / "backup-worker" / "main.py")
_bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_cal_cap"] = _bw
_spec.loader.exec_module(_bw)


def _masters(n):
    return [("CALENDAR_EVENT", f"m{i}", f"m{i}", {"raw": {"type": "seriesMaster", "id": f"m{i}", "changeKey": "v1"},
                                                    "calendarId": "default"}) for i in range(n)]


class _Graph:
    def __init__(self, status=200):
        self.sizes, self.status = [], status

    async def batch(self, requests):
        self.sizes.append(len(requests))
        return {r.id: SimpleNamespace(status=self.status, body={"changeKey": "v1", "cancelledOccurrences": []})
                for r in requests}


def test_cancellation_lookups_respect_the_per_mailbox_batch_cap(monkeypatch):
    monkeypatch.delenv("MAIL_BATCH_PER_MAILBOX", raising=False)
    rows, graph = _masters(9), _Graph()
    asyncio.run(_bw._capture_calendar_cancellations(graph, "user", rows))
    assert graph.sizes == [4, 4, 1]
    assert all(r[3]["raw"]["cancelledOccurrences"] == [] for r in rows)
    monkeypatch.setenv("MAIL_BATCH_PER_MAILBOX", "2")
    graph = _Graph()
    asyncio.run(_bw._capture_calendar_cancellations(graph, "user", _masters(5)))
    assert graph.sizes == [2, 2, 1]


def test_a_failed_lookup_leaves_the_master_without_cancellations():
    rows = _masters(3)
    asyncio.run(_bw._capture_calendar_cancellations(_Graph(status=429), "user", rows))
    assert not any("cancelledOccurrences" in r[3]["raw"] for r in rows)


def _cal_masters(spec):
    return [("CALENDAR_EVENT", mid, mid, {"raw": {"type": "seriesMaster", "id": mid, "changeKey": "v1"},
                                          "calendarId": cal}) for mid, cal in spec]


class _MixedGraph:
    """m-404's master is gone (not a gap); every other lookup answers its calendar's status."""
    def __init__(self, status_of):
        self.status_of = status_of

    async def batch(self, requests):
        out = {}
        for r in requests:
            status = 404 if "m-404" in r.url else self.status_of
            out[r.id] = SimpleNamespace(status=status, body={"changeKey": "v1", "cancelledOccurrences": ["x"]})
        return out


def test_throttled_lookups_name_their_calendars_for_a_re_read():
    """The run that stored a master without its cancellations must re-list that calendar next run
    (its sweep/refresh stamp is dropped), not a week later at the next sweep."""
    rows = _cal_masters([("m1", "cal-a"), ("m2", "cal-b"), ("m-404", "cal-c")])
    assert asyncio.run(_bw._capture_calendar_cancellations(_MixedGraph(429), "user", rows)) == {"cal-a", "cal-b"}
    rows = _cal_masters([("m1", "cal-a"), ("m-404", "cal-c")])
    assert asyncio.run(_bw._capture_calendar_cancellations(_MixedGraph(200), "user", rows)) == set()
    assert rows[0][3]["raw"]["cancelledOccurrences"] == ["x"]


def test_a_batch_that_raised_a_throttle_names_every_calendar_left():
    import httpx

    class Raising:
        async def batch(self, requests):
            req = httpx.Request("POST", "https://graph.microsoft.com/v1.0/$batch")
            raise httpx.HTTPStatusError("429", request=req, response=httpx.Response(429, request=req))
    rows = _cal_masters([("m1", "cal-a"), ("m2", "cal-b")])
    assert asyncio.run(_bw._capture_calendar_cancellations(Raising(), "user", rows)) == {"cal-a", "cal-b"}


def test_forgetting_a_calendar_refresh_drops_only_its_stamps():
    extra = {"calendar_events_swept_at": {"cal-a": "t1", "cal-b": "t2"},
             "calendar_subcalendar_fetched_at": {"cal-a": "t3"}, "other": 1}
    assert _bw._forget_calendar_refresh(extra, {"cal-a"}) == {
        "calendar_events_swept_at": {"cal-b": "t2"}, "calendar_subcalendar_fetched_at": {}, "other": 1}
    assert extra["calendar_events_swept_at"] == {"cal-a": "t1", "cal-b": "t2"}   # not mutated


def test_calendar_handler_settles_partial_and_forgets_the_refresh_of_throttled_calendars():
    src = (_REPO / "workers" / "backup-worker" / "main.py").read_text()
    call = src.index("= await _capture_calendar_cancellations(graph_client, user_id, out_rows)")
    stage = src.index("await _stage_calendar_state(", call)
    assert "_stamp_snapshot_degraded(" in src[call:stage]
    assert "retry_calendars = set(_cal_retry)" in src[call:stage]
    assert "retry_calendars=retry_calendars" in src[stage:src.index("# ── Inherit subjects", stage)]
    assert "_forget_calendar_refresh(resource.extra_data, retry_calendars)" in src
