"""Recurring meetings in the PST export ([MS-OXOCAL]).

A Graph series master must land as ONE recurring appointment: PidLidAppointmentRecur
(AppointmentRecurrencePattern) carrying the pattern, deleted (cancelled) and modified
instance dates, and one hidden exception attachment (embedded message) per moved
occurrence. Built with vendor/pstwriter's pst_convert, read back with libpff (pypff);
the recurrence blob is decoded here per [MS-OXOCAL] 2.2.1.44.

pypff does not expose the Name-to-ID map, so named properties are read by the local
ids the writer registers (messaging.hpp kLid*, append-only).
"""
from __future__ import annotations

import base64
import hashlib
import struct
from datetime import datetime, timedelta, timezone

import pytest

from tests.workers.test_pstwriter_scale import _convert, _prop, _read, _text, _walk, pst_convert  # noqa: F401

LID_START_WHOLE = 0x8000
LID_APPT_RECUR = 0x800E
LID_RECURRING = 0x800F
LID_RECURRENCE_TYPE = 0x8010
LID_CLIP_START = 0x8011
LID_CLIP_END = 0x8012
LID_TZ_STRUCT = 0x8013
LID_TZDEF_RECUR = 0x8015
LID_EXCEPTION_REPLACE_TIME = 0x8018

_EPOCH = datetime(1601, 1, 1)


def _mins(y, mo, d, h=0, mi=0) -> int:
    """Minutes since 1601-01-01 (the recurrence blob's local-time unit)."""
    return int((datetime(y, mo, d, h, mi) - _EPOCH).total_seconds() // 60)


def _ft(dt: datetime) -> int:
    return int((dt.replace(tzinfo=None) - _EPOCH).total_seconds()) * 10_000_000


def _u(fmt, buf, off):
    v = struct.unpack_from("<" + fmt, buf, off)
    return (v if len(v) > 1 else v[0]), off + struct.calcsize("<" + fmt)


def decode_recur(b: bytes) -> dict:
    """[MS-OXOCAL] 2.2.1.44.5 AppointmentRecurrencePattern (with its RecurrencePattern)."""
    r, o = {}, 0
    (r["reader"], r["writer"], r["freq"], r["ptype"], r["cal"]), o = _u("5H", b, o)
    (r["first_dt"], r["period"], r["sliding"]), o = _u("3I", b, o)
    if r["ptype"] == 1:
        r["days"], o = _u("I", b, o)
    elif r["ptype"] in (2, 4):
        r["day_of_month"], o = _u("I", b, o)
    elif r["ptype"] == 3:
        (r["days"], r["nth"]), o = _u("2I", b, o)
    (r["end_type"], r["count"], r["first_dow"], n), o = _u("4I", b, o)
    r["deleted"] = list(struct.unpack_from(f"<{n}I", b, o)); o += 4 * n
    n, o = _u("I", b, o)
    r["modified"] = list(struct.unpack_from(f"<{n}I", b, o)); o += 4 * n
    (r["start_date"], r["end_date"]), o = _u("2I", b, o)
    (r["reader2"], r["writer2"], r["start_off"], r["end_off"]), o = _u("4I", b, o)
    n, o = _u("H", b, o)
    excs = []
    for _ in range(n):
        e = {}
        (e["start"], e["end"], e["orig"]), o = _u("3I", b, o)
        e["flags"], o = _u("H", b, o)
        if e["flags"] & 0x0001:
            (l1, l2), o = _u("2H", b, o)
            assert l1 == l2 + 1
            e["subject"] = b[o:o + l2].decode("latin-1"); o += l2
        for bit in (0x0002, 0x0004, 0x0008):
            if e["flags"] & bit:
                _, o = _u("I", b, o)
        if e["flags"] & 0x0010:
            (l1, l2), o = _u("2H", b, o)
            assert l1 == l2 + 1
            e["location"] = b[o:o + l2].decode("latin-1"); o += l2
        for bit in (0x0020, 0x0040, 0x0080, 0x0100):
            if e["flags"] & bit:
                _, o = _u("I", b, o)
        excs.append(e)
    r["exceptions"] = excs
    rsv, o = _u("I", b, o)
    o += rsv
    if r["writer2"] >= 0x3009:
        for e in excs:
            hl, o = _u("I", b, o)
            o += hl
            rsv, o = _u("I", b, o)
            o += rsv
            if e["flags"] & 0x0011:
                (s, en, orig), o = _u("3I", b, o)
                assert (s, en, orig) == (e["start"], e["end"], e["orig"])
                if e["flags"] & 0x0001:
                    n, o = _u("H", b, o)
                    e["wsubject"] = b[o:o + 2 * n].decode("utf-16-le"); o += 2 * n
                if e["flags"] & 0x0010:
                    n, o = _u("H", b, o)
                    e["wlocation"] = b[o:o + 2 * n].decode("utf-16-le"); o += 2 * n
                rsv, o = _u("I", b, o)
                o += rsv
    rsv, o = _u("I", b, o)
    o += rsv
    assert o == len(b), f"trailing bytes: {len(b) - o}"
    return r


def _pc_props(hn: bytes) -> dict:
    """Properties of a single-block heap-on-node property context ([MS-PST] 2.3.1-2.3.3).

    pypff hands back an embedded message (afEmbeddedMessage) only as its raw node
    data (attachment.read_buffer), so the exception message is read here."""
    ib_hnpm, sig, client, root = struct.unpack_from("<HBBI", hn, 0)
    assert (sig, client) == (0xEC, 0xBC)
    c_alloc = struct.unpack_from("<H", hn, ib_hnpm)[0]
    offs = struct.unpack_from(f"<{c_alloc + 1}H", hn, ib_hnpm + 4)

    def alloc(hid):
        i = (hid >> 5) & 0x7FF
        return hn[offs[i - 1]:offs[i]]

    btype, cb_key, cb_ent, levels, hid_root = struct.unpack_from("<BBBBI", alloc(root), 0)
    assert (btype, cb_key, cb_ent, levels) == (0xB5, 2, 6, 0)
    recs = alloc(hid_root)
    out = {}
    for o in range(0, len(recs), 8):
        pid, ptype, val = struct.unpack_from("<HHI", recs, o)
        fixed = {0x0B: 1, 0x02: 2, 0x03: 4}.get(ptype)
        out[pid] = struct.pack("<I", val)[:fixed] if fixed else (alloc(val) if val & 0x1F == 0 else None)
    return out


def _i32(item, tag):
    raw = _prop(item, tag)
    return None if raw is None else struct.unpack("<i", raw[:4])[0]


def _u64(item, tag):
    raw = _prop(item, tag)
    return None if raw is None else struct.unpack("<Q", raw[:8])[0]


def _one_appointment(pst):
    f = _read(pst)
    items = [m for _, m in _walk(f.get_root_folder())]
    return f, items


def _dt(s, tz):
    return {"dateTime": s + ".0000000", "timeZone": tz}


PT = "Pacific Standard Time"
WEEKLY = {
    "id": "M1", "type": "seriesMaster", "subject": "Weekly sync", "iCalUId": "uid-weekly",
    "start": _dt("2024-03-04T09:00:00", PT), "end": _dt("2024-03-04T10:00:00", PT),
    "location": {"displayName": "Room 1"},
    "recurrence": {
        "pattern": {"type": "weekly", "interval": 1, "daysOfWeek": ["monday"], "firstDayOfWeek": "sunday",
                    "index": "first", "month": 0, "dayOfMonth": 0},
        "range": {"type": "numbered", "startDate": "2024-03-04", "endDate": "0001-01-01",
                  "numberOfOccurrences": 10, "recurrenceTimeZone": PT},
    },
    # Mar 11 moved to Tue Mar 12 10:00, Mar 18 cancelled (absent); DST starts Mar 10.
    "_exceptions": [{
        "id": "X1", "type": "exception", "seriesMasterId": "M1", "subject": "Weekly sync (moved)",
        "originalStart": "2024-03-11T16:00:00Z",
        "start": _dt("2024-03-12T10:00:00", PT), "end": _dt("2024-03-12T11:00:00", PT),
        "location": {"displayName": "Room 2"}, "body": {"contentType": "text", "content": "moved"},
    }],
    # originalStart strings, or the start itself (local + zone) when a capture lacks it
    "_occurrences": ["2024-03-04T17:00:00Z", _dt("2024-03-25T09:00:00", PT)] + [
        f"{d}T16:00:00Z" for d in ("2024-04-01", "2024-04-08", "2024-04-15",
                                   "2024-04-22", "2024-04-29", "2024-05-06")],
}


def test_weekly_series_with_moved_and_cancelled_occurrence(pst_convert, tmp_path):
    pst = tmp_path / "weekly.pst"
    _convert(pst_convert, [WEEKLY], pst, kind="calendar")
    f, items = _one_appointment(pst)
    try:
        assert [m.subject for m in items] == ["Weekly sync"]  # occurrences are not separate items
        m = items[0]
        assert _prop(m, LID_RECURRING) == b"\x01"
        assert _i32(m, LID_RECURRENCE_TYPE) == 2
        # 09:00 PST on Mar 4 = 17:00 UTC (local time converted, not taken as UTC)
        assert _u64(m, LID_START_WHOLE) == _ft(datetime(2024, 3, 4, 17))
        r = decode_recur(_prop(m, LID_APPT_RECUR))
        assert (r["freq"], r["ptype"], r["period"], r["days"]) == (0x200B, 1, 1, 0x02)
        assert (r["end_type"], r["count"], r["first_dow"]) == (0x2022, 10, 0)
        assert r["start_date"] == _mins(2024, 3, 4) and r["end_date"] == _mins(2024, 5, 6)
        assert (r["start_off"], r["end_off"]) == (540, 600)
        assert r["deleted"] == [_mins(2024, 3, 11), _mins(2024, 3, 18)]
        assert r["modified"] == [_mins(2024, 3, 12)]
        # FirstDateTime: start of the first week (Sunday Mar 3) modulo one week
        assert r["first_dt"] == _mins(2024, 3, 3) % 10080
        [e] = r["exceptions"]
        assert (e["start"], e["end"], e["orig"]) == (_mins(2024, 3, 12, 10), _mins(2024, 3, 12, 11),
                                                     _mins(2024, 3, 11, 9))
        assert e["subject"] == e["wsubject"] == "Weekly sync (moved)"
        assert e["location"] == e["wlocation"] == "Room 2"
        assert e["flags"] & 0x0200  # exceptional body
        # Time zone: PST bias 480, DST 2nd Sunday March -> 1st Sunday November
        tz = _prop(m, LID_TZ_STRUCT)
        bias, std_bias, dst_bias = struct.unpack_from("<3i", tz, 0)
        std_date = struct.unpack_from("<8H", tz, 14)
        dst_date = struct.unpack_from("<8H", tz, 32)
        assert (bias, std_bias, dst_bias) == (480, 0, -60)
        assert std_date[1:5] == (11, 0, 1, 2) and dst_date[1:5] == (3, 0, 2, 2)
        tzdef = _prop(m, LID_TZDEF_RECUR)
        n = struct.unpack_from("<H", tzdef, 6)[0]
        assert tzdef[8:8 + 2 * n].decode("utf-16-le") == PT
        assert _u64(m, LID_CLIP_START) == _ft(datetime(2024, 3, 4, 8))  # local midnight in UTC
        # One hidden exception attachment carrying the moved occurrence
        assert m.number_of_attachments == 1
        a = m.get_attachment(0)
        assert _i32(a, 0x3705) == 5            # afEmbeddedMessage
        assert _i32(a, 0x7FFD) & 0x2           # afException
        assert _prop(a, 0x7FFE) == b"\x01"     # hidden
        assert _u64(a, 0x7FF9) == _ft(datetime(2024, 3, 11, 16))
        obj = _prop(a, 0x3701)                 # PtypObject: {subnode NID, size}
        assert len(obj) == 8 and struct.unpack("<I", obj[4:])[0] == a.size
        emb = _pc_props(a.read_buffer(a.size))  # libpff resolves the subnode
        text = lambda pid: emb[pid].decode("utf-16-le")  # noqa: E731
        assert text(0x0037) == "Weekly sync (moved)"
        assert text(0x001A).startswith("IPM.OLE.CLASS.{00061055")
        assert text(0x8002) == "Room 2"        # PidLidLocation
        assert text(0x1000) == "moved"
        assert struct.unpack("<Q", emb[LID_EXCEPTION_REPLACE_TIME])[0] == _ft(datetime(2024, 3, 11, 16))
        assert struct.unpack("<Q", emb[LID_START_WHOLE])[0] == _ft(datetime(2024, 3, 12, 17))
    finally:
        f.close()


def test_daily_series_without_end(pst_convert, tmp_path):
    ev = {"id": "D1", "type": "seriesMaster", "subject": "Every other day",
          "start": _dt("2024-01-01T08:00:00", "UTC"), "end": _dt("2024-01-01T08:30:00", "UTC"),
          "recurrence": {"pattern": {"type": "daily", "interval": 2, "firstDayOfWeek": "sunday"},
                         "range": {"type": "noEnd", "startDate": "2024-01-01", "recurrenceTimeZone": "UTC"}}}
    pst = tmp_path / "daily.pst"
    _convert(pst_convert, [ev], pst, kind="calendar")
    f, [m] = _one_appointment(pst)
    try:
        r = decode_recur(_prop(m, LID_APPT_RECUR))
        assert (r["freq"], r["ptype"], r["period"]) == (0x200A, 0, 2880)
        assert r["first_dt"] == _mins(2024, 1, 1) % 2880
        assert (r["end_type"], r["count"], r["end_date"]) == (0x2023, 10, 0x5AE980DF)
        assert (r["deleted"], r["modified"], r["exceptions"]) == ([], [], [])
        assert _i32(m, LID_RECURRENCE_TYPE) == 1
        assert _u64(m, LID_CLIP_END) == _ft(datetime(4500, 8, 31, 23, 59))
        assert m.number_of_attachments == 0
    finally:
        f.close()


def test_relative_monthly_series(pst_convert, tmp_path):
    ev = {"id": "R1", "type": "seriesMaster", "subject": "Second Tuesday",
          "start": _dt("2024-01-09T14:00:00", "W. Europe Standard Time"),
          "end": _dt("2024-01-09T15:00:00", "W. Europe Standard Time"),
          "recurrence": {"pattern": {"type": "relativeMonthly", "interval": 1, "daysOfWeek": ["tuesday"],
                                     "index": "second", "firstDayOfWeek": "sunday"},
                         "range": {"type": "endDate", "startDate": "2024-01-09", "endDate": "2024-12-31"}}}
    pst = tmp_path / "monthly.pst"
    _convert(pst_convert, [ev], pst, kind="calendar")
    f, [m] = _one_appointment(pst)
    try:
        r = decode_recur(_prop(m, LID_APPT_RECUR))
        assert (r["freq"], r["ptype"], r["period"], r["days"], r["nth"]) == (0x200C, 3, 1, 0x04, 2)
        assert r["first_dt"] == 0  # (months since Jan 1601) % 1 -> 0 months
        assert (r["end_type"], r["count"]) == (0x2021, 12)
        assert r["start_date"] == _mins(2024, 1, 9) and r["end_date"] == _mins(2024, 12, 10)
        assert (r["start_off"], r["end_off"]) == (840, 900)
        assert _u64(m, LID_START_WHOLE) == _ft(datetime(2024, 1, 9, 13))  # CET = UTC+1
        assert _i32(m, LID_RECURRENCE_TYPE) == 3
    finally:
        f.close()


def test_absolute_yearly_first_datetime(pst_convert, tmp_path):
    ev = {"id": "Y1", "type": "seriesMaster", "subject": "Anniversary",
          "start": _dt("2024-05-15T12:00:00", "UTC"), "end": _dt("2024-05-15T13:00:00", "UTC"),
          "recurrence": {"pattern": {"type": "absoluteYearly", "interval": 1, "month": 5, "dayOfMonth": 15},
                         "range": {"type": "numbered", "startDate": "2024-05-15", "numberOfOccurrences": 3}}}
    pst = tmp_path / "yearly.pst"
    _convert(pst_convert, [ev], pst, kind="calendar")
    f, [m] = _one_appointment(pst)
    try:
        r = decode_recur(_prop(m, LID_APPT_RECUR))
        assert (r["freq"], r["ptype"], r["period"], r["day_of_month"]) == (0x200D, 2, 12, 15)
        # minutes from 1601-01-01 to 1601-05-01: ((2024-1601)*12 + 4) % 12 = 4 months
        assert r["first_dt"] == _mins(1601, 5, 1)
        assert r["end_date"] == _mins(2026, 5, 15)
    finally:
        f.close()


def test_exception_without_original_start_and_hand_picked_subset(pst_convert, tmp_path):
    # No originalStart (older capture): the moved occurrence claims the nearest
    # pattern date nothing else holds (Mar 11); Mar 18 still reads as cancelled.
    stub = {k: v for k, v in WEEKLY["_exceptions"][0].items() if k != "originalStart"}
    full = {**WEEKLY, "id": "M2", "_exceptions": [stub]}
    # Hand-picked subset (2 of 10 occurrences): gaps are not cancellations.
    picked = {**WEEKLY, "id": "M3", "subject": "Picked", "_exceptions": [],
              "_occurrences": ["2024-03-04T17:00:00Z", "2024-05-06T16:00:00Z"]}
    pst = tmp_path / "fallback.pst"
    _convert(pst_convert, [full, picked], pst, kind="calendar")
    f, items = _one_appointment(pst)
    try:
        by = {m.subject: decode_recur(_prop(m, LID_APPT_RECUR)) for m in items}
        r = by["Weekly sync"]
        assert r["deleted"] == [_mins(2024, 3, 11), _mins(2024, 3, 18)]
        assert r["exceptions"][0]["orig"] == _mins(2024, 3, 11, 9)
        assert by["Picked"]["deleted"] == [] and by["Picked"]["count"] == 10
    finally:
        f.close()
