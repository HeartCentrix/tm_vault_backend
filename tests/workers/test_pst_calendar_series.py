"""PST export maps a backed-up recurring series onto its master.

Backup stores a series as the seriesMaster row (Graph ``recurrence``) plus one row
per occurrence / exception from calendarView (``seriesMasterId`` set). The writer
gets ONE master per series: modified occurrences ride along as ``_exceptions``,
plain occurrences only as their original starts (``_occurrences``, which lets the
writer find cancelled dates); neither is emitted as its own appointment."""
from __future__ import annotations

import asyncio
import pathlib
import sys
from types import SimpleNamespace

_WORKER_DIR = pathlib.Path(__file__).resolve().parents[2] / "workers" / "restore-worker"
if str(_WORKER_DIR) not in sys.path:
    sys.path.insert(0, str(_WORKER_DIR))

from pst_writers.calendar import CalendarPstWriter  # noqa: E402


def _item(raw, folder="Calendar/Calendar"):
    return SimpleNamespace(external_id=raw["id"], extra_data={"raw": raw}, folder_path=folder,
                           content_size=2000, blob_path=None)


def _dt(s, tz="Pacific Standard Time"):
    return {"dateTime": s + ".0000000", "timeZone": tz}


MASTER = {"id": "M1", "type": "seriesMaster", "subject": "Weekly sync",
          "start": _dt("2024-03-04T09:00:00"), "end": _dt("2024-03-04T10:00:00"),
          "recurrence": {"pattern": {"type": "weekly", "interval": 1, "daysOfWeek": ["monday"]},
                         "range": {"type": "numbered", "startDate": "2024-03-04", "numberOfOccurrences": 4}}}


def _run(items, monkeypatch, tmp_path):
    seen = []

    async def fake_convert(kind, chunk, path, workdir=None, timeout_s=None):
        seen.append((kind, list(chunk)))
        path.write_bytes(b"pst")
        return len(chunk)

    import shared.pstwriter_cli as cli
    monkeypatch.setattr(cli, "convert_to_pst", fake_convert)
    group = SimpleNamespace(items=items, key=("u", "CALENDAR_EVENT"), pst_filename="cal.pst")
    result = asyncio.run(CalendarPstWriter().write(group, tmp_path))
    return result, seen


def test_series_children_fold_into_their_master(monkeypatch, tmp_path):
    occ = [
        {"id": "O1", "type": "occurrence", "seriesMasterId": "M1", "subject": "Weekly sync",
         "originalStart": "2024-03-04T17:00:00Z", "start": _dt("2024-03-04T09:00:00"), "end": _dt("2024-03-04T10:00:00")},
        # no originalStart (older capture): its start stands in
        {"id": "O4", "type": "occurrence", "seriesMasterId": "M1", "subject": "Weekly sync",
         "start": _dt("2024-03-25T09:00:00"), "end": _dt("2024-03-25T10:00:00")},
    ]
    exc = {"id": "X2", "type": "exception", "seriesMasterId": "M1", "subject": "Moved",
           "originalStart": "2024-03-11T16:00:00Z", "start": _dt("2024-03-12T10:00:00"), "end": _dt("2024-03-12T11:00:00")}
    single = {"id": "S1", "type": "singleInstance", "subject": "Lunch",
              "start": _dt("2024-03-05T12:00:00"), "end": _dt("2024-03-05T13:00:00")}
    orphan = {"id": "Z1", "type": "occurrence", "seriesMasterId": "GONE", "subject": "Orphan",
              "start": _dt("2024-03-05T12:00:00"), "end": _dt("2024-03-05T13:00:00")}
    # children may arrive before their master
    items = [_item(r) for r in (occ[0], exc, MASTER, single, occ[1], orphan)]
    result, seen = _run(items, monkeypatch, tmp_path)

    [(kind, chunk)] = seen
    assert kind == "calendar"
    by_id = {e["id"]: e for e in chunk}
    assert set(by_id) == {"M1", "S1"}
    master = by_id["M1"]
    assert [x["id"] for x in master["_exceptions"]] == ["X2"]
    assert master["_occurrences"] == ["2024-03-04T17:00:00Z", _dt("2024-03-25T09:00:00")]
    assert master["_folderPath"] == "Calendar/Calendar"
    assert "_exceptions" not in by_id["S1"]
    assert (result.item_count, result.skipped_count, result.failed_count) == (2, 4, 0)
    assert "_exceptions" not in MASTER  # the stored row is not mutated
