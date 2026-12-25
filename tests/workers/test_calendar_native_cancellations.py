"""Native calendar restore replays captured cancellations on the new series."""
import importlib.util
import pathlib
import sys
import uuid
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

_ROOT = pathlib.Path(__file__).resolve().parents[2]
_WORKER = _ROOT / "workers" / "restore-worker"
sys.path.insert(0, str(_WORKER))
_spec = importlib.util.spec_from_file_location("rw_calendar_native_main", _WORKER / "main.py")
rw = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = rw
_spec.loader.exec_module(rw)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["applied", "ambiguous", "provider_error", "legacy"])
async def test_native_restore_replays_exclusions_and_counts_incomplete_series(mode):
    graph = Mock()
    graph.create_calendar_event = AsyncMock(return_value={"id": "new-master"})
    graph.cancel_restored_calendar_occurrence = AsyncMock(
        return_value=mode == "applied",
        side_effect=RuntimeError("provider failure") if mode == "provider_error" else None,
    )
    graph.attach_file_to_event = AsyncMock()
    item = SimpleNamespace(id="saved-event", external_id="saved-master", snapshot_id="saved-point", item_type="CALENDAR_EVENT",
                           extra_data={"raw": {
        "type": "seriesMaster",
        "id": "saved-master",
        "start": {"dateTime": "2026-11-11T00:30:00", "timeZone": "UTC"},
        "recurrence": {"range": {"recurrenceTimeZone": "Pacific Standard Time"}},
        "cancelledOccurrences": ["OID.saved-master.2026-11-12", "OID.saved-master.2026-11-12"],
    }})
    if mode == "legacy":
        item.extra_data["raw"].pop("cancelledOccurrences")
    resource = SimpleNamespace(type="USER_CALENDAR", external_id="calendar-user:calendar",
                               tenant_id="tenant", extra_data={})
    snapshot = SimpleNamespace(resource_id=uuid.uuid4())
    session = Mock(execute=AsyncMock(return_value=Mock()), get=AsyncMock(
        side_effect=[snapshot, resource, SimpleNamespace()],
    ))
    attachment = SimpleNamespace(name="fixture.txt", extra_data={})
    failed = mode in {"ambiguous", "provider_error"}
    session.execute.return_value.scalars.return_value.all.return_value = [attachment] if failed else []
    worker = rw.RestoreWorker.__new__(rw.RestoreWorker)
    worker.worker_id = "calendar-test"
    worker.get_graph_client = AsyncMock(return_value=graph)
    worker._download_blob_content = AsyncMock(return_value=b"fixture")

    result = await worker.restore_in_place(session, [item], {}, {})

    if mode == "legacy":
        graph.cancel_restored_calendar_occurrence.assert_not_awaited()
    else:
        graph.cancel_restored_calendar_occurrence.assert_awaited_once_with(
            "calendar-user", "new-master", date(2026, 11, 12), "Pacific Standard Time"
        )
    assert "cancelledOccurrences" not in graph.create_calendar_event.await_args.args[1]
    assert result["restored_count"] == 1 and result["failed_count"] == int(failed)
    status = rw.decide_restore_terminal_status("IN_PLACE", result).status
    if failed:
        assert status is rw.JobStatus.PARTIAL
        assert "Cancellation replay was incomplete" in result["manual_actions"][0]
        assert graph.attach_file_to_event.await_args.kwargs["event_id"] == "new-master"
    else:
        assert status is rw.JobStatus.COMPLETED


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["one", "exact_oid", "ambiguous", "empty", "contradicted"])
async def test_graph_replay_deletes_only_an_exact_unambiguous_destination_instance(mode):
    # An occurrence late on Nov 12 Pacific is already Nov 13 in UTC.
    matching = {
        "id": "new/cancel+me",
        "seriesMasterId": "new/master",
        "type": "occurrence",
        "start": {"dateTime": "2026-11-12T22:10:00.0000000", "timeZone": "Pacific Standard Time"},
    }
    neighbor = {**matching, "id": "neighbor", "start": {
        "dateTime": "2026-11-13T22:10:00.0000000", "timeZone": "Pacific Standard Time",
    }}
    other_series = {**matching, "id": "belongs-to-source", "seriesMasterId": "source"}
    wrong_zone = {**matching, "id": "projected-utc", "start": {
        "dateTime": "2026-11-12T22:10:00", "timeZone": "UTC",
    }}
    wrong_oid = {**matching, "id": "different-occurrence", "occurrenceId": "OID.new/master.2026-11-13"}
    candidates = {
        "one": [matching],
        "exact_oid": [{**wrong_zone, "id": matching["id"], "occurrenceId": "OID.new/master.2026-11-12"}],
        "ambiguous": [matching, {**matching, "id": "also-matches"}],
        "empty": [],
        "contradicted": [wrong_oid],
    }[mode]
    graph = Mock(GRAPH_URL="https://graph.microsoft.com/v1.0", _delete=AsyncMock())

    async def pages(url, params, headers):
        assert url.endswith("/users/calendar-user/events/new%2Fmaster/instances")
        assert headers == {"Prefer": 'outlook.timezone="Pacific Standard Time"'}
        assert params["$select"] == "id,type,seriesMasterId,occurrenceId,start"
        query_start = rw.datetime.fromisoformat(params["startDateTime"])
        query_end = rw.datetime.fromisoformat(params["endDateTime"])
        assert query_start.tzinfo is not None and query_end.tzinfo is not None
        assert 0 < (query_end - query_start).total_seconds() <= 52 * 3600
        yield {"value": [neighbor, other_series, wrong_zone], "@odata.nextLink": "next"}
        yield {"value": candidates}

    graph._iter_pages = pages
    result = await rw.GraphClient.cancel_restored_calendar_occurrence(
        graph, "calendar-user", "new/master", date(2026, 11, 12), "Pacific Standard Time"
    )
    assert result is (mode in {"one", "exact_oid"})
    if result:
        graph._delete.assert_awaited_once_with(
            "https://graph.microsoft.com/v1.0/users/calendar-user/events/new%2Fcancel%2Bme"
        )
    else:
        graph._delete.assert_not_awaited()


@pytest.mark.parametrize("mode", ["interrupted", "complete", "wrong_master", "unknown", "refused", "unavailable"])
async def test_resumed_series_reconciles_only_missing_cancellations(mode, monkeypatch):
    monkeypatch.setattr(rw, "job_resumed", lambda: True)
    item = SimpleNamespace(id=uuid.uuid4(), external_id="source", snapshot_id=uuid.uuid4(),
                           item_type="CALENDAR_EVENT", extra_data={"raw": {
        "id": "source", "type": "seriesMaster", "originalStartTimeZone": "UTC",
        "cancelledOccurrences": ["OID.source.2026-11-12", "OID.source.2026-11-15"],
    }})
    destination = "new/series"
    current = {"id": destination, "type": "seriesMaster",
               "cancelledOccurrences": ["OID.new/series.2026-11-12"]}
    if mode == "complete":
        current["cancelledOccurrences"].append("OID.new/series.2026-11-15")
    if mode == "wrong_master":
        current["id"] = "other"
        current["cancelledOccurrences"] = []
    if mode == "unknown":
        del current["cancelledOccurrences"]
    graph = rw.GraphClient.__new__(rw.GraphClient)
    graph._get = AsyncMock(return_value=current)
    if mode == "unavailable":
        graph._get.side_effect = RuntimeError("series unavailable")
    graph.list_restore_key_ids = AsyncMock(return_value={rw.restore_key(item.id): destination})
    graph.create_calendar_event = AsyncMock()
    graph.cancel_restored_calendar_occurrence = AsyncMock(return_value=mode != "refused")
    resource = SimpleNamespace(type="USER_CALENDAR", external_id="user:calendar",
                               tenant_id="tenant", extra_data={})
    session = Mock(get=AsyncMock(side_effect=[SimpleNamespace(resource_id=uuid.uuid4()), resource, Mock()]))
    worker = rw.RestoreWorker.__new__(rw.RestoreWorker)
    worker.worker_id = "resume"
    worker.get_graph_client = AsyncMock(return_value=graph)
    worker._replay_event_attachments = AsyncMock(return_value=0)

    result = await worker.restore_in_place(session, [item], {}, {})
    graph.create_calendar_event.assert_not_awaited()
    graph._get.assert_awaited_once_with(f"{graph.GRAPH_URL}/users/user/events/new%2Fseries",
                                        params={"$select": "id,type,cancelledOccurrences"})
    if mode in ("interrupted", "refused"):
        graph.cancel_restored_calendar_occurrence.assert_awaited_once_with(
            "user", destination, date(2026, 11, 15), "UTC")
    else:
        graph.cancel_restored_calendar_occurrence.assert_not_awaited()
    worker._replay_event_attachments.assert_awaited_once_with(
        session, graph, "user", item, destination, check_existing=True)
    failed = mode not in ("interrupted", "complete")
    assert (result["restored_count"], result["failed_count"]) == (1, int(failed))
    assert bool(result["manual_actions"]) == failed
