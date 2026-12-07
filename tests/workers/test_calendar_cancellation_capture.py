import ast
import os
from pathlib import Path
from types import SimpleNamespace

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")


async def test_calendar_capture_reads_exact_master_cancellations_with_a_bounded_batch():
    path = Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py"
    source = ast.parse(path.read_text())
    names = {"_capture_calendar_cancellations", "_drop_unchanged_calendar_rows", "mailbox_batch_concurrency"}
    scope = {"os": os, "Optional": __import__("typing").Optional}
    nodes = [node for node in source.body if getattr(node, "name", None) in names]
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "<calendar capture>", "exec"), scope)

    def event(eid, event_type="seriesMaster", calendar="default", **raw):
        return ("CALENDAR_EVENT", eid, eid,
                {"raw": {"type": event_type, "id": eid, "changeKey": "v1", **raw}, "calendarId": calendar})

    class Graph:
        async def batch(self, requests):
            urls = {request.url for request in requests}
            assert urls == {
                "/users/user/events/master%2Fone?$select=changeKey,cancelledOccurrences",
                "/users/user/calendars/shared%2Fcalendar/events/quiet?$select=changeKey,cancelledOccurrences",
                "/users/user/events/unknown?$select=changeKey,cancelledOccurrences",
                "/users/user/events/moved?$select=changeKey,cancelledOccurrences",
            }
            responses = {
                "master%2Fone": {"changeKey": "v1", "cancelledOccurrences": ["OID.master/one.2026-11-12"]},
                "quiet": {"changeKey": "v1", "cancelledOccurrences": []},
                "unknown": {"changeKey": "v1", "cancelledOccurrences": None},
                "moved": {"changeKey": "v2", "cancelledOccurrences": []},
            }
            return {request.id: SimpleNamespace(
                status=200, body=responses[request.url.split("/")[-1].split("?")[0]],
            ) for request in requests}

    rows = [event("master/one"), event("quiet", calendar="shared/calendar"),
            event("unknown"), event("moved"), event("prior"),
            event("already", cancelledOccurrences=[]), event("single", "singleInstance"),
            event("child", "occurrence"), event("deleted", **{"@removed": {}})]
    changed = scope["_drop_unchanged_calendar_rows"](rows, {"prior": "v1"})
    await scope["_capture_calendar_cancellations"](Graph(), "user", changed)
    assert [row[2] for row in changed if "cancelledOccurrences" in row[3]["raw"]] == [
        "master/one", "quiet", "already",
    ]
    assert changed[0][3]["raw"]["cancelledOccurrences"] == ["OID.master/one.2026-11-12"]
    assert changed[1][3]["raw"]["cancelledOccurrences"] == []
