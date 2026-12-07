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
