"""First real-tenant backup (2026-12-06, team "TMV Migration Team"): channel replies were never
backed up. The reply fetch only targeted roots with ``replyCount > 0``, a property Graph's
chatMessage does not have, so "TMV Big Thread" kept its 870 roots and none of its 3,130 replies."""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys
from types import SimpleNamespace

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
_MAIN = _REPO_ROOT / "workers" / "backup-worker" / "main.py"
_spec = importlib.util.spec_from_file_location("bw_channel_replies", _MAIN)
_bw = importlib.util.module_from_spec(_spec)
sys.modules["bw_channel_replies"] = _bw
try:
    _spec.loader.exec_module(_bw)
except Exception as exc:  # pragma: no cover
    pytest.skip(f"backup-worker module failed to import: {exc}", allow_module_level=True)


class _Graph:
    """Roots exactly as /messages/delta returns them: no replyCount."""

    def __init__(self):
        self.batched, self.serial, self.pages = [], [], []

    async def batch(self, requests):
        self.batched += [r.url for r in requests]
        return {
            "A": SimpleNamespace(status=200, body={"value": [{"id": "a1"}], "@odata.nextLink": "https://graph/next-A"}),
            "B": SimpleNamespace(status=429, body={}),
            "C": SimpleNamespace(status=200, body={"value": []}),
        }

    async def get_channel_messages_replies(self, team_id, channel_id, message_id):
        self.serial.append(message_id)
        return {"value": [{"id": "b1"}]}

    async def _get(self, url, params=None):
        self.pages.append(url)
        return {"value": [{"id": "a2"}]}


def test_every_root_gets_its_replies_across_pages_and_throttled_sub_responses():
    graph = _Graph()
    roots = [{"id": "A"}, {"id": "B"}, {"id": "C"}]
    replies = asyncio.run(_bw.fetch_channel_replies(graph, "team", "chan", roots))
    assert graph.batched == [f"/teams/team/channels/chan/messages/{m}/replies" for m in "ABC"]
    assert replies == {"A": [{"id": "a1"}, {"id": "a2"}], "B": [{"id": "b1"}], "C": []}
    assert graph.serial == ["B"] and graph.pages == ["https://graph/next-A"]


def test_both_channel_drains_use_the_shared_reply_fetch():
    src = _MAIN.read_text()
    assert src.count("await fetch_channel_replies(") == 1   # inside drain_team_channels, used by both
    assert 'get("replyCount")' not in src
