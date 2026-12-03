"""TM finding D: without provider work a chat capture had a fixed 1,800 s deadline, so a
chat needing longer (their 361 MB chat) was cut off and restarted every cycle. The deadline
is now CHAT_CAPTURE_DEADLINE_S, default 7,200 s."""
import asyncio
from unittest.mock import AsyncMock

import pytest

from shared import chat_capture


@pytest.mark.parametrize("env,expected", [(None, 7200.0), ("14400", 14400.0)])
async def test_capture_deadline_without_provider_unit_is_configurable(monkeypatch, env, expected):
    if env is None:
        monkeypatch.delenv("CHAT_CAPTURE_DEADLINE_S", raising=False)
    else:
        monkeypatch.setenv("CHAT_CAPTURE_DEADLINE_S", env)
    seen = []
    real_timeout = asyncio.timeout

    def recording_timeout(delay):
        seen.append(delay)
        return real_timeout(delay)

    monkeypatch.setattr(chat_capture.asyncio, "timeout", recording_timeout)
    monkeypatch.setattr(chat_capture, "_capture_chat_inventory", AsyncMock(return_value="captured"))
    result = await chat_capture.capture_chat_inventory(scope=None, graph_client=None, storage=None,
                                                       session_factory=None)
    assert result == "captured" and seen == [expected]


async def test_fallback_deadline_starts_after_capture_slot(monkeypatch):
    """Finding D[1]: the per-chat budget counted time queued behind other chats' slots."""
    from weakref import WeakKeyDictionary
    monkeypatch.setattr(chat_capture, "_CAPTURE_SLOTS", WeakKeyDictionary())
    monkeypatch.setenv("CHAT_CAPTURE_CONCURRENCY", "1")
    monkeypatch.setenv("CHAT_CAPTURE_DEADLINE_S", "0.2")

    async def work(**_):
        await asyncio.sleep(0.15)
        return "captured"

    monkeypatch.setattr(chat_capture, "_capture_chat_inventory", work)
    results = await asyncio.gather(*(chat_capture.capture_chat_inventory(scope=None, graph_client=None,
        storage=None, session_factory=None) for _ in range(2)))
    assert results == ["captured", "captured"]


async def test_no_unit_live_wait_uses_capture_deadline(monkeypatch):
    """Finding D[0]: without a provider unit the live-wait marker expired at a fixed 1,800 s."""
    import time
    from types import SimpleNamespace
    from shared import provider_runtime
    monkeypatch.setenv("CHAT_CAPTURE_DEADLINE_S", "7200")
    real = time.monotonic

    async def work(**_):
        monkeypatch.setattr(provider_runtime, "time", SimpleNamespace(monotonic=lambda: real() + 1801))
        provider_runtime.check_provider_turn()
        return "captured"

    monkeypatch.setattr(chat_capture, "_capture_chat_inventory", work)
    assert await chat_capture.capture_chat_inventory(scope=None, graph_client=None, storage=None,
                                                     session_factory=None) == "captured"
