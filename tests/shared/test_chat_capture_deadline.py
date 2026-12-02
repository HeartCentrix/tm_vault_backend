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
