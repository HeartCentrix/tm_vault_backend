"""Run with pytest -s. The HTTP transport and rate gate are local. Retry sleeps are real."""

import asyncio
from collections import Counter
from time import monotonic

import httpx
import pytest

from shared.graph_client import GraphClient
from shared import graph_rate_limiter as admission
from shared.multi_app_manager import multi_app_manager


@pytest.mark.parametrize("population", [4000, 6000])
@pytest.mark.parametrize("rate", [200, 1800])
async def test_binary_read_budget_across_mailboxes(monkeypatch, population, rate):
    """One binary read per synthetic identity. Replay only the failed reads."""
    attempts = Counter()
    healthy = False
    graph = GraphClient("fixture", "fixture", "fixture")
    monkeypatch.setenv("GRAPH_THROTTLE_RETRY_BUDGET_S", "2")
    monkeypatch.setattr(multi_app_manager, "mark_throttled", lambda *a, **kw: None)
    monkeypatch.setattr(multi_app_manager, "mark_success", lambda *a, **kw: None)

    async def token():
        return "local"

    # Same initial burst in both comparisons. Admission stays in this process.
    async def local_only():
        pass

    monkeypatch.setenv("GRAPH_RATE_LIMITER_ENABLED", "true")
    monkeypatch.setenv("GRAPH_GLOBAL_RPS", str(rate))
    monkeypatch.setenv("GRAPH_GLOBAL_BURST", "400")
    gate = admission.GraphRateLimiter()
    monkeypatch.setattr(gate, "maybe_init_redis", local_only)
    monkeypatch.setattr(admission, "graph_rate_limiter", gate)

    def respond(request):
        owner = int(request.url.path.split("/users/")[1].split("/")[0])
        attempts[owner] += 1
        if healthy:
            assert attempts[owner] == 4 and owner % 20 == 0
        else:
            assert attempts[owner] <= 3, "retried after the two-second wait budget"
        # Five percent remain throttled for the first pass. Another five percent
        # recover on the first retry. Split each case between mail and calendar.
        if not healthy and (
            owner % 20 == 0 or (owner % 20 == 1 and attempts[owner] == 1)
        ):
            return httpx.Response(
                429 if owner % 40 < 20 else 503, headers={"Retry-After": "0"}
            )
        return httpx.Response(200, content=f"payload-{owner}".encode())

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:

        async def shared_http():
            return client

        monkeypatch.setattr(graph, "_get_shared_http", shared_http)
        monkeypatch.setattr(graph, "_get_token", token)
        failed = set()
        verified = set()
        slots = asyncio.Semaphore(128)

        async def capture(owner):
            async with slots:
                fetch = (
                    graph.get_event_attachment_content
                    if owner % 80 >= 40
                    else graph.get_message_attachment_content
                )
                try:
                    data = await fetch(str(owner), "parent", "attachment")
                except httpx.HTTPStatusError as exc:
                    assert exc.response.status_code in (429, 503)
                    assert owner not in failed
                    failed.add(owner)
                    return
                assert data == f"payload-{owner}".encode() and owner not in verified
                verified.add(owner)

        start = monotonic()
        async with asyncio.timeout(60):
            await asyncio.gather(*(capture(i) for i in range(population)))
        elapsed = monotonic() - start
        assert failed == set(range(0, population, 20))
        assert verified == set(range(population)) - failed
        assert Counter(attempts.values()) == {
            1: population * 9 // 10,
            2: population // 20,
            3: population // 20,
        }
        healthy = True
        await asyncio.gather(*(capture(owner) for owner in sorted(failed)))
    assert verified == set(range(population))
    print(
        f"rate={rate} population={population} first_pass_s={elapsed:.3f} held={len(failed)} verified={len(verified)}"
    )
