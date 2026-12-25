"""The closing step of a backup has 60 seconds. One whose length depends on the backup has them for each piece of its work."""
import asyncio

import pytest

from shared import backup_settlement
from shared.backup_settlement import progressed, run_callback


@pytest.fixture(autouse=True)
def renew_at_once(monkeypatch):
    monkeypatch.setattr(backup_settlement, "RENEW_SECONDS", 0)


async def pieces(_):
    for _ in range(6):
        await asyncio.sleep(0.1)
        await progressed()
    return "done"


async def test_it_goes_on_as_long_as_it_makes_progress():
    renewed = []

    async def renew():
        renewed.append(1)
        return True
    assert await run_callback(pieces, "w", 0.3, renew) == "done" and len(renewed) == 6


async def test_without_a_claim_to_renew_the_limit_is_for_all_of_it():
    with pytest.raises(TimeoutError):
        await run_callback(pieces, "w", 0.3)


async def test_it_is_cut_off_when_nothing_moves():
    async def stuck(_):
        await progressed()
        await asyncio.sleep(60)

    async def renew():
        return True
    with pytest.raises(TimeoutError):
        await run_callback(stuck, "w", 0.2, renew)


@pytest.mark.parametrize("answer", [False, RuntimeError("the database is away")])
async def test_it_stops_when_its_claim_is_lost(answer):
    done = []

    async def renew():
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def one_piece(_):
        try:
            await progressed()
            done.append("went on")
        except Exception:
            done.append("took it for a failure of its own")
    with pytest.raises(asyncio.CancelledError):
        await run_callback(one_piece, "w", 5, renew)
    assert not done


async def test_progress_outside_of_a_closing_step_does_nothing():
    await progressed()
