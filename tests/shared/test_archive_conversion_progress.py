"""Archive export conversion shows movement: a log line every 50 emails and the job bar 5%->40%.

Real tenant 2026-12-09: a 1,355-item archive PST sat at 5% for the whole conversion (minutes of
Microsoft throttle waits) with nothing in the logs, so it read as stuck."""
import pytest

from shared.archive_enrich import conversion_progress, enrich_items


@pytest.mark.asyncio
async def test_progress_logs_every_50_and_moves_the_bar_forward_only():
    logs, pcts = [], []

    async def write_pct(p):
        pcts.append(p)
    tick = conversion_progress(120, write_pct, logs.append)
    for _ in range(120):
        await tick()
    assert [line.split(" archive")[0] for line in logs] == ["converted 50/120", "converted 100/120", "converted 120/120"]
    assert pcts == [19, 34, 40]


@pytest.mark.asyncio
async def test_enrich_items_reports_each_converted_email():
    class _Stager:
        async def stage_and_map(self, items):
            for it in items:
                yield it, {"id": "m", "subject": "s", "body": {"content": ""}}
    seen = []

    async def _apply(row, name, patch):
        return None

    async def _tick():
        seen.append(1)
    n = await enrich_items(_Stager(), [object(), object(), object()], _apply, on_converted=_tick)
    assert n == 3 and len(seen) == 3
