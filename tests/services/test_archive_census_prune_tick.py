"""run_archive_census_prune hands prune_settled_census one skip set that outlives the tick, so
runs that always fail do not stall every later tick (shared.archive_capture.prune_settled_census)."""
from __future__ import annotations

import asyncio
import importlib.util
import os
import pathlib
import sys

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret-value")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import shared.archive_capture as archive_capture  # noqa: E402

_spec = importlib.util.spec_from_file_location("backup_scheduler_main_census_prune",
                                               _ROOT / "services" / "backup-scheduler" / "main.py")
sched = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = sched
_spec.loader.exec_module(sched)


def test_the_skip_set_outlives_the_tick(monkeypatch):
    seen = []

    async def prune(factory, *, hours, deadline, skip):
        seen.append(skip)
        skip.add(len(seen))
        return 0
    monkeypatch.setattr(archive_capture, "prune_settled_census", prune)
    asyncio.run(sched.run_archive_census_prune())
    asyncio.run(sched.run_archive_census_prune())
    assert len(seen) == 2 and seen[0] is seen[1] and seen[1] == {1, 2}
