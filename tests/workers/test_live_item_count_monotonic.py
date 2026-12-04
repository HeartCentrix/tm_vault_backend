"""In-flight mail snapshots bump snapshots.item_count live from a counter local to the running
worker. After a resume (or with several mail shards writing one snapshot) that counter restarts at 0,
so a plain assignment drove Activity's number DOWN while rows kept growing (upgrade rehearsal
2026-12-04: 12,747 at stop -> 6,713 after resume with 15,114 rows). The live bump must never lower
the row's count; the settle path still writes the final figure. Source-level: the bumps live inside
one closure of the backup worker that no unit test can drive."""
import pathlib
import re

SRC = (pathlib.Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py").read_text()

LIVE_COUNTERS = ("_mail_persisted_total", 'totals["items"]')  # mail only; legacy chat pinned elsewhere


def test_live_item_count_bumps_never_lower_the_row():
    for counter in LIVE_COUNTERS:
        plain = re.findall(r"snap\.item_count = " + re.escape(counter) + r"\s*$", SRC, re.M)
        assert not plain, f"live bump assigns {counter} without max(): {len(plain)} site(s)"
        assert f"snap.item_count = max(snap.item_count or 0, {counter})" in SRC, counter
