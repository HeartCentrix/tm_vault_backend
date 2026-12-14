"""A recent full event sweep still requires checking remote change keys.
Secondary views refresh each run unless the operator accepts stale views."""
import pathlib
import re

_SRC = (pathlib.Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py").read_text()
_FLAT = re.sub(r"\s+", " ", _SRC)


def test_events_sweep_defaults_to_weekly_with_env_override():
    assert 'SWEEP_HOURS = float(os.environ.get( "CALENDAR_EVENTS_SWEEP_HOURS", "168", ))' in _FLAT


def test_events_sweep_uses_its_own_interval():
    assert ("last_fetched_iso=swept_map.get(cal_id), now_dt=now_utc, refresh_hours=SWEEP_HOURS," in _FLAT)


def test_sub_calendars_refresh_each_run_by_default():
    assert '"CALENDAR_SUBCALENDAR_REFRESH_HOURS", "0",' in _FLAT
    assert "last_fetched_iso=last_fetched_iso, now_dt=now_utc, refresh_hours=SUB_REFRESH_HOURS," in _FLAT
