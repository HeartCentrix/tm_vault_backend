"""PROVIDER_WORK_ENABLED=false is the kill switch: every reaper's live-work gate collapses to TRUE, so a long
archive statement (its visible lease stale) can be swept and a second job can walk the same resource.
The worker says so at startup."""
from shared import provider_work


def test_the_kill_switch_is_announced(monkeypatch):
    monkeypatch.setenv('PROVIDER_WORK_ENABLED', 'false')
    assert 'kill switch' in provider_work.kill_switch_warning()
    monkeypatch.setenv('PROVIDER_WORK_ENABLED', 'true')
    assert provider_work.kill_switch_warning() is None
