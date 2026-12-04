"""Graph limits are per app: the fleet-wide global bucket must scale with the app count."""
import os
os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
import pytest

from shared.config import settings
from shared.graph_rate_limiter import GraphRateLimiter


def _limiter(monkeypatch, apps, **env):
    monkeypatch.delenv("GRAPH_GLOBAL_RPS", raising=False)
    monkeypatch.delenv("GRAPH_GLOBAL_BURST", raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(settings, "GRAPH_APPS", [{"index": i + 1} for i in range(apps)])
    return GraphRateLimiter()


def test_one_app_keeps_the_200_rps_floor(monkeypatch):
    limiter = _limiter(monkeypatch, 1)
    assert (limiter.configured_rate, limiter._burst) == (200, 400)


@pytest.mark.parametrize("apps", [30, 100])
def test_unset_global_rps_scales_with_app_count(monkeypatch, apps):
    limiter = _limiter(monkeypatch, apps)
    assert limiter.configured_rate >= apps * 60
    assert limiter._burst == 2 * limiter.configured_rate


def test_explicit_env_wins(monkeypatch):
    limiter = _limiter(monkeypatch, 30, GRAPH_GLOBAL_RPS="250", GRAPH_GLOBAL_BURST="300")
    assert (limiter.configured_rate, limiter._burst) == (250, 300)
