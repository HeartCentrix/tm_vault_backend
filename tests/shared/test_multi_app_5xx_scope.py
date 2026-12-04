"""A 5xx gap on ONE mailbox must not throttle the whole app (2026-12 rehearsal).

50x 503 on one user's contactFolders fed the app-wide AIMD (rate halved to
the 0.25/s floor) and, because each 503 refreshed the "last 429" stamp and
recovery only ran from get_next_app (never for a pinned client), every
other user's discovery paging crawled at 1 req / 4 s for the whole gap.
"""
import pathlib
import re
import time
from collections import deque

import shared.multi_app_manager as mam

U1 = "https://graph.microsoft.com/v1.0/users/u1"


def _mgr(n=2):
    m = mam.MultiAppManager()
    m.apps = [
        mam.AppRegistry({"index": i, "client_id": f"c{i}",
                         "client_secret": "s", "tenant_id": "t"})
        for i in range(n)
    ]
    m._app_map = {a.client_id: a for a in m.apps}
    for a in m.apps:
        a.bucket._rate = a._original_rate = 10.0
    return m


def test_5xx_on_one_mailbox_does_not_cut_app_rate():
    m = _mgr()
    for i in range(50):
        m.mark_throttled("c0", 5, status_code=503,
                         resource=f"{U1}/contactFolders/f{i % 3}/contacts?$skiptoken=x{i}")
    app = m.apps[0]
    assert app.bucket._rate == 10.0
    assert not app.is_throttled


def test_5xx_across_distinct_users_is_app_wide():
    m = _mgr()
    for u in ("u1", "u2", "u3"):
        m.mark_throttled("c0", 5, status_code=503,
                         resource=f"https://graph.microsoft.com/v1.0/users/{u}/chats")
    app = m.apps[0]
    assert app.bucket._rate == 5.0
    assert app.is_throttled


def test_429_still_feeds_aimd():
    m = _mgr()
    for _ in range(3):
        m.mark_throttled("c0", 1)
    assert m.apps[0].bucket._rate == 5.0


def test_mailbox_429s_never_throttle_the_app():
    """B run: 89k exchange_concurrency 429s (per app+mailbox) halved the whole app
    to the 0.25/s floor, slowing every mailbox, archive and delta on that worker."""
    m = _mgr()
    for i in range(60):
        m.mark_throttled("c0", 2, status_code=429,
                         resource=f"https://graph.microsoft.com/v1.0/users/u{i % 12}/messages/m{i}/attachments/a/$value")
    app = m.apps[0]
    assert app.bucket._rate == 10.0
    assert not app.is_throttled


def test_batched_mailbox_429s_never_throttle_the_app():
    """fresh-1 final: attachment-metadata $batch (20 subs on one mailbox, root-relative
    sub-URLs) 429'd past Exchange's 4 per mailbox; graph_batch marked the app with the
    relative URL, so every worker's app bucket sat at the 0.25/s floor."""
    m = _mgr()
    for i in range(60):
        m.mark_throttled("c0", 2, status_code=429,
                         resource=f"/users/u{i % 12}/messages/m{i}/attachments?$select=id,name")
    app = m.apps[0]
    assert app.bucket._rate == 10.0
    assert not app.is_throttled


def test_batched_non_mailbox_429s_still_feed_aimd():
    m = _mgr()
    for d in ("d1", "d2", "d3"):
        m.mark_throttled("c0", 1, status_code=429, resource=f"/drives/{d}/items/i/versions")
    assert m.apps[0].bucket._rate == 5.0


def test_non_mailbox_429_across_resources_still_feeds_aimd():
    m = _mgr()
    for u in ("u1", "u2", "u3"):
        m.mark_throttled("c0", 1, status_code=429,
                         resource=f"https://graph.microsoft.com/v1.0/users/{u}/chats")
    assert m.apps[0].bucket._rate == 5.0


def test_pinned_client_rate_recovers_on_success_without_get_next_app():
    m = _mgr()
    for _ in range(3):
        m.mark_throttled("c0", 1)
    app = m.apps[0]
    assert app.bucket._rate == 5.0
    # Quiet period elapsed, ban expired; client is pinned (no get_next_app).
    app._recent_429s = deque([time.time() - 3600], maxlen=64)
    app.throttled_until = 0.0
    m.mark_success("c0", 1.0)
    assert app.bucket._rate > 5.0


def test_every_graph_client_throttle_mark_passes_its_status():
    src = (pathlib.Path(__file__).resolve().parents[2]
           / "shared" / "graph_client.py").read_text()
    calls = re.findall(r"mark_throttled\((.*?)\)\n", src, re.S)
    assert calls
    for c in calls:
        assert "status_code=" in c, c


def test_tier2_worker_ends_read_txn_before_graph_discovery():
    """Rehearsal: discovery-worker sat 'idle in transaction' up to 11 min on
    SELECT resources while discover_user_content paged Graph, pinning a
    pgbouncer server conn (transaction mode) per in-flight user."""
    src = (pathlib.Path(__file__).resolve().parents[2]
           / "workers" / "discovery-worker" / "main.py").read_text()
    fn = src[src.find("async def _discover_one_user("):]
    load = fn.find("await db.get(Resource, uid)")
    graph = fn.find("ensure_tier2_children(db, user, graph")
    assert 0 < load < graph
    assert "await db.commit()" in fn[load:graph]
