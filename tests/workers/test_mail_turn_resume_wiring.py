"""A resumed USER_MAIL turn must not re-read folders an earlier turn of the same snapshot stored.

Test VM 2026-12-05 (Mail - User 00007, first backup, 2 shards): every turn paused by a throttle
re-read its whole shard from scratch (629 s for 5,467 messages) before reaching the attachment
step again. The behaviour of the record/lookup/re-queue SQL is pinned against Postgres in
tests/integration/test_mail_overlay_postgres.py; the skip and record run against the real drain in
tests/workers/test_mail_subshard_baseline_safety.py; this pins the attachment re-queue.
"""
import os
import pathlib

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

_SRC = (pathlib.Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py").read_text()


def test_resumed_folders_requeue_their_waiting_attachments():
    assert "messages_awaiting_attachments(" in _SRC
    i = _SRC.index("messages_awaiting_attachments(\n")
    assert "_cands +=" in _SRC[i:i + 900] and "return _cands" in _SRC[i:i + 1200]
