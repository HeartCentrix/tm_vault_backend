"""TM finding E: a chat or mail shard with nothing new must not take the coordinator's
early return. That return skips _seal_copy_handoff, so the CHAT_LABELS task the shard
already deferred is never released and the shard never settles (10 of 12 shards hung
for 2 h 34 min on the legacy writer). Shards with items already go through seal; an
empty shard must too.

Source assertion: the branch sits deep inside _backup_user_content_parallel with no
injectable seam (same convention as test_chat_drain_no_orderby.py)."""
import pathlib
import re

_MAIN = (pathlib.Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py").read_text()


def test_coordinator_early_return_excludes_partition_shards():
    match = re.search(r'if resource\.type\.value in \(\s*"USER_CHATS", "USER_MAIL",\s*\)(.*?):\n', _MAIN, re.S)
    assert match, "coordinator early-return branch not found"
    assert 'partitionId' in match.group(1), "an empty shard would return before _seal_copy_handoff"
