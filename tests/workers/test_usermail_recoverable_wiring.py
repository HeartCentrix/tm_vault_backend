"""USER_MAIL reads the Recoverable Items tier exactly once per snapshot: in an unpartitioned run, or
in partition 0 of a partitioned one, after the primary folders drained and before the carry decides
reuse / overlay / copy. Its fresh messages' attachments go through USER_MAIL's attachment step
(behaviour: tests/integration/test_usermail_recoverable_postgres.py)."""
import pathlib
import re

_SRC = (pathlib.Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py").read_text()


def _user_mail_block() -> str:
    start = _SRC.index('if kind == "USER_MAIL":')
    return re.sub(r"\s+", " ", _SRC[start:_SRC.index('if kind == "USER_ONEDRIVE":', start)])


def test_user_mail_reads_recoverable_once_per_snapshot_before_the_carry():
    flat = _user_mail_block()
    call = flat.index("await self._usermail_recoverable_tier(")
    assert flat.index("await asyncio.wait_for( _drain_mail_parallel()") < call
    assert call < flat.index("mail_carry_forward_excluded_paths(")
    guard = flat[flat.rindex("if ", 0, call):call]
    assert "_mail_streaming_enabled" in guard
    assert 'not _running_as_mail_shard or int((message or {}).get("partitionIndex") or 0) == 0' in guard


def test_recoverable_attachment_candidates_join_the_attachment_step():
    flat = _user_mail_block()
    assert "_cands = _mail_attachment_candidates(out) + _mail_recoverable_cands" in flat


def test_tier1_and_user_mail_list_secondary_tiers_through_one_helper():
    assert _SRC.count("async def _list_secondary_mail(") == 1
    assert "await self._list_secondary_mail(graph_client, user_id, source, root, items, failed)" in _SRC
