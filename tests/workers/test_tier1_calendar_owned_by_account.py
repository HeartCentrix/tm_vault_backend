"""The legacy Tier-1 mailbox walk (fanout off) also copies the calendar onto the mailbox snapshot. A
shared / room mailbox's calendar is now backed up by its account's USER_CALENDAR, so that walk must skip
it when that child protects it, or the calendar is copied twice per run."""
from pathlib import Path

_SRC = (Path(__file__).resolve().parents[2] / "workers" / "backup-worker" / "main.py").read_text()


def test_legacy_mailbox_walk_skips_a_calendar_the_account_backs_up():
    block = _SRC[_SRC.index("# ── Calendar capture (Tier-1 mailboxes)"):]
    block = block[:block.index("get_calendar_events_delta(")]
    assert ('_owned_elsewhere(\n                                tenant, "USER_CALENDAR", '
            'f"{resource.external_id}:calendar", snapshot, "user_calendar")') in block
