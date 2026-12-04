"""CHAT_CAPTURE_RESUME is on by default (owner 2026-12-04), after a read-only probe on a real tenant showed
`createdDateTime lt X` with `$orderby=createdDateTime desc` returns exactly the unfiltered ids older than X,
in order (135/135 checks, chats up to 1,937 messages). `false` is still the kill switch."""
from shared.chat_catalogue import resume_enabled


def test_resume_is_on_by_default(monkeypatch):
    monkeypatch.delenv("CHAT_CAPTURE_RESUME", raising=False)
    assert resume_enabled()


def test_false_still_turns_it_off(monkeypatch):
    monkeypatch.setenv("CHAT_CAPTURE_RESUME", "false")
    assert not resume_enabled()
