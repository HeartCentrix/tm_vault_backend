from types import SimpleNamespace

import pytest

from shared.job_outcome import job_outcome, backup_outcome


@pytest.mark.parametrize("reason, code", [
    ("Graph 403 Forbidden", "ACCESS_DENIED"), ("InvalidAuthenticationToken", "AUTHENTICATION_FAILED"),
    ("429", "THROTTLED"), ("ErrorItemNotFound", "NOT_FOUND"), ("request timed out", "TIMEOUT"),
    ("capture_integrity_error", "INTEGRITY"), ("SCOPE_EMPTY", "SCOPE_EMPTY"),
    ("Export could not be queued", "QUEUE_FAILED"), ("record-403-2026", "UNKNOWN"), ("job 50443", "UNKNOWN"),
    (None, "UNKNOWN"), ("HTTP 503", "SERVICE_ERROR"), ("size limit exceeded", "SIZE_LIMIT"),
])
def test_failure_uses_only_fixed_operator_text(reason, code):
    job = SimpleNamespace(type="RESTORE", status="FAILED", error_message=reason,
                          result={"manual_actions": ["private"], "error": {"message": "private"}})
    outcome = job_outcome(job)
    assert outcome["diagnostic"]["code"] == code
    assert outcome["diagnostic"]["nextStep"] in outcome["summary"]
    assert "private" not in str(outcome)
    assert len(outcome["summary"]) <= 300


def test_failed_backup_uses_snapshot_and_handles_pruned_evidence():
    job = SimpleNamespace(type="BACKUP", status="FAILED", result=None, error_message=None)
    assert backup_outcome(job)["diagnostic"]["code"] == "UNKNOWN"
    diagnostic = backup_outcome(job, {"partial_reason": "checksum mismatch private"})["diagnostic"]
    assert diagnostic["code"] == "INTEGRITY" and "private" not in str(diagnostic)
