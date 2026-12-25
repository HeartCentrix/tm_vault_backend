"""A PARTIAL restore/export says why (live check on 29a427b): the reason (failed_count,
manual_actions, error) lived only in Job.result. Activity details read backup snapshots only, and the
job/restore/export status APIs returned status + progress. Now every one of them carries the outcome."""
from __future__ import annotations

import ast
import asyncio
import pathlib
import sys
from types import SimpleNamespace
from typing import Dict, Optional

from shared.job_outcome import job_outcome
from shared.models import JobStatus
from shared.schemas import JobResponse

ROOT = pathlib.Path(__file__).resolve().parents[2]
RESTORE_RESULT = {"restored_count": 8, "failed_count": 2, "restore_type": "IN_PLACE",
                  "manual_actions": ["2 mail attachment(s) could not be restored; their messages were restored "
                                     "without them and counted as failed."], "done_with_errors": True}


def _helper(path, name, **globs):
    tree = ast.parse((ROOT / path).read_text())
    fn = next(n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == name)
    module = type(sys)(f"under_test_{name}")
    module.__dict__.update(globs)
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(ROOT / path), "exec"), module.__dict__)
    return getattr(module, name)


def _job(jtype, result, status=JobStatus.PARTIAL):
    return SimpleNamespace(id="00000000-0000-0000-0000-000000000001", type=SimpleNamespace(value=jtype),
                           status=status, created_at=None, updated_at=None, completed_at=None, resource_id=None,
                           tenant_id=None, error_message=None, bytes_processed=0, result=result, spec={},
                           progress_pct=100)


def test_partial_restore_outcome_counts_actions_and_summary():
    assert job_outcome(_job("RESTORE", RESTORE_RESULT)) == {
        "restoredCount": 8, "failedCount": 2, "skippedCount": 0,
        "manualActions": RESTORE_RESULT["manual_actions"],
        "summary": "2 of 10 items failed · " + RESTORE_RESULT["manual_actions"][0]}


def test_partial_export_outcome_counts_exported_items():
    out = job_outcome(_job("EXPORT", {"exported_count": 5, "failed_count": 1, "skipped_count": 2,
                                      "error": "1 item's blob is missing"}))
    assert out["exportedCount"] == 5 and "restoredCount" not in out
    assert out["summary"] == "1 of 6 items failed, 2 skipped · 1 item's blob is missing"


def test_clean_restore_has_counts_but_no_summary_and_backups_have_no_outcome():
    assert job_outcome(_job("RESTORE", {"restored_count": 3, "failed_count": 0}, JobStatus.COMPLETED))["summary"] is None
    assert job_outcome(_job("BACKUP", {"total_bytes": 9})) is None
    assert job_outcome(_job("RESTORE", None, JobStatus.COMPLETED)) is None


def test_long_summary_is_capped():
    out = job_outcome(_job("RESTORE", {"restored_count": 1, "failed_count": 1, "manual_actions": ["x" * 900, "y"]}))
    assert len(out["summary"]) <= 300 and out["summary"].endswith("(+1 more)")


def test_job_response_carries_the_outcome():
    build = _helper("services/job-service/main.py", "_build_job_response", JobResponse=JobResponse,
                    Optional=Optional, Dict=Dict, _project_job_progress=lambda job, roll: 100,
                    job_outcome=job_outcome)
    assert build(_job("RESTORE", RESTORE_RESULT), None).outcome["failedCount"] == 2
    assert build(_job("BACKUP", {}, JobStatus.COMPLETED), None).outcome is None


def test_restore_and_export_status_bodies_carry_the_outcome():
    body = _helper("services/job-service/main.py", "_job_status_body", job_outcome=job_outcome)
    out = body(_job("RESTORE", RESTORE_RESULT))
    assert out["status"] == "PARTIAL" and out["progress"] == 100
    assert out["outcome"]["summary"].startswith("2 of 10 items failed")
    src = (ROOT / "services/job-service/main.py").read_text()
    for route in ("get_restore_status", "get_export_status"):
        fn = src[src.index(f"async def {route}("):]
        assert "return _job_status_body(job)" in fn[:fn.index("\n@app.")]


class _NoSnapshotIssues:
    async def execute(self, *a, **k):
        return SimpleNamespace(all=lambda: [])


def test_activity_details_of_a_partial_restore_say_why():
    texts = _helper("services/audit-service/main.py", "_job_issue_texts", JobStatus=JobStatus, Dict=Dict,
                    text=lambda s: s, job_issues_sql=lambda m: "", _ab_mod=None, job_outcome=job_outcome)
    restore, backup = _job("RESTORE", RESTORE_RESULT), _job("BACKUP", RESTORE_RESULT)
    backup.id = "00000000-0000-0000-0000-000000000002"
    out = asyncio.run(texts(_NoSnapshotIssues(), [restore, backup]))
    assert out == {restore.id: job_outcome(restore)["summary"]}   # backup issue text unchanged (snapshots only)


def test_job_response_says_a_download_is_waiting_for_a_slot():
    """Real tenant 2026-12-09: a 3rd download waits for one of the worker's 2 export slots at a flat 5%.
    The job carries retry_reason='waiting_export_slot' while it waits; the UI reads waiting='download_slot'."""
    build = _helper("services/job-service/main.py", "_build_job_response", JobResponse=JobResponse,
                    Optional=Optional, Dict=Dict, _project_job_progress=lambda job, roll: 5,
                    job_outcome=job_outcome)
    job = _job("EXPORT", None, JobStatus.RUNNING)
    for reason, expect in (("waiting_export_slot", "download_slot"), (None, None), ("storage_toggle", None)):
        job.retry_reason = reason
        assert build(job, None).waiting == expect


def test_partial_outcome_tolerates_legacy_results_and_explains_missing_evidence():
    for result in (None, {}, {"failed_count": "unknown", "manual_actions": [None, " "]}):
        body = job_outcome(_job("EXPORT", result))
        assert "reason unavailable" in body["summary"]
    body = job_outcome(_job("RESTORE", {"skipped_count": "2", "manual_actions": "Retry later"}))
    assert body["summary"] == "2 skipped · Retry later"


def test_partial_outcome_distinguishes_representative_causes_from_exact_counts():
    out = job_outcome(_job("RESTORE", {"restored_count": 4, "failed_count": 17,
        "failed_items": [{"reason": "HTTP 429 private"}, {"reason": "HTTP 429 private"},
                         {"reason": "403 private"}, {"error": "Blob not found"}, None]}))
    assert out["summary"].startswith("17 of 21 items failed")
    assert out["summary"].count("Throttled") == 1
    assert "Access denied" in out["summary"] and "not found" in out["summary"]
    # The summary stays clean; the named items carry the recorded reason, as master's failedItems do.
    assert "private" not in str({k: v for k, v in out.items() if k != "failedItems"})
    assert [i["reason"] for i in out["failedItems"]] == ["HTTP 429 private", "HTTP 429 private", "403 private", None]


def test_partial_snapshot_counts_do_not_double_count_missing_resources():
    from shared.job_outcome import backup_outcome
    job = _job("BACKUP", {"snapshots_partial": 3, "snapshots_failed": 5, "snapshots_missing": 2})
    summary = backup_outcome(job)["summary"]
    assert "3 partial, 3 failed, 2 missing" in summary


def test_partial_error_only_uses_safe_summary():
    job = _job("RESTORE", {"error": {"message": "HTTP 429 https://example.invalid/?token=private"}})
    assert job_outcome(job)["summary"] == "Throttled"


def test_partial_fails_without_inventing_an_attempted_total():
    job = _job("EXPORT", {"failed_count": 1, "failed_items": [{"reason": "HTTP 500"}]})
    assert job_outcome(job)["summary"] == "1 item failed · Provider service error"


def test_status_matches_browser_partial_recovery_contract(recovery_contract):
    body = _helper("services/job-service/main.py", "_job_status_body", job_outcome=job_outcome)
    result = dict(RESTORE_RESULT, manual_actions=["Review two messages."])
    assert body(_job("RESTORE", result)) == recovery_contract["partial"]
