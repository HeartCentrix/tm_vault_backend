"""The export/restore job's `unavailable_attachment_count` (attachments never captured at backup time,
written as placeholders) reaches every API the web app reads, so it can say "exported with N unavailable
attachments" instead of plain success. Before, it stayed in Job.result only."""
from __future__ import annotations

import ast
import pathlib
import sys
from types import SimpleNamespace

ROOT = pathlib.Path(__file__).resolve().parents[2]


def _helper(path, name, **globs):
    tree = ast.parse((ROOT / path).read_text())
    fn = next(n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == name)
    module = type(sys)(f"under_test_{name}")
    module.__dict__.update(globs)
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(ROOT / path), "exec"), module.__dict__)
    return getattr(module, name)


def _job(result, status="COMPLETED"):
    return SimpleNamespace(id="00000000-0000-0000-0000-000000000001", type=SimpleNamespace(value="EXPORT"),
                           status=status, created_at=None, updated_at=None, completed_at=None, resource_id=None,
                           tenant_id=None, error_message=None, bytes_processed=0, result=result, spec={})


def test_activity_row_carries_the_count():
    row = _helper("services/audit-service/main.py", "_job_activity_row", _running_job_cache={},
                  _JOB_STATUS_LABELS={}, _compute_details=lambda job, issue: "")
    assert row(_job({"unavailable_attachment_count": 3}), "x")["unavailable_attachment_count"] == 3
    assert row(_job(None), "x")["unavailable_attachment_count"] == 0


def test_generic_job_response_carries_the_count():
    from shared.schemas import JobResponse
    build = _helper("services/job-service/main.py", "_build_job_response", JobResponse=JobResponse,
                    Optional=__import__("typing").Optional, Dict=dict, _project_job_progress=lambda job, roll: 100,
                    job_outcome=lambda job: None)
    assert build(_job({"unavailable_attachment_count": 2}), None).unavailableAttachmentCount == 2
    assert build(_job(None), None).unavailableAttachmentCount == 0


def test_chat_export_status_and_sse_carry_the_count():
    from shared.models import JobStatus
    snap = _helper("services/job-service/chat_export.py", "_job_snapshot", JobStatus=JobStatus, Job=object)
    out = snap(_job({"unavailable_attachment_count": 4}, status=JobStatus.COMPLETED))
    assert out["download"]["unavailableAttachmentCount"] == 4
    sse = (ROOT / "workers/chat-export-worker/consumers/thread.py").read_text()
    assert '"unavailableAttachmentCount": summary.get("unavailable_attachment_count", 0)' in sse


def test_expired_activity_preserves_completion(monkeypatch):
    from datetime import datetime
    from shared.config import settings
    monkeypatch.setattr(settings, "EXPORT_DOWNLOAD_EXPIRY_HOURS", 24)
    from shared.models import JobType, JobStatus
    row = _helper("services/audit-service/main.py", "_job_activity_row", _running_job_cache={},
                  _JOB_STATUS_LABELS={JobStatus.COMPLETED: "Done"}, _compute_details=lambda job, issue: "Completed")
    job = _job({"blob_path": "file.zip"}, status=JobStatus.COMPLETED)
    job.type = JobType.EXPORT
    job.completed_at = datetime(2001, 1, 1)
    data = row(job, "Mailbox")
    assert data["status"] == "Done"
    assert data["exportExpired"] and data["exportExpiresAt"].startswith("2001-01-02")
