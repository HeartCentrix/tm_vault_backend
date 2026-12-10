"""One OneDrive file failing must not fail the whole single-shard drive.

Azure 32-user rehearsal: a file whose size changed mid-download raised
download_source_length_changed once, with no fresh metadata; User 00002's
single-shard drive settled FAILED with 799/800 files stored, no restore point.
This executes the production USER_ONEDRIVE branch of the Tier-2 handler.
"""
import ast
import asyncio
import copy
import os
from pathlib import Path
from types import SimpleNamespace
import uuid

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

import pytest

from shared.provider_admission import ProviderDeferred
from shared.provider_runtime import ProviderBudgetExhausted

PATH = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
TREE = ast.parse(PATH.read_text())


def _classes(*names):
    return [n for n in TREE.body if isinstance(n, ast.ClassDef) and n.name in names]


def _branch():
    branch = next(n for n in ast.walk(TREE) if isinstance(n, ast.If)
        and isinstance(n.test, ast.Compare)
        and any(isinstance(c, ast.Constant) and c.value == "USER_ONEDRIVE" for c in n.test.comparators)
        and any(isinstance(c, ast.Attribute) and c.attr == "_useronedrive_backup_files" for c in ast.walk(n)))
    branch = copy.deepcopy(branch)
    branch.orelse = []
    entry = ast.parse("async def run(self, graph_client, resource, snapshot, tenant, items_data, message, job_id):\n"
                      "    att_bytes = 0\n").body[0]
    entry.body += [branch, ast.parse("return ('finalize', att_bytes)").body[0]]
    return entry


def _run(files, queued=1):
    ns = dict(asyncio=asyncio, settings=SimpleNamespace(ONEDRIVE_PARTITION_ENABLED=False),
              JobCancelledMidFlight=type("JobCancelledMidFlight", (Exception,), {}),
              ChatCatalogueWorkLeaseMoved=type("ChatCatalogueWorkLeaseMoved", (Exception,), {}),
              RunAbandoned=type("RunAbandoned", (Exception,), {}))
    exec(compile(ast.Module(body=_classes("EnumerationFailed", "OneDriveFilesPartlyFailed"), type_ignores=[]),
                 str(PATH), "exec"), ns)
    exec(compile(ast.fix_missing_locations(ast.Module(body=[_branch()], type_ignores=[])), str(PATH), "exec"), ns)
    calls = {"degraded": [], "failed": []}

    async def stamp(sid, reason):
        calls["degraded"].append(reason)
        return True

    async def enum_failed(**kw):
        calls["failed"].append(kw["reason"])

    async def run_files(*a, **kw):
        return await files(ns)

    async def still_queued(snapshot_id):
        return queued

    worker = SimpleNamespace(_should_partition_onedrive=lambda items: False,
                             _onedrive_retries_queued=still_queued,
                             _onedrive_backup_semaphore=asyncio.Semaphore(1),
                             _useronedrive_backup_files=run_files,
                             _stamp_snapshot_degraded=stamp, _record_enumeration_failure=enum_failed)
    resource = SimpleNamespace(id=uuid.uuid4(), display_name="drive", extra_data={"drive_id": "d"},
                               type=SimpleNamespace(value="USER_ONEDRIVE"))
    items = [("ONEDRIVE_FILE", "f", "f", {"raw": {"id": "f"}})]
    result = asyncio.run(ns["run"](worker, None, resource, SimpleNamespace(id=uuid.uuid4()), None,
                                   items, {}, uuid.uuid4()))
    return result, calls


def test_some_failed_files_settle_partial_with_counts():
    async def files(ns):
        raise ns["OneDriveFilesPartlyFailed"](failed=1, total=800, uploaded=799, bytes_uploaded=4096)

    result, calls = _run(files)
    assert result == ("finalize", 4096)
    assert calls["failed"] == []
    assert calls["degraded"] == ["1 of 800 OneDrive file(s) not captured (queued for retry)"]


def test_files_no_retry_will_rescue_are_not_called_queued():
    """tmv-a 2026-12-10: Megan's drive said "2 of 5361 ... (queued for retry)" for two 404s stamped
    FAILED_PERMANENT, which the retry consumer never picks up."""
    async def files(ns):
        raise ns["OneDriveFilesPartlyFailed"](failed=2, total=5361, uploaded=5359, bytes_uploaded=1)

    _, calls = _run(files, queued=0)
    assert calls["degraded"] == ["2 of 5361 OneDrive file(s) not captured (the next backup reads them again)"]


def test_every_file_failed_still_fails_the_drive():
    async def files(ns):
        raise ns["EnumerationFailed"]("OneDrive required file content failed for 1 file(s)")

    result, calls = _run(files)
    assert result["failed"] is True and calls["failed"]
