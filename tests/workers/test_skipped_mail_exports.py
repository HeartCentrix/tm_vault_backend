"""A delivered body is still useful when backup recorded a missing attachment."""
import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "workers/restore-worker"))
from mail_export import FolderExportTask
from pst_writers.mail import MailPstWriter
from shared.export_manifest import ExportManifestBuilder

_spec = importlib.util.spec_from_file_location("restore_worker_skipped_mail", Path(__file__).resolve().parents[2] / "workers/restore-worker/main.py")
worker = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(worker)


def message():
    return SimpleNamespace(external_id="mail", name="Subject", extra_data={"attachments_skipped": "source_gone_404"})


@pytest.mark.parametrize("fmt", ["EML", "MBOX"])
@pytest.mark.parametrize("include", [True, False])
async def test_export_keeps_message_and_reports_only_requested_gaps(fmt, include):
    manifest = ExportManifestBuilder("job", ["snapshot"])
    task = FolderExportTask(folder_name="Inbox", items=[message()], shard=None, source_container="source",
                            dest_container="exports", dest_blob_prefix="job", split_bytes=100000,
                            block_size=1024, fetch_batch_size=4, queue_maxsize=4, format=fmt,
                            include_attachments=include, manifest=manifest)
    task._build_eml_for_item = AsyncMock(return_value=({}, b"Subject: test\r\n\r\noriginal body\r\n"))
    result = await task.run()
    assert b"original body" in result.produced_inline_members[0][1]
    assert manifest.exported_count == result.exported_count == 1
    assert manifest.failed_count == len(result.failed_items) == 0   # nothing of the backup is missing from the file
    assert manifest.noted_count == int(include)
    row, = json.loads(manifest.to_json())["items"]
    assert row["status"] == "success" and row.get("note") == ("attachments_skipped_at_backup" if include else None)


async def test_the_finished_export_says_so_and_stays_completed():
    from shared.job_outcome import job_outcome

    result = {"exported_count": 1, "failed_count": 0, "manual_actions": worker._mail_attachment_failure_actions(0, 1)}
    assert worker.decide_restore_terminal_status("EXPORT_ZIP", result).status.value == "COMPLETED"
    outcome = job_outcome(SimpleNamespace(type="EXPORT", status="COMPLETED", result=result))
    assert "Attachments were skipped during backup for 1 message(s)" in outcome["summary"]
    assert worker._mail_attachment_failure_actions(0, 0) == []


async def test_pst_keeps_delivered_message_but_counts_gap(monkeypatch, tmp_path):
    from shared import pstwriter_cli
    writer = MailPstWriter()
    writer._collect_graph_item = AsyncMock(return_value={"subject": "original"})
    monkeypatch.setattr(pstwriter_cli, "convert_to_pst", AsyncMock(return_value=1))
    group = SimpleNamespace(items=[message()], key="g", pst_filename="g.pst")
    result = await writer.write(group, tmp_path)
    assert (result.item_count, result.failed_count) == (1, 0)
    assert list(result.part_counts.values()) == [(1, 1)]
