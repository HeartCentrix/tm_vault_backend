"""Regression tests for streaming PST export group-flush accounting.

Pins the incident where ``completed_keys`` (the crash-resume set) also
acted as the live skip-filter: the moment a group hit the mid-stream
flush threshold it was marked completed, and every later item streamed
for that group was silently dropped — a 10k-item Inbox exported as a
1000-message PST with job status 'done' and failed=0.

Pinned behavior (not implementation):
  * every streamed item of a group larger than the flush threshold is
    written — none silently dropped, none double-written on the happy path;
  * each mid-stream flush emits a distinct PST filename (blob keys and
    ZIP member names are derived from it, so a collision overwrites an
    earlier part);
  * the crash-resume checkpoint marks a group completed only once its
    stream is exhausted — resuming after a mid-stream crash must re-export
    the group's remaining items rather than skip them.

restore-worker has a hyphen in its dir, so modules are imported by
putting the worker dir on sys.path (same trick the worker itself uses).
"""
from __future__ import annotations

import asyncio
import json
import pathlib
import sys
from types import SimpleNamespace

import pytest

_WORKER_DIR = pathlib.Path(__file__).resolve().parents[2] / "workers" / "restore-worker"
if str(_WORKER_DIR) not in sys.path:
    sys.path.insert(0, str(_WORKER_DIR))

import pst_export  # noqa: E402


class _FakeWriteResult:
    def __init__(self, item_count, path):
        self.item_count = item_count
        self.failed_count = 0
        self.skipped_count = 0
        self.pst_paths = [path]
        self.part_counts = {path: (item_count, 0)}


class _RecordingWriter:
    """Stands in for MailPstWriter; records what each flush was asked
    to write."""

    calls: list = []  # (pst_filename, [external_id, ...])

    async def write(self, group, workdir, split_gb, shard, source_container):
        type(self).calls.append(
            (group.pst_filename, [it.external_id for it in group.items])
        )
        path = workdir / group.pst_filename
        path.write_text(json.dumps([i.external_id for i in group.items]))
        return _FakeWriteResult(len(group.items), path)


@pytest.fixture(autouse=True)
def storage(monkeypatch):
    import mail_export
    from shared import azure_storage

    state = SimpleNamespace(blobs={}, members=[], failures=[], manifest=None)

    async def upload(*, blob_path, file_path, **kwargs):
        if state.failures and state.failures.pop(0):
            return {"success": False, "error": "simulated upload failure"}
        state.blobs[blob_path] = pathlib.Path(file_path).read_bytes()
        return {"success": True}

    async def archive(*, members, manifest_bytes, **kwargs):
        members = list(members)
        state.members = [state.blobs[member[2]] for member in members]
        assert all(len(data) == member[4] for data, member in zip(state.members, members))
        state.manifest = json.loads(manifest_bytes())

    monkeypatch.setattr(azure_storage, "upload_blob_with_retry_from_file", upload)
    monkeypatch.setattr(mail_export, "stream_zip_to_block_blob", archive)
    return state


def _mk_item(i: int):
    return SimpleNamespace(
        item_type="EMAIL",
        snapshot_id="snap0001",
        external_id=f"msg-{i:04d}",
        folder_path="Inbox",
        name=f"msg {i}",
        blob_path=None,
    )


def _mk_orchestrator(items, checkpoints, tmp_path, batch_size=5):
    async def stream():
        for start in range(0, len(items), batch_size):
            yield items[start:start + batch_size]

    async def checkpoint_saver(cp):
        checkpoints.append(cp)

    orch = pst_export.PstExportOrchestrator(
        job_id="test-job",
        items=[],
        spec={"pstGranularity": "MAILBOX"},
        storage_shard=object(),  # pre-resolved → no azure_storage_manager lookup
        dest_container="exports",
        source_container="backup-email-test",
        tenant_id="",  # rate limiter no-ops on empty scope key
        checkpoint_saver=checkpoint_saver,
        item_stream_factory=stream,
    )
    orch.workdir = tmp_path / "pst-work"
    return orch


def test_group_larger_than_flush_threshold_exports_every_item(
    monkeypatch, tmp_path,
):
    monkeypatch.setenv("PST_GROUP_FLUSH_AT", "10")
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    monkeypatch.setattr(_RecordingWriter, "calls", [])

    items = [_mk_item(i) for i in range(25)]
    checkpoints: list = []
    orch = _mk_orchestrator(items, checkpoints, tmp_path)

    result = asyncio.run(orch.run())

    written = [ext for _, exts in _RecordingWriter.calls for ext in exts]
    # Every streamed item written exactly once — the pre-fix behavior
    # dropped everything after the first flush (10 written, 15 lost).
    assert sorted(written) == sorted(it.external_id for it in items)
    assert result["item_counts_by_type"] == {"EMAIL": 25}
    assert result["failed_counts_by_type"].get("EMAIL", 0) == 0
    assert result["items_processed"] == 25

    # Multiple flushes happened and every part got a distinct filename
    # (same name ⇒ same blob key ⇒ earlier part overwritten).
    filenames = [fn for fn, _ in _RecordingWriter.calls]
    assert len(filenames) >= 2
    assert len(set(filenames)) == len(filenames)


def test_checkpoint_marks_group_completed_only_after_stream_end(
    monkeypatch, tmp_path,
):
    monkeypatch.setenv("PST_GROUP_FLUSH_AT", "10")
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    monkeypatch.setattr(_RecordingWriter, "calls", [])

    items = [_mk_item(i) for i in range(25)]
    checkpoints: list = []
    orch = _mk_orchestrator(items, checkpoints, tmp_path)

    asyncio.run(orch.run())

    assert len(checkpoints) >= 2
    # Mid-stream flush checkpoints must NOT claim the group is done —
    # a crash-resume trusting them would skip the rest of the mailbox.
    for cp in checkpoints[:-1]:
        assert cp["completed_keys"] == []
    # After the final flush the group is resumable-complete.
    assert len(checkpoints[-1]["completed_keys"]) == 1


def test_small_group_keeps_clean_single_filename(monkeypatch, tmp_path):
    """Healthy path: a group under the threshold flushes once with its
    original (un-suffixed) filename."""
    monkeypatch.setenv("PST_GROUP_FLUSH_AT", "10")
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    monkeypatch.setattr(_RecordingWriter, "calls", [])

    items = [_mk_item(i) for i in range(4)]
    checkpoints: list = []
    orch = _mk_orchestrator(items, checkpoints, tmp_path)

    result = asyncio.run(orch.run())

    assert result["item_counts_by_type"] == {"EMAIL": 4}
    assert len(_RecordingWriter.calls) == 1
    filename = _RecordingWriter.calls[0][0]
    assert filename.endswith("-mail.pst")
    assert "part" not in filename


# ---------------------------------------------------------------------------
# TM-10: the writer no longer caps a PST at 400 blocks, so a mailbox should
# land in ONE PST (Outlook-style parts only past a large size threshold).
# Flushes are bounded by bytes, not by a small item count.
# ---------------------------------------------------------------------------

def test_default_flush_keeps_a_large_mailbox_in_one_pst(monkeypatch, tmp_path):
    for var in ("PST_GROUP_FLUSH_AT", "PST_GROUP_FLUSH_BYTES",
                "PST_TOTAL_ACCUMULATED_CAP", "PST_TOTAL_ACCUMULATED_BYTES"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    monkeypatch.setattr(_RecordingWriter, "calls", [])

    items = [_mk_item(i) for i in range(12_700)]
    orch = _mk_orchestrator(items, [], tmp_path, batch_size=500)
    result = asyncio.run(orch.run())

    assert result["item_counts_by_type"] == {"EMAIL": 12_700}
    assert len(_RecordingWriter.calls) == 1
    assert "part" not in _RecordingWriter.calls[0][0]


def test_flush_is_bounded_by_accumulated_bytes(monkeypatch, tmp_path):
    monkeypatch.setenv("PST_GROUP_FLUSH_BYTES", str(10 * 1024 * 1024))
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    monkeypatch.setattr(_RecordingWriter, "calls", [])

    items = [_mk_item(i) for i in range(10)]
    for it in items:
        it.content_size = 4 * 1024 * 1024  # 10 x 4 MB → parts of <= ~12 MB
    orch = _mk_orchestrator(items, [], tmp_path)
    result = asyncio.run(orch.run())

    assert result["item_counts_by_type"] == {"EMAIL": 10}
    written = [ext for _, exts in _RecordingWriter.calls for ext in exts]
    assert sorted(written) == sorted(it.external_id for it in items)
    assert len(_RecordingWriter.calls) >= 3


def test_split_threshold_defaults_to_20_gb_and_is_configurable(monkeypatch, tmp_path):
    monkeypatch.delenv("PST_SPLIT_GB", raising=False)
    assert _mk_orchestrator([], [], tmp_path).split_gb == 20.0
    monkeypatch.setenv("PST_SPLIT_GB", "50")
    assert _mk_orchestrator([], [], tmp_path).split_gb == 50.0


def _resume(items, tmp_path, cp):
    async def load():
        return json.loads(json.dumps(cp))

    orch = _mk_orchestrator(items, [], tmp_path)
    orch.checkpoint_loader = load
    return asyncio.run(orch.run())


@pytest.mark.parametrize("count", [6, 7])
def test_crash_resume_uses_whole_groups_and_restores_counts(monkeypatch, tmp_path, storage, count):
    monkeypatch.setenv("PST_GROUP_FLUSH_AT", "3")
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    monkeypatch.setattr(_RecordingWriter, "calls", [])
    items = [_mk_item(i) for i in range(count)]
    checkpoints = []
    asyncio.run(_mk_orchestrator(items, checkpoints, tmp_path).run())
    for cp in [checkpoints[0], checkpoints[-1]]:
        _RecordingWriter.calls.clear()
        result = _resume(items, tmp_path, cp)
        assert [i for part in storage.members for i in json.loads(part)] == [i.external_id for i in items]
        assert result["item_counts_by_type"] == storage.manifest["item_counts_by_type"] == {"EMAIL": count}
        assert result["items_processed"] == count
        if cp is checkpoints[-1]:
            assert not _RecordingWriter.calls


def test_attachments_the_backup_never_had_are_counted_once_also_after_a_crash(monkeypatch, tmp_path):
    class Gaps(_RecordingWriter):
        async def write(self, group, workdir, **kwargs):
            result = await super().write(group, workdir, **kwargs)
            result.part_counts = {path: (n, 1) for path, (n, _) in result.part_counts.items()}
            return result

    monkeypatch.setattr(pst_export, "MailPstWriter", Gaps)
    items, checkpoints = [_mk_item(i) for i in range(3)], []
    first = asyncio.run(_mk_orchestrator(items, checkpoints, tmp_path).run())
    for result in (first, _resume(items, tmp_path, checkpoints[-1])):
        assert result["status"] == "done" and result["messages_with_skipped_attachments"] == 1
        assert not any(result["failed_counts_by_type"].values())
    older = {k: v for k, v in checkpoints[-1].items() if k != "attachment_gaps"}   # written by the build before
    assert _resume(items, tmp_path, older)["messages_with_skipped_attachments"] == 0


def test_early_upload_failure_keeps_group_retryable(monkeypatch, tmp_path, storage):
    monkeypatch.setenv("PST_GROUP_FLUSH_AT", "2")
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    items = [_mk_item(i) for i in range(5)]
    checkpoints = []
    storage.failures = [True]
    result = asyncio.run(_mk_orchestrator(items, checkpoints, tmp_path).run())
    assert result["status"] == "done_with_errors"
    assert result["item_counts_by_type"] == {"EMAIL": 3}
    assert result["failed_counts_by_type"] == {"EMAIL": 2}
    assert not checkpoints[-1]["completed_keys"]
    result = _resume(items, tmp_path, checkpoints[-1])
    assert result["status"] == "done"
    assert [i for part in storage.members for i in json.loads(part)] == [i.external_id for i in items]


def test_multipart_mailboxes_with_same_label_do_not_overwrite(monkeypatch, tmp_path, storage):
    monkeypatch.setenv("PST_GROUP_FLUSH_AT", "2")
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    items = [_mk_item(i) for i in range(6)]
    for i in items[3:]:
        i.snapshot_id = "snap0001-also"
    checkpoints = []
    result = asyncio.run(_mk_orchestrator(items, checkpoints, tmp_path).run())
    assert len(set(result["pst_files"])) == 4
    for cp in checkpoints[-2:]:
        result = _resume(items, tmp_path, cp)
        assert sorted(i for part in storage.members for i in json.loads(part)) == [i.external_id for i in items]
        assert result["item_counts_by_type"] == {"EMAIL": 6}


def test_real_converter_split_retry_and_readback(monkeypatch, tmp_path, storage, pst_convert):
    from tests.workers.test_pstwriter_scale import _msg, _read, _walk

    monkeypatch.setenv("PSTWRITER_CLI", pst_convert)
    monkeypatch.setenv("PST_GROUP_FLUSH_AT", "5")
    items = [_mk_item(i) for i in range(12)]
    for i, item in enumerate(items):
        item.extra_data = {"raw": _msg(i, "Inbox")}
    checkpoints = []
    orch = _mk_orchestrator(items, checkpoints, tmp_path)
    orch.split_gb = 10000 / 1024**3  # two messages per writer part
    storage.failures = [False, True]
    result = asyncio.run(orch.run())
    assert result["status"] == "done_with_errors"
    assert result["failed_counts_by_type"] == {"EMAIL": 2}
    assert result["item_counts_by_type"] == {"EMAIL": 10}
    assert result["pst_count"] == 6
    result = _resume(items, tmp_path, checkpoints[-1])
    assert result["status"] == "done"
    assert result["pst_count"] == 3
    subjects = []
    for i, data in enumerate(storage.members):
        path = tmp_path / f"download-{i}.pst"
        path.write_bytes(data)
        f = _read(path)
        try:
            subjects.extend(msg.subject for _, msg in _walk(f.root_folder))
        finally:
            f.close()
    assert sorted(subjects) == sorted(item.extra_data["raw"]["subject"] for item in items)


def test_legacy_checkpoint_rebuilds_ambiguous_parts(monkeypatch, tmp_path, storage):
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    items = [_mk_item(i) for i in range(3)]
    old = {"completed_keys": [["snap0001", "EMAIL"]],
           "pst_blobs": [{"filename": "partial.pst", "blob_path": "stale"}]}
    result = _resume(items, tmp_path, old)
    assert result["status"] == "done"
    assert json.loads(storage.members[0]) == [i.external_id for i in items]


def test_estimated_size_includes_attachments_before_flushing(monkeypatch, tmp_path):
    monkeypatch.setenv("PST_GROUP_FLUSH_BYTES", "100")
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    monkeypatch.setattr(_RecordingWriter, "calls", [])
    items = [_mk_item(i) for i in range(4)]
    orch = _mk_orchestrator(items, [], tmp_path)
    # An oversized item must travel by itself, with its attachment intact.
    for item, size in zip(items, [40, 70, 130, 10]):
        item.content_size = 10
        orch.attachment_index[item.external_id] = [SimpleNamespace(content_size=size)]
    result = asyncio.run(orch.run())
    assert result["item_counts_by_type"] == {"EMAIL": 4}
    assert [len(ids) for _, ids in _RecordingWriter.calls] == [1, 1, 1, 1]


def test_series_folds_across_batches_and_flush_boundaries(monkeypatch, tmp_path, storage, pst_convert):
    from tests.workers.test_pst_recurrence import (
        LID_APPT_RECUR, WEEKLY, _mins, _one_appointment, _prop, decode_recur,
    )

    monkeypatch.setenv("PSTWRITER_CLI", pst_convert)
    monkeypatch.setenv("PST_GROUP_FLUSH_AT", "1")
    master = dict(WEEKLY)
    exception, = master.pop("_exceptions")
    children = [
        {"id": f"o{i}", "type": "occurrence", "seriesMasterId": master["id"],
         "originalStart": value} for i, value in enumerate(master.pop("_occurrences"))
    ]
    events = [exception, master, *children]
    items = [
        SimpleNamespace(item_type="CALENDAR_EVENT", snapshot_id="snap0001",
                        external_id=raw["id"], extra_data={"raw": raw}, folder_path="Calendar")
        for raw in events
    ]
    checkpoints = []
    result = asyncio.run(_mk_orchestrator(items, checkpoints, tmp_path, batch_size=1).run())
    assert result["status"] == "done"
    assert result["items_processed"] == len(items)
    assert result["skipped_counts_by_type"] == {"CALENDAR_EVENT": len(items) - 1}
    assert len(storage.members) == 1
    pst = tmp_path / "calendar.pst"
    pst.write_bytes(storage.members[0])
    f, appointments = _one_appointment(pst)
    try:
        appointment, = appointments
        recurrence = decode_recur(_prop(appointment, LID_APPT_RECUR))
        assert recurrence["modified"] == [_mins(2024, 3, 12)]
        assert recurrence["deleted"] == [_mins(2024, 3, 11), _mins(2024, 3, 18)]
    finally:
        f.close()
    resumed = _resume(items, tmp_path, checkpoints[-1])
    assert resumed["skipped_counts_by_type"] == result["skipped_counts_by_type"]


def test_cancel_staging_does_not_seal_partial_groups(monkeypatch, tmp_path, storage):
    monkeypatch.setattr(pst_export, "CANCEL_CHECK_INTERVAL", 2)
    monkeypatch.setenv("PST_GROUP_FLUSH_AT", "1")
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    items = [_mk_item(0)] + [
        SimpleNamespace(item_type="CALENDAR_EVENT", snapshot_id="snap0001",
                        extra_data={"raw": {"seriesMasterId": "m1"}}) for _ in range(3)
    ]
    checkpoints = []
    orch = _mk_orchestrator(items, checkpoints, tmp_path, batch_size=1)

    async def cancel():
        return True

    orch.cancel_check = cancel
    result = asyncio.run(orch.run())
    assert result["status"] == "cancelled"
    assert checkpoints and all(not cp["completed_keys"] for cp in checkpoints)
    assert not list(tmp_path.iterdir())


def test_identical_message_ids_keep_their_mailboxes_attachments(monkeypatch, tmp_path, storage):
    monkeypatch.setattr(pst_export, "MailPstWriter", _RecordingWriter)
    items = [_mk_item(1), _mk_item(1)]
    orch = _mk_orchestrator(items, [], tmp_path, batch_size=1)
    for item, owner in zip(items, ("first", "second")):
        item.snapshot_id = owner
        item._export_resource_id = owner
        attachment = SimpleNamespace(item_type="EMAIL_ATTACHMENT", _export_resource_id=owner,
                                     name=owner, content_size=12)
        key = pst_export.export_mail_key(attachment, item.external_id)
        orch.attachment_index.setdefault(key, []).append(attachment)
    result = asyncio.run(orch.run())
    assert result["item_counts_by_type"] == {"EMAIL": 2}
    assert [[a.name for a in i._email_attachment_items] for i in items] == [["first"], ["second"]]
