import asyncio
import importlib.util
import io
import json
import os
import sys
import zipfile
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")


async def test_typed_sharepoint_zip_member_preserves_fields_without_reading_stub_blob(monkeypatch):
    path = Path(__file__).resolve().parents[2] / "workers" / "restore-worker" / "file_export.py"
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location("test_sharepoint_file_export", path)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)

    class Shard:
        async def list_blobs(self, container):
            yield "snapshot/list:1"

    typed = SimpleNamespace(
        item_type="SHAREPOINT_LIST_ITEM", external_id="list:1", snapshot_id="snapshot",
        name="Invoice", folder_path="Site/Invoices", blob_path=None,
        extra_data={"typed_list_item": True, "fields_raw": {"Amount": 7, "Open": False},
                    "columns": {"Amount": "7", "Open": "No"}},
    )
    missing_library_file = SimpleNamespace(
        item_type="SHAREPOINT_LIST_ITEM", external_id="library:2", snapshot_id="snapshot",
        name="Missing.docx", folder_path="Site/Documents", blob_path=None,
        extra_data={"template": "documentlibrary", "fields_raw": {"Amount": 8}},
    )
    result = await module.FileFolderExportTask(
        folder_name="Site", items=[typed, missing_library_file], shard=Shard(),
        source_container="files", dest_container="exports", missing_policy="skip",
        max_file_bytes=1024, path_max_len=240, sanitize_chars="", manifest=None,
    ).run()
    assert result.exported_count == 1
    [(arcname, content)] = result.produced_members
    assert arcname == "Site/Invoices/Invoice.json"
    assert json.loads(content) == {
        "fields": {"Amount": 7, "Open": False},
        "columns": {"Amount": "7", "Open": "No"},
    }
    assert [item["id"] for item in result.failed_items] == ["library:2"]


class Store:
    """Objects by (container, path). One that is not there reads as nothing, like the real stores."""
    kind, shard_index = "seaweedfs", 0

    def __init__(self, tenant):
        self.objects, self.tenant = {}, tenant

    def put(self, workload, path, content):
        from shared.azure_storage import azure_storage_manager
        self.objects[azure_storage_manager.get_container_name(self.tenant, workload), path] = content

    def get_shard_by_index(self, index):
        return self

    def get_default_shard(self):
        return self

    async def head_blob(self, container, path):
        content = self.objects.get((container, path))
        return None if content is None else {"size": len(content)}

    async def download_blob_stream(self, container, path, chunk_size=None):
        if self.objects.get((container, path)):
            yield self.objects[container, path]

    async def upload_blob_stream(self, container, path, chunks, *args, **kwargs):
        self.objects[container, path] = b"".join([c async for c in chunks])
        return {"success": True}


async def _export(monkeypatch, store, rows, fmt="ZIP"):
    """The export the restore worker runs for a site download: its result, the ZIP's files, its manifest."""
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "workers" / "restore-worker"))
    from file_export import FileExportOrchestrator
    from shared import restore_passes
    from shared.azure_storage import azure_storage_manager
    restore_passes.bind_job("job", None)
    result = await FileExportOrchestrator(
        job_id="job", snapshot_ids=["snapshot"], items=rows, shard_manager=store,
        source_container=azure_storage_manager.get_container_name(store.tenant, "files"), dest_container="exports",
        parallelism=2, block_size=1024, fetch_batch_size=10, export_format=fmt, missing_policy="skip",
        max_file_bytes=10 ** 9, path_max_len=240, sanitize_chars="").run()
    if result["output_mode"] != "zip":
        return result, None, None
    with zipfile.ZipFile(io.BytesIO(store.objects["exports", result["blob_path"]])) as z:
        files = {n: z.read(n) for n in z.namelist()}
    return result, files, json.loads(files.pop("_MANIFEST.json"))


def _file(store, item_type, name, size):
    return SimpleNamespace(id=f"row-{name}", tenant_id=store.tenant, snapshot_id="snapshot", item_type=item_type,
                           external_id=f"id-{name}", name=name, folder_path="Site", blob_path=f"b/{name}",
                           content_size=size, extra_data={})


async def test_site_download_holds_the_files_of_lists_and_of_libraries(monkeypatch):
    """The backup writes files of lists (pages, themes, web parts) to "sharepoint", files of libraries to "files"."""
    store = Store(str(uuid4()))
    store.put("sharepoint", "b/Home.aspx", b"<page>")
    store.put("files", "b/Plan.docx", b"PLAN")
    result, files, _ = await _export(monkeypatch, store, [
        _file(store, "SHAREPOINT_FILE", "Home.aspx", 6), _file(store, "FILE", "Plan.docx", 4)])
    assert files == {"Site/Home.aspx": b"<page>", "Site/Plan.docx": b"PLAN"}
    assert (result["exported_count"], result["failed_count"]) == (2, 0)


@pytest.mark.parametrize("kind,workload", [("CHAT_ATTACHMENT", "teams"), ("TEAMS_MESSAGE", "teams"), ("GROUP_MAILBOX_POST", "group-mailbox"),
                                           ("GROUP_MEMBER", "entra")])
async def test_a_row_is_read_from_the_container_of_its_kind(monkeypatch, kind, workload):
    store = Store(str(uuid4()))
    store.put(workload, "b/thing.bin", b"DATA")
    _, files, _ = await _export(monkeypatch, store, [_file(store, kind, "thing.bin", 4)])
    assert files == {"Site/thing.bin": b"DATA"}


async def test_single_file_of_a_list_is_streamed_from_its_own_container(monkeypatch):
    store = Store(str(uuid4()))
    store.put("sharepoint", "b/Home.aspx", b"<page>")
    result, _, _ = await _export(monkeypatch, store, [_file(store, "SHAREPOINT_FILE", "Home.aspx", 6)], "ORIGINAL")
    assert result["output_mode"] == "raw_single"
    assert (result["source_container"], result["source_blob_path"]) in store.objects


async def test_a_file_the_storage_does_not_have_is_failed_and_named_not_exported_empty(monkeypatch):
    from shared.restore_passes import failed_items
    store = Store(str(uuid4()))
    store.put("files", "b/Plan.docx", b"PLAN")
    store.put("files", "b/empty.txt", b"")
    result, files, manifest = await _export(monkeypatch, store, [
        _file(store, "FILE", "Plan.docx", 4), _file(store, "FILE", "gone.docx", 9), _file(store, "FILE", "empty.txt", 0)])
    assert files["Site/Plan.docx"] == b"PLAN" and files["Site/empty.txt"] == b""   # a file that is empty is no failure
    assert (result["exported_count"], result["failed_count"]) == (2, 1)
    assert [i["name"] for i in failed_items()] == ["gone.docx"]
    assert {i["name"]: i["status"] for i in manifest["items"]} == {
        "Plan.docx": "success", "gone.docx": "failed", "empty.txt": "success"}


async def test_a_single_file_the_storage_does_not_have_is_failed(monkeypatch):
    store = Store(str(uuid4()))
    result, _, _ = await _export(monkeypatch, store, [_file(store, "FILE", "gone.docx", 9)], "ORIGINAL")
    assert (result["exported_count"], result["failed_count"]) == (0, 1)


def _template(store, name, **more):
    """A file of the site definition as the backup stores it: Microsoft lists it and answers 404 for its content."""
    row = _file(store, "SHAREPOINT_LIST_ITEM", name, 710)
    row.blob_path, row.extra_data = None, {"list_name": "Web Part Gallery", "ghosted": True,
                                        "file": {"Length": "710", "CustomizedPageStatus": 1}, **more}
    return row


async def test_a_template_microsoft_hands_out_without_content_is_a_note_not_a_failure(monkeypatch):
    """VisioWebAccess.dwp made every download of a site PARTIAL, with "Item failure reason unavailable" (2026-12-23)."""
    from shared.restore_passes import failed_items
    store = Store(str(uuid4()))
    store.put("files", "b/Plan.docx", b"PLAN")
    result, files, manifest = await _export(monkeypatch, store, [
        _file(store, "FILE", "Plan.docx", 4), _template(store, "VisioWebAccess.dwp")])
    assert files == {"Site/Plan.docx": b"PLAN"}
    assert (result["exported_count"], result["failed_count"], failed_items()) == (1, 0, [])
    [note] = result["manual_actions"]
    assert "VisioWebAccess.dwp" in note and "Microsoft" in note
    assert {i["name"]: i["status"] for i in manifest["items"]} == {"Plan.docx": "success", "VisioWebAccess.dwp": "no_content"}


@pytest.mark.parametrize("row", [
    pytest.param({"ghosted": False}, id="not marked"),
    pytest.param({"file": {"Length": "710", "CustomizedPageStatus": 2}}, id="customized"),      # rows of older builds
    pytest.param({"file": {"Length": "710"}}, id="not said"),
    pytest.param({"file": None}, id="no metadata"),
])
async def test_a_file_that_was_never_stored_is_failed_and_named_with_its_reason(monkeypatch, row):
    from shared.restore_passes import failed_items
    store = Store(str(uuid4()))
    store.put("files", "b/Plan.docx", b"PLAN")
    result, _, _ = await _export(monkeypatch, store, [
        _file(store, "FILE", "Plan.docx", 4), _template(store, "Missing.docx", **row)])
    assert (result["exported_count"], result["failed_count"], result["manual_actions"]) == (1, 1, [])
    assert [(i["name"], i["reason"]) for i in failed_items()] == [("Missing.docx", "its content is not in the backup")]


async def test_a_template_the_backup_has_content_for_is_handed_out(monkeypatch):
    store = Store(str(uuid4()))
    row = _template(store, "VisioWebAccess.dwp")
    row.blob_path = "b/VisioWebAccess.dwp"
    store.put("sharepoint", row.blob_path, b"x" * 710)
    result, files, _ = await _export(monkeypatch, store, [row])
    assert files == {"Site/VisioWebAccess.dwp": b"x" * 710} and result["manual_actions"] == []


def _restore_main(monkeypatch):
    path = Path(__file__).resolve().parents[2] / "workers" / "restore-worker" / "main.py"
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location("rw_templates", path)
    main = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, main)
    spec.loader.exec_module(main)
    return main


async def test_the_download_job_says_which_templates_it_left_out(monkeypatch):
    main = _restore_main(monkeypatch)
    import group_post_export
    from shared.azure_storage import azure_storage_manager
    store = Store(str(uuid4()))
    store.put("files", "b/Plan.docx", b"PLAN")

    async def same(session, items):
        return items

    async def ensure_container(_):
        pass
    monkeypatch.setattr(group_post_export, "with_attachments", same)
    store.ensure_container = ensure_container
    for name in ("get_default_shard", "get_shard_by_index", "get_shard_for_resource"):
        monkeypatch.setattr(azure_storage_manager, name, lambda *_: store)
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id, worker._export_semaphore, worker._export_wait_marker = "test", asyncio.Semaphore(1), lambda _: None
    result = await worker.export_as_zip(None, [_file(store, "FILE", "Plan.docx", 4), _template(store, "VisioWebAccess.dwp")],
                                        {"jobId": "job", "snapshotIds": ["snapshot"]}, {"exportFormat": "ZIP"})
    assert (result["exported_count"], result["failed_count"]) == (1, 0)
    assert "VisioWebAccess.dwp" in result["manual_actions"][0]


@pytest.mark.parametrize("kind", ["IN_PLACE", "CROSS_RESOURCE", "only templates"])
async def test_a_restore_leaves_templates_without_content_out_and_says_so(monkeypatch, kind):
    main = _restore_main(monkeypatch)
    store = Store(str(uuid4()))
    rows = [_template(store, "VisioWebAccess.dwp")] + ([] if kind == "only templates" else [_file(store, "FILE", "Plan.docx", 4)])
    job = SimpleNamespace(status=main.JobStatus.QUEUED, progress_pct=0, created_at=None)

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        async def get(self, *_):
            return job

        async def commit(self):
            pass
        rollback = commit
    worker = main.RestoreWorker.__new__(main.RestoreWorker)
    worker.worker_id, worker.semaphore = "test", asyncio.Semaphore(1)
    seen, ended = [], []

    async def fetch(*_, **__):
        return rows

    async def restore(session, items, message, spec):
        seen.extend(i.name for i in items)
        main.item_noted("file(s) of a kind", "a.txt")
        return {"restored_count": len(items), "failed_count": 0}

    async def status(session, job_id, state, result=None, error_message=None):
        ended.append((state.value, (result or {}).get("manual_actions"), error_message))

    async def quiet(*_, **__):
        return None
    monkeypatch.setattr(main, "async_session_factory", Session)
    worker.fetch_snapshot_items, worker.update_job_status, worker.log_audit_event = fetch, status, quiet
    worker.restore_in_place = worker.restore_cross_resource = restore

    async def failure(session, job_id, error, **_):
        ended.append(("FAILED", None, str(error)))
        return True
    worker.handle_restore_failure = failure
    with pytest.raises(ValueError) if kind == "only templates" else nullcontext():      # the job is saved, then raised to the log
        await worker.process_restore_message({"jobId": str(uuid4()), "restoreType": "IN_PLACE" if kind == "only templates" else kind})
    state, notes, error = ended[-1]
    if kind == "only templates":      # nothing to restore: the reason is the note
        assert (seen, state) == ([], "FAILED") and "VisioWebAccess.dwp" in error
    else:
        assert (seen, state) == (["Plan.docx"], "COMPLETED")
        assert "VisioWebAccess.dwp" in notes[0] and "Microsoft" in notes[0]
        assert notes[1:] == ["1 file(s) of a kind: a.txt."]      # what a handler left out without a failure
