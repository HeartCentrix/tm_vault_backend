import importlib.util
import io
import json
import os
import sys
import zipfile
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
