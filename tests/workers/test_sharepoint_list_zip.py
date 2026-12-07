import importlib.util
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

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
