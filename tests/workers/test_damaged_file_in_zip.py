"""One stored file that fails its check is left out of the ZIP and named; everything else is delivered."""
import asyncio
import base64
from email import message_from_bytes, policy
import hashlib
import importlib.util
import io
import json
import pathlib
import sys
from types import SimpleNamespace
import zipfile

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "workers/restore-worker"))
import file_export
from mail_export import MailExportOrchestrator
from shared.crypto.framer import DecryptError
from shared.job_outcome import job_outcome
from shared.restore_passes import bind_job, failed_items

_spec = importlib.util.spec_from_file_location("restore_worker_damaged_zip", ROOT / "workers/restore-worker/main.py")
worker = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(worker)

REASON = "stored size/fingerprint mismatch"
GOOD = {"a": b"first file " * 9, "b": b"second file " * 9, "c": b"third file " * 9}


class Storage:
    kind = "seaweedfs"

    def __init__(self, blobs, error=None):
        self.blobs, self.error, self.reads, self.zip = dict(blobs), error, [], bytearray()

    async def download_blob_stream(self, container, path, chunk_size=None):
        self.reads.append(path)
        data = self.blobs.get(path)
        for i in range(0, len(data or b""), 16):
            yield data[i:i + 16]
            if path == "c" and self.error:
                raise self.error

    async def head_blob(self, container, path):
        return {"size": len(self.blobs[path])} if path in self.blobs else None

    async def upload_blob_stream(self, container, path, stream, *args, **kwargs):
        async for block in stream:
            self.zip.extend(block)
        return {"success": True}


def export_files(store, sizes=None):
    items = [SimpleNamespace(id=f"row-{k}", external_id=k, name=f"{k}.docx", folder_path="Plans", item_type="ONEDRIVE_FILE", blob_path=k,
                             backend_id=None, content_size=(sizes or {}).get(k, len(v)), content_checksum=hashlib.sha256(v).hexdigest())
             for k, v in GOOD.items()]
    bind_job("job", None)

    async def run():   # one task: the failed items of the job are bound to it
        result = await file_export.FileExportOrchestrator(
            job_id="job", snapshot_ids=[], items=items, source_container="files", dest_container="exports", parallelism=2, block_size=64,
            shard_manager=SimpleNamespace(get_default_shard=lambda: store, get_shard_by_index=lambda i: store),
            fetch_batch_size=1, export_format="ZIP", missing_policy="skip", max_file_bytes=65536, path_max_len=260, sanitize_chars=":").run()
        return {**result, "failed_items": failed_items()}
    return asyncio.run(run())


@pytest.mark.parametrize("held", [True, False])
@pytest.mark.parametrize("damage, reason", [("byte", REASON), ("short", REASON), ("envelope", REASON), ("missing", "missing in the backup storage")])
def test_three_files_one_damaged_gives_two_and_names_the_third(monkeypatch, damage, reason, held):
    if not held:
        monkeypatch.setattr(file_export, "HELD_BYTES", 0)   # a file too large to hold is checked by a read of its own
    blobs = dict(GOOD)
    if damage == "byte":
        blobs["c"] = blobs["c"][:-1] + b"?"
    elif damage == "short":
        blobs["c"] = blobs["c"][:-1]
    elif damage == "missing":
        del blobs["c"]
    store = Storage(blobs, DecryptError("authentication failed at chunk 0") if damage == "envelope" else None)
    result = export_files(store)
    with zipfile.ZipFile(io.BytesIO(store.zip)) as z:
        assert z.testzip() is None
        assert {n: z.read(n) for n in z.namelist() if n != "_MANIFEST.json"} == {"Plans/a.docx": GOOD["a"], "Plans/b.docx": GOOD["b"]}
        listed = {i["name"]: i for i in json.loads(z.read("_MANIFEST.json"))["items"]}
    assert {n: i["status"] for n, i in listed.items()} == {"a.docx": "success", "b.docx": "success", "c.docx": "failed"}
    assert listed["c.docx"]["error"] == reason and listed["c.docx"]["folder"] == "Plans"
    assert (result["exported_count"], result["failed_count"]) == (2, 1) and result["manifest"]["failed_count"] == 1
    assert worker.decide_restore_terminal_status("EXPORT_ZIP", result).status.value == "PARTIAL"
    outcome = job_outcome(SimpleNamespace(type="EXPORT", status="PARTIAL", result=result))
    assert outcome["summary"] == f"1 of 3 items failed · {reason}"   # the line in Activity gives the reason it has
    (named,) = outcome["failedItems"]
    assert (named["itemId"], named["name"], named["reason"], named["side"]) == ("row-c", "c.docx", reason, "backup")
    assert "providerErrors" not in result   # nobody asked Microsoft


@pytest.mark.parametrize("held, reads", [(True, 3), (False, 6)])
def test_an_intact_zip_is_complete_and_small_files_are_read_once(monkeypatch, held, reads):
    if not held:
        monkeypatch.setattr(file_export, "HELD_BYTES", 0)
    store = Storage(GOOD)
    result = export_files(store)
    assert (result["exported_count"], result["failed_count"], result["failed_items"], len(store.reads)) == (3, 0, [], reads)
    assert worker.decide_restore_terminal_status("EXPORT_ZIP", result).status.value == "COMPLETED"


def test_a_storage_outage_is_no_damaged_file():
    with pytest.raises(ConnectionResetError):   # the whole export fails and can be repeated
        export_files(Storage(GOOD, ConnectionResetError(104, "reset")))


def test_a_file_whose_size_was_never_recorded_is_not_called_damaged():
    assert export_files(Storage(GOOD), {"a": None})["exported_count"] == 3


@pytest.mark.parametrize("export_format", ["ZIP", "ORIGINAL"])
def test_a_file_of_a_sharepoint_list_is_read_from_the_container_the_backup_wrote_it_to(export_format):
    """Site pages, theme and web part files: the backup keeps them in the "sharepoint" container, library files (FILE) in "files"."""
    from shared.azure_storage import azure_storage_manager
    tenant = "2528dcb5-9441-5a5f-b7df-244904ec2943"
    files, sharepoint = (azure_storage_manager.get_container_name(tenant, w) for w in ("files", "sharepoint"))

    class Containers(Storage):
        async def download_blob_stream(self, container, path, chunk_size=None):
            if (container, path) in self.blobs:
                yield self.blobs[container, path]

        async def head_blob(self, container, path):
            return {"size": len(self.blobs[container, path])} if (container, path) in self.blobs else None

    rows = [("Home.aspx", "SHAREPOINT_FILE", sharepoint), ("Plan.docx", "FILE", files)][:1 if export_format == "ORIGINAL" else 2]
    store = Containers({(container, name): name.encode() * 9 for name, _, container in rows})
    items = [SimpleNamespace(id=name, external_id=name, name=name, folder_path="Site", item_type=kind, blob_path=name, backend_id=None, tenant_id=tenant,
                             content_size=len(name) * 9, content_checksum=hashlib.sha256(name.encode() * 9).hexdigest()) for name, kind, _ in rows]
    bind_job("job", None)
    result = asyncio.run(file_export.FileExportOrchestrator(
        job_id="job", snapshot_ids=[], items=items, source_container=files, dest_container="exports", parallelism=2, block_size=64,
        shard_manager=SimpleNamespace(get_default_shard=lambda: store, get_shard_by_index=lambda i: store),
        fetch_batch_size=1, export_format=export_format, missing_policy="skip", max_file_bytes=65536, path_max_len=260, sanitize_chars=":").run())
    if export_format == "ORIGINAL":
        assert (result["source_container"], result["source_blob_path"]) == (sharepoint, "Home.aspx")
        return
    with zipfile.ZipFile(io.BytesIO(store.zip)) as z:
        assert {n: z.read(n) for n in z.namelist() if n != "_MANIFEST.json"} == {"Site/Home.aspx": b"Home.aspx" * 9, "Site/Plan.docx": b"Plan.docx" * 9}
    assert (result["exported_count"], result["failed_count"]) == (2, 0)


@pytest.mark.parametrize("damage", ["byte", "json", "oversize"])
def test_a_damaged_mail_inside_a_mail_is_left_out_and_the_outer_mail_delivered(monkeypatch, damage):
    nested = json.dumps({"subject": "Inner", "body": {"contentType": "text", "content": "inner text"}}).encode()
    stored = {"byte": nested[:-1] + b" ", "json": b"{not json", "oversize": nested}[damage]
    if damage == "oversize":
        monkeypatch.setenv("PST_MAX_ATTACHMENT_BYTES", "10")
    mail = SimpleNamespace(
        id="row-1", name="Outer", folder_path="Inbox", external_id="m1", blob_path=None, attachment_blob_paths=[],
        extra_data={"raw": {"subject": "Outer", "body": {"contentType": "text", "content": "outer text"}}},
        _email_attachment_items=[SimpleNamespace(
            name="Inner.eml", blob_path=None, content_size=len(nested), content_checksum=hashlib.sha256(nested if damage == "byte" else stored).hexdigest(),
            extra_data={"attachment_kind": "#microsoft.graph.itemAttachment", "inline_b64": base64.b64encode(stored).decode()})])
    mail._email_attachment_items[0].content_size = len(stored)
    store = Storage({})
    bind_job("job", None)

    async def run():
        result = await MailExportOrchestrator(
            job_id="job", snapshot_ids=[], items=[mail], shard=store, source_container="mail", dest_container="exports", parallelism=1,
            split_bytes=10**6, block_size=256, fetch_batch_size=1, queue_maxsize=1, format="EML", include_attachments=True).run()
        return result, failed_items()
    result, named = asyncio.run(run())
    with zipfile.ZipFile(io.BytesIO(store.zip)) as z:
        (name,) = [n for n in z.namelist() if n != "_MANIFEST.json"]
        eml = message_from_bytes(z.read(name), policy=policy.default)
        (row,) = json.loads(z.read("_MANIFEST.json"))["items"]
    why = {"byte": REASON, "json": "stored content is not readable", "oversize": "over the size limit of this export"}[damage]
    assert "outer text" in eml.get_body().get_content()
    (note,) = eml.iter_attachments()
    assert note.get_filename() == "Inner.eml.txt" and note.get_content().strip() == f"Attachment 'Inner.eml' is missing: {why}."
    assert row["status"] == "partial" and row["error"] == f"left out: Inner.eml ({why})"
    assert (result["exported_count"], result["failed_count"]) == (1, 1)
    assert [(i["name"], i["reason"]) for i in named] == [("Outer", row["error"])]
