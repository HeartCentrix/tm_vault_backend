"""\"Download all\" with PST files: a stored message or file that is not in the storage is failed and named, as in the ZIP
download. The file was in the ZIP with 0 bytes and nothing said so; the message was only counted."""
import io
import itertools
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from uuid import uuid4
import zipfile

import pytest

from tests.workers.test_sharepoint_list_zip import Store, _file

_WORKER_DIR = Path(__file__).resolve().parents[2] / "workers" / "restore-worker"
if str(_WORKER_DIR) not in sys.path:
    sys.path.insert(0, str(_WORKER_DIR))


@pytest.fixture
def download(monkeypatch, tmp_path):
    from shared import azure_storage, pstwriter_cli, restore_passes
    store = Store(str(uuid4()))

    async def convert(kind, chunk, path, workdir=None):
        if any(m["subject"] == "too big" for m in chunk):
            raise pstwriter_cli.PstWriterCliError("subnode overflow")
        path.write_bytes(json.dumps([m["subject"] for m in chunk]).encode())
        return len(chunk)

    async def upload(container_name, blob_path, file_path, shard, **kwargs):
        store.objects[container_name, blob_path] = Path(file_path).read_bytes()
        return {"success": True}
    import pst_export
    monkeypatch.setattr(pstwriter_cli, "convert_to_pst", convert)
    monkeypatch.setattr(azure_storage, "upload_blob_with_retry_from_file", upload)
    monkeypatch.setattr(azure_storage.azure_storage_manager, "get_shard_for_item", lambda item: store)

    async def run(*rows, attachments=None, types=("EMAIL",)):
        restore_passes.bind_job("job", None)

        async def stream():
            if rows:
                yield list(rows)
            while batch := list(itertools.islice(tools.stream, 100)):
                yield batch
        orch = pst_export.PstExportOrchestrator(
            job_id="job", items=[], spec={"pstGranularity": "MAILBOX"}, storage_shard=store, dest_container="exports",
            source_container="backup-email", tenant_id=store.tenant, item_stream_factory=stream, attachment_index=attachments or {})
        orch.workdir = tmp_path / "pst"
        orch.raw_file_types = {"FILE", "ONEDRIVE_FILE", "FILE_VERSION", "SHAREPOINT_FILE"}
        orch.include_types = set(types)
        result = await orch.run()
        if not tools.unzip:
            return
        with zipfile.ZipFile(io.BytesIO(store.objects["exports", "pst-exports/job/job.zip"])) as z:
            files = {n: z.read(n) for n in z.namelist()}
        return SimpleNamespace(result=result, files=files, manifest=json.loads(files.pop("_MANIFEST.json")),
                               named={i["name"]: i["reason"] for i in restore_passes.failed_items()})
    tools = SimpleNamespace(store=store, run=run, stream=iter(()), unzip=True)
    return tools


def _mail(store, subject, **extra):
    row = _file(store, "EMAIL", subject, 9)
    row.folder_path, row.blob_path = "Inbox", None
    row.extra_data = {"raw": {"id": row.external_id, "subject": subject, "body": {"content": "x"}}, **extra}
    return row


async def test_a_file_the_storage_does_not_have_is_failed_and_named(download):
    store = download.store
    store.put("files", "b/Plan.docx", b"PLAN")
    store.put("files", "b/empty.txt", b"")
    store.put("sharepoint", "b/Home.aspx", b"<page>")
    lost = _file(store, "ONEDRIVE_FILE", "never-stored.docx", 3000)    # nothing stored: the row's size is its metadata's
    empty = _file(store, "ONEDRIVE_FILE", "new.txt", 3000)             # an empty file is a row without an object
    gone = _file(store, "ONEDRIVE_FILE", "deleted.docx", 0)
    lost.blob_path = empty.blob_path = gone.blob_path = None
    lost.extra_data, empty.extra_data, gone.is_deleted = {"raw": {"size": 7}}, {"raw": {"size": 0}}, True
    out = await download.run(_mail(store, "Hello"), _file(store, "FILE", "Plan.docx", 4), _file(store, "FILE", "gone.docx", 9),
                             _file(store, "FILE", "empty.txt", 0), _file(store, "SHAREPOINT_FILE", "Home.aspx", 6), lost, empty, gone)
    assert out.files["onedrive/Site/Plan.docx"] == b"PLAN" and out.files["sharepoint/Site/Home.aspx"] == b"<page>"
    assert out.files["onedrive/Site/new.txt"] == b"" and not [n for n in out.files if "never" in n or "deleted" in n]
    assert out.named == {"gone.docx": "missing in the backup storage", "never-stored.docx": "not stored by the backup"}
    assert out.result["failed_counts_by_type"] == out.manifest["failed_counts_by_type"] == {"FILE": 1, "ONEDRIVE_FILE": 1, "EMAIL": 0}
    assert out.manifest["raw_file_count"] == 4 and sorted(out.manifest["failed_items"]) == ["gone.docx", "never-stored.docx"]
    assert out.result["item_counts_by_type"] == {"EMAIL": 1}


async def test_a_message_that_cannot_be_written_is_named(download):
    store = download.store
    broken = _mail(store, "Lost attachment")
    attachment = _file(store, "EMAIL_ATTACHMENT", "offer.pdf", 5)
    attachment.extra_data = {"attachment_kind": "#microsoft.graph.fileAttachment"}
    hollow = _mail(store, "Hollow")
    hollow.extra_data = {}
    out = await download.run(_mail(store, "Hello"), broken, _mail(store, "too big"), hollow,
                             attachments={broken.external_id: [attachment]})
    assert set(out.named) == {"Lost attachment", "too big", "Hollow"} and out.named["Hollow"] == "the backup holds no content"
    assert "offer.pdf" in out.named["Lost attachment"] and "subnode overflow" in out.named["too big"]
    assert out.result["failed_counts_by_type"]["EMAIL"] == 3 and out.result["item_counts_by_type"]["EMAIL"] == 1


async def test_a_complete_download_names_nothing(download):
    download.store.put("files", "b/Plan.docx", b"PLAN")
    out = await download.run(_mail(download.store, "Hello"), _file(download.store, "FILE", "Plan.docx", 4))
    assert out.named == {} and sum(out.result["failed_counts_by_type"].values()) == 0
    assert out.manifest["failed_items"] == [] and out.result["status"] == "done"


async def test_a_whole_part_that_cannot_be_written_is_named(download, monkeypatch):
    import pst_export

    async def broken(self, **kwargs):
        raise RuntimeError("no space left on device")
    monkeypatch.setattr(pst_export.MailPstWriter, "write", broken)
    out = await download.run(_mail(download.store, "One"), _mail(download.store, "Two"), _file(download.store, "FILE", "gone.docx", 9))
    assert out.named == {"One": "no space left on device", "Two": "no space left on device", "gone.docx": "missing in the backup storage"}


async def test_an_archive_message_that_was_not_converted_is_named(download):
    raw = _file(download.store, "ARCHIVE_ITEM", "Old letter", 900)      # still the archive's own format, no message in the row
    download.store.put("files", "b/Plan.docx", b"PLAN")
    out = await download.run(raw, _file(download.store, "FILE", "Plan.docx", 4), types={"EMAIL", "ARCHIVE_ITEM"})
    assert out.named == {"Old letter": "could not be converted from the archive format"}
    assert out.manifest["failed_counts_by_type"]["ARCHIVE_ITEM"] == 1


async def test_a_file_is_read_from_the_storage_its_row_names(download, monkeypatch):
    """After a change of the storage, or with several buckets, a file is not where today's backups go."""
    from shared.azure_storage import azure_storage_manager
    from shared.storage.errors import BackendNotFoundError
    old, new = Store(download.store.tenant), download.store
    old.put("files", "b/Plan.docx", b"PLAN")

    def storage_of(item):
        if item.backend_id == "gone":
            raise BackendNotFoundError("backend_id not registered: gone")
        return {("old", "R1"): old, ("new", "R2"): new}[item.backend_id, item.resource_id]
    monkeypatch.setattr(azure_storage_manager, "get_shard_for_item", storage_of)
    new.put("files", "b/New.docx", b"NEW!")
    rows = []
    for name, backend, resource in (("Plan.docx", "old", "R1"), ("New.docx", "new", "R2"), ("Lost.docx", "gone", "R1")):
        rows.append(_file(new, "ONEDRIVE_FILE", name, 4))
        rows[-1].backend_id, rows[-1].resource_id = backend, resource
    out = await download.run(*rows)
    assert (out.files["onedrive/Site/Plan.docx"], out.files["onedrive/Site/New.docx"]) == (b"PLAN", b"NEW!")
    assert out.named == {"Lost.docx": "the storage it was backed up to is not connected"}


async def test_the_list_of_files_does_not_grow_in_memory(download, monkeypatch):
    """A mailbox download may bring hundreds of thousands of files along; each used to hold its whole row."""
    import tracemalloc
    import mail_export
    held, size = {}, 10

    async def zipped(*, members, **kwargs):
        held[size] = tracemalloc.get_traced_memory()[0]
        assert sum(1 for _ in members) == size
    monkeypatch.setattr(mail_export, "stream_zip_to_block_blob", zipped)
    monkeypatch.setattr(download, "unzip", False)

    def files(count):
        for n in range(count):
            row = _file(download.store, "ONEDRIVE_FILE", f"Report {n}.docx", 5)
            row.extra_data = {"raw": {"size": 5, "webUrl": f"https://contoso.invalid/{n}/" + "x" * 400}}
            yield row
    await download.run(*files(size))      # imports and caches
    tracemalloc.start()
    try:
        for size in (500, 3000):
            download.stream = files(size)
            await download.run()
    finally:
        tracemalloc.stop()
    assert (held[3000] - held[500]) / 2500 < 100, held      # bytes per file
