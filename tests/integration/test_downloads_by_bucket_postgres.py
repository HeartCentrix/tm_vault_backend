"""With several buckets a stored object lies in the bucket of its resource. The downloads looked in one bucket for all
of them: the files in the others were named "missing in the backup storage", the messages failed."""
import hashlib
import inspect
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from shared import models, restore_passes
from shared.azure_storage import azure_storage_manager
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)

pytestmark = pytest.mark.integration


@pytest.fixture
def buckets(store, monkeypatch):
    """The product's router and S3 store; only the transfer itself is replaced."""
    from shared import database
    from shared.storage.router import router
    from shared.storage.seaweedfs import SeaweedStore
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "workers/restore-worker"))
    monkeypatch.setenv("TEST_SECRET", "s")
    monkeypatch.setenv("ONPREM_S3_ACCESS_KEY", "a")
    monkeypatch.setattr(database, "async_session_factory", store.factory)
    objects = {}

    async def download(self, container, path):
        return objects.get((self._forced_bucket, container, path))

    async def stream(self, container, path, chunk_size=None):
        if data := objects.get((self._forced_bucket, container, path)):
            yield data

    async def properties(self, container, path):
        data = objects.get((self._forced_bucket, container, path))
        return data and SimpleNamespace(size=len(data), content_type="", last_modified=None, copy_status=None, copy_progress=None, metadata={})
    for name, function in (("download", download), ("download_stream", stream), ("get_properties", properties)):
        monkeypatch.setattr(SeaweedStore, name, function)

    async def rows(names, count, workload, make):
        """One stored object of each of ``count`` resources; ``make(n)``: (the row's fields, the object)."""
        s3 = SeaweedStore.from_config(str(store.backend), "s3", "http://127.0.0.1:1", "env://TEST_SECRET", {"buckets": names})
        monkeypatch.setattr(router, "_backends", {str(store.backend): s3})
        monkeypatch.setattr(router, "_active_backend_id", str(store.backend))
        monkeypatch.setattr(router, "_transition_state", "stable")
        container, made, used = azure_storage_manager.get_container_name(str(store.tenant), workload), [], set()
        for n in range(count):
            jid, sid = uuid4(), uuid4()
            fields, data = make(n)
            while True:     # the buckets in turn: by chance all could be in one
                rid = uuid4()
                bucket = s3.shard_for(str(store.tenant), str(rid))._forced_bucket
                if len(names) == 1 or bucket == names[n % len(names)]:
                    break
            used.add(bucket)
            objects[bucket, container, f"p/{n}"] = data
            async with store.factory.begin() as db:
                db.add(models.Resource(id=rid, tenant_id=store.tenant, type=models.ResourceType.USER_ONEDRIVE, external_id=str(n), display_name="R"))
                await db.flush()
                db.add(models.Job(id=jid, type=models.JobType.BACKUP, tenant_id=store.tenant, resource_id=rid, status=models.JobStatus.COMPLETED))
                await db.flush()
                db.add(models.Snapshot(id=sid, resource_id=rid, job_id=jid, backend_id=store.backend, extra_data={}))
                await db.flush()
                made.append(models.SnapshotItem(snapshot_id=sid, tenant_id=store.tenant, backend_id=store.backend, external_id=f"f{n}",
                                                folder_path="D", blob_path=f"p/{n}", content_size=len(data), **fields))
                db.add(made[-1])
        assert len(used) > 1 or len(names) == 1
        return made
    return rows


def a_file(n):
    return dict(item_type="ONEDRIVE_FILE", name=f"{n}.txt", extra_data={"raw": {"size": 4}}), b"data"


async def zip_of(rows, store, monkeypatch, fmt="ZIP"):
    """The plain ZIP download: its result, and the bytes of each file."""
    import file_export
    got = {}

    async def zipped(*, members, **kwargs):
        for name, read in members:
            content = read()
            if inspect.isawaitable(content):     # a file checked first: its bytes, or None when it is left out
                content = await content
            if content is not None:
                got[name] = content if isinstance(content, bytes) else b"".join([chunk async for chunk in content])
    monkeypatch.setattr(file_export, "stream_zip_to_block_blob", zipped)
    restore_passes.bind_job("job", None)
    for row in rows:
        row.shard_index = 0         # as the worker marks them
    result = await file_export.FileExportOrchestrator(
        job_id="job", snapshot_ids=["s"], items=rows, shard_manager=azure_storage_manager,
        source_container=azure_storage_manager.get_container_name(str(store.tenant), "files"), dest_container="exports", parallelism=2,
        block_size=1024, fetch_batch_size=10, export_format=fmt, missing_policy="skip", max_file_bytes=10**9, path_max_len=240,
        sanitize_chars="").run()
    return result, got


@pytest.mark.parametrize("names", [["only"], ["shard-0", "shard-1", "shard-2"]], ids=["one bucket", "three buckets"])
async def test_the_zip_download_delivers_every_file(store, buckets, monkeypatch, names):
    result, got = await zip_of(await buckets(names, 6, "files", a_file), store, monkeypatch)
    assert got == {f"D/{n}.txt": b"data" for n in range(6)} and restore_passes.failed_items() == []
    assert (result["exported_count"], result["failed_count"]) == (6, 0)


async def test_a_storage_that_is_not_connected_does_not_fail_the_whole_download(store, buckets, monkeypatch):
    """Its file is looked for in today's storage, as before."""
    rows = await buckets(["only"], 3, "files", a_file)
    rows[1].backend_id, rows[1].blob_path = uuid4(), "p/elsewhere"
    result, got = await zip_of(rows, store, monkeypatch)
    assert (got["D/0.txt"], got["D/2.txt"], result["exported_count"], result["failed_count"]) == (b"data", b"data", 2, 1)
    assert [(i["name"], i["reason"]) for i in restore_passes.failed_items()] == [("1.txt", "missing in the backup storage")]


async def test_a_single_file_is_delivered_from_any_bucket(store, buckets, monkeypatch):
    """One that is not where the download service looks goes into a ZIP."""
    for row in await buckets(["shard-0", "shard-1", "shard-2"], 6, "files", a_file):
        result, got = await zip_of([row], store, monkeypatch, "ORIGINAL")
        assert result["failed_count"] == 0
        assert result["output_mode"] == "raw_single" or list(got.values()) == [b"data"]


async def test_a_message_whose_body_is_in_the_storage_is_read_from_its_bucket(store, buckets):
    """EML, MBOX and PST all read a message through this one function."""
    from mail_fetch import fetch_message
    from shared.mail_raw import MARKER

    def a_message(n):
        data = json.dumps({"id": f"f{n}", "subject": f"S{n}", "body": {"content": "x"}}).encode()
        return dict(item_type="EMAIL", name=f"S{n}", extra_data={MARKER: True, "raw": {"id": f"f{n}"}},
                    content_checksum=hashlib.sha256(data).hexdigest()), data
    for n, row in enumerate(await buckets(["shard-0", "shard-1", "shard-2"], 6, "email", a_message)):
        message = await fetch_message(row, azure_storage_manager.get_default_shard(), "unused")
        assert message["subject"] == f"S{n}"
    row.backend_id, row.extra_data = uuid4(), {"raw": {"id": "f5", "subject": "in the row"}}     # not connected any more
    assert (await fetch_message(row, None, "unused"))["subject"] == "in the row"


async def test_the_pst_download_delivers_every_file(store, buckets, monkeypatch, tmp_path):
    import mail_export
    import pst_export
    rows = await buckets(["shard-0", "shard-1", "shard-2"], 9, "files", a_file)
    got = {}

    async def zipped(*, members, manifest_bytes, **kwargs):
        for name, read in members:
            got[name] = b"".join([chunk async for chunk in read()])
        got["manifest"] = json.loads(manifest_bytes())
    monkeypatch.setattr(mail_export, "stream_zip_to_block_blob", zipped)
    restore_passes.bind_job("job", None)

    async def stream():
        yield rows
    orch = pst_export.PstExportOrchestrator(
        job_id="job", items=[], spec={"pstGranularity": "MAILBOX"}, storage_shard=azure_storage_manager.get_default_shard(),
        dest_container="exports", source_container="backup-email", tenant_id=str(store.tenant), item_stream_factory=stream,
        attachment_index={})
    orch.workdir, orch.raw_file_types, orch.include_types = tmp_path / "pst", {"ONEDRIVE_FILE"}, {"EMAIL"}
    await orch.run()

    assert restore_passes.failed_items() == [] and got.pop("manifest")["raw_file_count"] == 9
    assert got == {f"onedrive/D/{n}.txt": b"data" for n in range(9)}
