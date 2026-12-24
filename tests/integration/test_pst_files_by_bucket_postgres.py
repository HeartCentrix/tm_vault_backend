"""A PST download brings the OneDrive files along. With several buckets a file lies in the bucket of its resource; the
download looked in one bucket for all of them, and named the others "missing in the backup storage"."""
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
    from shared.storage.router import router
    from shared.storage.seaweedfs import SeaweedStore
    monkeypatch.setenv("TEST_SECRET", "s")
    monkeypatch.setenv("ONPREM_S3_ACCESS_KEY", "a")
    s3 = SeaweedStore.from_config(str(store.backend), "s3", "http://127.0.0.1:1", "env://TEST_SECRET",
                                  {"buckets": ["shard-0", "shard-1", "shard-2"]})
    objects = {}

    async def stream(self, container, path, chunk_size=None):
        if data := objects.get((self._forced_bucket, container, path)):
            yield data
    monkeypatch.setattr(SeaweedStore, "download_stream", stream)
    monkeypatch.setattr(router, "_backends", {str(store.backend): s3})
    monkeypatch.setattr(router, "_active_backend_id", str(store.backend))
    monkeypatch.setattr(router, "_transition_state", "stable")
    return SimpleNamespace(s3=s3, objects=objects)


async def test_every_file_is_read_from_the_bucket_of_its_resource(store, buckets, monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "workers/restore-worker"))
    import mail_export
    import pst_export
    from shared import database
    monkeypatch.setattr(database, "async_session_factory", store.factory)
    container = azure_storage_manager.get_container_name(str(store.tenant), "files")
    rows, used = [], set()
    for n in range(9):
        rid, jid, sid = uuid4(), uuid4(), uuid4()
        bucket = buckets.s3.shard_for(str(store.tenant), str(rid))._forced_bucket
        used.add(bucket)
        buckets.objects[bucket, container, f"p/{n}"] = b"data"
        async with store.factory.begin() as db:
            db.add(models.Resource(id=rid, tenant_id=store.tenant, type=models.ResourceType.USER_ONEDRIVE, external_id=str(n), display_name="R"))
            await db.flush()
            db.add(models.Job(id=jid, type=models.JobType.BACKUP, tenant_id=store.tenant, resource_id=rid, status=models.JobStatus.COMPLETED))
            await db.flush()
            db.add(models.Snapshot(id=sid, resource_id=rid, job_id=jid, backend_id=store.backend, extra_data={}))
            await db.flush()
            row = models.SnapshotItem(snapshot_id=sid, tenant_id=store.tenant, backend_id=store.backend, item_type="ONEDRIVE_FILE",
                                      external_id=f"f{n}", name=f"{n}.txt", folder_path="D", blob_path=f"p/{n}", content_size=4,
                                      extra_data={"raw": {"size": 4}})
            db.add(row)
        rows.append(row)
    assert len(used) > 1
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
