"""Archive EML/MBOX/PST export with NO enrichment-worker (TM's production shape).

Rehearsal VM (seaweedfs, no enrichment-worker): ``[ARCHIVE_EXPORT] 9409/9409 archive items not
yet enriched — skipped`` and the export held 0 items; the leftover raw read then looked in
``backup-files-<tenant>`` although archive blobs live in ``backup-archive-<tenant>``. The export
must stage its own un-enriched selection (reading each row's own blob_path from the archive
container, a prior snapshot's key included) and convert it. Only the Graph staging and the
object store are faked; enrich_selected / enrich_resource / the restore-worker edges are real.

restore-worker has a hyphen in its dir name, so main.py is loaded via importlib."""
from __future__ import annotations

import importlib.util
import os
import pathlib
import sys
import uuid
from types import SimpleNamespace

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "test_secret_for_unit_tests_only_x")
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://fake:fake@localhost/fake")

_ROOT = pathlib.Path(__file__).resolve().parents[2]
_MAIN = _ROOT / "workers" / "restore-worker" / "main.py"
for _p in (str(_ROOT), str(_MAIN.parent)):
    if _p not in sys.path:
        sys.path.insert(0, _p)
_spec = importlib.util.spec_from_file_location("rw_main_under_test_archive_inline", _MAIN)
_rw = importlib.util.module_from_spec(_spec)  # type: ignore[arg-type]
sys.modules["rw_main_under_test_archive_inline"] = _rw
try:
    _spec.loader.exec_module(_rw)  # type: ignore[union-attr]
except Exception as exc:  # pragma: no cover
    pytest.skip(f"restore-worker module failed to import: {exc}", allow_module_level=True)

from shared import archive_enrichment, azure_storage  # noqa: E402
from shared.azure_storage import azure_storage_manager  # noqa: E402
from shared.models import SnapshotItem  # noqa: E402


class _Session:
    def __init__(self, store):
        self.store = store

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    def expunge_all(self):
        pass

    async def get(self, model, key):
        return self.store.get((model.__name__, key))

    def add(self, obj):
        self.store.setdefault("added", []).append(obj)

    async def execute(self, stmt):
        raise RuntimeError("no SQL in this unit test")

    async def commit(self):
        pass


class _Store:
    def __init__(self, blobs):
        self.blobs, self.reads = blobs, []

    async def download_blob(self, container, path):
        self.reads.append((container, path))
        return self.blobs.get((container, path))

    async def ensure_container(self, name):
        return None

    async def upload_blob(self, container, path, content, **kw):
        return {"success": True, "blob_path": path}


@pytest.fixture
def archive(monkeypatch):
    tenant, resource_id, sid, prior_sid = uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    # A reuse row: listed under the current point, bytes under the PRIOR snapshot's key.
    blob_path = f"{tenant}/{resource_id}/{prior_sid}/AAMk-1"
    container = azure_storage_manager.get_container_name(str(tenant), "archive")
    store = _Store({(container, blob_path): b"opaque-mapi"})
    item = SnapshotItem(id=uuid.uuid4(), snapshot_id=sid, tenant_id=tenant, item_type="ARCHIVE_ITEM",
                        external_id="AAMk-1", name="Email", folder_path="Inbox", blob_path=blob_path,
                        extra_data={"kind": "Email", "mapi_type": "IPM.Note"})
    db_row = SnapshotItem(id=item.id, snapshot_id=sid, tenant_id=tenant, item_type="ARCHIVE_ITEM",
                          external_id="AAMk-1", name="Email", folder_path="Inbox", blob_path=blob_path,
                          extra_data={"kind": "Email"})
    resource = SimpleNamespace(id=resource_id, tenant_id=tenant, display_name="Online Archive",
                               extra_data={"user_id": "u-1", "primary_mailbox_id": "mbx-1"})
    db = {("Snapshot", sid): SimpleNamespace(resource_id=resource_id), ("Resource", resource_id): resource,
          ("Tenant", tenant): SimpleNamespace(id=tenant, external_tenant_id="ext"),
          ("SnapshotItem", item.id): db_row}
    staged = []

    class _Stager:
        def __init__(self, download_blob):
            self.download_blob = download_blob

        async def stage_and_map(self, items):
            for it in items:
                blob = await self.download_blob(it)
                if blob:
                    staged.append(blob)
                    yield it, {"id": "scratch-1", "subject": "Board pack", "body": {"content": "hi"}}

    monkeypatch.setattr(archive_enrichment, "_build_stager", lambda **kw: _Stager(kw["download_blob"]))
    # This fixture has no SQL engine. Mirror its snapshot in the routing cache.
    # The uncached lookup runs against PostgreSQL in test_item_shard_routing_postgres.
    monkeypatch.setitem(azure_storage._SNAPSHOT_RESOURCE, (str(tenant), str(sid)), resource_id)

    def _shard(it):
        assert it.tenant_id == tenant and it.resource_id == resource_id
        return store

    monkeypatch.setattr(azure_storage_manager, "get_shard_for_item", _shard)
    monkeypatch.setattr(azure_storage_manager, "get_shard_for_resource", lambda *a: store)
    monkeypatch.setattr(azure_storage_manager, "get_default_shard", lambda: store)
    monkeypatch.setattr(_rw, "async_session_factory", lambda: _Session(db))
    worker = _rw.RestoreWorker()

    async def _gc(tenant_row):
        return object()

    monkeypatch.setattr(worker, "get_graph_client", _gc)
    return SimpleNamespace(worker=worker, item=item, db_row=db_row, db=db, store=store, staged=staged,
                           container=container, blob_path=blob_path, sid=sid)


async def test_eml_export_stages_unenriched_archive_items_and_converts_them(archive, monkeypatch):
    import mail_export
    seen = {}

    class _Orch:
        def __init__(self, **kw):
            seen["items"] = kw["items"]

        async def run(self):
            return {"exported_count": len(seen["items"]), "failed_count": 0, "blob_path": "x.zip"}

    async def _no_attachments(*a, **kw):
        return
        yield

    monkeypatch.setattr(mail_export, "MailExportOrchestrator", _Orch)
    monkeypatch.setattr(archive.worker, "stream_snapshot_items_by_group", _no_attachments)
    res = await archive.worker.export_as_zip(
        _Session(archive.db), [archive.item], {"jobId": str(uuid.uuid4()), "snapshotIds": [str(archive.sid)]},
        {"exportFormat": "EML"})
    assert archive.store.reads == [(archive.container, archive.blob_path)]
    assert archive.staged == [b"opaque-mapi"]
    assert [it.external_id for it in seen["items"]] == ["AAMk-1"]
    assert seen["items"][0].extra_data["raw"]["subject"] == "Board pack"
    assert res["exported_count"] == 1


async def test_pst_export_stages_unenriched_archive_items_before_the_pst_stream(archive, monkeypatch):
    import pst_export
    seen = {}

    async def _stream(factory, snapshot_ids, item_ids, folder_paths=None, excluded_item_ids=None,
                      item_types=None, batch_size=1000):
        if item_types is None or "ARCHIVE_ITEM" in item_types:
            yield [archive.item]

    class _Orch:
        def __init__(self, **kw):
            pass

        async def run(self):
            # The PST stream re-reads rows from the DB: the enrichment must be persisted by now.
            seen["raw_at_run"] = (archive.db_row.extra_data or {}).get("raw")
            return {"item_counts_by_type": {"ARCHIVE_ITEM": 1}, "status": "COMPLETED"}

    monkeypatch.setattr(archive.worker, "stream_snapshot_items_by_group", _stream)
    monkeypatch.setattr(pst_export, "PstExportOrchestrator", _Orch)
    res = await archive.worker.export_as_pst(
        _Session(archive.db), [], {"jobId": str(uuid.uuid4()), "snapshotIds": [str(archive.sid)]},
        {"exportFormat": "PST", "pstIncludeTypes": ["ARCHIVE_ITEM"], "folderPaths": ["Inbox"]})
    assert archive.store.reads == [(archive.container, archive.blob_path)]
    assert seen["raw_at_run"]["subject"] == "Board pack"
    assert res["exported_count"] == 1


async def test_an_archive_item_staging_could_not_convert_fails_reading_the_archive_container(archive, monkeypatch):
    """Staging unavailable (Graph down): the row is still un-enriched and falls to the generic zip
    loop, which must read its bytes from backup-archive-<tenant> (it read backup-files-<tenant> and
    reported 'blob missing') and count it failed, never as exported."""
    async def _graph_down(tenant_row):
        raise RuntimeError("graph down")

    monkeypatch.setattr(archive.worker, "get_graph_client", _graph_down)
    res = await archive.worker.export_as_zip(
        _Session(archive.db), [archive.item], {"jobId": str(uuid.uuid4()), "snapshotIds": [str(archive.sid)]},
        {"exportFormat": "EML"})
    assert archive.store.reads == [(archive.container, archive.blob_path)]
    assert (res["exported_count"], res["failed_count"]) == (0, 1)


async def test_archive_items_staging_could_not_convert_count_as_failed_next_to_converted_ones(archive, monkeypatch):
    """One item converts, one has no bytes left: the export carries the first and reports the second
    failed instead of silently shipping a short file as a clean success."""
    import mail_export
    seen = {}
    gone = SnapshotItem(id=uuid.uuid4(), snapshot_id=archive.sid, tenant_id=archive.item.tenant_id,
                        item_type="ARCHIVE_ITEM", external_id="AAMk-2", name="Email", folder_path="Inbox",
                        blob_path="missing/key", extra_data={"kind": "Email"})
    archive.db[("SnapshotItem", gone.id)] = gone

    class _Orch:
        def __init__(self, **kw):
            seen["items"] = kw["items"]
            seen["manifest"] = kw["manifest"]

        async def run(self):
            return {"exported_count": len(seen["items"]), "failed_count": 0, "blob_path": "x.zip"}

    async def _no_attachments(*a, **kw):
        return
        yield

    monkeypatch.setattr(mail_export, "MailExportOrchestrator", _Orch)
    monkeypatch.setattr(archive.worker, "stream_snapshot_items_by_group", _no_attachments)
    res = await archive.worker.export_as_zip(
        _Session(archive.db), [archive.item, gone],
        {"jobId": str(uuid.uuid4()), "snapshotIds": [str(archive.sid)]}, {"exportFormat": "MBOX"})
    assert [it.external_id for it in seen["items"]] == ["AAMk-1"]
    assert (res["exported_count"], res["failed_count"]) == (1, 1)
    import json
    failed, = json.loads(seen["manifest"].to_json())["items"]
    assert failed["id"] == gone.external_id and failed["error_class"] == "ArchiveConversionFailed"


async def test_mixed_mail_selection_fetches_missing_siblings_only(archive, monkeypatch):
    import mail_export

    selected = SimpleNamespace(item_type="ARCHIVE_ATTACHMENT", external_id="a1",
                               extra_data={"parent_item_id": archive.item.external_id})
    mail = SimpleNamespace(item_type="EMAIL", external_id="m2", extra_data={"raw": {"subject": "two"}},
                           tenant_id=archive.item.tenant_id)
    child = SimpleNamespace(item_type="EMAIL_ATTACHMENT", external_id="a2", extra_data={"parent_item_id": "m2"})

    async def siblings(*args, **kwargs):
        yield [selected, child]

    seen = []

    class Capture:
        def __init__(self, **kwargs):
            seen.extend(kwargs["items"])

        async def run(self):
            return {"exported_count": 2, "failed_count": 0, "blob_path": "output.zip"}

    monkeypatch.setattr(archive.worker, "stream_snapshot_items_by_group", siblings)
    monkeypatch.setattr(mail_export, "MailExportOrchestrator", Capture)
    await archive.worker.export_as_zip(
        _Session(archive.db), [archive.item, selected, mail],
        {"jobId": str(uuid.uuid4()), "snapshotIds": [str(archive.sid)]}, {"exportFormat": "EML"})
    assert [it._email_attachment_items for it in seen] == [[selected], [child]]


@pytest.mark.parametrize("fmt", ["EML", "MBOX"])
async def test_mixed_download_keeps_mail_format_contacts_and_calendar(archive, monkeypatch, fmt):
    import io
    import json
    import zipfile

    store = archive.store
    output = bytearray()

    async def upload(container, key, stream, *args, **kwargs):
        async for chunk in stream:
            output.extend(chunk)
        return {"success": True}

    async def no_attachments(*args, **kwargs):
        return
        yield

    monkeypatch.setattr(store, "upload_blob_stream", upload, raising=False)
    monkeypatch.setattr(azure_storage_manager, "get_shard_by_index", lambda i: store)
    monkeypatch.setattr(archive.worker, "stream_snapshot_items_by_group", no_attachments)
    extras = [
        SnapshotItem(id=uuid.uuid4(), snapshot_id=archive.sid, tenant_id=archive.item.tenant_id,
                     item_type=kind, external_id=key, name=key, folder_path=folder, extra_data={"raw": data})
        for kind, key, folder, data in [
            ("USER_CONTACT", "Ann", "Friends", {"displayName": "Ann"}),
            ("CALENDAR_EVENT", "event1", "Calendar", {"subject": "Meeting"}),
        ]
    ]
    result = await archive.worker.export_as_zip(
        _Session(archive.db), [archive.item, *extras],
        {"jobId": str(uuid.uuid4()), "snapshotIds": [str(archive.sid)]}, {"exportFormat": fmt})
    assert (result["exported_count"], result["failed_count"]) == (3, 0)
    with zipfile.ZipFile(io.BytesIO(output)) as z:
        mail, = [name for name in z.namelist() if name.endswith("." + fmt.lower())]
        assert b"Board pack" in z.read(mail)
        assert b"FN:Ann" in z.read("contacts/Friends/Ann.vcf")
        assert json.loads(z.read("calendar/event1.json"))["subject"] == "Meeting"
        assert json.loads(z.read("_MANIFEST.json")) == result["manifest"]
