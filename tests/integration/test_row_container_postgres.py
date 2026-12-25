"""A row's own kind says which container holds its bytes, not only its resource's type: the files of SharePoint lists,
group mail and the files of a group's site are in other containers than the rest of the same backup. The copy to the
second region and the daily check looked in one container per resource. The clean-up of cancelled runs still does:
what it frees must not grow by the way (a running backup may be about to use such an object)."""
import ast
import hashlib
import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import select, text

from shared import copy_workflow, models
from shared.azure_storage import azure_storage_manager
from shared.models import JobStatus, ResourceType, SnapshotStatus
from test_chat_catalogue_postgres import store  # noqa: F401  (fixture)

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]


def scheduler(*names, **scope):
    """The scheduler's own functions (importing that module starts its runtime)."""
    tree = ast.parse((ROOT / "services/backup-scheduler/main.py").read_text())
    found = {}
    for node in ast.walk(tree):
        name = getattr(node, "name", None) or (isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None))
        if name in names:
            found.setdefault(name, node)
    exec(compile(ast.Module(body=[found[n] for n in names], type_ignores=[]), "backup-scheduler", "exec"), scope)
    return scope


@pytest.fixture
def world(store, monkeypatch):
    objects = {}     # (container, path) -> bytes, the primary storage

    class Primary:
        account_name, account_key = "primary", "key"

        async def download_blob(self, container, path):
            return objects.get((container, path))

        async def delete(self, container, path):
            objects.pop((container, path), None)     # like S3 and Azure here: a missing object is no error

    from shared.storage.router import router
    monkeypatch.setattr(router, "get_store_by_id", lambda backend: Primary())
    monkeypatch.setattr(azure_storage_manager, "get_default_shard", lambda: Primary())
    monkeypatch.setattr(azure_storage_manager, "get_shard_for_resource", lambda *a: Primary())

    def container(workload):
        return azure_storage_manager.get_container_name(str(store.tenant), workload)

    async def snapshot(kind, *rows, rid=None, job_status=JobStatus.COMPLETED, status=SnapshotStatus.COMPLETED, extra=None):
        """rows: (item_type, name, workload, stored). A path as 'other/path' is another backup's object."""
        rid, jid, sid = rid or uuid4(), uuid4(), uuid4()
        async with store.factory.begin() as db:
            if await db.get(models.Resource, rid) is None:
                db.add(models.Resource(id=rid, tenant_id=store.tenant, type=kind, external_id=str(rid), display_name="R"))
                await db.flush()
            db.add(models.Job(id=jid, type=models.JobType.BACKUP, tenant_id=store.tenant, resource_id=rid, status=job_status))
            await db.flush()
            db.add(models.Snapshot(id=sid, resource_id=rid, job_id=jid, backend_id=store.backend, status=status,
                                   item_count=len(rows), completed_at=datetime.utcnow(), extra_data=extra or {},
                                   dr_replication_status="pending"))
            await db.flush()
            for item_type, name, workload, stored in rows:
                path = name if "/" in name else f"{sid}/{name}"
                if stored:
                    objects[container(workload), path] = path.encode()
                db.add(models.SnapshotItem(
                    snapshot_id=sid, tenant_id=store.tenant, backend_id=store.backend, item_type=item_type,
                    external_id=name, name=name, content_size=len(path), blob_path=path,
                    content_checksum=None if item_type.startswith("SHAREPOINT_") else hashlib.sha256(path.encode()).hexdigest()))
        return sid

    async def row(model, key):
        async with store.factory() as db:
            return await db.get(model, key)
    return SimpleNamespace(store=store, objects=objects, container=container, snapshot=snapshot, row=row)


GROUP = [("GROUP_META", "meta", "entra", True), ("GROUP_MAILBOX_POST", "post", "group-mailbox", True),
         ("TEAMS_MESSAGE", "message", "teams", True), ("FILE", "a.docx", "files", True),
         ("SHAREPOINT_FILE", "Home.aspx", "sharepoint", True)]
SITE = [("FILE", "a.docx", "files", True), ("SHAREPOINT_LIST_ITEM", "row", "sharepoint", False),
        ("SHAREPOINT_FILE", "Home.aspx", "sharepoint", True)]


# ---- copy to the second region

@pytest.fixture
def dr(world, monkeypatch):
    from azure.core.exceptions import ResourceNotFoundError
    spec = importlib.util.spec_from_file_location("drw_row_container", ROOT / "services/dr-replication-worker/main.py")
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    signed, held = [], []

    async def hold(container, path, shard=None):
        held.append((container, path))
    monkeypatch.setattr(module, "apply_legal_hold", hold)
    copied, containers = {}, {world.container(w) + "-dr" for w in ("files", "entra", "teams", "group-mailbox")}

    def split(url):
        return tuple(url.split("?")[0].split(".net/", 1)[1].split("/", 1))

    class Blob:
        def __init__(self, url):
            self.container, self.path = split(url)

        @classmethod
        def from_blob_url(cls, url, credential=None):
            return cls(url)

        async def start_copy_from_url(self, source_url, metadata=None):
            if self.container not in containers:
                raise ResourceNotFoundError("The specified container does not exist.")
            if split(source_url) not in world.objects:
                raise ResourceNotFoundError("The specified blob does not exist.")
            copied[self.container, self.path] = world.objects[split(source_url)]

        async def get_blob_properties(self):
            return SimpleNamespace(copy=SimpleNamespace(status="success"))

    class Region:
        async def ensure_container(self, name):
            containers.add(name)

        async def close(self):
            pass

    monkeypatch.setattr(module, "BlobClient", Blob)
    monkeypatch.setattr(module, "_create_dr_shard", lambda *a: Region())
    monkeypatch.setattr(module, "generate_blob_sas",
                        lambda **k: signed.append((k["account_name"], k["account_key"])) or "sas")
    monkeypatch.setattr(module, "decrypt_secret", lambda value: "key")
    monkeypatch.setattr(module, "async_session_factory", world.store.factory)

    async def scan():
        async with world.store.factory.begin() as db:
            await db.execute(text("UPDATE tenants SET dr_region_enabled = true, dr_storage_account_name = 'dr', "
                                  "dr_storage_account_key_encrypted = 'x'"))
        await module.scan_and_replicate()
    return SimpleNamespace(scan=scan, copied=copied, signed=signed, held=held)


@pytest.mark.parametrize("kind,rows", [(ResourceType.SHAREPOINT_SITE, SITE), (ResourceType.M365_GROUP, GROUP),
                                       (ResourceType.TEAMS_CHANNEL, GROUP[1:])])
async def test_every_stored_file_of_a_backup_reaches_the_second_region(world, dr, kind, rows):
    rows = [r for r in rows if r[3]]
    sid = await world.snapshot(kind, *rows)
    await dr.scan()
    snap = await world.row(models.Snapshot, sid)
    assert (snap.dr_replication_status, snap.dr_error) == ("replicated", None)
    assert set(dr.copied) == {(world.container(workload) + "-dr", f"{sid}/{name}") for _t, name, workload, _s in rows}


async def test_a_finished_copy_is_recorded(world, dr):
    """The time on the tenant had a time zone, its column has none: the commit failed, and with it every copy of the
    scan. Each scan copied everything again and nothing was ever "replicated"."""
    sid = await world.snapshot(ResourceType.USER_ONEDRIVE, ("FILE", "a.docx", "files", True))
    await dr.scan()
    assert (await world.row(models.Snapshot, sid)).dr_replication_status == "replicated"
    assert (await world.row(models.Tenant, world.store.tenant)).dr_last_replicated_at is not None


async def test_the_copy_names_what_it_could_not_copy(world, dr):
    lost = [("SHAREPOINT_FILE", f"Page{n}.aspx", "sharepoint", False) for n in range(7)]
    sid = await world.snapshot(ResourceType.SHAREPOINT_SITE, ("FILE", "a.docx", "files", True), *lost)
    await dr.scan()
    snap = await world.row(models.Snapshot, sid)
    assert snap.dr_replication_status == "failed"
    assert snap.dr_error.startswith("Partial: 7/8 blobs failed") and "Page0.aspx" in snap.dr_error
    assert "The specified blob does not exist" in snap.dr_error and snap.dr_error.endswith("and 2 more")
    assert "a.docx" not in snap.dr_error


async def test_a_later_copy_that_gets_everything_no_longer_names_anything(world, dr):
    sid = await world.snapshot(ResourceType.SHAREPOINT_SITE, ("SHAREPOINT_FILE", "Home.aspx", "sharepoint", False))
    await dr.scan()
    assert "Home.aspx" in (await world.row(models.Snapshot, sid)).dr_error
    world.objects[world.container("sharepoint"), f"{sid}/Home.aspx"] = b"page"
    await dr.scan()
    snap = await world.row(models.Snapshot, sid)
    assert (snap.dr_replication_status, snap.dr_error) == ("replicated", None)


async def test_an_object_of_an_older_backup_in_the_other_container_is_copied_too(world, dr):
    """Mail has moved from one container to another over time: the copy looks in the second when the first has nothing."""
    sid = await world.snapshot(ResourceType.USER_MAIL, ("EMAIL_ATTACHMENT", "old.pdf", "mailbox", True))
    await dr.scan()
    assert (await world.row(models.Snapshot, sid)).dr_replication_status == "replicated"
    assert set(dr.copied) == {(world.container("mailbox") + "-dr", f"{sid}/old.pdf")}


async def test_the_legal_hold_is_set_where_the_copy_is(world, dr):
    sid = await world.snapshot(ResourceType.SHAREPOINT_SITE, ("SHAREPOINT_FILE", "Home.aspx", "sharepoint", True))
    async with world.store.factory.begin() as db:
        (await db.get(models.Tenant, world.store.tenant)).extra_data = {"legal_hold_enabled": True}
    await dr.scan()
    assert dr.held == [(world.container("sharepoint") + "-dr", f"{sid}/Home.aspx")] == list(dr.copied)


@pytest.fixture
async def loaded_router(world, monkeypatch):
    """The storage router, loaded from the database as the worker loads it when it starts."""
    from shared.azure_storage import AzureStorageManager
    from shared.storage.router import StorageRouter, router
    from shared.storage.startup import shutdown_router, startup_router
    monkeypatch.setattr(router, "get_store_by_id", StorageRouter.get_store_by_id.__get__(router))
    for name in ("get_default_shard", "get_shard_for_resource"):
        monkeypatch.setattr(azure_storage_manager, name, getattr(AzureStorageManager, name).__get__(azure_storage_manager))
    for name in ("_backends", "_active_backend_id"):
        monkeypatch.setattr(router, name, getattr(router, name))        # put back after the test

    async def load(kind, config):
        async with world.store.factory.begin() as db:
            backend = await db.get(models.StorageBackend, world.store.backend)
            backend.kind, backend.config, backend.endpoint, backend.secret_ref = kind, config, "http://storage.invalid", "env://TEST_KEY"
            db.add(models.SystemConfig(id=1, active_backend_id=world.store.backend))
        async with world.store.factory() as db:
            url = db.bind.url.set(drivername="postgresql").render_as_string(hide_password=False)
            monkeypatch.setenv("DB_SCHEMA", await db.scalar(text("SELECT current_schema()")))
        monkeypatch.setenv("DATABASE_URL", url)
        assert await startup_router()
        return router
    monkeypatch.setenv("TEST_KEY", "a2V5")
    monkeypatch.setenv("ONPREM_S3_ACCESS_KEY", "a")
    yield load
    await shutdown_router()


@pytest.mark.parametrize("accounts", [["one"], ["one", "two", "three"]], ids=["one account", "three accounts"])
async def test_the_copy_reads_from_the_account_the_backup_was_written_to(world, dr, loaded_router, accounts):
    """The router hands out wrappers without a key: every copy failed with "no attribute 'account_key'"."""
    router = await loaded_router("azure_blob", {"shards": [{"account": a, "key_ref": "env://TEST_KEY"} for a in accounts]})
    written_to = set()
    for _ in range(6):
        rid = uuid4()
        sid = await world.snapshot(ResourceType.USER_ONEDRIVE, ("FILE", "a.docx", "files", True), rid=rid)
        written_to.add((router.get_active_store().shard_for(str(world.store.tenant), str(rid))._default_shard().account_name, "a2V5"))
    await dr.scan()
    snap = await world.row(models.Snapshot, sid)
    assert (snap.dr_replication_status, snap.dr_error) == ("replicated", None)
    assert set(dr.signed) == written_to and len(dr.signed) == 6


async def test_the_copy_says_when_the_main_storage_is_not_azure(world, dr, loaded_router):
    await loaded_router("seaweedfs", {"buckets": ["b"]})
    sid = await world.snapshot(ResourceType.USER_ONEDRIVE, ("FILE", "a.docx", "files", True))
    await dr.scan()
    assert "works only with Azure as main storage" in (await world.row(models.Snapshot, sid)).dr_error


# ---- clean-up of cancelled runs

async def sweep(world):
    scope = scheduler("CANCELLED_SWEEP_BLOBS_SQL", "_sweep_cancelled_snapshots", text=text,
                      async_session_factory=world.store.factory,
                      copy_source_pinned_sql=copy_workflow.copy_source_pinned_sql)
    await scope["_sweep_cancelled_snapshots"]()


CANCELLED = dict(job_status=JobStatus.CANCELLED, status=SnapshotStatus.FAILED, extra={"cancelled_at": "2026-12-24T10:00:00+00:00"})


@pytest.mark.parametrize("kind,only", [
    (ResourceType.SHAREPOINT_SITE, "files"), (ResourceType.M365_GROUP, "m365-group"), (ResourceType.ENTRA_GROUP, "entra"),
    (ResourceType.DYNAMIC_GROUP, "entra"), (ResourceType.ENTRA_USER, "entra"), (ResourceType.TEAMS_CHANNEL, "teams"),
    (ResourceType.USER_CHATS, "teams"), (ResourceType.USER_ONEDRIVE, "files"), (ResourceType.ONEDRIVE, "files"),
    (ResourceType.USER_MAIL, "email"), (ResourceType.MAILBOX, "email"), (ResourceType.USER_CONTACTS, "mailbox"),
    (ResourceType.USER_CALENDAR, "mailbox"), (ResourceType.USER_ARCHIVE, "archive"), (ResourceType.AZURE_SQL_DB, "azure-sql-db"),
    (ResourceType.POWER_BI, "power-bi")], ids=lambda v: getattr(v, "value", v))
async def test_the_clean_up_asks_for_one_container_per_backup(world, monkeypatch, kind, only):
    """Which container per type is a list of what the clean-up deleted at a64217d6; freeing more is a task of its own."""
    from shared.storage.router import router
    asked = []

    class Storage:
        async def delete(self, container, path):
            asked.append((container, path))
    monkeypatch.setattr(router, "get_store_by_id", lambda backend: Storage())
    sid = await world.snapshot(kind, *GROUP, ("CHAT_ATTACHMENT", "pic.png", "teams", True), **CANCELLED)
    await sweep(world)
    assert await world.row(models.Snapshot, sid) is None
    assert sorted(asked) == sorted((world.container(only), f"{sid}/{name}") for name in (*(row[1] for row in GROUP), "pic.png"))


async def test_the_clean_up_keeps_a_file_a_chat_links(world):
    sid = await world.snapshot(ResourceType.USER_ONEDRIVE, ("ONEDRIVE_FILE", "linked.docx", "files", True),
                               ("ONEDRIVE_FILE", "own.docx", "files", True), **CANCELLED)
    async with world.store.factory.begin() as db:
        db.add(models.ChatBlobObject(tenant_id=world.store.tenant, backend_id=world.store.backend, state="LIVE", size=1,
                                     container=world.container("files"), path=f"{sid}/linked.docx", sha256="0" * 64))
    await sweep(world)
    assert set(world.objects) == {(world.container("files"), f"{sid}/linked.docx")}


async def test_the_clean_up_never_deletes_what_another_backup_still_reads(world):
    """An unchanged list file and an unchanged library file keep the object of the run that stored them."""
    rid = uuid4()
    first = await world.snapshot(ResourceType.SHAREPOINT_SITE, *SITE, ("FILE", "only.docx", "files", True), rid=rid, **CANCELLED)
    later = await world.snapshot(ResourceType.SHAREPOINT_SITE, ("SHAREPOINT_FILE", f"{first}/Home.aspx", "sharepoint", True),
                                 ("FILE", f"{first}/a.docx", "files", True),
                                 ("FILE", "b.docx", "files", True), rid=rid)
    await sweep(world)
    assert await world.row(models.Snapshot, first) is None
    assert set(world.objects) == {(world.container("sharepoint"), f"{first}/Home.aspx"), (world.container("files"), f"{first}/a.docx"),
                                  (world.container("files"), f"{later}/b.docx")}


# ---- the daily check of stored files

async def check(world):
    from sqlalchemy import and_, func
    scope = scheduler("run_backup_verification", "_raise_verification_alert", and_=and_, func=func, select=select,
                      datetime=datetime, timedelta=timedelta, async_session_factory=world.store.factory,
                      BACKUP_VERIFY_LOOKBACK_HOURS=24, BACKUP_VERIFY_SAMPLE_SIZE=50)
    await scope["run_backup_verification"]()
    async with world.store.factory() as db:
        return list(await db.scalars(select(models.Alert.type)))


@pytest.mark.parametrize("item", GROUP[1:4])
async def test_the_daily_check_finds_a_groups_mail_channels_and_files(world, item):
    await world.snapshot(ResourceType.M365_GROUP, item)
    assert await check(world) == []


async def test_the_daily_check_still_reports_a_missing_file(world):
    await world.snapshot(ResourceType.M365_GROUP, ("FILE", "a.docx", "files", False))
    assert await check(world) == ["BACKUP_VERIFICATION_FAILED"]
