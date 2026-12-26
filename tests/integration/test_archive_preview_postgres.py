"""Archive items are made readable from their stored blobs, on real rows: what an opened page, the rest of its snapshot and
an export write; what they leave alone; and that no part of it can reach a mailbox."""
from __future__ import annotations

import importlib.util
import pathlib
import sys
from datetime import datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import select, text, update

_ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_ROOT / "tests" / "shared"))
from test_chat_catalogue_postgres import store  # noqa: F401,E402
from fts_writer import attach, basic_msg, frame, ustr  # noqa: E402
from shared import archive_enrich as ae, archive_enrichment as eng, archive_fts, azure_storage, models  # noqa: E402

pytestmark = pytest.mark.integration
FILE = b"%PDF bytes"
BIG = bytes(range(256)) * 8192          # 2 MB: spilled to disk
Item = models.SnapshotItem


def mail(files=(("a.pdf", FILE),), subject=None):
    return frame((ustr(0x0037001F, subject) if subject else b"") + basic_msg() + b"".join(attach(n, d) for n, d in files))


@pytest.fixture
def disk(store, monkeypatch):
    """The object store: path -> bytes, for blobs and files alike."""
    held = SimpleNamespace(blobs={}, reads=[], uploads=[], refuse=False)

    class Shard:
        async def download_blob(self, container, path):
            assert container.startswith("backup-archive-")
            held.reads.append(path)
            if held.refuse == "read":
                raise ConnectionError("storage down")
            return held.blobs.get(path)

    async def upload(tenant, checksum, container, path, content, shard, **kw):
        if held.refuse == "write":
            return {"success": False, "blob_path": path}
        held.uploads.append(path)
        held.blobs[path] = content
        return {"success": True, "blob_path": path}

    async def upload_file(tenant, checksum, container, path, file, shard, *, file_size, **kw):
        content = pathlib.Path(file).read_bytes()
        assert len(content) == file_size
        return await upload(tenant, checksum, container, path, content, shard)

    async def with_resource(item, **kw):
        item.resource_id = store.resource
        return item
    monkeypatch.setattr(azure_storage, "upload_blob_with_dedup", upload)
    monkeypatch.setattr(azure_storage, "upload_blob_with_dedup_from_file", upload_file)
    monkeypatch.setattr(azure_storage, "with_item_resource", with_resource)
    monkeypatch.setattr(azure_storage.azure_storage_manager, "get_shard_for_item", lambda item: Shard())
    return held


async def seed(store, disk, blobs, *, resource=None, extra=None):
    """A snapshot with one archive item per blob, as the backup stores them. (snapshot id, item ids)."""
    import hashlib
    job, sid, ids = uuid4(), uuid4(), []
    async with store.factory.begin() as db:
        db.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=store.tenant, resource_id=resource or store.resource,
                          status=models.JobStatus.COMPLETED))
        await db.flush()
        db.add(models.Snapshot(id=sid, resource_id=resource or store.resource, job_id=job, backend_id=store.backend, created_at=datetime.utcnow()))
        await db.flush()
        for n, blob in enumerate(blobs):
            ids.append(uuid4())
            path = f"{sid}/{n}"
            disk.blobs[path] = blob
            db.add(Item(id=ids[-1], snapshot_id=sid, tenant_id=store.tenant, external_id=f"m{n:03d}", item_type="ARCHIVE_ITEM", name="Email",
                        folder_path="/Inbox", blob_path=path, content_hash=hashlib.sha256(blob).hexdigest(), content_size=len(blob),
                        backend_id=store.backend, extra_data={"opaque": True, "kind": "Email", **(extra or {})}))
    return sid, ids


async def rows(store, kind="ARCHIVE_ITEM"):
    async with store.factory() as db:
        return list((await db.scalars(select(Item).where(Item.item_type == kind).order_by(Item.snapshot_id, Item.external_id))).all())


async def test_the_opened_page_is_converted_first_and_then_the_rest_of_its_snapshot(store, disk):
    sid, ids = await seed(store, disk, [mail()] * 450)
    count, left = await eng.enrich_page(store.factory, store.resource, [str(i) for i in ids[200:250]])
    assert (count, left, len(disk.reads)) == (50, [sid], 50)
    assert {r.id for r in await rows(store) if r.extra_data.get("raw")} == set(ids[200:250])
    assert await eng.enrich_snapshot(store.factory, sid) == 400
    items, files = await rows(store), await rows(store, "ARCHIVE_ATTACHMENT")
    assert all(r.extra_data["enrich_status"] == "enriched" and r.name == "Hello" and r.extra_data["opaque"] for r in items)
    assert len(files) == 450 and len(disk.reads) == 450
    one = files[0]
    assert (one.name, one.content_size, disk.blobs[one.blob_path], one.parent_external_id, one.backend_id, one.folder_path) == (
        "a.pdf", len(FILE), FILE, items[0].external_id, items[0].backend_id, "/Inbox")
    assert one.extra_data["parent_item_id"] == items[0].external_id
    # once: nothing is read again
    assert (await eng.enrich_snapshot(store.factory, sid), await eng.enrich_page(store.factory, store.resource, ids), len(disk.reads)) == (0, (0, []), 450)


async def test_a_request_of_an_earlier_build_names_no_rows_and_covers_the_archive(store, disk):
    first, _ = await seed(store, disk, [mail()])
    second, _ = await seed(store, disk, [mail()])
    assert await eng.enrich_page(store.factory, store.resource) == (0, [second, first])


async def test_only_rows_of_the_named_archive_are_converted(store, disk):
    _, ids = await seed(store, disk, [mail()])
    assert await eng.enrich_page(store.factory, uuid4(), ids) == (0, []) and disk.reads == []


async def test_a_blob_the_parser_cannot_read_is_marked_kept_and_not_read_again(store, disk, capsys):
    sid, ids = await seed(store, disk, [b"junk secret subject", mail()])
    before = dict(disk.blobs)
    assert await eng.enrich_snapshot(store.factory, sid) == 1
    bad, good = await rows(store)
    assert (bad.extra_data["enrich_status"], bad.extra_data["fts_version"], "raw" in bad.extra_data) == ("failed", archive_fts.PARSER_VERSION, False)
    assert bad.name == "Email" and disk.blobs[bad.blob_path] == before[bad.blob_path] and bad.blob_path in before
    assert "raw" in good.extra_data and "secret" not in capsys.readouterr().out
    assert not ae.needs_enrichment(bad.extra_data)
    disk.reads.clear()
    assert await eng.enrich_snapshot(store.factory, sid) == 0 and disk.reads == []


async def test_a_later_version_of_the_parser_tries_again_and_so_does_what_an_earlier_build_left_failed(store, disk, monkeypatch):
    sid, _ = await seed(store, disk, [mail()], extra={"enrich_status": "failed", "fts_failed": "x", "fts_version": archive_fts.PARSER_VERSION})
    old, _ = await seed(store, disk, [mail()], extra={"enrich_status": "failed"})
    assert (await eng.enrich_snapshot(store.factory, sid), await eng.enrich_snapshot(store.factory, old)) == (0, 1)
    monkeypatch.setattr(archive_fts, "PARSER_VERSION", archive_fts.PARSER_VERSION + 1)
    assert await eng.enrich_snapshot(store.factory, sid) == 1
    assert not any("fts_failed" in r.extra_data or "fts_version" in r.extra_data for r in await rows(store))


@pytest.mark.parametrize("what", ["read", "write", "damaged", "gone"])
async def test_trouble_with_the_storage_is_not_held_against_the_item(store, disk, what):
    sid, _ = await seed(store, disk, [mail()])
    row, = await rows(store)
    good = disk.blobs[row.blob_path]
    if what == "damaged":
        disk.blobs[row.blob_path] = good[:-20]
    elif what == "gone":
        del disk.blobs[row.blob_path]
    else:
        disk.refuse = what
    assert await eng.enrich_snapshot(store.factory, sid) == 0
    after, = await rows(store)
    assert after.extra_data == row.extra_data and await rows(store, "ARCHIVE_ATTACHMENT") == []
    disk.refuse, disk.blobs[row.blob_path] = False, good
    assert await eng.enrich_snapshot(store.factory, sid) == 1


async def test_what_was_converted_the_old_way_stays_as_it_is(store, disk):
    sid, ids = await seed(store, disk, [mail()], extra={"enrich_status": "enriched", "raw": {"subject": "old"}})
    assert await eng.enrich_page(store.factory, store.resource, ids) == (0, [])
    assert await eng.enrich_snapshot(store.factory, sid) == 0
    assert (await rows(store))[0].extra_data["raw"] == {"subject": "old"} and disk.reads == []


async def test_two_readers_of_one_item_store_its_files_once(store, disk):
    await seed(store, disk, [mail()])
    a, = await rows(store)
    b, = await rows(store)
    await eng.convert_rows([a], session_factory=store.factory)
    first, = await rows(store, "ARCHIVE_ATTACHMENT")
    assert b.id in await eng.convert_rows([b], session_factory=store.factory)
    assert [f.id for f in await rows(store, "ARCHIVE_ATTACHMENT")] == [first.id]


async def test_an_item_that_was_replaced_meanwhile_is_not_written(store, disk):
    await seed(store, disk, [mail()])
    row, = await rows(store)
    async with store.factory.begin() as db:
        await db.execute(update(Item).values(blob_path="another"))
    assert await eng.convert_rows([row], session_factory=store.factory) == {}
    assert "raw" not in (await rows(store))[0].extra_data and await rows(store, "ARCHIVE_ATTACHMENT") == []


async def test_a_large_file_goes_over_the_disk_and_leaves_nothing_there(store, disk, monkeypatch, tmp_path):
    import tempfile
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    sid, _ = await seed(store, disk, [mail([("big.bin", BIG), ("empty.txt", b"")])])
    assert await eng.enrich_snapshot(store.factory, sid) == 1
    assert {f.name: disk.blobs[f.blob_path] for f in await rows(store, "ARCHIVE_ATTACHMENT")} == {"big.bin": BIG, "empty.txt": b""}
    assert list(tmp_path.iterdir()) == []


async def test_an_export_converts_its_own_selection_now(store, disk):
    sid, _ = await seed(store, disk, [mail(), b"junk", mail()])
    a, bad, c = await rows(store)
    ticks = []

    async def tick():
        ticks.append(1)
    selection = [a, bad, SimpleNamespace(item_type="EMAIL", extra_data={})]
    assert await eng.enrich_selected(selection, session_factory=store.factory, on_converted=tick) == 1 == len(ticks)
    assert (a.name, a.extra_data["raw"]["subject"]) == ("Hello", "Hello") and "raw" not in bad.extra_data
    assert ["raw" in r.extra_data for r in await rows(store)] == [True, False, False]
    disk.reads.clear()      # a person asked: what the parser gave up is tried again, what is readable is not
    assert await eng.enrich_selected([a, bad], session_factory=store.factory) == 0 and disk.reads == [bad.blob_path]


async def test_the_reading_of_the_rest_uses_the_index_of_the_snapshot(store, disk):
    sid, _ = await seed(store, disk, [mail()] * 3)
    async with store.factory() as db:
        await db.execute(text("CREATE INDEX IF NOT EXISTS t_snap_type_ext ON snapshot_items (snapshot_id, item_type, external_id)"))
        await db.execute(text("SET LOCAL enable_seqscan=off"))
        from sqlalchemy.dialects import postgresql
        sql = str(eng.pending_rows_stmt(sid, after="m000").compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
        plan = "\n".join((await db.scalars(text("EXPLAIN " + sql.replace(":", "\\:")))).all())
    assert "Sort" not in plan, plan


def worker():
    name = "enrichment_worker_main"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, _ROOT / "workers" / "enrichment-worker" / "main.py")
        sys.modules[name] = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(sys.modules[name])
    return sys.modules[name]


async def test_the_worker_answers_the_message_browsing_sends(store, disk, monkeypatch):
    import asyncio
    w = worker()
    monkeypatch.setattr(w, "async_session_factory", store.factory)
    sid, _ = await seed(store, disk, [mail()] * 5 + [b"junk"])
    page, sent = (await rows(store))[:2], []

    async def publish(key, message, priority=5):
        sent.append(message)
    async with store.factory() as db:
        assert await eng.nudge_enrichment(db, page, publish) == [str(store.resource)]
    await w.handle(sent[0])
    await w.handle(sent[0])                     # opened twice: the rest is converted once
    await asyncio.gather(*w._rest.values())
    assert sum("raw" in r.extra_data for r in await rows(store)) == 5 and not w._rest
    assert len(await rows(store, "ARCHIVE_ATTACHMENT")) == 5
    sent.clear()
    async with store.factory() as db:           # nothing left to ask for, the unreadable one included
        assert await eng.nudge_enrichment(db, await rows(store), publish) == [] == sent


def test_nothing_that_reads_archive_items_can_reach_a_mailbox():
    """The way through a temporary folder of the user's mailbox is gone, and the worker has no Microsoft client."""
    source = {p: (_ROOT / p).read_text() for p in ("shared/archive_enrichment.py", "shared/archive_enrich.py", "shared/archive_fts.py",
                                                   "workers/enrichment-worker/main.py")}
    for path, code in source.items():
        for word in ("graph_client", "archive_graph", "httpx.", "importItem", "mailFolders", "createImportSession"):
            assert word not in code, (path, word)
    assert not (_ROOT / "shared/archive_export.py").exists()


# ── what earlier builds left in Recoverable Items ──────────────────────────
MADE = "2026-12-26T05:03:11Z"


@pytest.fixture
async def mailbox(store):
    """The user of the archive ``store.resource``: her mail resource."""
    owner, box = uuid4(), uuid4()
    async with store.factory.begin() as db:
        db.add(models.Resource(id=owner, tenant_id=store.tenant, type=models.ResourceType.ENTRA_USER, external_id="u1", display_name="User"))
        await db.flush()
        db.add(models.Resource(id=box, tenant_id=store.tenant, type=models.ResourceType.USER_MAIL, external_id="u1:mail", display_name="Mail", parent_resource_id=owner))
        await db.execute(update(models.Resource).where(models.Resource.id == store.resource).values(
            type=models.ResourceType.USER_ARCHIVE, parent_resource_id=owner))
    return SimpleNamespace(id=box, parent_resource_id=owner)


def copy(mid, *, message_id="<1@x>", made=MADE, received="2020-01-01T00:00:00Z"):
    return {"id": mid, "internetMessageId": message_id, "createdDateTime": made, "receivedDateTime": received}


async def test_only_our_own_copy_of_an_archive_mail_carries_the_mark(store, disk, mailbox):
    old_way = {"enrich_status": "enriched", "raw": {"internetMessageId": "<1@x>", "createdDateTime": MADE, "subject": "nul \0"}}
    await seed(store, disk, [mail()], extra=old_way)
    new_way = {"enrich_status": "enriched", "enrich_source": "fts", "raw": {"internetMessageId": "<2@x>", "createdDateTime": MADE}}
    await seed(store, disk, [mail()], extra=new_way)
    messages = [copy("ours"), copy("ours too"),
                copy("the user's own", made="2020-01-01T00:00:05Z"), copy("moved by the user", made="2026-12-26T05:03:12Z"),
                copy("another mail", message_id="<3@x>"), copy("never copied", message_id="<2@x>"),
                copy("no id", message_id=None), {"id": "id only"}]
    async with store.factory() as db:
        assert await eng.preview_copies_among(db, mailbox, messages) == {"ours", "ours too"}
        assert await eng.preview_copies_among(db, SimpleNamespace(parent_resource_id=uuid4()), messages) == set()      # somebody else
        assert await eng.preview_copies_among(db, SimpleNamespace(parent_resource_id=None), messages) == set()


async def test_ordinary_deleted_mail_costs_no_query(mailbox):
    assert await eng.preview_copies_among(None, mailbox, [copy("m", made="2020-01-01T00:00:05Z")] * 5) == set()
