"""P3: mail bodies in the email blob container instead of the snapshot_items row.

The owner's requirement: the Recovery page shows every mail exactly as before (list, open with
HTML body/headers/recipients, cid images, attachment list, search, folder tick), and restore and
PST/MBOX/EML export produce byte-identical output, for old rows (body in the row) and new rows
(body in the blob) alike, forever. A body that cannot be read is a loud failure (502 on open,
a failed item on restore/export), never a slim or empty body.

Synthetic messages only."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
import hashlib
import json
import os
import re
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

from shared.database import Base
import shared.models as models
from shared import mail_raw
from tests.integration.test_mail_overlay_postgres import _load

pytestmark = pytest.mark.integration
OK = models.SnapshotStatus.COMPLETED
KEEP = 2048


def _message(n, **over):
    msg = {
        "@odata.etag": f'W/"etag-{n}"', "id": f"AAMk-{n}", "createdDateTime": f"2026-11-0{n}T09:00:00Z",
        "receivedDateTime": f"2026-11-0{n}T10:00:00Z", "sentDateTime": f"2026-11-0{n}T09:59:00Z",
        "hasAttachments": False, "internetMessageId": f"<synthetic-{n}@example.test>",
        "subject": f"Synthetic {n}", "bodyPreview": "Synthetic preview text", "importance": "normal",
        "parentFolderId": "folder-inbox", "changeKey": f"ck-{n}", "conversationId": f"conv-{n}",
        "isRead": True, "isDraft": False, "categories": ["Blue"],
        "flag": {"flagStatus": "notFlagged"},
        "body": {"contentType": "html", "content": "<html><body><p>" + "Synthetic body. " * 200 + "</p></body></html>"},
        "sender": {"emailAddress": {"name": "Ann Sender", "address": "ann@example.test"}},
        "from": {"emailAddress": {"name": "Ann Sender", "address": "ann@example.test"}},
        "toRecipients": [{"emailAddress": {"name": "Bo Reader", "address": "bo@example.test"}}],
        "ccRecipients": [], "bccRecipients": [], "replyTo": [],
        "internetMessageHeaders": [{"name": "X-Synthetic", "value": str(n)}],
    }
    msg.update(over)
    return msg


MESSAGES = [
    _message(1, hasAttachments=True, body={"contentType": "html", "content":
             '<p>Logo below</p><img src="cid:logo@synthetic">' + "<p>filler</p>" * 300}),
    _message(2, body={"contentType": "html", "content": "Grüße – ☃ nul[\x00] " * 200}),
    _message(3, toRecipients=[{"emailAddress": {"name": f"Person {i}", "address": f"p{i}@example.test"}}
                              for i in range(400)]),
    _message(4, body={"contentType": "text", "content": ""},
             internetMessageHeaders=[{"name": f"X-H{i}", "value": "v" * 40} for i in range(60)]),
    _message(5, subject=None),
    {"id": "AAMk-6", "subject": "Small", "bodyPreview": "tiny", "parentFolderId": "folder-inbox",
     "body": {"contentType": "text", "content": "tiny"}, "receivedDateTime": "2026-11-06T10:00:00Z",
     "from": {"emailAddress": {"name": "Ann", "address": "ann@example.test"}}},
]
BIG = [m["id"] for m in MESSAGES if len(json.dumps(m).encode()) > KEEP]
# ->> on metadata is refused for a row holding a \u0000 escape anywhere in it; the mail list sorts
# through nul_safe_metadata, and a body-in-blob row no longer holds the body at all.
DUMPS = lambda m: json.dumps(m).encode()   # stands in for the writer's _json_dumps_bytes
NO_NUL = [m for m in MESSAGES if "\\u0000" not in json.dumps(m)]


class Store:
    """Object store with the shard surface the upload/download helpers use."""
    kind = "seaweedfs"

    def __init__(self, backend_id):
        self.backend_id, self.blobs, self.puts, self.heads, self.fail = backend_id, {}, [], [], set()
        self.down = False

    async def upload_blob(self, container, path, content, overwrite=True, metadata=None, **kwargs):
        self.puts.append(path)
        if self.down or hashlib.sha256(content).hexdigest() in self.fail:
            return {"success": False, "error": "synthetic outage"}
        self.blobs[(container, path)] = bytes(content)
        return {"success": True, "blob_path": path}

    async def get_blob_properties(self, container, path):
        self.heads.append(path)
        data = self.blobs.get((container, path))
        return None if data is None else {"size": len(data)}

    async def download_blob(self, container, path):
        if self.down:
            raise ConnectionError("synthetic outage")
        return self.blobs.get((container, path))


@pytest_asyncio.fixture
async def vault(monkeypatch):
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires explicitly configured disposable PostgreSQL")
    schema = "mail_body_blob_test_" + uuid4().hex
    engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema}, "statement_cache_size": 0})
    async with engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    import shared.database
    monkeypatch.setattr(shared.database, "async_session_factory", factory)
    from shared.config import settings
    monkeypatch.setattr(settings, "RETRY_DELAY_MS", 0)
    monkeypatch.delenv("MAIL_BODY_INLINE_MAX_BYTES", raising=False)
    tenant, resource, backend = uuid4(), uuid4(), uuid4()
    async with factory.begin() as session:
        org = models.Organization(name="Synthetic", slug=uuid4().hex)
        session.add(org)
        await session.flush()
        session.add(models.Tenant(id=tenant, org_id=org.id, display_name="Synthetic"))
        session.add(models.StorageBackend(id=backend, kind="seaweedfs", name=uuid4().hex,
                    endpoint="https://storage.invalid", config={}, secret_ref="synthetic-reference"))
        await session.flush()
        session.add(models.Resource(id=resource, tenant_id=tenant, type=models.ResourceType.USER_MAIL,
                                    external_id="mailbox-alpha", display_name="Synthetic mailbox"))
    clock = [datetime(2026, 11, 6, 10)]
    store = Store(backend)
    from shared.azure_storage import azure_storage_manager
    container = azure_storage_manager.get_container_name(str(tenant), "email")
    monkeypatch.setattr(azure_storage_manager, "get_shard_for_resource", lambda *a: store)
    monkeypatch.setattr(azure_storage_manager, "get_shard_for_item", lambda item: store)

    async def snapshot(status=models.SnapshotStatus.IN_PROGRESS, base=None):
        job, sid = uuid4(), uuid4()
        clock[0] += timedelta(minutes=10)
        async with factory.begin() as session:
            session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=tenant, resource_id=resource,
                                   status=models.JobStatus.RUNNING))
            await session.flush()
            session.add(models.Snapshot(id=sid, resource_id=resource, job_id=job, backend_id=backend, status=status,
                                        started_at=clock[0], created_at=clock[0], item_count=len(MESSAGES),
                                        bytes_total=1, new_item_count=1, bytes_added=1, extra_data={},
                                        overlay_base_id=base))
        return sid, job

    def rows_for(sid, messages=MESSAGES):
        """(row, body bytes) as the USER_MAIL writer builds them."""
        out = []
        for m in messages:
            body = json.dumps(m).encode()
            out.append(({
                "id": uuid4(), "snapshot_id": sid, "tenant_id": tenant, "external_id": m["id"],
                "item_type": "EMAIL", "name": (m.get("subject") or "(no subject)")[:255],
                "folder_path": "Inbox", "content_size": len(body), "content_hash": hashlib.md5(body).hexdigest(),
                "extra_data": {"raw": m}, "content_checksum": None,
            }, body))
        return out

    async def capture(sid, messages=MESSAGES, *, breaker=None, shard=None):
        """Write one mailbox page the way the backup writer does; returns the inserted rows."""
        rows = await mail_raw.externalize_rows(
            [r for r, _ in rows_for(sid, messages)], dumps=DUMPS, tenant_id=tenant, resource_id=resource, snapshot_id=sid,
            stamp="20261106T101000", shard=shard or store, container=container,
            breaker=breaker or mail_raw.UploadBreaker())
        async with factory.begin() as session:
            for row in rows:
                session.add(models.SnapshotItem(backend_id=backend, created_at=datetime(2026, 11, 6, 9), **row))
        return rows

    async def items(sid):
        async with factory() as session:
            found = (await session.scalars(select(models.SnapshotItem).where(
                models.SnapshotItem.snapshot_id == sid))).all()
            return {row.external_id: row for row in found}

    yield SimpleNamespace(factory=factory, snapshot=snapshot, capture=capture, items=items, store=store,
                          container=container, tenant=tenant, resource=resource, rows_for=rows_for)
    await engine.dispose()


async def _old_and_new(vault, monkeypatch, messages=MESSAGES):
    """The same mailbox captured with the flag unset (old style) and set (body in blob)."""
    monkeypatch.delenv("MAIL_BODY_INLINE_MAX_BYTES", raising=False)
    old, _ = await vault.snapshot(OK)
    await vault.capture(old, messages)
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    new, _ = await vault.snapshot(OK)
    await vault.capture(new, messages)
    return old, new


# ------------------------------------------------------------------------------------------ S2


async def test_flag_unset_rows_are_exactly_as_before(vault):
    sid, _ = await vault.snapshot(OK)
    expected = [row for row, _ in vault.rows_for(sid)]
    rows = await vault.capture(sid)
    strip = lambda r: {k: v for k, v in r.items() if k != "id"}
    assert [strip(r) for r in rows] == [strip(r) for r in expected]
    assert vault.store.puts == []


async def test_flag_set_moves_big_bodies_to_the_blob_and_keeps_small_ones(vault, monkeypatch):
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    sid, _ = await vault.snapshot(OK)
    before = {row["external_id"]: (row, body) for row, body in vault.rows_for(sid)}
    snapshot_before = json.dumps(MESSAGES, sort_keys=True)
    rows = {r["external_id"]: r for r in await vault.capture(sid)}
    assert json.dumps(MESSAGES, sort_keys=True) == snapshot_before    # the Graph message is never changed
    assert BIG and "AAMk-6" not in BIG
    for ext, row in rows.items():
        old, body = before[ext]
        assert (row["content_size"], row["content_hash"], row["external_id"]) == (
            old["content_size"], old["content_hash"], old["external_id"])
        if ext not in BIG:
            assert not row.get("blob_path")
            assert row["extra_data"] == old["extra_data"]
            continue
        blob = vault.store.blobs[(vault.container, row["blob_path"])]
        assert blob == body and json.loads(blob) == old["extra_data"]["raw"]
        assert row["content_checksum"] == hashlib.sha256(blob).hexdigest()
        assert f"/{sid}/20261106T101000/msg_{row['content_checksum'][:40]}" in row["blob_path"]
        assert row["extra_data"] == {"raw": mail_raw.slim_raw(old["extra_data"]["raw"]), "raw_in_blob": True}


async def test_an_upload_failure_leaves_the_row_fully_inline(vault, monkeypatch):
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    sid, _ = await vault.snapshot(OK)
    vault.store.fail = {hashlib.sha256(json.dumps(MESSAGES[0]).encode()).hexdigest()}
    rows = {r["external_id"]: r for r in await vault.capture(sid)}
    assert rows["AAMk-1"]["extra_data"] == {"raw": MESSAGES[0]} and not rows["AAMk-1"].get("blob_path")
    assert rows["AAMk-2"]["extra_data"]["raw_in_blob"] is True


async def test_twenty_failures_in_a_row_open_the_breaker(vault, monkeypatch):
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    sid, _ = await vault.snapshot(OK)
    vault.store.down = True
    breaker = mail_raw.UploadBreaker()
    many = [_message(1, id=f"AAMk-x{i}") for i in range(40)]
    rows = await mail_raw.externalize_rows(
        [r for r, _ in vault.rows_for(sid, many)], dumps=DUMPS, tenant_id=vault.tenant, resource_id=vault.resource, snapshot_id=sid,
        stamp="20261106T101000", shard=vault.store, container=vault.container, breaker=breaker, concurrency=1)
    assert breaker.open and all(r["extra_data"] == {"raw": m} for r, m in zip(rows, many))
    puts = len(vault.store.puts)
    assert puts == 20 * 3                                  # 20 messages x 3 tries, then nothing
    await mail_raw.externalize_rows(
        [r for r, _ in vault.rows_for(sid, many[:5])], dumps=DUMPS, tenant_id=vault.tenant, resource_id=vault.resource, snapshot_id=sid,
        stamp="20261106T101000", shard=vault.store, container=vault.container, breaker=breaker)
    assert len(vault.store.puts) == puts


async def test_a_replayed_page_reuses_the_same_key_without_a_second_put(vault, monkeypatch):
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    sid, _ = await vault.snapshot(OK)
    first = await mail_raw.externalize_rows(
        [r for r, _ in vault.rows_for(sid)], dumps=DUMPS, tenant_id=vault.tenant, resource_id=vault.resource, snapshot_id=sid,
        stamp="20261106T101000", shard=vault.store, container=vault.container, breaker=mail_raw.UploadBreaker())
    puts = list(vault.store.puts)
    again = await mail_raw.externalize_rows(
        [r for r, _ in vault.rows_for(sid)], dumps=DUMPS, tenant_id=vault.tenant, resource_id=vault.resource, snapshot_id=sid,
        stamp="20261106T101000", shard=vault.store, container=vault.container, breaker=mail_raw.UploadBreaker())
    assert vault.store.puts == puts and len(puts) == len(BIG)
    assert [r.get("blob_path") for r in again] == [r.get("blob_path") for r in first]


async def test_azure_blob_backend_keeps_bodies_inline(vault, monkeypatch):
    """The Azure `{container}_expire` age rule would delete body blobs current snapshots still use."""
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    sid, _ = await vault.snapshot(OK)
    azure = Store(vault.store.backend_id)
    azure.kind = "azure_blob"
    rows = await vault.capture(sid, shard=azure)
    assert azure.puts == [] and all(r["extra_data"] == {"raw": m} for r, m in zip(rows, MESSAGES))


def test_both_mail_writers_and_tier1_externalize():
    import ast
    from pathlib import Path
    tree = ast.parse((Path(__file__).parents[2] / "workers/backup-worker/main.py").read_text())
    calls = {fn.name for fn in ast.walk(tree) if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef))
             and any(isinstance(n, ast.Attribute) and n.attr in ("externalize_rows", "marker_row")
                     for n in ast.walk(fn))}
    assert {"_backup_user_content_parallel", "_backup_mailboxes_parallel", "_persist_tier1_mail_items"} <= calls
    # The writers hand over rows only: no per-page copy of every body is kept (flag off or on);
    # externalize_rows re-serializes just the rows it moves.
    for fn in ast.walk(tree):
        if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)) and fn.name in (
                "_backup_user_content_parallel", "_backup_mailboxes_parallel"):
            assert not any(isinstance(n, ast.Name) and n.id == "bodies" for n in ast.walk(fn)), fn.name
    assert "backup_message_batch" not in {fn.name for fn in ast.walk(tree) if isinstance(fn, ast.AsyncFunctionDef)}


def _sweep_select_sql():
    import ast
    from pathlib import Path
    tree = ast.parse((Path(__file__).parents[2] / "services/backup-scheduler/main.py").read_text())
    return next(ast.literal_eval(n.value) for n in tree.body if isinstance(n, ast.Assign)
                and getattr(n.targets[0], "id", None) == "CANCELLED_SWEEP_BLOBS_SQL")


async def test_the_cancelled_run_sweep_keeps_only_body_in_blob_mail_blobs(vault, monkeypatch):
    """A cancelled run's blobs are reclaimed, old mail rows' included (flag off changes nothing);
    only body-in-blob rows are kept back, since their blob may be the only copy of the body. A
    row holding a \\u0000 escape must not break the query."""
    old, _ = await vault.snapshot(OK)
    rows = await vault.capture(old)
    async with vault.factory.begin() as session:
        await session.execute(text("UPDATE snapshot_items SET blob_path = 'tier1/' || external_id WHERE snapshot_id = :s"),
                              {"s": old})
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    await vault.capture(old, [_message(8)])
    async with vault.factory() as session:
        found = (await session.execute(text(_sweep_select_sql()), {"sid": old})).all()
    marker = (await vault.items(old))["AAMk-8"].blob_path
    assert sorted(p for p, *_ in found) == sorted(f"tier1/{r['external_id']}" for r in rows)
    assert marker not in {p for p, *_ in found}


# ------------------------------------------------------------------------------------------ S1


def _api():
    return _load("p3_snapshot_api", "services/snapshot-service/main.py")


async def _recovery_view(vault, sid, with_list=True):
    """Everything the Recovery page and its endpoints return for this snapshot, ids stripped."""
    api = _api()
    out = {}
    if with_list:
        async with vault.factory() as db:
            listing = await api.list_snapshot_emails(str(sid), page=1, size=500, folder=None, search=None,
                                                     source=None, category=None, bodies="none", db=db)
        out["list"] = sorted(json.dumps({k: v for k, v in e.items() if k not in ("id", "snapshotId")},
                                        sort_keys=True) for e in listing["content"])
    rows = await vault.items(sid)
    for ext, row in rows.items():
        async with vault.factory() as db:
            detail = await api.get_snapshot_item_detail(str(sid), str(row.id), db=db)
            content = await api.get_item_content(str(sid), str(row.id), download=False, db=db)
        out[ext] = (json.dumps(detail.metadata), detail.contentSize, detail.name, json.dumps(content))
    return out


async def test_recovery_open_list_and_content_are_identical_for_old_and_blob_rows(vault, monkeypatch):
    # The list unions the resource's snapshots up to the one asked for (newest row wins), so the
    # list pair goes first, before any snapshot holds the \u0000 row.
    old, new = await _old_and_new(vault, monkeypatch, NO_NUL)
    view = await _recovery_view(vault, old)
    assert len(view["list"]) == len(NO_NUL) and await _recovery_view(vault, new) == view
    old, new = await _old_and_new(vault, monkeypatch)
    assert sum(1 for r in (await vault.items(new)).values() if r.blob_path) == len(BIG)
    assert await _recovery_view(vault, new, with_list=False) == await _recovery_view(vault, old, with_list=False)


async def test_opening_a_blob_mail_writes_nothing_back_to_the_row(vault, monkeypatch):
    _, new = await _old_and_new(vault, monkeypatch)
    before = {k: (r.extra_data, r.blob_path) for k, r in (await vault.items(new)).items()}
    await _recovery_view(vault, new, with_list=False)
    assert {k: (r.extra_data, r.blob_path) for k, r in (await vault.items(new)).items()} == before


async def test_a_missing_or_unreachable_body_is_a_502_never_a_slim_body(vault, monkeypatch):
    from fastapi import HTTPException
    _, new = await _old_and_new(vault, monkeypatch)
    api = _api()
    row = (await vault.items(new))["AAMk-1"]
    for break_it in ("missing", "unreachable", "checksum"):
        saved = dict(vault.store.blobs)
        if break_it == "missing":
            vault.store.blobs.pop((vault.container, row.blob_path))
        elif break_it == "unreachable":
            vault.store.down = True
        else:
            vault.store.blobs[(vault.container, row.blob_path)] = b'{"tampered": true}'
        for call in (lambda db: api.get_snapshot_item_detail(str(new), str(row.id), db=db),
                     lambda db: api.get_item_content(str(new), str(row.id), download=False, db=db)):
            async with vault.factory() as db:
                with pytest.raises(HTTPException) as err:
                    await call(db)
            assert err.value.status_code == 502
            assert err.value.detail == {"error": "MAIL_BODY_UNAVAILABLE", "reason": break_it}
        vault.store.blobs, vault.store.down = saved, False


def _restore_modules():
    restore = _load("p3_restore_main", "workers/restore-worker/main.py")
    import mail_export, mail_fetch, mail_restore  # noqa: F401  (siblings on sys.path after _load)
    from pst_writers.mail import MailPstWriter
    return restore, mail_export, mail_restore, MailPstWriter


def _norm_mime(data: bytes) -> bytes:
    # The mbox "From " separator carries the export's wall-clock time; boundaries are random.
    data = re.sub(rb"(?m)^From (\S+) [A-Z][a-z]{2} [A-Z][a-z]{2} .*$", rb"From \1 DATE", data)
    for boundary in set(re.findall(rb'boundary="?([^";\r\n]+)', data)):
        data = data.replace(boundary, b"BOUNDARY")
    return data


async def _exports(vault, sid):
    """EML and MBOX bytes, PST collect JSON, zip/JSON export payloads, and both restore payloads."""
    restore, mail_export, mail_restore, MailPstWriter = _restore_modules()
    rows = await vault.items(sid)
    order = sorted(rows, key=lambda e: e)
    out = {}
    for fmt in ("EML", "MBOX"):
        task = mail_export.FolderExportTask(
            folder_name="Inbox", items=[rows[e] for e in order], shard=vault.store,
            source_container=vault.container, dest_container="dst", dest_blob_prefix="job/Inbox",
            split_bytes=10 ** 9, block_size=1024, fetch_batch_size=4, queue_maxsize=4, format=fmt,
            include_attachments=True, manifest=None)
        result = await task.run()
        out[fmt] = ([_norm_mime(b) for _, b in result.produced_inline_members], result.failed_items)
    for e in order:
        pst = await MailPstWriter()._collect_graph_item(rows[e], vault.store, vault.container)
        out["pst", e] = json.dumps(pst)
    worker = restore.RestoreWorker.__new__(restore.RestoreWorker)
    worker.worker_id = "t"
    for e in order:
        out["zip", e] = json.dumps(await worker._load_snapshot_item_payload(rows[e], "email"))

    sent = []

    class Graph:
        async def json_create_non_draft_message(self, user, folder, payload):
            sent.append(json.dumps([folder, payload]))
            return "new-id"

        async def patch_sender_extended_properties(self, user, mid, **kw):
            sent.append(json.dumps(kw))

        async def patch_original_timestamps(self, user, mid, restore_key=None, **kw):   # the key names the row
            sent.append(json.dumps(kw))

    target = SimpleNamespace(external_id="user-1", tenant_id=vault.tenant, type=SimpleNamespace(value="MAILBOX"))
    engine = mail_restore.MailRestoreEngine(Graph(), target, mail_restore.MODE_SEPARATE, separate_folder_root="/R")
    for e in order:
        outcome = await engine.restore_one_message(rows[e], folder_id="f1", sieve={}, attachments=[])
        sent.append(outcome.outcome)
    async with vault.factory() as session:
        for e in order:
            await worker._restore_email_to_mailbox(Graph(), target, rows[e], session)
    out["graph"] = sent
    return out


async def test_eml_mbox_pst_and_restore_output_is_identical_for_old_and_blob_rows(vault, monkeypatch):
    old, new = await _old_and_new(vault, monkeypatch)
    before, after = await _exports(vault, old), await _exports(vault, new)
    assert before["EML"][1] == [] and before["MBOX"][1] == []
    assert len(before["EML"][0]) == len(MESSAGES) and before["graph"].count("created") == len(MESSAGES)
    assert after == before


async def test_restore_and_export_fail_the_item_when_the_body_is_gone(vault, monkeypatch):
    _, new = await _old_and_new(vault, monkeypatch)
    restore, mail_export, mail_restore, MailPstWriter = _restore_modules()
    rows = await vault.items(new)
    gone = rows["AAMk-1"]
    vault.store.blobs.pop((vault.container, gone.blob_path))
    task = mail_export.FolderExportTask(
        folder_name="Inbox", items=list(rows.values()), shard=vault.store, source_container=vault.container,
        dest_container="dst", dest_blob_prefix="job/Inbox", split_bytes=10 ** 9, block_size=1024,
        fetch_batch_size=4, queue_maxsize=4, format="EML", include_attachments=True, manifest=None)
    result = await task.run()
    assert [f["id"] for f in result.failed_items] == ["AAMk-1"] and len(result.produced_inline_members) == 5
    with pytest.raises(mail_raw.MailRawUnavailable):
        await MailPstWriter()._collect_graph_item(gone, vault.store, vault.container)
    worker = restore.RestoreWorker.__new__(restore.RestoreWorker)
    worker.worker_id = "t"
    with pytest.raises(mail_raw.MailRawUnavailable):
        await worker._load_snapshot_item_payload(gone, "email")

    posted = []

    class Graph:
        async def json_create_non_draft_message(self, *a):
            posted.append(a)
            return "new-id"

    target = SimpleNamespace(external_id="user-1", tenant_id=vault.tenant, type=SimpleNamespace(value="MAILBOX"))
    engine = mail_restore.MailRestoreEngine(Graph(), target, mail_restore.MODE_SEPARATE, separate_folder_root="/R")
    outcome = await engine.restore_one_message(gone, folder_id="f1", sieve={}, attachments=[])
    assert (outcome.outcome, outcome.reason) == ("failed", "body_unavailable")
    async with vault.factory() as session:
        with pytest.raises(mail_raw.MailRawUnavailable):
            await worker._restore_email_to_mailbox(Graph(), target, gone, session)
    assert posted == []


# ------------------------------------------------------------------------------------------ S3


async def _lazy(vault, target, job, **kwargs):
    from shared.mail_inline_attachments import externalize_prior_mail_bodies
    return await externalize_prior_mail_bodies(
        vault.factory, tenant_id=vault.tenant, resource_id=vault.resource, target_snapshot_id=target,
        current_job_id=job, shard=vault.store, container=vault.container, **kwargs)


async def test_the_carry_moves_old_bodies_including_overlay_base_rows_and_output_is_unchanged(vault, monkeypatch):
    base, _ = await vault.snapshot(OK)
    await vault.capture(base)                                  # flag unset: old-style rows
    prior, _ = await vault.snapshot(OK, base=base)
    await vault.capture(prior, [_message(7)])                  # the overlay's own row
    async with vault.factory.begin() as session:
        session.add(models.SnapshotOverlayRemoval(snapshot_id=prior, item_type="EMAIL", external_id="AAMk-3"))
    view_before, export_before = await _recovery_view(vault, base, with_list=False), await _exports(vault, base)
    hidden_before = (await vault.items(base))["AAMk-3"].extra_data
    target, job = await vault.snapshot()

    assert await _lazy(vault, target, job) == 0                # flag unset: nothing moves
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    moved = await _lazy(vault, target, job, batch_rows=2)
    assert moved == len(BIG) - 1 + 1                           # base rows minus the hidden one, plus AAMk-7

    base_rows, prior_rows = await vault.items(base), await vault.items(prior)
    for ext in BIG:
        if ext == "AAMk-3":
            continue
        row = base_rows[ext]
        assert f"/{base}/" in row.blob_path and row.extra_data["raw_in_blob"] is True
        blob = vault.store.blobs[(vault.container, row.blob_path)]
        assert hashlib.sha256(blob).hexdigest() == row.content_checksum
        assert json.loads(blob) == next(m for m in MESSAGES if m["id"] == ext)
    assert base_rows["AAMk-3"].extra_data == hidden_before and base_rows["AAMk-3"].blob_path is None
    assert f"/{prior}/" in prior_rows["AAMk-7"].blob_path
    assert await _recovery_view(vault, base, with_list=False) == view_before
    assert await _exports(vault, base) == export_before
    puts = len(vault.store.puts)
    assert await _lazy(vault, target, job) == 0 and len(vault.store.puts) == puts


async def test_racing_carries_move_each_row_once(vault, monkeypatch):
    prior, _ = await vault.snapshot(OK)
    await vault.capture(prior)
    target, job = await vault.snapshot()
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    counts = await asyncio.gather(_lazy(vault, target, job, batch_rows=2), _lazy(vault, target, job, batch_rows=3))
    assert sum(counts) == len(BIG)


async def test_an_outage_leaves_rows_inline_and_the_next_carry_moves_them(vault, monkeypatch):
    prior, _ = await vault.snapshot(OK)
    await vault.capture(prior)
    target, job = await vault.snapshot()
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    vault.store.down = True
    assert await _lazy(vault, target, job, batch_rows=2) == 0
    assert len(vault.store.puts) <= 2 * 3                     # stopped after the first failed batch
    assert all(r.blob_path is None for r in (await vault.items(prior)).values())
    vault.store.down = False
    assert await _lazy(vault, target, job) == len(BIG)


async def test_the_time_budget_stops_the_pass_and_the_next_carry_resumes(vault, monkeypatch):
    prior, _ = await vault.snapshot(OK)
    await vault.capture(prior)
    target, job = await vault.snapshot()
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    first = await _lazy(vault, target, job, batch_rows=1, budget_s=0)
    assert first == 1                                          # one batch always runs
    assert first + await _lazy(vault, target, job) == len(BIG)


async def test_a_row_with_a_nul_escape_moves_and_reads_back_identically(vault, monkeypatch):
    """AAMk-2's body holds a \\u0000 escape (the json column accepts it, jsonb and ->> do not)."""
    prior, _ = await vault.snapshot(OK)
    await vault.capture(prior, [MESSAGES[1]])
    target, job = await vault.snapshot()
    before = await _recovery_view(vault, prior, with_list=False)
    monkeypatch.setenv("MAIL_BODY_INLINE_MAX_BYTES", str(KEEP))
    assert await _lazy(vault, target, job) == 1
    assert (await vault.items(prior))["AAMk-2"].extra_data["raw_in_blob"] is True
    after = await _recovery_view(vault, prior)                 # the list now works for this mailbox too
    assert len(after.pop("list")) == 1 and after == before


async def test_recovery_list_works_for_an_inline_row_with_a_nul_escape(vault, monkeypatch):
    """One inline row holding a \\u0000 escape (flag unset) no longer fails the whole mailbox list."""
    monkeypatch.setattr(_api(), "_count_session_factory", vault.factory)
    sid, _ = await vault.snapshot(OK)
    await vault.capture(sid)
    view = await _recovery_view(vault, sid)
    assert len(view.pop("list")) == len(MESSAGES)
    assert json.loads(view["AAMk-2"][0])["raw"]["body"]["content"].startswith("Grüße – ☃ nul[\x00]")


async def test_restore_to_mailbox_reads_from_the_items_own_backend(vault, monkeypatch):
    """Restore reads bodies and attachments where export does: azure_storage_manager.get_shard_for_item
    (the row's backend), not a shard picked by tenant id alone."""
    from shared.azure_storage import azure_storage_manager
    _, new = await _old_and_new(vault, monkeypatch)
    restore, mail_export, mail_restore, MailPstWriter = _restore_modules()
    monkeypatch.setattr(azure_storage_manager, "get_shard_for_resource", lambda *a: Store(uuid4()))
    rows = await vault.items(new)
    vault.store.blobs[(vault.container, "t/r/s/20261106T101000/att_logo")] = b"logo-bytes"
    att = SimpleNamespace(blob_path="t/r/s/20261106T101000/att_logo", backend_id=vault.store.backend_id,
                          tenant_id=vault.tenant)

    class Graph:
        async def json_create_non_draft_message(self, *a):
            return "new-id"

        async def patch_sender_extended_properties(self, *a, **k):
            pass

        async def patch_original_timestamps(self, *a, **k):
            pass

    target = SimpleNamespace(external_id="user-1", tenant_id=vault.tenant, type=SimpleNamespace(value="MAILBOX"))
    engine = mail_restore.MailRestoreEngine(Graph(), target, mail_restore.MODE_SEPARATE, separate_folder_root="/R")
    outcome = await engine.restore_one_message(rows["AAMk-1"], folder_id="f1", sieve={}, attachments=[])
    assert outcome.outcome == "created"
    assert await engine._read_attachment_blob(att) == b"logo-bytes"
    worker = restore.RestoreWorker.__new__(restore.RestoreWorker)
    worker.worker_id = "t"
    async with vault.factory() as session:
        await worker._restore_email_to_mailbox(Graph(), target, rows["AAMk-1"], session)


async def test_content_for_rows_without_the_marker_is_unchanged_when_no_azure_shards(vault, monkeypatch):
    """Only body-in-blob rows read through the router without Azure shards; a row-held message
    that also has a blob (Tier-1) keeps today's /content answer from the row."""
    from shared.azure_storage import azure_storage_manager
    monkeypatch.setattr(azure_storage_manager, "shards", [])
    sid, _ = await vault.snapshot(OK)
    await vault.capture(sid, [MESSAGES[0]])
    row = (await vault.items(sid))["AAMk-1"]
    async with vault.factory.begin() as session:
        await session.execute(text("UPDATE snapshot_items SET blob_path = 'tier1/m1' WHERE id = :i"), {"i": row.id})
    vault.store.blobs[(vault.container, "tier1/m1")] = json.dumps({"from": "blob"}).encode()
    async with vault.factory() as db:
        content = await _api().get_item_content(str(sid), str(row.id), download=False, db=db)
    assert content == {"source": "metadata", "content": MESSAGES[0]}
