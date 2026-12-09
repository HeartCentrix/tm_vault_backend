"""One email in N mailboxes (To/CC/distribution list) downloaded each attachment N times.

Railway 2026-11-06, 10 mailboxes: 15,864 EMAIL copies of 9,728 distinct messages; 18,646
EMAIL_ATTACHMENT rows but 1,720 distinct contents, 991 MB pulled from Graph for 413 MB of distinct
bytes. Blob storage was already deduped by content hash, but only AFTER every copy's bytes had
come down from Graph. Now a copy whose attachments the tenant already stored (same
internetMessageId, name, Graph size, content type, inline flag; blob still readable) lists
attachment metadata only and points its own rows at the stored blob. The lookup reads a
per-tenant table of distinct attachment contents (mail_attachment_contents), never snapshot_items.
"""
from __future__ import annotations

import ast
import asyncio
import base64
import hashlib
import json
import os
import time
from datetime import datetime
from pathlib import Path
from types import MethodType, SimpleNamespace
from typing import Any, Dict, Iterable, List, Optional, Tuple
from uuid import uuid4
import uuid

import pytest
import pytest_asyncio
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

from shared.database import Base
from shared.graph_batch import BatchResponse
import shared.models as models
from shared.provider_admission import ProviderDeferred
from shared.provider_runtime import ProviderBudgetExhausted, ProviderTurnDeferred

pytestmark = pytest.mark.integration

REPORT = b"%PDF" + b"r" * 40_000
LOGO = b"\x89PNG" + b"l" * 3_000


def _graph_attachments(mailbox: str) -> List[Dict[str, Any]]:
    """Graph gives every mailbox copy its own attachment ids; size is Graph's, not len(bytes)."""
    return [
        {"id": f"{mailbox}-att-report", "@odata.type": "#microsoft.graph.fileAttachment",
         "name": "Q3 report.pdf", "contentType": "application/pdf", "size": len(REPORT) + 180,
         "isInline": False, "contentId": None, "contentBytes": base64.b64encode(REPORT).decode()},
        {"id": f"{mailbox}-att-logo", "@odata.type": "#microsoft.graph.fileAttachment",
         "name": "image001.png", "contentType": "image/png", "size": len(LOGO) + 150,
         "isInline": True, "contentId": "image001.png@01DB", "contentBytes": base64.b64encode(LOGO).decode()},
    ]


class Graph:
    """Fake Graph that counts list/content sub-requests and attachment bytes it sent."""

    def __init__(self, mailbox: str, attachments=None, internet_message_id=None):
        self.attachments = attachments if attachments is not None else _graph_attachments(mailbox)
        self.internet_message_id = internet_message_id
        self.calls = 0
        self.bytes = 0
        self.id_lookups = 0
        self.content_batches = []
        self.value_reads = []

    async def batch(self, requests):
        out = {}
        content_requests = [r for r in requests if "/attachments/" in r.url]
        if content_requests:
            self.content_batches.append(len(content_requests))
        for r in requests:
            self.calls += 1
            if "/attachments" not in r.url:     # GET message ?$select=internetMessageId
                self.id_lookups += 1
                assert r.url.endswith("?$select=internetMessageId"), r.url
                out[r.id] = BatchResponse(r.id, 200, {}, {"id": r.id, "internetMessageId": self.internet_message_id})
                continue
            if "/attachments/" in r.url:  # GET one small attachment with contentBytes
                attachment_id = r.url.rsplit("/", 1)[-1]
                att = next(a for a in self.attachments if a["id"] == attachment_id)
                self.bytes += len(base64.b64decode(att["contentBytes"]))
                out[r.id] = BatchResponse(r.id, 200, {}, att)
                continue
            assert "$select=" in r.url, r.url
            selected = r.url.split("$select=", 1)[1].split("&")[0].split(",")
            value = []
            for att in self.attachments:
                value.append({k: v for k, v in att.items() if k in selected or k == "@odata.type"
                              or f"microsoft.graph.fileAttachment/{k}" in selected})
            out[r.id] = BatchResponse(r.id, 200, {}, {"value": value})
        return out

    async def get_message_attachment_content(self, user_id, message_id, attachment_id):
        # Large attachments and content-batch fallback stream from $value.
        self.calls += 1
        self.value_reads.append((message_id, attachment_id))
        data = base64.b64decode(next(a["contentBytes"] for a in self.attachments if a["id"] == attachment_id))
        self.bytes += len(data)
        return data


class Store:
    def __init__(self):
        self.blobs: Dict[str, bytes] = {}

    async def get_blob_properties(self, container, path):
        data = self.blobs.get(f"{container}/{path}")
        return None if data is None else {"size": len(data)}


@pytest_asyncio.fixture
async def env(monkeypatch):
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires explicitly configured disposable PostgreSQL")
    schema = "mail_att_reuse_" + uuid4().hex
    engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema}, "statement_cache_size": 0})
    import shared.mail_attachment_reuse as reuse
    async with engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(reuse, "async_session_factory", factory)
    monkeypatch.setattr(reuse, "_table_ready", None)
    backend = uuid4()
    async with factory.begin() as s:
        s.add(models.StorageBackend(id=backend, kind="azure", name=uuid4().hex,
              endpoint="https://storage.invalid", config={}, secret_ref="synthetic-reference"))

    store = Store()

    async def put(container, path, content, shard, **kwargs):
        store.blobs[f"{container}/{path}"] = content
        return {"success": True, "blob_path": path}

    async def put_dedup(tenant_id, content_hash, container, path, content, shard, **kwargs):
        return await put(container, path, content, shard)

    import shared.azure_storage as storage
    monkeypatch.setattr(storage, "upload_blob_with_dedup", put_dedup)

    path = Path(__file__).resolve().parents[2] / "workers/backup-worker/main.py"
    tree = ast.parse(path.read_text())
    names = {"_usermail_backup_attachments", "EnumerationFailed", "mailbox_batch_concurrency",
             "_mail_attachment_parents_done", "_drop_unresolved_mail_attachments", "small_attachment_reader", "mail_attachment_batch_max_bytes",
             "gather_bounded"}
    nodes = [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
             and n.name in names]
    nodes.insert(0, next(n for n in tree.body if isinstance(n, ast.Assign)
                        and any(isinstance(t, ast.Name) and t.id == "_MAIL_ATT_BATCH_BYTES" for t in n.targets)))
    ns = dict(asyncio=asyncio, os=os, hashlib=hashlib, time=time, json=json, uuid=uuid, datetime=datetime,
              Dict=Dict, List=List, Optional=Optional, Tuple=Tuple, Any=Any, Iterable=Iterable,
              GraphClient=object, Resource=object,
              Snapshot=object, Tenant=object, SnapshotItem=models.SnapshotItem,
              azure_storage_manager=SimpleNamespace(get_shard_for_resource=lambda *a: store,
                                                   get_container_name=lambda tenant, kind: f"backup-{kind}-{str(tenant)[:8]}",
                                                   build_blob_path=lambda *parts: "/".join(map(str, parts))),
              upload_blob_with_retry=put, _MAIL_ATTACHMENT_INLINE_MAX_BYTES=0,
              _maybe_inline_attachment=lambda content, max_bytes=None: None,
              _extract_cid_refs_from_body=lambda body: set(),
              ProviderDeferred=ProviderDeferred, ProviderBudgetExhausted=ProviderBudgetExhausted,
              ProviderTurnDeferred=ProviderTurnDeferred)
    saved_early = []

    async def save_early(items):
        # The worker's own upsert; here, the same rows a caller persists (with this test's backend).
        async with factory.begin() as s:
            for item in items:
                item.backend_id = backend
                s.add(item)
        saved_early.extend(items)
    ns.update(async_session_factory=factory, select=select, _save_mail_attachment_items=save_early)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), ns)
    worker = SimpleNamespace(worker_id="test-mail-reuse")
    worker._usermail_backup_attachments = MethodType(ns["_usermail_backup_attachments"], worker)

    tenants: Dict[str, uuid.UUID] = {}

    async def tenant(label="tm"):
        if label not in tenants:
            tid = uuid4()
            async with factory.begin() as s:
                org = models.Organization(name="Synthetic", slug=uuid4().hex)
                s.add(org)
                await s.flush()
                s.add(models.Tenant(id=tid, org_id=org.id, display_name=label))
            tenants[label] = tid
        return tenants[label]

    async def backup(mailbox, graph, internet_message_id="<q3-report@tm.example>", tenant_label="tm"):
        """Capture one mailbox copy of the message and persist its rows like the worker does."""
        tid = await tenant(tenant_label)
        rid, jid, sid = uuid4(), uuid4(), uuid4()
        async with factory.begin() as s:
            s.add(models.Resource(id=rid, tenant_id=tid, type=models.ResourceType.USER_MAIL,
                                  external_id=mailbox, display_name=mailbox))
            await s.flush()
            s.add(models.Job(id=jid, type=models.JobType.BACKUP, tenant_id=tid, resource_id=rid,
                             status=models.JobStatus.RUNNING))
            await s.flush()
            s.add(models.Snapshot(id=sid, resource_id=rid, job_id=jid, backend_id=backend,
                                  status=models.SnapshotStatus.IN_PROGRESS))
        msg = {"id": f"{mailbox}-msg", "hasAttachments": True, "subject": "Q3 report"}
        if internet_message_id is not None:
            msg["internetMessageId"] = internet_message_id
        items, size = await worker._usermail_backup_attachments(
            graph, SimpleNamespace(id=rid), SimpleNamespace(id=sid), SimpleNamespace(id=tid), mailbox, [msg])
        async with factory.begin() as s:
            for item in items:
                item.backend_id = backend
                s.add(item)
        return items

    yield SimpleNamespace(backup=backup, store=store, factory=factory, worker=worker, tenant=tenant,
                          backend=backend, saved_early=saved_early)
    async with engine.begin() as conn:
        await conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
    await engine.dispose()


def _restorable(items, mailbox, store):
    by_id = {i.external_id: i for i in items}
    assert set(by_id) == {f"{mailbox}-msg::{mailbox}-att-report", f"{mailbox}-msg::{mailbox}-att-logo"}
    report, logo = by_id[f"{mailbox}-msg::{mailbox}-att-report"], by_id[f"{mailbox}-msg::{mailbox}-att-logo"]
    for item, content in ((report, REPORT), (logo, LOGO)):
        assert item.extra_data["parent_item_id"] == f"{mailbox}-msg"
        assert item.extra_data["resolved"] is True
        assert item.content_hash == item.content_checksum == hashlib.sha256(content).hexdigest()
        assert item.content_size == len(content)
        assert any(path.endswith(item.blob_path) and data == content for path, data in store.blobs.items())
    assert logo.extra_data["is_inline"] is True and logo.extra_data["content_id"] == "image001.png@01DB"
    assert logo.name == "image001.png" and logo.extra_data["content_type"] == "image/png"
    assert report.extra_data["is_inline"] is False and report.name == "Q3 report.pdf"


async def _three_mailboxes(env):
    graphs = [Graph(m) for m in ("alice", "bob", "carol")]
    for mailbox, graph in zip(("alice", "bob", "carol"), graphs):
        _restorable(await env.backup(mailbox, graph), mailbox, env.store)
    return graphs


async def test_same_message_in_three_mailboxes_downloads_attachments_once(env):
    graphs = await _three_mailboxes(env)
    one_copy = len(REPORT) + len(LOGO)
    # All copies list metadata. Only Alice downloads attachment content.
    assert [g.bytes for g in graphs] == [one_copy, 0, 0]
    assert [g.calls for g in graphs] == [3, 1, 1]  # one listing + two content sub-requests for Alice
    assert [g.content_batches for g in graphs] == [[2], [], []]
    assert all(not g.value_reads for g in graphs)
    async with env.factory() as s:
        rows = (await s.execute(text("SELECT external_id, blob_path FROM snapshot_items "
                                     "WHERE item_type = 'EMAIL_ATTACHMENT'"))).all()
        # One content row per distinct attachment, not per mailbox copy.
        contents = (await s.execute(text("SELECT name, content_id FROM mail_attachment_contents"))).all()
    assert len(rows) == 6 and len({r.blob_path for r in rows}) == 2
    assert sorted(contents) == [("Q3 report.pdf", None), ("image001.png", "image001.png@01DB")]


async def test_lookup_is_a_primary_key_probe_not_a_snapshot_items_scan(env):
    import shared.mail_attachment_reuse as reuse
    async with env.factory() as s:
        await s.execute(text("SET LOCAL enable_seqscan = off"))
        plan = "\n".join(r[0] for r in await s.execute(
            text("EXPLAIN " + reuse._CANDIDATES_SQL.text),
            {"tenant": uuid4(), "imids": ["<a@x>", "<b@x>"]}))
    assert "snapshot_items" not in plan and "mail_attachment_contents_pkey" in plan, plan


async def test_kill_switch_restores_per_copy_download(env, monkeypatch):
    monkeypatch.setenv("MAIL_ATTACHMENT_CROSS_MAILBOX_REUSE", "false")
    graphs = await _three_mailboxes(env)
    assert [g.bytes for g in graphs] == [len(REPORT) + len(LOGO)] * 3


async def test_size_mismatch_downloads(env):
    await env.backup("alice", Graph("alice"))
    changed = _graph_attachments("bob")
    changed[0]["size"] += 1
    bob = Graph("bob", changed)
    await env.backup("bob", bob)
    assert bob.bytes == len(REPORT) + len(LOGO)


async def test_name_mismatch_downloads(env):
    await env.backup("alice", Graph("alice"))
    changed = _graph_attachments("bob")
    changed[0]["name"] = "Q3 report (1).pdf"
    bob = Graph("bob", changed)
    await env.backup("bob", bob)
    assert bob.bytes == len(REPORT) + len(LOGO)


async def test_listing_without_internet_message_id_looks_it_up_and_reuses(env):
    """A mail delta cursor created before internetMessageId was selected keeps its old $select, so
    changed messages arrive without it (Railway 2026-11-06: a PDF sent to three mailboxes was
    downloaded three times, mail_attachment_contents stayed empty). The id is looked up, 20 messages
    per $batch, and reuse works."""
    imid = "<q3-report@tm.example>"
    alice = Graph("alice", internet_message_id=imid)
    _restorable(await env.backup("alice", alice, internet_message_id=None), "alice", env.store)
    bob = Graph("bob", internet_message_id=imid)
    _restorable(await env.backup("bob", bob, internet_message_id=None), "bob", env.store)
    assert (alice.id_lookups, bob.id_lookups) == (1, 1)
    assert bob.bytes == 0


@pytest.mark.parametrize("imid", [None, ""])
async def test_missing_internet_message_id_downloads(env, imid):
    await env.backup("alice", Graph("alice"), internet_message_id=imid)
    bob = Graph("bob")
    _restorable(await env.backup("bob", bob, internet_message_id=imid), "bob", env.store)
    assert bob.bytes == len(REPORT) + len(LOGO)


async def test_reuse_never_crosses_tenants(env):
    await env.backup("alice", Graph("alice"), tenant_label="tm")
    other = Graph("bob")
    _restorable(await env.backup("bob", other, tenant_label="other"), "bob", env.store)
    assert other.bytes == len(REPORT) + len(LOGO)


async def test_missing_blob_downloads_and_replaces_the_content_row(env):
    await env.backup("alice", Graph("alice"))
    env.store.blobs.clear()
    bob = Graph("bob")
    bob_items = await env.backup("bob", bob)
    _restorable(bob_items, "bob", env.store)
    assert bob.bytes == len(REPORT) + len(LOGO)
    async with env.factory() as s:
        paths = set((await s.execute(text("SELECT blob_path FROM mail_attachment_contents"))).scalars())
    assert paths == {i.blob_path for i in bob_items}
    carol = Graph("carol")
    await env.backup("carol", carol)
    assert carol.bytes == 0


async def test_two_attachments_sharing_a_key_are_downloaded(env):
    """Same name/size/type/inline flag, different bytes: the key cannot tell them apart."""
    def twins(mailbox):
        atts = _graph_attachments(mailbox)[:1]
        twin = dict(atts[0], id=f"{mailbox}-att-twin",
                    contentBytes=base64.b64encode(REPORT.replace(b"r", b"t")).decode())
        return atts + [twin]
    await env.backup("alice", Graph("alice", twins("alice")))
    bob = Graph("bob", twins("bob"))
    await env.backup("bob", bob)
    assert bob.bytes == 2 * len(REPORT)


async def test_lookup_failure_downloads_instead_of_failing_the_backup(env, monkeypatch):
    import shared.mail_attachment_reuse as reuse
    await env.backup("alice", Graph("alice"))

    def broken():
        raise ConnectionError("pool exhausted")

    monkeypatch.setattr(reuse, "async_session_factory", broken)
    bob = Graph("bob")
    _restorable(await env.backup("bob", bob), "bob", env.store)
    assert bob.bytes == len(REPORT) + len(LOGO)


async def test_without_the_contents_table_reuse_stays_off(env, monkeypatch):
    """A worker deployed before the table exists downloads as before instead of failing."""
    import shared.mail_attachment_reuse as reuse
    await env.backup("alice", Graph("alice"))
    async with env.factory.begin() as s:
        await s.execute(text("DROP TABLE mail_attachment_contents"))
    monkeypatch.setattr(reuse, "_table_ready", None)  # a worker started without the table
    bob = Graph("bob")
    await env.backup("bob", bob)
    assert bob.bytes == len(REPORT) + len(LOGO)


async def test_paused_turn_resumes_after_the_messages_it_stored(env, monkeypatch):
    """fresh-1 2026-12-05: a paused turn threw away every finished message and the next turn
    started again from the first one, so big mailboxes never finished. The resumed turn reads
    which messages are already stored from this snapshot's rows (real Postgres lookup)."""
    tid = await env.tenant()
    rid, jid, sid = uuid4(), uuid4(), uuid4()
    async with env.factory.begin() as s:
        s.add(models.Resource(id=rid, tenant_id=tid, type=models.ResourceType.USER_MAIL,
                              external_id="mbx", display_name="mbx"))
        await s.flush()
        s.add(models.Job(id=jid, type=models.JobType.BACKUP, tenant_id=tid, resource_id=rid,
                         status=models.JobStatus.RUNNING))
        await s.flush()
        s.add(models.Snapshot(id=sid, resource_id=rid, job_id=jid, backend_id=env.backend,
                              status=models.SnapshotStatus.IN_PROGRESS))
    monkeypatch.setenv("MAIL_ATT_BATCH_MAX_BYTES", "65536")
    slow_bytes = b"x" * 131072
    slow = {"id": "m2-att", "@odata.type": "#microsoft.graph.fileAttachment", "name": "big.bin",
            "contentType": "application/octet-stream", "size": len(slow_bytes), "isInline": False}

    class PausingGraph(Graph):
        def __init__(self):
            super().__init__("mbx")
            self.listed, self.pause = [], [ProviderDeferred(None, 30)]

        async def batch(self, requests):
            ordinary = [r for r in requests if "/messages/m2/attachments?" not in r.url]
            out = await super().batch(ordinary)
            for r in requests:
                if "/attachments?" in r.url:
                    self.listed.append(r.id)
                if "/messages/m2/attachments?" in r.url:
                    out[r.id] = BatchResponse(r.id, 200, {}, {"value": [slow]})
            return out

        async def get_message_attachment_content(self, user_id, message_id, attachment_id):
            self.value_reads.append((message_id, attachment_id))
            if self.pause:
                raise self.pause.pop()
            return slow_bytes

    graph = PausingGraph()

    def turn():
        return env.worker._usermail_backup_attachments(graph, SimpleNamespace(id=rid), SimpleNamespace(id=sid),
            SimpleNamespace(id=tid), "mbx", [{"id": "m1"}, {"id": "m2"}])

    with pytest.raises(ProviderDeferred):
        await turn()
    assert {i.extra_data["parent_item_id"] for i in env.saved_early} == {"m1"}
    items, _ = await turn()
    assert graph.listed == ["m1", "m2", "m2"]
    assert graph.content_batches == [2]
    assert graph.value_reads == [("m2", "m2-att"), ("m2", "m2-att")]
    assert [i.external_id for i in items] == ["m2::m2-att"] and items[0].extra_data["resolved"] is True
    assert items[0].content_size == len(slow_bytes)
