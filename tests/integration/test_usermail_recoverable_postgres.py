"""USER_MAIL backs up Recoverable Items when the policy says backup_exchange_recoverable, as the
Tier-1 mailbox path does (dev tenant 2026-12-11: 0 of 12,236 recoverable messages were in any
USER_MAIL backup while the shared mailbox's 2,578 were). The root has no delta, so it is listed in
full every run; an unchanged message copies its prior row (no upload, not new), a changed or new one
is stored fresh, one gone from the listing is not carried. Attachments of fresh messages are handed
to USER_MAIL's attachment step (its Graph user id is not the resource's external_id)."""
from __future__ import annotations

from datetime import datetime, timedelta
import importlib.util
import os
import re
from pathlib import Path
import sys
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")

from shared.database import Base, SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION
import shared.models as models

pytestmark = pytest.mark.integration
ROOT = Path(__file__).parents[2]


def _worker_module():
    name = "bw_usermail_recoverable"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, ROOT / "workers" / "backup-worker" / "main.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


class Graph:
    """The recoverable root of one user ('u1'); the Graph user id is NOT the resource's external_id."""

    def __init__(self):
        self.tree = {"RF-del": "/Recoverable Items/Deletions", "RF-log": "/Recoverable Items/Calendar Logging"}
        self.folders = {"RF-del": [], "RF-log": []}
        self.tree_error = None
        self.calls = []

    async def get_mail_folder_tree(self, user_id, well_known_root=None, with_stats=False):
        self.calls.append(("tree", user_id, well_known_root))
        if self.tree_error:
            raise self.tree_error
        return dict(self.tree)

    GRAPH_URL = "https://graph.test/v1.0"

    async def list_messages_in_folder(self, user_id, folder_id, top=999, select=None):
        self.calls.append(("list" if select is None else "ids", user_id, folder_id))
        keep = select.split(",") if select else None
        return [{k: v for k, v in m.items() if keep is None or k in keep} for m in self.folders[folder_id]]

    async def _get(self, url, params=None):
        mid = url.rsplit("/messages/", 1)[1]
        self.calls.append(("get", url.split("/users/")[1].split("/")[0], mid))
        for msgs in self.folders.values():
            for m in msgs:
                if m["id"] == mid:
                    return dict(m)
        raise RuntimeError("404 Not Found")

    async def list_message_attachments(self, user, msg_id):
        raise AssertionError("recoverable attachments belong to USER_MAIL's attachment step")


def msg(mid, ck, folder="RF-del", att=False):
    return {"id": mid, "changeKey": ck, "subject": mid, "parentFolderId": folder, "hasAttachments": att}


@pytest_asyncio.fixture
async def box(monkeypatch):
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires explicitly configured disposable PostgreSQL")
    schema = "usermail_recoverable_test_" + uuid4().hex
    engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema},
                                                    "statement_cache_size": 0})
    async with engine.begin() as conn:
        await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
        await conn.run_sync(Base.metadata.create_all)
        await conn.execute(text("CREATE UNIQUE INDEX uq_snapshot_items_snap_ext_type "
                                "ON snapshot_items (snapshot_id, external_id, item_type)"))
        await conn.execute(text("ALTER TABLE snapshot_items ALTER COLUMN backend_id DROP NOT NULL"))
        await conn.execute(text(SNAPSHOT_ITEMS_EFFECTIVE_FUNCTION))
    factory = async_sessionmaker(engine, expire_on_commit=False)
    tenant, backend, rid = uuid4(), uuid4(), uuid4()
    async with factory.begin() as session:
        org = models.Organization(name="Synthetic", slug=uuid4().hex)
        session.add(org)
        await session.flush()
        session.add(models.Tenant(id=tenant, org_id=org.id, display_name="Synthetic"))
        session.add(models.StorageBackend(id=backend, kind="azure", name=uuid4().hex,
                    endpoint="https://storage.invalid", config={}, secret_ref="synthetic-reference"))
        await session.flush()
        session.add(models.Resource(id=rid, tenant_id=tenant, type=models.ResourceType.USER_MAIL,
                                    external_id="u1:mail", display_name="Mail", extra_data={"user_id": "u1"}))

    w = _worker_module()
    monkeypatch.setattr(w, "async_session_factory", factory)
    uploads, degraded = [], []

    async def upload(container, path, data, shard, **kwargs):
        uploads.append(path.rsplit("/", 1)[-1])
        return {"success": True}
    monkeypatch.setattr(w, "upload_blob_with_retry", upload)
    monkeypatch.setattr(w, "azure_storage_manager", SimpleNamespace(
        get_shard_for_resource=lambda *a: None, get_container_name=lambda *a: "email",
        build_blob_path=lambda *parts: "/".join(map(str, parts))))

    graph, policy = Graph(), SimpleNamespace(backup_exchange_recoverable=True)
    fake = SimpleNamespace(worker_id="test")

    async def get_sla_policy(resource, message=None):
        return policy

    async def stamp(snapshot_id, reason):
        degraded.append(reason)
    fake.get_sla_policy, fake._stamp_snapshot_degraded = get_sla_policy, stamp
    for name in ("_list_secondary_mail", "_read_secondary_messages", "_persist_tier1_mail_items",
                 "_backup_message_attachments", "_without_preview_copies", "_note_mail_exclusions"):
        setattr(fake, name, getattr(w.BackupWorker, name).__get__(fake))
    resource = SimpleNamespace(id=rid, external_id="u1:mail", extra_data={"user_id": "u1"})
    clock = [datetime(2026, 12, 11, 10)]

    async def run():
        clock[0] += timedelta(hours=1)
        sid, job = uuid4(), uuid4()
        async with factory.begin() as session:
            session.add(models.Job(id=job, type=models.JobType.BACKUP, tenant_id=tenant, resource_id=rid,
                                   status=models.JobStatus.RUNNING))
            await session.flush()
            session.add(models.Snapshot(id=sid, resource_id=rid, job_id=job, backend_id=backend,
                                        status=models.SnapshotStatus.IN_PROGRESS, started_at=clock[0],
                                        created_at=clock[0]))
        uploads.clear()
        degraded.clear()
        graph.calls.clear()
        from shared import resource_progress as rp
        handle = rp.begin_turn(f"w-{sid}", snapshot=sid, type="USER_MAIL", name="Mail — Adele Vance")
        try:
            cands = await w.BackupWorker._usermail_recoverable_tier(
                fake, graph, resource, SimpleNamespace(id=sid, job_id=job), SimpleNamespace(id=tenant), "u1", {})
        finally:
            rp.end_turn(handle)
        step = rp._ENTRIES.pop(f"w-{sid}").step
        async with factory() as session:
            live = (await session.execute(text("SELECT item_count, new_item_count FROM snapshots WHERE id = :s"),
                                          {"s": sid})).one()
        async with factory.begin() as session:
            rows = (await session.execute(text(
                "SELECT external_id, folder_path, blob_path, metadata->>'source_mailbox' AS src "
                "FROM snapshot_items WHERE snapshot_id = :s AND item_type = 'EMAIL'"), {"s": sid})).all()
            new, _added = await w.BackupWorker._compute_snapshot_delta_from_prior(
                session, sid, rid, len(rows), 1, current_job_id=job)
            await session.execute(text("UPDATE snapshots SET status = 'COMPLETED', completed_at = :t, "
                                       "item_count = :n, bytes_total = 1 WHERE id = :s"),
                                  {"s": sid, "t": clock[0], "n": len(rows)})
        return SimpleNamespace(cands=[c[2] for c in cands], uploads=sorted(uploads), new=new, step=step,
                               live=tuple(live),
                               degraded=list(degraded), calls=list(graph.calls),
                               rows={r.external_id: (r.folder_path, r.blob_path, r.src) for r in rows})

    async def stored_raw(mid):
        async with factory() as session:
            return (await session.execute(text(
                "SELECT metadata->'raw' FROM snapshot_items WHERE external_id = :m AND item_type = 'EMAIL' "
                "ORDER BY created_at DESC LIMIT 1"), {"m": mid})).scalar()

    async def noted():
        async with factory() as session:
            return (await session.execute(text("SELECT extra_data->'mail_source_exclusions' FROM snapshots ORDER BY created_at DESC LIMIT 1"))).scalar()

    yield SimpleNamespace(run=run, graph=graph, policy=policy, stored_raw=stored_raw, noted=noted)
    await engine.dispose()


async def test_missing_expansion_requires_a_lookup_even_when_has_attachments_is_false(box):
    # An embedded Outlook item can have hasAttachments=false. Only an explicit
    # empty expansion certifies the parent without a second lookup.
    box.graph.folders["RF-del"] = [msg("opaque", "1"), dict(msg("empty", "1"), attachments=[])]
    first = await box.run()
    assert first.cands == ["opaque"] and not first.degraded


async def test_recoverable_items_are_backed_up_once_and_copied_forward_while_unchanged(box):
    box.graph.folders["RF-del"] = [msg("R1", "1", att=True), dict(msg("R2", "1"), attachments=[])]
    box.graph.folders["RF-log"] = [dict(msg("L1", "1", folder="RF-log"), attachments=[])]
    first = await box.run()
    assert first.rows["R1"][0] == "/Recoverable Items/Deletions" and first.rows["L1"][2] == "recoverable"
    assert set(first.rows) == {"R1", "R2", "L1"} and first.uploads == ["L1", "R1", "R2"]
    assert first.cands == ["R1"] and not first.degraded
    assert ("tree", "u1", "recoverableitemsroot") in first.calls

    assert first.rows["R1"][1]   # blob written
    # The logs and the live row say what is running: the step, and the stored rows before the settle.
    assert first.step == "recoverable items" and first.live == (3, 3)

    second = await box.run()   # nothing changed: rows copied, nothing uploaded, nothing new
    assert second.uploads == [] and second.cands == [] and second.new == 0
    assert second.rows == first.rows
    assert {c[0] for c in second.calls} == {"tree", "ids"}       # one id-only listing per folder

    box.graph.folders["RF-del"] = [msg("R2", "2", att=True)]     # R1 purged, R2 changed
    third = await box.run()
    assert set(third.rows) == {"R2", "L1"} and third.uploads == ["R2"] and third.cands == ["R2"]
    assert third.rows["L1"] == first.rows["L1"]
    assert [c for c in third.calls if c[0] in ("get", "list")] == [("get", "u1", "R2")]


async def test_recoverable_tier_logs_its_start_and_end_with_the_resource_name(box, capsys):
    box.graph.folders["RF-del"] = [msg("R1", "1"), msg("R2", "1")]
    await box.run()
    out = capsys.readouterr().out
    assert 'Recoverable Items: reading type=USER_MAIL name="Mail — Adele Vance"' in out
    assert re.search(r'Recoverable Items done type=USER_MAIL name="Mail — Adele Vance" .*2 listed, '
                     r'0 unchanged copied, 2 stored fresh, \d+ attachment message\(s\) queued in [\d.]+s', out)


async def test_many_changed_messages_in_a_folder_are_read_by_one_full_listing(box):
    box.graph.folders["RF-del"] = [msg(f"N{n:03d}", "1") for n in range(120)]
    out = await box.run()
    assert len(out.rows) == 120 and len(out.uploads) == 120
    assert [c[0] for c in out.calls if c[0] in ("get", "list")] == ["list"]
    stored = await box.stored_raw("N007")
    assert stored["subject"] == "N007" and stored["hasAttachments"] is False   # full message, not the id row


async def test_message_purged_between_listing_and_read_is_skipped(box, monkeypatch):
    box.graph.folders["RF-del"] = [msg("R1", "1"), msg("GONE", "1")]
    real_get = box.graph._get

    async def get(url, params=None):
        if url.endswith("/GONE"):
            raise RuntimeError("404 Not Found")
        return await real_get(url, params)
    monkeypatch.setattr(box.graph, "_get", get)
    out = await box.run()
    assert set(out.rows) == {"R1"} and not out.degraded


async def test_policy_without_recoverable_reads_nothing(box):
    box.policy.backup_exchange_recoverable = False
    box.graph.folders["RF-del"] = [msg("R1", "1")]
    out = await box.run()
    assert out.calls == [] and out.rows == {} and out.cands == []


async def test_unreadable_recoverable_root_settles_partial(box):
    box.graph.tree_error = RuntimeError("503 Service Unavailable")
    out = await box.run()
    assert out.rows == {} and out.degraded and "Recoverable Items" in out.degraded[0]


async def test_our_own_deleted_copies_of_archive_mail_are_not_backed_up_as_mail_but_named(box, monkeypatch):
    """Real Microsoft 2026-12-26: 851 copies an earlier build made to preview an archive were stored as new mail."""
    import shared.archive_enrichment as eng
    box.graph.folders["RF-del"] = [msg("mine", "1"), msg("copy", "1")]
    asked = []

    async def among(session, resource, messages):
        asked.append(sorted(m["id"] for m in messages))
        return {"copy"} & {m["id"] for m in messages}
    monkeypatch.setattr(eng, "preview_copies_among", among)
    first = await box.run()
    assert set(first.rows) == {"mine"} and not first.degraded and "copy" not in first.uploads
    assert [c for c in first.calls if c[0] == "get"] == [("get", "u1", "mine")]      # the copy is not even read
    assert (await box.noted())["vault_preview_copies"]["missing"] == 1
    again = await box.run()
    assert set(again.rows) == {"mine"} and asked == [["copy", "mine"], ["copy"]]

    async def slow(*a):
        raise TimeoutError("statement timeout")
    monkeypatch.setattr(eng, "preview_copies_among", slow)
    assert set((await box.run()).rows) == {"mine", "copy"}                           # in doubt it is mail
