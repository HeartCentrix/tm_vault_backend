"""0048 on Postgres: SharePoint library files captured before 2026-11-04 under Graph's raw
'/drives/<id>/root:...' folder_path are stored under the folder the Site view shows
('{site}/lists/{library}{sub}'), so a folder selection / folder count by path finds them. Already-display
rows, unmappable rows and other resources stay as they are; a second run changes nothing; batches commit."""
import importlib.util
import json
import os
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]
SITE = "Donor Desk"
LIB = "https://t.sharepoint.com/sites/DonorDesk/Shared%20Documents"


def _load():
    spec = importlib.util.spec_from_file_location("m0048", ROOT / "alembic/versions/0048_sharepoint_library_folder_paths.py")
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    return migration


def _migrate(conn, migration):
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    context = MigrationContext.configure(conn)
    with Operations.context(context):
        with context.begin_transaction():
            migration.upgrade()


async def test_0048_stores_legacy_library_files_under_their_display_folder(monkeypatch):
    url = os.environ.get("TMVAULT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires an explicitly disposable PostgreSQL database")
    migration = _load()
    monkeypatch.setattr(migration, "BATCH_SIZE", 2)
    name = "spfold_" + uuid.uuid4().hex[:12]
    engine = create_async_engine(url, connect_args={"statement_cache_size": 0,
                                                    "server_settings": {"search_path": name}})
    site, other, onedrive = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    old, new, od, oth = uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    rows = {}   # key -> (snapshot, item_type, name, folder_path, metadata)

    def legacy(key, web_url, snap=old, label=SITE, folder="/drives/b!x/root:/General"):
        rows[key] = (snap, "FILE", key, folder, {"structured": {"web_url": web_url, "site_label": label}})

    # the library was renamed between restore points: the newest name is what the Site view shows today
    rows["lib-old"] = (old, "SHAREPOINT_LIST", "Docs (old name)", f"{SITE}/lists", {"web_url": LIB})
    rows["lib-new"] = (new, "SHAREPOINT_LIST", "Documents", f"{SITE}/lists", {"web_url": LIB + "/", "site_label": SITE})
    # another site's library at the same URL (and newer) must not be used for this site's files
    rows["lib-other"] = (oth, "SHAREPOINT_LIST", "WRONG", "Other/lists", {"web_url": LIB, "site_label": "Other"})
    rows["lib-sub"] = (new, "SHAREPOINT_LIST", "Deep", f"{SITE}/lists", {"web_url": LIB + "/General/Deep%20Lib"})
    for i in range(5):                                              # > 1 batch at BATCH_SIZE 2
        legacy(f"f{i}.docx", f"{LIB}/General/f{i}.docx")
    legacy("root.docx", LIB.upper() + "/root.docx", folder="/drives/b!x/root:")
    legacy("deep.docx", LIB + "/General/Deep Lib/x/deep.docx")      # longest library URL wins
    legacy("nolabel.docx", LIB + "/nolabel.docx", label=None)       # the list's own site label
    legacy("elsewhere.docx", "https://t.sharepoint.com/sites/Other/Docs/a.docx")
    legacy("nourl.docx", None)
    rows["display.docx"] = (new, "FILE", "display.docx", f"{SITE}/lists/Documents/General",
                            {"structured": {"web_url": LIB + "/General/display.docx", "site_label": SITE}})
    rows["asset"] = (new, "SHAREPOINT_FILE", "asset", "/drives/b!x/root:/A", {"structured": {"web_url": LIB + "/A/asset"}})
    rows["od.docx"] = (od, "FILE", "od.docx", "/drives/b!x/root:/General",
                       {"structured": {"web_url": LIB + "/General/od.docx", "site_label": SITE}})
    ids = {k: uuid.uuid4() for k in rows}
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f'CREATE SCHEMA "{name}"'))
            await conn.execute(text("CREATE TABLE resources (id uuid PRIMARY KEY, type text)"))
            await conn.execute(text("CREATE TABLE snapshots (id uuid PRIMARY KEY, resource_id uuid, created_at timestamp)"))
            await conn.execute(text(
                "CREATE TABLE snapshot_items (id uuid, snapshot_id uuid, external_id text, item_type text, name text, "
                "folder_path text, metadata json, PRIMARY KEY (id, snapshot_id)) PARTITION BY HASH (snapshot_id)"))
            # The index 0048 walks in order (TM: uq_snapshot_items_snap_ext_type on ~806M rows).
            await conn.execute(text("CREATE UNIQUE INDEX uq_snapshot_items_snap_ext_type "
                                    "ON snapshot_items (snapshot_id, external_id, item_type)"))
            for i in range(2):
                await conn.execute(text(f"CREATE TABLE snapshot_items_p{i} PARTITION OF snapshot_items "
                                        f"FOR VALUES WITH (MODULUS 2, REMAINDER {i})"))
            for rid, rtype in ((site, "SHAREPOINT_SITE"), (other, "SHAREPOINT_SITE"), (onedrive, "ONEDRIVE")):
                await conn.execute(text("INSERT INTO resources VALUES (:i, :t)"), {"i": rid, "t": rtype})
            at = datetime(2026, 10, 1)
            for sid, rid, when in ((old, site, at), (new, site, at + timedelta(days=40)), (od, onedrive, at),
                                   (oth, other, at + timedelta(days=60))):
                await conn.execute(text("INSERT INTO snapshots VALUES (:i, :r, :c)"), {"i": sid, "r": rid, "c": when})
            for key, (sid, itype, nm, folder, md) in rows.items():
                await conn.execute(text("INSERT INTO snapshot_items VALUES (:i, :s, :e, :t, :n, :f, CAST(:m AS json))"),
                                   {"i": ids[key], "s": sid, "e": key, "t": itype, "n": nm, "f": folder,
                                    "m": json.dumps(md)})

        async def paths():
            async with engine.connect() as conn:
                got = (await conn.execute(text("SELECT id, folder_path FROM snapshot_items"))).all()
            by_id = {v: k for k, v in ids.items()}
            return {by_id[i]: f for i, f in got}

        before = await paths()
        async with engine.connect() as conn:
            await conn.run_sync(_migrate, migration)
            await conn.commit()
        after = await paths()
        async with engine.connect() as conn:
            await conn.run_sync(_migrate, migration)
            await conn.commit()
        assert await paths() == after                               # idempotent

        for i in range(5):
            assert after[f"f{i}.docx"] == f"{SITE}/lists/Documents/General"
        assert after["root.docx"] == f"{SITE}/lists/Documents"
        assert after["deep.docx"] == f"{SITE}/lists/Deep/x"
        assert after["nolabel.docx"] == f"{SITE}/lists/Documents"
        for untouched in ("elsewhere.docx", "nourl.docx", "display.docx", "asset", "od.docx",
                          "lib-old", "lib-new", "lib-sub", "lib-other"):
            assert after[untouched] == before[untouched], untouched
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA IF EXISTS "{name}" CASCADE'))
        await engine.dispose()
