"""SharePoint library files stored under their display folder

Revision ID: 0048
Revises: 0047
Create Date: 2026-12-10

SharePoint restore points taken before 2026-11-04 stored document-library files (item_type FILE in a
SHAREPOINT_SITE snapshot) under Graph's raw '/drives/<id>/root:...' folder_path; snapshot-service maps
them to '{site}/lists/{library}{sub}' only when it lists them (_sharepoint_library_folder). The Recovery
tree now selects and counts folders by stored path, so this stores that display path once. Rows whose
library cannot be found keep their path (the read-time mapping and restore still handle them).

Batched (BATCH_SIZE rows per transaction, committed per batch) so a tenant with millions of legacy rows
neither holds one transaction nor loads them all. Keyset by external_id within each snapshot: it walks
uq_snapshot_items_snap_ext_type (snapshot_id, external_id, item_type) in order, so each snapshot's rows
are read once in all (keyed by id, every batch re-read the snapshot's FILE rows to sort them: ~806M-row
tables at TM). Idempotent: a
rewritten row no longer starts with '/drives/'. Data only.
"""

from typing import Union
from urllib.parse import unquote

from alembic import op
from sqlalchemy import text
from shared.migration_guard import lock_timeout

revision: str = "0048"
down_revision: Union[str, None] = "0047"
branch_labels = None
depends_on = None

BATCH_SIZE = 5000

# Literal SQL: a migration must not change when application code does.
SITE_SNAPSHOTS_SQL = """
SELECT s.id, s.resource_id FROM snapshots s JOIN resources r ON r.id = s.resource_id
 WHERE r.type::text = 'SHAREPOINT_SITE'
 ORDER BY s.resource_id, s.id
"""

# The site's libraries, newest capture per URL (a renamed library shows under its current name).
LIBRARIES_SQL = """
SELECT name, folder_path, web_url, site_label FROM (
    SELECT DISTINCT ON (si.metadata->>'web_url') si.name, si.folder_path, s.created_at,
           si.metadata->>'web_url' AS web_url, si.metadata->>'site_label' AS site_label
      FROM snapshot_items si JOIN snapshots s ON s.id = si.snapshot_id
     WHERE s.resource_id = :rid AND si.item_type = 'SHAREPOINT_LIST'
       AND COALESCE(si.metadata->>'web_url', '') <> ''
     ORDER BY si.metadata->>'web_url', s.created_at DESC, si.id) lists
 ORDER BY created_at DESC
"""

BATCH_SQL = """
SELECT id, external_id, folder_path, metadata->'structured'->>'web_url' AS web_url,
       metadata->'structured'->>'site_label' AS site_label
  FROM snapshot_items
 WHERE snapshot_id = :sid AND external_id > :last AND item_type = 'FILE' AND folder_path LIKE '/drives/%'
 ORDER BY snapshot_id, external_id LIMIT :n
"""

UPDATE_SQL = """
UPDATE snapshot_items si SET folder_path = v.path
  FROM unnest(CAST(:ids AS uuid[]), CAST(:paths AS text[])) AS v(id, path)
 WHERE si.snapshot_id = :sid AND si.id = v.id AND si.folder_path LIKE '/drives/%'
"""


def display_folder(folder_path, web_url, site_label, libraries):
    """Copy of services/snapshot-service/main.py _sharepoint_library_folder (2026-12-10), frozen here;
    tests/services/test_sharepoint_library_folder_parity.py pins the two together."""
    if not (folder_path or "").startswith("/drives/"):
        return None
    url, site = unquote(web_url or ""), site_label
    for lib_url, name, list_site in libraries:
        if site or list_site:
            if url.lower().startswith(lib_url.lower() + "/"):
                sub = url[len(lib_url):].rsplit("/", 1)[0]
                return f"{site or list_site}/lists/{name}{sub}"
    return None


def _libraries(bind, resource_id):
    """(url, name, site) longest URL first, as snapshot-service builds them from the list rows."""
    libraries, seen = [], set()
    for name, folder_path, web_url, site_label in bind.execute(text(LIBRARIES_SQL), {"rid": resource_id}).all():
        url = unquote(web_url).rstrip("/")
        if url.lower() not in seen:
            seen.add(url.lower())
            libraries.append((url, name, site_label or (folder_path or "").rsplit("/lists", 1)[0] or None))
    libraries.sort(key=_url_length, reverse=True)
    return libraries


def _url_length(library):
    return len(library[0])


def upgrade() -> None:
    libraries = {}
    for snapshot_id, resource_id in op.get_bind().execute(text(SITE_SNAPSHOTS_SQL)).all():
        last = ""
        while True:
            bind = op.get_bind()
            rows = bind.execute(text(BATCH_SQL), {"sid": snapshot_id, "last": last, "n": BATCH_SIZE}).all()
            if not rows:
                break
            last = rows[-1].external_id
            if resource_id not in libraries:
                libraries[resource_id] = _libraries(bind, resource_id)
            mapped = [(r.id, path) for r in rows
                      if (path := display_folder(r.folder_path, r.web_url, r.site_label, libraries[resource_id]))]
            if mapped:
                with lock_timeout(bind, "0048 SharePoint library folder paths"):
                    bind.execute(text(UPDATE_SQL), {"sid": snapshot_id, "ids": [m[0] for m in mapped],
                                                    "paths": [m[1] for m in mapped]})
                with op.get_context().autocommit_block():
                    pass   # commit this batch
            if len(rows) < BATCH_SIZE:
                break


def downgrade() -> None:
    # Data only: the display path is what snapshot-service shows and restore reads for these rows
    # (raw '/drives/' paths are not recoverable from it, and nothing needs them back).
    pass
