"""Discovery staging unique key

Revision ID: 0045
Revises: 0044
Create Date: 2026-12-07

The discovery worker stages rows with INSERT ... ON CONFLICT (run_id, tenant_id, resource_type,
external_id), which needs a unique key on those columns. 20260616_0004 adds uq_staging_run_resource,
but a fresh install (bootstrap init_db, stamp 0006, upgrade head) never runs a revision before 0006,
and the bootstrap built only the non-unique idx_discovery_stage_lookup; so did a 5b00dad greenfield
install. There every discovery scope failed ("no unique or exclusion constraint matching the ON
CONFLICT specification") and a tenant discovered 0 resources (live, build 29a427b).

Where no unique key on those columns exists: deletes duplicate staging rows (transient: a run's rows
are deleted when it finishes), keeping the newest, then adds uq_staging_run_resource. Then drops the
non-unique idx_discovery_stage_lookup, which the key's index makes redundant. A database that came
through 20260616_0004 already has the key and no lookup index: nothing changes. The table is small;
ADD CONSTRAINT and DROP INDEX take ACCESS EXCLUSIVE, so the step runs under the migration lock timeout.
"""

from typing import Union

from alembic import op
from sqlalchemy import text
from shared.migration_guard import lock_timeout

revision: str = "0045"
down_revision: Union[str, None] = "0044"
branch_labels = None
depends_on = None

# Any valid, non-partial unique index on exactly these columns (any order) satisfies ON CONFLICT.
HAS_KEY_SQL = """SELECT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = to_regclass('resource_discovery_staging')
    AND i.indisunique AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indnatts = 4
    AND (SELECT array_agg(a.attname::text ORDER BY a.attname) FROM pg_attribute a
         WHERE a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey))
        = ARRAY['external_id', 'resource_type', 'run_id', 'tenant_id'])"""

DEDUP_SQL = """DELETE FROM resource_discovery_staging a USING resource_discovery_staging b
    WHERE a.id < b.id AND a.run_id = b.run_id AND a.tenant_id = b.tenant_id
      AND a.resource_type = b.resource_type AND a.external_id = b.external_id"""


def upgrade() -> None:
    conn = op.get_bind()
    with lock_timeout(conn, "0045 resource_discovery_staging unique key"):
        if not conn.scalar(text(HAS_KEY_SQL)):
            # Held to commit: no row staged between the dedup and the key.
            op.execute("LOCK TABLE resource_discovery_staging IN ACCESS EXCLUSIVE MODE")
            op.execute(DEDUP_SQL)
            op.execute("ALTER TABLE resource_discovery_staging ADD CONSTRAINT uq_staging_run_resource "
                       "UNIQUE (run_id, tenant_id, resource_type, external_id)")
        if conn.scalar(text("SELECT NOT indisunique FROM pg_index "
                            "WHERE indexrelid = to_regclass('idx_discovery_stage_lookup')")):
            op.execute("DROP INDEX idx_discovery_stage_lookup")


def downgrade() -> None:
    # Every lineage through 20260616_0004 had the key before 0045, and the worker's upsert needs it.
    pass
