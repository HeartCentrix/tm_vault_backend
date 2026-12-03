"""Snapshots inventory stamp

Revision ID: 0039
Revises: 0036
Create Date: 2026-12-04

Recovery read a restore point by unioning every earlier restore point of the resource, so a request
cost grew with the resource's history. snapshots.inventory_stamp marks a mail or archive restore
point whose own inventory (snapshot_items_effective) already holds everything that union shows,
minus what a backup saw deleted (1 = inherited from a stamped prior or a first run, 2 = a complete
enumeration). Readers then read that one point (shared/snapshot_reuse.restore_point). NULL keeps
today's union, so every existing row reads exactly as before.

ADD COLUMN without a default is catalog-only (no rewrite) but takes ACCESS EXCLUSIVE briefly, so it
runs under the migration lock timeout. The partial index is built CONCURRENTLY outside a
transaction; it holds only stamped rows. Downgrade drops both: losing stamps only makes reads slower.
"""

from typing import Union

from alembic import op
from shared.migration_guard import lock_timeout, require_valid_index

revision: str = "0039"
down_revision: Union[str, None] = "0036"
branch_labels = None
depends_on = None

# Literal SQL, kept in step with shared/database.py's bootstrap list by hand: a migration must
# not change when application code does.
INDEXES = {
    "ix_snapshots_inventory_stamp": "snapshots (resource_id, created_at) WHERE inventory_stamp IS NOT NULL",
}


def upgrade() -> None:
    with lock_timeout(op.get_bind(), "0039 snapshots ADD COLUMN inventory_stamp"):
        op.execute("ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS inventory_stamp SMALLINT")
    with op.get_context().autocommit_block():
        for name, target in INDEXES.items():
            op.execute(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} ON {target}")
    for name in INDEXES:
        require_valid_index(op.get_bind(), name, revision)


def downgrade() -> None:
    with op.get_context().autocommit_block():
        for name in INDEXES:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
    with lock_timeout(op.get_bind(), "0039 snapshots DROP COLUMN inventory_stamp"):
        op.execute("ALTER TABLE snapshots DROP COLUMN IF EXISTS inventory_stamp")
