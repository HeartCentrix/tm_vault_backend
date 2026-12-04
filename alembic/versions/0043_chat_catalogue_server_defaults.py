"""Chat catalogue server defaults

Revision ID: 0043
Revises: 0042
Create Date: 2026-12-04

The models give these NOT NULL columns server defaults, and so does a fresh install and 0011's
CREATE TABLE. A database greenfield-installed by an older release (5b00dad: the TM upgrade
rehearsal) got these tables from that release's models, which had no server defaults, and 0011's
CREATE TABLE IF NOT EXISTS then skipped them. A raw INSERT that omits one of them fails there only.
The copy-work defaults are the same value, respelled ('0'::bigint -> 0) so both installs read alike.
Existing rows are untouched.

Catalog-only (no rewrite), but ALTER TABLE takes ACCESS EXCLUSIVE briefly, so it runs under the
migration lock timeout. Idempotent: on a database that already has the defaults it changes nothing.
"""

from typing import Union

from alembic import op
from shared.migration_guard import lock_timeout

revision: str = "0043"
down_revision: Union[str, None] = "0042"
branch_labels = None
depends_on = None

# Literal SQL, as the fresh install stores it: a migration must not change when the models do.
DEFAULTS = {
    "chat_blob_objects": {"deletion_attempts": "0", "state": "'STAGING'", "uploaded_bytes": "0"},
    "chat_capture_attempts": {"evidence_history": "'[]'::json", "reused_inventory": "false", "state": "'CREATED'"},
    "chat_inventories": {"item_count": "0", "logical_bytes": "0", "state": "'STAGING'"},
    "snapshot_chat_inventories": {"uploaded_bytes": "0"},
    "copy_work_tasks": {"capture_attempt": "0", "execution_s": "0"},
    "copy_workflows": {"capture_attempt": "0"},
}


def upgrade() -> None:
    for table, columns in DEFAULTS.items():
        with lock_timeout(op.get_bind(), f"0043 {table} SET DEFAULT"):
            op.execute(f"ALTER TABLE {table} "
                       + ", ".join(f"ALTER COLUMN {c} SET DEFAULT {d}" for c, d in columns.items()))


def downgrade() -> None:
    # Every lineage reached through 0011 had these defaults before 0043, so they are kept.
    pass
