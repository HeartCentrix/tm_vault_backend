"""Snapshots per-resource history index

Revision ID: 0031
Revises: 0030
Create Date: 2026-12-03

Databases bootstrapped at 0006 (TM) have no index on snapshots.resource_id: the model's
index=True only reached create_all installs. Every "previous backup of this resource" lookup
(COPY_SOURCE_ELIGIBLE sources and priors, CHAT_CARRY / MAIL_CARRY, the chat gap check, archive
baselines) therefore seq-scanned all of snapshots: ~0.5 s per lookup at 1M rows, ~67 s at
10 years. They filter resource_id = :rid AND created_at < the target's and ORDER BY created_at
DESC, so (resource_id, created_at) serves both the filter and the order.

Built CONCURRENTLY outside a transaction so a large snapshots table is never write-locked.
Needs only table ownership, not superuser. If a concurrent build fails it leaves an INVALID
index, which IF NOT EXISTS would keep: the upgrade refuses until it is dropped.
"""

from typing import Union

from alembic import op
from shared.migration_guard import require_valid_index

revision: str = "0031"
down_revision: Union[str, None] = "0030"
branch_labels = None
depends_on = None

# Literal SQL, kept in step with shared/database.py's bootstrap list by hand: a migration must
# not change when application code does.
INDEXES = {
    "ix_snapshots_resource_created": "snapshots (resource_id, created_at)",
}


def upgrade() -> None:
    with op.get_context().autocommit_block():
        for name, target in INDEXES.items():
            op.execute(f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {name} ON {target}")
    for name in INDEXES:
        require_valid_index(op.get_bind(), name, revision)


def downgrade() -> None:
    with op.get_context().autocommit_block():
        for name in INDEXES:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
