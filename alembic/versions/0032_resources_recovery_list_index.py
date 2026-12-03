"""Recovery list index

Revision ID: 0032
Revises: 0031
Create Date: 2026-12-03

GET /resources/with-backups pages a tenant's listed (root, non-archived) resources ORDER BY
display_name, id. Without a matching index every page sorted all of the tenant's resources;
with it a page is an index range scan that stops after size + 1 rows. Each row's membership
probe ("has a COMPLETED/PARTIAL snapshot", own or a Tier-2 child's via the existing
ix_resources_parent_id) uses ix_snapshots_restore_points, so it never walks a resource's FAILED /
SKIPPED history (kept for the whole retention window): one index descent per probe.

Built CONCURRENTLY outside a transaction so neither table is ever write-locked. Needs only table
ownership, not superuser. If a concurrent build fails it leaves an INVALID index, which IF NOT
EXISTS would keep: the upgrade refuses until it is dropped.
"""

from typing import Union

from alembic import op
from shared.migration_guard import require_valid_index

revision: str = "0032"
down_revision: Union[str, None] = "0031"
branch_labels = None
depends_on = None

# Literal SQL, kept in step with shared/database.py's bootstrap list by hand: a migration must
# not change when application code does.
INDEXES = {
    "ix_resources_recovery_list":
        "resources (tenant_id, display_name, id) WHERE parent_resource_id IS NULL AND status <> 'ARCHIVED'",
    "ix_snapshots_restore_points": "snapshots (resource_id) WHERE status IN ('COMPLETED', 'PARTIAL')",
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
