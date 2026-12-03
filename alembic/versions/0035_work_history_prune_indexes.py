"""Work-history prune indexes

Revision ID: 0035
Revises: 0031
Create Date: 2026-12-03

The scheduler now deletes clean settled copy workflows older than WORK_HISTORY_DAYS (their tasks
cascade). archive_item_work.copy_task_id is ON DELETE SET NULL with no index, so every deleted task
scanned all of archive_item_work (41.9 s per 2,000 tasks at 300k rows). The partial copy_workflows
index lets the prune walk only its candidates, not every kept FAILED/PARTIAL/CANCELLED workflow.

Built CONCURRENTLY outside a transaction, as 0031. If a concurrent build fails it leaves an INVALID
index, which IF NOT EXISTS would keep: the upgrade refuses until it is dropped.
"""

from typing import Union

from alembic import op
from shared.migration_guard import require_valid_index

revision: str = "0035"
down_revision: Union[str, None] = "0031"
branch_labels = None
depends_on = None

# Literal SQL, kept in step with shared/database.py's bootstrap list by hand: a migration must
# not change when application code does.
INDEXES = {
    "ix_archive_item_copy_task": "archive_item_work (copy_task_id) WHERE copy_task_id IS NOT NULL",
    "ix_copy_workflow_prunable": "copy_workflows (completed_at) WHERE state = 'COMPLETED' AND NOT parent_settle_pending",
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
