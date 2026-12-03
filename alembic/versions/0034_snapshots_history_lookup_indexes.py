"""History lookup and foreign-key indexes

Revision ID: 0034
Revises: 0033
Create Date: 2026-12-03

After 0031 no "previous backup of this resource" lookup seq-scans snapshots, but they still read
every snapshot of the resource (1.3/8/34/296 ms at 1k/4k/16k/64k, cold 3-15 s; 10 years is
11-15k+ per resource):

* the Activity delta prior orders by completed_at, which no index has;
* the mail / Planner / copy priors skip reuse pointers, and a quiet mailbox's newest runs are all
  pointers, so a walk over (resource_id, created_at) reads the whole quiet period.

Both are partial: a third of TM's COMPLETED/PARTIAL snapshots are empty, and a quarter of its
resources had no non-empty one in 30 days. Queries must spell each predicate as literal SQL (no
bind parameters, no ::text cast) or the planner cannot use the index.

Tables that grow every run had foreign keys and per-chat lookups with no index, so each row
deleted on the other side, or each chat of each run, scanned the whole table:

* archive_item_work.receipt_item_id / copy_task_id (ON DELETE SET NULL): every snapshot_items
  delete (chat overlay compaction, mail/archive replace, snapshot cascades) and every copy task
  cascade ran one UPDATE ... WHERE fk = $1 per deleted row over the whole archive census;
* chat_capture_attempts.staged_inventory_id: every reused chat deletes its staged inventory, and
  catalogue GC looks attempts up by it;
* snapshot_chat_inventories.capture_attempt_id: catalogue GC deletes attempts;
* chat_capture_attempts (tenant_id, chat_id, created_at): shared-capture donor and incremental
  reuse lookups, per chat per run;
* copy_work_tasks (resource_queue_key) live tasks: every seal asks whether the resource's copy
  queue is live while holding the global copy lock; ix_copy_task_ready read every live task.

Built CONCURRENTLY outside a transaction (0031 pattern): no write lock. A failed concurrent build
leaves an INVALID index, which IF NOT EXISTS would keep: the upgrade refuses until it is dropped.
Chained after 0033 when the TM scale fixes were integrated.
"""

from typing import Union

from alembic import op
from shared.migration_guard import require_valid_index

revision: str = "0034"
down_revision: Union[str, None] = "0033"
branch_labels = None
depends_on = None

# Literal SQL, kept in step with shared/database.py's bootstrap list by hand: a migration must
# not change when application code does.
INDEXES = {
    "ix_snapshots_resource_prior": "snapshots (resource_id, completed_at) "
                                   "WHERE status IN ('COMPLETED','PARTIAL') AND (item_count > 0 OR bytes_total > 0)",
    "ix_snapshots_resource_full": "snapshots (resource_id, created_at) "
                                  "WHERE status IN ('COMPLETED','PARTIAL') AND reuse_of_snapshot_id IS NULL "
                                  "AND reuse_chain_root_id IS NULL",
    "ix_archive_item_receipt": "archive_item_work (receipt_item_id) WHERE receipt_item_id IS NOT NULL",
    "ix_archive_item_copy_task": "archive_item_work (copy_task_id) WHERE copy_task_id IS NOT NULL",
    "ix_chat_capture_attempts_chat": "chat_capture_attempts (tenant_id, chat_id, created_at)",
    "ix_chat_capture_attempts_staged_inventory": "chat_capture_attempts (staged_inventory_id)",
    "ix_snapshot_chat_inventories_attempt": "snapshot_chat_inventories (capture_attempt_id)",
    "ix_copy_task_resource_live": "copy_work_tasks (resource_queue_key) WHERE state IN ('READY','RUNNING')",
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
