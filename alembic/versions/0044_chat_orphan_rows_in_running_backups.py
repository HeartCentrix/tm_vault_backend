"""Chat rows orphaned in running backups

Revision ID: 0044
Revises: 0043
Create Date: 2026-12-05

An older release's catalogue collector (5b00dad) deleted a running backup's crashed chat capture, its
attempt and staged inventory, and left the snapshot rows it had written. This release's collector keeps
a running backup's captures, but cannot clear rows left before the upgrade: the chat's next capture in
that backup inserts the same keys and fails on uq_snapshot_items_snap_ext_type (upgrade rehearsal
2026-12-05: three in-flight chat backups ended PARTIAL).

Deletes, in IN_PROGRESS snapshots only, chat rows that no inventory of their snapshot holds (neither a
published association nor a capture attempt's staged inventory). Such a row belongs to no capture; the
chat's next capture writes it again. An overlay's removals live in snapshot_overlay_removals and its
inherited rows in the base, so neither is touched. Finished snapshots are left as they are. One pass over
the running backups' chat rows (rehearsal: 2 s); a fresh install deletes nothing.
"""

from typing import Union

from alembic import op

revision: str = "0044"
down_revision: Union[str, None] = "0043"
branch_labels = None
depends_on = None

ORPHAN_ROWS_SQL = """
WITH running AS (
    SELECT id FROM snapshots WHERE status = 'IN_PROGRESS'
), live AS (
    SELECT sci.snapshot_id, sci.inventory_id FROM snapshot_chat_inventories sci JOIN running r ON r.id = sci.snapshot_id
    UNION
    SELECT a.snapshot_id, a.staged_inventory_id FROM chat_capture_attempts a JOIN running r ON r.id = a.snapshot_id
), keep AS (
    SELECT l.snapshot_id, ii.logical_key, ii.version_id
    FROM live l JOIN chat_inventory_items ii ON ii.inventory_id = l.inventory_id
)
DELETE FROM snapshot_items si
USING running r
WHERE si.snapshot_id = r.id AND si.chat_version_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM keep k WHERE k.snapshot_id = si.snapshot_id
                  AND k.logical_key = si.external_id AND k.version_id = si.chat_version_id)
"""


def upgrade() -> None:
    op.execute(ORPHAN_ROWS_SQL)


def downgrade() -> None:
    pass  # the rows were in no backup
