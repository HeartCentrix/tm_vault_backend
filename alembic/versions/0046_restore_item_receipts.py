"""Restore item receipts

Revision ID: 0046
Revises: 0045
Create Date: 2026-12-10

A restore job re-delivered after a worker restart imported every Online Archive item its first run
had already imported again (a 2nd copy each): an archive item is an opaque MAPI blob, so nothing on
it says which restore made it. workers/restore-worker/archive_restore.py now records each item per
job as it imports it and a resumed run skips those. Rows go with their job (ON DELETE CASCADE).
Service boot's Base.metadata.create_all also creates the table. The foreign key takes a SHARE ROW
EXCLUSIVE lock on jobs (blocks job writes while held), so the step runs under the migration lock timeout.
"""

from typing import Union

from alembic import op
from shared.migration_guard import lock_timeout

revision: str = "0046"
down_revision: Union[str, None] = "0045"
branch_labels = None
depends_on = None

# Literal SQL: a migration must not change when application code does.
CREATE_SQL = """
CREATE TABLE IF NOT EXISTS restore_item_receipts (
    job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    snapshot_item_id UUID NOT NULL,
    state VARCHAR NOT NULL,
    target_item_id VARCHAR,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, snapshot_item_id)
)
"""


def upgrade() -> None:
    with lock_timeout(op.get_bind(), "0046 restore_item_receipts"):
        op.execute(CREATE_SQL)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS restore_item_receipts")
