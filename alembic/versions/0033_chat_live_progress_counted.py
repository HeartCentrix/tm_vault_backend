"""Chat live progress counts each published chat once

Revision ID: 0033
Revises: 0031
Create Date: 2026-12-03

snapshot_chat_inventories.live_new_items: the new items a published chat added to its backup's live
progress, NULL until counted. The refresh after each chat re-summed every inventory of the backup and
rewrote a per-chat JSON dict under the snapshot row lock: chats x chats for an adoption or first run
(6,205 chats: ~19M join probes, ~1.5 GB of TOAST/WAL). Now each refresh counts only chats still NULL.

Nullable, no default: a catalog-only change, but ALTER TABLE takes ACCESS EXCLUSIVE briefly, so it
runs under the migration lock timeout. Same DDL as the bootstrap (shared/database.py) and
scripts/2026_12_03_chat_live_progress.sql.
"""

from typing import Union

from alembic import op
from shared.migration_guard import lock_timeout

revision: str = "0033"
down_revision: Union[str, None] = "0031"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with lock_timeout(op.get_bind(), "0033 snapshot_chat_inventories ADD COLUMN"):
        op.execute("ALTER TABLE snapshot_chat_inventories ADD COLUMN IF NOT EXISTS live_new_items BIGINT")


def downgrade() -> None:
    with lock_timeout(op.get_bind(), "0033 snapshot_chat_inventories DROP COLUMN"):
        op.execute("ALTER TABLE snapshot_chat_inventories DROP COLUMN IF EXISTS live_new_items")
