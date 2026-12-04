"""Chat blob source resource

Revision ID: 0042
Revises: 0041
Create Date: 2026-12-04

A chat attachment linking a stored OneDrive file (0041) reads that file's bytes where the backup
worker wrote them: the OneDrive resource's shard (SeaweedStore.shard_for(tenant, resource)), not
the backend's default store. chat_blob_objects.source_resource_id names that resource; every chat
blob reader opens the row through shared.chat_capture_storage.open_chat_blob_store. NULL (every
existing row) keeps reading the default store exactly as before.

ADD COLUMN without a default is catalog-only (no rewrite) but takes ACCESS EXCLUSIVE briefly, so it
runs under the migration lock timeout. Downgrade drops it only after the code is rolled back
(older code never links, and ignores the column).
"""

from typing import Union

from alembic import op
from shared.migration_guard import lock_timeout

revision: str = "0042"
down_revision: Union[str, None] = "0041"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with lock_timeout(op.get_bind(), "0042 chat_blob_objects ADD COLUMN source_resource_id"):
        op.execute("ALTER TABLE chat_blob_objects ADD COLUMN IF NOT EXISTS source_resource_id UUID")


def downgrade() -> None:
    with lock_timeout(op.get_bind(), "0042 chat_blob_objects DROP COLUMN source_resource_id"):
        op.execute("ALTER TABLE chat_blob_objects DROP COLUMN IF EXISTS source_resource_id")
