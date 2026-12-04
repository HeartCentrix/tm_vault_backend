"""Chat blob content index

Revision ID: 0040
Revises: 0039
Create Date: 2026-12-04

Chat capture stored one object per message reference, so a file shared in many chats was stored once
per chat (rehearsal c6d7c6e: 42,080 attachment objects for 21,349 distinct contents, 44% of the bytes).
Capture now links this tenant's existing LIVE object with the same sha256 and size before uploading
(shared/chat_capture_storage.same_content_object); this index makes that lookup a probe, not a scan
of every catalogue object. Existing duplicate objects are left as they are.

Built CONCURRENTLY outside a transaction, as 0035. If a concurrent build fails it leaves an INVALID
index, which IF NOT EXISTS would keep: the upgrade refuses until it is dropped.
"""

from typing import Union

from alembic import op
from shared.migration_guard import require_valid_index

revision: str = "0040"
down_revision: Union[str, None] = "0039"
branch_labels = None
depends_on = None

# Literal SQL, kept in step with shared/database.py's bootstrap list by hand: a migration must
# not change when application code does.
INDEXES = {
    "ix_chat_blob_objects_content": "chat_blob_objects (tenant_id, sha256)",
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
