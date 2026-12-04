"""Chat blob external path index

Revision ID: 0041
Revises: 0040
Create Date: 2026-12-04

A chat attachment whose bytes equal a stored OneDrive file now links that file's blob instead of
storing a copy (shared/chat_capture_storage.link_onedrive_content). Every deleter of snapshot blobs
must then keep a path a chat still reads (shared/blob_gc.chat_referenced_paths); this partial index
holds only those linked rows, so that check is a probe however many catalogue objects exist.

Built CONCURRENTLY outside a transaction, as 0040. If a concurrent build fails it leaves an INVALID
index, which IF NOT EXISTS would keep: the upgrade refuses until it is dropped.
"""

from typing import Union

from alembic import op
from shared.migration_guard import require_valid_index

revision: str = "0041"
down_revision: Union[str, None] = "0040"
branch_labels = None
depends_on = None

# Literal SQL, kept in step with shared/database.py's bootstrap list by hand: a migration must
# not change when application code does.
INDEXES = {
    "ix_chat_blob_objects_external_path":
        "chat_blob_objects (path) WHERE path NOT LIKE 'chat-catalogue/v1/%'",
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
