"""SLA Teams chats default on

Revision ID: 0036
Revises: 0035
Create Date: 2026-12-03

sla_policies.backup_teams_chats defaults to TRUE in the model, the API schemas and the bootstrap
(shared/database.py), so a fresh install has DEFAULT true. Taylor Morrison's table came from the
older bootstrap with DEFAULT false, so a raw insert that omits the column silently opts the policy
out of chat backup there only. Existing rows are untouched.

Catalog-only (no rewrite), but ALTER TABLE takes ACCESS EXCLUSIVE briefly, so it runs under the
migration lock timeout.
"""

from typing import Union

from alembic import op
from shared.migration_guard import lock_timeout

revision: str = "0036"
down_revision: Union[str, None] = "0035"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with lock_timeout(op.get_bind(), "0036 sla_policies SET DEFAULT"):
        op.execute("ALTER TABLE sla_policies ALTER COLUMN backup_teams_chats SET DEFAULT true")


def downgrade() -> None:
    with lock_timeout(op.get_bind(), "0036 sla_policies SET DEFAULT"):
        op.execute("ALTER TABLE sla_policies ALTER COLUMN backup_teams_chats SET DEFAULT false")
