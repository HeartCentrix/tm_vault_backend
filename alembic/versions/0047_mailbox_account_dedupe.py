"""Shared / room mailbox accounts stop backing their mailbox up twice

Revision ID: 0047
Revises: 0046
Create Date: 2026-12-10

Microsoft gives every shared / room mailbox an Entra account, so discovery lists the mailbox as
SHARED_MAILBOX / ROOM_MAILBOX (backed up with mail + calendar) and as an ENTRA_USER whose Tier-2
USER_MAIL / USER_CALENDAR walk the same mailbox again; linked policy assignment protects both. New
discovery keeps those two children INACCESSIBLE (shared/tier2_discovery._defer_to_tier1_mailbox);
this applies the same rule once to rows discovered before it. Contacts stay (the Tier-1 backup has
none). An account protected while its mailbox row is not keeps backing up. Idempotent; data only.
"""

from typing import Union

from alembic import op
from shared.migration_guard import lock_timeout

revision: str = "0047"
down_revision: Union[str, None] = "0046"
branch_labels = None
depends_on = None

# Literal SQL: a migration must not change when application code does.
UPDATE_SQL = """
UPDATE resources c
   SET status = 'INACCESSIBLE',
       metadata = (COALESCE(c.metadata::jsonb, '{}'::jsonb) || '{"covered_by_mailbox": true}'::jsonb)::json
  FROM resources u, resources m
 WHERE c.parent_resource_id = u.id
   AND c.type::text IN ('USER_MAIL', 'USER_CALENDAR')
   AND u.type::text = 'ENTRA_USER'
   AND m.tenant_id = u.tenant_id
   AND m.external_id = u.external_id
   AND m.type::text IN ('SHARED_MAILBOX', 'ROOM_MAILBOX')
   AND m.archived_at IS NULL
   AND (m.sla_policy_id IS NOT NULL OR u.sla_policy_id IS NULL)
   AND NOT (c.status::text = 'INACCESSIBLE' AND COALESCE(c.metadata::jsonb ->> 'covered_by_mailbox', '') = 'true')
"""


def upgrade() -> None:
    with lock_timeout(op.get_bind(), "0047 mailbox account dedupe"):
        op.execute(UPDATE_SQL)


def downgrade() -> None:
    # Data only: the next Tier-2 discovery re-derives these rows either way.
    pass
