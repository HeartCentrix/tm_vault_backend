"""Shared / room mailbox calendars and contacts are backed up by the mailbox's account

Revision ID: 0049
Revises: 0048
Create Date: 2026-12-11

A shared / room mailbox's SHARED_MAILBOX / ROOM_MAILBOX backup reads mail folders only, so its calendar
(a room's bookings) and contacts are backed up by its own Entra account's USER_CALENDAR / USER_CONTACTS.
Those rows were INACCESSIBLE: the account has no license (Tier-2 discovery stamped license_missing from
assignedPlans without asking Graph, which reads them app-only) and 0047 deferred the calendar to the
mailbox row. Discovery now probes them (shared/tier2_discovery); this applies that to rows discovered
before it, which discovery does not revisit. Touches only those rows of `resources`. Idempotent; data
only.
"""

from typing import Union

from alembic import op
from shared.migration_guard import lock_timeout

revision: str = "0049"
down_revision: Union[str, None] = "0048"
branch_labels = None
depends_on = None

# Literal SQL: a migration must not change when application code does.
UPDATE_SQL = """
UPDATE resources c
   SET status = 'DISCOVERED',
       metadata = (COALESCE(c.metadata::jsonb, '{}'::jsonb)
                   - 'covered_by_mailbox' - 'license_missing' - 'license_hint' - 'probe_status')::json
  FROM resources u, resources m
 WHERE c.parent_resource_id = u.id
   AND c.type::text IN ('USER_CALENDAR', 'USER_CONTACTS')
   AND c.status::text = 'INACCESSIBLE'
   AND (COALESCE(c.metadata::jsonb ->> 'covered_by_mailbox', '') = 'true'
        OR COALESCE(c.metadata::jsonb ->> 'probe_status', '') = 'entitlement')
   AND u.type::text = 'ENTRA_USER'
   AND m.tenant_id = u.tenant_id
   AND m.external_id = u.external_id
   AND m.type::text IN ('SHARED_MAILBOX', 'ROOM_MAILBOX')
   AND m.archived_at IS NULL
"""


def upgrade() -> None:
    with lock_timeout(op.get_bind(), "0049 mailbox account calendar"):
        op.execute(UPDATE_SQL)


def downgrade() -> None:
    # Data only: the next Tier-2 discovery re-derives these rows either way.
    pass
