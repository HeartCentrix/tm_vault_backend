"""Old stale-sweep restore points are never a prior

Revision ID: 0030
Revises: 0029
Create Date: 2026-12-03

The scheduler's stale-snapshot sweep used to set COMPLETED on any dead non-partitioned run that
had persisted a row (extra_data.stale_sweep). Such a run never reached its carry-forward or seal,
so its rows are a delta; CHAT_CARRY, MAIL_CARRY, the mail reuse/overlay, the archive and
FILE_VERSIONS priors and the chat G check then built every later restore point on it. The sweep
no longer writes these rows; this flags the existing ones copy_required_failed, which every prior
lookup skips. Status is left as is: the rows still restore what they hold. Partitioned rows were
derived from finished shards and are untouched. Idempotent.
Railway (no alembic) runs scripts/2026_12_03_stale_sweep_unsealed_priors.sql.
"""

from typing import Union

from alembic import op

revision: str = "0030"
down_revision: Union[str, None] = "0029"
branch_labels = None
depends_on = None

# Literal SQL: a migration must not change when application code does.
UPGRADE_SQL = """
    UPDATE snapshots s
       SET extra_data = (COALESCE(s.extra_data::jsonb, '{}'::jsonb)
           || '{"copy_required_failed": true, "stale_sweep_unsealed": true}'::jsonb)::json
     WHERE s.status = 'COMPLETED'
       AND COALESCE(json_extract_path_text(s.extra_data, 'stale_sweep'), 'false') = 'true'
       AND COALESCE(json_extract_path_text(s.extra_data, 'copy_required_failed'), 'false') <> 'true'
       AND NOT EXISTS (SELECT 1 FROM snapshot_partitions sp WHERE sp.snapshot_id = s.id)
"""
DOWNGRADE_SQL = """
    UPDATE snapshots
       SET extra_data = (extra_data::jsonb - 'copy_required_failed' - 'stale_sweep_unsealed')::json
     WHERE COALESCE(json_extract_path_text(extra_data, 'stale_sweep_unsealed'), 'false') = 'true'
"""


def upgrade() -> None:
    op.execute(UPGRADE_SQL)


def downgrade() -> None:
    op.execute(DOWNGRADE_SQL)
