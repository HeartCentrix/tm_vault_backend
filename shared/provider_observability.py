"""Content-free progress for an already authorized Activity/job selection."""
from uuid import UUID
from pathlib import Path
import traceback
from sqlalchemy import text


def workflow_error_details(error):
    """Internal conflict messages are fixed strings; remote error bodies are not."""
    from shared.copy_work import CopyWorkConflict
    from shared.provider_work import ProviderWorkConflict
    reason = ' '.join(str(error).split())[:240] if isinstance(error,
        (CopyWorkConflict, ProviderWorkConflict)) else type(error).__name__
    # Keep stack locations, never locals, SQL parameters or exception chains.
    locations = ' <- '.join(f'{Path(frame.filename).name}:{frame.lineno}:{frame.name}'
        for frame in traceback.extract_tb(error.__traceback__)[-8:])
    return reason, locations


async def provider_work_summaries(session, *, job_ids):
    if not job_ids:
        return {}
    rows = (await session.execute(text('''
        WITH selected AS MATERIALIZED (
            -- made_good: an incomplete attempt whose resource a later attempt of the same run backed up completely is
            -- no unfinished work (as made_good in shared/batch_rollup). CASE: only incomplete leaves pay for the lookup.
            SELECT w.id,w.job_id,w.state,next_eligible_at,w.created_at,parent_settle_pending,w.lease_expires_at,
                CASE WHEN w.state IN ('FAILED','PARTIAL') THEN EXISTS (
                    SELECT 1 FROM snapshots bad JOIN jobs bj ON bj.id=bad.job_id
                      JOIN snapshots good ON good.resource_id=bad.resource_id AND good.created_at > bad.created_at
                      JOIN jobs gj ON gj.id=good.job_id
                     WHERE bad.id=w.snapshot_id AND bad.status::text IN ('PARTIAL','FAILED') AND good.status::text='COMPLETED'
                       AND COALESCE(good.extra_data->>'skipped_concurrent','false') <> 'true'
                       AND (gj.id=bj.id OR gj.spec->>'batch_id'=bj.spec->>'batch_id')
                ) ELSE false END AS made_good
            FROM provider_work w WHERE w.job_id=ANY(CAST(:ids AS uuid[]))
        ), units AS (
            SELECT w.job_id,
                count(*) FILTER (WHERE u.state IN ('PENDING','RUNNING')) AS pending_units,
                count(*) FILTER (WHERE u.state='COMPLETED') AS completed_units,
                count(*) FILTER (WHERE u.state IN ('FAILED','CANCELLED') AND NOT w.made_good) AS failed_units,
                sum(u.attempts) AS reserved_provider_attempts,
                sum(u.waited_s) AS retry_wait_s
            FROM selected w JOIN provider_work_units u ON u.work_id=w.id GROUP BY w.job_id
        ), leaves AS (
            SELECT job_id,
                CASE WHEN bool_or(state IN ('RESUMING','DRAINING') AND lease_expires_at > statement_timestamp()) THEN 'RUNNING'
                     WHEN bool_or(state IN ('WAITING','RESUMING','DRAINING')) THEN 'WAITING'
                     WHEN bool_or(parent_settle_pending) THEN 'SETTLING'
                     WHEN bool_or(state IN ('FAILED','PARTIAL','CANCELLED') AND NOT made_good) THEN 'INCOMPLETE'
                     ELSE 'COMPLETE' END AS state,
                count(*) FILTER (WHERE state IN ('DRAINING','WAITING','RESUMING')) AS pending_leaves,
                count(*) FILTER (WHERE state='WAITING' AND next_eligible_at > statement_timestamp()) AS cooldown_leaves,
                count(*) FILTER (WHERE state='WAITING' AND next_eligible_at <= statement_timestamp()) AS ready_leaves,
                count(*) FILTER (WHERE state IN ('DRAINING','RESUMING') AND lease_expires_at > statement_timestamp()) AS running_leaves,
                count(*) FILTER (WHERE state IN ('DRAINING','RESUMING') AND
                    (lease_expires_at IS NULL OR lease_expires_at <= statement_timestamp())) AS expired_lease_leaves,
                min(next_eligible_at) FILTER (WHERE state='WAITING') AS next_eligible_at,
                max(EXTRACT(EPOCH FROM clock_timestamp()-created_at)) FILTER
                    (WHERE state IN ('DRAINING','WAITING','RESUMING')) AS oldest_queue_age_s
            FROM selected GROUP BY job_id
        )
        SELECT l.*,u.pending_units,u.completed_units,u.failed_units,u.reserved_provider_attempts,u.retry_wait_s
        FROM leaves l LEFT JOIN units u USING(job_id)
    '''), {'ids': [str(UUID(str(value))) for value in job_ids]})).mappings()
    # ready means due, not proof of a capacity bottleneck; age includes active time.
    # retry_wait_s is scheduled delay, not measured elapsed waiting.
    result = {}
    for row in rows:
        result[str(row['job_id'])] = {key: int(row[key] or 0) for key in (
            'cooldown_leaves', 'ready_leaves', 'running_leaves', 'expired_lease_leaves',
            'pending_leaves', 'pending_units', 'completed_units', 'failed_units', 'reserved_provider_attempts')}
        result[str(row['job_id'])].update(state=row['state'],
            next_eligible_at=row['next_eligible_at'].isoformat() if row['next_eligible_at'] else None,
            retry_wait_s=float(row['retry_wait_s'] or 0), oldest_queue_age_s=float(row['oldest_queue_age_s'] or 0))
    return result
