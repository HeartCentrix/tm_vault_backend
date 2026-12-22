"""Job Service - Manages jobs, backup triggers, restore, and exports"""
from contextlib import asynccontextmanager
from typing import Optional, Dict, List
import os
import uuid
from uuid import UUID, uuid4
from datetime import datetime, timezone
import json
import asyncio

from fastapi import FastAPI, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from shared.copy_workflow import (
    cancel_copy_work, copy_source_pinned_sql, initialize_copy_guards,
)
from shared.copy_observability import copy_work_summaries, copy_work_summary

from sqlalchemy import select, func, text

from shared.config import settings
from shared.auth_enforcement import require_principal  # Ops/Data Check 17: guard unguarded routes
from shared.database import get_db, close_db, AsyncSession, engine
from shared.models import Job, JobLog, JobType, JobStatus, Resource, Snapshot, SnapshotItem, SnapshotStatus, SlaPolicy, ResourceType, ResourceStatus, BackupBatch
from shared.schemas import (
    JobResponse, JobListResponse, TriggerBackupRequest, TriggerBulkBackupRequest, TriggerDatasourceBackupRequest
)
from shared.message_bus import message_bus, create_backup_message, create_restore_message, AZURE_RESTORE_QUEUE_BY_TYPE
from shared.azure_recovery import audit_restore
from shared.m365_recovery import audit_recovery, recovery_scope
from shared.export_jobs import EXPORT_RESTORE_TYPES, export_dispatch
from shared.batch_pending import classify_scope, BatchPendingState
from shared.audit import emit_backup_triggered, internal_audit_headers, principal_actor
from shared.job_outcome import job_outcome
from shared.security import get_current_user_from_token
from shared.sla_workloads import filter_resource_map_by_policy_flags
from shared.tier2_discovery import chunk_user_ids


def resolve_full_backup(requested, has_previous_backup: bool) -> bool:
    """An explicit full-backup request is always honored.

    History must never veto the caller: the old
    `requested and not has_previous_backup` downgrade meant a resource
    whose baseline walk failed (but which had junk incrementals) could
    NEVER be fully re-captured — not even from the UI. First-backup
    defaulting is the scheduler's job, not a veto here. The
    `has_previous_backup` parameter is kept so call sites stay
    self-documenting. Pinned by
    tests/services/test_job_service_full_backup.py.
    """
    return bool(requested)


def _parse_uuid(value: Optional[str], field_name: str) -> Optional[UUID]:
    """Parse a UUID from external input, raising 400 on malformed strings.

    Bare `UUID(value)` raises ValueError which FastAPI surfaces as 500 — a
    request that's only malformed user input. Every handler that takes a
    UUID-string query/body param should funnel through here so an invalid
    cache key in localStorage (or a curl probe with a typo) reads as a
    clean 400 instead of waking oncall.
    """
    if not value:
        return None
    try:
        return UUID(value)
    except (ValueError, TypeError):
        raise HTTPException(
            status_code=400, detail=f"Invalid {field_name}: not a UUID",
        )

# AZ-4: Azure workload resources go to dedicated queues (not backup.*)
AZURE_WORKLOAD_QUEUES = {
    "AZURE_VM": "azure.vm",
    "AZURE_SQL_DB": "azure.sql",
    "AZURE_SQL": "azure.sql",
    "AZURE_POSTGRESQL": "azure.postgres",
    "AZURE_POSTGRESQL_SINGLE": "azure.postgres",
    "AZURE_PG": "azure.postgres",
}

M365_RESOURCE_TYPES = [
    # Tier-1 mailbox containers that don't have a Tier-2 sibling: shared
    # mailboxes + room mailboxes live at the tenant level (not under any
    # ENTRA_USER), so they stay here and continue to back up via the
    # backup_mailbox handler.
    # User MAILBOX + user ONEDRIVE are intentionally EXCLUDED — the
    # canonical home for user mail / drive content is the Tier-2 child
    # rows (USER_MAIL / USER_ONEDRIVE) listed below. Including the Tier-1
    # peers here would re-walk the same content for every user and double
    # the per-backup Graph + storage cost (see shared/storage_rollup.py
    # for the read-side dedup that kept totals correct while legacy rows
    # still existed).
    ResourceType.SHARED_MAILBOX,
    ResourceType.ROOM_MAILBOX,
    # Tier-2 per-workload children. Each ENTRA_USER discovered today
    # gets one of each — USER_MAIL/USER_CALENDAR/USER_CONTACTS/
    # USER_ONEDRIVE/USER_CHATS — and the actual backup data lives in
    # these rows, not on the parent ENTRA_USER. Earlier versions of this
    # list omitted them, which made "Backup all M365 now" silently skip
    # ~60% of eligible content.
    ResourceType.USER_MAIL,
    ResourceType.USER_CALENDAR,
    ResourceType.USER_CONTACTS,
    ResourceType.USER_ONEDRIVE,
    ResourceType.USER_CHATS,
    ResourceType.USER_ARCHIVE,
    # Group + SharePoint resources.
    ResourceType.M365_GROUP,
    ResourceType.SHAREPOINT_SITE,
    ResourceType.TEAMS_CHANNEL,
    ResourceType.TEAMS_CHAT,
    # Identity surface — Entra metadata is its own backup pipeline
    # (entra-export worker), still triggered by the same datasource hit.
    ResourceType.ENTRA_USER,
    ResourceType.ENTRA_GROUP,
    ResourceType.ENTRA_APP,
    ResourceType.ENTRA_DEVICE,
    ResourceType.ENTRA_SERVICE_PRINCIPAL,
    # Power Platform.
    ResourceType.POWER_BI,
    ResourceType.POWER_APPS,
    ResourceType.POWER_AUTOMATE,
    ResourceType.POWER_DLP,
    # Misc M365 surfaces backed by their own workers.
    ResourceType.COPILOT,
    ResourceType.PLANNER,
    ResourceType.TODO,
    ResourceType.ONENOTE,
]

AZURE_RESOURCE_TYPES = [
    ResourceType.AZURE_VM,
    ResourceType.AZURE_SQL_DB,
    ResourceType.AZURE_POSTGRESQL,
    ResourceType.AZURE_POSTGRESQL_SINGLE,
    ResourceType.RESOURCE_GROUP,
]


async def _redirect_teams_chat_to_export(db: AsyncSession, resource: Resource) -> Resource:
    """If `resource` is a per-chat TEAMS_CHAT row, return the matching
    per-user TEAMS_CHAT_EXPORT resource (one delta pull per user covers
    all their chats). If no matching export exists yet, return the
    original so it drains through the legacy handler.

    For group chats multiple users carry the same chatId in their export's
    chatIds. Prefer the user whose Graph id appears as a key in the source
    TEAMS_CHAT's metadata.chat_delta_tokens — that's the user the legacy
    drain path used, so the fast path stays routed to the same shard. If no
    such hint exists (chats discovered post-refactor), fall back to the
    first chatIds match.

    TEAMS_CHAT_EXPORT is UI-hidden, so its SLA is never set by the user.
    Inherit SLA from the source TEAMS_CHAT so the trigger check passes."""
    if resource.type != ResourceType.TEAMS_CHAT:
        return resource
    chat_external_id = resource.external_id
    stmt = select(Resource).where(
        Resource.tenant_id == resource.tenant_id,
        Resource.type == ResourceType.TEAMS_CHAT_EXPORT,
    )
    rows = (await db.execute(stmt)).scalars().all()

    candidates = [
        r for r in rows
        if chat_external_id in (r.extra_data or {}).get("chatIds", [])
    ]
    if not candidates:
        return resource

    preferred_user_ids = set(
        (resource.extra_data or {}).get("chat_delta_tokens", {}).keys()
    )
    matched = None
    if preferred_user_ids:
        matched = next(
            (r for r in candidates if r.external_id in preferred_user_ids),
            None,
        )
    if matched is None:
        matched = candidates[0]
    if matched.sla_policy_id is None and resource.sla_policy_id is not None:
        matched.sla_policy_id = resource.sla_policy_id
        await db.commit()
        await db.refresh(matched)
        print(
            f"[JOB_SERVICE] Inherited SLA {resource.sla_policy_id} "
            f"from TEAMS_CHAT {resource.id} to TEAMS_CHAT_EXPORT {matched.id}"
        )
    print(
        f"[JOB_SERVICE] TEAMS_CHAT {resource.id} ({chat_external_id}) "
        f"→ TEAMS_CHAT_EXPORT {matched.id} (user {matched.external_id})"
    )
    return matched


async def _create_batch_backup_jobs(
    resources_map: Dict[str, Resource],
    db: AsyncSession,
    full_backup: bool = True,
    priority: int = 1,
    note: Optional[str] = None,
    trigger_label: str = "MANUAL_BATCH",
    batch_id: Optional[str] = None,
    tier2: bool = False,
    principal=None,
):
    if not resources_map:
        raise HTTPException(status_code=404, detail="No valid resources found")

    # scope_ids represents the OPERATOR'S intent — what the user/operator
    # clicked. Tier-2 child rows (USER_MAIL / USER_CHATS / USER_ONEDRIVE /
    # USER_CALENDAR / USER_CONTACTS) are discovered automatically as
    # children of ENTRA_USER and MUST NOT appear in the scope: putting
    # them in inflates array_length(scope_user_ids,1) so the UI Activity
    # row says "54 users" when in reality 9 ENTRA_USER + 45 Tier-2
    # children are present. The batch finalizer gate-1 already expands
    # ENTRA_USER scope entries into Tier-2 children at check time
    # (shared/batch_rollup.py:_finalize_batch_if_complete), so excluding
    # them here doesn't lose coverage. Computed up front because BOTH the
    # debounce below and the backup_batches INSERT key on it.
    _T2_EXCLUDE = {
        ResourceType.USER_MAIL,
        ResourceType.USER_CALENDAR,
        ResourceType.USER_CONTACTS,
        ResourceType.USER_ONEDRIVE,
        ResourceType.USER_CHATS,
        ResourceType.USER_ARCHIVE,
    }
    scope_ids = [
        r.id for r in resources_map.values()
        if r.type not in _T2_EXCLUDE
    ]

    # ── Batch-level debounce — protects against rapid duplicate triggers.
    #
    # The existing G1 dedup (further below) checks for IN_PROGRESS
    # snapshots on the requested resource_ids. That misses the
    # MANUAL_DATASOURCE_M365 case where the bulk request carries
    # ENTRA_USER ids but the in-flight snapshots live on Tier-2 children
    # (USER_CHATS, USER_MAIL, ...) — different resource_ids, so the snapshot
    # check doesn't trip. Result observed 2026-05-17: two manual_bulk
    # batches 43 seconds apart (88fd531b + 21d856e7) each dispatched a
    # USER_CHATS job for Gajraj — one finished with 0 items (ghost
    # snapshot), the other anchored against the ghost and stamped a bogus
    # 64MB bytes_added.
    #
    # This guard runs BEFORE the batch INSERT. If a manual_bulk batch for
    # the same tenant with the SAME scope is IN_PROGRESS and was created
    # in the last 30s, treat the new trigger as a duplicate and return a
    # pointer to the existing batch instead of creating a parallel run.
    #
    # Scope match is set-equality on scope_user_ids (@> plus <@), NOT
    # tenant-wide: every single-user "Backup now" also lands here with
    # source='manual_bulk', so a tenant-wide window silently dropped the
    # SECOND of two different-user clicks made within 30s (user B never
    # backed up, API still said QUEUED). The 2026-05-17 duplicate batches
    # carried identical scopes, so the incident protection is preserved.
    if not tier2:
        try:
            sample_res = next(iter(resources_map.values()))
            tenant_for_debounce = str(sample_res.tenant_id)
            async with db.begin_nested():
                existing = (await db.execute(
                    text(
                        """
                        SELECT id::text AS bid, created_at
                          FROM backup_batches
                         WHERE tenant_id = cast(:tid AS uuid)
                           AND source = 'manual_bulk'
                           AND status = 'IN_PROGRESS'
                           AND created_at > NOW() - INTERVAL '30 seconds'
                           AND (cast(:bid AS uuid) IS NULL OR id <> cast(:bid AS uuid))
                           AND scope_user_ids @> cast(:scope AS uuid[])
                           AND scope_user_ids <@ cast(:scope AS uuid[])
                         ORDER BY created_at DESC
                         LIMIT 1
                        """
                    ),
                    {"tid": tenant_for_debounce, "bid": batch_id,
                     "scope": [str(x) for x in scope_ids]},
                )).first()
            if existing is not None:
                existing_bid = str(existing[0])
                print(
                    f"[JOB_SERVICE] BATCH_DEBOUNCE: duplicate manual_bulk "
                    f"trigger within 30s for tenant={tenant_for_debounce} — "
                    f"returning existing batch {existing_bid} instead of "
                    f"creating new batch {batch_id}"
                )
                return [{
                    "jobId": None,
                    "status": "RUNNING",
                    "resourceId": "BATCH",
                    "resourceCount": 0,
                    "queue": "deduped_batch",
                    "deduped": True,
                    "duplicateBatchId": existing_bid,
                    "message": (
                        "Another bulk backup just started for this tenant; "
                        "tracking the existing batch."
                    ),
                }]
        except Exception as _debounce_exc:
            # Never block a real trigger on a debounce-check failure.
            print(f"[JOB_SERVICE] BATCH_DEBOUNCE check failed (non-fatal): {_debounce_exc}")

    # Ensure a backup_batches row exists for batch_id. Idempotent:
    # when tenant-service already inserted the row, ON CONFLICT keeps
    # its source/actor_email/bytes_expected. When the caller is the UI
    # "Backup all" (no batchId supplied → fresh uuid4 generated above),
    # this is the first INSERT for that row.
    #
    # Source = manual_bulk for trigger-bulk callers (frontend & datasource);
    # tenant-service's pre-insert already used 'manual_user' so its row
    # is untouched. Tier-2 fanout (tier2=True) does NOT insert — those
    # waves inherit an existing batch_id from their parent click.
    deferred_discovery_count = 0
    if batch_id and not tier2:
        try:
            sample_res = next(iter(resources_map.values()))
            tenant_for_batch = sample_res.tenant_id
            # scope_user_ids = the operator-intent scope_ids computed at
            # function entry (Tier-2 children excluded — see comment there).
            await db.execute(text("""
                INSERT INTO backup_batches
                    (id, tenant_id, source, actor_email, scope_user_ids, status, created_at)
                VALUES
                    (cast(:bid AS uuid), cast(:tid AS uuid), :src, :actor,
                     cast(:scope AS uuid[]), 'IN_PROGRESS', NOW())
                ON CONFLICT (id) DO NOTHING
            """), {
                "bid": batch_id,
                "tid": str(tenant_for_batch),
                "src": "manual_bulk",
                "actor": principal_actor(principal)["actor_email"],
                "scope": [str(x) for x in scope_ids],
            })
            await db.commit()
        except Exception as _e:
            # Non-fatal — flag-off behaviour: legacy CTE still works
            # if the row never lands; flag-on path will surface this via
            # the validation check below.
            print(f"[JOB_SERVICE] backup_batches INSERT failed (non-fatal): {_e}")
            try:
                await db.rollback()
            except Exception:
                pass

        # ── Classify scope: ready vs deferred ──────────────────────
        # `tier2_owners`: scoped ENTRA_USERs that already have at
        # least one non-archived Tier-2 child resource. Discovery has
        # completed for these (or wasn't needed). Anything not in this
        # set is `deferred` — discovery hasn't produced children yet,
        # so per-user backup needs to wait. The new
        # batch_pending_users row tracks each deferred user's state
        # machine; the discovery-worker's `thenBackup=True` chain (see
        # spec §3) enqueues the backup once discovery completes.
        # Closes the 2026-05-15 incident where 45 of 54 SLA'd users
        # had no Tier-2 children at click time so their backup never
        # ran and the batch hung at IN_PROGRESS forever.
        #
        # Only ENTRA_USERs participate in the deferral machinery:
        # discovery.tier2 materialises children for USERS only, and the
        # discovery-worker skips non-user ids WITHOUT writing an outcome
        # row. A deferred SHAREPOINT_SITE / M365_GROUP / AZURE_* entry
        # would therefore sit WAITING_DISCOVERY until the watchdog flips
        # it DISCOVERY_FAILED at deadline — pinning the Activity row
        # "In Progress" for DISCOVERY_DEADLINE_MIN even though every job
        # finished. Non-user resources are backed up directly by the
        # fan-out below; they never need discovery-then-backup chaining.
        try:
            user_scope_ids = [
                r.id for r in resources_map.values()
                if r.type == ResourceType.ENTRA_USER
            ]
            tier2_rows = (await db.execute(text("""
                SELECT DISTINCT parent_resource_id
                  FROM resources
                 WHERE parent_resource_id = ANY(cast(:ids AS uuid[]))
                   AND archived_at IS NULL
            """), {"ids": [str(x) for x in user_scope_ids]})).all()
            tier2_owners = {row[0] for row in tier2_rows if row[0] is not None}

            ready, deferred = classify_scope(user_scope_ids, tier2_owners)
            deferred_discovery_count = len(deferred)

            if deferred:
                from datetime import datetime as _dt, timedelta as _td
                deadline = _dt.utcnow() + _td(
                    minutes=settings.DISCOVERY_DEADLINE_MIN,
                )
                # One INSERT per deferred user. ON CONFLICT keeps this
                # idempotent under bulk-trigger redelivery (RabbitMQ
                # visibility-timeout / NACK can replay the message).
                # Sequential INSERTs over a small list (<10k) — no
                # need for an executemany dance.
                for uid in deferred:
                    await db.execute(text("""
                        INSERT INTO batch_pending_users
                            (batch_id, user_id, state, deadline_at)
                        VALUES
                            (cast(:bid AS uuid), cast(:uid AS uuid),
                             :st, :dl)
                        ON CONFLICT (batch_id, user_id) DO NOTHING
                    """), {
                        "bid": batch_id,
                        "uid": str(uid),
                        "st": BatchPendingState.WAITING_DISCOVERY,
                        "dl": deadline,
                    })
                await db.commit()

                # Publish chained discovery per tenant. `thenBackup=True`
                # tells discovery-worker to POST /backups/trigger-bulk
                # for the children it creates, propagating batch_id so
                # those backups land in the same Activity row.
                # resources_map keys are strings (Dict[str, Resource]),
                # but `deferred` holds UUID objects (from Resource.id).
                # Stringify the lookup key — direct `.get(uid)` would
                # miss every entry and silently drop all chained
                # discovery publishes.
                by_tenant: dict = {}
                for uid in deferred:
                    res = resources_map.get(str(uid))
                    if res is None:
                        continue
                    by_tenant.setdefault(str(res.tenant_id), []).append(str(uid))
                for tid, uids in by_tenant.items():
                    try:
                        chunks = chunk_user_ids(uids, settings.TIER2_DISCOVERY_MESSAGE_CHUNK_SIZE)
                        for chunk in chunks:
                            await message_bus.publish("discovery.tier2", {
                                "tenantId": tid,
                                "userResourceIds": chunk,
                                "source": "BULK_TRIGGER",
                                "thenBackup": True,
                                "fullBackup": full_backup,
                                "batchId": batch_id,
                            }, priority=5)
                    except Exception as _pub_err:
                        # Non-fatal: scheduler watchdog flips the
                        # pending rows to DISCOVERY_FAILED after
                        # deadline_at so the batch can still
                        # terminalize as PARTIAL.
                        print(
                            f"[JOB_SERVICE] chained discovery.tier2 "
                            f"publish failed for tenant={tid}: "
                            f"{_pub_err} — watchdog will reclaim "
                            f"(deadline_at={deadline.isoformat()})"
                        )
        except Exception as _cls_err:
            # Non-fatal — ready path still runs; watchdog picks up
            # the missing pending rows after deadline.
            print(
                f"[JOB_SERVICE] batch classify+publish failed "
                f"(non-fatal): {_cls_err}"
            )
            try:
                await db.rollback()
            except Exception:
                pass

    # When the feature flag is on, the row MUST exist by now (either via
    # tenant-service pre-insert or the ON CONFLICT block above). Reject
    # if missing so a forgotten propagation site doesn't silently break
    # Activity grouping.
    if settings.BATCH_ROW_REDESIGN_ENABLED and batch_id and not tier2:
        exists_row = (await db.execute(text("""
            SELECT 1 FROM backup_batches WHERE id = cast(:bid AS uuid) LIMIT 1
        """), {"bid": batch_id})).first()
        if not exists_row:
            raise HTTPException(
                status_code=400,
                detail=f"backup_batches row {batch_id} not found "
                       f"(BATCH_ROW_REDESIGN_ENABLED). Caller forgot to "
                       f"INSERT before trigger-bulk.",
            )

    resources_without_sla = [rid for rid, res in resources_map.items() if not res.sla_policy_id]
    if resources_without_sla:
        raise HTTPException(
            status_code=400,
            detail=f"Resources must have SLA policies assigned. {len(resources_without_sla)} resource(s) missing policy: {', '.join(resources_without_sla[:5])}"
        )

    policy_ids = list({res.sla_policy_id for res in resources_map.values() if res.sla_policy_id})
    policies = []
    if policy_ids:
        policies = (await db.execute(
            select(SlaPolicy).where(SlaPolicy.id.in_(policy_ids))
        )).scalars().all()
    resources_map, sla_skipped = filter_resource_map_by_policy_flags(
        resources_map,
        {policy.id: policy for policy in policies},
    )
    if sla_skipped:
        skipped_summary: dict[str, int] = {}
        for item in sla_skipped:
            skipped_summary[item.resource_type] = skipped_summary.get(item.resource_type, 0) + 1
        print(
            f"[JOB_SERVICE] SLA workload filter skipped {len(sla_skipped)} "
            f"resources disabled by policy flags: {skipped_summary}"
        )

    if not resources_map:
        if deferred_discovery_count > 0:
            return [{
                "jobId": None,
                "status": "RUNNING",
                "resourceId": "BATCH",
                "resourceCount": 0,
                "queue": "discovery_tier2",
                "slaFiltered": True,
                "skippedCount": len(sla_skipped),
                "pendingDiscoveryCount": deferred_discovery_count,
                "message": (
                    "Tier-2 discovery is running for the selected users; "
                    "enabled workload backups will be queued when discovery completes."
                ),
            }]
        if batch_id and not tier2:
            try:
                await db.execute(text("""
                    UPDATE backup_batches
                       SET status = 'COMPLETED',
                           completed_at = NOW()
                     WHERE id = cast(:bid AS uuid)
                       AND status = 'IN_PROGRESS'
                """), {"bid": batch_id})
                await db.commit()
            except Exception as _batch_complete_exc:
                print(
                    f"[JOB_SERVICE] SLA workload filter could not complete "
                    f"empty batch {batch_id}: {_batch_complete_exc}"
                )
                try:
                    await db.rollback()
                except Exception:
                    pass
        return [{
            "jobId": None,
            "status": "SKIPPED",
            "resourceId": "BATCH",
            "resourceCount": 0,
            "queue": "sla_filtered",
            "slaFiltered": True,
            "skippedCount": len(sla_skipped),
            "message": (
                "No backup jobs were queued because the requested resources "
                "are disabled by their assigned SLA workload selection."
            ),
        }]

    # G1 — cross-bulk per-resource dedup. If the operator clicks "Backup
    # all M365 now" three times in quick succession, we DO NOT want
    # three backups for the same users: it triples Graph load + storage
    # writes for zero new data. Filter requested resources against any
    # IN_PROGRESS snapshot in the last hour. The 1-hour window matches
    # the scheduler stale-sweep horizon (30 min idle threshold + 30 min
    # safety) so a worker that genuinely died mid-flight gets re-
    # scheduled on the next click after sweep reaps it.
    #
    # Three outcomes:
    #   * All overlap → return deduped pointer to the existing in-flight
    #     bulk Job ID(s), no new Job created, no new Activity row.
    #   * Partial overlap → trim resources_map to the residual set so
    #     just-arrived users still get backed up.
    #   * No overlap → normal flow.
    #
    # Defense in depth: the worker fan-out path also runs the same
    # dedup query in _fanout_bulk_to_per_resource to catch the race
    # window between trigger and worker pickup.
    dedup_skipped: List[str] = []
    # Run dedup inside a SAVEPOINT so any failure (schema drift, transient
    # error) can be rolled back without poisoning the outer transaction —
    # Postgres marks the entire tx aborted on the first statement error,
    # and the downstream INSERT into jobs would then fail with
    # InFailedSQLTransactionError. The schema qualifier is intentionally
    # omitted; the connection's search_path already points at DB_SCHEMA
    # (default "tm") so unqualified names resolve correctly in both local
    # and Railway environments.
    try:
        requested_ids = list(resources_map.keys())
        async with db.begin_nested():
            # Serialize triggers per tenant until this transaction commits its
            # Job rows (the final db.commit below), so two concurrent triggers
            # can't both pass this check before either job is visible.
            from shared.backup_inflight import lock_backup_trigger_tenants
            await lock_backup_trigger_tenants(db, (r.tenant_id for r in resources_map.values()))
            inflight_rows = list((await db.execute(
                text(
                    """
                    SELECT DISTINCT s.resource_id, s.job_id
                    FROM snapshots s
                    WHERE s.resource_id = ANY(:rids)
                      AND s.status = 'IN_PROGRESS'
                      AND s.started_at > NOW() - INTERVAL '1 hour'
                    """
                ),
                {"rids": requested_ids},
            )).all())
            # Any BACKUP job, ANY batch (scheduled, manual, retry) still owing
            # this resource — the scheduler's own in-flight definition. It was
            # limited to this request's batch_id, so a scheduled job queued <1 s
            # earlier (no snapshot yet) was missed and both captured the same
            # chats in parallel.
            from shared.backup_inflight import inflight_members, member_in_flight
            from sqlalchemy import any_, bindparam
            from sqlalchemy.dialects.postgresql import ARRAY, UUID as PGUUID
            # A job older than 24 h (the floor of the scheduler's overlap
            # horizon) no longer counts: one wedged job must not block
            # "Backup now" of its resource forever. A genuinely live capture
            # is still caught by the IN_PROGRESS check above and worker G2.
            from datetime import timedelta
            _m = inflight_members(created_after=datetime.utcnow() - timedelta(hours=24))
            inflight_rows += (await db.execute(
                select(_m.c.resource_id, _m.c.job_id).where(
                    member_in_flight(_m),
                    # One array parameter: a service-wide trigger passes every eligible
                    # resource in scope, past the 32,767 bind-parameter limit as an IN list.
                    _m.c.resource_id == any_(bindparam(None, [UUID(r) for r in requested_ids],
                                                       type_=ARRAY(PGUUID(as_uuid=True)))),
                ).distinct()
            )).all()
        if inflight_rows:
            inflight_resource_ids = {str(r[0]) for r in inflight_rows}
            inflight_job_ids = {str(r[1]) for r in inflight_rows if r[1]}
            dedup_skipped = [rid for rid in requested_ids if rid in inflight_resource_ids]
            for rid in dedup_skipped:
                resources_map.pop(rid, None)
            print(
                f"[JOB_SERVICE] G1 dedup: {len(dedup_skipped)}/{len(requested_ids)} "
                f"resources already in-flight, trimmed from this bulk "
                f"(parents: {sorted(inflight_job_ids)[:3]}{'...' if len(inflight_job_ids) > 3 else ''})"
            )
            if not resources_map:
                # All overlap — every requested resource is already
                # being backed up by an earlier click. Don't create a
                # new Job; point the caller at the existing in-flight
                # parent(s) so the UI keeps polling the same row.
                parent_job_id = sorted(inflight_job_ids)[0] if inflight_job_ids else None
                return [{
                    "jobId": parent_job_id,
                    "status": "RUNNING",
                    "resourceId": "BATCH",
                    "resourceCount": 0,
                    "queue": "deduped",
                    "deduped": True,
                    "alreadyInFlight": len(dedup_skipped),
                    "message": (
                        "All requested resources already being backed up — "
                        "tracking the existing in-flight job."
                    ),
                }]
    except Exception as dedup_exc:
        # Best-effort dedup — on DB hiccup, fall through and let the
        # worker-side G2 catch the duplicates. Never silently swallow
        # a real schema problem: surface it so we notice.
        print(f"[JOB_SERVICE] G1 dedup query failed (non-fatal): {dedup_exc}")
        dedup_skipped = []

    # Partition by (tenant, queue). Oversized OneDrive children land in a
    # separate (tenant, backup.heavy) bucket so they don't get stuck
    # behind light resources on the shared urgent queue, and vice-versa
    # so small resources don't wait behind a 500 GB drive scan.
    from shared.export_routing import pick_backup_queue
    tenant_queue_groups: Dict[tuple, List[str]] = {}
    for rid, res in resources_map.items():
        res_type = res.type.value if hasattr(res.type, "value") else str(res.type)
        drive_bytes = int((res.extra_data or {}).get("drive_quota_used", 0))
        routing_key = pick_backup_queue(
            drive_bytes_estimate=drive_bytes,
            resource_type=res_type,
            default_queue="backup.urgent",
        )
        tenant_queue_groups.setdefault((res.tenant_id, routing_key), []).append(rid)

    jobs_created = []
    pending_publishes: List[tuple] = []   # (routing_key, msg)
    # Keep the ORM Job objects alive alongside jobs_created so we can
    # emit one BACKUP_TRIGGERED per queued job below — Activity groups
    # these per-job so a single batch request becomes one row per
    # (tenant, routing_key) split.
    job_objects: List[Job] = []

    for (tenant_id, routing_key), resource_ids in tenant_queue_groups.items():
        has_previous_backup = any(resources_map[rid].last_backup_at is not None for rid in resource_ids)
        effective_full_backup = resolve_full_backup(full_backup, has_previous_backup)

        job = Job(
            id=uuid4(), type=JobType.BACKUP,
            tenant_id=tenant_id,
            resource_id=None,
            batch_resource_ids=[UUID(rid) for rid in resource_ids],
            status=JobStatus.QUEUED, priority=priority,
            progress_pct=0, items_processed=0, bytes_processed=0,
            spec={
                "triggered_by": trigger_label,
                "resource_count": len(resource_ids),
                "fullBackup": effective_full_backup,
                "note": note,
                "queue": routing_key,
                # batch_id stitches every Job that came from one operator
                # click together — even when those Jobs are produced in
                # separate stages (parent-bulk + Tier-2 child fan-out).
                # Audit grouping keys on this first; falls back to
                # (tenant, triggered_by, created_at) for legacy rows.
                "batch_id": batch_id,
                # True for the Tier-2 fan-out wave: the user-clicked
                # resources are already counted on the parent siblings,
                # so audit-service excludes these from the Activity-row
                # "X resources" total to avoid double-counting (an
                # 18-user click stays "18 resources" even after 36
                # OneDrives + 9 mailboxes are discovered and queued).
                # The work is still shown — these siblings still drive
                # status / progress — only the displayed count omits
                # them.
                "tier2": bool(tier2),
                # Resources the SLA's workload flags filtered out above:
                # never dispatched, so the Activity rollup must not wait
                # on them as Tier-2 children (shared/batch_rollup.py).
                "sla_skipped_resource_ids": [s.resource_id for s in sla_skipped],
            },
        )
        db.add(job)
        job_objects.append(job)
        jobs_created.append({
            "jobId": str(job.id),
            "status": "QUEUED",
            "resourceId": "BATCH",
            "resourceCount": len(resource_ids),
            "queue": routing_key,
        })

        if settings.RABBITMQ_ENABLED:
            from shared.message_bus import create_mass_backup_message
            first_res = resources_map[resource_ids[0]]
            resource_type = first_res.type.value if hasattr(first_res.type, 'value') else str(first_res.type)
            pending_publishes.append((routing_key, create_mass_backup_message(
                job_id=str(job.id),
                tenant_id=str(tenant_id),
                resource_type=resource_type,
                resource_ids=resource_ids,
                sla_policy_id=None,
                full_backup=effective_full_backup,
            )))

    await db.commit()

    for routing_key, msg in pending_publishes:
        print(f"[JOB_SERVICE] batch backup → {routing_key} ({msg.get('batchSize', len(msg.get('resourceIds', [])))} resources)")
        await message_bus.publish(routing_key, msg, priority=priority)

    for queued_job in job_objects:
        await emit_backup_triggered(
            job=queued_job, **principal_actor(principal),
            tenant=None,  # BATCH rows carry tenant_id via the Job itself
            trigger_label=trigger_label,
            full_backup=full_backup or False,
            batch_resource_count=len(queued_job.batch_resource_ids or []),
            extra_details={"note": note, "batch": True} if note else {"batch": True},
        )

    if dedup_skipped:
        # Partial-overlap callers: annotate the response so the UI can
        # surface "Scheduled M resources; N already in-flight". Without
        # this the operator sees only the smaller M and wonders where
        # the rest of their click went.
        for j in jobs_created:
            j["dedupedCount"] = len(dedup_skipped)
    return jobs_created


@asynccontextmanager
async def lifespan(app: FastAPI):
    from shared.storage.startup import startup_router, shutdown_router
    from shared import core_metrics
    core_metrics.init()
    async with engine.connect() as conn:
        await conn.execute(text("SELECT 1"))
    await message_bus.connect()
    await startup_router()
    from shared.database import async_session_factory as _copy_factory
    await initialize_copy_guards(_copy_factory)
    try:
        await resume_requested_cancels()
    except Exception as e:
        print(f"[JOB] resuming requested cancels failed (non-fatal): {e}")
    # At-rest encryption hook so blob downloads decrypt (no-op unless
    # BACKUP_ENCRYPTION_* env is configured).
    try:
        from shared.crypto import bootstrap as _enc_bootstrap
        from shared.database import async_session_factory as _asf
        if await _enc_bootstrap.install(_asf):
            print("[JOB] at-rest encryption hook installed")
    except Exception as e:
        print(f"[JOB] encryption hook install failed (non-fatal): {e}")
    try:
        yield
    finally:
        await shutdown_router()
        await message_bus.disconnect()
        await close_db()


from shared.audit_middleware import AuditMiddleware  # Ops/Data Check 3: mutation-audit backstop
app = FastAPI(title="Job Service", version="1.0.0", lifespan=lifespan)
app.add_middleware(AuditMiddleware, service_name="job-service")

# Chat-export router — /api/v1/exports/chat/* (trigger, estimate, SSE, cancel, delete).
# Imported after app creation so the module's router instance is registered.
from chat_export import router as chat_export_router  # noqa: E402
app.include_router(chat_export_router)

# Same authorization rules the chat-export router uses — every route below
# that creates, describes or serves an export artifact goes through these, so
# no door into the pipeline can be laxer than another.
from export_authz import (  # noqa: E402
    AUTHORIZED_SCOPE_KEY,
    SPEC_KEYS,
    authorize_export_scope,
    authorize_restore_destinations,
    authorized_scope_stamp,
    ensure_job_access,
    entitled_tenants,
    ensure_resource_access,
    spec_scope_ids,
)

# Request-body keys the export/restore pipeline actually consumes. Anything
# else a caller sends is dropped instead of being merged into Job.spec: the
# pre-fix `spec={..., **request}` let the caller write any spec field,
# including the ones authorization used to read (`kind`, `userId`).
#
# The list lives in export_authz as the union of its destination / non-
# destination classification, so a key cannot reach the worker without a
# decision about whether it steers WHERE the restore writes (round-3 blocker:
# `targetUserId` was in this allowlist and consumed by restore-worker, but no
# gate authorized it).
_EXPORT_SPEC_KEYS = SPEC_KEYS


@app.get("/health")
async def health():
    return {"status": "ok", "service": "job"}


async def _job_rollup_bulk(db: AsyncSession, job_ids: List[UUID]) -> Dict[str, Dict]:
    """Derive live progress / item / byte rollups from the snapshots table.

    Source of truth: ``snapshots``. The Job row's own progress_pct and
    items_processed columns are NOT maintained per-snapshot — they get
    written once at start (5%) and once at terminal (100%), with stale
    group-level pings in between. Reading from them gives the operator
    a stuck-at-35% experience even when every child snapshot is done
    (observed Railway 2026-05-13 on job ad2868bd-…).

    This helper aggregates COMPLETED/PARTIAL/FAILED/IN_PROGRESS snapshots for
    each job_id in one SQL round-trip (covered by the existing
    snapshots(job_id) index). Empty rollup is returned for job_ids
    with no child snapshots (QUEUED, or single-snapshot already
    deleted).
    """
    if not job_ids:
        return {}
    from shared.batch_rollup import PARTIAL_REASON_SQL
    rows = (await db.execute(text(f"""
        SELECT
            job_id,
            {PARTIAL_REASON_SQL},
            COUNT(*) FILTER (WHERE status='PARTIAL')       AS partial,
            COUNT(*)                                       AS total,
            COUNT(*) FILTER (WHERE status='COMPLETED')     AS done,
            COUNT(*) FILTER (WHERE status='FAILED')        AS failed,
            COUNT(*) FILTER (WHERE status='IN_PROGRESS')   AS inflight,
            COALESCE(SUM(item_count)  FILTER (WHERE status IN ('COMPLETED','PARTIAL','IN_PROGRESS')), 0) AS items,
            COALESCE(SUM(bytes_added) FILTER (WHERE status IN ('COMPLETED','PARTIAL')), 0) AS bytes
        FROM snapshots s
        WHERE job_id = ANY(:jids)
        GROUP BY job_id
    """), {"jids": [str(j) for j in job_ids]})).fetchall()
    out: Dict[str, Dict] = {}
    for r in rows:
        total = int(r.total or 0)
        terminal = int(r.done or 0) + int(r.partial or 0) + int(r.failed or 0)
        progress = int(round(100.0 * terminal / total)) if total else 0
        out[str(r.job_id)] = {
            "progress": progress,
            "items": int(r.items or 0),
            "bytes": int(r.bytes or 0),
            "snapshots_total": total,
            "snapshots_completed": int(r.done or 0),
            "partial_reason": r.partial_reason,
            "snapshots_partial": int(r.partial or 0),
            "snapshots_failed": int(r.failed or 0),
            "snapshots_in_progress": int(r.inflight or 0),
        }
    return out


def _project_job_progress(job: "Job", roll: Optional[Dict]) -> int:
    """Apply the same terminal-state policy used by the UI: COMPLETED
    pegs to 100, CANCELLED preserves prior, otherwise we use the live
    rollup. Without this a COMPLETED job whose snapshots were retention-
    pruned would show 0%.
    """
    status = job.status.value if hasattr(job.status, "value") else str(job.status)
    if status in ("COMPLETED", "PARTIAL"):
        return 100
    if status == "FAILED":
        # Best of: rollup (if there are some completed snapshots, surface
        # the partial-success %), else fall back to stored column.
        if roll and roll.get("snapshots_total"):
            return roll["progress"]
        return job.progress_pct or 0
    if status == "CANCELLED":
        return job.progress_pct or 0
    if roll:
        return roll["progress"]
    return job.progress_pct or 0


def _build_job_response(job: "Job", roll: Optional[Dict], copy_work: Optional[Dict] = None) -> JobResponse:
    from shared.export_jobs import export_availability
    from shared.job_outcome import SHOW_RECORDED_REASON, backup_outcome
    outcome = backup_outcome(job, roll) or job_outcome(job)
    return JobResponse(
        **export_availability(job),
        id=str(job.id),
        type=job.type.value if hasattr(job.type, "value") else str(job.type),
        status=job.status.value if hasattr(job.status, "value") else str(job.status),
        progress=_project_job_progress(job, roll),
        resourceId=str(job.resource_id) if job.resource_id else None,
        tenantId=str(job.tenant_id) if job.tenant_id else None,
        createdAt=job.created_at.isoformat() if job.created_at else "",
        updatedAt=job.updated_at.isoformat() if job.updated_at else "",
        completedAt=job.completed_at.isoformat() if job.completed_at else None,
        errorMessage=(outcome["summary"] if (outcome or {}).get("diagnostic")
                      and not (SHOW_RECORDED_REASON and job.error_message) else job.error_message),
        waiting="download_slot" if getattr(job, "retry_reason", None) == "waiting_export_slot" else None,
        itemsProcessed=(roll or {}).get("items"),
        bytesProcessed=(roll or {}).get("bytes"),
        snapshotsTotal=(roll or {}).get("snapshots_total"),
        snapshotsCompleted=(roll or {}).get("snapshots_completed"),
        snapshotsPartial=(roll or {}).get("snapshots_partial"),
        snapshotsFailed=(roll or {}).get("snapshots_failed"),
        snapshotsInProgress=(roll or {}).get("snapshots_in_progress"),
        copy_work=copy_work,
        unavailableAttachmentCount=(job.result or {}).get("unavailable_attachment_count", 0),
        outcome=outcome,
    )


def _job_status_body(job) -> dict:
    """The restore/export status the UI polls: state, progress and the outcome (why PARTIAL)."""
    from shared.export_jobs import export_availability
    return {**export_availability(job), "jobId": str(job.id), "status": job.status.value if hasattr(job.status, 'value') else str(job.status),
            "progress": job.progress_pct or 0, "outcome": job_outcome(job)}


@app.get("/api/v1/jobs", dependencies=[Depends(require_principal)])
async def list_jobs(
    # ge=0 (not 1) so a frontend caller passing page=0 — natural
    # offset-style — gets the first page instead of a 422. Both 0 and 1
    # map to offset 0; subsequent pages behave identically to before.
    page: int = Query(1, ge=0),
    size: int = Query(50, ge=1),
    tenantId: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    type: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
):
    filters = []
    tenant_uuid = _parse_uuid(tenantId, "tenantId")
    if tenant_uuid:
        filters.append(Job.tenant_id == tenant_uuid)
    if status:
        filters.append(Job.status == status)
    if type:
        filters.append(Job.type == type)

    total = (await db.execute(select(func.count(Job.id)).where(*filters))).scalar() or 0
    offset = max(page - 1, 0) * size
    # id tiebreak — a single "Backup all" click inserts every partition's Job
    # row in one transaction, so created_at ties are routine (26 of the 28
    # BACKUP rows in the last 24h on prod share two timestamps) and
    # LIMIT/OFFSET over a non-unique key re-slices the tie group per request.
    stmt = (
        select(Job).where(*filters)
        .order_by(Job.created_at.desc(), Job.id.desc())
        .offset(offset).limit(size)
    )
    result = await db.execute(stmt)
    jobs = result.scalars().all()

    # Single bulk rollup query covers every job on this page.
    rollups = await _job_rollup_bulk(db, [j.id for j in jobs])
    copy_summaries = await copy_work_summaries(db, job_ids=[j.id for j in jobs])

    return JobListResponse(
        content=[_build_job_response(j, rollups.get(str(j.id)), copy_summaries.get(str(j.id))) for j in jobs],
        totalPages=max(1, (total + size - 1) // size),
        totalElements=total,
        size=size, number=page,
        first=page <= 1,
        last=page >= (total + size - 1) // size,
    )


@app.get("/api/v1/jobs/{job_id}", response_model=JobResponse, dependencies=[Depends(require_principal)])
async def get_job(job_id: str, db: AsyncSession = Depends(get_db)):
    stmt = select(Job).where(Job.id == _parse_uuid(job_id, "job_id"))
    result = await db.execute(stmt)
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    rollups = await _job_rollup_bulk(db, [job.id])
    copy_summary = await copy_work_summary(db, job_id=job.id)
    return _build_job_response(job, rollups.get(str(job.id)), copy_summary)


@app.get("/api/v1/jobs/{job_id}/progress", dependencies=[Depends(require_principal)])
async def get_job_progress(job_id: str, token: Optional[str] = Query(None)):
    async def event_stream():
        for i in range(300):
            yield f"data: {json.dumps({'jobId': job_id, 'status': 'RUNNING', 'progress': min(i, 100), 'message': 'Processing'})}\n\n"
            await asyncio.sleep(1)
    return StreamingResponse(event_stream(), media_type="text/event-stream")


async def _revert_snapshot_storage(db: AsyncSession, snapshot) -> dict:
    """Delete every blob written for `snapshot`, then delete its DB rows.

    Called on cancel and on backup failure. Idempotent: unknown blobs are
    swallowed (NoSuchKey / 404) so a partial second call finishes cleanly.
    Returns a summary {items_reverted, bytes_reverted, blobs_deleted,
    blob_errors} the caller folds into its audit event.

    The container for Azure shards is derived from the owning resource's
    type (matches AzureStorageManager.get_container_name). SeaweedFS
    ignores the container arg (forced_bucket), so passing an Azure-shaped
    name there is harmless."""
    from shared.storage.router import router as _storage_router
    import logging as _logging
    _log = _logging.getLogger(__name__)

    copy_guard = copy_source_pinned_sql("snapshots.id")
    if copy_guard != "TRUE":
        pinned = (await db.execute(text(f"""
            SELECT 1 FROM snapshots
             WHERE id = :sid AND NOT ({copy_guard}) FOR UPDATE
        """), {"sid": snapshot.id})).first()
        if pinned:
            return {"items_reverted": 0, "bytes_reverted": 0,
                    "blobs_deleted": 0, "blob_errors": 0, "copy_deferred": True}

    # Snapshot has no tenant_id column — pull both type + tenant_id off
    # the owning resource in one round-trip. Falls back to the snapshot's
    # own resource_id only if the resource row is gone (shouldn't happen
    # in a normal cancel, but keeps the helper crash-free either way).
    res_row = (await db.execute(
        text("SELECT type::text, tenant_id::text FROM resources WHERE id = :rid"),
        {"rid": snapshot.resource_id},
    )).first()
    resource_type = (res_row[0] if res_row else "generic").lower().replace("_", "-")
    tenant_id_str = (res_row[1] if res_row and res_row[1]
                     else str(snapshot.resource_id or ""))
    tenant_short = tenant_id_str.replace("-", "")[:8]
    container = f"backup-{resource_type}-{tenant_short}"

    # Reuse-chain awareness (2026-05-15 design). If THIS snapshot is a
    # reuse row (owns zero snapshot_items, points at an ancestor), the
    # cancel is a row-only delete — no blobs were written, no items to
    # revert. We must still re-point any *descendant* whose chain root
    # was this row at the same ancestor we used, so the chain stays
    # connected. Pre-deploy snapshots have NULL reuse_* columns and
    # take the existing full-revert path.
    reuse_row = (await db.execute(
        text(
            "SELECT reuse_of_snapshot_id, reuse_chain_root_id "
            "FROM snapshots WHERE id = :sid"
        ),
        {"sid": snapshot.id},
    )).first()
    is_reuse = bool(reuse_row and reuse_row.reuse_of_snapshot_id is not None)
    if is_reuse:
        # Descendants get re-anchored to OUR chain root (which is
        # itself a non-doomed full snapshot of the same resource — the
        # validation trigger guarantees that). reuse_of_snapshot_id
        # for descendants that pointed straight at us moves up by
        # one step to our parent.
        await db.execute(text("""
            UPDATE snapshots
               SET reuse_of_snapshot_id = CASE
                       WHEN reuse_of_snapshot_id = CAST(:sid AS UUID)
                       THEN CAST(:parent AS UUID)
                       ELSE reuse_of_snapshot_id
                   END,
                   reuse_chain_root_id = CAST(:root AS UUID)
             WHERE reuse_chain_root_id = CAST(:root AS UUID)
               AND reuse_of_snapshot_id IS NOT NULL
               AND id != CAST(:sid AS UUID)
        """), {
            "sid": str(snapshot.id),
            "parent": str(reuse_row.reuse_of_snapshot_id),
            "root":   str(reuse_row.reuse_chain_root_id),
        })
        await db.execute(
            text("DELETE FROM snapshots WHERE id = :sid"),
            {"sid": snapshot.id},
        )
        _log.info(
            "cancel-revert: reuse-snapshot row-only delete sid=%s "
            "(no blob revert, no items_reverted)",
            snapshot.id,
        )
        return {
            "items_reverted": 0,
            "bytes_reverted": 0,
            "blobs_deleted": 0,
            "blob_errors":   0,
            "reuse_snapshot": True,
        }

    items = (await db.execute(
        text(
            "SELECT id, blob_path, backend_id, COALESCE(content_size,0), tenant_id, content_checksum "
            "FROM snapshot_items WHERE snapshot_id = :sid"
        ),
        {"sid": snapshot.id},
    )).all()

    bytes_total = 0
    blobs_deleted = 0
    blob_errors = 0
    # One reference guard for every teardown: incremental reuse, dedup, reuse-chain roots and
    # OneDrive bytes a chat attachment links all keep their blob. Unproven means kept; a
    # failed check raises before any delete.
    from shared.backup_cleanup import BlobCandidate, select_deletable_blob_paths
    deletable = (await select_deletable_blob_paths(db, doomed_snapshot_ids=[snapshot.id],
        candidates=[BlobCandidate(bp, snapshot.id, tid, cs, bid)
                    for _i, bp, bid, _s, tid, cs in items if bp and bid])).deletable
    for _item_id, blob_path, backend_id, size, _tenant_id, _checksum in items:
        bytes_total += int(size or 0)
        if not blob_path or not backend_id or blob_path not in deletable:
            continue
        try:
            store = _storage_router.get_store_by_id(str(backend_id))
            await store.delete(container, blob_path)
            blobs_deleted += 1
        except Exception as exc:
            blob_errors += 1
            _log.warning(
                "cancel-revert: delete failed backend=%s path=%s: %s",
                backend_id, blob_path, exc,
            )

    # Reuse-chain safety: if this full snapshot is the chain root for
    # live descendants, rehydrate the heir BEFORE wiping items so no
    # descendant resolves to a dead pointer. Same helper retention
    # uses — single source of truth for the rehydration sequence.
    from shared.retention_cleanup import _rehydrate_reuse_heir
    await _rehydrate_reuse_heir(
        db, snapshot.id, doomed_ids={snapshot.id},
    )

    # Wipe snapshot_items first (FK: snapshot_items.snapshot_id → snapshots)
    await db.execute(
        text("DELETE FROM snapshot_items WHERE snapshot_id = :sid"),
        {"sid": snapshot.id},
    )
    # Then the snapshot row itself. vm_file_index CASCADEs automatically.
    await db.execute(
        text("DELETE FROM snapshots WHERE id = :sid"),
        {"sid": snapshot.id},
    )

    return {
        "items_reverted": len(items),
        "bytes_reverted": bytes_total,
        "blobs_deleted": blobs_deleted,
        "blob_errors": blob_errors,
    }


# A backup statement can hold its job/snapshot rows for up to ARCHIVE_STATEMENT_TIMEOUT_S (archive classify).
# The cancel request waits this long for them, then answers 202 and finishes in the background.
CANCEL_LOCK_WAIT_S = 5.0


def cancel_session_factory():
    from shared.database import async_session_factory
    return async_session_factory


def _cancel_requested(job) -> bool:
    return job.status == JobStatus.CANCELLING and bool((job.result or {}).get("cancel_requested_at"))


async def _finish_cancel(jid: UUID) -> None:
    """Retry the full cancel until the rows are free. Each attempt waits at most CANCEL_LOCK_WAIT_S, so it
    never holds the batch advisory lock for long (sibling cancels of the batch wait on it)."""
    from shared.db_retry import first_db_sqlstate
    while True:
        try:
            async with cancel_session_factory()() as db:
                await _cancel_job(str(jid), db, lock_wait_s=CANCEL_LOCK_WAIT_S)
                await db.commit()
            return
        except Exception as exc:
            if first_db_sqlstate(exc) != "55P03":
                print(f"[JOB_SERVICE] cancel finish job={jid} failed: {type(exc).__name__}: {exc}", flush=True)
                return
        await asyncio.sleep(CANCEL_LOCK_WAIT_S)


async def resume_requested_cancels() -> None:
    """A cancel answered 202 whose finisher died with its process: finish it (startup)."""
    async with cancel_session_factory()() as db:
        ids = (await db.scalars(select(Job.id).where(Job.status == JobStatus.CANCELLING,
                                                     Job.result["cancel_requested_at"].isnot(None)))).all()
    for jid in ids:
        asyncio.create_task(_finish_cancel(jid))


async def _cancel_export(db, job, user):
    """Serialize cancellation against the worker's start and terminal updates."""
    from sqlalchemy import update
    from fastapi.responses import JSONResponse
    from chat_export import KIND, cancel as cancel_chat

    if job.type == JobType.EXPORT and (job.spec or {}).get("kind") == KIND:
        result = await cancel_chat(str(job.id), user=user, sess=db)
        if result["status"] == "CANCELLING":
            return JSONResponse(result, status_code=202)
        if result["status"] == "CANCELLED":
            return None
        raise HTTPException(409, detail="Export already finished")

    await ensure_job_access(db, user, job)
    active = (JobStatus.PENDING, JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.RETRYING, JobStatus.CANCELLING)
    changed = await db.execute(update(Job).where(
        Job.id == job.id, Job.type == job.type, Job.tenant_id == job.tenant_id,
        Job.status.in_(active),
    ).values(status=JobStatus.CANCELLED, retry_reason=None,
             completed_at=datetime.now(timezone.utc).replace(tzinfo=None))
      .execution_options(synchronize_session=False))
    if not changed.rowcount:
        if await db.scalar(select(Job.status).where(Job.id == job.id)) == JobStatus.CANCELLED:
            return None
        raise HTTPException(409, detail="Export already finished")
    resource = await db.get(Resource, job.resource_id) if job.resource_id else None
    scope = recovery_scope(job, resource, user)
    await db.commit()
    await audit_recovery(scope, "EXPORT_CANCELLED", "CANCELLED")


async def _cancel_recovery(db, job, resource, user):
    """Serialize cancellation with worker pickup and completion."""
    await ensure_job_access(db, user, job)
    job = await db.get(Job, job.id, with_for_update=True, populate_existing=True)
    if job.status == JobStatus.CANCELLED:
        return
    if job.status not in (JobStatus.PENDING, JobStatus.QUEUED, JobStatus.RETRYING,
                          JobStatus.RUNNING, JobStatus.CANCELLING):
        raise HTTPException(409, "Recovery already finished")
    active = job.status in (JobStatus.RUNNING, JobStatus.CANCELLING)
    job.status = JobStatus.CANCELLED
    job.completed_at = datetime.utcnow()
    azure = getattr(resource, "type", None) in AZURE_RESTORE_QUEUE_BY_TYPE
    if active:
        state = "azure_provider_state" if azure else "m365_provider_state"
        job.result = {**(job.result or {}), state: "unconfirmed"}
    await db.commit()
    if not azure:
        return await audit_recovery(recovery_scope(job, resource, user), "RESTORE_CANCELLED", "CANCELLED",
                                    provider_may_continue=active)
    await audit_restore(job=job, resource=resource, actor=user, action="RESTORE_CANCELLED",
                        outcome="CANCELLED", provider_may_continue=active)


@app.post("/api/v1/jobs/{job_id}/cancel", status_code=204)
async def cancel_job(job_id: str, db: AsyncSession = Depends(get_db), user: dict = Depends(require_principal)):
    """Cancel now, or, when a running statement holds the job's rows past CANCEL_LOCK_WAIT_S: mark the job
    CANCELLING (a plain UPDATE, compatible with the writers' KEY SHARE; workers stop at their next parent
    check), answer 202 and finish the cancel in the background once the rows are free. Only that finish makes
    the cancel final, under the same FOR UPDATE as before."""
    from fastapi.responses import Response
    from shared.db_retry import first_db_sqlstate
    from shared.export_jobs import is_export_job
    job = (await db.execute(select(Job).where(Job.id == _parse_uuid(job_id, "job_id")))).scalar_one_or_none()
    if is_export_job(job):
        return await _cancel_export(db, job, user)
    if job and job.type == JobType.RESTORE:
        resource = await db.get(Resource, job.resource_id) if job.resource_id else None
        return await _cancel_recovery(db, job, resource, user)
    try:
        await _cancel_job(job_id, db, lock_wait_s=CANCEL_LOCK_WAIT_S, principal=user)
        return None
    except Exception as exc:
        if first_db_sqlstate(exc) != "55P03":
            raise
    await db.rollback()
    jid = _parse_uuid(job_id, "job_id")
    await db.execute(text("SELECT set_config('lock_timeout', :t, true)"), {"t": f"{int(CANCEL_LOCK_WAIT_S * 1000)}ms"})
    await db.execute(text(
        "UPDATE jobs SET status = 'CANCELLING', result = (COALESCE(result::jsonb, '{}'::jsonb) "
        "|| jsonb_build_object('cancel_requested_at', now()::text, 'cancel_actor', CAST(:actor AS jsonb)))::json "
        "WHERE id = :j AND status IN ('QUEUED', 'RUNNING', 'RETRYING')"),
        {"j": jid, "actor": json.dumps(principal_actor(user))})
    await db.commit()
    asyncio.create_task(_finish_cancel(jid))
    return Response(status_code=202)


async def _cancel_job(job_id: str, db: AsyncSession, *, lock_wait_s: Optional[float] = None, principal=None):
    """Cancel a job and fully revert any partial work.

    Concurrency model: the UI fires Cancel POSTs for every sibling job
    in a batch via Promise.all. Without serialization, three concurrent
    cancels race for locks on the same backup_batches / jobs / snapshots
    rows and deadlock (observed 2026-05-18). Take a Postgres advisory
    lock keyed on batch_id at function entry — only one cancel per
    batch can run at a time; the rest wait at most a few hundred ms
    and proceed sequentially. Locks are transaction-scoped
    (pg_advisory_xact_lock) so they release automatically on commit
    /rollback / connection drop. Cheap (~100 ns) and Postgres-native.

    Cancel is a *revert*, not a soft-close — to keep backing storage
    consistent with the DB and to avoid ghost bytes piling up on
    SeaweedFS / Azure. See `_revert_snapshot_storage` for the per-
    snapshot cleanup. After this call:
      * `jobs.status` = CANCELLED, `completed_at` stamped.
      * Every resource touched has `last_backup_status='CANCELLED'`.
      * Every IN_PROGRESS snapshot this job owned is **deleted** —
        along with its `snapshot_items` rows and underlying blobs.
      * Audit event BACKUP_CANCELLED / RESTORE_CANCELLED emitted with
        a summary of what was reverted.

    In-flight workers poll `_is_job_cancelled()` between items and
    raise early, so the window between "cancel issued" and "no more new
    blobs written" is bounded by one item, not one resource."""
    # Lock order: batch advisory lock first, then the jobs row. A sibling cancel
    # holding the advisory lock cascades UPDATEs onto this job's row, so taking
    # the row first deadlocks against it (seen 2026-11-04).
    job = (await db.execute(select(Job).where(Job.id == _parse_uuid(job_id, "job_id")))).scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    # Take a transaction-scoped advisory lock keyed on batch_id so
    # concurrent cancels for sibling jobs in the same batch serialize.
    # hashtext() collapses the UUID string to a 32-bit int for
    # pg_advisory_xact_lock; collisions across different batches are
    # acceptable (worst case: cancels for unrelated batches wait a few
    # ms for each other, instead of deadlocking the DB). Lock auto-
    # releases on commit/rollback. If there is no batch_id (e.g. an
    # ancient pre-batch-redesign job), we lock on the job id itself
    # which still avoids self-races but doesn't serialize siblings —
    # those legacy jobs predate the deadlock pattern anyway.
    _lock_key = None
    if isinstance(job.spec, dict):
        _lock_key = job.spec.get("batch_id")
    if not _lock_key:
        _lock_key = str(job.id)
    try:
        await db.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:k))"),
            {"k": str(_lock_key)},
        )
    except Exception as _le:
        # Lock acquisition is best-effort — falling through without it
        # is safer than 500-ing the cancel button.
        print(f"[JOB_SERVICE] cancel advisory_xact_lock failed (continuing): {_le}")

    # FOR UPDATE: in-flight writers hold KEY SHARE on the parent, so cancellation
    # waits for their commit instead of racing it (at most lock_wait_s, for this
    # and every later row lock of the cancel).
    if lock_wait_s:
        await db.execute(text("SELECT set_config('lock_timeout', :t, true)"), {"t": f"{int(lock_wait_s * 1000)}ms"})
    job = (await db.execute(select(Job).where(Job.id == job.id).with_for_update()
                            .execution_options(populate_existing=True))).scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    # The first accepted cancellation owns the event even after process restart.
    actor = principal_actor(principal)
    if _cancel_requested(job):
        saved = (job.result or {}).get("cancel_actor")
        actor = {key: saved.get(key) for key in actor} if isinstance(saved, dict) else principal_actor(None)
    cancelled_copy_workflows = await cancel_copy_work(db, job_id=job.id, reason="job_cancelled")

    if job.status not in (JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.RETRYING) and not _cancel_requested(job):
        # The targeted job is already terminal, but the batch it belonged
        # to may still be IN_PROGRESS because sibling jobs / partition
        # consumers are still draining. The user clicking Cancel a second
        # time (or clicking on an already-finished resource) is signalling
        # "stop the whole backup," so we still need to attempt the batch-
        # level cascade. Without this, repeat clicks on the same Activity
        # row never flip backup_batches.status → the row stays "In Progress"
        # on reload even though the user clearly asked for it to stop.
        try:
            batch_id_t = None
            if isinstance(job.spec, dict):
                batch_id_t = job.spec.get("batch_id")
            if batch_id_t:
                # Cascade-cancel every still-running sibling job in the batch
                # and force-flip the batch row. Idempotent (`status =
                # 'IN_PROGRESS'` guards).
                sib_rows = (await db.execute(
                    text(
                        "SELECT id FROM jobs "
                        " WHERE COALESCE(spec::jsonb->>'batch_id','') = :bid "
                        "   AND status IN ('QUEUED','RUNNING','RETRYING') "
                    ),
                    {"bid": str(batch_id_t)},
                )).all()
                sib_ids = [r.id for r in sib_rows]
                if sib_ids:
                    for sibling_id in sib_ids:
                        await cancel_copy_work(db, job_id=sibling_id, reason="batch_cancelled")
                    await db.execute(
                        text(
                            "UPDATE jobs SET status = 'CANCELLED', "
                            "                completed_at = NOW() "
                            " WHERE id = ANY(:ids)"
                        ),
                        {"ids": sib_ids},
                    )
                    await db.execute(
                        text(
                            "UPDATE snapshots SET "
                            "  status = 'FAILED'::snapshotstatus, "
                            "  completed_at = NOW(), "
                            "  duration_secs = EXTRACT(EPOCH FROM "
                            "                  (NOW() - started_at))::int, "
                            "  extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) "
                            "               || jsonb_build_object( "
                            "                   'cancelled_at', NOW(), "
                            "                   'cancelled_by_batch_cascade', true, "
                            "                   'cancel_phase', "
                            "                   'flip_pending_sweep'))::json "
                            " WHERE job_id = ANY(:ids) "
                            "   AND status = 'IN_PROGRESS'"
                        ),
                        {"ids": sib_ids},
                    )
                    # Full-revert semantics: also mark sibling
                    # COMPLETED/PARTIAL snapshots so the sweep at
                    # backup-scheduler:1019 deletes blobs+items+rows for
                    # work that finished in the race window between
                    # "user clicked cancel" and "this UPDATE ran." Status
                    # stays as-is (the data was genuinely walked); the
                    # cancelled_at marker is enough for the sweep to
                    # pick it up. Previous successful snapshots for the
                    # same resource have a different job_id and are
                    # untouched.
                    await db.execute(
                        text(
                            "UPDATE snapshots SET "
                            "  extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) "
                            "               || jsonb_build_object( "
                            "                   'cancelled_at', NOW(), "
                            "                   'cancelled_by_batch_cascade', true, "
                            "                   'cancel_phase', "
                            "                   'completed_before_cancel'))::json "
                            " WHERE job_id = ANY(:ids) "
                            "   AND status IN ('COMPLETED', 'PARTIAL') "
                            "   AND (extra_data::jsonb ->> 'cancelled_at') IS NULL"
                        ),
                        {"ids": sib_ids},
                    )
                    print(
                        f"[JOB_SERVICE] cancel-on-terminal cascaded to "
                        f"{len(sib_ids)} sibling job(s) in batch "
                        f"{batch_id_t}"
                    )
                await db.execute(
                    text(
                        "UPDATE backup_batches "
                        "   SET status = 'CANCELLED', "
                        "       completed_at = NOW() "
                        " WHERE id = cast(:bid AS uuid) "
                        "   AND status = 'IN_PROGRESS'"
                    ),
                    {"bid": str(batch_id_t)},
                )
                await db.commit()
                print(
                    f"[JOB_SERVICE] cancel-on-terminal force-flipped batch "
                    f"{batch_id_t} -> CANCELLED (job {job.id} was already "
                    f"{job.status.value if hasattr(job.status, 'value') else job.status})"
                )
        except Exception as _be:
            print(
                f"[JOB_SERVICE] cancel-on-terminal batch flip for "
                f"job={job.id} failed (non-fatal): "
                f"{type(_be).__name__}: {_be}"
            )
        if cancelled_copy_workflows:
            await db.commit()
        return

    job.status = JobStatus.CANCELLED
    job.completed_at = datetime.now(timezone.utc).replace(tzinfo=None)

    # Collect every resource this job touched.
    resource_ids: List[UUID] = []
    if job.resource_id:
        resource_ids.append(job.resource_id)
    for rid in (job.batch_resource_ids or []):
        try:
            resource_ids.append(UUID(rid) if isinstance(rid, str) else rid)
        except (ValueError, TypeError):
            continue

    revert_totals = {"items_reverted": 0, "bytes_reverted": 0,
                     "blobs_deleted": 0, "blob_errors": 0,
                     "snapshots_reverted": 0}

    if resource_ids:
        # Only BACKUP jobs own the resource's backup bookkeeping. For a
        # RESTORE/EXPORT job, job.resource_id is the SOURCE resource whose
        # last backup is intact — stamping CANCELLED here dropped it out
        # of the protection report (report-service counts
        # last_backup_status == 'COMPLETED') and pointed
        # last_backup_job_id at a restore job.
        if job.type == JobType.BACKUP:
            await db.execute(
                text("UPDATE resources SET last_backup_status = 'CANCELLED', last_backup_job_id = :jid WHERE id = ANY(:ids)"),
                {"jid": job.id, "ids": resource_ids},
            )
        # Atomic flip — was destructive delete, caused two real prod
        # incidents:
        #
        #   1. ForeignKeyViolationError on `snapshot_items_snapshot_id_fkey`
        #      when a backup_worker inserted a NEW snapshot_items row
        #      BETWEEN this endpoint's "DELETE FROM snapshot_items" and
        #      "DELETE FROM snapshots" — the second delete failed with
        #      FK-violation → 500 to the UI cancel button.
        #   2. DeadlockDetectedError when two concurrent cancels (or
        #      cancel + worker insert) collide on the same snapshot row.
        #
        # New strategy: atomically flip every in-flight snapshot to
        # FAILED with ``extra_data.cancelled_at`` set. No deletes here —
        # FK violations are impossible because no row vanishes. Async
        # blob + row teardown is owned by ``_sweep_cancelled_snapshots``
        # in backup-scheduler (runs every 30s, idempotent).
        #
        # We still need the *summary* (item/byte counts) for the audit
        # event below, so we snapshot the aggregate before the flip.
        # Reads only — concurrent worker inserts after this point land
        # in the post-cancel reaper's hands, not ours.
        agg = (await db.execute(
            text(
                "SELECT count(s.id) AS n_snaps, "
                "       COALESCE(SUM(si.n),  0)::bigint AS n_items, "
                "       COALESCE(SUM(si.b),  0)::bigint AS n_bytes "
                "  FROM snapshots s "
                "  LEFT JOIN LATERAL ( "
                "    SELECT count(*) AS n, "
                "           COALESCE(SUM(content_size),0)::bigint AS b "
                "      FROM snapshot_items "
                "     WHERE snapshot_id = s.id "
                "  ) si ON TRUE "
                " WHERE s.job_id = :jid AND s.status = 'IN_PROGRESS'"
            ),
            {"jid": job.id},
        )).first()
        revert_totals["snapshots_reverted"] = int(agg.n_snaps or 0) if agg else 0
        revert_totals["items_reverted"] = int(agg.n_items or 0) if agg else 0
        revert_totals["bytes_reverted"] = int(agg.n_bytes or 0) if agg else 0
        # The atomic flip itself — single UPDATE, no per-row Python.
        # status=FAILED so the UI's IN_PROGRESS filter stops showing
        # the row immediately. extra_data.cancelled_at is the durable
        # marker the reaper keys on; extra_data.cancelled_by_job_id
        # gives operators a clean trail back to the cancel event.
        #
        # Cast through ::jsonb so the `||` concat operator works even
        # though the column is plain JSON in the model
        # (shared/models.py:216). The trailing ::json coerces the
        # jsonb result back to the column type so UPDATE doesn't trip
        # an implicit-cast warning. Same idea is used by the reaper
        # SQL in backup-scheduler.
        # IN_PROGRESS branch — race-safe flip to FAILED + cancelled_at
        # marker so the sweep at backup-scheduler:1019 reaps blobs + items
        # + snapshot row. Worker self-flips on its next _is_job_cancelled
        # check would also reach this state, but doing it here closes the
        # window where the worker is still inside a Graph page.
        await db.execute(
            text(
                "UPDATE snapshots SET "
                "  status = 'FAILED'::snapshotstatus, "
                "  completed_at = NOW(), "
                "  duration_secs = EXTRACT(EPOCH FROM (NOW() - started_at))::int, "
                "  extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) "
                "               || jsonb_build_object( "
                "                   'cancelled_at', NOW(), "
                "                   'cancelled_by_job_id', cast(:jid AS text), "
                "                   'cancel_phase', 'flip_pending_sweep'))::json "
                " WHERE job_id = cast(:jid AS uuid) AND status = 'IN_PROGRESS'"
            ),
            {"jid": str(job.id)},
        )
        # COMPLETED / PARTIAL branch — the snapshot already stamped a
        # terminal state in the milliseconds before cancel landed (race
        # observed 2026-05-17: Gajraj USER_CHATS 18:59:44 COMPLETED, then
        # batch cancel at 19:04:47). Per operator requirement, a cancelled
        # backup must leave NO durable artifacts — its blobs and rows
        # must be purged so the next incremental anchors against the
        # PREVIOUS successful snapshot, not the cancelled one. We keep
        # snapshot.status here (don't downgrade COMPLETED to FAILED — it
        # genuinely walked the data) but stamp the cancelled_at marker so
        # the sweep picks it up. The sweep's WHERE-clause already accepts
        # "cancelled_at IS NOT NULL" as sufficient for revert regardless
        # of snapshot.status, so blob teardown + row delete will follow.
        # Previous successful snapshots for the same resource have a
        # different job_id and are untouched.
        await db.execute(
            text(
                "UPDATE snapshots SET "
                "  extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) "
                "               || jsonb_build_object( "
                "                   'cancelled_at', NOW(), "
                "                   'cancelled_by_job_id', cast(:jid AS text), "
                "                   'cancel_phase', "
                "                   'completed_before_cancel'))::json "
                " WHERE job_id = cast(:jid AS uuid) "
                "   AND status IN ('COMPLETED', 'PARTIAL') "
                "   AND (extra_data::jsonb ->> 'cancelled_at') IS NULL"
            ),
            {"jid": str(job.id)},
        )

    await db.flush()

    # Bug fix (2026-05-17): cancel used to leave backup_batches.status
    # stuck at IN_PROGRESS — the Activity feed reads that column directly
    # (audit-service /api/v1/activity), so a user-cancelled batch kept
    # showing "In Progress" on page reload. The previous code path only
    # touched jobs + snapshots; nothing called the batch finalizer.
    #
    # Now: after the snapshot flip above, derive the batch_id from
    # job.spec and call _finalize_batch_if_complete(). With every snapshot
    # for this job already FAILED (gate-2 terminal), the finalizer will
    # mark the batch terminal if and only if every other sibling job in
    # the same batch is also terminal — which is the correct semantics
    # for partial cancels in multi-job batches. Best-effort: an exception
    # here must not 500 the cancel endpoint, the rest of the work (job
    # flip, audit log, blob cleanup) already succeeded.
    try:
        batch_id = None
        if isinstance(job.spec, dict):
            batch_id = job.spec.get("batch_id")
        if batch_id:
            from shared.batch_rollup import _finalize_batch_if_complete
            new_status = await _finalize_batch_if_complete(batch_id, db)
            if new_status:
                print(
                    f"[JOB_SERVICE] cancel finalized batch {batch_id} "
                    f"-> {new_status} (after job {job.id})"
                )
            else:
                # Strict finalizer wouldn't flip because sibling jobs
                # in the same batch are still IN_PROGRESS. But the user
                # who clicked Cancel meant "stop this whole backup,"
                # not "cancel one resource and let the rest run." A
                # fanout-mass batch can have 30+ child jobs — the UI
                # only exposes a single Cancel button, so a per-job
                # cancel that leaves siblings running is observed by
                # the user as "I clicked cancel, why is it still
                # running?". Cascade-cancel every sibling job in the
                # batch, then force-flip backup_batches.status to
                # CANCELLED so the Activity feed reflects the user's
                # intent on the next reload.
                sib_rows = (await db.execute(
                    text(
                        "SELECT id FROM jobs "
                        " WHERE COALESCE(spec::jsonb->>'batch_id','') = :bid "
                        "   AND status IN ('QUEUED','RUNNING','RETRYING') "
                        "   AND id <> :self_jid "
                    ),
                    {"bid": str(batch_id), "self_jid": job.id},
                )).all()
                sib_ids = [r.id for r in sib_rows]
                if sib_ids:
                    for sibling_id in sib_ids:
                        await cancel_copy_work(db, job_id=sibling_id, reason="batch_cancelled")
                    await db.execute(
                        text(
                            "UPDATE jobs "
                            "   SET status = 'CANCELLED', "
                            "       completed_at = NOW() "
                            " WHERE id = ANY(:ids)"
                        ),
                        {"ids": sib_ids},
                    )
                    await db.execute(
                        text(
                            "UPDATE snapshots SET "
                            "  status = 'FAILED'::snapshotstatus, "
                            "  completed_at = NOW(), "
                            "  duration_secs = EXTRACT(EPOCH FROM "
                            "                  (NOW() - started_at))::int, "
                            "  extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) "
                            "               || jsonb_build_object( "
                            "                   'cancelled_at', NOW(), "
                            "                   'cancelled_by_batch_cascade', true, "
                            "                   'cancel_phase', "
                            "                   'flip_pending_sweep'))::json "
                            " WHERE job_id = ANY(:ids) "
                            "   AND status = 'IN_PROGRESS'"
                        ),
                        {"ids": sib_ids},
                    )
                    # Full-revert semantics: also mark sibling
                    # COMPLETED/PARTIAL snapshots so the sweep at
                    # backup-scheduler:1019 deletes blobs+items+rows for
                    # work that finished in the race window between
                    # "user clicked cancel" and "this UPDATE ran." Status
                    # stays as-is (the data was genuinely walked); the
                    # cancelled_at marker is enough for the sweep to
                    # pick it up. Previous successful snapshots for the
                    # same resource have a different job_id and are
                    # untouched.
                    await db.execute(
                        text(
                            "UPDATE snapshots SET "
                            "  extra_data = (COALESCE(extra_data::jsonb, '{}'::jsonb) "
                            "               || jsonb_build_object( "
                            "                   'cancelled_at', NOW(), "
                            "                   'cancelled_by_batch_cascade', true, "
                            "                   'cancel_phase', "
                            "                   'completed_before_cancel'))::json "
                            " WHERE job_id = ANY(:ids) "
                            "   AND status IN ('COMPLETED', 'PARTIAL') "
                            "   AND (extra_data::jsonb ->> 'cancelled_at') IS NULL"
                        ),
                        {"ids": sib_ids},
                    )
                    print(
                        f"[JOB_SERVICE] cancel cascaded to "
                        f"{len(sib_ids)} sibling job(s) in batch "
                        f"{batch_id}"
                    )
                # Force-flip the batch row so the Activity feed
                # reflects "Canceled" on the very next read. Idempotent
                # (only flips if currently IN_PROGRESS, matching the
                # _finalize_batch_if_complete safety semantics).
                await db.execute(
                    text(
                        "UPDATE backup_batches "
                        "   SET status = 'CANCELLED', "
                        "       completed_at = NOW() "
                        " WHERE id = cast(:bid AS uuid) "
                        "   AND status = 'IN_PROGRESS'"
                    ),
                    {"bid": str(batch_id)},
                )
                await db.commit()
                print(
                    f"[JOB_SERVICE] cancel force-flipped batch "
                    f"{batch_id} -> CANCELLED (user-initiated cascade)"
                )
    except Exception as _be:
        print(
            f"[JOB_SERVICE] cancel batch finalize for job={job.id} "
            f"failed (non-fatal): {type(_be).__name__}: {_be}"
        )

    # Audit trail — emit a CANCELLED event whose action mirrors the
    # job kind so the Audit feed groups restore vs backup correctly.
    # Details now include the revert summary so the Activity drill-down
    # tells the user exactly what was rolled back.
    try:
        import httpx as _httpx
        action = "RESTORE_CANCELLED" if job.type == JobType.RESTORE else "BACKUP_CANCELLED"
        async with _httpx.AsyncClient(timeout=5.0) as _client:
            await _client.post(f"{settings.AUDIT_SERVICE_URL}/api/v1/audit/log", headers=internal_audit_headers(), json={
                "action": action,
                "tenant_id": str(job.tenant_id) if job.tenant_id else None,
                **actor,
                "resource_id": str(job.resource_id) if job.resource_id else None,
                "outcome": "CANCELLED",
                "job_id": str(job.id),
                "details": {
                    "resource_count": len(resource_ids),
                    **revert_totals,
                },
            })
    except Exception:
        pass

    # Blob cleanup — for BACKUP jobs only (RESTORE jobs export ZIPs,
    # not snapshots). Fire-and-forget so the cancel endpoint returns
    # 204 immediately while bytes are reclaimed in the background. The
    # cleanup helper is idempotent: if a backup-worker beats us to it
    # (worker also runs cleanup when it sees CANCELLED status on its
    # next message pull), the second run is a no-op.
    if job.type == JobType.BACKUP:
        async def _cleanup_blobs(jid: UUID):
            try:
                from shared.backup_cleanup import (
                    cleanup_cancelled_snapshots,
                    default_container_resolver,
                )
                from shared.azure_storage import azure_storage_manager
                from shared.database import async_session_factory
                stats = await cleanup_cancelled_snapshots(
                    job_id=jid,
                    session_factory=async_session_factory,
                    shard=azure_storage_manager.get_default_shard(),
                    container_resolver=default_container_resolver,
                )
                print(f"[JOB_SERVICE] cancel-cleanup job={jid}: {stats}")
            except Exception as exc:
                import traceback as _tb
                print(
                    f"[JOB_SERVICE] cancel-cleanup job={jid} failed: "
                    f"{type(exc).__name__}: {exc} | jid_type={type(jid).__name__}\n"
                    f"{_tb.format_exc()}",
                    flush=True,
                )

        try:
            import asyncio as _aio
            _aio.create_task(_cleanup_blobs(job.id))
        except Exception:
            pass


@app.post("/api/v1/jobs/{job_id}/retry", dependencies=[Depends(require_principal)])
async def retry_job(job_id: str, db: AsyncSession = Depends(get_db), principal: dict = Depends(require_principal)):
    """Re-run the work of a terminal job.

    History (2026-08-18, "retry button is not working"): this used to flip
    the OLD job row back to QUEUED and publish NOTHING — the work never
    ran, and (post the outbox-reconciler fix) a phantom QUEUED job also
    suppressed the AUTO_RETRY sweep's in-flight guard for the resource.
    Re-queueing existing rows is the shape the 2026-08-07 review rejected;
    the correct move is a FRESH dispatch. Single-resource jobs delegate to
    the trigger-user path (inheriting its inaccessible guard, Teams-chat
    redirect, and routing); bulk parents are pointed at the batch-retry
    flow, which retries only the incomplete children.
    """
    stmt = select(Job).where(Job.id == _parse_uuid(job_id, "job_id"))
    result = await db.execute(stmt)
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.status in (JobStatus.QUEUED, JobStatus.PENDING, JobStatus.RUNNING,
                      JobStatus.RETRYING, JobStatus.CANCELLING):
        raise HTTPException(
            status_code=409,
            detail=f"Job is {job.status.value} — retry applies to terminal jobs only",
        )
    if job.batch_resource_ids:
        raise HTTPException(
            status_code=409,
            detail="This is a bulk batch job — use the batch retry flow "
                   "(re-runs only the incomplete resources)",
        )
    if not job.resource_id:
        raise HTTPException(
            status_code=422,
            detail="Job has no resource to re-run",
        )
    # Same code path as POST /backups/trigger-user/{id} — one behavior.
    return await trigger_bulk_backup(
        resource_id=str(job.resource_id), request=None, db=db, principal=principal,
    )


@app.get("/api/v1/jobs/{job_id}/logs", dependencies=[Depends(require_principal)])
async def get_job_logs(job_id: str, page: int = Query(1), size: int = Query(50), db: AsyncSession = Depends(get_db)):
    # Log lines are written in bursts and `timestamp` collides constantly —
    # without the id tiebreak paging a job's log repeats and drops lines.
    stmt = (
        select(JobLog).where(JobLog.job_id == _parse_uuid(job_id, "job_id"))
        .order_by(JobLog.timestamp.desc(), JobLog.id.desc())
        .offset((page-1)*size).limit(size)
    )
    result = await db.execute(stmt)
    logs = result.scalars().all()
    return [
        {"id": str(log.id), "jobId": str(log.job_id), "timestamp": log.timestamp.isoformat() if log.timestamp else "",
         "level": log.level, "message": log.message, "details": log.details}
        for log in logs
    ]


async def _deduped_pollable_job_id(first: Dict, db: AsyncSession) -> Optional[str]:
    """Resolve a pollable job id for a deduped batch-trigger result.

    The batch debounce returns jobId=None with a duplicateBatchId
    pointer. Single-resource callers MUST NOT fall through to the legacy
    single-resource publish in that case: that path backs up only the
    ENTRA_USER profile row, silently skipping every Tier-2 child
    (mail/OneDrive/calendar/contacts/chats) while returning 200. Point
    the caller at the newest job of the already-running batch instead.
    """
    dup_bid = first.get("duplicateBatchId")
    if not dup_bid:
        return None
    row = (await db.execute(
        text(
            "SELECT id::text FROM jobs "
            " WHERE spec->>'batch_id' = :bid "
            " ORDER BY created_at DESC LIMIT 1"
        ),
        {"bid": str(dup_bid)},
    )).first()
    return str(row[0]) if row else None


async def _route_single_trigger(
    resource: Resource,
    db: AsyncSession,
    *,
    full_backup: bool,
    priority: int,
    note: Optional[str] = None,
    trigger_label: str = "MANUAL",
    principal=None,
) -> Optional[Dict]:
    """Single-resource trigger with Tier-2 auto-discovery gap-fill.

    For ENTRA_USER targets this mirrors the mass-backup flow's
    classify_scope behaviour: existing live USER_* children are
    included in the fan-out, and missing children get discovered +
    backed up via the standard discovery.tier2 chain (thenBackup=True).

    Returns the batch-result dict from _create_batch_backup_jobs when
    routing through the bulk path, or None when the caller should
    keep its legacy single-message publish (non-ENTRA_USER targets).
    """
    if resource.type != ResourceType.ENTRA_USER:
        return None

    excluded_statuses = [
        ResourceStatus.INACCESSIBLE,
        ResourceStatus.SUSPENDED,
        ResourceStatus.PENDING_DELETION,
    ]
    child_stmt = select(Resource).where(
        Resource.parent_resource_id == resource.id,
        Resource.type.in_([
            ResourceType.USER_MAIL,
            ResourceType.USER_ONEDRIVE,
            ResourceType.USER_CONTACTS,
            ResourceType.USER_CALENDAR,
            ResourceType.USER_CHATS,
            ResourceType.USER_ARCHIVE,
        ]),
        Resource.status.notin_(excluded_statuses),
        Resource.archived_at.is_(None),
    )
    children = (await db.execute(child_stmt)).scalars().all()

    resources_map: Dict[str, Resource] = {str(resource.id): resource}
    for child in children:
        resources_map[str(child.id)] = child

    print(
        f"[JOB_SERVICE] single ENTRA_USER trigger via batch path: "
        f"user={resource.id} children_live={len(children)} "
        f"(tier-2 gap-fill {'skipped' if len(children) == 5 else 'will run'})"
    )

    return await _create_batch_backup_jobs(
        resources_map=resources_map,
        db=db,
        full_backup=full_backup,
        priority=priority,
        note=note,
        trigger_label=trigger_label,
        principal=principal,
        batch_id=str(uuid4()),
    )


@app.post("/api/v1/backups/trigger", response_model=JobResponse, dependencies=[Depends(require_principal)])
async def trigger_backup(request: TriggerBackupRequest, db: AsyncSession = Depends(get_db), principal: dict = Depends(require_principal)):
    # Fetch resource to get tenant info
    resource_uuid = _parse_uuid(request.resourceId, "resourceId")
    resource_stmt = select(Resource).where(Resource.id == resource_uuid)
    resource_result = await db.execute(resource_stmt)
    resource = resource_result.scalar_one_or_none()
    if not resource:
        raise HTTPException(status_code=404, detail="Resource not found")

    resource = await _redirect_teams_chat_to_export(db, resource)
    request.resourceId = str(resource.id)

    # Prevent backup on inaccessible/suspended/deleted resources
    status_val = resource.status.value if hasattr(resource.status, 'value') else str(resource.status)
    if status_val in ("INACCESSIBLE", "SUSPENDED", "PENDING_DELETION"):
        raise HTTPException(
            status_code=422,
            detail=f"Resource is {status_val} and cannot be backed up. "
                   f"Run discovery first to restore access or remove the resource."
        )

    # Require SLA policy assignment
    if not resource.sla_policy_id:
        raise HTTPException(
            status_code=400,
            detail="Resource must have an SLA policy assigned before triggering a backup"
        )

    # Explicit fullBackup is honored even when prior backups exist — the
    # old downgrade made a failed-baseline drive permanently unrecoverable
    # from the UI (see resolve_full_backup).
    effective_full_backup = resolve_full_backup(
        request.fullBackup, resource.last_backup_at is not None,
    )
    print(f"[JOB_SERVICE] Resource {request.resourceId} last_backup_at={resource.last_backup_at}, fullBackup={effective_full_backup}")

    # Tier-2 gap-fill for ENTRA_USER targets: existing children join the
    # fan-out, missing ones get discovered + backed up via discovery.tier2.
    # Mirrors the mass-backup classify_scope behaviour so a single-user
    # click actually captures the user's mail/onedrive/calendar/contacts/
    # chats — not just the user profile.
    batched = await _route_single_trigger(
        resource, db,
        full_backup=effective_full_backup,
        priority=request.priority or 1,
        note=request.note,
        trigger_label="MANUAL", principal=principal,
    )
    if batched:
        # _create_batch_backup_jobs returns a list of BATCH-job dicts
        # ({"jobId","status","resourceId":"BATCH",...}). Synthesize a
        # JobResponse from the first BATCH job so /trigger's strict
        # response_model still validates. The frontend keys on jobId
        # for status polling, so the BATCH job id is what it needs to
        # track — the per-resource fan-out lives under it.
        first = batched[0] if isinstance(batched, list) and batched else None
        if isinstance(first, dict) and first.get("deduped") and not first.get("jobId"):
            # Deduped/debounced against an in-flight batch. Never fall
            # through to the legacy publish below — it would queue a
            # profile-only duplicate. Track the existing batch, or 409
            # if it has no pollable job.
            poll_id = await _deduped_pollable_job_id(first, db)
            if poll_id:
                now_iso = datetime.now(timezone.utc).isoformat()
                return JobResponse(
                    id=poll_id,
                    type="BACKUP",
                    status="RUNNING",
                    progress=0,
                    resourceId=str(resource.id),
                    createdAt=now_iso,
                    updatedAt=now_iso,
                )
            raise HTTPException(
                status_code=409,
                detail=first.get("message") or (
                    "A backup for this resource was just triggered and "
                    "is still in flight."
                ),
            )
        if isinstance(first, dict) and first.get("jobId"):
            now_iso = datetime.now(timezone.utc).isoformat()
            return JobResponse(
                id=str(first["jobId"]),
                type="BACKUP",
                status=str(first.get("status") or "QUEUED"),
                progress=0,
                resourceId=str(resource.id),
                createdAt=now_iso,
                updatedAt=now_iso,
            )
        # Fall through to legacy publish if the batch path returned an
        # unexpected shape.

    job = Job(
        id=uuid4(), type=JobType.BACKUP,
        tenant_id=resource.tenant_id,
        resource_id=resource_uuid,
        status=JobStatus.QUEUED, priority=request.priority or 1,
        progress_pct=0, items_processed=0, bytes_processed=0,
        spec={"fullBackup": effective_full_backup, "note": request.note, "triggered_by": "MANUAL"},
    )
    db.add(job)
    await db.commit()  # commit BEFORE publishing — worker must find the job in DB

    # Publish to RabbitMQ
    if settings.RABBITMQ_ENABLED:
        # AZ-4: Route Azure workload resources to dedicated queues
        resource_type = resource.type.value if hasattr(resource.type, 'value') else str(resource.type)
        routing_key = AZURE_WORKLOAD_QUEUES.get(resource_type, "backup.urgent")

        # Heavy-pool routing: file-content workloads (OneDrive / SharePoint /
        # Power BI) always route to the dedicated heavy pool so a single big
        # drive can't block MAILBOX/ENTRA work on the shared lanes. Light
        # types keep their existing trigger-path queue (urgent / Azure queues).
        from shared.export_routing import pick_backup_queue
        drive_bytes_estimate = int((resource.extra_data or {}).get("drive_quota_used", 0))
        routing_key = pick_backup_queue(
            drive_bytes_estimate=drive_bytes_estimate,
            resource_type=resource_type,
            default_queue=routing_key,
        )

        msg = create_backup_message(
            job_id=str(job.id), resource_id=request.resourceId,
            tenant_id=str(resource.tenant_id), full_backup=effective_full_backup
        )
        print(f"[JOB_SERVICE] Resource type={resource_type} → queue {routing_key}")
        print(f"[JOB_SERVICE] Publishing backup message to {routing_key}: {msg}")
        await message_bus.publish(routing_key, msg, priority=request.priority or 1)
        print(f"[JOB_SERVICE] Message published successfully")
    else:
        print(f"[JOB_SERVICE] RabbitMQ not enabled, skipping publish. RABBITMQ_ENABLED={settings.RABBITMQ_ENABLED}")

    await emit_backup_triggered(
        job=job, resource=resource,
        trigger_label="MANUAL", full_backup=effective_full_backup, **principal_actor(principal),
        extra_details={"note": request.note} if request.note else None,
    )

    return JobResponse(
        id=str(job.id), type="BACKUP", status="QUEUED", progress=0,
        resourceId=request.resourceId,
        createdAt=job.created_at.isoformat(),
        updatedAt=job.created_at.isoformat(),
    )


@app.post("/api/v1/backups/trigger-user/{resource_id}", dependencies=[Depends(require_principal)])
@app.post("/api/v1/backups/trigger-bulk", dependencies=[Depends(require_principal)])
async def trigger_bulk_backup(resource_id: str = None, request: TriggerBulkBackupRequest = None, db: AsyncSession = Depends(get_db), principal: dict = Depends(require_principal)):
    if request and request.resourceIds:
        # Fetch all resources with tenant info
        resources_map = {}
        inaccessible_resources = []
        for rid in request.resourceIds:
            res_stmt = select(Resource).where(Resource.id == _parse_uuid(rid, "resourceId"))
            res_result = await db.execute(res_stmt)
            res = res_result.scalar_one_or_none()
            if res:
                res = await _redirect_teams_chat_to_export(db, res)
                status_val = res.status.value if hasattr(res.status, 'value') else str(res.status)
                if status_val in ("INACCESSIBLE", "SUSPENDED", "PENDING_DELETION"):
                    inaccessible_resources.append({"id": str(res.id), "status": status_val})
                else:
                    resources_map[str(res.id)] = res

        if not resources_map and inaccessible_resources:
            raise HTTPException(
                status_code=422,
                detail=f"All requested resources are inaccessible: "
                       f"{', '.join(r['id'] + '(' + r['status'] + ')' for r in inaccessible_resources)}"
            )

        # Always have a batch_id so Tier-1 + Tier-2 routing-key splits
        # collapse to one Activity row, even when the caller forgot to
        # supply one.
        return await _create_batch_backup_jobs(
            resources_map=resources_map,
            db=db,
            full_backup=request.fullBackup or False,
            priority=request.priority or 1,
            note=request.note,
            trigger_label="MANUAL_BATCH", principal=principal,
            batch_id=request.batchId or str(uuid4()),
            tier2=bool(getattr(request, "tier2", False)),
        )

    elif resource_id:
        single_resource_uuid = _parse_uuid(resource_id, "resource_id")
        res_stmt = select(Resource).where(Resource.id == single_resource_uuid)
        res_result = await db.execute(res_stmt)
        res = res_result.scalar_one_or_none()
        if not res:
            raise HTTPException(status_code=404, detail="Resource not found")

        res = await _redirect_teams_chat_to_export(db, res)
        resource_id = str(res.id)

        # Prevent backup on inaccessible/suspended/deleted resources
        status_val = res.status.value if hasattr(res.status, 'value') else str(res.status)
        if status_val in ("INACCESSIBLE", "SUSPENDED", "PENDING_DELETION"):
            raise HTTPException(
                status_code=422,
                detail=f"Resource is {status_val} and cannot be backed up. "
                       f"Run discovery first to restore access or remove the resource."
            )

        # Require SLA policy assignment
        if not res.sla_policy_id:
            raise HTTPException(
                status_code=400,
                detail="Resource must have an SLA policy assigned before triggering a backup"
            )

        # Determine fullBackup based on whether resource has been backed up before
        effective_full_backup = not (res.last_backup_at is not None)
        print(f"[JOB_SERVICE] Single resource backup for {resource_id}, fullBackup={effective_full_backup}")

        # Tier-2 gap-fill for ENTRA_USER (same as /trigger).
        batched = await _route_single_trigger(
            res, db,
            full_backup=effective_full_backup,
            priority=1,
            note=None,
            trigger_label="MANUAL", principal=principal,
        )
        if batched:
            first = batched[0] if isinstance(batched, list) and batched else None
            if isinstance(first, dict) and first.get("deduped") and not first.get("jobId"):
                # Same contract as /backups/trigger: a deduped result must
                # not fall through to the profile-only legacy publish.
                poll_id = await _deduped_pollable_job_id(first, db)
                if poll_id:
                    return {
                        "jobId": poll_id,
                        "status": "RUNNING",
                        "resourceId": resource_id,
                        "deduped": True,
                    }
                raise HTTPException(
                    status_code=409,
                    detail=first.get("message") or (
                        "A backup for this resource was just triggered and "
                        "is still in flight."
                    ),
                )
            if isinstance(first, dict) and first.get("jobId"):
                return {
                    "jobId": str(first["jobId"]),
                    "status": str(first.get("status") or "QUEUED"),
                    "resourceId": resource_id,
                }

        job = Job(
            id=uuid4(), type=JobType.BACKUP,
            tenant_id=res.tenant_id,
            resource_id=single_resource_uuid,
            status=JobStatus.QUEUED, priority=1,
            progress_pct=0, items_processed=0, bytes_processed=0,
            spec={"triggered_by": "MANUAL", "fullBackup": effective_full_backup},
        )
        db.add(job)
        await db.commit()  # commit before publish so worker finds the job

        if settings.RABBITMQ_ENABLED:
            # Heavy-pool routing for oversized OneDrive drives (Tier 2
            # USER_ONEDRIVE children). Everything else keeps the
            # user-initiated urgent queue.
            from shared.export_routing import pick_backup_queue
            res_type = res.type.value if hasattr(res.type, "value") else str(res.type)
            drive_bytes = int((res.extra_data or {}).get("drive_quota_used", 0))
            routing_key = pick_backup_queue(
                drive_bytes_estimate=drive_bytes,
                resource_type=res_type,
                default_queue="backup.urgent",
            )
            print(f"[JOB_SERVICE] trigger-user {resource_id} type={res_type} bytes={drive_bytes} → {routing_key}")
            await message_bus.publish(routing_key, create_backup_message(
                job_id=str(job.id), resource_id=resource_id,
                tenant_id=str(res.tenant_id), full_backup=effective_full_backup
            ), priority=1)

        await emit_backup_triggered(
            job=job, resource=res,
            trigger_label="MANUAL", full_backup=effective_full_backup, **principal_actor(principal),
        )
        return {"jobId": str(job.id), "status": "QUEUED", "resourceId": resource_id}
    return {"error": "No resources provided"}


@app.post("/api/v1/backups/trigger-datasource", dependencies=[Depends(require_principal)])
async def trigger_datasource_backup(request: TriggerDatasourceBackupRequest, db: AsyncSession = Depends(get_db), principal: dict = Depends(require_principal)):
    service_key = (request.serviceType or "").lower()
    resource_types = M365_RESOURCE_TYPES if service_key == "m365" else AZURE_RESOURCE_TYPES if service_key == "azure" else None
    if resource_types is None:
        raise HTTPException(status_code=400, detail="Unsupported serviceType. Expected 'm365' or 'azure'.")

    # One operator click = one batch_id. Threaded through:
    #   1. _create_batch_backup_jobs (parent-resource Jobs)
    #   2. discovery.tier2 message → discovery-worker → trigger-bulk POST
    #      (Tier-2 child Jobs created a few seconds later)
    # Both stages stamp `spec.batch_id`, so audit-service collapses them
    # into one Activity row regardless of timestamp drift or different
    # `triggered_by` labels.
    batch_id = str(uuid4())

    excluded_statuses = [
        ResourceStatus.INACCESSIBLE,
        ResourceStatus.SUSPENDED,
        ResourceStatus.PENDING_DELETION,
    ]
    tenant_uuid = _parse_uuid(request.tenantId, "tenantId")
    scoped_filters = [
        Resource.tenant_id == tenant_uuid,
        Resource.type.in_(resource_types),
    ]
    summary_stmt = select(
        func.count(Resource.id).label("total_discovered"),
        func.count(Resource.id).filter(
            Resource.sla_policy_id.is_not(None),
            Resource.status.notin_(excluded_statuses),
        ).label("eligible"),
        func.count(Resource.id).filter(Resource.sla_policy_id.is_(None)).label("skip_no_sla"),
        func.count(Resource.id).filter(
            Resource.sla_policy_id.is_not(None),
            Resource.status == ResourceStatus.INACCESSIBLE,
        ).label("skip_inaccessible"),
        func.count(Resource.id).filter(
            Resource.sla_policy_id.is_not(None),
            Resource.status == ResourceStatus.SUSPENDED,
        ).label("skip_suspended"),
        func.count(Resource.id).filter(
            Resource.sla_policy_id.is_not(None),
            Resource.status == ResourceStatus.PENDING_DELETION,
        ).label("skip_pending_deletion"),
    ).where(*scoped_filters)
    summary = (await db.execute(summary_stmt)).one()
    skipped_by_reason = {
        "no_sla": int(summary.skip_no_sla or 0),
        "inaccessible": int(summary.skip_inaccessible or 0),
        "suspended": int(summary.skip_suspended or 0),
        "pending_deletion": int(summary.skip_pending_deletion or 0),
    }
    print(
        f"[JOB_SERVICE] DATASOURCE_BACKUP_SUMMARY tenant={request.tenantId} service={service_key} "
        f"discovered={int(summary.total_discovered or 0)} eligible={int(summary.eligible or 0)} "
        f"skipped_total={sum(skipped_by_reason.values())} skipped_by_reason={skipped_by_reason}"
    )

    stmt = select(Resource).where(
        *scoped_filters,
        Resource.sla_policy_id.is_not(None),
        Resource.status.notin_(excluded_statuses),
    )
    result = await db.execute(stmt)
    resources = result.scalars().all()

    if not resources:
        raise HTTPException(
            status_code=404,
            detail=f"No backup-eligible {service_key.upper()} resources found for this datasource. Make sure discovery has run and SLA policies are assigned."
        )

    # Tier-2 gap-fill (M365 only). USER_MAIL / USER_ONEDRIVE / USER_CONTACTS /
    # USER_CALENDAR / USER_CHATS rows only exist for users who've been through
    # per-user "Backup now" discovery before. SLA'd ENTRA_USERs without those
    # children would otherwise only get their profile backed up while their
    # actual content (emails, chats, calendar, files, contacts) is silently
    # skipped — which is the bulk-vs-single dichotomy the operator reported.
    #
    # We don't block this HTTP request on Graph calls (5k users would be
    # ~25k Graph round-trips). Instead, enqueue a discovery.tier2 message per
    # user-batch with thenBackup=true. The discovery-worker creates the rows,
    # then calls trigger-bulk for the children. The operator sees the parent
    # ENTRA_USER backups start immediately + child backups arrive on the
    # next pass — all under one Activity row because of the (tenant_id,
    # triggered_by, created_at) grouping rule.
    # Tier-2 gap-fill enqueue is delegated to `_create_batch_backup_jobs`
    # below, which already publishes ``discovery.tier2`` for the
    # ``deferred`` users (classify_scope output) AFTER inserting their
    # ``batch_pending_users`` rows — the correct ordering, since the
    # discovery-worker's terminal-state UPDATE on batch_pending_users
    # requires the row to exist. This outer block used to ALSO publish
    # the same message (for ``users_missing_tier2``, an identical set
    # derived independently), which produced two ``discovery.tier2``
    # deliveries per click → two ``/trigger-bulk`` calls → duplicate
    # Tier-2 jobs and duplicate snapshots per (user, workload). The
    # 2026-05-16 incident surfaced this as half-empty snapshot rows
    # in the Activity breakdown (one snapshot drained the data, the
    # other was a no-op race). Only the inner publish is kept; we
    # still compute ``users_missing_tier2`` here purely to drive the
    # ``BULK_BACKUP_PENDING_DISCOVERY`` audit event below.
    users_missing_tier2: List[Resource] = []
    if service_key == "m365":
        from shared.tier2_discovery import find_users_missing_tier2
        sla_user_ids = [r.id for r in resources if r.type == ResourceType.ENTRA_USER]
        if sla_user_ids:
            users_missing_tier2 = await find_users_missing_tier2(
                db, user_resource_ids=sla_user_ids, require_sla=True,
            )

    resources_map = {str(resource.id): resource for resource in resources}
    jobs = await _create_batch_backup_jobs(
        resources_map=resources_map,
        db=db,
        full_backup=request.fullBackup or False,
        priority=request.priority or 1,
        note=request.note,
        trigger_label=f"MANUAL_DATASOURCE_{service_key.upper()}", principal=principal,
        batch_id=batch_id,
    )
    # Emit an audit event for the gap-fill rather than mutating the
    # response shape (callers expect a list). Operators can read the
    # count from the Audit feed under BULK_BACKUP_PENDING_DISCOVERY.
    if users_missing_tier2:
        try:
            from shared.audit import emit_audit_event
            await emit_audit_event(
                action="BULK_BACKUP_PENDING_DISCOVERY", **principal_actor(principal),
                tenant_id=str(tenant_uuid),
                resource_type=service_key.upper(),
                details={
                    "users_pending": len(users_missing_tier2),
                    "source": "BULK_TRIGGER",
                },
            )
        except Exception as _e:
            # Audit emit failure must not block the trigger response.
            print(f"[JOB_SERVICE] BULK_BACKUP_PENDING_DISCOVERY audit emit failed: {_e}")
    return jobs


# ── Empty-selection guard (TMV-001, QA sweep 2026-08-11, v0.1.371) ───────
#
# Reported: on Recovery › Calendar the toolbar's Download and Recover stay
# enabled at zero selection (verified in the DOM —
# `.recovery-toolbar-btn-recover` reports disabled === false while the
# counter reads "0 selected"), and RestoreModal defaults to scope
# "selected", so a stray click posts
# `{restoreType: "IN_PLACE", snapshotIds: [snap], itemIds: []}`.
# restore-worker reads an empty item list as "everything in the snapshot",
# so that empty selection replays the WHOLE calendar (5,418 events for the
# test resource) into the live mailbox. Nothing downstream re-checks.
#
# The catch, and why this guard is shaped the way it is: an empty `itemIds`
# is ALSO how a legitimate whole-snapshot restore is expressed today.
# RestoreModal's scope="full" radio and DownloadModal's scope="all" send
# exactly the same three keys, and 16 tests in
# tests/services/test_restore_destination_authz.py +
# tests/services/test_export_scope_authz.py post that bare shape on purpose.
# The two intents are byte-identical on the wire, so the SERVER CANNOT TELL
# THEM APART. Only the client knows which radio is selected.
#
# Therefore: the caller declares its scope, and the guard enforces the
# declaration.
#
#   selectionScope: "SELECTED"  → itemIds/folderPaths MUST be non-empty,
#                                 else 400 SELECTION_EMPTY.
#   selectionScope: "ALL"       → whole resource, empty itemIds is correct.
#   (absent)                    → today's contract, unchanged: treated as a
#                                 whole-snapshot operation.
#
# FRONTEND HALF (the other agent's, and the reason this alone does not close
# the hole): RestoreModal and DownloadModal already hold the answer in their
# `scope` state — they must forward it as
# `selectionScope: scope === 'selected' ? 'SELECTED' : 'ALL'` on every
# triggerRestore / triggerExport body. Once every client sends it, set
# RESTORE_REQUIRE_EXPLICIT_SCOPE=true and an UNDECLARED empty selection
# fails closed too, with no rebuild. That flag is off by default only
# because flipping it before the SPA declares its scope would break the
# whole-snapshot restore path those 16 tests cover.
#
# Pinned by tests/services/test_restore_empty_selection_guard.py.
_SELECTED_SCOPE_DECLARATIONS = frozenset({"SELECTED", "SELECTION", "ITEMS"})
_FULL_SCOPE_DECLARATIONS = frozenset({"ALL", "FULL", "EVERYTHING", "WHOLE"})
_SCOPE_KEYS = ("selectionScope", "restoreScope", "exportScope")

# Fail-closed switch for the undeclared case. See the migration note above.
_REQUIRE_EXPLICIT_SCOPE = os.getenv(
    "RESTORE_REQUIRE_EXPLICIT_SCOPE", "false",
).strip().lower() in ("1", "true", "yes", "on")


def _declared_scope(body: Optional[dict]) -> Optional[str]:
    """"SELECTED" | "ALL" | None (nothing declared)."""
    for key in _SCOPE_KEYS:
        value = str((body or {}).get(key) or "").strip().upper()
        if value in _SELECTED_SCOPE_DECLARATIONS:
            return "SELECTED"
        if value in _FULL_SCOPE_DECLARATIONS:
            return "ALL"
    return None


def _implies_full_scope(body: Optional[dict]) -> bool:
    """Modes that legitimately carry no item ids and already say so.

    These keys are how the SPA marks a whole-resource operation TODAY, so
    RESTORE_REQUIRE_EXPLICIT_SCOPE does not break them when it is turned on:

      workloads          RestoreModal / DownloadModal scope="full"|"all"
                         (the modal already blocks submit on an empty set)
      entraSections      Entra directory export
      recoverMode        "directory" = whole-directory Entra restore
      azureRestoreMode / azureRestoreParams
                         Azure SQL / PostgreSQL / VM — a restore rebuilds the
                         whole resource, and Recovery.tsx deliberately does
                         not require ticked items for those kinds
      folderPaths        Files folder-select v2 (server-side expansion)
      newSiteName        SharePoint "recover to a new site"
      scope == "site"    the deprecated /api/v1/sharepoint/{id}/download
                         wrapper's own whole-site marker
    """
    body = body or {}
    if str(body.get("recoverMode") or "").strip().lower() in (
        "directory", "all", "full",
    ):
        return True
    if str(body.get("scope") or "").strip().lower() == "site":
        return True
    for key in (
        "workloads", "entraSections", "folderPaths",
        "azureRestoreParams", "azureRestoreMode", "newSiteName",
    ):
        value = body.get(key)
        if value is None:
            continue
        if isinstance(value, (str, bytes, dict, list, tuple, set)):
            if len(value) > 0:
                return True
        else:
            return True
    return False


def assert_selection_not_empty(body: Optional[dict], item_ids, *, action: str) -> None:
    """400 when a destructive request resolves to nothing the caller picked.

    Same rule and same wording family as the guard
    `files_export_or_restore` has carried since Files folder-select v2
    ("Select at least one item or folder") — applied here to the two routes
    that actually persist the Job and publish to the restore queues.
    """
    body = body or {}
    if body.get('chatId') is not None:
        chat_id, paths = body['chatId'], body.get('folderPaths') or []
        if (not isinstance(chat_id, str) or not chat_id.strip() or item_ids
            or not isinstance(paths, list) or len(paths) > 1 or body.get('restoreType') == 'EXPORT_PST'):
            raise HTTPException(400, detail={'error': 'INVALID_CHAT_SELECTION'})
        return
    if item_ids:
        return
    if body.get("folderPaths"):
        return
    scope = _declared_scope(body)
    if scope == "ALL":
        return
    # A body that marks itself whole-resource some OTHER way is exempt
    # regardless of what it declared. This check used to sit only in the
    # `scope is None` branch, which 400'd two real, shipping flows: the Entra
    # directory restore (RestoreModal's Entra branch returns early and never
    # touches `scope`, so a blanket client-side `selectionScope: 'SELECTED'`
    # would reach here with entraSections set and no itemIds) and the Entra
    # directory export (DownloadModal posts itemIds: [] with no scope at all).
    # Refusing to restore is the second-worst outcome for a backup product,
    # so the whole-resource signals win over a mis-declared scope rather than
    # the other way round.
    if _implies_full_scope(body):
        return
    if scope is None:
        # Undeclared: today's contract says "whole snapshot" — 16 existing
        # authz tests post exactly this shape deliberately. Only the
        # fail-closed switch overrides it.
        if not _REQUIRE_EXPLICIT_SCOPE:
            return
    raise HTTPException(
        status_code=400,
        detail={
            "error": "SELECTION_EMPTY",
            "message": (
                f"Select at least one item to {action}, or declare a "
                "whole-resource operation with selectionScope=ALL."
            ),
        },
    )


async def _chat_request_statement(db, request, snapshot_ids):
    if not request.get('chatId'):
        return None
    from shared.chat_presentation import chat_message_statement, ChatSelectionError
    try:
        return await chat_message_statement(db, snapshot_ids=snapshot_ids, chat_id=request['chatId'],
            thread_path=next(iter(request.get('folderPaths') or []), None))
    except (ChatSelectionError, ValueError) as exc:
        raise HTTPException(400, detail={'error': str(exc)}) from exc


async def _dispatch_recovery(db, job, resource, spec, resource_type):
    """Record submission first. A failed broker confirm races worker pickup."""
    azure = resource_type in AZURE_RESTORE_QUEUE_BY_TYPE

    async def record(action, outcome, **extra):
        if azure:
            await audit_restore(job=job, resource=resource, action=action, outcome=outcome, **extra)
        else:
            await audit_recovery(recovery_scope(job, resource), action, outcome, **extra)

    await record("RESTORE_TRIGGERED", "IN_PROGRESS")
    try:
        if not settings.RABBITMQ_ENABLED or not message_bus.exchange:
            raise RuntimeError("Recovery queue unavailable")
        message = create_restore_message(
            job_id=str(job.id), restore_type=job.spec["restore_type"],
            snapshot_ids=job.spec["snapshot_ids"], item_ids=job.spec["item_ids"],
            resource_id=str(resource.id), tenant_id=str(job.tenant_id),
            resource_type=resource_type, spec=spec,
        )
        await message_bus.publish(message["queue"], message, priority=message["priority"])
    except Exception:
        # If the worker already owns the job, its result is authoritative.
        current = await db.get(Job, job.id, populate_existing=True, with_for_update=True)
        if current.status == JobStatus.QUEUED:
            current.status = JobStatus.FAILED
            current.error_message = "Azure recovery could not be queued" if azure else "Recovery could not be queued"
            current.completed_at = datetime.utcnow()
            await db.commit()
            await record("RESTORE_FAILED", "FAILURE", stage="dispatch")
            raise HTTPException(503, current.error_message) from None
        await db.commit()
    return {"jobId": str(job.id), "status": job.status.value, "restoreType": job.spec["restore_type"],
            "snapshotCount": len(job.spec["snapshot_ids"]), "itemCount": len(job.spec["item_ids"])}


@app.post("/api/v1/jobs/restore")
@app.post("/api/v1/jobs/restore/mailbox")
@app.post("/api/v1/jobs/restore/onedrive")
@app.post("/api/v1/jobs/restore/sharepoint")
@app.post("/api/v1/jobs/restore/entra-object")
async def trigger_restore(
    request: dict = None,
    db: AsyncSession = Depends(get_db),
    user: dict = Depends(get_current_user_from_token),
):
    """Trigger a restore job and publish to RabbitMQ

    Authorization (see export_authz): this is an export-producing path too —
    `files_export_or_restore` forwards restoreType=EXPORT_ZIP here and
    `/api/v1/jobs/export/{id}/download` serves any COMPLETED/PARTIAL job that has a
    blob_path regardless of Job.type. So it takes the same gate: every
    requested snapshot/item, plus EVERY destination the restore engines steer
    by, must resolve to a resource the caller is entitled to and owns (or holds
    an operator role for). Internal callers (`files_export_or_restore`) pass
    their own verified user through."""
    if not request:
        raise HTTPException(status_code=400, detail="Request body is required")

    restore_type = request.get("restoreType", "IN_PLACE")
    snapshot_ids = request.get("snapshotIds", [])
    item_ids = request.get("itemIds", [])

    # BEFORE anything is built, authorized, or queued: an empty selection is
    # not a restore of everything unless the caller said so. See
    # _declares_full_scope above for why this cannot be inferred.
    assert_selection_not_empty(request, item_ids, action="recover")

    spec = {
        "targetUserId": request.get("targetUserId"),
        "targetResourceId": request.get("targetResourceId"),
        "targetEnvironmentId": request.get("targetEnvironmentId"),
        "exportFormat": request.get("exportFormat"),
        # Folder-select intent: true when user chose a folder checkbox
        # (not individual files). Restore-worker uses this to skip the
        # single-file raw-stream shortcut so even a 1-item expansion is
        # zipped with its folder path preserved.
        "preserveTree": bool(request.get("preserveTree", False)),
        "targetFolder": request.get("targetFolder"),
        "overwrite": request.get("overwrite", False),
        "entraSections": request.get("entraSections"),
        "format": request.get("format"),
        "includeNestedDetail": bool(request.get("includeNestedDetail", False)),
        "recoverMode": request.get("recoverMode"),
        "includeGroupMembership": bool(request.get("includeGroupMembership", True)),
        "includeAuMembership": bool(request.get("includeAuMembership", True)),
        # RestoreModal sends labels like ["Mail","OneDrive","Contacts","Calendar","Chats"].
        # None / missing = restore everything (back-compat). Restore-worker maps each
        # label to the matching item_type values and skips anything else in the snapshot.
        "workloads": request.get("workloads"),
        # Files folder-select v2. When either list is non-empty the
        # restore-worker delegates to shared.folder_resolver instead of
        # treating itemIds as the authoritative selection.
        "folderPaths": request.get("folderPaths") or [],
        "chatId": request.get("chatId"),
        "excludedItemIds": request.get("excludedItemIds") or [],
        # SharePoint/OneDrive/Teams/Group restore conflict handling.
        # OVERWRITE replaces in-place; SEPARATE_FOLDER lands under
        # `Restored by TM/{date}/…`. Defaults to SEPARATE_FOLDER in the
        # restore engine when not set.
        "conflictMode": (request.get("conflictMode") or None),
        # Pass-through params consumed by Azure restore handlers (target RG, VM/DB name,
        # subscription, PITR time, firewall flag, disk name, etc). Kept as a nested
        # dict so non-Azure restores ignore it cleanly.
        "azureRestoreParams": request.get("azureRestoreParams", {}),
        # Sub-mode selector for Azure restores: VM → FULL_VM|DISK, SQL → FULL|PITR|SCHEMA_ONLY
        "azureRestoreMode": request.get("azureRestoreMode"),
        # Optional folder filter for USER_CONTACT exports. Empty/missing = all.
        "contactFolders": request.get("contactFolders"),
        # SharePoint "Recover to new site" mode: restore-worker provisions a
        # fresh Communication Site before replaying files. Alias / owner are
        # optional — restore-worker falls back to sensible defaults.
        "newSiteName": request.get("newSiteName"),
        "newSiteAlias": request.get("newSiteAlias"),
        "newSiteOwnerEmail": request.get("newSiteOwnerEmail"),
    }

    # BOTH ENDS. The source scope is what gets read; the destination is where
    # the bytes get WRITTEN, and restore-worker resolves it from
    # `spec.targetUserId` first (main.py:1507) — the OneDrive engine reads only
    # that key (:3070) — so authorizing `targetResourceId` alone left a rename
    # away from writing into a colleague's OneDrive. `authorize_restore_
    # destinations` authorizes every classified destination key and fails closed
    # on one it does not recognize; it is handed the built spec (not the raw
    # body) so it sees exactly what the worker will read.
    scope_targets = await authorize_export_scope(
        db, user, snapshot_ids=snapshot_ids, item_ids=item_ids,
    )
    chat_statement = await _chat_request_statement(db, request, snapshot_ids)
    dest_targets = await authorize_restore_destinations(db, user, spec)
    for _dest_key, _dest_res in dest_targets.items():
        # Persist the canonical Resource.id we authorized, so the worker's own
        # lookup (which also accepts a Graph external_id) cannot land on a
        # different row than the gate cleared.
        spec[_dest_key] = str(_dest_res.id)

    # Fetch tenant/resource info — try snapshot first, then fall back to item lookup.
    # Without this, item-driven restores (no snapshot_ids passed) end up with
    # NULL resource_id on the Job row → no audit linkage, no UI rendering, and
    # no way to know which resource was meant for restore if the queue message
    # is lost.
    from sqlalchemy import select as sa_select
    tenant_id = None
    resource_id = None
    resource = None
    snapshot = None
    if snapshot_ids:
        stmt = sa_select(Snapshot).where(Snapshot.id == _parse_uuid(snapshot_ids[0], "snapshotId"))
        snapshot = (await db.execute(stmt)).scalar_one_or_none()
    if not snapshot and item_ids:
        # Item-driven restore — derive snapshot from the first item, then
        # snapshot.resource_id gives us the source resource.
        item_stmt = sa_select(SnapshotItem).where(SnapshotItem.id == _parse_uuid(item_ids[0], "itemId"))
        first_item = (await db.execute(item_stmt)).scalar_one_or_none()
        if first_item:
            snapshot = await db.get(Snapshot, first_item.snapshot_id)
            # Backfill snapshot_ids on the spec so the worker can pull blobs.
            if snapshot and not snapshot_ids:
                snapshot_ids = [str(snapshot.id)]

    resource_type = None
    if snapshot:
        resource_id = str(snapshot.resource_id)
        resource = await db.get(Resource, snapshot.resource_id)
        if resource:
            tenant_id = str(resource.tenant_id)
            resource_type = resource.type.value if hasattr(resource.type, "value") else str(resource.type)

    # Estimate total selection size so the message_bus router can send
    # whale jobs (>HEAVY_EXPORT_THRESHOLD_BYTES, default 20 GB) to
    # restore.heavy automatically. Falls back to 0 (= normal queue) if
    # the snapshot has no item rows yet (rare race) or the query errors.
    total_bytes = 0
    try:
        from sqlalchemy import func as _func
        if chat_statement is not None:
            stmt = sa_select(_func.coalesce(_func.sum(SnapshotItem.content_size), 0)).where(
                SnapshotItem.id.in_(chat_statement.with_only_columns(SnapshotItem.id)))
        elif item_ids:
            stmt = sa_select(_func.coalesce(_func.sum(SnapshotItem.content_size), 0)).where(
                SnapshotItem.id.in_([_parse_uuid(i, "itemId") for i in item_ids])
            )
        elif snapshot_ids:
            from shared.snapshot_reuse import items_scope_any
            stmt = sa_select(_func.coalesce(_func.sum(SnapshotItem.content_size), 0)).where(
                await items_scope_any(db, [_parse_uuid(s, "snapshotId") for s in snapshot_ids])
            )
        else:
            stmt = None
        if stmt is not None:
            total_bytes = int((await db.execute(stmt)).scalar_one() or 0)
        spec["totalBytes"] = total_bytes
    except Exception as size_exc:
        # Router will fall back to restore.normal — non-fatal.
        spec["totalBytes"] = 0
        print(f"[JOB_SERVICE] totalBytes estimate failed (non-fatal): {size_exc}")

    job_spec = {
        "restore_type": restore_type,
        "snapshot_ids": snapshot_ids,
        "item_ids": item_ids,
        **spec,
        # Server-derived attribution, stamped last (see trigger_export).
        "userId": str(user.get("id") or ""),
        "userEmail": user.get("email") or "",
    }
    # Record the scope this request authorized so the polled /status + download
    # routes re-check the same resources instead of re-walking snapshot_items
    # on every tick (see export_authz.AUTHORIZED_SCOPE_KEY). Server-written,
    # not in the body allowlist, and ignored unless it still matches the spec's
    # own ids — so it can never narrow the check.
    job_spec[AUTHORIZED_SCOPE_KEY] = authorized_scope_stamp(
        job_spec,
        resource_id=resource_id,
        resource_ids=[*scope_targets.keys(), *(r.id for r in dest_targets.values())],
    )
    if resource_type in AZURE_RESTORE_QUEUE_BY_TYPE:
        job_spec["azureResourceType"] = resource_type
    job = Job(
        id=uuid4(),
        type=JobType.RESTORE,
        tenant_id=UUID(tenant_id) if tenant_id else None,
        resource_id=UUID(resource_id) if resource_id else None,
        status=JobStatus.QUEUED,
        priority=1,
        spec=job_spec,
    )
    db.add(job)
    await db.flush()
    # Commit BEFORE publishing — the worker can pick the message up
    # within milliseconds and SELECT for the job; without an explicit
    # commit it sees an empty result and aborts with "job not found".
    await db.commit()

    # Publish to RabbitMQ
    if resource_type in AZURE_RESTORE_QUEUE_BY_TYPE or restore_type not in EXPORT_RESTORE_TYPES:
        return await _dispatch_recovery(db, job, resource, spec, resource_type)

    async with export_dispatch(db, job, resource, message_bus):
        restore_message = create_restore_message(
            job_id=str(job.id),
            restore_type=restore_type,
            snapshot_ids=snapshot_ids,
            item_ids=item_ids,
            resource_id=resource_id,
            tenant_id=tenant_id,
            spec=spec,
            resource_type=resource_type,
        )
        from shared.export_routing import pick_restore_queue
        from sqlalchemy import func as sa_func
        total_bytes = 0
        try:
            # Folder-scope path: resolve the selection first so the
            # routing decision sees the same bytes the worker will
            # actually process. Legacy paths (itemIds only, or just a
            # snapshot) fall back to the simple aggregate.
            if chat_statement is not None:
                q = sa_select(sa_func.coalesce(sa_func.sum(SnapshotItem.content_size), 0)).where(
                    SnapshotItem.id.in_(chat_statement.with_only_columns(SnapshotItem.id)))
                total_bytes = int((await db.execute(q)).scalar() or 0)
            elif (spec.get("folderPaths") or spec.get("excludedItemIds")) and snapshot_ids:
                from shared.folder_resolver import resolve_selection
                resolved = await resolve_selection(
                    db,
                    snapshot_id=snapshot_ids[0],
                    item_ids=item_ids,
                    folder_paths=spec.get("folderPaths") or [],
                    excluded_item_ids=spec.get("excludedItemIds") or [],
                )
                total_bytes = sum(int(r.content_size or 0) for r in resolved)
            elif item_ids:
                q = sa_select(sa_func.coalesce(sa_func.sum(SnapshotItem.content_size), 0)).where(
                    SnapshotItem.id.in_([uuid.UUID(x) for x in item_ids])
                )
                total_bytes = int((await db.execute(q)).scalar() or 0)
            elif snapshot_ids:
                # Each snapshot's inventory (a pointer's target, an overlay's base + own rows).
                from shared.snapshot_reuse import items_scope_any
                q = sa_select(sa_func.coalesce(sa_func.sum(SnapshotItem.content_size), 0)).where(
                    await items_scope_any(db, snapshot_ids)
                )
                total_bytes = int((await db.execute(q)).scalar() or 0)
        except Exception:
            total_bytes = 0
        queue = restore_message.get("queue") or pick_restore_queue(total_bytes=total_bytes)
        await message_bus.publish(queue, restore_message, priority=restore_message.get("priority", 5))

    return {
        "jobId": str(job.id),
        "status": job.status.value,
        "restoreType": restore_type,
        "snapshotCount": len(snapshot_ids),
        "itemCount": len(item_ids),
    }


@app.get("/api/v1/jobs/restore/{job_id}/status")
async def get_restore_status(
    job_id: str,
    db: AsyncSession = Depends(get_db),
    user: dict = Depends(get_current_user_from_token),
):
    stmt = select(Job).where(Job.id == _parse_uuid(job_id, "job_id"))
    result = await db.execute(stmt)
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    # Job ids are enumerable, and this route describes any job — including the
    # EXPORT_ZIP jobs `files_export_or_restore` files as RESTORE. Same gate as
    # /jobs/export/{id}/status so one spelling of "status" is not laxer than
    # the other.
    await ensure_job_access(db, user, job)
    return _job_status_body(job)


@app.get("/api/v1/jobs/restore/history")
async def get_restore_history(
    page: int = Query(1, ge=1),
    size: int = Query(50, ge=1, le=100),
    tenant_id: Optional[UUID] = Query(None, alias="tenantId"),
    db: AsyncSession = Depends(get_db),
    user: dict = Depends(get_current_user_from_token),
):
    """List only entitled restores. Apply ownership before counting or paging."""
    if not user.get("id"):
        raise HTTPException(401, detail={"error": "AUTH_REQUIRED"})
    tenants = await entitled_tenants(db, user)
    if tenant_id is not None:
        tenants = tenants.intersection({tenant_id})
    offset = (page - 1) * size
    total = 0
    content = []
    if tenants:
        # Resource ownership can change after job creation. A spec userId or a
        # single resource join cannot authorize a multi-resource job. Stream
        # candidates so exact totals don't retain the full history in memory.
        from shared.export_jobs import activity_operation
        from sqlalchemy.orm import load_only

        stmt = (
            select(Job).where(Job.type == JobType.RESTORE, Job.tenant_id.in_(tenants))
            .options(load_only(Job.id, Job.type, Job.tenant_id, Job.resource_id,
                               Job.status, Job.created_at, Job.spec))
            .order_by(Job.created_at.desc(), Job.id.desc())
            .execution_options(yield_per=100)
        )
        rows = await db.stream_scalars(stmt)
        try:
            async for job in rows:
                if job.spec is not None and not isinstance(job.spec, dict):
                    continue
                spec = job.spec or {}
                mode = spec.get("restore_type") or spec.get("restoreType")
                if mode is not None and not isinstance(mode, str):
                    continue
                if activity_operation(job) == "EXPORT":
                    continue
                try:
                    await ensure_job_access(db, user, job)
                except HTTPException as exc:
                    if exc.status_code in (400, 403, 404):
                        continue
                    raise
                if offset <= total < offset + size:
                    entry = {"id": str(job.id), "status": job.status.value,
                             "createdAt": job.created_at.isoformat()}
                    if mode in ("IN_PLACE", "CROSS_USER", "CROSS_RESOURCE"):
                        entry["restoreType"] = mode
                    content.append(entry)
                total += 1
        finally:
            await rows.close()
    return {"tenantId": str(tenant_id) if tenant_id else None,
            "content": content, "totalPages": (total + size - 1) // size,
            "totalElements": total, "size": size, "number": page}


@app.post("/api/v1/jobs/export")
async def trigger_export(
    request: dict,
    db: AsyncSession = Depends(get_db),
    user: dict = Depends(get_current_user_from_token),
):
    """Queue an export job: persist the Job row, publish to RabbitMQ so
    the restore-worker picks it up, and fire an EXPORT_TRIGGERED audit.

    Scope fields (tenant_id / resource_id / resource_type) are derived by
    walking snapshot → resource in the DB rather than trusting whatever
    the frontend happened to send on the request body — gives us reliable
    audit scoping even when the caller omits those fields.

    Authorization (see export_authz): this route was anonymous, which made it
    the second door into the chat-export pipeline — restore-worker packages
    Teams message bodies into the generic EXPORT_ZIP artifact, so an
    unauthenticated POST here plus a download was the reported breach with an
    extra step. The gate resolves every requested snapshot/item to its owning
    resource in the DB and requires entitlement + ownership (or an operator
    role) on all of them, so the caller cannot widen the scope past what they
    may read. Internal callers (`sharepoint_download`) pass their own verified
    user through."""
    restore_type = request.get("restoreType", "EXPORT_ZIP")
    snapshot_ids = request.get("snapshotIds", [])
    item_ids = request.get("itemIds", [])

    # Same guard as trigger_restore: `POST /jobs/export` reaches the same
    # restore.* queues and the same worker dispatch table, so an empty
    # selection here exports (or, with restoreType=CROSS_USER, writes) the
    # whole snapshot just as silently.
    assert_selection_not_empty(request, item_ids, action="download")

    scope_targets = await authorize_export_scope(
        db, user, snapshot_ids=snapshot_ids, item_ids=item_ids
    )
    chat_statement = await _chat_request_statement(db, request, snapshot_ids)

    tenant_id = None
    resource_id = None
    resource = None
    resource_type = None
    snapshot = None
    if snapshot_ids:
        snapshot = (await db.execute(
            select(Snapshot).where(Snapshot.id == _parse_uuid(snapshot_ids[0], "snapshotId"))
        )).scalar_one_or_none()
    if not snapshot and item_ids:
        first_item = (await db.execute(
            select(SnapshotItem).where(SnapshotItem.id == _parse_uuid(item_ids[0], "itemId"))
        )).scalar_one_or_none()
        if first_item:
            snapshot = await db.get(Snapshot, first_item.snapshot_id)
            if snapshot and not snapshot_ids:
                snapshot_ids = [str(snapshot.id)]
    if snapshot:
        resource_id = str(snapshot.resource_id)
        resource = await db.get(Resource, snapshot.resource_id)
        if resource:
            tenant_id = str(resource.tenant_id)
            resource_type = resource.type.value if hasattr(resource.type, "value") else str(resource.type)

    # Allowlisted body keys only, then server-derived attribution stamped
    # LAST so no request key can shadow it. Authorization never reads these
    # (see export_authz) — the audit trail and support do.
    spec = {
        "restore_type": restore_type,
        "snapshot_ids": snapshot_ids,
        "item_ids": item_ids,
        **{k: request[k] for k in _EXPORT_SPEC_KEYS if k in request},
        "userId": str(user.get("id") or ""),
        "userEmail": user.get("email") or "",
    }

    # This route is not read-only either: `restoreType` is taken from the body
    # verbatim and the message goes to restore.normal / restore.heavy, which
    # restore-worker consumes and dispatches off `message.restoreType` (:626,
    # handler table :723). So `POST /jobs/export` with restoreType=CROSS_USER
    # reaches the same write path as /jobs/restore and needs the same
    # destination gate.
    dest_targets = await authorize_restore_destinations(db, user, spec)
    for _dest_key, _dest_res in dest_targets.items():
        spec[_dest_key] = str(_dest_res.id)

    # Resolved+authorized scope, so the polled status/download routes do not
    # re-walk snapshot_items per request (export_authz.AUTHORIZED_SCOPE_KEY).
    spec[AUTHORIZED_SCOPE_KEY] = authorized_scope_stamp(
        spec,
        resource_id=resource_id,
        resource_ids=[*scope_targets.keys(), *(r.id for r in dest_targets.values())],
    )

    job = Job(
        id=uuid4(),
        type=JobType.RESTORE if restore_type in ("IN_PLACE", "CROSS_USER", "CROSS_RESOURCE") else JobType.EXPORT,
        tenant_id=UUID(tenant_id) if tenant_id else None,
        resource_id=UUID(resource_id) if resource_id else None,
        status=JobStatus.QUEUED,
        priority=5,
        spec=spec,
    )
    db.add(job)
    await db.commit()  # commit before publish so worker finds job

    if job.type == JobType.RESTORE:
        await _dispatch_recovery(db, job, resource, spec, resource_type)
        return {"jobId": str(job.id)}

    async with export_dispatch(db, job, resource, message_bus):
        # Reuse the restore pipeline: restore-worker already has EXPORT_ZIP,
        # EXPORT_PST, and DOWNLOAD handlers routed off its restore queues.
        # Publishing here means the dedicated export.normal queue stays
        # unused, which matches what the code actually supports today.
        restore_message = create_restore_message(
            job_id=str(job.id),
            restore_type=restore_type,
            snapshot_ids=snapshot_ids,
            item_ids=item_ids,
            resource_id=resource_id,
            tenant_id=tenant_id,
            # The persisted spec, not the raw body — the worker must see the
            # same allowlisted, server-stamped scope the Job row carries.
            spec=spec,
            resource_type=resource_type,
        )

        # Total bytes for M5 preflight + Task 23 heavy pool routing.
        from sqlalchemy import func as sa_func, select as sa_select
        total_bytes = 0
        try:
            if chat_statement is not None:
                q = sa_select(sa_func.coalesce(sa_func.sum(SnapshotItem.content_size), 0)).where(
                    SnapshotItem.id.in_(chat_statement.with_only_columns(SnapshotItem.id)))
                total_bytes = int((await db.execute(q)).scalar() or 0)
            elif item_ids:
                q = sa_select(sa_func.coalesce(sa_func.sum(SnapshotItem.content_size), 0)).where(
                    SnapshotItem.id.in_([UUID(x) for x in item_ids])
                )
                total_bytes = int((await db.execute(q)).scalar() or 0)
            elif snapshot_ids:
                # Each snapshot's inventory (a pointer's target, an overlay's base + own rows).
                from shared.snapshot_reuse import items_scope_any
                q = sa_select(sa_func.coalesce(sa_func.sum(SnapshotItem.content_size), 0)).where(
                    await items_scope_any(db, snapshot_ids)
                )
                total_bytes = int((await db.execute(q)).scalar() or 0)
        except Exception:
            total_bytes = 0

        from shared.export_routing import pick_export_queue
        queue = pick_export_queue(
            total_bytes=total_bytes,
            include_attachments=bool(spec.get("includeAttachments", True)),
        )
        await message_bus.publish(queue, restore_message, priority=restore_message.get("priority", 5))
    return {"jobId": str(job.id)}


# Workloads that share the folder_path column and can be mutually
# cross-restored. Teams = the team's backing SharePoint site drive;
# M365_GROUP carries the group's backing SharePoint drive under the
# same snapshot. USER_ONEDRIVE is the Tier-2 child under a discovered
# user. Adding a new family member means verifying its backup populates
# folder_path.
_FILES_FAMILY = {
    "ONEDRIVE",
    "USER_ONEDRIVE",
    "SHAREPOINT_SITE",
    "TEAMS_CHANNEL",
    "M365_GROUP",
}


def _resource_family(resource_type: str) -> str:
    """Collapse file-family resource types into one 'FILES' bucket for
    the cross-resource restore guard. Non-family types return their own
    name so the comparison is identity."""
    return "FILES" if (resource_type or "").upper() in _FILES_FAMILY else str(resource_type or "").upper()


@app.post("/api/v1/resources/{resource_id}/export-or-restore")
async def files_export_or_restore(
    resource_id: str,
    request: dict,
    db: AsyncSession = Depends(get_db),
    user: dict = Depends(get_current_user_from_token),
):
    """Unified entry point for Files folder-select v2.

    Body shape (see docs/superpowers/specs/2026-04-20-files-folder-select-design.md):
      restoreType:      EXPORT_ZIP | IN_PLACE | CROSS_RESOURCE
      snapshotId:       UUID of the source snapshot (single)
      itemIds:          files individually ticked (optional)
      folderPaths:      folders ticked; server expands via shared resolver
      excludedItemIds:  files un-ticked inside a ticked folder
      conflictMode:     OVERWRITE | SEPARATE_FOLDER (IN_PLACE only)
      targetResourceId: required for CROSS_RESOURCE; same workload family
      preserveTree:     defaults true when folderPaths is non-empty

    Delegates to ``trigger_restore`` so queueing / auditing / size-cap
    logic stays in one place.

    Authorization (see export_authz): the path resource is gated here so an
    unauthorized caller gets a 403 before any of the body validation below
    runs; ``trigger_restore`` then authorizes the full resolved scope
    (snapshot / items / CROSS_RESOURCE target) under the same rules.
    """
    await ensure_resource_access(db, user, resource_id)
    resource = await db.get(Resource, _parse_uuid(resource_id, "resourceId"))
    if not resource:
        raise HTTPException(status_code=404, detail="Resource not found")
    resource_type = resource.type.value if hasattr(resource.type, "value") else str(resource.type)
    if resource_type.upper() not in _FILES_FAMILY:
        raise HTTPException(
            status_code=400,
            detail=f"Resource type {resource_type} is not a file workload",
        )

    restore_type = (request.get("restoreType") or "").upper()
    if restore_type not in ("EXPORT_ZIP", "IN_PLACE", "CROSS_RESOURCE"):
        raise HTTPException(
            status_code=400,
            detail="restoreType must be EXPORT_ZIP, IN_PLACE, or CROSS_RESOURCE",
        )

    snapshot_id = request.get("snapshotId")
    if not snapshot_id:
        raise HTTPException(status_code=400, detail="snapshotId is required")

    item_ids = list(request.get("itemIds") or [])
    folder_paths = list(request.get("folderPaths") or [])
    excluded_item_ids = list(request.get("excludedItemIds") or [])
    if not item_ids and not folder_paths:
        raise HTTPException(status_code=400, detail="Select at least one item or folder")

    preserve_tree = bool(request.get("preserveTree", bool(folder_paths)))

    conflict_mode = (request.get("conflictMode") or "").upper() or None
    if restore_type == "IN_PLACE":
        if conflict_mode not in ("OVERWRITE", "SEPARATE_FOLDER"):
            raise HTTPException(
                status_code=400,
                detail="conflictMode=OVERWRITE or SEPARATE_FOLDER required for IN_PLACE",
            )

    target_resource_id = request.get("targetResourceId")
    if restore_type == "CROSS_RESOURCE":
        if not target_resource_id:
            raise HTTPException(status_code=400, detail="targetResourceId required for CROSS_RESOURCE")
        target = await db.get(Resource, uuid.UUID(target_resource_id))
        if not target:
            raise HTTPException(status_code=404, detail="Target resource not found")
        if target.tenant_id != resource.tenant_id:
            raise HTTPException(status_code=400, detail="Cross-tenant restore is not supported")
        target_type = target.type.value if hasattr(target.type, "value") else str(target.type)
        if _resource_family(target_type) != _resource_family(resource_type):
            raise HTTPException(
                status_code=400,
                detail=f"Target workload family mismatch ({target_type} vs {resource_type})",
            )

    # Forward into the shared trigger_restore path so auditing, queueing,
    # and size-cap logic stay in one place.
    body = {
        "restoreType": restore_type,
        "snapshotIds": [snapshot_id],
        "itemIds": item_ids,
        "folderPaths": folder_paths,
        "excludedItemIds": excluded_item_ids,
        "preserveTree": preserve_tree,
        "conflictMode": conflict_mode,
        "targetResourceId": target_resource_id,
        "exportFormat": request.get("exportFormat")
            or ("ZIP" if restore_type == "EXPORT_ZIP" else None),
    }
    return await trigger_restore(body, db, user)


@app.post("/api/v1/sharepoint/{resource_id}/download")
async def sharepoint_download(
    resource_id: str,
    request: dict,
    db: AsyncSession = Depends(get_db),
    user: dict = Depends(get_current_user_from_token),
):
    """DEPRECATED — use ``POST /api/v1/resources/{resource_id}/export-or-restore``.

    This endpoint predates the Files folder-select v2 payload. It
    continues to work identically for the OneDrive / SharePoint callers
    that still use it; removal is scheduled for the release AFTER
    ``FILES_FOLDER_SELECT_V2`` is fully on in prod.

    Request body (unchanged):
      * ``scope``: ``"site"`` | ``"folder"`` | ``"file"``
      * ``snapshotId``: required for ``site``.
      * ``folderPath``: required for ``folder``.
      * ``itemId``: required for ``file``.

    Returns ``{jobId}``; poll ``/api/v1/jobs/export/{jobId}/status`` and
    then GET ``/api/v1/jobs/export/{jobId}/download`` to pull the bytes.

    Authorization (see export_authz): gated on the path resource here, and on
    the full resolved scope by ``trigger_export`` below. A SharePoint site has
    no owning UPN, so this route now needs an operator role — the documented
    grant in export_authz.
    """
    scope = (request.get("scope") or "").lower()
    if scope not in ("site", "folder", "file"):
        raise HTTPException(status_code=400, detail="scope must be site, folder, or file")

    await ensure_resource_access(db, user, resource_id)
    resource = await db.get(Resource, _parse_uuid(resource_id, "resourceId"))
    if not resource:
        raise HTTPException(status_code=404, detail="Resource not found")
    resource_type = resource.type.value if hasattr(resource.type, "value") else str(resource.type)
    if resource_type not in {"SHAREPOINT", "SHAREPOINT_SITE"}:
        raise HTTPException(status_code=400, detail=f"Resource is not SharePoint (got {resource_type})")

    # Pass the chosen point plus literal folder to the same newest-wins
    # resolver as Recovery. Expanding a prefix across history included
    # siblings, old versions and files that have since moved or disappeared.
    item_ids, folder_paths = [], []
    if scope == "folder":
        folder_path = request.get("folderPath")
        if not isinstance(folder_path, str) or not folder_path.strip():
            raise HTTPException(status_code=400, detail="folderPath required for scope=folder")
        folder_paths = [folder_path]

    if scope == "file":
        if not request.get("itemId"):
            raise HTTPException(status_code=400, detail="itemId required for scope=file")
        item = await db.get(SnapshotItem, _parse_uuid(request["itemId"], "itemId"))
        point = await db.get(Snapshot, item.snapshot_id) if item else None
        if not point or point.resource_id != resource.id:
            raise HTTPException(status_code=404, detail="File not found on this site")
        item_ids = [str(item.id)]
    else:
        if request.get("snapshotId"):
            point = await db.get(Snapshot, _parse_uuid(request["snapshotId"], "snapshotId"))
        else:
            point = (await db.execute(select(Snapshot).where(
                Snapshot.resource_id == resource.id,
                Snapshot.status.in_([SnapshotStatus.COMPLETED, SnapshotStatus.PARTIAL]),
            ).order_by(Snapshot.created_at.desc(), Snapshot.id.desc()).limit(1))).scalar_one_or_none()
        if not point or point.resource_id != resource.id:
            raise HTTPException(status_code=404, detail="Snapshot not found on this site")
    snapshot_ids = [str(point.id)]

    # Reuse the existing export pipeline — same audit, same worker path,
    # same download endpoint — so this wrapper doesn't duplicate plumbing.
    body = {
        "restoreType": "EXPORT_ZIP",
        "snapshotIds": snapshot_ids,
        "itemIds": item_ids,
        "folderPaths": folder_paths,
        "preserveTree": scope != "file",
        "exportFormat": "ORIGINAL" if scope == "file" else "ZIP",
        "scope": scope,
    }
    return await trigger_export(body, db, user)


@app.get("/api/v1/jobs/export/{job_id}/status")
async def get_export_status(
    job_id: str,
    db: AsyncSession = Depends(get_db),
    user: dict = Depends(get_current_user_from_token),
):
    stmt = select(Job).where(Job.id == _parse_uuid(job_id, "job_id"))
    result = await db.execute(stmt)
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    # Job ids are enumerable (GET /api/v1/jobs), so this route leaked the
    # existence and progress of anyone's export until it grew a gate.
    await ensure_job_access(db, user, job)
    return _job_status_body(job)


@app.get("/api/v1/exports/{job_id}/download")
@app.get("/api/v1/jobs/export/{job_id}/download")
async def download_export_zip(
    job_id: str,
    db: AsyncSession = Depends(get_db),
    user: dict = Depends(get_current_user_from_token),
    probe: bool = False,
):
    """Authorize before checking readiness. A probe verifies the first read
    without initiating a full transfer or recording a successful download.
    """
    job = await db.get(Job, _parse_uuid(job_id, "job_id"))
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    await ensure_job_access(db, user, job)
    status_val = job.status.value if hasattr(job.status, "value") else str(job.status)
    from shared.audit import emit_audit_event

    spec = job.spec or {}
    result = job.result or {}
    raw = result.get("output_mode") == "raw_single"
    path = result.get("source_blob_path") if raw else result.get("blob_path") or result.get("blobPath")
    filename = (result.get("original_name") if raw else (path or "").rsplit("/", 1)[-1])
    filename = filename or f"export_{job_id}.{'bin' if raw else 'zip'}"
    items = spec_scope_ids(spec, "item_ids", "itemIds")
    resource = await db.get(Resource, job.resource_id) if job.resource_id else None
    snapshots = spec_scope_ids(spec, "snapshot_ids", "snapshotIds")
    try:
        snapshot_id = str(UUID(str(snapshots[0]))) if snapshots else None
    except ValueError:
        snapshot_id = None
    details = {
        "download_id": str(uuid4()), "mode": "export", "probe": probe,
        "filename": filename, "restoreType": spec.get("restore_type") or spec.get("restoreType") or "EXPORT_ZIP",
        "snapshotIds": snapshots,
        "itemIds": items, "itemCount": len(items),
    }
    if not raw:
        details["blobPath"] = path
    actor = dict(
        tenant_id=str(job.tenant_id) if job.tenant_id else spec.get("tenantId"),
        actor_type="USER", actor_id=str(user["id"]) if user.get("id") else None,
        actor_email=user.get("email"), job_id=str(job.id),
        resource_id=str(job.resource_id) if job.resource_id else spec.get("resourceId"),
        snapshot_id=snapshot_id, resource_name=resource.display_name if resource else "",
        resource_type=getattr(resource.type, "value", resource.type) if resource else spec.get("resourceType"),
    )

    async def record(reason=None, sent=0):
        if reason == "CLIENT_DISCONNECTED":
            action, outcome = "EXPORT_DOWNLOAD_CANCELLED", "CANCELLED"
        elif reason:
            action, outcome = "EXPORT_DOWNLOAD_FAILED", "FAILURE"
        else:
            action, outcome = "EXPORT_DOWNLOADED", "SUCCESS"
        await emit_audit_event(
            action=action, outcome=outcome, **actor,
            details={**details, "bytesSent": sent, **({"reason": reason} if reason else {})},
        )

    if not probe:
        await emit_audit_event(action="EXPORT_DOWNLOAD_STARTED", outcome="IN_PROGRESS",
                               **actor, details=dict(details))

    if status_val not in ("COMPLETED", "PARTIAL"):  # PARTIAL: some items failed, file still served
        await record("NOT_READY")
        raise HTTPException(status_code=409, detail=f"Export not ready (status={status_val})")

    from shared.export_jobs import export_availability
    availability = export_availability(job)
    if availability.get("exportExpired"):
        details.update(availability)
        await record("EXPORT_EXPIRED")
        raise HTTPException(410, "Export expired. Create a new export.",
                            headers={"Cache-Control": "private, no-store"})

    try:
        if not path:
            raise HTTPException(422, "Export produced no file. Check Activity for failed items.")
        return await _open_export(result, job.tenant_id, path, filename, raw, probe, details, record)
    except asyncio.CancelledError:
        if not probe:
            await record("CLIENT_DISCONNECTED")
        raise
    except HTTPException as exc:
        await record(f"HTTP_{exc.status_code}")
        raise
    except Exception:
        await record("STORAGE_UNAVAILABLE")
        raise HTTPException(503, "Export storage unavailable. Please retry.") from None


async def _open_export(result, tenant_id, path, filename, raw, probe, details, record):
    from urllib.parse import quote
    from fastapi.responses import Response
    from shared.azure_storage import azure_storage_manager

    catalogue = result.get("chat_catalogue_format") == 1
    if catalogue:
        from shared.azure_storage import _StoreFacade
        from shared.storage.router import router
        if (not result.get("backend_id") or not result.get("container")
                or type(result.get("size_bytes")) is not int or result["size_bytes"] < 0):
            raise HTTPException(500, "Catalogue export descriptor is incomplete")
        shard = _StoreFacade(router.get_store_by_id(str(result["backend_id"])))
        candidates = [result["container"]]
    else:
        shard = azure_storage_manager.get_default_shard()
        if raw:
            if not result.get("source_container"):
                raise HTTPException(500, "Export source descriptor is incomplete")
            candidates = [result["source_container"]]
        else:
            candidates = [result.get("container")]
            if tenant_id:
                candidates.append(azure_storage_manager.get_container_name(str(tenant_id), "exports"))
            candidates.append("exports")

    unavailable = False
    for container in dict.fromkeys(filter(None, candidates)):
        try:
            props = await shard.head_blob(container, path)
        except Exception:
            unavailable = True
            continue
        if props is not None:
            break
    else:
        if unavailable:
            raise HTTPException(503, "Export storage unavailable. Please retry.")
        raise HTTPException(404, "Export file is unavailable.")

    # Catalogue storage properties include encryption overhead. Raw exports
    # may have no recorded source size, so fall back to the object metadata.
    size = int(props["size"])
    if catalogue or (raw and result.get("size_bytes")):
        size = int(result["size_bytes"])
    if size < 0 or (not raw and size == 0):
        raise HTTPException(502, "Invalid export size.")
    details["byteSize"] = size
    media = (result.get("content_type") or "application/octet-stream") if raw else "application/zip"
    safe = "".join(c if 32 <= ord(c) < 127 and c not in ('"', chr(92)) else "_" for c in filename)
    disposition = f'attachment; filename="{safe}"'
    if safe != filename:
        disposition += "; filename*=UTF-8''" + quote(filename, safe="")
    headers = {"Content-Disposition": disposition, "Cache-Control": "private, no-store"}

    stream = shard.download_blob_stream(container, path)
    try:
        first = b""
        async for chunk in stream:
            if chunk:
                first = chunk
                break
        if not first and size:
            raise HTTPException(404, "Export file is unavailable.")
        if len(first) > size:
            raise HTTPException(502, "Export size mismatch.")
        if probe:
            await stream.aclose()
            return Response(headers=headers, media_type=media)
        headers["Content-Length"] = str(size)
        return _ExportResponse(stream, first, size, record, media_type=media, headers=headers)
    except BaseException:
        await stream.aclose()
        raise


class _ExportResponse(StreamingResponse):
    """Record success only after the final ASGI send. Never buffer the archive."""

    def __init__(self, stream, first, size, record, **kwargs):
        self.stream = stream
        self.sent = 0
        self.record = record

        async def chunks():
            if first:
                yield first
                self.sent += len(first)
            async for chunk in stream:
                if self.sent + len(chunk) > size:
                    raise OSError("Export exceeds declared size")
                yield chunk
                self.sent += len(chunk)
            if self.sent != size:
                raise OSError("Incomplete export stream")

        super().__init__(chunks(), **kwargs)

    async def stream_response(self, send):
        import anyio
        reason = "TRANSFER_INTERRUPTED"

        async def forward(message):
            nonlocal reason
            try:
                await send(message)
            except OSError:
                reason = "CLIENT_DISCONNECTED"
                raise

        try:
            await super().stream_response(forward)
            reason = None
        except asyncio.CancelledError:
            reason = "CLIENT_DISCONNECTED"
            raise
        finally:
            with anyio.CancelScope(shield=True):
                try:
                    await self.stream.aclose()
                finally:
                    await self.record(reason, self.sent)


@app.get("/api/v1/dlq/stats", dependencies=[Depends(require_principal)])
async def get_dlq_stats():
    return [
        {"dlqName": "backup.urgent.dlq", "messageCount": 0},
        {"dlqName": "backup.normal.dlq", "messageCount": 0},
        {"dlqName": "restore.urgent.dlq", "messageCount": 0},
    ]


@app.post("/api/v1/dlq/{dlq_name}/purge", status_code=204, dependencies=[Depends(require_principal)])
@app.post("/api/v1/dlq/{dlq_name}/requeue", status_code=204, dependencies=[Depends(require_principal)])
async def dlq_action(dlq_name: str):
    pass
