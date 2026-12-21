"""Copy-on-write retention for immutable Teams chat inventories.

Hold the resource's snapshot locks throughout selection, link deletion and
publication. Only the affected associations move. Versions, blob objects and
the original inventory may still belong to another recovery point.
"""
from datetime import datetime, timezone
from uuid import uuid4

from sqlalchemy import text

from shared import models as m
from shared.chat_catalogue import ChatCatalogueIntegrityError, _counters, _staged
from shared.chat_catalogue_identity import ChatCaptureScope, authentication_context_fingerprint


async def catalogue_ready(session, sid, tenant):
    """Do not turn a missing link into an intentional removal or interrupt a reader."""
    return await session.scalar(text("""
        WITH associations AS (
            SELECT a.chat_id, a.inventory_id, a.tenant_id, a.coverage_status
              FROM snapshot_chat_inventories a WHERE a.snapshot_id = :sid
        ), expected AS (
            SELECT i.logical_key, i.version_id FROM associations a
              JOIN chat_inventory_items i ON i.inventory_id = a.inventory_id
        ), actual AS (
            SELECT external_id, chat_version_id, tenant_id, is_deleted FROM snapshot_items_effective(:sid)
        )
        SELECT NOT EXISTS (
            SELECT 1 FROM associations a JOIN chat_inventories c ON c.id = a.inventory_id
             WHERE a.tenant_id <> :tenant OR c.tenant_id <> :tenant OR a.chat_id <> c.chat_id
                OR a.coverage_status <> c.state OR EXISTS (
                    SELECT 1 FROM chat_catalogue_pins p WHERE p.inventory_id = c.id
                       AND (p.expires_at IS NULL OR p.expires_at > now())))
           AND NOT EXISTS (
               SELECT 1 FROM actual a LEFT JOIN chat_item_versions v ON v.id = a.chat_version_id
                WHERE a.tenant_id IS DISTINCT FROM :tenant OR a.is_deleted IS TRUE
                   OR v.tenant_id IS DISTINCT FROM :tenant OR v.logical_key <> a.external_id
                   OR EXISTS (SELECT 1 FROM chat_catalogue_pins p WHERE p.object_id = v.object_id
                               AND (p.expires_at IS NULL OR p.expires_at > now())))
           AND NOT EXISTS (SELECT * FROM expected EXCEPT ALL SELECT external_id, chat_version_id FROM actual)
           AND NOT EXISTS (SELECT external_id, chat_version_id FROM actual EXCEPT ALL SELECT * FROM expected)
    """), {"sid": sid, "tenant": tenant})


# A reply with no trustworthy date pins its ancestors. Children (cards,
# attachments and hosted content) follow the qualified key of their message.
_CHAT = """
WITH RECURSIVE messages AS MATERIALIZED (
    SELECT i.external_id, i.parent_external_id,
           COALESCE(v.payload->>'lastModifiedDateTime', v.payload->>'createdDateTime') AS stamp
      FROM snapshot_items_effective(:sid) i JOIN chat_item_versions v ON v.id = i.chat_version_id
     WHERE i.tenant_id = :tenant AND v.tenant_id = :tenant
       AND i.item_type IN ('TEAMS_CHAT_MESSAGE','TEAMS_MESSAGE','TEAMS_MESSAGE_REPLY')
), kept AS (
    SELECT external_id, parent_external_id FROM messages
     WHERE NOT :by_snapshot AND CASE
       WHEN stamp ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$'
            AND pg_input_is_valid(stamp, 'timestamp with time zone')
       THEN (stamp::timestamptz AT TIME ZONE 'UTC') >= CAST(:cutoff AS timestamp)
       ELSE TRUE END
    UNION
    SELECT m.external_id, m.parent_external_id FROM messages m JOIN kept k ON k.parent_external_id = m.external_id
), expired AS (
    SELECT external_id FROM messages EXCEPT SELECT external_id FROM kept
), candidates AS (
    SELECT i.id FROM snapshot_items_effective(:sid) i
     WHERE i.tenant_id = :tenant AND CASE WHEN i.item_type IN ('CHAT_ATTACHMENT','CHAT_HOSTED_CONTENT')
            THEN i.parent_external_id ELSE i.external_id END IN (SELECT external_id FROM expired)
)
"""


async def expire_chat_links(session, sid, tenant, cutoff, by_snapshot, *, apply):
    params = dict(sid=sid, tenant=tenant, cutoff=cutoff, by_snapshot=by_snapshot)
    if not apply:
        return await session.scalar(text(_CHAT + "SELECT count(*) FROM candidates"), params)
    result = await session.execute(text(_CHAT + """
        DELETE FROM snapshot_items i USING candidates c WHERE i.id = c.id AND i.snapshot_id = :sid
    """), params)
    return result.rowcount


async def publish_retained_chats(session, resource, sid, pointers, policy):
    """Derive partial inventories only for chats whose membership changed.

    Partial coverage prevents a subsequent incremental from treating a
    retention-filtered set as an exhaustive observation of the source.
    """
    changed = (await session.execute(text("""
        SELECT a.chat_id, a.inventory_id FROM snapshot_chat_inventories a
         WHERE a.snapshot_id = :sid AND EXISTS (
            SELECT 1 FROM chat_inventory_items i WHERE i.inventory_id = a.inventory_id
             AND NOT EXISTS (SELECT 1 FROM snapshot_items s WHERE s.snapshot_id = :sid
                              AND s.external_id = i.logical_key AND s.chat_version_id = i.version_id))
         ORDER BY a.chat_id FOR UPDATE
    """), {"sid": sid})).all()
    if not changed:
        raise ChatCatalogueIntegrityError("expired chat links had no inventory")
    for chat, original in changed:
        source = await session.get(m.ChatInventory, original)
        owner = await session.get(m.ChatCaptureAttempt, source.capture_attempt_id)
        scope = ChatCaptureScope(sid, resource.id, resource.tenant_id, chat, owner.principal_id,
                                 owner.permission_scope_hash, owner.backend_id)
        auth = authentication_context_fingerprint(scope)
        if (owner.tenant_id != resource.tenant_id or owner.chat_id != chat
                or auth != source.authentication_context_sha256 or auth != owner.authentication_context_sha256):
            raise ChatCatalogueIntegrityError("retention inventory authentication scope differs")
        # Detached owner records the derivation without claiming a new backup
        # generation or changing the original capture's evidence.
        evidence = {"retained_from": str(original), "policy_id": str(policy.id)}
        reason = "item_retention"
        attempt = m.ChatCaptureAttempt(
            id=uuid4(), resource_id=resource.id, tenant_id=resource.tenant_id, chat_id=chat,
            folder_path=owner.folder_path, principal_id=scope.principal_id,
            permission_scope_hash=scope.permission_scope_hash, authentication_context_sha256=auth,
            backend_id=scope.backend_id, generation=0, state="PARTIAL", expires_at=datetime.now(timezone.utc),
            staged_inventory_id=uuid4(), evidence=evidence, failure_reason=reason)
        session.add(attempt)
        await session.flush()
        inventory = m.ChatInventory(
            id=attempt.staged_inventory_id, capture_attempt_id=attempt.id, tenant_id=resource.tenant_id,
            chat_id=chat, authentication_context_sha256=auth, observation_hash_version=source.observation_hash_version)
        session.add(inventory)
        await session.flush()
        await session.execute(text("""
            INSERT INTO chat_inventory_items (inventory_id, logical_key, version_id)
            SELECT :new, i.logical_key, i.version_id FROM chat_inventory_items i
              JOIN snapshot_items s ON s.external_id = i.logical_key AND s.chat_version_id = i.version_id
             WHERE i.inventory_id = :original AND s.snapshot_id = :sid
        """), {"new": inventory.id, "original": original, "sid": sid})
        checked = await _staged(session, inventory, scope)
        inventory.membership_sha256 = checked.source_hash
        inventory.representation_sha256 = checked.representation_hash
        inventory.logical_bytes = checked.logical_bytes
        inventory.item_count = checked.item_count
        inventory.state = "PARTIAL"
        inventory.failure_reason = reason
        inventory.evidence = {**evidence, **_counters(checked), "validation_gaps": checked.gaps}
        for point in [sid, *pointers]:
            link = await session.get(m.SnapshotChatInventory, (point, chat))
            if link is None or link.inventory_id != original:
                raise ChatCatalogueIntegrityError("retention pointer differs from source inventory")
            link.inventory_id = inventory.id
            link.capture_attempt_id = attempt.id
            link.coverage_status = "PARTIAL"
            link.failure_reason = reason
    await session.flush()
