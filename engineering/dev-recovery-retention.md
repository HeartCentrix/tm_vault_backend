# Recovery and retention verification

Use a disposable tenant with known synthetic content. Keep source IDs and content digests in the test record. Never use credentials, access URLs, message bodies or private keys as diagnostic evidence.

## Prove a restore point

1. Record both build revisions, migration head, tenant, parent and child resource IDs, source timestamp and expected hash. Save one initial point. For a second point, change one file, move another, delete one and leave one unchanged.
2. Open Recovery for that tenant. Select the resource and a specific point. Check each version in both points, including folder, attachments and the absence of the deleted item at the newer point. An inherited item can reference an older snapshot or storage backend. Resolve it through [point membership](../shared/snapshot_reuse.py) and check the original backend receipt.
3. Download to a private scratch directory. Check size, saved hash when present, file format and attachment count independently. A matching length alone cannot establish integrity. For exported mail or chats, open the archive offline and inspect representative media and links.
4. For a destination replay, use an isolated target. Record job ID, status, per-item failures, warnings and manual actions. Read the target back. Compare bytes for binary files and canonical fields for provider-transformed objects. For uncertain writes, inspect the destination and receipt before any retry.
5. Reconcile the restore against **Tenant restore history** and Activity. Check downloads and exports in Activity. Confirm Azure and Microsoft 365 audit events for successful and failed operations. Compare the actor, tenant, target, timestamp and outcome. Investigate any missing events before sign-off.

## Predict what expires

| Rule | Expected selection |
| --- | --- |
| FLAT | Apply the age window while protecting baseline anchors and dependencies |
| GFS | Preserve calendar representatives for configured daily, weekly, monthly and yearly buckets, plus required anchors |
| ITEM_LEVEL | Preserve snapshot headers and evaluate eligible inventory entries |
| HYBRID | Select snapshots first and evaluate surviving inventories after dependency transfers |
| Archived | SAME follows the normal policy. KEEP_ALL preserves all points. KEEP_LAST may keep multiple rows to preserve actual data and a restorable point. CUSTOM retains the archived window and safety anchors |

Read [item date rules](../docs/item-retention.md) before interpreting counts. Test exact UTC boundaries, unknown dates, held policies, immutability, pending copy work, reader pins and sparse versions. A successful preview can still be superseded by a hold or new dependency.

## Run a preview without enabling deletion

Use [the retention implementation](../shared/retention_cleanup.py) with a dedicated disposable database session. The callback forces preview. The scan commits periodically, so keep unrelated work out of the session.

```python
from shared.retention_cleanup import enforce_retention_for_tenant

async def preview_retention(session, tenant_id):
    candidates = []
    def record(resource_id, policy_id, snapshot_id):
        candidates.append((resource_id, policy_id, snapshot_id))

    counts = await enforce_retention_for_tenant(session, tenant_id, preview=record)
    return candidates, counts
```

- Compare proposed snapshot IDs with expected survivors. Read `would_delete` separately from `would_expire_items`. Item expiry counts exclude entire snapshots selected for deletion.
- Review `held`, `deferred_snapshots`, `deferred_item_resources`, `deferred_catalogue_resources` and `invalid_item_rules`. A deferral needs a later evaluation. Never force it by removing a dependency.
- Use the disposable integration cases below to exercise execution and rollback. Check `RETENTION_SNAPSHOT_DELETED` and `RETENTION_ITEMS_EXPIRED` against committed changes. Verify a surviving point still reads its original bytes and that a deleted entry cannot reappear from an older version. Logical expiry cannot prove physical erasure.

```bash
bash scripts/run-postgres-tests.sh \
  tests/integration/test_{item_retention,retention_policy,retention_audit}_postgres.py
bash scripts/test-workloads.sh files mail audit azure
```

For a mismatch, preserve the evidence, pause the rehearsal and investigate the dependency chain. Keep original points and keys available. See the [capability matrix](dev-capabilities.md) for workload-specific checks.
