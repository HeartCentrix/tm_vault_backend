# Item retention

The tenant retention pass in `shared/retention_cleanup.py` handles two policies with an item cutoff. Both require a positive whole number of days up to 36,500. An invalid stored rule defers pruning under that rule.

| Policy | Snapshot selection | Item selection |
| --- | --- | --- |
| ITEM_LEVEL | Preserve snapshot headers | Evaluate eligible inventories |
| HYBRID | Apply the flat retention window and preserve baseline anchors and dependencies | Evaluate surviving inventories after any transfers |

An explicit archived-resource rule takes precedence. Legal hold and locked immutability protect both passes. A busy inventory, an incomplete worker operation, or a pending copy can delay expiry. Teams chat retention preserves the original immutable inventory and publishes the retained subset with partial coverage. A future capture must verify the source again before claiming full coverage. An active reader pin or an inconsistent inventory defers pruning and increments `deferred_catalogue_resources`.

## Choosing a date

- `SNAPSHOT` uses snapshot start time, falling back to creation time. A recent pointer pins its source. An unchanged file required by a recent incremental remains available.
- `ITEM_DATE` uses an explicit source timestamp, such as received time in mail or source modification time for files. Missing, invalid and timezone-free source timestamps are retained. Attachments follow the parent message. Unmatched child rows are retained.
- The cutoff compares UTC timestamps strictly. A timestamp exactly at the cutoff survives. Sparse versions leave a redacted deletion marker so a later read cannot return an older version in their place.

## Checking a policy

Use the normal retention sweep with deletion disabled to see `would_delete` and `would_expire_items`. With a dedicated session, passing a `preview(resource_id, policy_id, snapshot_id)` callback to `enforce_retention_for_tenant` forces preview even when the deployment enables pruning. The callback receives proposed snapshot deletions. Logs give the item count per affected inventory. A later sweep rechecks eligibility.

Execution records `RETENTION_SNAPSHOT_DELETED` and `RETENTION_ITEMS_EXPIRED` in the database transaction that changes the inventory. The item count includes expired child rows and redacted versions. It excludes whole snapshots selected for removal. Referenced objects may be shared across restore points. This pass does not erase storage objects or certify physical erasure.

Use PostgreSQL 16 for the integration tests in `tests/integration/test_item_retention_postgres.py`. These cover mixed ages, inherited attachments, sparse increments, pointer promotion, dry runs, held resources and transaction rollback.
