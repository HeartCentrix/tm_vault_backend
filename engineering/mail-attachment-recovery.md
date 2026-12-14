# Restoring a message and its attachments

[Engineering index](README.md)

## Before and after

```mermaid
flowchart TB
    subgraph Before
        M[One attachment selected] --> A[Assume the message has all its files]
        A --> S[Missing siblings]
        L[Legacy reader] --> X[Unsupported storage client call or missing parent link]
        X --> F[File lost from replay]
    end
    subgraph Implemented
        P[Selected messages] --> I[Check live attachment rows in the source inventory]
        I --> T{Parent identifiers agree?}
        T -- Conflict on selected message --> E[Stop before attaching to the wrong message]
        T -- Yes --> J[Collect missing siblings once]
        J --> R[Read inline data or use the source resource shard]
        R --> V{Readable and consistent with stored receipt?}
        V -- No --> B[Count a failed attachment]
        V -- Yes --> U[Replay the attachment]
        U -- Destination rejects --> B
    end
```

Both direct mail restore paths recognize the parent column, the original metadata field and composite message and attachment IDs. The legacy reader filters the source inventory by tenant and parent in PostgreSQL. The newer reader checks the inventory even when a selection includes one child. This may add a scan on restore. Neither change adds Graph calls to full or incremental backups.

File and nested message attachments use their source tenant and storage. The reader checks length and SHA-256 when a checksum is available. A verified zero-byte file is valid. Older rows without a checksum cannot prove byte identity. Reference attachments use their source URL. An invalid embedded item is a failure. A message already created can remain at the destination with a partial result.

## Verification and recovery

* Two read-only Graph requests for one synthetic draft attachment returned the same 69 bytes. The test stored the file in a disposable SeaweedFS mailbox bucket and its record in PostgreSQL. Before the change the legacy reader reported one failure and delivered no file. Afterward the local destination received one matching file, and the newer reader returned the same bytes. No messages were sent or changed in Microsoft 365.
* Run `tests/integration/test_legacy_mail_restore_overlay_attachments_postgres.py` against disposable PostgreSQL. It exercises attachments from a base snapshot, including a corrupt object. The worker tests in `test_mail_restore_throttle.py`, `test_restore_cross_resource_mail_targets.py` and `test_restore_throttle_passes.py` cover partial selections, mismatched parents, invalid nested content and retries.
* This change does not reconstruct files absent from the backup or certify export formats. For partial results, reconcile the recorded message ID with the destination before retrying. Preserve the source snapshot and objects. A rollback requires draining active restores and reverting the worker change. There is no schema migration.
