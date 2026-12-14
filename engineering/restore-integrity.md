# Restore redelivery and storage routing

[Engineering index](README.md)

## Interrupted restore

```mermaid
flowchart TB
    subgraph Before
        F[Terminal write fails] --> A[Delivery acknowledged]
        A --> R[Job can remain running]
        D[Delivery after successful commit] --> N[Finished work could run again]
    end
    subgraph Implemented
        I[Accept restore delivery] --> E{Finished or cancelling?}
        E -- Yes --> S[Acknowledge without replay]
        E -- No --> W[Start or resume job]
        W --> C{Final status committed?}
        C -- Yes --> S
        C -- No --> Q[Wait 30 seconds and request redelivery]
        Q --> I
    end
```

An unsaved outcome can still wait during a database outage. Redelivery uses the existing resume behavior of each restore engine. Acknowledgment after a terminal commit protects completed jobs. It cannot make every remote create operation atomic with the database transaction.

## Read path

```mermaid
flowchart LR
    O[Snapshot item without resource column] --> X[Previously used default shard]
    O --> P{Original resource in metadata?}
    P -- Yes --> H[Use original resource]
    P -- No --> R[Resolve snapshot resource in tenant]
    R --> H
    H --> B[Open recorded storage backend]
    B --> K[Choose shard by tenant and resource]
    K --> V[Verify contact photo size and SHA-256]
    V --> U[Return verified bytes]
```

The snapshot lookup cache is keyed by tenant and snapshot. A retained source resource takes priority. The worker does not use a different backend when a recorded backend with a resolved resource is unavailable. Inline message bodies need no lookup.

## Checks

* A live synthetic contact had a 158-byte photo. With its source bucket different from the default, the old reader missed it. The corrected reader matched both a new Graph read and the stored digest after a full backup. An unchanged incremental preserved all seven contact identities on that account.
* An injected database commit failure originally acknowledged the message. The patched consumer requested redelivery. Tests cover failure and success commits, finished jobs, missing storage, tenant boundaries and invalid photo bytes.
* Run `tests/workers/test_restore_terminal_persist_requeue.py`, `tests/workers/test_restore_resume.py`, `tests/workers/test_contact_photo_restore.py` and `tests/integration/test_item_shard_routing_postgres.py` with a disposable PostgreSQL database.
* Before rollback, drain or stop accepting restores and reconcile outstanding jobs with their destination receipts. Preserve in-flight deliveries. There is no schema change.
