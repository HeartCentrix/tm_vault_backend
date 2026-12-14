# Backup completion

[Engineering index](README.md) · [Evidence](backup-completion-checks.md)

This describes the implementation in this branch. A terminal job can be incomplete.
Only a successful job with evidence for every requested member qualifies as a clean backup.

## Components and data flow

```mermaid
flowchart LR
    Request[Manual request] --> JS[Job service]
    Timer[Backup scheduler] --> JS
    JS --> PG[(PostgreSQL)]
    JS --> Q[(RabbitMQ)]
    Q --> W[Backup worker]
    W --> R[Provider work runner]
    R --> G[Microsoft Graph]
    R --> SP[SharePoint]
    R --> A[Archive reader]
    R --> PG
    W --> S[Storage router]
    S --> B[(SeaweedFS through S3)]
    W --> C[Copy workflow]
    C --> PG
    C --> S
    Timer --> F[Reconciler and batch finalizer]
    F --> PG
    PG --> D[Snapshot metadata and recovery]
    B --> D
```

The worker can store small payloads such as contacts in PostgreSQL. Content objects use the
configured backend. The diagram shows the SeaweedFS configuration. This change does not
switch backends or provision storage.

## Incident paths

```mermaid
flowchart TB
  subgraph Prior[Before]
    A[Reader stops advancing] --> B[Lease keeps renewing] --> A
    C[Same resource appears twice] --> D[Row total matches target]
    D --> E[Missing sibling can go unreported]
    F[Batch reaches age cutoff] --> H[Healthy work can be marked incomplete]
  end
  subgraph Current[Implemented]
    I[Check page before saving] --> J{Valid and advancing?}
    J -->|No| K[Stop walk and keep earlier evidence]
    J -->|Yes| L[Persist items and checkpoint]
    K --> M[Count failures and fence old owner]
    M --> N{Budget remains?}
    N -->|Yes| O[Retry under new generation]
    N -->|No| P[Record incomplete outcome]
    Q[Check each dispatched member] --> R{Work still active?}
    R -->|Yes| T[Revisit without expiring it]
    R -->|No| U[Verify batch ownership and coverage]
    U -->|Missing member| P
    U -->|Covered| V[Complete]
  end
```

A repeated continuation fails the page walk before delivery to a page consumer. Retrying
a failed HTTP request is allowed. The worker counts committed item inserts and changed
checkpoints as durable progress. A rollback, a released savepoint followed by rollback,
or an insert that conflicts with the same item cannot clear a failure history.

## Interrupt and resume

```mermaid
sequenceDiagram
    participant W as Worker A
    participant P as PostgreSQL
    participant G as Graph
    participant R as Worker B
    W->>P: Claim job and snapshot generation
    W->>G: Start full walk or use saved delta
    G-->>W: Records and continuation
    W->>P: Commit item receipts
    Note over W,P: Interruption before the next checkpoint
    R->>P: Claim eligible work after release or expiry
    P-->>R: New generation and durable cursor
    W-->>P: Late update under old generation
    P-->>W: Reject stale owner
    R->>G: Read again from saved position
    R->>P: Ignore duplicate keys and commit new items
    R->>P: Settle work and then the parent
    Note over R,P: Verify no outstanding copy or partition before completion
```

## Provider lifecycle

```mermaid
stateDiagram-v2
    [*] --> Waiting
    Waiting --> Running: eligible claim
    Running --> Waiting: throttle or orderly shutdown
    Running --> Waiting: counted failure with budget left
    Running --> Reclaimable: lease expires
    Reclaimable --> Running: replacement owns next generation
    Running --> Draining: finish active transfers
    Draining --> Waiting: durable deferral
    Running --> Settling: completed leaf
    Waiting --> Exhausted: retry budget spent
    Running --> Exhausted: deadline exhausted
    Exhausted --> Partial: effective items remain
    Exhausted --> Failed: no effective items
    Partial --> Settling
    Failed --> Settling
    Settling --> Settling: parent still has work
    Settling --> [*]: parent settlement acknowledged
```

The diagram groups database states into lifecycle stages. A failed provider receipt can
leave a **partial** snapshot with recoverable items. A failed partition is reported to
its parent. Cancellation and ordinary worker shutdown follow different paths.

## Operator checks

1. Locate the batch, job, snapshot and provider work IDs. Compare the current owner,
   generation, lease expiry, next eligible time, last reason and committed item count.
   Keep payloads, access tokens and Graph continuation URLs out of support logs.
2. Check for a provider cooldown, admission wait, active body transfer or a bounded long
   database statement. A quiet item counter alone does not establish a stall.
3. If the lease expires, look for a higher generation and reuse of the existing snapshot.
   For an interrupted partition fan-out, only queued shards should be published again.
   Check that the broker, database and worker supervisors are healthy before intervening.
4. If the leaf has settled, inspect the remaining discovery, partition, copy and parent
   settlement records. Match a dispatched snapshot to its owning batch. Historical batches
   without dispatch evidence use the older scope-based fallback.
5. For a partial or failed result, retain the previous restore point and the failure
   reason. Correct the dependency and retry the affected resource. Verify the resulting
   IDs, content and cursor before closing the incident. Never manually advance a delta
   token, clear a lease or flip a job to completed as a recovery shortcut.

| Default | Meaning |
| --- | --- |
| 30 s renewal interval, 60 s renewal budget, 120 s lease | Control capacity and renewal share the budget. A lost owner cannot settle a replacement's claim. |
| 30 min stall window, 3 strikes | The watchdog excludes recognized waits. Longer explicit statement or handler limits can apply. |
| 10 failed turns and 2 hours without progress | Both thresholds apply to repeated errors. A real checkpoint or committed item resets the history. |
| 7 days for a planning unit | Renewals check the stored deadline even when responses keep arriving. Extending work can move the deadline within the configured total cap. |
| 24 hours for stale batches | Strict reconciliation runs first. Expiration is for inactive, unresolved batches. |
| 5 min scheduler sweep | Each page visits up to 500 batches. The next tick resumes beyond that page. |

These are policy defaults, not completion-time guarantees. Poll intervals, lease
expiry, database availability and valid provider waits affect elapsed time. A process
that cannot run its event loop needs a healthy supervisor and another worker.

## Release and rollback

The implementation uses the existing schema. Validate the current migration chain,
then roll the job service, backup workers and scheduler as one compatible release
during an approved window. Drain old workers through normal shutdown. Keep a worker
available to reclaim interrupted work. Verify a small full backup, a changed
incremental and readback before expanding the workload. Stop expansion on a missing
member, a stale owner write or a false clean outcome.

For rollback, pause new dispatch, retain database records and stored content, and
drain or fence active workers before restoring the previous application build.
Inspect partial snapshots and queued work before resuming dispatch. Reverting code
also restores the earlier stall behavior. No schema downgrade is part of this change.

[Runner](../shared/provider_runtime.py) · [Durable work](../shared/provider_work.py) ·
[Batch gates](../shared/batch_rollup.py) · [Scheduler](../services/backup-scheduler/main.py) ·
[Graph reader](../shared/graph_client.py) · [Worker](../workers/backup-worker/main.py)
