# Discovery retries and cancellation

[Engineering index](README.md)

The M365, Azure and tier-2 consumers use the same retry path when a delivery raises. Existing discovery routines that record their own failed runs and return normally keep that behavior.

```mermaid
flowchart LR
  subgraph Before
    F[Handler raises] --> R[Return unchanged message]
    R --> F
    X[Cancel via chat export] --> B[Backup can stay cancelling]
  end
  subgraph Implemented
    D[Handler raises] --> N{Valid retry count below five?}
    N -- No --> Q[Reject to configured dead letter queue]
    N -- Yes --> P[Publish persistent retry with count plus one]
    P -- Confirmed --> A[Acknowledge original]
    P -- Unconfirmed --> O[Back off and return original]
    C[Cancel via chat export] --> T{Authorized chat export?}
    T -- No --> H[Reject without changing job]
    T -- Yes --> W[Only transition if still active at write]
  end
```

The retry budget counts successful re-publications. An unavailable broker can delay work. A publish whose confirmation is lost can lead to a duplicate delivery, so inspect the job and run records before replaying a dead letter. No automatic replay, job rewrite or queue configuration change is included.

## Verification and rollout

A controlled queue delivered the same failing message eight times on the old code with its counter at zero. The updated consumers rejected the sixth failing delivery after five retries. Tests also covered malformed counts and a broker timeout. A PostgreSQL race committed Partial between authorization and cancellation and confirmed the worker's terminal state survived. The ordinary cancel path still accepted a running chat export.

Run the discovery worker tests, job service chat export tests and `tests/integration/test_chat_export_cancel_scope_postgres.py`. These use simulated broker delivery and isolated database sessions. No tenant-wide discovery or deletion is required. On rollback, retain original queues, dead letters and job history.
