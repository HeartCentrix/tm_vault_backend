# Discovery retries and cancellation

[Engineering index](README.md)

The M365, Azure and tier-2 consumers use the same retry path when a delivery raises. Existing discovery routines that record their own failed runs and return normally keep that behavior.

```mermaid
flowchart LR
  subgraph Before
    F[Handler raises] --> R[Return unchanged message]
    R --> F
    X[Cancel via chat export] --> B[Backup can stay cancelling]
    Y[Delete using stale export check] --> Z[Wrong job can be cancelled]
  end
  subgraph Implemented
    D[Handler raises] --> N{Valid retry count below five?}
    N -- No --> Q[Reject to configured dead letter queue]
    N -- Yes --> P[Publish persistent retry with count plus one]
    P -- Confirmed --> A[Acknowledge original]
    P -- Unconfirmed --> O[Back off and return original]
    C[Cancel or delete via chat export] --> T{Authorized chat export?}
    T -- No --> H[Reject without changing job]
    T -- Yes --> K{Same tenant, export type and kind at write?}
    K -- No --> H
    K -- Yes --> W[Cancel only active exports or mark the authorized export for deletion]
  end
```

The retry budget counts successful re-publications. An unavailable broker can delay work. A publish whose confirmation is lost can lead to a duplicate delivery, so inspect the job and run records before replaying a dead letter. No automatic replay, job rewrite or queue configuration change is included.

## Verification and rollout

A controlled queue delivered the same failing message eight times on the old code with its counter at zero. The updated consumers rejected the sixth failing delivery after five retries. Tests also covered malformed counts and a broker timeout. A PostgreSQL race committed Partial between authorization and cancellation and confirmed the worker's terminal state survived. The ordinary cancel path still accepted a running chat export.

A second transaction changed the job type, export kind or tenant after the first read. Both endpoints now return HTTP 409 without changing the replacement job. Before the extra write guard the delete path could mark the replacement cancelled. The check uses disposable PostgreSQL rows and makes no external changes.

Run the discovery worker tests, job service chat export tests and `tests/integration/test_chat_export_cancel_scope_postgres.py`. These use simulated broker delivery and isolated database sessions. No tenant-wide discovery or deletion is required. On rollback, retain original queues, dead letters and job history.

## Teams discovery before a user backup

A Teams access probe must stop after its first successful page. The generic Graph reader followed every continuation even with a page size of 50. A large user could reach the discovery deadline before any backup job started. Discovery now closes the page iterator after one page. A continuation means the count is unknown. The backup worker still enumerates all chats and verifies the messages.

```mermaid
flowchart TB
    subgraph Before
      A[User backup requested] --> B[Read every chat page during discovery]
      B --> C{Finished within discovery deadline?}
      C -- Yes --> D[Worker reads every page again]
      C -- No --> E[Discovery pending]
    end
    subgraph Implemented
      F[User backup requested] --> G[Check access on the first page]
      G -- Success --> H[Worker enumerates all chats]
      G -- Error --> I[Existing error and retry handling]
      H --> J[Verify and persist per-chat inventories]
    end
```

### Dev verification on 14 December 2026

The same licensed account had 5,190 chats. Discovery on the original build fetched 104 distinct pages. The updated probe fetched one page of 50 IDs in 0.964 seconds and left the total unknown. Another licensed account with 5,181 chats reached job creation in 2.48 seconds after the change. The first account took 88.67 seconds before the change. Account differences preclude estimating a speedup from those two job timings.

The HTTP transport regression in `tests/shared/test_tier2_chat_single_call.py` failed on both original reader paths. The updated tests cover both paths and verify the backup reader still follows the next page. Run `python -m pytest tests/shared/test_tier2*.py tests/shared/test_archive_discovery.py tests/shared/test_chats_probe_top50_and_400.py tests/services/test_backup_now_discovery_failure.py`. All 66 checks passed on this branch. This measures discovery separately from message capture and end-to-end completion.

### Integration with first-run full requests

With the first-run request change from PR #115, two additional browser launches for mail and recoverable items reached job creation in 2.35 and 2.33 seconds. Both jobs carried the full request flag. These timings exclude capture and cannot predict Teams completion. The combined discovery and first-run test command above passed all 70 checks after integrating that change.

Use the completed chat inventory count and recent commit times to check progress. A fixed percentage in Activity can reflect one unfinished workload. Repeatedly launching another backup for the same user can obscure the original job.
