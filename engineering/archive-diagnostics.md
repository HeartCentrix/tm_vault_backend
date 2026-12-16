# Diagnosing an Online Archive stall or incomplete folder

[Engineering index](README.md) · [Reconciliation](archive-folder-reconciliation.md) · [Backup recovery](backup-recovery-1216.md)

These events come from the durable archive worker. Find the snapshot UUID in Activity
and collect the matching lines from **all** worker replicas for that backup. Preserve
the previous container's logs after a restart. Keep the original logs in authorized
storage. Folder names can identify people. The historical diagnostic ZIP contains
filtered summaries and cannot reconstruct these events for old runs.

```sh
rg 'archive_(folder_gap|membership_gap|folder_diagnostics|sql)' worker*.log | rg -F "$SNAPSHOT_ID"
```

## Folder evidence

```mermaid
flowchart TD
    subgraph Before["Earlier behavior"]
        P[Unresolved folder] --> F{Publication reached?}
        F -->|Yes| R[Activity shows up to 100 comparisons]
        F -->|No| X[Final comparison unavailable]
    end
    subgraph Now["Implemented worker events"]
        A[Record folder attributes during discovery] --> B[Log a short listing or a failed read]
        B --> C[Existing bounded repair and delta checks]
        C --> D{Gaps remain?}
        D -->|Yes| E[Stream failed scopes to worker logs before the cap]
        D -->|No| Y[No diagnostic read]
        E --> H[Evaluate original failure and publication gates]
        Y --> H
        H --> I[Include folder properties in the Activity comparisons]
    end
```

Read `archive_folder_gap` as one JSON object per observation. Group on
`snapshot_id`, `generation` and `scope`. A single folder can have separate
`items` and `children` scopes. Match the first 16 scope characters to Activity's
`archiveGaps.folder_checks[].scope`. Two imported folders can share a path.

| Fields | How to use them |
| --- | --- |
| `stage` | `listing_shortfall` is an initial observation at INFO. An `enumeration` warning can still recover. Use `post_repair` warnings for the remaining gaps at the census. |
| `path`, `parent_scope`, `folder_id_hash`, `parent_id_hash`, `mailbox_route_hash`, `response_route_hash` | Distinguish duplicate paths and changed routes. Display paths are bounded to 384 characters. The worker does not emit raw mailbox URLs, page cursors or folder IDs in these fields. |
| `folder_type`, `odata_type`, `well_known_name`, `hidden`, `child_count`, `item_count` | Compare Graph folder class, visibility and declared totals. Earlier captures or omitted properties can leave these unknown. |
| `original_count`, `original_observed`, `refreshed_count`, `declared`, `observed`, `final_count`, `terminal` | Separate inconsistent metadata from a stable count shortfall. Counts alone cannot name a missing item. |
| `gap`, `phase`, `pages`, `attempts`, `restarts`, `http_status`, `code`, `request_id` | Locate a failed read. Use the provider request ID and timestamp for escalation. |
| `metadata_phase`, `metadata_status`, `metadata_code`, `metadata_request_id`, `delta_attempts`, `delta_outcome`, `delta_status`, `delta_reason` | Check whether the count refresh or alternate feed failed and why. |

The additional read runs only after a census with gaps. It streams 128 rows at a time
with a five-second budget. An `archive_folder_diagnostics_incomplete` warning means
some evidence could be missing. `archive_membership_gap` counts missing work for
which no individual scope was available. Diagnostics do not change the backup result.

## SQL evidence

```mermaid
sequenceDiagram
    participant W as Archive worker
    participant DB as PostgreSQL
    participant L as Worker logs
    W->>DB: Execute existing statement
    alt Still running at warning threshold
        W->>L: SQL template, operation, phase and elapsed time
        opt Known backend PID and sample slot free
            W->>DB: One bounded read of wait event and blocking PIDs
            DB-->>L: Sample if available
        end
        W->>L: Completion or failure including SQLSTATE
    else Earlier database error
        W->>L: SQL template and failure including SQLSTATE
    else Normal fast completion
        W->>W: Cancel timer without emitting SQL
    end
```

Match `archive_sql_template`, `archive_sql` and `archive_sql_wait` by snapshot and
`operation`. Compare `sql_id` across retries. Reassemble `part` in ascending order.
The template uses placeholders, strips quoted values, excludes unsafe driver text
and is capped at 32,000 characters. A template may be unavailable. Bind parameters
and exception messages are excluded. A statement timeout before the warning
threshold still produces an error event.

A `Lock` wait with a blocking PID identifies a database conflict at sample time.
SQLSTATE `57014` identifies cancellation and alone cannot distinguish a timeout
from another cancellation. A missing sample cannot rule out a lock or prove a bad
plan. Pool checkout, network requests and object storage are outside cursor timings.
The optional sample uses one additional connection for up to one second, at most one
sample in flight per worker process, only for timed statements with a known backend
PID. Insufficient access or pool capacity can prevent it. See PostgreSQL's
[activity reporting](https://www.postgresql.org/docs/current/monitoring-stats.html)
and [blocking process lookup](https://www.postgresql.org/docs/current/functions-info.html).

`ARCHIVE_SQL_WARN_S` defaults to 30 seconds. Set it to zero to disable the SQL
diagnostic hooks. The independent `ARCHIVE_STATEMENT_TIMEOUT_S` still defaults to
1,800 seconds for bounded archive transactions. No schema changes are required.

## Slow location checks on a fresh archive census

Before classification, the worker compares the prior restore point against the
current census. It samples up to 60 missing IDs across folders so Microsoft can
redirect an export to another archive location. In the dev reproduction,
PostgreSQL estimated one row for the new capture generation. Its nested loop
discarded 876,946,260 row pairs for 41,880 items.

```mermaid
flowchart LR
    A[New archive census] --> B{Location check}
    B -->|Before| C[Repeated scans of the new generation]
    B -->|Now| D[Bounded transaction discourages nested loops]
    C --> E[Rank missing IDs across folders]
    D --> E
    E --> F[Check up to 3 batches of 20 IDs]
    F --> G[Repair folders and verify coverage]
    D -->|Timeout| H[Report failure and keep prior checkpoint]
```

Only the location query uses this new transaction-local setting. PostgreSQL
chooses the alternative plan. The SQL, sampling order and coverage rules are
unchanged. A timeout now uses `ARCHIVE_STATEMENT_TIMEOUT_S` and logs
`phase=missing_samples`. The sample cannot certify that a missing item was deleted.

| PostgreSQL 18 comparison | Before | After | Verified output |
| --- | ---: | ---: | --- |
| Same 41,880 observations in a fresh generation | 52.809 s | 0.122 s | Both returned zero missing IDs |
| Same generation size with 80 IDs omitted from the local test copy | 55.020 s | 0.092 s | Identical 60 IDs in order across 25 folders |
| Live Graph, no changes, worker time | 68.29 s | 24.34 s | 41,880 items, zero new bytes |
| Live Graph, one new item per run, worker time | 70.58 s | 22.93 s | One new ID each time, no losses |

The SQL comparisons ran in rolled-back transactions. The live rows are separate
incrementals on one synthetic dev archive, using an isolated PostgreSQL instance
and SeaweedFS. Worker times exclude independent readback. The unchanged
probe fell from 47.699 s to 0.937 s. Graph latency and database load varied.
This demonstrates one cause of slow progress in dev. It cannot identify a
historical customer query without corresponding evidence.

## Verification boundaries

* PostgreSQL 18 reproduced a real row lock. The worker reported the statement,
  waiting and blocking backend PIDs, a transaction ID lock and SQLSTATE 57014.
  A separate sleeping statement completed and showed a different wait event.
* A synthetic 42-folder run produced 29 short counts and 13 unavailable metadata
  counts. A separate run used identical folder names to verify scope correlation.
* Two dev profiles supplied real folder metadata. An injected one-item deficit
  tested the diagnostic fields. A separate scoped full backup, unchanged
  incremental and resumed receipt verified a 3,988-byte archive export in SeaweedFS.
* Neither the historical slow statement nor the exact customer folder identities
  can be inferred from these checks. New evidence requires an updated worker.
