# When the backup is stored but the job stays open

[December 15 report, sections 2–8](backup-recovery-1216.md) · [Operator checks](backup-completion.md#operator-checks)

On `b6ff1cbb`, a temporary failure at the last job update was recoverable. When we made
that call time out on every turn, the capture ran once, the child finished and the job was
still `RUNNING` after 11 timeouts. The receipt remained pending. A separate database copy
could also keep retrying its continuation. The original regression checked only a timeout
followed by a working callback. This reproduces a backend failure mode. It cannot establish
which customer runs encountered it.

## Execution paths

```mermaid
flowchart TB
  subgraph Before["Previous release"]
    A["Durable child"] --> B["Write final job status"]
    B -->|Persistent timeout| C["Pending receipt"]
    C --> B
  end
  subgraph After["Implemented in this follow-up"]
    D["Provider receipt or ready copy"] --> E["Lock eligible row and record attempt"]
    E -->|Attempts 1 to 5| F["Run existing finalizer with deadline"]
    F -->|Success| G["Confirm durable outcome and release receipt"]
    F -->|Crash or timeout| H["Defer until retry or lease expiry"]
    H --> E
    E -->|Next eligible claim| I["Lock job, snapshot, partition and receipt"]
    I -->|Replaced owner| J["Reject stale write"]
    I -->|Active work or intake grace| K["Keep evidence and wait for real work"]
    I -->|Ready| L["Verify publication and aggregate committed outcomes"]
    L --> M["Completed, partial or failed"]
    M --> G
  end
```

1. The worker saves a counter under `continuation._settlement_attempts` before calling the
   finalizer. Worker loss counts. Copy resume and parent settlement have separate phases.
   Ordinary provider turns and Graph retries have their own budgets. A waiting shard keeps
   its real finalization budget.
2. A provider has a 120-second claim, a 60-second callback limit and 30 seconds between
   unfinished attempts on normal release. Release skips a locked receipt. Its lease then
   expires. A copy has a 90-second reservation and normally an 80-second callback limit.
   Archive resume allows at least the configured statement timeout plus 60 seconds.
   The owner controls the deadline, propagates shutdown and bounds cancellation cleanup.
3. Recovery uses PostgreSQL alone. It checks tenant, job, resource, snapshot, partition,
   owner, lease and generation under lock. It respects unfinished work, cancellation, and
   the 10-minute bulk intake grace. The fallback sets a two-second lock timeout and a
   30-second per-statement timeout. It reads snapshot counters and work states. It never
   repeats a capture, scans all item bodies, moves a delta token or rewrites saved content.
4. Published snapshots keep their results. Gaps, failed required copies and missing bulk
   members prevent a clean result. An unpublished point with exhausted retries and no
   remaining owner or active work fails visibly. A superseded continuation cannot publish
   for its replacement. Copy inputs stay pinned through the durable decision.
5. A settled job can still have outstanding cleanup receipts. Inspect both job and receipt.
   A persistent database outage, an unavailable lock, a live dependency or a failed
   ownership check can delay recovery. Five attempts is a bound on the ordinary callback
   in an eligible phase. It gives no fixed wall-clock deadline for the entire backup.

```mermaid
sequenceDiagram
  participant R as Worker
  participant DB as PostgreSQL
  participant C as Finalizer
  R->>DB: Reserve the current generation and record attempt
  DB-->>R: Commit reservation
  alt Ordinary attempt
    R->>C: Resume or settle
    C-->>R: Timeout after child commit
    R->>DB: Defer or let the lease expire
  else Retry budget spent
    R->>DB: Lock and recheck current ownership and active work
    alt Safe to finish
      R->>DB: Commit honest job outcome and release receipt atomically
    else Work still active or owner changed
      R->>DB: Preserve the current owner's work
    end
  end
```

## Verification

| Check | Result |
| --- | --- |
| Persistent callback error | One capture. Previous build still pending after 11 timeouts. Updated worker used five failing attempts and recovered on the next eligible claim. |
| Worker loss, cancellation and contention | Replaced runners, child cancellation, delayed cancellation, a locked release row, simultaneous claims and superseded generations are covered. The same worker ID cannot finish a newer copy attempt with an old claim. A locked job caused a bounded rollback. When eight workers retried after release, exactly one recovered the job without another callback. |
| Correctness | Failed copy, unfinished shard, active bulk member, explicit cancellation, partial source, missing publication and retained inventory are separate cases. |
| Real Graph archive, isolated PostgreSQL and SeaweedFS | One seeded folder, one 3,988-byte item. A full backup and unchanged incremental each closed after five injected job write timeouts. Both readbacks matched an independent export. The repeat reused the first point with zero new payload bytes. |
| Teams evidence | A 379,768-byte file matched by direct ID and share link, then by the live site and library path after an injected share 404. A replay of five live hosted images reported partial on injected errors and completed on retry. |

The tests advance retry times in the isolated database. They do not measure a tenant-wide
completion time or exercise the customer's permissions. These checks make no speed claim.

Run the database regressions with the repository test environment and a disposable
PostgreSQL instance. Keep the test database isolated from tenant and development records.

```sh
python -m pytest -q tests/integration/test_backup_settlement_limits_postgres.py \
  tests/integration/test_provider_settlement_postgres.py \
  tests/integration/test_copy_parent_settlement_postgres.py \
  tests/integration/test_copy_runtime_postgres.py tests/shared/test_workflow_diagnostics.py
```

## Rollout and diagnosis

Drain old workers gracefully before updating all workers together. There is no schema
migration. Existing pending rows begin counting on their next claim. Retain the receipts,
checkpoints and objects on rollback. Reverting removes the bounded recovery behavior.

For `provider_settlement_deferred`, `provider_settlement_failed` or `copy_resume_failed`,
compare the owner, generation, expiry, attempt phase and active siblings across samples.
Check `backup_settlement_recovered` against the committed job status, snapshot counts and
pending flag. Investigate `backup_settlement_cancel_ignored` and persistent lock waits.
Never clear a receipt or force success to hide a stall.

For Teams, distinguish a local `untrustedTarget` with no HTTP response from a Graph
access denial, a lock, a missing path or throttling. Match the item, route and response
before attributing a cause. A file that still cannot be fetched must remain visible as a
gap. See [Graph errors](https://learn.microsoft.com/en-us/graph/errors) and
[authorization diagnostics](https://learn.microsoft.com/en-us/graph/resolve-auth-errors).
