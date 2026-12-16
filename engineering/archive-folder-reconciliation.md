# Archive folders that repeatedly finish partial

This change applies to full and incremental backups using the durable archive worker.
It adds a recovery attempt for a known short listing or two HTTP 404s on the same collection.
The existing direct read, repair and publication checks still run. There is no schema migration.

## What the incident establishes

The December 15 report describes 29 short counts and 13 unavailable counts on one
archive, and a shared calendar shortfall plus 404s below two imported trees on another.
The first diagnostic collection timed out. The follow-up deferred the relevant queries
under database pressure. Neither collection links the individual folder identities
to the count comparisons. The earlier 100-scope repair limit by itself does not
explain 42 gaps. A past partial snapshot remains partial.

## Before and after

```mermaid
flowchart TD
    L[Normal listing and bounded reread] --> G{Gap remains?}
    G -->|No| S[Existing classification and export]
    G -->|Before| P[Keep gap and report partial]
    G -->|Now| E{Known count and eligible scope?}
    E -->|No| P
    E -->|Yes| F[Fresh item or child folder delta]
    F --> V{Correct route, terminal token, prior identities and exact count?}
    V -->|No| P
    V -->|Yes| C[Commit only missing descriptors under the owner lease]
    C -->|New children| W[Walk children with ordinary repair]
    C -->|New items| S
    W --> S
    S --> R{Complete census and all storage receipts verified?}
    R -->|No| P
    R -->|Yes| A[Publish complete snapshot]
```

```mermaid
sequenceDiagram
    participant W as Archive worker
    participant DB as PostgreSQL
    participant G as Microsoft Graph
    participant S as Object storage
    W->>DB: Reserve attempt and stream observations from both reads
    DB-->>W: Fingerprints for the same mailbox, scope and capture
    W->>G: Start fresh delta without an old token
    loop Until terminal page or bounded failure
        G-->>W: Entries and continuation
        W->>W: Check route, parent, identity, version and count
    end
    alt Missing or conflicting evidence
        W->>DB: Keep original gap and record outcome
    else Complete alternate listing
        W->>DB: Recheck owner and generation, atomically add missing work
        W->>G: Walk newly discovered folders and export changed items
        W->>S: Write content through the existing backup pipeline
        W->>DB: Check effective inventory and durable receipts
    end
```

[Folder delta](https://learn.microsoft.com/en-us/graph/api/mailboxfolder-delta?view=graph-rest-1.0)
and [item delta](https://learn.microsoft.com/en-us/graph/api/mailboxitem-delta?view=graph-rest-1.0)
use the worker's configured Graph version. The probe never advances a normal sync token.
A dev folder returned 67 entries including descendants, of which 10 were direct children.
Another dev folder returned an empty item delta despite an ordinary listing and export
of one message. Either feed can be insufficient alone.

## Safety and bounded work

- Only a positive, recorded count can qualify. A denied listing, unstable count, unknown route,
  changed version, tombstone, missing terminal link or conflicting observation keeps the gap.
- Read one eligible scope at a time in key order. A fresh probe gets one retry after
  interruption. Provider cooldowns and lease fences remain in force. No Graph request holds a
  database transaction. Newly found children get a normal walk and bounded repair.
- Each probe can compare up to 1,000,000 identities and 8,192 pages. It stages at most
  10,000 additions and 16 MiB of serialized descriptors. An oversized gap stays unresolved.
  Large folders may require many additional Graph calls, even for a single missing item.
- Release by updating the backup worker and its shared code together. To roll back, drain
  the updated workers and restore the previous build. Keep the persisted work and snapshots.
  The old worker can read the same tables. It does not perform the extra probe.

## How to verify a normal customer run

1. Check the new snapshot status for each archive, its coverage and its item receipts.
   A repeated item total or a previous recovery point cannot prove the new run complete.
2. For a partial result, the authenticated Activity endpoint
   `GET /api/v1/activity/batches/{batch_id}/children` returns
   `archiveGaps.folder_checks` on the archive resource. Each check includes its path
   (up to 384 characters), route-qualified scope fingerprint, phase, available counts,
   HTTP and metadata status, and the alternate read outcome. Compare the scope fingerprints
   when paths repeat. Up to 100 records are shown. Check `folder_checks_truncated`.
3. The snapshot's `delta_tokens_json.scopes_delta_verified` counts reconciled scopes.
   Confirm the current snapshot completed, then independently compare a restored sample
   where source access is available. The recovery logic sends no diagnostic files externally.

## Verification record

| Exercise | Result |
| --- | --- |
| Synthetic distribution of 42 count gaps, one calendar gap and two illustrative imported-folder 404s | Base `a9d89983` left 45 unresolved. The changed worker produced 90 synthetic item receipts and zero unresolved scopes when the alternate evidence was complete. |
| Persistent partial through worker finalization and the Activity service | All 42 comparisons returned with distinct fingerprints for identical names. |
| Large synthetic folder, PostgreSQL 18, one item omitted twice | For 521,582 identities, the alternate check took 4.33, 4.13 and 3.96 seconds across three runs using simulated Graph pages. The most recent whole test took 150.78 seconds. Content still required separate receipts. |
| Two scoped dev archives, one item removed from each ordinary response twice, metadata also withheld on one | Full and unchanged incremental runs recovered the gap. Readback of 1 and 19 objects matched separate Graph exports byte for byte. Incrementals reused verified content with zero new bytes. |
| Repeated version conflict | With versions A, B, B of one item on one page, the last observation used to clear a source conflict. The worker now keeps the conflict and publishes a partial snapshot with only the independently valid item. |
| Additional live checks | One unaffected folder, two root listings and three child listings. Direct child sets matched at 5, 10 and 10. A real incomplete alternate feed was rejected. |

## Live recovery across three snapshots

The scoped test used two actual dev messages. A test adapter withheld one from the first
snapshot's ordinary reads. The live delta feed independently omitted the same message.
The adapter passed through the unmodified responses on the next two incrementals.

| Run | Published state | New bytes | Independent Graph exports matched on readback |
| --- | --- | ---: | ---: |
| Full with the injected omission | Partial | 125,390 | 1 of 2 |
| Incremental with ordinary responses restored | Completed | 3,988 | 2 of 2 |
| Unchanged incremental | Completed | 0 | 2 of 2 |

The Activity handler returned one failed check with declared count 1, observed count 0
and outcome reason `incomplete_delta`. The next run recovered the missing message.
The original partial snapshot retained its history.

The archive, restore, worker and Activity suites passed 413 tests on PostgreSQL 18.
Nine live checks used synthetic Microsoft 365 accounts, isolated PostgreSQL and local SeaweedFS.
These checks cannot identify the historical missing folders or establish a customer outcome.

Run the regression tests with the repository's disposable PostgreSQL fixture.
Set `ARCHIVE_REPAIR_TEST_ROWS=521582` to repeat the larger one-hole test.

```sh
python -m pytest -q tests/integration/test_archive_folder_delta_postgres.py
```
