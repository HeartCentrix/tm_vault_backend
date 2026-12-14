# Backup completion evidence

[Engineering index](README.md) · [Implementation and operator checks](backup-completion.md)

## Small live check

The worker read a synthetic member through Microsoft Graph. A separate paged listing
returned five IDs across three pages. The test used an isolated PostgreSQL database.
It invoked the real single-resource message handler, provider runner, contact reader
and parent settlement. The harness injected the authenticated client, selected the
test database, and intercepted audit notifications. No contact photos were required.
This check covers contact rows and cursor handling. It does not measure broker
delivery, object transfer, or restore to a mailbox.

| Worker run | Source IDs | Stored in this snapshot | Job, snapshot and work | Elapsed |
| --- | ---: | ---: | --- | ---: |
| Full | 5 | 5 | Completed | 1.15 s |
| Unchanged incremental | 5 | 0 | Completed | 0.84 s |
| Incremental after an addition | 6 | 1 | Completed | 1.08 s |

All three runs retained two contact cursors and cleared pending state. The five
baseline IDs and one new ID matched the independent six-ID listing without duplicates.
The incremental depends on the earlier restore point. Elapsed time starts at message intake. These
are individual observations.

```mermaid
xychart-beta
    title "Contact worker wall time in milliseconds"
    x-axis ["Full", "No changes", "One addition"]
    y-axis "Milliseconds" 0 --> 1400
    bar [1150, 840, 1080]
```

A separate fault harness used the same live reader and a controlled provider callback.
It interrupted a run after committing the first item, expired the test claim, and
replayed all five IDs. A query of the stored keys found five unique records, zero
missing keys, and zero duplicates. This tests restart behavior separately from the
normal worker measurements.

In a separate worker check we injected the Graph reader's repeated-page exception
after a healthy full backup. The incremental closed as partial in 3.00 seconds
with the cursor map unchanged and no pending settlement. The next healthy
incremental completed in 0.80 seconds. The exception was injected locally.
The live service did not generate a cursor loop. The [repeatable worker
test](../tests/integration/test_contact_worker_recovery_postgres.py) substitutes
a synthetic reader and checks that a new item can still be captured after
the failure.

## Database scale check

```mermaid
flowchart LR
    B[One synthetic batch] --> U[6000 user profiles]
    U --> T[Six child resources per profile]
    T --> M[Mail and archive]
    T --> O[Drive and chats]
    T --> C[Calendar and contacts]
    U --> R[42000 expected members]
    T --> R
    R --> W[41999 distinct members and one duplicate]
    W --> F[One missing member detected]
    F --> P[PARTIAL]
```

The [scale test](../tests/integration/test_batch_completion_scale_postgres.py) measured
0.545 seconds for a single batch decision on local PostgreSQL 18. It includes the
read, checks, status update and commit. It excludes inserting the fixture. Running
the decision a second time left the terminal status unchanged. The six child types
exercise scope expansion and duplicate detection. This fixture contains no user
content and says nothing about full-tenant throughput or Graph throttling.

## Failure and recovery checks

| Injected condition | Expected observation | Regression |
| --- | --- | --- |
| Repeated or malformed continuation | Reject before delivering the offending page | [Graph page sink](../tests/shared/test_graph_page_sink.py) |
| Parked reader, slow body, provider wait or swallowed cancellation | Count a real stall, allow recognized waits, fence an abandoned turn | [Watchdog](../tests/integration/test_provider_turn_watchdog_postgres.py) |
| Replayed writes, savepoint rollback, lost renewal or stopped worker | Charge only failed attempts without progress and retain committed items | [Durable progress](../tests/integration/test_provider_durable_progress_postgres.py) |
| Lease expires while waiting for a lock | Reject the stale checkpoint | [Parent locks](../tests/integration/test_provider_parent_lock_recovery.py) |
| Lost publish or coordinator replay | Reuse the partition family and republish only queued work | [Partition recovery](../tests/integration/test_partition_fanout_families_postgres.py) |
| Queue consumer dies during transfer | Unwind the pipeline and prevent a clean finish | [SharePoint pipeline](../tests/workers/test_sharepoint_pipeline_deferral.py) |
| Dispatch scope changes or competing job starts | Keep the original membership and validate snapshot ownership | [Batch gates](../tests/integration/test_batch_finalizer_sla_postgres.py) |
| Duplicate rows, deleted members or active sibling | Preserve live work and report unresolved members | [Parent outcomes](../tests/integration/test_job_status_partial_postgres.py) |
| Archive holds a row during an upgrade | Keep independent renewals working and bound cancellation waits | [Lease isolation](../tests/integration/test_archive_lease_hold_postgres.py) and [cancellation](../tests/integration/test_job_cancel_busy_archive_postgres.py) |

## Reproduction

Use a disposable PostgreSQL database with a role that can create schemas and set
`TMVAULT_TEST_DATABASE_URL` to its asyncpg URL. Run from the repository root with
the project test dependencies installed. This selection uses synthetic records.

```sh
python -m pytest -q -ra \
  tests/shared/test_graph_page_sink.py \
  tests/integration/test_provider_{durable_progress,turn_watchdog}_postgres.py \
  tests/integration/test_batch_{finalizer_sla,completion_scale}_postgres.py \
  tests/integration/test_contact_worker_recovery_postgres.py \
  tests/integration/test_job_status_partial_postgres.py \
  tests/integration/test_partition_fanout_families_postgres.py
```

For a live repeat, restrict the worker to one approved synthetic contact resource.
Read its IDs independently, run a full backup, and check for a terminal job,
snapshot, work receipt and no pending settlement. Repeat from the committed
cursor with no changes, then with one known synthetic addition. Resolve the
latest IDs across the restore chain and compare with a fresh source listing.
Keep credentials and raw contact records outside the repository.

## First backup from the user row

A click on **Protection → Users → Backup now** has no mode selector. The tenant service now requests a full walk when the user and every accessible child have no previous backup. Each batch carries a single request mode. Existing and mixed histories retain the previous behavior so a newly provisioned child cannot force a second full read of the whole account.

```mermaid
flowchart LR
    A[First click on a fresh user] --> B[Discover eligible workloads]
    B --> C[Before, always send fullBackup false]
    B --> D{Any eligible resource with history?}
    D -- No --> E[Request a full walk]
    D -- Yes --> F[Keep ordinary incremental dispatch]
    E --> G[Workers check the captured inventory]
    F --> G
    G --> H[Each handler independently decides whether it has a standalone recovery point]
```

On the isolated Azure dev service, a fresh user triggered two jobs with the full flag off on the original build. A second fresh user triggered two jobs with the flag on after the change. Both used the Chrome UI, one manual policy per user and SeaweedFS. The first-run label in Activity, the dispatch flag and the stored snapshot type have different meanings. No snapshot was relabeled. The tests in `tests/services/test_backup_now_discovery_failure.py` cover all four parent and child history combinations, ineligible children and discovery failure. They passed along with the batch scope and explicit full request tests. The dispatch check alone cannot certify content completeness.
