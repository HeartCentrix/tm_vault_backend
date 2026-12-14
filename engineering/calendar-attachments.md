# Calendar file capture and recovery

[Engineering index](README.md) · [Worker lifecycle and operator checks](backup-completion.md)

## Why an apparently successful event could lack its files

In a synthetic mailbox, a full backup captured all eight event IDs and revisions.
Graph returned six files from the individual event collections. Four were inline.
Only two events had a positive attachment flag. The earlier calendar worker
stored zero file records and returned success. Reusing the event revision
could preserve this omission across incremental backups.

```mermaid
flowchart TB
    subgraph Before
        E[Calendar event] --> M[Store event metadata]
        M --> K[Reuse unchanged revision]
        K --> X[Files can remain missing]
    end
    subgraph Implemented
        V[Calendar view and event inventory] --> C{Previously checked revision?}
        C -->|Yes on incremental| R[Reuse existing event]
        C -->|No| I{Explicit empty index without contrary evidence?}
        I -->|Yes| S[Record checked event]
        I -->|No| F[Read attachment collection and check IDs]
        F --> B[Read bytes and compute SHA-256]
        B --> W[(SeaweedFS via S3)]
        W --> P[(PostgreSQL file receipts)]
        P --> S
        S --> D[Stage cursor for normal successful settlement]
        F -->|Gap| H[Hold cursor and report incomplete work]
        W -->|Write failed| H
        P -->|Conflicting replay| H
    end
```

## What changed

- The [worker](../workers/backup-worker/main.py) checks event revisions outside the
  view window, including masters. A full request ignores the preceding cursor.
  Secondary calendars refresh each run by default. A positive
  `CALENDAR_SUBCALENDAR_REFRESH_HOURS` intentionally defers those views.
- An unchanged key from an older build without evidence of an attachment
  check cannot certify a single event, exception or master. Ordinary occurrences
  use their master's files. A new successful point records evidence in metadata.
  This leaves existing restore points unchanged.
- The [attachment checks](../shared/calendar_attachments.py) accept an explicit
  empty attachment index only if the event has no contradictory evidence.
  A missing index leads to a direct collection read. A missing flag alone
  never proves an empty collection. The worker checks multiple pages, rejects
  missing or duplicated IDs and validates the index against the direct list.
- The [Graph reader](../shared/graph_client.py) can retry a refused parent
  through the named calendar. It stops a continuation that changes the parent.
  A failed page cannot become a successful empty walk. When the reported file
  size differs from decoded content, the worker compares the binary response
  with the decoded bytes. It keeps the measured length and content digest.
- The [restore worker](../workers/restore-worker/main.py) checks the selected event's
  attachment IDs and loads each file from its original storage backend and shard.
  It checks the digest where available, retains inline content IDs and counts
  missing files or refused uploads as failures. Resume compares name, bytes,
  inline identity and multiplicity before attaching a file again.

```mermaid
sequenceDiagram
    participant G as Microsoft Graph
    participant W as Backup worker
    participant S as SeaweedFS
    participant D as PostgreSQL
    participant R as Restore worker
    W->>G: Read delta and check inventory revisions
    G-->>W: Events and attachment evidence
    W->>G: List and read required files
    W->>S: Store file bytes
    alt File capture or receipt fails
        W->>D: Record incomplete snapshot and retain prior cursor
        W->>G: Retry unverified events on next run
    else Verified
        W->>D: Store file receipts and checked event
        W->>D: Promote staged cursor only after success
    end
    R->>D: Resolve event and file IDs at selected point
    R->>S: Read file from source shard and verify checksum
    R->>G: Create event and replay missing files
    G-->>R: Confirm destination attachment
```

## Live evidence

The first two checks used two synthetic accounts, Microsoft Graph, isolated PostgreSQL 18,
and a local, temporary SeaweedFS 4.57 server with three buckets. One resource
routes to one bucket. They drove worker message intake, provider claims,
settlement and restore code with an injected authenticated client. Broker
delivery and external audit notifications were outside the harness.

**First account.** Both the user event route and calendar-specific route returned
the same bytes for all six files. The six SHA-256 digests from recovery matched
the independent Graph reads. To exercise legacy repair we removed the check
markers and file records in a disposable local fixture, then rejected one upload.
No source files were removed.

| Run | New event rows | New file rows | Result | Seconds |
| --- | ---: | ---: | --- | ---: |
| Full baseline | 8 | 6 | Completed | 2.57 |
| Repair with one injected upload failure | 7 | 5 | Partial | 2.20 |
| Incremental retry | 1 | 1 | Completed | 2.51 |
| Unchanged incremental | 0 | 0 | Completed | 0.88 |

The latest logical restore point returned eight events and six matching files.
A partial run left the previous active token intact and no new pending token.
An unchanged run still depends on the earlier points.

**Second account.** The baseline had nine events and six files. We restored
one synthetic appointment without attendees, using a distinct test subject.
A fresh read found one copy, one inline file, identical content ID and identical
bytes. A new worker found the restore marker without creating another copy.
The changed incremental captured one event and one file. The following run
wrote zero rows. The final ten event revisions matched the independent listing.

```mermaid
xychart-beta
    title "Second account worker time in milliseconds"
    x-axis ["Full", "Unchanged", "After restore", "Unchanged again"]
    y-axis "Milliseconds" 0 --> 3200
    bar [2980, 860, 1520, 1040]
```

**Storage pressure.** A real low-space refusal reached the harness timeout
at 90 seconds. We then reproduced the refusal by raising the disposable
volume's free-space threshold. We used a five-second worker stall window
and a half-second renewal interval to observe exhaustion without waiting for
the production defaults. The job, snapshot and work receipt failed in 21.47
seconds. All three buckets remained empty, the cursor did not advance and
no parent settlement remained pending.

```mermaid
stateDiagram-v2
    [*] --> Attempt
    Attempt --> Waiting: No progress, strike recorded
    Waiting --> Attempt: Another turn eligible
    Waiting --> Exhausted: Three strikes
    Exhausted --> Failed: No committed items
    Failed --> [*]: Parent settlement acknowledged
```

These are small-sample wall times. They exclude job dispatch and do not
establish fleet throughput, guarantees for every attachment kind or a maximum
runtime with production settings. The live write used one small inline file.
Large file routing and failure accounting were exercised using fixtures.
The earlier revision discrepancy on a separate development build has no
confirmed root cause from these tests.

## Six-account verification

A repeat after the restore checked all six synthetic users. Each full run was
followed by an unchanged incremental. These checks made no tenant writes.
The source count includes the single restored event. All 12 worker runs
completed with no pending cursor or parent settlement. All six unchanged
increments wrote zero new rows.

| Account | Calendars | Events | Files | Inline | Full seconds | Unchanged seconds |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 1 | 8 | 6 | 4 | 2.11 | 0.83 |
| B | 1 | 10 | 6 | 4 | 3.81 | 0.82 |
| C | 1 | 8 | 6 | 4 | 2.70 | 1.09 |
| D | 1 | 7 | 6 | 4 | 1.88 | 0.76 |
| E | 2 | 12 | 7 | 5 | 3.33 | 1.46 |
| F | 1 | 10 | 7 | 5 | 2.82 | 0.94 |


```mermaid
flowchart LR
    Accounts[6 synthetic accounts] --> Calendars[7 calendars]
    Calendars --> Events[55 matching event IDs and revisions]
    Events --> Files[38 file records]
    Files --> Inline[26 inline]
    Files --> Ordinary[12 other files]
    Files --> Hash[Compare independent Graph and S3 hashes]
    Hash --> Keys[37 distinct object keys]
```

The worker built object names using the content hash within the snapshot
and timestamp. Two records on the restore account referenced one key with
identical bytes. The check enumerated the three buckets, matched their
object keys to the database, downloaded each distinct object directly and
compared every attachment's hash against its own Graph download. Both
records had separate IDs. The object count can vary across runs if the two
uploads occur at different times.

## Rollout and recovery

1. No database migration is required. Keep the previous application build
   available and verify storage headroom before rolling workers. Expect a
   first incremental to revisit older unchecked revisions.
2. On the approved test account, enumerate event and attachment IDs
   independently. Compare content hashes and revisions. Restore one
   non-inviting test event and verify the incremental and its successor.
3. On a partial or failed run, examine the file read, write, checkpoint
   and settlement results. Correct storage availability or provider access,
   then retry from the last successful cursor. Never manually mark a file
   checked or promote an incomplete cursor.
4. If a revision, file or checksum is missing, stop rollout, drain workers
   normally and retain the database and objects. A rollback restores the
   older capture behavior. Record affected points for rechecking.

## Repeatable checks

Use a disposable PostgreSQL database as described in the
[backup checks](backup-completion-checks.md#reproduction).

```sh
python -m pytest -q -ra \
  tests/integration/test_calendar_attachment_recovery_postgres.py \
  tests/integration/test_calendar_contact_tombstones_postgres.py \
  tests/workers/test_event_attachments_window.py \
  tests/workers/test_event_attachment_restore.py \
  tests/shared/test_graph_page_sink.py
```

Microsoft documents the [attachment list routes](https://learn.microsoft.com/en-us/graph/api/event-list-attachments?view=graph-rest-1.0),
[binary attachment reads](https://learn.microsoft.com/en-us/graph/api/attachment-get?view=graph-rest-1.0)
and [event upload sessions](https://learn.microsoft.com/en-us/graph/api/attachment-createuploadsession?view=graph-rest-1.0).
