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

## Capture before restore

A dev mailbox exposed an embedded email even though its parent had a false attachment flag and no inline link. A second run captured all attachment identifiers but a large file contained a partial stream followed by a Microsoft error. Its stored hash matched the bad bytes. Identity and storage checks alone missed the corruption.

```mermaid
flowchart TB
    subgraph Before
        A[Message with a false attachment flag] --> B[No inline link] --> C[Skip the list]
        D[Embedded item listed without its body] --> E[Save empty JSON]
        F[Partial file followed by a Graph error] --> G[Hash damaged data]
    end
    subgraph Updated
        P[Request attachment IDs with messages] --> Q{Evidence on the page}
        Q -- IDs or continuation --> R[Persist known IDs and minimum count]
        Q -- Missing list on an old cursor --> S[Check the list separately]
        Q -- Empty list --> T[Keep existing flag and inline checks]
        R --> S
        S --> U{Known IDs and count accounted for?}
        U -- No --> V[Report a gap and withhold success]
        U -- Yes --> W[Read files and embedded MIME]
        W --> X{Unexpected partial response or Graph error trailer?}
        X -- Yes --> Y{Retry budget remains?}
        Y -- Yes --> W
        Y -- No --> V
        X -- No --> Z[Store bytes and hash]
    end
```

The message page requests just the attachment IDs. A missing expansion on an older delta link can add one list operation per changed message, batched where supported. An explicit empty array avoids that extra check. Resume and prior-gap queries retain the evidence even if the message body is stored separately. Embedded messages are captured as MIME files with an .eml extension. This representation preserves the bytes returned by Graph. It does not recreate the original native Outlook item type.

The binary reader checks the last 16 KiB for a Graph error envelope with request metadata and rejects unexpected HTTP 206 responses. A retry uses the existing transport budget. The check cannot detect every form of silent corruption. A legitimate file ending in that exact envelope may require review. The reader does not compare file length directly with the Graph attachment size field. A verified 5,242,880-byte file had a reported size of 5,243,117 bytes.

### Dev verification on 14 December 2026

Two browser-triggered full mail backups on Azure with an empty catalog captured 833 primary and recoverable messages plus 122 attachment IDs. The previous worker missed one of these IDs. A separate pass with the first patch recovered that ID and exposed the damaged file. Replaying the captured 212,618-byte response against the updated reader caused a second request to Graph. It returned all 5,242,880 bytes. New clean runs finished in 39 and 52 seconds with no requeues. Reading all 122 stored attachments back and comparing them against independent Graph requests gave 122 byte matches, including the 2,127-byte embedded message.

Unit coverage includes initial and existing cursors, duplicate IDs, omitted expanded items, retries and retry exhaustion. The PostgreSQL overlay tests check the paused and prior snapshots with inline and externalized bodies. The binary replay used the observed damaged payload as the first response and a live Graph read for the second. No mail was sent or restored into the tenant.

For older completed snapshots, preserve the original and compare suspect items with the source. A new full capture may be necessary. Unchanged historical messages with no evidence of a skipped attachment are not automatically repaired. On rollback, drain the affected workers and revert the code. The catalog requires no migration.

After adding the old-link fallback, a second pair of clean full requests also included OneDrive, contacts, calendar and user directory records. They settled in 41 and 59 seconds across four jobs and ten snapshots. All 122 attachments again matched independent Graph reads, with no jobs requeued. The 503 focused tests and 74 isolated PostgreSQL tests passed. Teams ran separately. These small dev runs do not establish production-scale throughput.

### Attachment errors and checkpoint ownership

```mermaid
sequenceDiagram
    participant F as Mail folder
    participant W as Attachment worker
    participant S as Storage and catalog
    participant C as Checkpoint owner
    F->>W: Messages with attachment evidence
    W->>S: Persist each successful message
    alt All required attachments present
        W-->>C: Saved count and bytes
        C->>C: Advance eligible folder cursors
    else Required list, download or storage fails
        W-->>C: Failed parent IDs or enumeration error
        C->>C: Retain affected cursors
    else Worker turn paused
        W-->>C: Propagate the pause
        C->>C: Resume with committed rows
    end
```

The parallel mailbox path used to log an attachment failure and proceed to the cursor write. It now raises before the write if it has no folder-level failure collector. A caller with a collector receives the failed parent IDs. A terminal error and a worker pause remain distinct. Two regression tests reproduced false success on the old code. The revised worker passed 585 focused tests and 74 isolated PostgreSQL tests.

### Parent-level commits and retry handling

The shared mailbox resume query treats an existing child as evidence that its parent has finished. A targeted failure on the second attachment reproduced the risk of committing the first alone. The attachment writer now prepares every sibling before publishing that parent's catalog rows together. A failed parent leaves no partial set of catalog rows, and storage retries use deterministic object names. Objects uploaded before a failure may exist without published rows. The caller retains the old cursor.

The worker distinguishes short Graph throttles, exhausted provider budgets and content failures. A direct component test without the worker's normal provider wait context initially hit a batch throttle. With the production wait context, the same live reads returned all 62 and 60 attachments. The component test used an in-memory destination to compare lengths and hashes with the existing browser backups. The earlier browser runs exercised actual SeaweedFS writes. Separate tests cover deferrals, a missing sibling, failed uploads, historical resume and a valid zero-length file.

### Stable retry paths

```mermaid
flowchart LR
    A[Previous mailbox writer] --> B[Current time and attachment identifiers]
    B --> C[Different bytes can reuse a path within a second]
    B --> D[The same bytes may get a new path after a pause]
    E[Updated mailbox writer] --> F[Snapshot creation time and content digest]
    F --> G[Identical retry uses the same path]
    F --> H[Changed content gets a different path]
    G --> I[Catalog records path and full SHA-256]
    H --> I
```

The object name uses the first 40 hex characters of the SHA-256 content digest, as in externalized user mail. The full hash stays in the receipt. The snapshot creation time replaces wall-clock time for persisted snapshots. The restore worker reads the recorded path, so old objects require no rename. Failed attempts may still leave unreferenced objects. This change does not remove them.

A regression test reproduced the old same-second overwrite. With the updated code, 588 focused tests and 74 PostgreSQL tests passed. The mailbox component then read 122 attachments from 111 parent messages through Graph and wrote them to separate test paths in SeaweedFS. Read-back of each matched its reference hash and length. The test intercepted the catalog commit to preserve the existing UI snapshots. The source was two user mailboxes exercising the shared mailbox handler, not two actual shared mailboxes.

The final browser replay of the user handler finished both five-workload full requests in 42 and 58 seconds with no requeues. All 833 message IDs matched. The 122 mail attachments, 151 OneDrive files and three event attachments matched independent downloads. No-change incremental requests took 6 and 7 seconds. These browser runs preceded the shared mailbox path change above.

## Automatic repair of skipped user mail attachments

A message can remain unchanged while its attachments become readable again. The backup may have saved the message without receiving an attachment ID. A delta query can then return no changes, even though a direct request for the attachments now works.

Upgrade the backup workers and let the next ordinary user mail incremental run. Keep the existing database, storage and cursors. Each new incremental checks the outstanding messages once. Earlier recovery points stay unchanged. No schema migration, cursor reset or new full backup is required.

```mermaid
flowchart TD
    A[Prior recovery point has a skipped attachment] --> B[Earlier behavior at 4f93cd5f]
    B --> C[Read the entire affected folder once]
    C -->|Still unavailable| D[Stop retrying this revision]
    D --> E[Later incrementals can reuse the gap]
    A --> F[Current worker selects outstanding message IDs]
    F --> G[Run ordinary folder delta checks]
    G --> H{Parent still needs repair?}
    H -->|Deleted or superseded| I[Honor the delta]
    H -->|Unchanged| J[Copy only the affected parent before carry]
    J --> K[Read its attachments through the normal Graph path]
    K -->|Available| L[Persist attachment bytes and catalog entries]
    K -->|Still skipped| M[Log warning and save next run's pending ID]
    L --> N[Close this attempt]
    M --> N
    M -. Only on a later incremental .-> F
```

- `shared/mail_snapshot_reuse.py` selects the same inventory as mail carry. For old backups it checks the effective inventory for recorded skips, including skips previously considered finished by `4f93cd5f`. New workers use a list of pending message IDs and their folders.
- `workers/backup-worker/main.py` keeps the saved folder cursors and assigns the retry to the responsible shard. For an unchanged message with no saved attachment rows, the worker reads that message's attachment list. This is necessary when the original listing provided no file ID. It uses the existing download, inline MIME, storage and integrity checks.
- `shared/mail_turn_resume.py` records each new skip in the same transaction as the message marker. Only a future incremental can consume that new entry. Redelivery after a saved skip or child receipt leaves that message alone. A crash before the durable result can replay an unfinished request. Graph pagination and throttling rules still apply.

Look for `[USER_MAIL] attachment_recheck` with a snapshot ID and message count, and `[MAIL-ATT-SKIP]` for unavailable files. A job can finish with an outstanding skip. The persistent list does not mean the job is stuck. A permanently unavailable message incurs one logical check per incremental while still in scope. The worker follows the existing separate repair path for individual attachment rows already marked unresolved.

### Upgrade checks on 16 December 2026 UTC

The original failure reproduced on `5ae626e` followed by `4f93cd5f`. After an empty attachment listing on both the full and the first incremental, the test removed the simulated failure. Graph returned the missing 4,630 bytes. Two ordinary incrementals and a forced folder delta check still held 43 of 44 attachments. A fresh full recovered all 44.

Each new upgrade test used a full backup from `5ae626e`, isolated PostgreSQL and SeaweedFS storage and a live dev mailbox with 22 folders, 145 messages and 44 attachments. The harness simulated a missing attachment list on the full backup and on one or three incrementals. Before the recovery run it removed the fault and independently downloaded the 4,630 bytes from Graph. The original message's Graph change key was unchanged.

| Simulated misses after upgrade | Listing requests per incremental, in order | Files per incremental, in order | Recovery run |
| --- | --- | --- | ---: |
| One | 1, 1, 0, 0 | 43, 44, 44, 44 | 0.77 s |
| Three | 1, 1, 1, 1, 0, 0 | 43, 43, 43, 44, 44, 44 | 0.77 s |

The one-miss run stored message bodies in PostgreSQL. In the three-miss run the reader recovered all 145 bodies from SeaweedFS on every incremental. Only the affected message received a listing request. The repair wrote its parent and one attachment row. The next two incrementals wrote no items. Checks compared all restored message IDs, attachment IDs and attachment SHA-256 hashes against independent Graph reads. The timings cover the worker runs on this sample, excluding the independent comparison.

The same upgrade also recovered a skipped 404 listing from 43 to 44 files, and an inline-content-ID gap from 42 to 44. A fresh full on the new worker with all 145 message bodies in SeaweedFS recorded a simulated empty listing and recovered the file on the first incremental. The next unchanged incremental wrote zero items in each case.

### Database checks

Run `python -m pytest -q tests/integration/test_mail_attachment_recheck_postgres.py` with `TMVAULT_TEST_DATABASE_URL` set to a disposable PostgreSQL database. Coverage includes legacy markers and one-shot retry histories, copies, overlay removals, partial progress, redelivery, lease and resource isolation, concurrent skip receipts, rollback, escaped NUL in message bodies and preservation of blob pointers.

In a separate PostgreSQL test with 150,000 synthetic messages, 74,850 attachment rows and 150 skips across eight of 64 folders, staging 150 retries initially took 4.43–5.00 seconds. Binding the source snapshot ID directly removed repeated scans of its attachments. With the final JSON handling and ownership checks, staging took 65–67 ms. Planning took 157–233 ms for legacy history and under 1 ms for recorded pending IDs. These measurements exclude Graph and storage.

To roll back, revert the worker change as a unit. Older workers can stop retrying an unavailable file, so retain recovery points and check affected messages before relying on those workers for repair.
