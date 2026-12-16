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

An earlier backup could store the message and mark its attachments as skipped. If the mailbox did not change, the incremental worker could reuse the previous snapshot without checking those attachments. This happened in the upgrade test from `5ae626e` to `34dc97c8`.

Upgrade all backup workers, then let the next ordinary user mail incremental run. Keep the existing database, storage and cursors. No schema migration, new full backup or reset is required. The repair creates a new recovery point. Older snapshots stay unchanged.

```mermaid
flowchart TD
    A[Prior snapshot has a recorded attachment skip] --> B[Previous behavior]
    B --> C[Folder fingerprint unchanged]
    C --> D[Reuse snapshot with missing bytes]
    A --> E[Updated worker selects the same source as mail carry]
    E --> F[Resolve affected folders before comparing fingerprints]
    F --> G[Keep other folders on normal delta processing]
    F --> H[Read affected folders from the beginning]
    H --> I{Result}
    I -->|Available| J[Persist message and attachment bytes]
    I -->|Same revision still unavailable| K[Keep skip warning and end this retry]
    I -->|Interrupted before folder checkpoint| L[Resume from durable progress]
    L --> M[Unfinished folders in a partial point stay eligible]
    J --> N[Resume ordinary incremental behavior]
    K --> N
```

- `shared/mail_snapshot_reuse.py` checks historical skip counts before reading legacy message markers in the effective snapshot. It considers only live folders for this resource. Upgraded snapshots carry the pending folders directly.
- `workers/backup-worker/main.py` records the selection once under the snapshot lease. Affected folders bypass the usual fingerprint shortcut without clearing shared cursors. Look for `[USER_MAIL] attachment_recheck` with a snapshot ID and folder count.
- `shared/mail_turn_resume.py` saves pending folders together with new skip receipts. An unchanged message that fails again keeps its `attachments_skipped` reason and the snapshot's `mail_attachments_skipped` count. A changed reason alone cannot schedule another automatic read. A new message or revision can qualify again.

A successful job alone does not prove all files were recovered. Check the attachment inventory and `[MAIL-ATT-SKIP]` warnings. If the source stays unavailable through the recheck, a later recovery requires a fresh read, for example after a message change. This repair covers recorded skips on user mail. It cannot infer unrecorded losses or reconstruct content Microsoft no longer returns. Reading a large affected folder adds Graph work proportional to that folder.

### Upgrade checks on 16 December 2026

The harness read a live dev mailbox with 22 folders, 145 messages and 44 attachments. It injected one failure into a full backup, then ran two ordinary incrementals against the same PostgreSQL database and SeaweedFS objects. The recovery checks used independent Graph enumeration, restore reads and SHA-256 comparisons. These tests did not modify the mailbox.

| Full build | Injected failure | Full files | First incremental | Next unchanged incremental |
| --- | --- | ---: | ---: | ---: |
| `5ae626e` | Empty listing | 43/44 | 44/44 in 1.94 s | 44/44 in 0.32 s |
| `5ae626e` | Listing returned 404 | 43/44 | 44/44 in 2.27 s | 44/44 in 0.38 s |
| `5ae626e` | Missing inline content IDs | 42/44 | 44/44 in 1.95 s | 44/44 in 0.31 s |
| `5ae626e` | Empty listing on both full and recheck | 43/44 | 43/44 in 2.09 s | 43/44 in 0.34 s |
| Updated | Empty listing | 43/44 | 44/44 in 2.19 s | 44/44 in 0.36 s |

In all five tests the first incremental selected one folder and the second scheduled zero rechecks and wrote zero items. Both read back 145 distinct messages. In the persistent control, the worker received a second simulated empty response. It emitted one warning on recheck. Independent Graph reads still found the missing file, confirming that the test detected the gap. Timings cover worker execution on this sample and exclude the independent validation.

For the database regression suite run `python -m pytest -q tests/integration/test_mail_attachment_recheck_postgres.py` against an isolated test database using `TMVAULT_TEST_DATABASE_URL`. It covers old copies, overlay deletion, prior reuse, restart, partial checkpoint progress, resource isolation, rollback and concurrent folder receipts.

A separate local PostgreSQL planning check used 150,000 synthetic messages in 64 folders, with 150 skips in eight folders. Two legacy lookups took 255 and 225 ms. Two pending-folder lookups took 0.61 and 0.48 ms. Empty plans took 0.47 and 0.46 ms. These figures exclude Graph and storage work.

To roll back, revert the worker change as a unit. Earlier workers ignore the extra snapshot fields and may again reuse recorded skips without automatic repair. Keep the recovery points.
