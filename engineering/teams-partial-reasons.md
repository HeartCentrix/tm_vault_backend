# Teams partial results

[Engineering index](README.md)

A new capture explains missing evidence, a mismatch between captured and stored message identities, differences in stored counts, missing content and failures reading hosted media. The worker records the reason per chat and groups the reasons in the backup summary. Older snapshots retain their original results.

```mermaid
flowchart LR
    subgraph Before
      A[Evidence absent or inconsistent] --> B[Generic partial reason]
      C[Hosted image still returns 500] --> D[Saved as unavailable]
    end
    subgraph Implemented
      E[Graph messages and media] --> F{Inventory matches both observations?}
      F -- No --> G[Partial with evidence or content reason]
      F -- Yes --> H[Apply remaining completion checks]
      E -- Image or audio still returns 500 --> I[Report unresolved hosted content]
      I --> J[Retry on next capture]
      J --> F
    end
```

A hosted video already marked unavailable retains the previous handling. Other hosted items previously marked unavailable are checked again on a fresh capture. This can increase reads for unavailable media. There is no historical relabeling or forced tenant rescan.

## Verification

* Five diagnostic regressions first failed against the base. Two PostgreSQL image recovery cases and the hosted error label also failed before their fix.
* The Teams selection passed 535 tests on local PostgreSQL 18. An additional 18-chat summary test checks mixed causes. Its counts are simulated and do not identify the causes in TM's original report.
* A read-only dev Graph check verified 305 distinct seeded message markers and five image payloads against seed bytes. Replaying the five image messages through the capture code with a local HTTP 500 injection reported five unresolved hosted items. Retrying against live Graph returned a complete inventory of five messages and five images, 658 image bytes. This used disposable PostgreSQL and the test storage adapter.
* Recheck with `tests/shared/test_chat_incomplete_reason.py`, `tests/integration/test_chat_capture_postgres.py` and `tests/integration/test_chat_hosted_verification_postgres.py`. A rollback restores previous reporting and image handling. No database migration is required.

## Failed uploads and incomplete attachment work

The older single-chat worker uses a participant's export and a cursor for each chat. It used to advance the cursor even when storage refused a message. The next backup could start past the missing message. The worker now records that loss and retains the previous cursor. It reuses cached source data only when the tenant, participant and starting cursor match.

```mermaid
flowchart TB
    subgraph Before
        A[One upload failed] --> B[Commit successful rows]
        B --> C[Advance cursor past missing message]
    end
    subgraph Implemented
        R[Read previous cursor] --> F[Read matching export or fetch from Graph]
        F --> W[Write objects and commit message rows]
        W --> V{All uploads succeeded and terminal link present?}
        V -- Yes --> N[Save new cursor]
        V -- No --> P[Record partial reason and retain previous cursor]
        P -- Next backup --> R
        P -- Reason cannot be saved --> E[Raise failure]
    end
```

* A missing participant or missing terminal delta link also prevents a clean result. A provider pause, cancellation or lost ownership propagates to the worker. A pause does not trigger a full export.
* The user chat attachment path reports errors from individual attachments and message tasks. A failure to list referenced hosted content also records a gap. The mail attachment path records failures processing embedded MIME parts. These cases previously lost exceptions from parallel work. This patch does not turn provider errors into success.
* The per-chat upload rule applies to legacy `TEAMS_CHAT`. The newer catalogue uses its existing inventory and evidence checks. The legacy export alone cannot prove that Graph returned every message.

### Recovery check on 14 December 2026

Three seeded messages were read from one approved dev chat. The worker replayed those payloads with local cursor values, disposable PostgreSQL and SeaweedFS. One local object write was deliberately refused. The test loaded each result through a new database session and downloaded every saved object to verify its bytes and SHA-256.

| Pass | Stored messages | Verified bytes | Previous cursor retained | Partial flag |
| --- | ---: | ---: | --- | --- |
| One storage refusal | 2 of 3 | 2,166 | Yes | Set |
| Healthy retry, new snapshot | 3 of 3 | 3,272 | No | Clear |

The initial regression tests reproduced the missing failure reason and lost cursor on a storage exception and on a failed result. Run `tests/workers/test_legacy_chat_upload_loss.py`, `test_attachment_gather_exceptions_recorded.py`, `test_chat_interleave_persistence_honesty.py` and `test_mail_attachment_batches.py` to exercise failure, cancellation, cache selection and recovery.

No schema change is needed. Inspect affected chats before retrying. Preserve old partial points and cursors. A historical run that already skipped a message requires independent inventory comparison and a new capture. Reverting the worker reintroduces the cursor risk.
