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
