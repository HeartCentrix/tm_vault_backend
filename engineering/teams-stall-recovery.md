# Teams stalls after message checks

[Engineering index](README.md) · [Backup lifecycle](backup-completion.md)

**Scope** — Tested on an isolated branch from `eb924306`. Release and customer validation are pending. No schema upgrade, app permission change or new infrastructure is required.

## What the incident establishes

The December 16 evidence shows 636 direct Graph refusals during the reported window and 1,013 across the longer capture. Repeated probes account for many of them. Five workers reached the idle watchdog. Two waited a further 95m24s and 91m38s before recording deferral. All six users started another turn within the same second at 21:54:25 UTC. One had reached the user export route well after its direct denials.

The last API label is historical. A worker may already be publishing a chat inventory or writing a retry. Zero page counters at that step do not establish that no Graph requests ran. The archive lacks a contemporaneous blocker, a query tied to a specific affected worker and a nested await location. A database cancellation coincided with a watchdog event, but the timestamps alone cannot identify the responsible statement. **The original blocking transaction and the reason for each customer 403 are unknown.**

## Before and after

The following waits were reproduced in disposable PostgreSQL 18. Only the dev tenant supplied live Graph responses.

```mermaid
flowchart TD
    D[Direct message check] -->|Success and matching inventory| L[Link prior data]
    D -->|403 or inconclusive| R[Separate read or user export]
    R -->|Coverage established| C[Publish available data]
    R -->|Coverage unresolved| U[Preserve evidence and incomplete status]
    L --> B
    L --> F
    subgraph B[Previous behavior under contention]
      B1[Blocked database publication] --> B2[Idle watchdog cancels turn]
      B2 --> B3[Stop renewing and save retry]
      B3 --> B4[Second work update rechecks resource FK]
      B3 --> B5[Sibling owns job result row]
      B4 --> B6[Worker remains occupied]
      B5 --> B6
    end
    subgraph F[Branch behavior]
      F1[Bound bulk publication lock waits] -->|55P03| F2[Roll back publication]
      F2 --> F3[Save a counted retry in one fenced transaction]
      F3 --> F4[Wait until eligible without occupying a worker]
      F4 --> F5[Claim again and verify coverage]
    end
    F5 --> C
    C --> S[Settle snapshot and advance eligible cursor]
```

* **Publication** — `shared/chat_capture.py`, `shared/chat_catalogue.py` and `shared/chat_catalogue_entry.py` bound individual PostgreSQL lock waits on provider bulk links and empty overlay creation to five seconds or the stricter existing setting. The cap does not limit normal statement runtime. PostgreSQL lock contention rolls back before the runner schedules `chat_db_busy` with the existing 60-second delay and no-progress budget. Failed probes remain ineligible for unchanged reuse.
* **Retry** — `shared/provider_work.py` updates units before marking the work row dirty. This removes the second ORM flush that triggered PostgreSQL's foreign key check against the locked resource. The shared job's display hint can lag if a sibling owns its row. The snapshot, work receipt, lease fence, unit state and retry time remain transactional. A lock on required state rolls the attempt back. The prior owner can retry while valid, or a replacement can reclaim the expired lease. A skipped display hint never grants ownership.
* **Exhaustion** — `shared/database.py` supplies the same visibility rules to the installed function and the terminal count. Only the terminal query fences both full-key lookups with `OFFSET 0`. The previous plan repeatedly scanned overlay removals under stale statistics. A snapshot that exhausted its budget retains partial or failed status and stays ineligible as a clean baseline.
* **Diagnosis** — `shared/provider_runtime.py` distinguishes this retry from an ordinary ownership change. `shared/asyncio_handlers.py` follows up to 40 nested await sites. It emits frame coordinates without source lines or local variables. The existing collector's stack parser accepted the new nested locations in a local test.

## Evidence and limits

| Experiment | Previous build | Branch | Check |
| --- | --- | --- | --- |
| Six concurrent turns, one busy job row, simulated probes and a 0.55 s watchdog | All six blocked on `UPDATE jobs` at 2.5 s. A sibling's result was overwritten after release. | All six deferrals committed by 0.59 s while the lock was held | All six completed after release and the sibling result survived |
| One live dev user, 16 chats and an injected resource lock | All 16 direct probes succeeded. A shortened watchdog then blocked on `UPDATE provider_work` | Retry saved about 5.05 s after the lock wait started | Old cursor preserved at deferral. A retry with its delay advanced by the harness preserved 32 unique items |
| Same live scope, three chats denied locally on every direct route during the incremental | — | Full 43.86 s, incremental 115.65 s including the normal retry delay | Real user export returned zero recent changes. All 32 prior items and all three fallback records verified |
| Six live dev users, one selected chat each, six concurrent provider turns | — | Full 10.35 s, incremental 71.08 s including a 60 s backoff | All six waited by 5.05 s while locks were held. All six resumed, matched 12 unique items, and advanced cursors |
| Six synthetic denial groups matching the reported response counts | — | 636 export-recoverable chats plus 130 simulated additions | 766 unique identities after the incremental. A separate 4,021-probe control stalled only when an await was deliberately parked |
| 3,850 synthetic chats × 38 messages, 154 refused probes | 55.59 s for the count with stale statistics. The actual exhaustion handler exceeded a 10 s statement limit. | 0.33 s count, 0.34 s for the handler | 140,448 visible items, 421,344 bytes. The handler correctly retained partial status |

Dev reads used an approved app identity with an isolated local worker harness, PostgreSQL, Redis and SeaweedFS. The small live samples contained no changed messages or binary attachment payloads. Denials and SQL contention were injected locally. The trials establish recovery behavior and do not measure production capacity or full tenant coverage.

## Reproduce and operate

Use a disposable PostgreSQL test URL. The integration fixtures create and remove test schemas.

```sh
TMVAULT_REPEAT_SCALE=1 python -m pytest -q \
  tests/integration/test_chat_stall_recovery_postgres.py \
  tests/integration/test_provider_turn_watchdog_postgres.py \
  tests/shared/test_provider_pace_wait.py
```

1. For a slow snapshot, correlate the worker, generation and UTC time. Check `chat_db_busy`, phase, SQLSTATE and elapsed time. Compare the latest work receipt and snapshot before relying on the shared job summary.
2. Check the next eligible turn, committed inventories and the cursor. Repeated lock losses consume the normal bounded retry budget. Never promote a partial snapshot or manually advance its cursor.
3. For a 403, compare the direct failure with export evidence for that chat. An empty change window only supports reuse with an eligible prior inventory. When diagnosing a recurrence, preserve the nested watchdog frames and a simultaneous PostgreSQL wait sample with the waiting and blocking statements.
4. To roll back, restore the previous worker build through the normal deployment workflow. No new persistent format or DDL needs reverting. Preserve active leases and checkpoints.
