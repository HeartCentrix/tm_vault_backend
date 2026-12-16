# Recovery checks for the December 15 report

This change targets the backend paths in sections 2–8. The comparison build is `5ae626e2`.
The customer evidence includes repeated PostgreSQL cancellations at finalization, long periods
without progress, partial Teams inventories and attachment errors. The collection lacked the
original execution plans and complete historical logs. Test results below describe the
development tenant and isolated reproductions. Customer completion times remain open.

The [settlement follow-up](backup-settlement-1216.md) covers persistent timeouts after a child commits. It supersedes the parent retry behavior shown below for sections 7 and 8.

## What changes

| Report | Earlier behavior | Behavior in this change | Verification |
| --- | --- | --- | --- |
| 2 · Archive stalls during repair | A pre-export count could read the whole effective inventory. A resumed classification walked settled pages. | Count the current census only. Classify up to 1,024 outstanding identities under the lease, comparing every active observation. Blank change keys require export. | 145,963 descriptors across 146 pages. A separate 55,404-row classification took 396 SQL calls, then 11 on resume. |
| 3 · Archive finalization | The receipt join could repeatedly scan the effective inventory. Paging copy receipts by ID could miss a repeated ID at the boundary. | Stream copy evidence in batches of 1,024, check every occurrence and require a matching durable receipt. Avoid a nested loop for the full inventory comparison and restore the prior planner setting. Apply the timeout before taking the parent locks and during copy resume. | Fresh and analyzed PostgreSQL runs, missing metadata, conflicting attachments, duplicate IDs, stale workers and lock contention. |
| 4 · Rejected chat references | A document fragment could make a valid link unusable. External link cards flooded error logs. | Strip the client fragment for share lookup. Use Graph site and paged library paths, or a previously verified item ID for the same tenant, chat, parent and attachment. Keep external card metadata and summarize its count. Malformed targets stay unresolved. | A live anchored share, a forced share 404 with real path recovery, wrong-parent regression and 100 external cards. |
| 5 · Slow and partial chat repeats | A partial run lost the verified delta checkpoint. A subsequent run could revisit healthy chats individually or reuse old work over a newer failure. | Keep the verified checkpoint. Check healthy chats directly in batches and retry the gaps. A first partial can supply complete individual inventories only. A reported change survives restart even if the head timestamp looks unchanged. | Two unchanged repeats on one real chat and the 6,445-chat workload below. |
| 6 · Archive count gaps | One repair call stopped at 100 scopes. Counting a hidden child or trusting a folder name could conceal missing work. | Visit all eligible scopes in bounded pages. Include hidden folders and retry short listings at another page size. For a short single-page root, reconcile only verified siblings from the same mailbox and a terminal folder delta. Keep unstable or missing evidence visible. | 101 repair scopes, cyclic and shifted delta pages, count changes and two live roots with an omitted child. |
| 7 · Calendar and mail | A failed attachment route could look empty. Missing skip receipts could requeue mail. A settlement timeout could surface after a completed handler. | Verify alternative parent and file identities. Refuse short, ambiguous or interrupted evidence. Persist skip reasons transactionally. After a durable leaf completes, retry a timed-out parent settlement separately. | Byte readback, upload failure then recovery, refused mail listing, missing marker rollback and parent settlement retry. |
| 8 · Active jobs | The observations were taken mid-run. A worker can be waiting on a lock, Graph cooldown, or parent settlement. | Bound database waits and keep the existing watchdog, lease, retry and completion checks. A pending receipt remains retryable. | Parked handler, swallowed cancellation, legitimate cooldown, lock contention and duplicate completion tests. No change to running customer jobs. |

## Before and after

```mermaid
flowchart LR
  subgraph Old["Earlier path"]
    A["Repair"] --> B["Join effective inventory before export"]
    B --> C["Walk all IDs again on resume"]
    C --> D["Lock parent before timeout starts"]
    E["One broken chat"] --> F["Lose prior cursor"] --> G["Repeat per-chat work"]
  end
  subgraph New["Implemented path"]
    H["Census and count checks"] --> I["Classify remaining IDs under lease"]
    I --> J["Export or verify copy"]
    J --> K["Bounded lock and exact receipt gate"]
    L["Partial chat inventory"] --> M["Preserve last verified cursor"]
    M --> N["Check healthy chats and retry gaps"]
  end
```

## Data and control flow

```mermaid
sequenceDiagram
  participant S as Scheduler and provider queue
  participant W as Backup worker
  participant G as Microsoft Graph
  participant P as PostgreSQL
  participant O as SeaweedFS
  S->>W: Claim resource and lease
  W->>G: List pages, check changes and source identity
  W->>P: Save scoped evidence and pending checkpoint
  alt Content required
    W->>G: Read bytes or alternate route
    W->>O: Persist content
    O-->>W: Storage receipt
    W->>P: Commit item and receipt
  else Verified existing content
    W->>P: Validate prior identity and link the inventory
  end
  W->>P: Reconcile under the current lease
  alt Complete
    W->>P: Publish and advance the matching checkpoint
  else Unresolved
    W->>P: Record gaps and preserve verified progress
  end
  W->>P: Commit leaf and durable parent settlement
  P-->>S: Retry only outstanding settlement if needed
```

```mermaid
stateDiagram-v2
  [*] --> Claimed
  Claimed --> Reading
  Reading --> Waiting : Retry after or turn handoff
  Waiting --> Reading : Resume from evidence
  Reading --> Checking : Source traversal ends
  Checking --> Partial : Unresolved item or count
  Checking --> Complete : Durable coverage
  Checking --> Waiting : Bounded SQL timeout
  Waiting --> Failed : Retry budget exhausted
  Partial --> Reading : Next backup retries gaps
  Complete --> Settling
  Settling --> Settling : Retry pending parent only
  Settling --> [*] : Parent committed
```

## Live development checks

Graph access used read-only operations on seeded users. PostgreSQL and the S3-compatible
SeaweedFS target were disposable. Injected errors were confined to the test process.

* **Archive** — Two independent single-page roots listed six siblings. Folder delta confirmed
  seven for each. The worker test pinned discovery to one folder with one item, excluding its
  large child trees. The full backup persisted 3,988 bytes. An unchanged incremental reused them.
  Both publications accepted duplicate delivery and the stored bytes matched a separate Graph export.
* **Teams** — The direct reference contained 307 messages. Only two fell within the member's
  Graph visibility window. The worker preserved both IDs and their exact versions on repeats,
  making one direct latest-change probe and one delta call without walking the message history.
  Separately, five hosted images were read and a simulated HTTP 500 kept their replay partial
  until all five were recovered. Three routes returned the same 379,768-byte file. These checks
  do not establish the cause of every historical rejected URL or cover tenant-wide history.
* **Calendar** — 12 masters and single events plus 35 occurrences. Six attachments, including
  four inline files, matched independent reads. After removing the test database's attachment
  evidence to simulate an upgrade, one forced upload failure produced a partial point. The next
  incremental recovered one event and file. A steady incremental wrote zero rows and all six
  restored attachments matched their source checksums. Three other files survived injected
  collection and raw-content 404s using real alternate Graph responses.
* **Mail** — Three attachment identities and sizes matched a live expanded parent after an injected
  listing denial. This is a route check. A genuine inaccessible parent still requires evidence.

## Database measurements

The archive gate includes copy and attachment validation, the effective inventory comparison
and the recovery marker. The disposable PostgreSQL 14 fixture uses a seven-second per-statement
limit and a 28-second harness limit. The two data shapes approximate the item counts from the report.
The synthetic copy mix does not assert the customer's actual mix. Times are elapsed seconds.

| Descriptors | Copy receipts | Earlier gate before manual ANALYZE | Revised gate | Earlier after ANALYZE | Revised after ANALYZE |
| ---: | ---: | --- | ---: | ---: | ---: |
| 55,404 | 55,403 | Stopped at 28.054 | 1.620 | 1.920 | 1.608 |
| 145,963 | 257 | SQLSTATE 57014 at 7.658 | 1.871 | 1.495 | 1.673 |

The first cold gate stopped after 1,123 statements. The revised gate used 128. The second warm
case was slightly slower on that run. The main win was removing the long wait under inaccurate
row estimates. Synthetic descriptors are never counted as bytes backed up.

## Teams repeats

The reported two to six hours include Graph, throttling, content transfer, SQL, and retries.
The local test isolates catalogue work. It uses real PostgreSQL, simulated Graph responses,
6,444 previously complete chats outside their scheduled reconciliation window and one added chat
with a persistent 403. The source stays unchanged between repeats. The worker must preserve all
healthy versions, check every eligible chat and keep the denied attachment visible as a gap.

| PostgreSQL 14, second repeat | Elapsed seconds | Direct probes | Linked together | Denied chat |
| --- | ---: | ---: | ---: | --- |
| Earlier build, two trials | 39.167 and 68.200 | 6,444 | 0 | Partial |
| Checkpoint fix, SQL profiling enabled | 40.403 | 6,444 | 6,444 | Partial |
| Checkpoint and SQL fixes, profiling enabled | 4.586 | 6,444 | 6,444 | Partial |

With the same profiler, applying the SQL changes reduced the time to find obsolete rows from
17.85 to 0.87 seconds. PostgreSQL now subtracts the exact inherited chat and inventory pairs
using `EXCEPT`. For progress and settlement, each prior lookup uses the snapshot and chat key.
The final three repeat times were 5.734, 4.586 and 5.015 seconds. Other tests shared the host,
so the timings show the magnitude of this specific problem, with no customer time prediction.

```mermaid
xychart-beta
    title "Second repeat in the profiled PostgreSQL fixture"
    x-axis ["Before query changes", "After query changes"]
    y-axis "Elapsed seconds" 0 --> 45
    bar [40.403, 4.586]
```

The separate live Teams comparison used the same member, chat and visibility boundary on each build.

| Build | Initial capture | Unchanged 1 | Unchanged 2 | Direct probes per repeat | Restorable messages |
| --- | ---: | ---: | ---: | ---: | ---: |
| Earlier default | 46.16 s | 14.99 s | 15.53 s | 0 | 2 of 2 eligible |
| Revised default | 46.98 s | 15.61 s | 15.55 s | 1 | 2 of 2 eligible |

Both builds read the feed. This small live check showed no speed gain. It exercises the
safety check, while the database fixture exercises repeated partial publication at scale.
An empty user-wide sweep can omit messages. Requiring direct checks may increase Graph requests
compared with trusting that sweep. A new scope, scheduled reconciliation, real edit, or incomplete
inventory can still require more work. No measured run establishes a two-to-six-hour customer
fix, an eight-hour tenant cycle or the overall transfer target.

## Reproduce the larger database checks

Use a disposable PostgreSQL database with the repository test dependencies installed.
Set `TMVAULT_TEST_DATABASE_URL` to its asyncpg URL. The fixtures create tables and collect
planner statistics. Use an empty instance for the before-ANALYZE case.

```sh
TMVAULT_REPEAT_SCALE=1 python -m pytest -q -s tests/integration/test_backup_repeat_scale_postgres.py
ARCHIVE_SCALE_ROWS=145963 ARCHIVE_CLASSIFY_ROWS=55404 python -m pytest -q -s \
  tests/integration/test_archive_capture_postgres.py \
  -k 'lazy_large_archive_census or classify_large_changed_archive'
```

These are regression checks on the current revision. The prior build needs a separate
checkout and expectations for its lost checkpoint and timeouts. Keep customer data, access
tokens, signed links and raw Graph logs out of test fixtures.

## Verification record

| Check | Outcome |
| --- | --- |
| Unit suite | 4,848 passed. One opt-in live retention test skipped. |
| PostgreSQL 18 Teams suite and targeted archive cases | 695 passed. Includes changed-only captures, partial retries, overlay and restore equivalence. |
| PostgreSQL 18 archive, mail and provider rerun | 199 passed, including the large census and classification. |
| Opt-in scale suite | 3 passed. On PostgreSQL 18 the two chat repeats took 4.726 and 3.740 seconds. All 6,444 original message keys and version IDs remained visible exactly once after each repeat. |
| Scoped development tenant | 11 selected checks passed, plus a separate calendar recovery check. The route checks include injected failures and real Graph responses. |

The suites overlap. The broader PostgreSQL pass had 1,962 passes, 14 skips and 15 failures.
Eleven failures came from an instance-wide `ANALYZE` exhausting PostgreSQL lock slots across
test schemas. One nested progress test exceeded its three-second budget while settling a
parent. All affected database and provider cases passed in a clean 74-test rerun with more
lock slots. The progress case passed again in the 199-test rerun. The three-second check and application limits were unchanged.

The remaining three mail failures also reproduced on `5ae626e2`. The storage double lacked the
timestamp argument. The Recoverable Items fixture omitted attachment evidence while expecting
no lookup. Its updated cases require an explicit empty expansion for that behavior and verify
a lookup when the evidence is absent. All nine secondary and recoverable mail checks passed.

## Upgrade and observe

1. Preserve pending work and receipts. Drain old workers gracefully before rolling out the
   same backend revision across workers and control services. This patch adds no migration.
2. Keep `ARCHIVE_VERIFY_ROOT_COUNT=true` and the archive statement timeout enabled.
   `CHAT_ALLMESSAGES_CHANGE_SWEEP` defaults to false. Enabling it changes probe order only.
   The old partial promotion option no longer advances the checkpoint.
3. Check the next ordinary incremental on the affected resources. Check archive phase,
   durable item counts, statement cancellations, and the remaining scope and copy counts.
   For Teams compare `chat_turn_phases`, `chat_probe_shared`, `chat_external_references`,
   unresolved reasons and published inventory with the previous attempt. Separate service
   cooldown from a worker with no progress. A denied file can still produce a partial point.
4. For `provider_settlement_deferred`, confirm the pending parent receipt later settles without
   repeating the completed handler. For an active job, compare two samples and check retry
   deadlines and leases using the [operator checks](backup-completion.md#operator-checks).
   A historical timeout alone does not establish a current stall.
5. Before closing an incident, verify the final state, coverage counts and a restore sample.
   If a regression appears, pause rollout, drain workers and revert the release through a
   reviewed change. Retain checkpoints, manifests and objects. Verify a fresh reconciliation
   after rollback. Never force a success state or discard the evidence to clear a job.
