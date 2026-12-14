# Binary download retries

[Engineering index](README.md)

```mermaid
flowchart LR
    A[Binary Graph read] --> B{HTTP 429 or 503?}
    B -- No --> C[Handle response normally]
    B -- Former zero delay --> D[No attempt or wait consumed]
    D --> A
    B -- Current handling --> E[Parse finite delay between 1 and 120 seconds]
    E --> F{Fits remaining wait budget?}
    F -- Yes --> G[Charge wait and retry]
    G --> A
    F -- No --> H[Surface the original HTTP error]
```

The shared parser accepts seconds and HTTP dates. Invalid delays use the existing default. The binary reader rejects a nonfinite `GRAPH_THROTTLE_RETRY_BUDGET_S` before token or network work. Its default is 600 seconds of throttle waits. Request time, admission waits, transient retries and subsequent job attempts are separate. This bounds a single download's throttle waits.

## Checks on 14 December 2026

Fourteen focused tests reproduced the defect. All 24 focused checks passed after the change. A wider selection passed 423 tests. A read-only check of a synthetic message returned the same bytes through Graph's binary and metadata routes.

Run `python -m pytest -q -s tests/scale/bench_throttle_replay.py` for the following replay. It uses the real client and sleeps, simulated HTTP, a local rate limiter, 128 concurrent tasks and a two-second wait budget. One in twenty identities recovered on retry. Another one in twenty exhausted the budget and returned an error. Only those failures were replayed after the simulated service recovered.

| Local request limit per second | Identities | First pass in seconds | Held | Verified after replay |
| ---: | ---: | ---: | ---: | ---: |
| 200 | 4,000 | 22.475 | 200 | 4,000 |
| 200 | 6,000 | 34.339 | 300 | 6,000 |
| 1,800 | 4,000 | 6.244 | 200 | 4,000 |
| 1,800 | 6,000 | 8.322 | 300 | 6,000 |

```mermaid
xychart-beta
    title "Binary read replay first pass in seconds"
    x-axis ["4k at 200", "6k at 200", "4k at 1800", "6k at 1800"]
    y-axis "Seconds" 0 --> 36
    bar [22.475, 34.339, 6.244, 8.322]
```

The experiment verifies one mail or calendar attachment read per synthetic identity. It does not measure a Microsoft tenant backup, storage throughput or the time to recover a real job. If failures increase, inspect the provider status and wait budget, preserve failed items and retry only after capacity returns. No schema or queue changes are required to revert the code. Rolling back restores the zero-delay loop risk.
