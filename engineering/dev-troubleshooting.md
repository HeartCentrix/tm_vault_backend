# Troubleshooting a development build

Record both commit IDs, UTC time, step, status code, sanitized error and relevant correlation IDs. Use synthetic input to reproduce. Strip authentication headers, signed links, tokens, cookies, secrets, mailbox addresses and item content from shared evidence. Keep unredacted logs in an approved private location.

## Start with the first failing boundary

| Symptom | Check | Next action |
| --- | --- | --- |
| Diagnostic exits nonzero | Read the `failed` names in the JSON | For checkout failures check branch, root and uncommitted files. For lock or contract mismatch compare the paired revisions. Resolve migration forks with their author before applying anything |
| Python collection fails or dependency is missing | Confirm Python 3.11 and the active environment. Check the test lock and package compatibility | Rebuild in a fresh [local check](dev-local-check.md). Avoid disabling required dependency checks |
| PostgreSQL suite skips or fails to start | Confirm Docker daemon access, pinned image availability, local disk and loopback ports | Use [the isolated runner](../scripts/run-postgres-tests.sh). It creates the test URL. Keep external database variables unset |
| Redis suite cannot start | Check `redis-server` on PATH, Docker and writable short temporary paths | Use the [Redis runner](../scripts/run-redis-tests.sh). Its tests create private sockets and require PostgreSQL as well |
| Browser timeout or wrong page | Check the failing locator, first console error and whether another process holds port 5189 | Leave `E2E_URL` unset. Reproduce the individual synthetic spec, then run the full suite. Confirm Playwright has installed Chromium |
| Sign-in loop or callback error | Compare browser origin, API base, callback URI, allowed origins and cookie policy | Discard stale local test state in a fresh browser context. Start a fresh authorization flow. Never replay an old callback URL |
| 401 or 403 | Separate a missing session from a denied tenant or resource | Reauthenticate using the approved test identity. Check entitlement and current ownership. Do not relax role checks or reuse an administrator token |
| 429 or 503 | Inspect Retry-After, provider admission and dependency health | Respect retry timing. Check status of an existing job before resubmitting a write |
| Recovery list empty | Verify selected tenant, resource, search and date filters, page token, snapshot state and point membership | Clear stale filters. Check a known fixture and then the [recovery procedure](dev-recovery-retention.md). Preserve older points |
| Restore history empty or unavailable | Check paired job service, response tenant ID and current ownership | Look up the job in Activity. Downloads and exports have separate outcomes. A legacy unscoped response must stay hidden |
| Download incomplete or export expired | Compare expected bytes, recorded checksum, job status and expiry | Discard an invalid local artifact and request a fresh export of the same point if available. Preserve failure evidence and audit IDs |
| Partial restore or uncertain destination write | Read item failures, warnings and manual actions. Check receipts and destination | Reconcile before retry. Stop if destination identity or overwrite behavior is uncertain |
| Azure or Microsoft 365 Activity gap | Compare actor, resource, operation, job and audit timestamps | Check audit delivery and filters. Run the audit suites. Preserve the original event history and avoid replaying the write to manufacture evidence |
| Expiry count differs from preview | Compare policy version, UTC cutoff, active hold, reader pin, dependencies and deferred counts | Repeat a preview on disposable data. Never bypass a hold or delete storage objects directly |

## Narrow a failure

From a clean backend checkout with the test environment active, run the relevant commands.

```bash
python scripts/release_diagnostics.py --frontend ../tm_vault
bash scripts/test-workloads.sh audit azure
bash scripts/run-postgres-tests.sh tests/integration/test_retention_policy_postgres.py
```

For browser issues, run from the frontend after installing the dependencies and Chromium.

```bash
unset E2E_URL
npm run test:browser -- restore-history --workers=1
npm run test:browser
```

Escalate reproducible missing bytes, unexpected tenant visibility, an unauthorized write, missing audit evidence or an incorrect expiry decision before release. Include the smallest failing synthetic test, both revisions, observed and expected results, and whether a retry changed the outcome.
