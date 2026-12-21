# Run workload checks

Activate the backend test environment from the [setup guide](../README.md#local-development). Use Docker on an isolated host with no tenant credentials. The [runner](../scripts/test-workloads.sh) selects named suites, removes duplicate paths and starts one disposable PostgreSQL instance per invocation. Tests create their own schemas. It rejects unknown group names before starting Docker.

```bash
bash scripts/test-workloads.sh --list
bash scripts/test-workloads.sh mail calendar
bash scripts/test-workloads.sh
```

| Group | Evidence to inspect |
| --- | --- |
| mail | Mailbox calendar scope, attachment ownership and repeated point selection |
| calendar | Recurrence attachments, tombstones and contact replay |
| collaboration | Chat link recovery, fallback export and group mailbox |
| files | OneDrive versions, SharePoint library paths and escaped JSON |
| productivity | Planner and To Do reuse, OneNote resources and Power BI definitions |
| identity | Entra restore receipts and resumed jobs |
| azure | PostgreSQL replay, Azure download and recovery audits |
| audit | Restore history authorization and Microsoft 365 download and recovery audits |

Keep the printed suite paths and final pytest counts with both Git revisions. A missing suite, test failure or skip fails the run. Isolate a failure by repeating its group, then run the printed test path directly through `bash scripts/run-postgres-tests.sh`. Each invocation creates fresh state. The selected checks supplement the unit, Redis and browser suites. See the [matrix](dev-capabilities.md) for live verification that remains separate.
