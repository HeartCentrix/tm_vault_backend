# TM Vault component and data flow

This graph follows the source declarations in [Compose](../docker-compose.yml), [gateway](../api-gateway/main.py), [broker](../shared/message_bus.py) and [scheduler](../services/backup-scheduler/main.py). It shows logical dependencies. Replicas, placement, optional profiles and active infrastructure vary by environment.

## How a recovery request reaches storage

```mermaid
flowchart LR
  UI["Web client"] --> GW["api-gateway"]
  GW --> Auth["auth-service"]
  GW --> Tenant["tenant-service"]
  GW --> Resource["resource-service"]
  GW --> Point["snapshot-service"]
  GW --> Jobs["job-service"]
  GW --> Audit["audit-service"]
  GW --> Dashboard["dashboard-service"]
  GW --> Alert["alert-service"]
  GW --> Report["report-service"]
  GW --> Progress["progress-tracker"]
  Auth --> Identity["Microsoft identity"]
  Tenant --> DB["postgres"]
  Resource --> DB
  Point --> DB
  Point --> Objects["Object storage"]
  Jobs --> DB
  Jobs --> Queue["rabbitmq"]
  Jobs --> Objects
  Jobs --> Audit
  Point --> Audit
  Audit --> DB
```

The browser selects a tenant, resource and point. The snapshot service resolves eligible rows and handles direct downloads. Queued restores and exports pass through the job service. Check job access again on status and download. A client-generated configuration download has a separate download-audit request. The audit service combines job state and audit evidence for Activity.

## How work becomes a restore point

```mermaid
flowchart LR
  Schedule["backup-scheduler"] --> Queue["rabbitmq"]
  Schedule --> DB["postgres"]
  Schedule --> Retention["Retention sweep"]
  Retention --> DB
  Queue --> Discovery["discovery-worker"]
  Queue --> Backup["backup-worker"]
  Queue --> Restore["restore-worker"]
  Queue --> Azure["azure-workload-worker"]
  Queue --> Chats["chat-export-worker"]
  Queue --> Enrich["enrichment-worker"]
  Queue --> Audit["audit-service"]
  Backup --> DB
  Backup --> Objects["Object storage"]
  Discovery --> DB
  Restore --> DB
  Restore --> Objects
  Chats --> Objects
  Azure --> Objects
  Backup --> Graph["Microsoft Graph"]
  Discovery --> Graph
  Restore --> Graph
  Azure --> Cloud["Azure APIs"]
  Backup --> Admission["redis"]
  Enrich --> DB
  Audit --> DB
```

| Trace | Start with | Follow through |
| --- | --- | --- |
| Missing recovery point | Tenant, resource, job and snapshot IDs | Worker result, settlement state, [point resolution](../shared/snapshot_reuse.py), dependencies and retention |
| File missing from an otherwise visible point | Item ID and source version | Metadata, recorded backend, object path, checksum and encryption receipt |
| Download or restore failed | Job ID or direct action | [Job routes](../services/job-service/main.py), [snapshot routes](../services/snapshot-service/main.py), outcome and [Activity](../services/audit-service/main.py) |
| Object still present after logical expiry | Snapshot and object reference | [Retention](../shared/retention_cleanup.py), surviving versions, deduplication and locks |

The two graphs reuse queue, database and storage labels. Edges show requests or work delivery. They omit responses, internal retries and ancillary monitoring. A successful queue publish proves dispatch only. A job outcome, stored inventory and verification of actual bytes provide separate evidence. For operational limits see [known limitations](../docs/known-limitations.md).
