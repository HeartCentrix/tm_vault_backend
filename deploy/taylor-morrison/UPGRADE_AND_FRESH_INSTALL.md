# TM Vault: upgrade to this release, or install it from scratch

| | Commit | Repository |
|---|---|---|
| Backend | latest `master` (the commit that adds this guide) | `HeartCentrix/tm_vault_backend` |
| Frontend | `6d148ef` (or later on `master`) | `HeartCentrix/tm_vault` |

This guide has two paths. Pick one:

- **Part A: Upgrade** the dev environment that runs `5b00dad` today. All backups are kept. The
  database goes from migration `0029` to `0044`.
- **Part B: Fresh install.** A new, empty database and new buckets, then a first full backup from
  scratch.

Part C applies to both: settings, what to expect from the first backups, checks.

Every command assumes the `itops` namespace and the Harbor registry in the manifests under
`deploy/taylor-morrison/k8s/`. Change them if your dev environment uses others.

---

## Part A: Upgrade from 5b00dad

### A1. Before you start

1. **Take a database snapshot** (storage snapshot or `pg_dump`). You need it if you have to go
   back (see A10).
2. **Run the read-only checks on the current build** and keep the output. They change nothing:

   ```sh
   cd scripts/tm_findings
   psql "$DATABASE_URL" -f tm_preflight.sql               > preflight.txt 2>&1
   psql "$DATABASE_URL" -f f_list_stuck_backups.sql       > f_stuck.txt   2>&1
   psql "$DATABASE_URL" -f g_find_affected_chat_sets.sql  > g_before.txt  2>&1
   ```

   Send us the three files. **Do not cancel any job yet** (see A7).
3. **Stop the scheduler** so no new backups start during the upgrade:

   ```sh
   kubectl -n itops scale deploy/backup-scheduler --replicas=0
   ```

   You do not need to wait for running backups to finish. The migration step cancels app queries
   older than 60 s (A5), and that work is retried after the upgrade.

### A2. Build the images

On a machine with Docker and push access to Harbor:

```sh
# Backend: 20 images, tagged with the commit
git clone https://github.com/HeartCentrix/tm_vault_backend.git && cd tm_vault_backend
git checkout master
REF=$(git rev-parse --short HEAD)    # use this tag everywhere below
deploy/taylor-morrison/k8s/build-images.sh "$REF"

# Frontend
git clone https://github.com/HeartCentrix/tm_vault.git && cd tm_vault
git checkout 6d148ef
docker build --build-arg VITE_APP_VERSION=6d148ef \
  -t harbor.taylormorrison.com/library/tmvault-frontend:6d148ef .
docker push harbor.taylormorrison.com/library/tmvault-frontend:6d148ef
```

The frontend calls the API at `/api/` through its own nginx (proxied to `api-gateway:8000`). It
needs no build-time API address.

### A3. Pin the new images in the manifests

The manifests use `@sha256:` digests. Replace every digest with the one for the new build:

```sh
docker inspect --format '{{index .RepoDigests 0}}' harbor.taylormorrison.com/library/tmvault-<name>:$REF
```

| File | Images |
|---|---|
| `30-migrate-job.yaml` | `tmvault-job-service` (**required**: the digest there now predates this release, and the old image would stop short of `0044`) |
| `40-services.yaml` | all services |
| `50-workers.yaml` | all workers (`backup-worker` and `backup-worker-heavy` use the same image) |
| `60-frontend.yaml` | `tmvault-frontend` |

Do not regenerate `40-services.yaml` with `gen-services.sh`. It writes floating tags and drops the
header notes.

### A4. Settings: go back to the defaults

In `10-configmap.yaml` (and in any `env:` override on a Deployment), **remove** these test
overrides so each one goes back to its default:

- `PROVIDER_WORK_ENABLED`
- `CHAT_CATALOGUE_WRITER_ENABLED`
- `CHATS_PARTITION_ENABLED`
- `CHAT_SPARSE_INCREMENTAL_ENABLED`
- `COPY_INTENT_SOURCE_STATEMENT_MS` (the `600000` override; the default is now `60000`)
- `GRAPH_GLOBAL_RPS` / `GRAPH_GLOBAL_BURST`, if they are set below `number of apps x 90` (the
  default now grows with the number of apps)

Then **add one setting**, `PROVIDER_SCOPED_ADMISSION_ENABLED: "true"` (keep it on; see C1). It holds every worker to Exchange's limit of 4 requests at a time per app per mailbox, so mail attachment downloads are not throttled (429).

Do not add anything else. Every other new setting has a safe default (see C1). Apply the ConfigMap:

```sh
kubectl apply -f deploy/taylor-morrison/k8s/10-configmap.yaml
```

### A5. Run the migration

```sh
kubectl -n itops delete job tmvault-migrate --ignore-not-found
kubectl apply -f deploy/taylor-morrison/k8s/30-migrate-job.yaml
kubectl -n itops logs -f job/tmvault-migrate
```

The log must show, in this order:

1. `tmvault-migrate: database state = EXISTING`
2. `tmvault-migrate: current revision = 0029...`
3. Zero or more `tmvault-migrate: cancelling backend ...` lines. These are app queries older than
   60 s. They roll back and the app retries them.
4. `alembic upgrade head`, then `alembic current` showing **`0044`**
5. `tmvault-migrate: verify_runtime_schema OK`

What runs (details in `scripts/tm_findings/README.md`, "Migrations in this release"):

| Step | What | Time on a large database |
|---|---|---|
| `0030` | Flags backups the old stuck-backup cleanup wrongly marked COMPLETED (data only) | Seconds |
| `0031`, `0032`, `0034`, `0035` | Online index builds. Backups keep writing; none is on `snapshot_items`. | Minutes each (the `snapshots` indexes are the longest) |
| `0033`, `0036`, `0039`, `0042`, `0043` | New empty columns or new defaults (short table lock) | Under a second each |
| `0040`, `0041` | Indexes on `chat_blob_objects` | Seconds |
| `0044` | Removes chat rows an old cleanup orphaned in backups still running at upgrade time (data only) | Seconds |

There are no `0037`/`0038` (numbers were skipped on purpose).

**If it stops:**

- **Lock timeout** ("re-run; check idle in transaction"): nothing was changed. Run A5 again.
- **INVALID index** (an index build was cut off): the message names the index. On the primary, on
  its own and not inside `BEGIN`, run
  `psql "$DATABASE_URL" -c "DROP INDEX CONCURRENTLY <name>;"`, then run A5 again.
- Running A5 again is always safe. It continues from the last finished step.

### A6. Deploy the new build

```sh
cd deploy/taylor-morrison/k8s
kubectl apply -f 40-services.yaml -f 50-workers.yaml -f 55-worker-pdbs.yaml -f 60-frontend.yaml
kubectl -n itops get deploy -l stack=tmvault        # every Deployment READY
```

`backup-scheduler` stays at 0 replicas until A8. Hard-refresh the browser once: the Activity page
should show the new amber "unavailable attachment" chip on any export that needed it.

### A7. Repair chat sets (finding G), then cancel stuck jobs (finding F)

The order matters. Cancelling a job lets the cleanup delete that run's snapshot, and the repair
copies rows from it.

1. **Repair.** For each row of `g_before.txt` except `TOTAL`:

   ```sh
   psql "$DATABASE_URL" -v unusable_snapshot_id=<from the row> -v latest_good_id=<from the row> \
        -f g_repair_chat_set.sql
   ```

   The script ends with `ROLLBACK`, so the first run is a dry run. Check the counts, change the last
   line to `COMMIT`, then run it again. Running it twice is safe (the second run adds 0). If it
   prints `REFUSED`, stop and send us the output.
2. **Count again:** `psql "$DATABASE_URL" -f g_find_affected_chat_sets.sql > g_after.txt`. `TOTAL`
   must be 0.
3. **Cancel stuck jobs.** Run `f_list_stuck_backups.sql` again and cancel each `job_id` it lists
   through the API (`POST /api/v1/jobs/{job_id}/cancel`). Do not edit these rows by hand.

### A8. Check the bucket object lock, then start the scheduler

For each backup bucket, send us the output of:

```sh
aws s3api get-object-lock-configuration --bucket <bucket> --endpoint-url <storage endpoint>
```

Then start backups:

```sh
kubectl -n itops scale deploy/backup-scheduler --replicas=1
```

For the first test, include at least one chat user whose SLA policy has legal hold, and one chat
shared by two users. Run a manual backup from the UI, or wait for the schedule.

### A9. Check the upgrade

See C3. Also check that `g_after.txt` shows `TOTAL` 0, and that `f_list_stuck_backups.sql` returns
no rows.

### A10. Going back

The schema changes are additive (indexes, empty columns, one column default). To go back, redeploy
the previous image digests for services, workers and frontend. **Do not run `alembic downgrade`.**
We have not rehearsed a rollback, so the A1 snapshot is the safety net. Restore it only if
something is wrong with the data, because it drops every backup taken after it.

---

## Part B: Fresh install from scratch

Use a **new database and new buckets**. If you install in the same dev cluster as the old build,
keep the old database and buckets untouched until you are happy with the new install. Do not point
the new install at the old buckets.

### B1. What you need

- Kubernetes (the manifests target namespace `itops`), Harbor, `kubectl`, `psql`, Docker.
- PostgreSQL (the version used today; `tm_preflight.sql` prints it) with an HA primary, sized per
  `RUNBOOK.md` §3.
- S3-compatible storage (today Wasabi: `ONPREM_S3_*` in `10-configmap.yaml`) and new buckets for this
  install.
- The Entra ID app registrations from `RUNBOOK.md` §2: backup apps `APP_n_*` with admin consent, and
  the sign-in app `SPA_*`.

### B2. Create the database

Edit the database name in `01-db-bootstrap.sql` if needed (e.g. `tmvault_dev2`), then:

```sh
psql -h <primary> -U postgres -v pw='<new tmvault password>' -f deploy/taylor-morrison/k8s/01-db-bootstrap.sql
```

`DB_NAME` and `DB_SCHEMA` in `10-configmap.yaml` must match the database and schema the `tmvault`
role owns.

### B3. Secrets

Create `harbor-creds` (image pull) and `tmvault-secrets` with these keys:

`DB_PASSWORD`, `JWT_SECRET`, `ENCRYPTION_KEY`, `INTERNAL_API_KEY`, `RABBITMQ_PASSWORD`,
`REDIS_PASSWORD`, `ONPREM_S3_ACCESS_KEY`, `ONPREM_S3_SECRET_KEY`, `SPA_CLIENT_ID`,
`SPA_CLIENT_SECRET`, `SPA_TENANT_ID`, `APP_1_CLIENT_ID`, `APP_1_CLIENT_SECRET`, `APP_1_TENANT_ID`
(plus `APP_2_*` … for each extra backup app), and `SHAREPOINT_CERT_PEM_B64`.

Generate new values for this install. Do not copy them from the old one.

```sh
kubectl -n itops create secret generic tmvault-secrets --from-env-file=<file kept off the repo>
```

Create the secret **before** any service starts. Services read `INTERNAL_API_KEY` at startup.

### B4. Images and settings

1. Build and pin the images as in **A2** and **A3**.
2. In `10-configmap.yaml`, set this install's database, buckets and storage endpoint, and add
   `PROVIDER_SCOPED_ADMISSION_ENABLED: "true"` (see C1). Leave every other setting at its default. None
   of the A4 test overrides belong in a fresh install.

### B5. Apply, in this order

```sh
cd deploy/taylor-morrison/k8s
kubectl apply -f 05-netpol-egress-db.yaml -f 06-netpol-ingress-stack.yaml -f 07-pooler.yaml
kubectl apply -f 10-configmap.yaml
kubectl apply -f 20-rabbitmq.yaml -f 21-redis.yaml
kubectl apply -f 30-migrate-job.yaml && kubectl -n itops logs -f job/tmvault-migrate
```

The migrate log must show `database state = FRESH`, then the bootstrap schema, `alembic stamp 0006`,
`alembic upgrade head`, ending at **`0044`**. On an empty database this takes about a minute.

```sh
kubectl apply -f 40-services.yaml -f 50-workers.yaml -f 55-worker-pdbs.yaml -f 60-frontend.yaml
kubectl apply -f monitoring/        # optional: Prometheus alerts from RUNBOOK.md §5
kubectl -n itops get deploy -l stack=tmvault
```

### B6. Connect the tenant and run the first full backup

1. Sign in to the frontend with the SPA app and connect the Microsoft 365 tenant.
2. Let discovery list users, mailboxes, OneDrives and chats.
3. Create an SLA policy (new policies include Teams chats by default) and assign it to a **pilot
   group** first, as in `RUNBOOK.md` §4. The whole tenant's first backup takes days; see the sizing
   in §1.
4. Run a manual backup of the pilot group, or let the scheduler run it.
5. When the pilot's full backup is done, run it again. The second run is an incremental and must be
   much faster.
6. Widen the SLA policy to the rest of the tenant, in waves.

---

## Part C: Both paths

### C1. Settings

Every new setting and every changed default is in `scripts/tm_findings/README.md` → "Settings in
this release". You need to set only `PROVIDER_SCOPED_ADMISSION_ENABLED`. Watch these:

| Setting | Default | Note |
|---|---|---|
| `PROVIDER_SCOPED_ADMISSION_ENABLED` | `false`: **set `true` and keep it on** | Holds all workers together to 4 requests at a time per app per mailbox (Exchange's limit), coordinated through Redis. Without it, several workers on one mailbox go over 4 and Exchange throttles them: slow mail, and attachments that stay throttled for 10 minutes fail (`[ATT-FAIL] ... 429` in the logs; the mail backup ends PARTIAL). If you see any throttling (429s), check this is `true`. |
| `CHAT_CAPTURE_RESUME` | `true` | A long chat continues where it stopped instead of starting over. `false` gives the old behaviour. |
| `MAIL_REBASELINE_PER_NIGHT` | `20` | Upgrade only. Re-reads 20 old mailboxes a night in full, so Recovery reads them fast. `0` turns it off. |
| `MAIL_BATCH_PER_MAILBOX` | `4` | Keeps mail attachment batches inside Exchange's per-mailbox limit. Leave as is. |
| `MAIL_ATTACHMENT_HEAL_MAX` | `1000` | After a PARTIAL mail backup, the next runs re-fetch attachments it missed, up to this many messages per mailbox per run. A run that hits it stays PARTIAL and the next run continues. |
| `MAILBOX_ATTACHMENT_STREAMS` | `2` | Shared and room mailboxes fetch attachments over this many separately paced connections (1 to 4). Speeds up their first backup; Exchange's per-mailbox limit still applies. Leave as is. |
| `PROVIDER_5XX_DEFERRALS` | `5` | With `PROVIDER_SCOPED_ADMISSION_ENABLED` on, a request that keeps failing with a server error pauses the backup at most this many times in a row on one worker, then goes through the normal retries. Leave as is. |
| `PROVIDER_5XX_GIVE_UP_S` | `900` | A request that has kept failing with a server error for this many seconds (counted across all workers) is recorded as failed, so that folder is marked failed and the backup ends PARTIAL instead of retrying forever. The next scheduled run tries it again. Leave as is. |
| `CHAT_ATTACHMENT_SKIP_DOWNLOAD_ENABLED` | `true` | A chat attachment that is an unchanged, already-backed-up OneDrive file is linked, not downloaded again. |

**Do not** add an expiry (lifecycle) rule to a bucket that holds OneDrive backups: chat attachments
now link to those files.

### C2. What to expect from the first backups

- **Legal-hold, immutable or customer-key chat users:** their first chat backup on this build is one
  full read. After that, incrementals.
- **Chats Microsoft refuses to read** (403) whose Teams export shows no messages: listed in the
  backup's chat scope as `inaccessible_chats` (with a reason). They no longer make the user's backup
  PARTIAL. Every run tries them again.
- **Mail:** throttling on one mailbox now slows only that mailbox, not the whole app. Batches are
  capped at 4 per mailbox.
- **Online archive:** a failing folder is retried, then counted as failed. The backup ends PARTIAL
  instead of hanging.
- **Exports** of a chat with an attachment that was never captured now finish, with a
  `<name>.UNAVAILABLE.txt` note and an amber warning in Activity. Before, the whole export was
  refused.
- **Upgrade only:** up to 20 mailboxes a night show as manual full backups (the re-baseline).

### C3. Checks after the first backup

```sql
-- schema at head
SELECT version_num FROM alembic_version;                  -- 0044...

-- how the last day's backups ended
SELECT status, count(*) FROM jobs
WHERE created_at > now() - interval '1 day' GROUP BY 1;

-- nothing stuck
\i scripts/tm_findings/f_list_stuck_backups.sql            -- no rows
```

In the worker logs (grep):

- `provider_task_join_abandoned` and `provider_pace_wait_deferred` are rare. Many in a row means a
  stuck Microsoft call. `kill -USR1 <worker pid>` prints every task's stack.
- `chat_inaccessible` shows each refused chat that is now listed as inaccessible.
- `[ATT-FAIL]` with `429` means mailbox throttling. Check `PROVIDER_SCOPED_ADMISSION_ENABLED=true`.

For each backup that ended PARTIAL or FAILED, send us the job id and that worker's log for the run.

### C4. How this release was tested

- Full automated test suite: 8 shards, all passing.
- A 32-user synthetic Microsoft 365 tenant, fresh install, full backup then incremental (mail,
  online archive, OneDrive, calendar, contacts, Teams chats), with injected throttling and errors.
- Migrations: automated tests upgrade a database from Taylor Morrison's lineage to `0044`, build a
  fresh one from empty, and check that both end with the same schema. They also check the migrate
  Job's fresh/existing decision.

### C5. Known limits

See `scripts/tm_findings/README.md` → "Known limits in this release".
