# TM Vault: upgrade to this release, or install it from scratch

| | Commit | Repository |
|---|---|---|
| Backend | latest `master` (the commit that adds this guide) | `HeartCentrix/tm_vault_backend` |
| Frontend | `4484ef8` (or later on `master`) | `HeartCentrix/tm_vault` |

This guide has two paths. Pick one:

- **Part A: Upgrade** an environment that runs `5b00dad` (migration `0029`) or `94a3b99`
  (migration `0043`). All backups are kept. The database ends at migration `0045`.
- **Part B: Fresh install.** A new, empty database and new buckets, then a first full backup from
  scratch.

Parts C, D and E apply to both: settings and checks (C), the Entra ID apps and their permissions
(D), and restores and exports (E). **Read Part D before you start**: restores need write
permissions that the read-only backup apps from `RUNBOOK.md` do not have.

### Which build is running now?

```sh
psql "$DATABASE_URL" -Atc "SELECT version_num FROM alembic_version"
```

| Result | Running build | Follow |
|---|---|---|
| `0029...` | `5b00dad` | Part A, every step |
| `0043...` | `94a3b99` | Part A, every step (A5 runs only `0044` and `0045`; the A7 scripts find nothing to do on most databases, and running them is safe) |
| `0044...` | an earlier build of this release | Part A, every step (A5 runs only `0045`; the A7 scripts find nothing to do) |
| `0045...` | this release or later | Nothing to migrate. Deploy the images (A2, A3, A6) |
| no table / empty database | nothing | Part B |

Every command assumes the `itops` namespace and the Harbor registry in the manifests under
`deploy/taylor-morrison/k8s/`. Change them if your dev environment uses others.

---

## Part A: Upgrade from 5b00dad or 94a3b99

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
4. **Check the Entra ID apps** against Part D. Backups keep working with read-only apps, but
   restores, archive export and SharePoint list restore need the extra permissions and the
   certificate listed there. Add them now, so they are ready when the new build starts.

### A2. Build the images

On a machine with Docker and push access to Harbor:

```sh
# Backend: 21 images, tagged with the commit
git clone https://github.com/HeartCentrix/tm_vault_backend.git && cd tm_vault_backend
git checkout master
REF=$(git rev-parse --short HEAD)    # use this tag everywhere below
deploy/taylor-morrison/k8s/build-images.sh "$REF"

# Frontend
git clone https://github.com/HeartCentrix/tm_vault.git && cd tm_vault
git checkout 4484ef8
docker build --build-arg VITE_APP_VERSION=4484ef8 \
  -t harbor.taylormorrison.com/library/tmvault-frontend:4484ef8 .
docker push harbor.taylormorrison.com/library/tmvault-frontend:4484ef8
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
| `30-migrate-job.yaml` | `tmvault-job-service` (**required**: the digest there now predates this release, and the old image would stop short of `0045`) |
| `40-services.yaml` | all services |
| `50-workers.yaml` | all workers (`backup-worker` and `backup-worker-heavy` use the same image) |
| `60-frontend.yaml` | `tmvault-frontend` |

The YAML files are the source of truth: edit them directly (there is no generator).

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

Then **make sure one setting is there**, `PROVIDER_SCOPED_ADMISSION_ENABLED: "true"` (the `10-configmap.yaml` in this release already has it; add it if you keep your own copy; keep it on, see C1). It holds every worker to Exchange's limit of 4 requests at a time per app per mailbox, so mail attachment downloads are not throttled (429).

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
2. `tmvault-migrate: current revision = 0029...` (from `5b00dad`), `0043...` (from `94a3b99`) or
   `0044...` (an earlier build of this release)
3. Zero or more `tmvault-migrate: cancelling backend ...` lines. These are app queries older than
   60 s. They roll back and the app retries them.
4. `alembic upgrade head`, then `alembic current` showing **`0045`**
5. `tmvault-migrate: verify_runtime_schema OK`

What runs (details in `scripts/tm_findings/README.md`, "Migrations in this release"):

| Step | What | Time on a large database |
|---|---|---|
| `0030` | Flags backups the old stuck-backup cleanup wrongly marked COMPLETED (data only) | Seconds |
| `0031`, `0032`, `0034`, `0035` | Online index builds. Backups keep writing; none is on `snapshot_items`. | Minutes each (the `snapshots` indexes are the longest) |
| `0033`, `0036`, `0039`, `0042`, `0043` | New empty columns or new defaults (short table lock) | Under a second each |
| `0040`, `0041` | Indexes on `chat_blob_objects` | Seconds |
| `0044` | Removes chat rows an old cleanup orphaned in backups still running at upgrade time (data only) | Seconds |
| `0045` | Discovery staging unique key: lets a fresh install discover resources (short table lock; the table holds only in-flight discovery rows) | Seconds |

There are no `0037`/`0038` (numbers were skipped on purpose). From `94a3b99` only `0044` and `0045` run.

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
- The Entra ID app registrations: backup apps `APP_n_*` with **the permissions in Part D** and admin
  consent, the SharePoint certificate (Part D), and the sign-in app `SPA_*` (`RUNBOOK.md` §2).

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
Optional, only if at-rest backup encryption is enabled with the `env` key provider: `BACKUP_ENCRYPTION_MASTER_KEY_HEX` (64 hex characters).

Generate new values for this install. Do not copy them from the old one.
`SHAREPOINT_CERT_PEM_B64` is the base64 of one PEM file holding the private key and the certificate
whose public part is uploaded to the backup apps (Part D). Backup, discovery **and restore** use it.

```sh
kubectl -n itops create secret generic tmvault-secrets --from-env-file=<file kept off the repo>
```

Create the secret **before** any service starts. Services read `INTERNAL_API_KEY` at startup.

### B4. Images and settings

1. Build and pin the images as in **A2** and **A3**.
2. In `10-configmap.yaml`, set this install's database, buckets and storage endpoint, and keep
   `PROVIDER_SCOPED_ADMISSION_ENABLED: "true"` (already in the file; see C1). Leave every other setting at its default. None
   of the A4 test overrides belong in a fresh install.
3. **Storage key permissions.** Besides the shard buckets you create, the app creates one more
   bucket itself on the first chat backup: `chat-catalogue-<first 8 characters of the tenant id,
   without dashes>`. The storage key needs permission to create it (`s3:CreateBucket`), or create
   that bucket yourself beforehand with exactly that name. On a store with a shared bucket name
   space (Wasabi, AWS), if the name is taken by someone else the worker logs
   `catalogue bucket creation failed` and every chat file upload fails: tell us at once. On SeaweedFS,
   never create a volume collection with that name before the bucket exists (the bucket can then
   not be created).

### B5. Apply, in this order

```sh
cd deploy/taylor-morrison/k8s
kubectl apply -f 05-netpol-egress-db.yaml -f 06-netpol-ingress-stack.yaml -f 07-pooler.yaml
kubectl apply -f 10-configmap.yaml
kubectl apply -f 20-rabbitmq.yaml -f 21-redis.yaml
kubectl apply -f 30-migrate-job.yaml && kubectl -n itops logs -f job/tmvault-migrate
```

The migrate log must show `database state = FRESH`, then the bootstrap schema, `alembic stamp 0006`,
`alembic upgrade head`, ending at **`0045`**. On an empty database this takes about a minute.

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
| `GRAPH_WRITE_429_RETRIES` | `8` | A write to Microsoft 365 (restore, export staging, archive preview) that is throttled (429) waits the time Microsoft asks for and is sent again, up to this many times. Leave as is. |
| `GRAPH_WRITE_MAX_WAIT_S` | `900` | Longest single throttle wait a write accepts (15 minutes). A longer wait fails that item instead of holding the job. Leave as is. |
| `RESTORE_THROTTLE_PASSES` | `5` | A restore makes up to this many passes over the items that stayed throttled, each pass only over what is still missing. Items still throttled after the last pass are listed and the job ends PARTIAL. |
| `RESTORE_THROTTLE_WAIT_S` / `RESTORE_THROTTLE_MAX_WAIT_S` | `60` / `900` | Wait before the next restore pass, when Microsoft does not say how long; and the longest wait between passes. A cancelled job stops waiting within 15 seconds. |
| `MAIL_CREATE_UNCONFIRMED_RESENDS` / `ARCHIVE_IMPORT_UNCONFIRMED_RESENDS` | `2` / `2` | A mail or archive restore item whose create got a server error or timeout is looked up in the target folder first; only if it is not there is it sent again, up to this many times. Leave as is. |
| `RESTORE_URGENT_PREFETCH` / `RESTORE_NORMAL_PREFETCH` / `RESTORE_LOW_PREFETCH` / `RESTORE_HEAVY_PREFETCH` | `4` / `4` / `2` / `1` | How many restores and downloads each restore-worker pod runs at once per queue (up to 11 in all), so a small job no longer waits behind a long one. Downloads are still limited by `MAX_CONCURRENT_EXPORTS_PER_WORKER`. Lower these if the restore-worker pod nears its memory limit. |
| `ONEDRIVE_BACKUP_FILE_CONCURRENCY` / `PROVIDER_RESIDENT_BYTES` | `16` (TM configmap: `8`) / `536870912` (512 MiB) | OneDrive backup speed. A file under ~8 MiB reserves only its own size from the worker's download memory budget (`PROVIDER_RESIDENT_BYTES`), so up to `ONEDRIVE_BACKUP_FILE_CONCURRENCY` small files download at once per OneDrive backup. A file of ~8 MiB or more reserves ~80 MiB, so the 512 MiB default downloads about 6 such files at once per worker pod (128 MiB allowed only one). Measured on a real tenant, 40 medium files: 128 MiB took 150 s with a 219 MiB worker peak; 512 MiB took 40 s with a 373 MiB peak. The value can be raised for more parallel large-file downloads (e.g. `1073741824` = 1 GiB ≈ 12 at once) or lowered (e.g. `134217728` = 128 MiB, the old default) to leave more pod memory for other work. It is a hard cap on download buffers, not an allocation; stay well inside the pod's 8Gi limit and watch pod memory after changing either value. |

**Do not** add an expiry (lifecycle) rule to a bucket that holds OneDrive backups: chat attachments
now link to those files.

### C2. What to expect from the first backups

- **Files edited during a backup** (OneDrive, SharePoint, chat attachments) are saved at the version
  the backup downloaded. They no longer fail the backup.
- **Large chats** of any size finish: a chat read message by message continues where it stopped, and
  a chat Microsoft only lets us read through the Teams export now finishes in one go (it waits out
  throttling in place instead of starting again). A crash or deploy during that export restarts it,
  at most 3 times per backup, then the chat is named incomplete and the next backup reads it again.
- **SharePoint lists** backed up by this release keep each column's typed value (people, lookups,
  links, tags, numbers, dates). Rows backed up by older builds keep only the text shown on screen.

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
- **Teams channels:** each channel's first backup on this build lists its whole history once
  (Microsoft's change feed only reaches back about 8 months), including channels already backed up
  by an older build. A busy channel takes a while (about 20 minutes for 4,000 messages with 440
  images). After that, each run reads only what changed.
- **Chat links to files that were later deleted or renamed:** a deleted file is recorded as no longer
  available and no longer makes the chat PARTIAL; a renamed or moved file is found again by its id.
  A real permission problem (the app cannot read that site) still shows as PARTIAL.
- **Calendar:** each recurring series already in the backup is read once more to save its canceled
  occurrences, so restores and ICS downloads leave those dates out.
- **Entra:** a collection the app is not allowed to read (for example Conditional Access without
  `Policy.Read.All`, or Intune without a license) is listed in the snapshot as an optional gap. It no
  longer makes the backup PARTIAL. Restores add missing group members back and never remove live ones.
- **Contacts:** a requested full backup records contacts deleted since the last run as deleted.

### C3. Checks after the first backup

```sql
-- schema at head
SELECT version_num FROM alembic_version;                  -- 0045...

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

- **Automated suite** on the release code: 6,016 passed, 19 skipped. On PostgreSQL 14 one schema
  test cannot load (its fixture uses `transaction_timeout`, a PostgreSQL 17+ setting); it passes on
  PostgreSQL 18. It compares a fresh install at `0045` with the Taylor Morrison bootstrap and the
  older `5b00dad` lineage. A run on the exact `94a3b99` database upgraded `0043` → `0045` and passed
  the runtime schema checks.
- **Synthetic rehearsal** (32 users, shared and room mailboxes, archives, three SharePoint sites,
  throttling and provider errors injected): full backup, changes, incremental, on a fresh install and
  on an upgrade from `5b00dad`.
- **Real Microsoft 365 developer tenant** (17 users, shared and room mailboxes, two online archives,
  three SharePoint sites with typed lists, Teams chats and a 4,000-message channel), upgraded in place
  through each candidate to the release build:
  - Full backup, a day of changes, then incrementals: every workload ended COMPLETED, with no PARTIAL.
    Steady-state incrementals took about 3 minutes. A Teams channel's one-time history listing took
    about 20 minutes.
  - Restores and downloads, each verified against the original data (counts and SHA-256), 63 checks,
    none failed:
    - mail in place and to another user, with attachments, including inline images;
    - mail PST, EML and MBOX for a user, a shared mailbox and a room mailbox;
    - calendar restore and ICS (series kept, a canceled day left out);
    - contacts with photos, VCF, and nested contact folders;
    - OneDrive file, ZIP and restore;
    - SharePoint 70 MB file and typed list rows (people, links, tags, lookups) in place and to another
      site, and ZIP;
    - online archive preview, native restore, EML, MBOX and PST (PST opened and checked byte for byte);
    - Teams chat and channel exports (4,042 messages, 444 images).
  - Contacts deleted just before a full backup were recorded as deleted. A deleted chat file link no
    longer made the chat PARTIAL.
  - Entra: user restore, and a directory backup with the optional permissions granted, had no
    coverage gaps.
- Not tested live: Wasabi itself (the test VM uses SeaweedFS, which speaks the same S3 protocol).

### C5. Known limits

- SharePoint list restore: link (hyperlink) and tag (managed metadata) columns and people columns are
  written through SharePoint's REST API and need the SharePoint permission in Part D. Lookup columns
  are not restored into a different site (that site's lists hold other rows). People columns from
  rows backed up by older builds are not restored into a different site (no sign-in name was kept).
  Restoring list rows into a brand-new site is not supported (its lists do not exist yet).
- Restores into Microsoft 365 and archive exports do not share the backup's Microsoft request budget.
  A large restore during the backup window slows both down; items that stay throttled too long end
  the restore PARTIAL (run it again for them). Downloads of other kinds are not affected.
- Archive export briefly imports the selected items into a hidden folder of the user's own mailbox,
  reads them back, and then attempts to remove the folder. This was also the preview method in `5b00dad`.
- Opening single items of a resource with a very long history (years of daily backups) has not been
  timed at Taylor Morrison's size.
- See also `scripts/tm_findings/README.md` → "Known limits in this release".

---

## Part D: Entra ID apps and permissions

Each backup app (`APP_1_*` … `APP_n_*`) needs these **Application** permissions, with admin consent.
`RUNBOOK.md` lists only the read permissions; the rest are needed for restores and archive export.

| API | Permission | Used for |
|---|---|---|
| Microsoft Graph | `User.Read.All` or `User.ReadWrite.All`, `Group.Read.All` or `Group.ReadWrite.All`, `Directory.Read.All` | Discovery. **ReadWrite** variants: Entra user restore (profile, manager, group membership) |
| Microsoft Graph | `Mail.ReadWrite`, `Mail.ReadBasic.All`, `MailboxSettings.Read` | Mail backup and **mail restore** (`Mail.Read` is enough for backup only) |
| Microsoft Graph | `MailboxFolder.Read.All`, `MailboxItem.Read.All`, `MailboxItem.ImportExport.All` | Online archive backup, archive preview and **archive export** |
| Microsoft Graph | `Calendars.ReadWrite`, `Contacts.ReadWrite` | Calendar and contacts backup and **restore** |
| Microsoft Graph | `Files.ReadWrite.All`, `Sites.ReadWrite.All` | OneDrive and SharePoint backup and **restore** |
| Microsoft Graph | `Chat.Read.All`, `ChannelMessage.Read.All`, `Channel.ReadBasic.All` | Teams chats and channels |
| Microsoft Graph | `Policy.Read.All` (optional) | Conditional Access policy and security defaults capture. Without it the Entra backup records an optional coverage gap and stays COMPLETED, but CA policies are not captured |
| SharePoint | `Sites.FullControl.All` (with the certificate below) | SharePoint REST: site discovery, list backup, and **list restore** of link, tag and people columns |

The SharePoint REST API does not accept client-secret tokens. Create one certificate, upload its
public part (`.cer`) to every backup app (Certificates & secrets → Certificates), and store the PEM
(private key + certificate) base64-encoded as `SHAREPOINT_CERT_PEM_B64` in `tmvault-secrets`.

With read-only apps, backups work but restores into Microsoft 365 fail with 403, archive export
finds nothing, and SharePoint list restore notes every link, tag and people column as not restored.

---

## Part E: Restores and exports

- Use frontend `4484ef8` or later to see the reason for a **PARTIAL** export and download any
  artifact it produced. Inspect the result before treating the file as complete.
- After upgrading from a version that did not capture contact photos, run an explicit full backup
  for each Contacts resource that needs photo recovery. Use the new completed restore point
  for contact restore or VCF export. Existing restore points retain the data they captured.
- On the next SharePoint backup, older generic-list inventory is read again so the new restore
  point includes typed rows. Use the new completed restore point for list-item recovery.
- ICS exports expand a recurring series when its selected restore point includes cancellation
  information for the series master. Older or inherited masters export the captured event
  records without expanding the series.
- Native Calendar restore reapplies captured exclusions to the newly created series. The job reports
  incomplete cancellation replay when Microsoft Graph cannot confirm the destination occurrence.
- An explicit full SharePoint request re-enumerates the site's document libraries and typed lists.
  It can reuse identical files already stored by earlier backups. The restore-point type reflects
  the storage layout and can still show `INCREMENTAL`.
- Standalone Entra snapshots expose unavailable Graph collections in `entraCoverageGaps` in the
  snapshot API. Group restore can add verified captured memberships and preserves existing live
  members. Captured audit events, built-in roles, and other read-only records are downloadable.
- A job's result lists anything it could not restore (`manual_actions`), for example attachments
  Microsoft refused or SharePoint columns that could not be written. Items it could not restore make
  the job PARTIAL; run the restore again for them.
- Run large restores into Microsoft 365 outside the backup window (C5).
- **Archive preview (`enrichment-worker`).** Archive items are backed up as exact copies that the browser
  cannot show. When someone opens a user's archive in TM Vault, this worker reads the stored copies and saves
  previews of them: the opened page first, then the rest. It has no Microsoft access and never writes to a
  mailbox; items of earlier backups are converted the same way. An item it cannot read has no preview and is
  listed as failed in an export; its exact copy stays and can be restored. Backup, restore and export never
  wait on it.
  - **Upgrade:** earlier builds made previews by copying archive items through a temporary folder
    `_TMvault_enrich_...` of the user's own mailbox. Update `enrichment-worker` first, or keep it at 0 replicas
    until all pods are new: an old worker still works the old way. What such a worker left in Recoverable Items
    is recognised and not backed up as mail; Exchange removes it after its retention time.
  - **Rollback:** previews made by this version stay readable. Keep `enrichment-worker` at 0 replicas and
    `ENRICH_BULK_ENABLED: "false"` in the earlier version, or it copies archive items through mailboxes again.
    Exports from an archive do so too in the earlier version, for items without a preview.
  - **Turn previews off:** `ARCHIVE_ENRICH_NUDGE_ENABLED: "false"` in the ConfigMap and scale
    `enrichment-worker` to 0. Backup, restore and export are unaffected.
