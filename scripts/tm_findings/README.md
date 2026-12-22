# Taylor Morrison findings: scripts and upgrade steps

These are plain `psql` files. Only `g_repair_chat_set.sql` changes data. The others only read
(each runs inside `BEGIN READ ONLY … ROLLBACK`). The output holds ids, states and counts, never
message content.

| Script | What it is for | Finding | Changes data? |
|---|---|---|---|
| `tm_preflight.sql` | Shows the settings that decide how the new build writes chats: tenant legal hold and DR flags, SLA policies with legal hold, immutability or a customer key (and how many chat users each covers), how many chat users are already on the catalogue format, and the Postgres version. | Upgrade check | No |
| `f_list_stuck_backups.sql` | Lists backups that are stuck: still running, with no live worker, provider work, shard or catalogue capture behind them. | F | No |
| `g_find_affected_chat_sets.sql` | Lists failed or abandoned chat runs whose messages, attachments or hosted contents are missing from the chat set's latest good restore point. The last row, `TOTAL`, adds them up. | G | No |
| `g_repair_chat_set.sql` | Repairs one row of the list above: copies the missing rows into the latest good restore point and gives each chat it adds a name there, so that restore point's chat list keeps opening. It does not call Microsoft, does not move any read position and deletes nothing. | G | Yes |

## Steps, in this order

### a. Now, on the clone (old build still deployed)

```sh
psql "$DATABASE_URL" -f tm_preflight.sql               > preflight.txt 2>&1
psql "$DATABASE_URL" -f f_list_stuck_backups.sql       > f_stuck.txt   2>&1
psql "$DATABASE_URL" -f g_find_affected_chat_sets.sql  > g_before.txt  2>&1
```

Send us all three files. Do not cancel anything yet.

### b. Deploy the new build with default settings

Remove every test override, so each setting goes back to its default:

- `PROVIDER_WORK_ENABLED`
- `CHAT_CATALOGUE_WRITER_ENABLED`
- `CHATS_PARTITION_ENABLED`
- `CHAT_SPARSE_INCREMENTAL_ENABLED`
- `COPY_INTENT_SOURCE_STATEMENT_MS=600000`

Set one setting: `PROVIDER_SCOPED_ADMISSION_ENABLED=true` (keep it on; see the settings below).
Do not set anything else. Run the release's normal migration step. Keep the scheduler off.

### c. Repair the affected chat sets, then count again

For each row of `g_before.txt` except `TOTAL`:

```sh
psql "$DATABASE_URL" -v unusable_snapshot_id=<from the row> -v latest_good_id=<from the row> \
     -f g_repair_chat_set.sql
```

The script ends with `ROLLBACK`, so the first run changes nothing. Check the counts it prints,
change the last line to `COMMIT` and run it again. Running it twice is safe; the second run adds 0.
If it prints `REFUSED`, stop and send us the message.

Then count again:

```sh
psql "$DATABASE_URL" -f g_find_affected_chat_sets.sql > g_after.txt 2>&1
```

Every repaired row is gone and `TOTAL` is 0.

This step must come **before** step d. Cancelling a job lets the scheduler delete that run's
snapshot, and with it the rows the repair copies from.

### d. Cancel the stuck jobs

Run `f_list_stuck_backups.sql` again. For each `job_id` it lists, cancel the job through the API:

```
POST /api/v1/jobs/{job_id}/cancel
```

The cancel also stops the job's copy and provider work. Do not edit these rows by hand.

### e. Turn the scheduler on and test again

Include at least one chat user whose SLA policy has legal hold, and one chat shared between two
users. The legal-hold user's first chat backup on the new build reads all of their chats once
(see the settings below).

### Also check the bucket object lock

Legacy chat files and catalogue chat files go to different buckets. A legacy bucket may have a
default object lock (for example, the runbook's 30-day GOVERNANCE retention on `tmvault-shard-0`).
The catalogue bucket (`chat-catalogue-<first 8 characters of the tenant id>`) is created without
one. For each backup bucket:

```sh
aws s3api get-object-lock-configuration --bucket <bucket> --endpoint-url <storage endpoint>
```

Send us the output. If the legacy buckets have a lock and the catalogue bucket does not, chats
moving to the catalogue no longer get that lock.

## Settings in this release

| Setting | Default | What changed |
|---|---|---|
| `COPY_INTENT_SOURCE_STATEMENT_MS` | `60000` (was `5000`) | F. The slow attachment lookup now runs only in the emergency fallback (catalogue writer switched off). A timed-out lookup is retried twice; then its copy fails and the backup ends PARTIAL instead of stuck. Remove the `600000` override. |
| `CHAT_CAPTURE_DEADLINE_S` | `7200` (was a fixed 1,800 s) | D. Used only when `PROVIDER_WORK_ENABLED=false`. It now starts when the chat gets a capture slot, and it also bounds the live-wait check (was 1,800 s). |
| `CHAT_CAPTURE_RESUME` | `true` (new) | A long chat continues where it stopped after a deferral, lease loss or restart, instead of re-reading from the first page. Needs `PROVIDER_WORK_ENABLED=true`. Limit: any edit, reaction or delete on an already-read message between the two reads still restarts the chat from the first page (after 3 restarts it publishes PARTIAL), so a busy chat that takes hours per read can still fail to finish. On by default: a read-only probe on a real tenant (2026-12-04) showed `createdDateTime lt` with `$orderby=createdDateTime desc` returns exactly the unfiltered message ids, in order (135/135 checks, chats up to 1,937 messages). To re-check on TM's largest chats, run `scripts/tm_findings/probe_resume_filter.py` (read-only, prints counts only). `false` keeps the old behaviour (a restarted chat is re-read from the first page). |
| `CHAT_CAPTURE_RESUME_SECOND_PASS` | `true` | With `CHAT_CAPTURE_RESUME`, the second read of a chat resumes too: the next turn lists only older messages and checks each one, and the count, against what the first read saved. Needed whenever one read of a chat outlasts the gap between deferrals: under Teams throttling that gap can be ~20 s (dev tenant, 2026-12-10). On by default since the same probe; `false` re-reads pass 2 from the newest message after every deferral. |
| `CHAT_OVERLAY_DIFF_RULE` | `false` (new) | A chat backup stores only what changed since its full base far more often: the 25% rule is checked on the previous backup's changed rows (not on whole changed chats), and a run with no cursor or with every chat changed is still a delta. The base is still renewed every `CHAT_OVERLAY_MAX_AGE_DAYS` (7). Log line `chat_overlay_compacted` shows the changed rows per backup. `false` keeps the old behaviour. |
| `CHAT_DELTA_PROMOTE_ON_PARTIAL` | `true` | Any run that published chats moves the feed checkpoint. The next run links only chats COMPLETE in that backup, each after a fresh direct check; every other chat (incomplete, failed, new) is read again. A checkpoint older than the newest settled backup (upgrade) restarts the feed at that backup. `false`: only a complete run moves it, as before; a user with a chat that never completes then replays the feed from the last complete run every time. It can be switched either way between runs. |
| `CHAT_ALLMESSAGES_CHANGE_SWEEP` | `false` | An optional sweep prioritizes direct probes. A silent feed cannot certify a chat. |
| `ARCHIVE_VERIFY_ROOT_COUNT` | `true` | Cross-check a single-page root against its parent and use folder delta for missing siblings. See [recovery checks](../../engineering/backup-recovery-1216.md). |
| `CHAT_RESUME_CHECKPOINT_S` | `60` (new) | How often a chat's resume cursor is saved. A turn's first page always saves, and the interval starts only once a save has moved the cursor. |
| `PROVIDER_UNIT_MAX_AGE_S` | `604800` | Now counted from the last progress (a saved chat cursor or a finished chat), not from when the work started. Progress also moves the deadline of the turn that is running. |
| `PROVIDER_UNIT_MAX_TOTAL_S` | `2592000` (new) | Absolute ceiling on that extension, from when the unit was created (30 days). |
| `MAIL_BODY_INLINE_MAX_BYTES` | unset = off (new) | P3. When set to N, a mail message whose JSON is over N bytes is written to the tenant's `email` blob container first, and its `snapshot_items` row keeps only the list fields (subject, sender, recipients, dates, bodyPreview, folder) plus `raw_in_blob`. The full carry also moves the prior backup's old bodies the same way (limited by `MAIL_BODY_EXTERNALIZE_BUDGET_S`). Never on the `azure_blob` backend. The readers that open, restore and export mail read both kinds of row in every build from this release on. **Enable at TM only after:** this release's snapshot-service and restore-worker run on every replica for at least one release; the in-pod Wasabi GET probe shows a warm p95 of 60 ms or less; then set `2048` on the backup workers and watch the `[MAIL_OPEN]` log lines (`style=blob` p95 within 100 ms of `style=row`) for 7 days. **Rollback rule:** once any row has `raw_in_blob`, never deploy a snapshot-service or restore-worker image older than this release (it would show and export the slim row without a body). Roll back by unsetting this setting only; rows already moved stay readable. |
| `MAIL_BODY_EXTERNALIZE_BUDGET_S` | `600` (new) | P3. Time limit for moving one prior backup's old mail bodies before a carry. What is left moves at a later carry. |
| `RECOVERY_ANCHOR_FAMILIES` | `mail,archive,chat` (new) | P4. Recovery reads a stamped mail / archive restore point as that backup's own inventory instead of unioning every earlier backup: browse, mail search box, folders, tab badges, whole-point restore and export all show the mailbox as captured at that backup, so mail deleted at the source is absent from points after the deletion was detected and still restorable from earlier points. The chats badge counts the newest catalogue backup alone. Backups taken before this release have no stamp and read exactly as before. `''` (empty) is the rollback: every reader uses the old union. Nothing is deleted from backups. |
| `INVENTORY_STAMP_ENABLED` | `true` (new) | P4. Backups mark the restore points Recovery may read alone. `false` stops new marks (existing ones still count). |
| `ARCHIVE_BROWSE_SQL` | `true` (new) | P4. The Online Archive tab (items and folders) is deduplicated and paged in Postgres; the newest version of an item decides its tab. `false` is the old path that loads every archive row of the history into the snapshot service (out of memory on large archives); kept for one release. |
| `MAIL_REBASELINE_PER_NIGHT` | `20` (new; `0` = off) | P4 Phase 2b. Mailboxes backed up before this release keep the old (slower, history-long) Recovery read until one backup re-reads them in full. With a value N > 0 the backup scheduler picks at most N such mailboxes each night (no stamped restore point, saved folder cursors, no backup running, and only mailboxes it already backs up: active, on an enabled SLA policy that covers mail, in an active tenant, licensed), drops their saved mail cursors and starts a full backup of each right away. Cost: Graph traffic of about one initial backup per mailbox. A mailbox is picked again only if its newest backup is still unmarked `MAIL_REBASELINE_RETRY_DAYS` later. These runs show as manual backups. Set it to `0` to stop at any time; nothing else changes. At 20 a night, 5,000 legacy mailboxes take about 250 nights; raise it in quiet periods to go faster. |
| `MAIL_REBASELINE_HOUR_UTC` | `2` (new) | The quiet hour (UTC) the re-baseline runs start in. A value that is not 0-23 logs a warning and uses 2. |
| `MAIL_REBASELINE_RETRY_DAYS` | `7` (new) | See `MAIL_REBASELINE_PER_NIGHT`. |
| `MAIL_REBASELINE_MAX_ATTEMPTS` | `2` (new) | A mailbox still unmarked after this many re-baselines (it never finishes a full read) is left on the old read for good. |
| `GRAPH_GLOBAL_RPS` / `GRAPH_GLOBAL_BURST` | unset = `max(200, apps x 90)` / `max(400, 2 x rate)` (was a fixed `200` / `400`) | The one fleet-wide Graph bucket (all apps, all workloads) now grows with the number of configured apps (`APP_n_CLIENT_ID`), because Microsoft's limits are per app: 90 rps per app = 60 (the per-app pace for mail, OneDrive and other work) + 30 (chat at full speed). 1 app stays at 200 / 400; 30 apps get 2,700 / 5,400. A set value still wins. Remove any old override below `apps x 90` (e.g. `200`), or chat across 30 apps is capped by it. |
| `CHAT_EXPORT_FALLBACK_ENABLED` | `true` (new) | A chat Microsoft refuses to read directly (403, e.g. a chat hosted in another tenant) is captured from the user's own Teams export (`getAllMessages`, no charge) instead of failing. A refused chat whose export holds no rows is listed as inaccessible (see the "Refused chats with no export rows" row). `false` is the old behaviour. |
| `CHAT_GRAPH_MESSAGES_RPS`, `_HOSTED_CONTENTS_RPS`, `_HOSTED_VALUE_RPS`, `_USER_CHATS_RPS`, `_ALL_MESSAGES_RPS` | `16`, `40`, `48`, `16`, `160` (new) | Chat request pace per Graph route, per tenant and app (below Microsoft's per-route limits). Leave at the defaults. |
| `CHAT_SHARED_WAIT_SECONDS` | `15` (new) | How long a chat shared by two users waits for the other user's capture before checking again. |
| `DISCOVERY_PROBE_TIMEOUT_S` | `300` (new) | Discovery now probes each (user, workload) independently and dispatches each workload as soon as its own probe ends. One slow or failing workload (e.g. contact folders answering 503) no longer holds back chats, mail or anything else. This bounds one probe. |
| `TIER2_DISCOVERY_USER_CONCURRENCY` / `TIER2_DISCOVERY_MESSAGE_CHUNK_SIZE` | `4` / `25` | Users probed at once per discovery worker, and users per dispatch message. At 5,000 users: `10`-`20` users at once, with 2-4 discovery workers. |
| `PROVIDER_TASK_JOIN_TIMEOUT_S` | `30` (new) | If one stuck Microsoft call ignores a stop, the backup turn waits at most this long, logs `provider_task_join_abandoned` naming the task, and the work resumes later. Late writes from the abandoned task are rejected. |
| `MIGRATE_CANCEL_OLDER_THAN_S` / `MIGRATE_CANCEL_GRACE_S` / `MIGRATE_SKIP_ORPHAN_CANCEL` | `60` / `10` / unset (new, migrate Job) | Before migrating, the Job cancels the app's queries older than 60 s and terminates them after 10 s, so a forgotten long query cannot stall an index step (seen: 4 min on `0031`). Any app transaction older than 60 s at upgrade time is rolled back. Set `MIGRATE_SKIP_ORPHAN_CANCEL=true` to skip. See RUNBOOK.md. |
| `PROVIDER_SCOPED_ADMISSION_ENABLED` | `false` | Caps concurrent Graph calls per (app, mailbox) at `PROVIDER_RESOURCE_CONCURRENCY` (4, Exchange's limit), so mail attachment downloads stop drawing 429s. Its admission queue is now one queue per contended scope (before: one fleet-wide queue that made backups about 15x slower; fixed in this release, bench: same work 8.3 s off vs 5.2 s on with 0 429s). The default stays `false`; **set it to `true` at Taylor Morrison and keep it on.** Our 32-user rehearsal with it off drew 87,172 mailbox 429s (all from the 4-per-mailbox limit, with several workers on one mailbox) and 152 mail attachments that stayed throttled for 10 minutes and failed. If you see any throttling (429s), check this is `true`. Needs Redis (`REDIS_ENABLED`). |
| Mailbox 429s | always on (new) | A 429 on one mailbox's route now backs off that mailbox only (it honours `Retry-After`). Before, three such 429s in 60 s halved the whole app's request rate to 0.25/s for every user and workload on that worker: the main cause of slow mail and of a silent archive stall. 429s that are not tied to one mailbox still slow the app as before. |
| `MAIL_BATCH_PER_MAILBOX` | `4` (new) | Mail attachment `$batch` calls (message-id lookup, reuse probe, attachment listing) carry at most this many requests for one mailbox, Exchange's per (app, mailbox) concurrency. Before, 20 per batch drew about 16 429s each. Throttling inside a `$batch` now also backs off only that mailbox, never the whole app. Shared/room mailbox attachment requests use the same limit (were 8 at a time). |
| `MAIL_ATTACHMENT_HEAL_MAX` | `1000` (new) | A mail incremental whose history includes a PARTIAL backup re-fetches attachments of messages that have no attachment row at all (the attachment step died part-way; later incrementals fetch only changed mail, so those were never retried while newer backups said COMPLETED). At most this many messages per mailbox (per shard) per run; a run that hits it settles PARTIAL so the next run continues. Attachments recorded as failed are not retried. A history with no PARTIAL backup skips the check. |
| `MAILBOX_ATTACHMENT_STREAMS` | `2` (new) | Shared/room mailboxes ran their whole backup on one GraphClient, and GraphClient paces requests per instance (`GRAPH_STREAM_PACE_REQS_PER_SEC`, default 8/s), so one mailbox was one stream: on the test VM 0.35 requests in flight against Exchange's 4. The attachment step now spreads messages over this many clients on the same app (each its own pacing), clamped to 4; `MAIL_BATCH_PER_MAILBOX` and the fleet-wide admission still cap concurrency per mailbox. Same effect as splitting the mailbox across workers for the slow step, without shard coordination. |
| `PROVIDER_5XX_DEFERRALS` | `5` (new) | With `PROVIDER_SCOPED_ADMISSION_ENABLED=true` the admitted client paused the turn on every 5xx read with no limit, so a route that always fails (one user's contact folders answering 503) paused its backup forever: 7,315 pauses in 6 h on the test VM, the job never finished and each scheduled run stacked another stuck snapshot. Now a 5xx pauses at most this many times in a row per request (per worker, 15 min window); then the caller's normal bounded retry records the failure and the backup settles PARTIAL, as with admission off. 429s still always pause. Above the archive walker's own 3-turn rule, which still acts first for archive folders. |
| `PROVIDER_5XX_GIVE_UP_S` | `900` (new) | The bound that actually ends it: the per-turn retry budget restarted with every new turn (~90 turns in 35 min), so a route that never recovers still never settled. The first-failure time of each request is now kept fleet-wide in the admission Redis (this worker's memory without Redis); once a request has answered 5xx for this long it raises the same `GraphRetryExhaustedError` the admission-off path raises, the handler records the folder failed and the snapshot settles PARTIAL. A success clears the clock. |
| `PROVIDER_PACE_WAIT_S` | `60` (new) | Inside a backup turn, waiting for the app's request pacing is capped at this; then the turn pauses (`provider_pace_wait_deferred`) and resumes later, instead of waiting silently. `kill -USR1 <worker pid>` prints every task's stack, for diagnosing a stuck worker. |
| `CHAT_ATTACHMENT_SKIP_DOWNLOAD_ENABLED` | `true` (new) | A chat attachment that is a OneDrive file whose exact version (eTag, size, quickXorHash) is in one of that drive's 3 newest backups is linked to the stored file without downloading it. Any doubt or lookup error downloads as before. `false` turns it off. |
| Archive folders | always on (new) | A folder answering 500 is retried once, then counted as failed; 502/504 is retried over 3 turns, then counted as failed; the archive backup ends PARTIAL instead of stalling. Reads cut short by the backup's own pauses no longer use up the repair retry, and a transient error re-reading folder counts is retried before the folder is marked unresolved. |
| Chat membership | always on (new) | A user who left a chat is backed up only up to their leave; if they are added back, from the history Teams shows them again. Older backups that already hold post-leave messages are unchanged. |
| Refused chats with no export rows | always on with `CHAT_EXPORT_FALLBACK_ENABLED` (new) | A chat Microsoft refuses to read (403) whose user's full Teams export (all history up to now) finished without error and holds no rows for it is listed in the backup's chat scope under `inaccessible_chats` (chat id + reason "Microsoft refused access; its Teams export shows no messages to this user") and counted in `inaccessible_chat_count`; it no longer makes that user's chat backup PARTIAL. The backup holds no messages for it: Microsoft gives no way to prove it is empty (on qfion, chats with a message showed the same signs). If the export sweep fails, the chat stays in `incomplete_chats` and the backup is PARTIAL as before. A chat backed up complete earlier keeps that earlier copy. Every run tries the chat again; rows that appear are backed up as usual. Log line: `chat_inaccessible chat=<id> reason=refused_export_empty`. Chats hosted in another tenant stay in `external_tenant_chats`. |
| Chat attachments | always on (new) | An attachment already stored for the tenant (by another chat, or as a OneDrive file at the same version) is linked, not stored again. A linked file is deleted only when no backup of either kind, and no legal hold, still needs it. |
| Chat export and restore ZIP | always on (new) | A chat with an attachment that was never captured (e.g. its sharing link was already dead) exports with an `<name>.UNAVAILABLE.txt` note in its place, and the job result counts `unavailable_attachment_count`. Before, the whole export was refused. An attachment that was captured but is now missing or damaged in storage still fails the export. |
| Chat users with legal hold, immutability or a customer key | catalogue writer | These users now use the catalogue writer like everyone else. Their first backup on this build is one full chat capture. The legacy writer is used only if `CHAT_CATALOGUE_WRITER_ENABLED=false` (emergency switch), and only for users never moved to the catalogue. |

## Do not

- Do not add an expiry (lifecycle) rule to a bucket that holds OneDrive backups. Chat attachments now
  link to the same stored files; the backups decide when a shared file may be deleted.
- Do not run with `PROVIDER_SCOPED_ADMISSION_ENABLED` off (see above).

## Known limits in this release

- The chat attachment download is skipped only when the OneDrive file was captured in one of that
  drive's 3 newest backups (an old unchanged file is still downloaded once, then linked).
- Backups taken before this release can hold chat messages from after a member left. They are kept as
  they are.
- A persistent 503 without `Retry-After` on an archive folder is still retried as throttling without a
  limit (not seen in tests).
- Mail restore lists the mailbox's restore points once per restore (one index probe per point): about
  0.2 s at 2,000 points. Flat rows, but not yet flat probes; a later release removes it.
- A mailbox backed up before the upgrade gets the faster Recovery read only after its nightly full
  re-read (`MAIL_REBASELINE_PER_NIGHT`, 20 a night by default).

## Data change in this release

Migration `0030` (part of the normal migration step) flags backups that the old stuck-backup
cleanup marked COMPLETED although the worker died before finishing them. They keep their status
and still restore what they hold, but no later backup builds on them. `g_find_affected_chat_sets.sql`
already lists them, before and after the migration.

## Migrations in this release

All of them run in the normal migration step, in this order. None of them rewrites a table, and
none builds an index on `snapshot_items`, so none is as slow as the earlier `snapshot_items` steps.

| Migration | What it does | Expected time |
|---|---|---|
| `0031` | Index on `snapshots` for "previous backup of this resource" lookups. | Several minutes on a large `snapshots` table. |
| `0032` | Two indexes for the Recovery list: one on `resources`, one on `snapshots` (restore points only). | Seconds for `resources`, minutes for `snapshots`. |
| `0033` | Adds an empty column to `snapshot_chat_inventories`, so live chat progress counts each chat once. | Under a second once it gets its lock. |
| `0034` | Two more `snapshots` indexes for history lookups, plus indexes on `archive_item_work`, `chat_capture_attempts`, `snapshot_chat_inventories` and `copy_work_tasks`. | Minutes. The two `snapshots` indexes are the longest. |
| `0035` | Index on `copy_workflows` for the old-work cleanup. | Seconds. |
| `0036` | New SLA policies back up Teams chats unless told not to (column default changes to true). Existing policies are not changed. | Under a second once it gets its lock. |
| `0039` | Adds an empty `snapshots.inventory_stamp` column and an index over the (initially no) rows that have it: which restore points Recovery may read alone. Railway: `scripts/2026_12_04_inventory_stamp.sql`, applied before the new build starts. | Under a second for the column once it gets its lock; seconds for the index. |
| `0040` | Index on `chat_blob_objects (tenant_id, sha256)`: a chat attachment already stored for the tenant is linked, not stored again. Railway: `scripts/2026_12_04_chat_blob_content_index.sql`. | Seconds. |
| `0041` | Partial index on `chat_blob_objects (path)` for chat attachments linked to an already-stored OneDrive file (not stored again); every blob delete checks it. Railway: `scripts/2026_12_04_chat_blob_external_path_index.sql`. | Seconds (only linked rows are indexed). |
| `0042` | Adds an empty `chat_blob_objects.source_resource_id` column: a chat attachment linked to a stored OneDrive file reads it from that file's storage shard. Existing rows stay NULL and read as before. Railway: `scripts/2026_12_04_chat_blob_source_resource.sql`, applied before the new build starts. | Under a second once it gets its lock. |
| `0043` | Restores the column defaults of the chat catalogue tables (and respells two copy-work defaults) on a database first installed by an older release, which built those tables without them. Existing rows are not changed; a no-op on Taylor Morrison's 0006 lineage. Railway: `scripts/2026_12_04_chat_catalogue_server_defaults.sql`. | Under a second once it gets its locks. |
| `0044` | Deletes chat rows the old release's cleanup left in backups still running at upgrade time (it removed a crashed chat capture but not the rows it had written; that chat's next capture then failed and the backup ended PARTIAL). Only running backups, only rows no capture of that backup holds; finished backups are not touched. A no-op on a fresh install. | Seconds. |
| `0045` | Discovery staging unique key: lets a fresh install discover resources. Adds the unique key on `resource_discovery_staging (run_id, tenant_id, resource_type, external_id)` that discovery's upsert needs, after deleting duplicate staged rows (staging is transient), and drops the non-unique lookup index it replaces. A fresh install and a database first installed by an older release lacked it, and every discovery scope failed (0 resources). A no-op where the key already exists. | Seconds. |

The index steps (`0031`, `0032`, `0034`, `0035`) build online: backups keep writing. Each build
first waits for every transaction already open on its table. A long backup transaction, or a
session left idle in a transaction, makes the step wait that long. It does not fail; it waits.

`0033`, `0036`, `0039` (its column), `0043` and `0045` need a short table lock. If they cannot get it within `MIGRATION_LOCK_TIMEOUT`
(10 s), they stop and change nothing. Just run the migration again, in a quieter moment if needed.

If an index step is stopped part way (job killed, pod restarted, connection lost), Postgres keeps
a broken (INVALID) index. The next run refuses and names it. Drop it, then run the migration again:

```sh
psql "$DATABASE_URL" -c "DROP INDEX CONCURRENTLY <index name from the message>;"
```

Run that on the primary, on its own (not inside `BEGIN`).
