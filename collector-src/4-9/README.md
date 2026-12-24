# TM Vault diagnostics 4-9 build 5f (backend 731bba0e, 016ed26c, 4b24f41d or de18e14b)

### Run once

From a writable folder in the **TM Vault admin terminal**:

```sh
python3 -I TMvault-collect-4-9.zip --read-only --no-exec --mask-folder-paths --archive-probe --link-probe
```

This is the command of the earlier builds plus the two named checks. Without them the run is the same as before.
Nothing is written to the database, storage, queues or Microsoft 365, and no backup is interrupted.

**The two named checks** ask Microsoft Graph why it refuses what the backup could not read. Both run inside one backup-worker
pod (`kubectl exec`, with your existing permission) with TM Vault's existing app access. Each: GET requests only, at most 200, at
most 2 per second, Retry-After honoured, stops at the first 401, ends after 240 s. Anything but a GET is refused by the script itself (the
one exception is the sign-in for the app's own token). The banner shows the numbers before they start
(5 s to press Ctrl-C). Ctrl-C during a check ends the checks; what was answered is kept and the ZIP is written. They keep only
HTTP status, Graph error codes, request ids, yes/no answers and counts. No names, ids or addresses.

- `--archive-probe`: at most 50 archive folders that the pilot users' newest finished archive run could not fully list. For each, the
  folder itself, its child-folder list and its change listing, at the mailbox route the backup used and at the mailbox of the
  listing that named it. Then the **archive questions**, for the newest finished archive run of every pilot user: at most 400 more requests in
  at most 10 minutes (usually 3 to 6), each question with a limit of its own; a limit that is hit is printed. The answers stand on the first page under
  "Archive: what this run found" and in full in archive_probe.json (what_this_run_found). Mailboxes are called m1 (main archive), m2 ...
  - how many folders and items Microsoft counts in each mailbox of the archive, next to what the backup stored there;
  - whether the main archive answers its list of all folders, and whether it names the child folders that the ordinary listing leaves out;
  - for at most 4 folders where Microsoft counts more items than it lists: eight ways to read the folder, compared with each other;
  - whether an auxiliary mailbox accepts the main archive's folder ids, and where the main archive redirects to;
  - Recoverable Items of the archive: where they are, how many, and whether Microsoft lists their items to the app (one item id is asked for, no content; an export is not
    tried).
  Only numbers, yes/no, HTTP status, Graph error codes and request ids leave the pod. Item ids are compared in the pod's memory. As in every backup, a
  change listing can make Exchange keep a small sync record of its own in a hidden system folder.
- `--link-probe`: chat file links that failed, at most 10 addresses per kind of failure. The request the backup makes; whether
  the link opens a SharePoint page, list or site instead of a file; for a locked OneDrive, whether its owner's account exists, is enabled
  and has a SharePoint plan (reads the directory by the sign-in name in the address, and the deleted users if the app may).
- **Refused chats** (comes with `--link-probe`, runs last): one GET request for every chat Microsoft refuses to read, from the record of
  each pilot user's newest finished chat run: whose chat it is, and whether it holds a message. **This reads Microsoft's chat list entry
  of those chats, including the preview of the last message; the preview is only classified (no message, a user message, a system event,
  deleted) in the pod's memory, and no message text is kept or shown.** For a small sample it repeats the read the backup makes.
  It has its own limits: 2 requests per second, about 7 minutes for 700 chats, never more than 3,000 requests or 30 minutes; it stops
  after 3 throttled answers or 5 failures of the service in a row. The other results are complete before it starts.
  Add `--no-chat-probe` to leave it out, or use `--chat-probe` alone.

`--no-exec` still skips the reads of `/proc` in every worker pod; it does not switch the two named checks off.

What is new in build 5f:
- The archive questions above. They replace the archive item count of 5e, whose number for Recoverable Items never came: Microsoft's list of all folders does not
  name the top folder it started from.
- START-HERE says in its first lines which backend build it found (from the code in the worker pod, else the image tags, else what the runs left in the database)
  and whether that build has the fixes for cards, locked files, links and refused chats. On a build that has them the chat list shows what has settled and what is
  still open, and how that ends; "expected to settle with the next build" stays for the older build.
- Newer builds write names in two more places, which are masked now: mail folders after a dash or semicolon in a run's reason, and Microsoft's whole answer in the
  log line `provider_error_unclassified` (the line is counted, not kept).
- With `--no-chat-probe` the page says which option to drop to get the refused-chat check.

What is new in build 5 (5e adds the archive item count, names the refused-chat check when it was left out, and keeps folder names out of
run reasons, where a lower-case name passed the mask; 5c and 5d add the refused chats; 5b adds, for each archive folder, what changed since the backup):
- START-HERE opens with a checklist: per user, every reason that keeps chats PARTIAL, with counts, and how it is expected to end.
- Failing chat links by the container they point into (SitePages, Lists, _layouts, contentstorage, default library, other
  library under an anonymous key, site root), next to the links of the same kind that worked. Locked files by OneDrive.
- Refused chats per user: the complete count of the newest finished run, by kind, and whether the user's Teams export answered. Group threads, posts and attachments stored per run, and
  the kind of storage in use.
- The heaviest database reads may take up to 60 s each (5 minutes together) instead of 5 s. They stay read-only, with a 100 ms
  lock limit, one connection and no parallel workers. If one still times out, START-HERE says so in its second line.

What was new in build 4 (same reads, no new kind of access):
- Chat files Microsoft answered only during the file lookup (no final status saved) are now counted and explained: lookup
  stage, Microsoft status and code, link class, chat key, users, number of backups. START-HERE shows one line per cause
  and whom it keeps PARTIAL in the newest finished run.
- Two checks at the top of START-HERE: files left unknown because the certificate-app lookup was not performed, and
  SharePoint links with a raw `#` that were recorded as missing.
- "build records" says for archive folders whether the build lacks the record, has it with no gap folder, or how many gap rows.

What was new in build 3:
- **db_facts.json** and the **Per-user verdict** at the top of START-HERE.txt: read first from the database, so the answer
  does not depend on worker logs (kubectl keeps only each container's current file). Covers every run in the window:
  chat attachment failures per attachment (Microsoft status, code, innerError code, request ids, link class, cycles,
  first/last seen, settled or not) and the working links of the same chats; chats Microsoft refuses (who tried, answer,
  chat type, hosted here or elsewhere, export sweep window/rows/seconds, last successful direct read); per-cycle chat
  accounting (every turn's phases, paths, checks, requests, Microsoft Retry-After vs our pacing, feed position age);
  delta-feed misses; archive gap folders across runs (codes, the check that rejected the count re-read, route mismatch)
  and ANALYZE/classify timings; sizing (chats per user, shared-chat overlap, durations, new items per cycle).
  On backend 731bba0e the fields it does not keep say `not_recorded_by_this_build`.
- Fixes: trace lines with an empty Retry-After are no longer counted as Microsoft throttling; settled `metadata_only` and
  `resolved` trace stages are labelled as such; teams_worker records over the size limit are kept as counts
  (`over_size_limit`); the Pods line names which containers restarted; START-HERE states which window the database
  facts and the logs each cover. The database budget is 210 s (was 150 s) so the facts never starve the older sections.

---

# TM Vault diagnostics 4-9 build 2 (backend 731bba0)

### Run once

From a writable folder in the **TM Vault admin terminal**, with the same PostgreSQL login and Kubernetes context used for 4-8:

```sh
python3 -I TMvault-collect-4-9.zip
```

**This build is not strictly read-only.** After all read-only collection is finished it runs two active checks
(banner + 5 s pause first; Ctrl-C or `--read-only` skips them; `--no-stack-dump` / `--no-probe` skip one):
1. Stack dump: `kubectl exec` into each backup-worker pod, verify via /proc that the target is the backup-worker
   process and that it handles SIGUSR1, then send SIGUSR1. The worker keeps running and prints its asyncio task stacks
   to its own log; two samples 20 s apart are read back (file:line:function only).
2. Graph check (when enabled): GET-only Microsoft Graph requests from inside one backup-worker pod with the application's
   existing credentials, for up to 20 already-failing items per failure family (max 50 items, 150 requests, 2/s, stops at
   the first 429/503, 120 s). Records Microsoft's status, error and innerError codes, request ids, Retry-After and the
   permission names in the app token. Credentials, ids, URLs and names never leave the pod.
Nothing is written to the database, storage or queues and no backup is interrupted.

If kubectl logs were already rotated (START-HERE "Worker log retention" shows ROTATED / NO LINES) and you saved the worker
logs earlier, add `--worker-log <file>` (plain or .gz, one file, lines as written by the worker or by kubectl --timestamps;
use `--since` if the file is older than the window). The file is parsed with the same rules as live logs.

It runs for about 3-6 minutes and prints the path of one file, **TMvault-evidence-4-9-<time>-<id>.zip**, in the current folder. Review START-HERE.txt inside it, then send only that ZIP through your approved channel. Nothing is uploaded.

What it reads (read-only part):

- PostgreSQL: current non-idle sessions, blocking pairs, lock summary, selected settings, table and index statistics, schema and server version; every backup run in the window by type and status; all runs of the six pilot users with chat attempt, coverage, saved error and archive folder summaries. One psql client at a time, `BEGIN READ ONLY`, 5 s statement and 100 ms lock limits. These reads continue when the database is busy and stop only on connection pressure.
- Kubernetes (namespace itops): all pods (restarts, last termination reason, image tag, requests and limits), the TM Vault configmap (tuning names; values only for numeric or on/off settings; secrets are never read), the PgBouncer pooler mode, storage image tags, and timestamped logs of every backup worker, current and previous container.
- Worker pods, only if your identity may already exec: `cat /proc/1/limits` and `ls /proc/1/fd` (open-file limit and count). Add `--no-exec` to skip this.

Window: since the current workers started or the last 24 hours, whichever is earlier (at most 72 hours). Override with `--since 2026-12-17T18:00:00Z` or `--hours 36`.

Redaction: no message content, subjects, file names, display names, email addresses, tenant IDs, tokens or URLs (only the host, a host family and an API path template). Your SharePoint host names are included; add `--mask-hosts` to leave them out. Users appear as pilot letters A-F; snapshots, chats and sessions as anonymous keys. SQL appears as templates without values. Microsoft request IDs and rejected attachment hostnames are kept for support cases; `--mask-request-ids` and `--mask-hosts` remove them.

Every section is independent. A denied permission, timeout or error is recorded in START-HERE.txt and review_coverage.json and the rest continues. The ZIP is written even when a section fails.

The 4-8 sections below still run in the same command and keep their files.

---

# TM Vault follow-up diagnostics

For the six pilot users in the 16 December 2026 Teams report on build eb924306. Includes the earlier 15 December checks for issues 4–8 and Online Archive SQL delays.

### Run once

Download a fresh copy of `TMvault-collect-4-8.zip` from the diagnostics branch, replacing any earlier download. The same command prints **TM-1217-TEAMS-LOCKS** when it starts. From a writable folder in the **TM Vault admin terminal**, use your existing approved PostgreSQL login and the matching Kubernetes context. Run once as soon as practical while the affected backups and worker logs are still available. Leave the backups as they are. Wait if the database or pool is overloaded or maintenance is in progress.

```sh
python3 -I TMvault-collect-4-8.zip
```

Python 3.9+, psql 10+ and kubectl are sufficient. No extraction, installation, new permissions, tenant requests, backup object reads or backup restarts are needed. The database uses the current libpq settings (PGSERVICE or PGDATABASE, otherwise tmvault_prod) and the tm_vault schema where present. The collector checks report IDs, resource types, dates and tenant before deeper database reads. It skips ambiguous matches.

Allow a few minutes for two observations at least a minute apart. **Verified** means the output ZIP passed its integrity check. Please review START-HERE.txt, coverage.json and the other files, then return only **TMvault-evidence-4-8-*.zip** through your approved support channel. This file is confidential and unencrypted. Nothing is uploaded automatically. If no ZIP is produced, please send only the short terminal status.

### Existing access only

No manual log export is needed. The command uses the selected TM Vault context and login. It checks each source independently and records denials, missing history and limits. No service is reconfigured. It does not request new permissions, access Kubernetes secrets or search the host for log files. The only commands run in pods are the two read-only /proc reads above, and only where exec is already permitted.

- The collector requests timestamped logs from 14 December 2026 at 20:00 UTC onward. It checks current and available previous containers for both worker pools, PostgreSQL and PgBouncer. Kubernetes may expose only the latest rotated file for each container. The collector also checks worker health, warnings, pod metrics and saved job warnings.
- For older history it identifies a single matching Loki service in the monitoring namespace and uses kubectl auth can-i to check the existing service proxy permission. Only a positive answer allows scoped read requests. A denial stops that route. The collector never tries another identity or a different gateway. See loki_workers.json and loki_database.json for retained signals and unread time ranges.
- After live SQL sampling, a matched database login with existing access can read retained PostgreSQL server logs. The collector checks privileges first. It uses the configured log directory, a restricted set of PostgreSQL log names and bounded slices. It checks the active file if permitted when listing is unavailable. See postgres_history.json for source access, time ranges and limits. CSV, JSON, timestamped text and gzip rotations are supported. Unknown time zones or unrecognized formats can leave gaps.

No flags or separate files are required. Where retained, the output includes bare rejected Teams DNS hostnames and Microsoft support request IDs. No links are opened. The collector excludes raw PostgreSQL statements, credentials, arbitrary URL parameters and full log lines. File selectors are described below. Updated workers provide redacted SQL templates and folder paths as described below. Review the ZIP under your sharing policy. If required, `--mask-hosts` and `--mask-request-ids` omit these exact values.

As an optional supplement, if a previously authorized timestamped log export already exists in the working folder as `TMvault-postgres.log` or `TMvault-workers.log` (or either file with a .gz suffix), the same command includes its diagnostic signals. Use a fresh directory for live sources alone. For other locations, optional `--postgres-log` and `--worker-log` accept a single regular text or .gz file each. UTC timestamps must start each line, as with kubectl logs --timestamps. Please do not change logging settings or send raw logs.

### Lock evidence

Open **lock_evidence.json**. A lightweight activity check starts immediately and continues during table backoff. It shares the existing single client, connection pressure guard, timeouts and database budget. It only reads PostgreSQL session metadata for waits involving TM tables. The sample is database-wide. Timing alone cannot identify a pilot.

Each wait includes a redacted waiting statement and, where permitted, a separate entry for each blocking session. Compare the anonymous transaction key across samples to see whether the same transaction held up the initial resource read and the retry update. Values, comments and unrecognized identifiers are omitted or replaced with placeholders. Review the statement templates before sharing.

Check `logged_statements` for counts by source. Look for `lock_statements` inside those PostgreSQL log files in the evidence ZIP. These are restricted to already accessible history. If available, match `process_key` to `blocking_process_key` in the same server and transaction time window. Process numbers can be reused. A logged write or lock request alone cannot establish who blocked a particular backup.

A blocking session can run more statements after taking a lock. A current or last visible statement is a candidate, especially when the transaction is idle. Check visibility and sample limits. A hidden, truncated, overwritten or already finished statement may be unavailable. A zero count cannot rule out a stall.

### Teams stalls and direct message 403s

Check the **Teams report** line in the terminal and START-HERE.txt. It separates database-verified matches from matches based on worker logs. Open **teams_stalls.json** first. Check each pilot’s flags, collection limits and coverage.json even when the counts match.

If PostgreSQL is busy, the same command reads the available worker logs during database backoff. Please send the reviewed ZIP even if it shows **0/6 database verified** and **6/6 matched from logs only**. No additional command is required.

- **logs_only** marks evidence from the six reported snapshot prefixes starting at 19:35 UTC on December 16. The collector checks the Teams resource type or Graph message route and rejects conflicting identifiers. A short ID alone can show progress counters. A request needs a matching full snapshot ID. Log matches never authorize a database query. File URLs, attachment identifiers and message text are excluded from these fallback records.
- **ok** in the pilot match means the database confirmed the snapshot. **unverified** means there was no usable match. A database miss, ambiguous result or access denial cannot activate this fallback. A mixed-tenant result stops collection.
- Logs cannot establish database ownership, current lease state or Microsoft’s reason for an access denial. Unavailable database sections stay flagged. Review **teams_worker.json** for retained request IDs, route, response codes and anonymized chat correlation. Missing log history cannot be recreated.

- **pilots** compares the collected evidence with the counts reported at 21:40 UTC on 16 December. Reported counts are reference values only. Later events can raise the totals. A shortfall can indicate lost history. Counts of responses include retries and can exceed counts of distinct chats.
- **timeline** groups the worker events by pilot and UTC time from 19:35 UTC. It includes requests, last API, progress, waits, starts, watchdogs, deferrals, lease errors and turn endings where emitted. A zero page count alone cannot establish a stall.
- **dumps** shows code locations and task states from the same worker up to 30 seconds before a matched watchdog warning. The worker can have several backups running. A stack can show only the outer coroutine. Treat the frames as context, never proof of which task blocked a particular turn. Raw stacks, task names, local values and source lines are excluded. No signals are sent to a running worker.
- **observations** samples work ownership, leases, requeue and eligibility times, retry limits, heartbeat age, queue capacity, unfinished chat units, capture and publication counts twice. Compare work_key across samples and logs. Check every section’s status. Completed or purged rows may already be gone.
- **database_routes** and **chat_details** give a separate first-round lookup of saved message enumeration errors, export fallback evidence, latest attempts and published coverage. Match chat_hash against **teams_worker.json** and open_units. The direct route is chats/messages. It is separate from file attachment requests. A 403 can precede a successful export. Neither a 403 nor a later publication alone proves the cause of a stall, the user’s membership at that time or complete recovery.
- Worker history may have rotated. The collector cannot recover unlogged events or query Microsoft for a new permission decision. Database and log observations may overlap. Do not add their counts. This section limits the timeline and dumps to 40,000 events or 16 MiB, individual chat history lookups to 12,000 rows per pilot and open units to 12,000 rows per sample. Missing or capped evidence is flagged.

### Teams attachments on new backups

Use the workers with the Teams request tracing update. Collect during or soon after an affected run, while worker logs are retained. Older workers cannot reconstruct the original link or request path retrospectively. The collector never opens attachment links.

Open **teams_worker.json** and check `scope`, `refresh` and `flags`. Full attachment details use exact database-verified pilot chat snapshot IDs. Records marked logs_only contain restricted diagnostic fields. It also checks the newest 128 runs per matched chat resource since December 13, with one refresh for unknown snapshots. Missing anchors or permissions, retention, log truncation, ongoing requests and collection limits can leave gaps. The collector retains up to 32 MiB of projected Teams events. An empty file does not establish success.

- Group `requests` by `trace_id` and sort by `seq`. A trace starts on a failed response or rejected target. It can include later successful attempts. Use the attachment ID, hashed chat and message IDs, response status, request ID, rejection rule and link fingerprints to correlate rows. A single failed request does not determine the outcome of a backup.
- Compare `source_url` from the chat with the actual request `host` and `path`. Where possible, `share_input` gives the sanitized web URL encoded in a Graph share request. In a batch, the path is relative to the Graph service. Paths may include filenames and user or site names. Selected file locators (`id`, `sourcedoc`, `UniqueId` and same-site or relative `SourceUrl`) can be retained. Opaque sharing codes, credentials, signatures and fragments are hidden. Missing, malformed, opaque and unusually long values may be omitted, redacted or truncated. Fingerprints allow comparison of the underlying values.
- `resolved` describes a successful file observation. `metadata_only` means the source exclusion was recorded without file bytes. `unresolved` or `failed` needs investigation. Legacy prefetch and fetch events describe only their own step. Use the final backup status and publication outcome to assess completeness.
- `events` includes retained chat capture failures, source exclusions, changes between reads, retries, pacing waits, delta and export failures, publish checks and phase timings. Overlapping log sources can repeat observations. Incomplete traces can be flagged by `missing_steps` or `missing_outcome`.
- This ZIP can contain confidential paths. Review before sharing. Either `--mask-folder-paths` or `--mask-hosts` omits Teams links and request paths. Use `--mask-request-ids` to mask Microsoft request IDs.

### Archive backup workers

Run after updating all backup-worker replicas to backend `9b227180` or later. Run during or soon after the affected backup, while the logs are retained. Older workers still provide the legacy signals. They cannot supply these new events. The ZIP reads the existing worker log stream even when the Loki proxy and PostgreSQL server log files are unavailable.

Open **archive_worker.json** first. Review its `flags`, `scope` and `scope_refresh`. A zero count can mean no incident, old workers, insufficient access, a missing report anchor or rotated logs. It cannot certify a successful backup.

- `folder_events` holds the display path, folder class, hidden flag, parent and scope keys, count history, failed pages, provider details and repair evidence when emitted. Use `stage=post_repair` for remaining gaps. A short initial listing can recover. A folder can appear more than once. Match on pilot, snapshot alias, generation and scope.
- `sql_operations` records the phase, backend PID, start/finish or failure observations, elapsed milliseconds, SQLSTATE, sampled wait type and event, and any blocking PIDs. Match each `sql_id` to `sql_templates`. Only complete worker-redacted statements with a matching fingerprint pass validation. An incomplete, unsafe or unverified statement is withheld and flagged. Timings and waits can survive missing template fragments. A running statement can still finish after collection. Missing wait evidence cannot rule out contention.
- `diagnostics` records missing membership counts and worker diagnostic failures. Probe failures also appear alongside the SQL operation. Times are UTC. Current and previous worker log streams use anonymous worker labels. Overlapping sources can repeat observations.
- The existing report mapping identifies the pilot tenant. A read-only lookup finds the latest 128 snapshots per matched pilot archive created since December 13, including newer backups. The collector can repeat this lookup once if an unknown run appears. It retains details only for exact verified snapshot IDs. It never grants access or sends SQL copied from logs to the database.
- The collector inspects up to 50,000 structured records and 32 MiB of archive event data across all sources. It reports exclusions and limits. These are observations from worker logs, separate from PostgreSQL's own logs and estimated plans.

**Confidential.** New reports may include folder names, sanitized SQL templates and Microsoft request IDs. Review the output before sending it through an approved channel. Add `--mask-folder-paths` to replace names with anonymous path keys. Existing `--mask-request-ids` and `--mask-hosts` remain available. No raw database statements, bound parameters, credentials or entire log lines are requested for this section.

### Reading the results

| Issue | Evidence |
| --- | --- |
| 4 | teams_worker.json covers new request paths. teams_trace.json compares retained Teams error observations, validation failures, rejected hostnames, aliases and repeated references. A rejected link may never reach Microsoft. |
| 5 | detail.json shows attempt counts, reused items, timing percentiles, changed chats, partial reasons and attachment results. Worker timelines show capture, listing, throttling and admission waits. |
| 6 | detail.json compares C and D folder counts, folder recounts, terminal pages, hidden children, repairs, metadata changes, anonymous path groups and retained failure summaries. Publication examples can overlap other evidence. |
| 7 | detail.json contains mail skip counters, job timing and settlement, F calendar flags and direct event rows. Direct rows may omit reused items. Worker evidence and Teams request correlations are separate. |
| 8 | sample_1.json and sample_2.json follow the same A archive, F archive and C chat runs identified at 14:27 UTC. Later replacements are excluded. An idle sample alone cannot prove a permanent stall. |
| Archive SQL | database_signals.json contains seven activity samples with waits, blocker ages, operation categories, query fingerprints, table statistics and available statement counters. estimated_plans.json holds estimates for nine fixed SELECTs per available A/F generation. database_pods_1.json and database_pods_2.json contain sanitized PostgreSQL and pooler observations. postgres_history.json and loki_database.json cover automatic historical reads. database_logs.json covers an optional local file. sql_correlations.json separates explicit run IDs from fingerprint and time matches. |

A statement fingerprint identifies a query shape across this ZIP. A parameterized query may have no visible snapshot ID. Database-wide activity may include other work. Estimates use current statistics and the diagnostic login. They cannot prove a historical plan. The exact bottleneck may be unobservable if logs rolled over, timings or plans were never recorded, access is restricted or the slow statement is no longer active. A stored pointer does not prove the content can be restored. No ANALYZE, query replay, permanent settings or changes to stored data take place.

The collector uses one read-only PostgreSQL client at a time, rollback, at least 150 ms between clients, zero parallel query workers, 100 ms lock waits and a statement cap of five seconds. Stricter role limits remain in effect. It splits slow lookups and retains successful independent checks. Database client time is limited to 90 seconds over a five-minute window. Reads back off for visible contention. Ordinary reads still consume CPU, memory and I/O. Budget, permissions, log rotation and retention can limit the result.

Worker logs are bounded to 128 MiB per stream and 105 seconds per round. Database and pooler logs are limited to 32 MiB per stream, six pods of each type and 100 seconds per round. Loki reads are limited to 56 requests, 55 seconds and 64 MiB per source, with 8 MiB per response and priority for the report window. Server log reads use the remaining database budget, up to 24 files, 32 MiB of input and expanded data, 512 KiB per read and a 35-second scheduling window. Local log inputs are limited to 128 MiB expanded and 256 KiB per line. The collector processes up to 50,000 retained Teams observations per run, with a smaller sample on timeout, 500 host groups and 5,000 request keys. The application may have saved only 50 errors per observation. Missing evidence is inconclusive. Do not add counts from overlapping log sources.
