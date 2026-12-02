# Taylor Morrison findings A–G: scripts to run

All scripts are plain `psql` files. Run them on the **clone** first. Every script except
`g_repair_chat_set.sql` is read-only (it runs inside `BEGIN READ ONLY … ROLLBACK`).
The output contains ids, states, counts and query plans only — no message content.

| Step | Script | Finding | Writes? | Send us |
|---|---|---|---|---|
| 1 | `f_attachment_lookup_explain.sql` | F | No | `f_explain.txt` |
| 2 | `g_find_affected_chat_sets.sql` | G | No | `g_affected.txt` |
| 3 | `f_list_stuck_backups.sql` | F | No | `f_stuck.txt` |
| 4 | `g_repair_chat_set.sql` | G | Yes (`chat_threads.drain_cursor`), after the new release is deployed | the counts it prints |

## 1. Slow attachment lookup (F)

```sh
psql "$DATABASE_URL" -v tid=<tenant id> -v tsid=<snapshot id> -v cid='<graph chat id>' \
     -f f_attachment_lookup_explain.sql > f_explain.txt 2>&1
```

Use the chat from your finding F case 2 (37,475 messages) and that run's snapshot. Section 0 of
the script lists the largest chats if you need to find it. The script prints server settings,
`snapshot_items` table and index sizes, `\d+ snapshot_items`, then the lookup's plan twice
(cold, then warm). It runs for at most 20 minutes per plan. Please also tell us the database
server's RAM, which SQL cannot read.

## 2. Chat sets missing messages after a failed run (G)

```sh
psql "$DATABASE_URL" -f g_find_affected_chat_sets.sql > g_affected.txt 2>&1
```

One row per failed or abandoned chat run that was followed by a good run, with how many of its
messages, attachments and hosted contents are missing from the chat set's latest good snapshot.

## 3. Backups left stuck (F)

```sh
psql "$DATABASE_URL" -f f_list_stuck_backups.sql > f_stuck.txt 2>&1
```

To clear one, cancel its job: `POST /api/v1/jobs/{job_id}/cancel`. Do not edit the rows by hand.

## 4. Repair an affected chat set (G) — after the new release is deployed

For each row of step 2:

```sh
psql "$DATABASE_URL" -v unusable_snapshot_id=<from step 2> -v latest_good_id=<from step 2> \
     -f g_repair_chat_set.sql
```

It moves the read position of the affected chats back to the start of the last good backup
before the failed run. The next backup of that chat set reads those chats again from Microsoft,
so its restore point is complete. Nothing is deleted. The script ends with `ROLLBACK`: check the
printed counts, change the last line to `COMMIT`, and run it again.

## Settings in this release

| Setting | Default | Finding |
|---|---|---|
| `COPY_INTENT_SOURCE_STATEMENT_MS` | `60000` (was `5000`) | F. A timed-out lookup is retried twice, then its copy task fails and the backup ends PARTIAL instead of stuck. |
| `CHAT_CAPTURE_DEADLINE_S` | `7200` (was a fixed 1,800 s) | D. Applies only with `PROVIDER_WORK_ENABLED=false`. |

No other setting needs to change. Keep `PROVIDER_WORK_ENABLED` at its default (`true`):
finding A is fixed, so partition messages of any size are accepted.

## Data change in this release

Database migration `0030` (it runs with the release's normal migration step) flags backups that
the old stuck-backup cleanup marked COMPLETED although the worker died before finishing them.
They keep their status and still restore what they hold, but no later backup builds on them.
Step 2 already lists them, so they can be repaired like any other failed chat run.
