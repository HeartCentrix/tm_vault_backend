# TM Vault diagnostics 4-9 build 5g (backend 731bba0e, 016ed26c, 4b24f41d or de18e14b)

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

What is new in build 5g: **only TM Vault's own things are read, and no names or content are written.** Earlier builds listed every pod in the namespace itops and its events, asked for
pods in all namespaces to find a storage server, and listed every connection pooler in the namespace databases.

### What it reads

| Where | What | How it is limited |
| --- | --- | --- |
| Kubernetes, namespace itops | TM Vault's pods: state, restarts, image tag, limits, tuning settings | label `stack=tmvault`; the backup workers also by name |
| | events about those pods: reason and count | Kubernetes only lists events for a whole namespace. Events about anything else are dropped in memory at once; the message text is not asked for |
| | logs of the backup workers | by pod |
| | the settings map `tmvault-config` | by name. Values only for tuning settings with a number, a switch or a short word. Secrets are never read |
| Kubernetes, namespace databases | the pooler `tmvault-pooler-rw` and the cluster `postgres-ha`: pods, restarts, load, events, logs | by name and label |
| PostgreSQL | the database `tmvault_prod`, read only | sessions, locks and statement statistics of other databases on the same server are left out by the query. Of the server's own log only lines that name tmvault_prod or its pooler are used |
| Microsoft Graph | only with the two named checks | GET only, see above |

Of all other pods in the namespace one number is kept: how many there are. START-HERE shows it under "What this run read and what it did not". Not read any more: pods of other
namespaces, central log storage (Loki), storage servers.

### What it writes

Numbers, yes/no, times, status and error codes, the names of TM Vault's own services and settings, and keys. Users are letters. Snapshots, chats, files, folders and sites are keys that change with
every run. No message, mail, file or folder content; no topics, subjects, file, folder, site or person's names; no addresses, host, node or cluster names; no SQL with values.
Free text (a log line, a run's reason) keeps only words of TM Vault's own messages; everything else becomes `[w]`. A last filter in front of every file and the screen replaces any word that
does not occur in TM Vault's own code.

`--mask-folder-paths` and `--mask-hosts` are still accepted. They change nothing: paths and host names are never written, with or without them. Microsoft's request ids are kept, because
Microsoft support asks for them; `--mask-request-ids` replaces them.

### Good to know

- It needs Python 3.9 or newer, psql and kubectl, and your existing login. Nothing is installed and no new permission is asked for. It runs for 3 to 6 minutes, longer with the named checks.
- It writes one file, `TMvault-evidence-4-9-<time>-<id>.zip`, in the current folder. Nothing is uploaded. Read START-HERE.txt first; START-HERE.txt, archive_probe.json and db_facts.json are the files to share.
- Window: since the current workers started or the last 24 hours, whichever is earlier, at most 72 hours. `--since 2026-12-17T18:00:00Z` or `--hours 36` change it.
- The database is read with one connection, read-only transactions, a 100 ms lock limit and no parallel workers; most statements stop after 5 s, the heavy ones after 60 s (5 minutes together). The reads back
  off when the server is busy. For that check the number of all connections on the server is compared with its limit; the number is not kept.
- If worker logs have rotated away and you saved them earlier, add `--worker-log <file>` (plain or .gz).
- Without `--read-only` two more checks run after a banner and 5 s: a stack dump of the backup workers (they print their own task list and go on) and a general Graph check (GET only).
- Every section stands alone. A denied permission, a timeout or an error is named in START-HERE.txt and the rest goes on.

### Earlier builds

- 5f: the archive questions; the page names the backend build it found.
- 5 to 5e: the checklist per user, links by the kind of place they point to, locked files, refused chats, group posts.
- 3 and 4: db_facts.json, read first from the database, so the answers do not depend on worker logs.
