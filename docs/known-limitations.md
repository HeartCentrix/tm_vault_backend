# Known limitations of this release

This release knowingly leaves the items below unfixed.
Each entry says what it is, why it was left, and where it lives.
Line numbers are approximate. Search for the named function if they have moved.

## 1. The hidden Global Search page

- **What.** The frontend still has a GlobalSearch page. No menu or link opens it.
- **Why it does not work.** api-gateway has no `/api/v1/search` route. Any search sent from that page fails.
- **Why it is left.** Nobody can reach the page, so nothing is broken for users.
- **Risk if someone turns it back on.** search-service runs `ILIKE` over
  `cast(extra_data, Text)` on every snapshot item (and over chat payload text).
  No index can serve that. At TM scale it is a full table scan per search.
  It must be redesigned before it is re-enabled.
- **Where.** `services/search-service/main.py` (around line 420, the
  `metadata_filter` and chat payload `ilike`). The missing route is in
  `api-gateway/main.py`.
- **Ops note.** TM's Kubernetes still runs a search-service pod.
  It sits idle. See `deploy/taylor-morrison/k8s/40-services.yaml`.
  It can be scaled to 0 or removed.

## 2. The old chat writer (emergency switch only)

The old ("legacy") chat writer now runs only when someone flips the emergency
switch. Normal chat backups use the catalogue writer.
Because of that, these scale limits of the old writer were left as they are.
They matter only while the switch is on.

For the catalogue writer, see [first-backup file recovery and its limits](teams-first-backup.md).

| Item | What happens at scale | Where |
|---|---|---|
| E[0] | CHAT_PRESENTATION prepare runs one statement over all message rows under a 60 s limit. On big chats it times out; the snapshot ends PARTIAL. | `shared/chat_presentation_work.py`; limit `COPY_WORK_STATEMENT_TIMEOUT_MS` |
| E[5] | Only 3 micro copy tasks run at once, and every shard queues a CHAT_LABELS task even when nothing changed. Runs get slower. No data loss. | `shared/models.py` (`micro_capacity`), backup-worker `main.py` shard defer |
| F[0] | The attachment source lookup reads every historical copy. Big chats time out and lose their attachments (PARTIAL) every run. | `shared/copy_executor.py` (pin probe), `shared/chat_attachment_copy.py` |
| F[4] | Lookup retries hold the workflow row lock, so stalls queue up one after another. Runs can pass the 2 h deadline. | `shared/copy_work.py` (`_pin_or_fail` retries) |
| F[5] | FOR SHARE locks on many members' snapshots with a 1 s lock timeout. Busy chats fail with 55P03 (PARTIAL). | `shared/copy_executor.py` (`COPY_INTENT_SOURCE_LOCK_MS`) |
| F[9] | The attachment prepare step ranks all candidates inside the 60 s budget. Same failure curve as F[0]. | `shared/copy_executor.py` `prepare_manifest` |
| G[1] | A PARTIAL rewind run counts as usable, so a retry can miss a gap. | backup-worker `main.py` (usable = COMPLETED/PARTIAL; `CHAT_DRAIN_RETRIES`) |
| G[4] | The rewind window grows with each failure and with chat size. Repeated failures can livelock. | backup-worker `main.py` `_chat_rewound_cursor` |
| G[5] | The `g_find` script rescans all chat snapshots per row. Slow on large tenants. | `scripts/tm_findings/g_find_affected_chat_sets.sql` |
| G[6] | The `g_find` anti-join plan depends on table statistics. Skewed stats give full scans. | `scripts/tm_findings/g_find_affected_chat_sets.sql` |
| G[7] | `g_repair` is linear per snapshot, and one member can use up the shared-cursor rewind. | `scripts/tm_findings/g_repair_chat_set.sql` |
| G[9] | The skip path writes the rewound cursor to the shared row. Harmless for the skip, but the next run re-reads some edits. | backup-worker `main.py` (skip path, `drain_cursor=saved_cursor`) |
| CHATPATH[4] | One shared claim and cursor per chat, plus the sparse path, can leave one member's restore point missing messages another member read. | backup-worker `main.py` (claim not won → sparse); `CHAT_THREAD_DRAIN_FRESHNESS_S` |
| D[10] | RabbitMQ acks after the handler ends. A very long chat-set run can pass the consumer timeout, be redelivered and run twice. | backup-worker `main.py` ack; `shared/message_bus.py`; `rabbitmq.conf` |
| D[12] | The per-user drain timeout is 12 h and the cursor is saved only at the end. A huge chat is cut every run. | backup-worker `main.py` (`USER_CHATS_TIMEOUT_S`) |

Fix for all of these: keep the emergency switch off. If it must stay on for long,
these need their own work package.

## 3. Partial or skipped items from the package reports

| Item | Status | What is still open, and why | Where |
|---|---|---|---|
| B2 | partial | Each Recovery request now has a 30 s statement timeout. api-gateway still retries a GET once on ReadTimeout. This release did not change api-gateway. | `api-gateway/main.py` |
| B3 | partial | The backend search, `resourceId` lookup and paging are done. The Recovery page must still use them. That is a separate frontend pull request to the tm_vault repo. | `services/snapshot-service/main.py`; frontend `src/pages/Recovery.tsx` |
| CHATPATH-6 | partial | Settlement counters and overlay probes are fixed. Two fallbacks in `_overlay_unchanged` still return False. Then `publish_unchanged_inventories` copies every linked chat's rows in one INSERT…SELECT. That cost grows with the chat set. | `shared/chat_catalogue.py` |
| A6/E1 | partial | `inventory_totals` now trusts the stamped totals of any pointer root, full or overlay. Left as partial in the report pending more checks of inline finalize totals. | `shared/snapshot_reuse.py` `inventory_totals` |
| A2/E6 | skipped | A shard's cost is now linear in its ids. Chat shards are emergency-only. Mail shards are sized from the changed-folder set and bounded by one user's throttle. | backup-worker `main.py` |
| A5 | partial | The terminal branches of `_admit_reserved` now set `completed_at`. Left partial because the OneDrive rescue can later flip a FAILED or PARTIAL receipt to COMPLETED. | `shared/provider_work.py` `_admit_reserved`; `shared/onedrive_rescue_settle.py` |
| A4-queues | skipped | Old per-job RESOURCE queue rows are a fixed set. TM production has none. | `shared/provider_work.py` |
| D[6] | partial | The cursor match count now counts only the new step. An undercount can only make the final check stricter, never mark a capture complete early. | `shared/chat_capture.py` (`count_from`, `advance_second`) |
| D9 | partial | Graph cost per due run is bounded. Database cost per due run still grows with the chat: `_prior_rows` parses every json payload, and a quiet window copies the whole inventory. Delta inventories (CHATPATH3) are the real fix. | `shared/chat_capture.py` (`_prior_rows`, `_link_staged`) |
| CHATPATH3 | partial | Memory use is bounded. Delta inventories are still open. They are also the fix for D9. | `shared/chat_capture.py` |
| D7 | skipped | Microsoft documents a limit of 1 request per second per chat. The rate stays. | `shared/chat_capture_graph.py` |
| CHATPATH7 | skipped | Covered by D7 and D9. The resumed-turn feed item went to the chatresume package. | `shared/chat_capture.py` |

## 4. `\u0000` in json metadata outside the mail path

Mail carry, mail reuse and mail overlay now handle metadata that holds a
`\u0000` escape. The same PG14 error can still happen in these places.
None of them lose data.

- `shared/mail_inline_attachments.py`: best effort; affected rows stay inline and are still carried.
- Worker tier-1 secondary reuse: inside a try/except; failure means a fresh refetch.
- SharePoint paths (`shared/sp_overlay.py`, backup-worker SharePoint list and rest_complete updates): need their own task.
- `shared/onedrive_rescue_settle.py`: Graph file names cannot contain NUL.

## 5. Shared and room mailboxes: rows the tier-1 carry drops

A shared or room mailbox (tier-1) carries its prior backup's mail with two filters: only messages
whose folder id is still in the mailbox's folder list, and only messages with a folder path. Rows
that fail either filter (old rows written before folder paths were stored, or messages in a folder
deleted at the source) are not in the next restore point. Recovery reads a marked restore point
(P4, `RECOVERY_ANCHOR_FAMILIES`) as that backup's own inventory, so those rows show only in restore
points up to the last one that held them, not in later ones, where the older full-history view
showed them everywhere. Nothing is deleted: every earlier restore point still has them.
`RECOVERY_ANCHOR_FAMILIES=''` restores the older view.

## 6. Recovery anchors: what still reads the whole history

P4 reads a marked mail or archive restore point alone in the mail list and search box, typed folders,
tab badges, archive items and folders, and whole-point restore and export. Still read through every
earlier backup: backups taken before this release (until re-baselined: `MAIL_REBASELINE_PER_NIGHT`),
OneDrive, calendar, contacts and SharePoint files (P5), the storage summary headline, archive
enrichment, and `/snapshots/search` without a restore point. Exporting two restore points of the same
mailbox in one job returns each point's items; an item in both appears twice.
