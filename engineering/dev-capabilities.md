# Recovery capability matrix

Use this table to choose a recovery check. Each row describes a path exercised with synthetic content. A successful download does not establish destination write access. For every live rehearsal, record the source point, destination, item counts, skipped items, checksums where available, and the Activity entry. Check the [current limitations](../docs/known-limitations.md) before setting expectations.

| Workload | Recovery path | What to verify or review | Evidence |
| --- | --- | --- | --- |
| User and archive mail | Browse folders, download messages, restore from selected points | Match attachments with their own mailbox and version. Compare HTML, recipients and body bytes | [Mailbox boundaries](../tests/integration/test_mail_attachment_cross_mailbox_postgres.py), [multi-point](../tests/integration/test_multi_point_export_postgres.py) |
| Shared and room mailboxes | Mail plus related calendar and contact inventories | Check the matching child resource and invitations. A removed folder can disappear in later points | [Account calendar](../tests/integration/test_mailbox_account_calendar_postgres.py) |
| Calendar | Recover events and attachments | Check exceptions, recurrence and attachment errors separately | [Calendar](../tests/integration/test_calendar_attachment_recovery_postgres.py) |
| Contacts | Recreate contacts and related data | Check deleted entries stay deleted and inspect photos in the destination | [Contacts](../tests/integration/test_contact_worker_recovery_postgres.py) |
| Teams chats | Browse and export visible messages, media and links | Check member visibility, offline rendering and unavailable file notices. A link alone cannot recover missing bytes | [Links](../tests/integration/test_chat_link_recovery_postgres.py), [exports](../tests/integration/test_chat_export_fallback_postgres.py) |
| Microsoft 365 groups | Recover group profile and selected posts | Review membership and ownership separately and check pagination gaps | [Groups](../tests/integration/test_group_mailbox_postgres.py) |
| OneDrive | Browse, download versions and restore files | Check stored length and available SHA-256. Legacy receipts may only support a length check | [File versions](../tests/integration/test_onedrive_download_version_postgres.py) |
| SharePoint | Recover library files and list data | Check target library, inherited rows and permission replay independently | [Paths](../tests/integration/test_sharepoint_library_paths_postgres.py), [overlays](../tests/integration/test_sp_overlay_postgres.py) |
| Planner and To Do | Replay tasks and their parent relationships | Inspect checklist counts, missing buckets and duplicate titles. A reuse check alone covers capture only | [Reuse](../tests/integration/test_planner_todo_reuse_postgres.py) |
| OneNote | Restore pages with embedded resources | Check multipart image and file bodies. Review ambiguous writes before retrying | [Pages](../tests/integration/test_onenote_roundtrip_postgres.py) |
| Entra ID | Recreate directory objects and remap membership IDs | Inspect unresolved references and existing members before making additional writes | [Receipts](../tests/integration/test_entra_restore_receipts_postgres.py) |
| Power BI | Replay selected workspace artifacts and definitions | Validate target bindings and permissions in Fabric after recovery | [Workspace](../tests/integration/test_power_bi_recovery_postgres.py) |
| Azure VM | Select saved disks and recover with target network settings | Review disk identity, target network and boot separately | [Integrity](../tests/workers/test_azure_recovery_integrity.py) |
| Azure SQL | Schema or point-in-time recovery according to the selected mode | Schema-only recovery cannot supply table rows. Check provider completion | [Recovery audit](../tests/integration/test_azure_recovery_audit_postgres.py) |
| Azure PostgreSQL | Replay selected database content | Verify transaction boundaries, failures and selected schemas | [Replay](../tests/integration/test_azure_postgres_replay.py) |

## Acceptance checks across workloads

- Open downloaded archives offline and inspect their contents. For PST, compare the [compatibility fixtures](../tests/workers/test_pst_compatibility.py) with an import into the intended client.
- Confirm restore history contains only jobs visible to the current user. Compare Activity for downloads, exports, recovery and partial outcomes.
- Match Azure and Microsoft 365 audit results with the requested operation and outcome. Use the [Azure](../tests/integration/test_azure_download_audit_postgres.py) and [Microsoft 365](../tests/integration/test_m365_download_audit_postgres.py) download cases as references.
