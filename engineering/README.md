# Backup engineering

| Question | Evidence |
| --- | --- |
| How do I check a synchronized build pair? | [Sync and regression checklist](dev-sync.md) |
| How do I narrow down a failure? | [Troubleshooting](dev-troubleshooting.md) |
| How can I reproduce both builds without touching installed dependencies? | [Local build pair](dev-local-check.md) |
| How can I verify restored content and proposed expiry? | [Recovery and retention rehearsal](dev-recovery-retention.md) |
| How do the web, API and workers connect? | [Architecture and data flow](dev-architecture.md) |
| How do I rerun a workload check? | [Synthetic workload suites](dev-workloads.md) |
| Which workloads have recovery coverage? | [Capability matrix](dev-capabilities.md) |
| Why can chat backups stop after the last Graph request? | [Teams publication, retries, and six-user checks](teams-stall-recovery.md) |
| Which folder or SQL statement is holding up an archive? | [Archive worker diagnostics](archive-diagnostics.md) |
| How are repeated archive count gaps checked and reported? | [Folder recovery and Activity evidence](archive-folder-reconciliation.md) |
| What was saved when a chat completed without file bytes? | [Source exclusions, recovery routes and links](teams-link-diagnostics.md#when-a-chat-completes-with-source-exclusions) |
| Which URL did Teams supply and which path did the worker try? | [Trace a request and check file recovery](teams-link-diagnostics.md#tracing-an-attachment-request) |
| Can an attachment 400 or 404 be caused by the requested path? | [Viewer URLs, identity checks and recovery tests](teams-link-diagnostics.md#attachment-failures-with-http-400-or-404) |
| Can a valid Teams file link fail in our resolver? | [Graph URL handling and restore verification](teams-link-diagnostics.md#graph-endpoints-in-teams-messages) |
| Why did TM Vault reject a Teams attachment link? | [URL checks, safe metadata and worker logs](teams-link-diagnostics.md) |
| How can a finished backup still be running after repeated timeouts? | [Parent retries, copy ownership and independent recovery](backup-settlement-1216.md) |
| What changed for the December 15 archive and Teams incidents? | [Sections 2–8, measurements and recovery checks](backup-recovery-1216.md) |
| Who owns a backup and when may another worker resume it? | [Architecture, sequence, and state transitions](backup-completion.md) |
| How do we tell a healthy wait from a stalled run? | [Operator checks, limits, and recovery](backup-completion.md#operator-checks) |
| What did the tests actually cover? | [Failure cases, live sample, and scale check](backup-completion-checks.md) |
| How can I reproduce the database checks? | [Test commands](backup-completion-checks.md#reproduction) |
| How are missing event files detected, retried and restored? | [Calendar attachments, live recovery and storage failure tests](calendar-attachments.md) |
| Why did a Teams chat finish partial? | [Teams capture evidence and retry checks](teams-partial-reasons.md) |
| Can a failed discovery or export cancellation strand a backup? | [Discovery retries and cancellation](discovery-retries.md) |
| What happens after a restore loses its final write or needs a different bucket? | [Restore redelivery and storage routing](restore-integrity.md) |
| Will an incremental retry previously skipped mail attachments? | [Automatic repair and upgrade checks](mail-attachment-recovery.md#automatic-repair-of-skipped-user-mail-attachments) |
| Can a selected message lose attachments during restore? | [Mail attachment selection and byte verification](mail-attachment-recovery.md) |
| Can a zero-second throttle keep retrying forever? | [Binary download retry limits and replay results](binary-download-retries.md) |
