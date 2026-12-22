# Recovering a Teams file on its first backup

**Dev verification on 16 December 2026** · Normal chat catalogue worker · One test tenant

A revoked sharing grant can leave a readable document behind. The initial implementation at `069cf897` could recover a stale URL through an earlier successful capture or an explicit file path or viewer GUID. With no previous capture, four revoked Office links produced metadata-only entries and four legacy-form references remained unresolved. No file bytes were stored for any of the eight references. The four documents were still readable by the backup application.

## How the new lookup works

```mermaid
flowchart TD
    A[Teams file reference] --> B[Graph share, path or viewer lookup]
    B -->|Resolved| C[Normal file capture]
    B -->|Failed| D{Previously captured for this tenant, chat, message and attachment?}
    D -->|Yes| E[Refresh saved drive and item with Graph]
    E --> C
    D -->|No, previous behavior| F[Missing bytes or unresolved reference]
    D -->|No, eligible sharing URL| G[Graph verifies site and tenant]
    G --> H[SharePoint GetSharingLinkData returns ObjectUniqueId]
    H --> I[Graph checks file in that site's libraries]
    I -->|Identity and file name agree| C
    I -->|Refused or ambiguous| J[Report unresolved and preserve diagnostics]
    C --> K[Storage and catalogue publication]
    K --> L[Restore and compare SHA-256]
```

The lookup starts only after an eligible share failure and a miss in the prior capture catalogue. It requires the SharePoint certificate that one application of the pool holds: the link question goes out as that application whichever one reads the chat, and every Graph read stays on the reader. The worker checks the tenant, site and web through Graph before requesting link metadata. It never creates or redeems a permission. The normal Graph file read must succeed independently. A candidate must be a local file with a matching document GUID, tenant, site, web and drive plus a list ID and ETag. The filename is not compared: a file renamed after it was shared is the same file, and its current name is kept as `captured_name`. A name never selects a file.

A direct link (a library path) whose file is no longer there is looked up by the attachment ID: for such links Teams uses [the GUID in the driveItem's eTag](https://learn.microsoft.com/en-us/graph/api/chatmessage-post?view=graph-rest-1.0), asked for in every library of the site. A renamed file is found that way (proven live).

A file an earlier backup stored is read by its stored drive and item ID. When Graph answers 404 for them, the file may have moved to another library of the same site: the ID in the stored eTag is asked for in every library of that site, whatever the link looks like. Neither lookup needs a certificate. That the ID stays the same after such a move is not proven live: the certificate application may not move files.

Some links have no file behind them that Microsoft would serve. Each is recorded with its own reason, on a proof and never on the shape of the address:

| Microsoft's answer to the link | Proof | Recorded as |
|---|---|---|
| 400 `invalidRequest` | The site's page library holds the page, or the same link answers `/shares/{link}/list` with a list that has no drive, or `/shares/{link}/site` with that very address | `sharepoint_page`, `sharepoint_list`, `sharepoint_site` |
| 403 for `/contentstorage/...` | The container answers 403 as a site. Only apps an administrator [granted access to it](https://learn.microsoft.com/en-us/powershell/module/microsoft.online.sharepoint.powershell/set-spoapplicationpermission) may open it | `loop_component` |
| 423 | The whole site answers 423, and the directory says the OneDrive's owner is deleted, unknown, disabled or [without a licence](https://learn.microsoft.com/en-us/sharepoint/unlicensed-onedrive-accounts) | `onedrive_owner_left` at once |
| 423 | The whole site answers 423, the owner is active or the directory did not answer | `onedrive_locked` / `site_locked` after 48 hours |

Any other answer that is definite (a 4xx except 401, 408, 425 and 429, without `Retry-After`) leaves the file open until Microsoft has given the same status and code on 3 runs in a row over 48 hours; then it is recorded as `repeated_refusal` with that answer (`PROVIDER_PERSISTENT_RUNS=0` turns this off). A recorded file is asked for again when its message is edited, at the chat's weekly check, and in a full backup you request. Only the file itself changes its record then: any other answer, about the link or the download, leaves the record and a completed backup as they are. A missing answer, a server error, or a certificate of ours that is missing or not accepted always leaves it open. A closed OneDrive, site or container is asked once per run, for all users together; when it answers again, the messages with its files are read again.

The worker uses Microsoft's [GetSharingLinkData guidance](https://learn.microsoft.com/en-us/sharepoint/dev/spfx/shorter-share-link-format) and checks the result against [Graph SharePoint IDs](https://learn.microsoft.com/en-us/graph/api/resources/sharepointids?view=graph-rest-1.0). The implementation leaves the opaque share token intact. It extracts no undocumented ID from the token. The standard Graph sharing calls could not identify the eight revoked references in this experiment. The additional metadata call uses SharePoint REST with the application's existing certificate.

## What the real APIs returned

| Source or method | Dev result | What it establishes |
| --- | --- | --- |
| Five imported Teams references | One attachment ID matched the document GUID. Four matched neither the file GUID nor the drive item ID. | Import chose these IDs. The [Teams attachment ID](https://learn.microsoft.com/en-us/graph/api/resources/chatmessageattachment?view=graph-rest-1.0) identifies the attachment. This sample cannot establish a frequency for normal Teams posts. |
| Message detail in v1.0 and beta | Same four populated fields on the compared reference, including the URL, name, attachment ID and type. The attachments collection returned 404, the individual attachment route 400 and hosted contents were empty. | No additional drive identity on this reference. |
| [Graph share lookup](https://learn.microsoft.com/en-us/graph/api/shares-get?view=graph-rest-1.0) | Eight of eight worked while active. All eight returned 404 after revocation. The shared item, list item and root probes each returned eight 404s. | A share lookup alone could not establish deletion. |
| Drive search and [Microsoft Search](https://learn.microsoft.com/en-us/graph/search-concept-searchall) | Drive search found two of four initially and four of four later. Tenant search by filename returned two different documents for one name. Search by GUID later returned four correct files. | Name search is ambiguous and depends on indexing. The worker avoids tenant-wide scans. |
| Graph control reads using known identity | Four of four matching hashes for each of drive GUID, site default drive GUID, list item GUID, numeric list item, exact path and drive item ID. User drive GUID worked for both OneDrive files. | These controls verify readability. They supplied identifiers for verification only. |
| SharePoint REST | GetFileByUrl returned eight 403s. GetSharingLinkData returned the exact ObjectUniqueId eight times. | That ID allowed an independently authorized Graph read on the first backup. |

## Test boundaries

The fixture contained a Word document and an Excel workbook in each of OneDrive and SharePoint, plus a fifth control with the same name and relative path as the OneDrive document but different bytes in SharePoint. Four time-limited organization-only view links came from Graph. Four legacy equivalents used the same real grants. After verifying the active links, the harness revoked the four grants and verified their absence.

The resolver verified **16 of 16 link variants** against independent Graph content hashes. These were four issued URLs, four constructed legacy equivalents, four Graph-encoded URLs and four alternate SharePoint and OneDrive paths. Each group referenced the same four files. Two constructed personal links returned 403 on the share route. SharePoint identified both documents and Graph authorized the separate file reads. A different filename was rejected. A tenant mismatch was simulated locally. No cross-tenant read was attempted.

## Live Teams test before merge

The backup worker at `d1c28eb5` started with an empty PostgreSQL catalogue and isolated SeaweedFS storage. Two real group chats contained only three approved synthetic users. The harness restricted chat enumeration to these two chats and used the original Graph message pages and delta responses. No messages or changes were injected into the worker.

Teams initially rejected extensionless attachment URLs during application import. Adding the actual Office filename in the `file` query parameter allowed import. The test read each reference back from Teams and compared its exact message ID, attachment ID, URL and filename. After the full backup, the test imported eight more messages into those same chats with four different source documents. It revoked the temporary sharing grants before each backup while retaining the app's existing file access.

| Pass | Worker time | Graph delta records | Visible messages | Restored references | Unique files | New messages |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Fresh full | 8.6 s | 12 | 12 | 8/8 | 4 | 12 |
| Incremental with additions | 9.7 s | 9 | 20 | 16/16 | 8 | 8 |
| Unchanged incremental | 6.8 s | 4 | 20 | 16/16 | 8 | 0 |

The first eight sharing requests returned 404. The new links returned six 404s and two 403s. The worker recovered all 16 references through verified SharePoint identities and Graph reads. Graph returned four more delta records on the unchanged pass, although no new messages had been added.

All three snapshots completed with zero exclusions and advanced their checkpoints. Restored attachments matched the expected tenant fixture's drive, item and parent message. The test compared SeaweedFS and restored ZIP content against independent Graph SHA-256 hashes. The unchanged pass added zero bytes. Times exclude data setup and restore checks. This verifies the two-chat worker path with real Microsoft 365 data. It does not establish tenant-wide performance or test interactive Teams client uploads.

## Earlier test with staged message responses

The harness read an existing synthetic Teams chat, made live calls for discovery, message listing and delta state, then staged the test references and additions in the message responses. It did not post the new links in Teams. The catalogue resolver, credential exchange, site and file lookups, downloads, backup and restore workers, PostgreSQL and SeaweedFS were real. Both runs began with an empty chat version table. The resolver received no fixture manifest or supplied file IDs.

| Test | Backup worker elapsed | Restored references | Exclusions |
| --- | ---: | ---: | ---: |
| Full with all eight references from the start | 34.2 s | 8/8 | 0 |
| Unchanged incremental after that full | 5.0 s | 8/8 | 0 |
| Separate full with four references | 7.9 s | 4/4 | 0 |
| Incremental with four added references | 11.4 s | 8/8 | 0 |
| Unchanged incremental after the additions | 2.0 s | 8/8 | 0 |

Each run checked the effective snapshot, advanced cursor, stored object hashes, exported ZIP entries and SHA-256 of the restored bytes against independent Graph downloads. Both unchanged incrementals added zero items and zero bytes. The samples are small correctness checks. They do not measure sustained throughput or the eight-hour incremental objective.

## Operational limits

- Scope is the normal Teams chat catalogue writer. Previously excluded files need re-evaluation. This change does not rewrite old snapshots or trigger a tenant rescan.
- Eligible failures include a missing item, invalid share request or denied share grant. A file access refusal, lock, policy restriction or active Retry-After still matters. The new lookup never selects by attachment ID or filename alone.
- SharePoint certificate authentication must be configured (`SHAREPOINT_CERT_PEM_B64`, on the application named by `SHAREPOINT_CLIENT_ID` or `MICROSOFT_CLIENT_ID`). Without it the reference stays unresolved and the chat's reason reads `sharePointCertificateNotConfigured`: the file may exist, so it is never recorded as missing.
- A 404 for the link's own site, or for the named document in every library of that site, records the file as `not_found`. Microsoft's answer is the same for a deleted file and one moved to another site, so the export says "not at the linked location (deleted, or moved to another site)". After a share refused with 400 it stays unresolved. So does a link whose site cannot be read from it, and a short personal link (`/:x:/p/john/`): it names the owner, not the site, so the owner's OneDrive is looked up and only the document's own ID is accepted. An ambiguous identity or inconclusive lookup also leaves the reference unresolved. The worker records the lookup stage in diagnostic evidence.
- The dev certificate request failed under IST with AADSTS700024. The host interpreted naive UTC time as local time, shifting the assertion by 19,800 seconds. The worker now uses epoch time. Both live worker runs passed under IST.
- Genuine short links, external tenants, other policies and original customer references still need corresponding evidence. The historical 400 and 404 totals cannot be attributed to this cause from these tests.

## Verification

A broader regression run passed 1,100 tests, including isolated PostgreSQL integration tests. After more test cases were added, the overlapping focused suite below passed 401 tests. In the later live test, the two synthetic chats and eight documents were retained in the dev tenant with all temporary sharing grants revoked. For the earlier staged test, all four temporary grants were confirmed absent and all five test files were recycled after verifying their identities, current hashes and ETags.

Run the targeted tests from the backend root with the repository test dependencies installed.

```sh
python -m pytest -q tests/shared/test_chat_capture_graph.py tests/shared/test_sharepoint_rest_reliability.py tests/shared/test_chat_trace.py
```

For a live repeat, use isolated same-tenant synthetic documents and temporary organization-only view links. Verify each file by drive and item ID, revoke only the test grants, confirm a failed share lookup, start from an empty catalogue and compare every restored hash. Include a second file with the same name and different contents, an incremental with additions and an unchanged repeat. Keep raw links, credentials, drive identifiers and file contents outside the repository.
